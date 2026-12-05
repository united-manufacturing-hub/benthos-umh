// Copyright 2025 UMH Systems GmbH
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package eip_plugin

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/danomagnum/gologix"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/unconnected"
)

const (
	vendorIdDefault      = 0x9999
	connSizeLargeDefault = 4000
	keepAliveFreq        = time.Second * 30
	// rpiDefault           = time.Millisecond * 2500
	socketTimeoutDefault = time.Second * 10
)

// The values of messagingMode: lowercase, declared as an enum so a typo is
// rejected at startup, and no default, so an unset field stays
// distinguishable from a pinned transport. A set value pins a transport;
// an unset field walks the two transports, connected then unconnected
// (walk.go).
const (
	messagingModeConnected   = "connected"
	messagingModeUnconnected = "unconnected"
)

// messagingModeDescription is the field's description in the config
// schema. It names every kind of tag the size check cannot size, because
// the walk does not switch for any of them.
var messagingModeDescription = fmt.Sprintf("How the input talks to the controller. 'connected' always opens a CIP connection with a Forward Open request. 'unconnected' reads every tag as its own Unconnected Send request without opening a CIP connection, for controllers that refuse every Forward Open; it returns at most %d bytes of data per tag (%d bytes including its headers). "+
	"Unset, the input opens a CIP connection and switches to unconnected messaging when the controller keeps refusing one, logs the switch, and tries a CIP connection again from time to time. "+
	"It does not switch while a tag may need more than %d bytes, or while the size of a user-defined type, an Add-On Instruction, a string or an attribute cannot be checked.",
	unconnectedDataBudget, unconnectedMessageLimit, unconnectedDataBudget)

// unconnectedHint follows the error of a refused Forward Open: it names the
// field that reads the controller without a CIP connection, and what that
// mode costs. A route-path refusal gets routePathHint instead, because the
// unconnected transport sends the same route path. Its two verbs take the
// data ceiling and the reply ceiling of size.go, so the hint and
// messagingModeDescription cannot drift apart.
const unconnectedHint = "The controller refused to open a CIP connection. If it refuses every connection, it may still be readable without one: set messagingMode: unconnected, which returns at most %d bytes of data per tag (%d bytes including its headers)."

// newOriginatorSerial returns the originator serial number a client presents
// in every Forward Open, which with the vendor id and the connection serial
// number forms the connection triad. It is drawn per client because a target
// refuses a Forward Open whose triad matches an open connection (CIP Vol 1
// §3-5.5.2), and gologix seeds the connection serial from the clock, so two
// inputs sharing a serial and connecting in the same millisecond collide. It
// is never zero, because a controller may treat a zero one as invalid.
func newOriginatorSerial() uint32 {
	for {
		if serial := rand.Uint32(); serial != 0 {
			return serial
		}
	}
}

type EIPInput struct {
	// IP address of the EIP plc
	Controller   *gologix.Controller
	Path         string
	PollRate     time.Duration
	ListAllTags  bool
	UseMultiRead bool

	// addresses for readable data either as an attribute or as a tag
	Items   []*CIPReadItem
	ItemMap map[string]any

	// EIP client for communicatino
	CIP CIPReader

	// MessagingMode is messagingMode as configured: "connected",
	// "unconnected", or "" when the field was left unset, which walks the
	// two transports. It is exported only because the struct's other
	// configuration is.
	MessagingMode string

	// set once the device properties were queried, see Connect
	queriedDeviceProperties bool

	// set once the current session delivered a read, see ReadBatch
	sessionDelivered bool

	// set by ReadBatch when it gives up a session; the next Connect waits a
	// pollRate first, see ReadBatch
	pauseBeforeConnect bool

	// refusals counts the connect attempts in a row that the controller
	// refused with a CIP status; a granted Forward Open resets it. A failure
	// without a status (dial, RegisterSession, a dropped device-properties
	// read) does not count, so a PLC still booting does not either. The walk
	// descends on this count, and an unconnected session does not reset it.
	refusals int

	// refusalPause is the wait the last refusal set; the next Connect waits
	// it first. Zero when none is set.
	refusalPause time.Duration

	// walk is the state of an unset messagingMode's walk between the two
	// transports (walk.go); unused while messagingMode is set.
	walk walk

	// zero means refusalPauseMax, see nextClimbPolls; only tests set it
	climbCeiling time.Duration

	// zero means socketTimeoutDefault; only tests set it
	socketTimeout time.Duration

	Log *service.Logger

	// Drops counts one drop for each read that fails without losing the
	// transport, and one for each value an interrupted poll had already
	// read. The Engineering Handbook requires every intentional drop to be
	// counted, and Benthos counts a poll that publishes nothing as no
	// messages received, not as data lost, so the input counts its own
	// drops. A nil counter counts nothing, which inputs built by hand in
	// tests are.
	Drops DropCounter
}

// DropCounter is the counting part of *service.MetricCounter, as an
// interface so a test can supply its own.
type DropCounter interface {
	Incr(count int64, labelValues ...string)
}

// This struct should unify the Attributes and Tags to have 1 Struct
// which is then used for addressing the data.
type CIPReadItem struct {
	IsAttribute bool
	IsArray     bool

	// attribute addressing
	CIPClass     gologix.CIPClass
	CIPInstance  gologix.CIPInstance
	CIPAttribute gologix.CIPAttribute

	// tag addressing
	TagName       string
	AttributeName string

	ArrayLength int

	// unified fields
	Alias string

	// the datatype string from input
	CIPDatatype gologix.CIPType

	// needed to transform data into given type
	ConverterFunc func(*gologix.CIPItem) (any, error)
}

// attributes carry no tag name, so per-item logs need this
func (i *CIPReadItem) name() string {
	if i.IsAttribute {
		return i.AttributeName
	}

	return i.TagName
}

var EthernetIPConfigSpec = service.NewConfigSpec().
	Summary("Creates an input that reads data from Ethernet/IP Devices. Created & maintained by the United Manufacturing Hub. About us: www.umh.app").
	Description("This input plugin enables Benthos to read data directly from Ethernet/IP-Devices using the CIP protocol. " +
		"Configure the plugin by specifying the PLC's IP address, path and pollRate, and the data blocks to read.").
	Field(service.NewStringField("endpoint").Description("IP address of the Ethernet/IP-Device.")).
	Field(service.NewStringField("path").Description("CIP route path from the device at endpoint to the controller: comma-separated numbers from 0 to 255, in pairs of port and link address. Each number is sent as one byte, and the input checks only the 0 to 255 range, not what the byte means: a port byte from 1 to 14 is that port, and a larger port needs CIP's extended port form, which this syntax does not build. "+
		"Port 1 is the backplane, where the link address is the chassis slot. "+
		"'1,0' is backplane slot 0; '1,3' is slot 3; '1,2,2,5,1,0' goes over the backplane to a bridge in slot 2, out its port 2 to node 5, then to backplane slot 0. "+
		"Set it to '' for a device that needs no routing, such as a Micro820; a blank or null path is read as '' too, and leaving the field out is the default '1,0'. "+
		"An Ethernet hop cannot be written as an IP address; enter it byte by byte. "+
		"A path with an odd number of bytes, or an element that is not a number from 0 to 255, is refused by benthos lint and at startup; allowOddLengthPath passes only the odd count through.").
		Default("1,0").
		Examples("1,0", "1,3", "")).
	Field(service.NewBoolField("allowOddLengthPath").
		Description("Lets the input start with a path that has an odd number of bytes, which it otherwise refuses at startup. "+
			"The input adds the controller's Message Router address right after the path, so with an odd path a controller that follows CIP misreads the route; set this only if such a path, e.g. '1,0,1', worked with your device before. "+
			"While it is set and the path is odd, the input warns at startup; set it back to false to restore the check.").
		Default(false).
		Examples(true, false).
		Advanced()).
	Field(service.NewIntField("pollRate").Description("The rate in milliseconds on which we try to read data out of the plc.").Default(1000)).
	Field(service.NewBoolField("listAllTags").Description("You can use this option to list all available Tags, but only specific controllers support this method.").Default(false)).
	Field(service.NewBoolField("useMultiRead").Description("You can use this option to increase the reading time, but be aware that only specific controllers support this method.").Default(true)).
	Field(service.NewStringEnumField("messagingMode", "connected", "unconnected").
		Description(messagingModeDescription).
		Examples("connected", "unconnected").
		Optional()).
	Field(service.NewObjectListField("attributes",
		service.NewStringField("path").Description("The Path consists of the following: CIP-Class - CIP-Instance - CIP-Attribute, e.g. 1-1-1. They might vary based on which controller you're using."),
		service.NewStringField("type").Description("The type of the attribute you want to read: e.g. 'bool', 'int16', 'byte'."),
		service.NewStringField("alias").Description("You can set an alias so the data will be stored with this alias set as name via metadata.").Optional()).
		Description("")).
	Field(service.NewObjectListField("tags",
		service.NewStringField("name").Description("The tag name is usually provided by something like this: `Program:Gologix.MyTagSet.TestBool`"),
		service.NewStringField("type").Description("The type of the tag you want to read: e.g. 'bool', 'int16', 'byte'."),
		service.NewIntField("length").Description("The Length of the array, when specified as 'arrayof...'").Default(1),
		service.NewStringField("alias").Description("You can set an alias so the data will be stored with this alias set as name via metadata.").Optional()).
		Description("")).
	// The same refusals as startup, so that `benthos lint` refuses what the
	// input refuses when it starts: an element that is not a number from 0 to
	// 255, and then an odd count of numbers, where one number is one byte, so
	// counting the numbers counts the bytes. The element message does not
	// name allowOddLengthPath, because that escape hatch of the even-byte
	// guard would not help there. Benthos applies the field's default before
	// this rule runs, so the rule reads the same string the input receives:
	// "1,0" for a path left out, "" for a null one.
	LintRule(`
let path = this.path.string()
let elements = $path.split(",").map_each(e -> e.trim())
let numbers = $elements.all(e -> e.re_match("^[0-9]+$") && e.number().catch(256) <= 255)
let odd = $path != "" && $numbers && $elements.length() % 2 != 0
root = if $path != "" && !$numbers {
  "invalid CIP path %q: each element must be a number from 0 to 255".format($path)
} else if this.allowOddLengthPath.or(false) != true && $odd {
  "invalid CIP path %q: an odd count of numbers, but each number is one byte and a CIP path must be an even number of bytes (the ordinary case is a port followed by a slot, e.g. '1,0'); if this path worked before, set allowOddLengthPath: true to send it anyway".format($path)
}
`)

// NewEthernetIPInput is the constructor function for EthernetIPInput. It parses the plugin configuration,
// establishes a connection with the Ethernet/IP device, and initializes the input plugin instance.
func NewEthernetIPInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	endpoint, err := conf.FieldString("endpoint")
	if err != nil {
		return nil, err
	}

	path, err := conf.FieldString("path")
	if err != nil {
		return nil, err
	}

	pollRate, err := conf.FieldInt("pollRate")
	if err != nil {
		return nil, err
	}

	listAllTags, err := conf.FieldBool("listAllTags")
	if err != nil {
		return nil, err
	}

	useMultiRead, err := conf.FieldBool("useMultiRead")
	if err != nil {
		return nil, err
	}

	allowOddLengthPath, err := conf.FieldBool("allowOddLengthPath")
	if err != nil {
		return nil, err
	}

	// messagingMode is deliberately given no Default: the Benthos idiom
	// NewStringEnumField(...).Default("connected").Optional() collapses an
	// absent field and a pinned one into the same parsed value, and the walk
	// needs the absence to stay expressible. An absent optional
	// field is read as the empty string; the enum's linting is
	// case-insensitive, so the value is lowercased to keep what passes the
	// lint and what the code compares in step.
	messagingMode := ""
	if conf.Contains("messagingMode") {
		messagingMode, err = conf.FieldString("messagingMode")
		if err != nil {
			return nil, err
		}
		messagingMode = strings.ToLower(messagingMode)

		switch messagingMode {
		case messagingModeConnected, messagingModeUnconnected:
		default:
			// the lint rejects these at startup; this guards a config that
			// reached the constructor without it, such as through ParseYAML
			return nil, fmt.Errorf("unsupported messagingMode %q: use 'connected' or 'unconnected'", messagingMode)
		}
	}

	attributesConf, err := conf.FieldObjectList("attributes")
	if err != nil {
		return nil, err
	}

	tagsConf, err := conf.FieldObjectList("tags")
	if err != nil {
		return nil, err
	}

	attributesItems, err := parseAttributes(attributesConf)
	if err != nil {
		return nil, err
	}

	tagsItems, err := parseTags(tagsConf)
	if err != nil {
		return nil, err
	}

	var allItems []*CIPReadItem
	allItems = append(allItems, attributesItems...)
	allItems = append(allItems, tagsItems...)

	// if you don't want to read any data lol
	if len(allItems) == 0 && !listAllTags {
		return nil, fmt.Errorf("no attributes or tags to read data from provided")
	}

	itemMap := make(map[string]any)
	if useMultiRead {
		itemMap, err = parseTagsIntoMap(tagsItems)
		if err != nil {
			return nil, err
		}
	}

	// The size check runs only on the unconnected transport, whose replies
	// are bounded: a connected configuration keeps today's behavior
	// unchanged, including items of more than 498 bytes of data that work
	// over a Large Forward Open at gologix's default 4000-byte connection
	// size. With messagingMode unset, the walk runs the same check before it
	// switches (descentGateError).
	if messagingMode == messagingModeUnconnected {
		err = refuseTagsOverUnconnectedBudget(allItems)
		if err != nil {
			return nil, err
		}
	}

	controller, err := parseController(endpoint, path)
	if err != nil {
		return nil, err
	}

	// The even-byte guard of the route path, in one branch with its escape
	// hatch. Connection_Path and Route_Path are Padded EPATHs (CIP Volume 1,
	// Edition 3.3, Tables 3-5.16 and 3-5.22), whose sizes are counted in
	// 16-bit words, and Appendix C-1.3 says "Each segment of a Padded Path
	// shall be 16-bit word aligned". C-1.4.1 (Port Segment) pads a
	// multi-byte link address "so that the length of the entire port
	// segment is an even number of bytes". In this syntax one element is
	// one byte, so a well-formed path never has an odd element count.
	//
	// gologix appends the Message Router path 20 02 24 01 after the route
	// path and declares the size as bytes ÷ 2. For "1,0,1" the wire reads
	// 01 00 | 01 20 | 02 24 | 01: a controller that follows CIP reads the
	// trailing 1 as a new port segment and refuses or misroutes the route.
	// Only a device that ignores the connection path ever accepted such a
	// path; allowOddLengthPath keeps that config running, and the user is
	// warned here, once, at startup.
	if size := controller.Path.Len(); size%2 != 0 {
		if !allowOddLengthPath {
			sizeWord := "bytes"
			if size == 1 {
				sizeWord = "byte"
			}
			return nil, fmt.Errorf("invalid CIP path %q: %d %s, but a CIP path must be an even number of bytes (the ordinary case is a port followed by a slot, e.g. '1,0'); if this path worked before, set allowOddLengthPath: true to send it anyway", path, size, sizeWord)
		}
		mgr.Logger().Warnf("allowOddLengthPath is set and path %q has an odd number of bytes: the input adds the Message Router address right after it, so a controller that follows CIP misreads the route. Set allowOddLengthPath back to false to restore the check.", path)
	}

	m := &EIPInput{
		Controller:    controller,
		Path:          path,
		PollRate:      time.Duration(pollRate) * time.Millisecond,
		ListAllTags:   listAllTags,
		UseMultiRead:  useMultiRead,
		MessagingMode: messagingMode,
		Log:           mgr.Logger(),

		// addresses to read data
		Items:   allItems,
		ItemMap: itemMap,

		// one count per read a poll drops on purpose, whatever Benthos's
		// own received counter then says
		Drops: mgr.Metrics().NewCounter("messages_dropped", "reason"),
	}

	return service.AutoRetryNacksBatched(m), nil
}

func init() {
	err := service.RegisterBatchInput(
		"ethernetip", EthernetIPConfigSpec,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			return NewEthernetIPInput(conf, mgr)
		},
	)
	if err != nil {
		panic(err)
	}
}

// newCIPClient returns a client with keep-alive off, because the poll loop
// already holds the session open, and with AutoConnect off, so that every
// reconnect goes through Connect and its session-handle reset. gologix's own
// reconnect inside a read would skip that reset and register the next session
// with the previous one's handle.
func (g *EIPInput) newCIPClient() CIPReader {
	timeout := g.socketTimeout
	if timeout == 0 {
		timeout = socketTimeoutDefault
	}

	// The transport is chosen here, where Connect builds the client. A
	// pinned mode builds its client once and never replaces it: a
	// reconnect goes through the same call on the same client, so an
	// unconnected input stays unconnected across reconnects instead of
	// sending a Forward Open on the first one, and a mode implemented as
	// "pick the transport at construction" could not see a reconnect,
	// because the constructor runs once per process. The walk replaces the
	// client when it switches; the transport it is on lives on the input.
	if g.unconnectedTransport() {
		// no RPI is set: pollRate spaces reads through the RPI of a CIP
		// connection, which this transport never opens, and the pause before
		// a reconnect lives in ReadBatch, which is transport-agnostic.
		return unconnected.NewClient(*g.Controller, timeout)
	}

	return gologixClient{&gologix.Client{
		Controller:         *g.Controller,
		VendorId:           vendorIdDefault,
		SerialNumber:       newOriginatorSerial(),
		ConnectionSize:     connSizeLargeDefault,
		AutoConnect:        false,
		KeepAliveAutoStart: false,
		KeepAliveFrequency: keepAliveFreq,
		KeepAliveProps:     []gologix.CIPAttribute{1, 2, 3, 4, 10},
		// this is the Request Packet Interval
		RPI:           g.PollRate,
		SocketTimeout: timeout,
		KnownTags:     make(map[string]gologix.KnownTag),
		Logger:        cipLogger{log: g.Log},
	}}
}

func (g *EIPInput) Connect(ctx context.Context) error {
	// ReadBatch gave up the unconnected session when the climb fell due, or
	// the poll that made it due dropped the session on its own way out.
	if g.climbDue() && (g.CIP == nil || !g.CIP.Connected()) {
		g.climbBack()
	}

	if g.CIP == nil {
		g.CIP = g.newCIPClient()
	}

	if g.CIP.Connected() {
		return nil
	}

	if g.pauseBeforeConnect {
		g.pauseBeforeConnect = false

		err := g.pause(ctx)
		if err != nil {
			return err
		}
	}

	// the wait the last refusal set. It is slept here, not returned as
	// service.NewErrBackOff: ErrBackOff has no Unwrap, and the specs read the
	// controller's status off Connect's error through refusalStatusOf.
	if g.refusalPause > 0 {
		pause := g.refusalPause
		g.refusalPause = 0

		err := g.pauseFor(ctx, pause)
		if err != nil {
			return err
		}
	}

	// pause may pick its timer when the context ended at the same time, and
	// gologix's Connect does not watch the context
	err := ctx.Err()
	if err != nil {
		return err
	}

	g.sessionDelivered = false

	// Benthos logs the returned error once per attempt
	err = g.CIP.Connect()
	if err != nil {
		// Only a Forward Open the controller answered with a CIP status gets
		// the hint, and is paced. A dial, RegisterSession or timeout failure
		// would fail an unconnected read too, and so would gologix's "forward
		// open failed" encapsulation error, whose 0x0064 case is a refused
		// RegisterSession (ENG-8436); none of them counts as a refusal, so a
		// PLC still booting does not burn the input's patience.
		if forwardOpenRefused(err) {
			g.refusals++

			// a route-path refusal is a persistent transient error: it clears
			// only once someone changes the path or the PLC's configuration,
			// so it waits the cap at once, and unconnected messaging would
			// send the same path, so the walk never descends on it. The
			// exception is a climb from unconnected reads that delivered:
			// they show the route works for them, so the walk switches back
			// to them (see climbAfterDelivery in walk.go).
			if routePathRefusal(err) && !g.walk.climbAfterDelivery {
				g.refusalPause = routePathPause(g.PollRate)

				return routePathRefusalError(err, g.refusals, g.refusalPause, g.Path)
			}

			g.refusalPause = refusalPause(g.PollRate, g.refusals)

			if g.MessagingMode != "" {
				// a pinned transport never walks
				return refusedForwardOpenError(err)
			}

			return g.walkRefused(err)
		}

		return err
	}

	// The transport granted the connect: any wait is spent. A granted
	// Forward Open also ends the run of refusals, even if the
	// device-properties read below drops the session, because the
	// controller did not refuse. An unconnected session the walk landed on
	// grants no Forward Open, so the run survives it (see walk).
	g.refusalPause = 0
	if !g.walk.onUnconnected {
		g.refusals = 0
		g.walkGranted()
	}

	// query once per input: a device that drops the session on these
	// queries would otherwise never get past Connect
	if !g.queriedDeviceProperties {
		g.queriedDeviceProperties = true

		// just an example which works for WAGO maybe reproducible for other devices
		err = g.logDeviceProperties()
		if err != nil {
			// gologix disconnects on a transport error; returning nil would
			// report a connection that is gone
			if !g.CIP.Connected() {
				return fmt.Errorf("lost connection while reading device properties: %w", err)
			}

			g.Log.Warnf("Unable to get device properties: %v", err)
		}
	}

	if g.unconnectedTransport() {
		// no CIP connection was opened on this transport, so the connected
		// line would say what did not happen: a session was registered, and
		// the tags are read over Unconnected Send — whether the transport
		// was pinned there or the walk landed on it
		g.Log.Infof("EIP unconnected session established at %s", g.Controller.IpAddress)
	} else {
		g.Log.Infof("EIP connection established at %s", g.Controller.IpAddress)
	}

	return nil
}

// refusedForwardOpenError wraps a refused Forward Open, whose text carries
// the controller's status, with unconnectedHint.
func refusedForwardOpenError(err error) error {
	return fmt.Errorf("the controller refused to open a CIP connection: %w. "+unconnectedHint,
		err, unconnectedDataBudget, unconnectedMessageLimit)
}

// forwardOpenRefused reports whether err carries a CIP status, which on
// the connect path means the controller refused the Forward Open.
func forwardOpenRefused(err error) bool {
	_, ok := refusalStatusOf(err)

	return ok
}

func (g *EIPInput) logDeviceProperties() error {
	vendorIDAttr, err := g.CIP.GetAttrSingle(1, 1, 1)
	if err != nil {
		return err
	}
	deviceTypeAttr, err := g.CIP.GetAttrSingle(1, 1, 2)
	if err != nil {
		return err
	}
	productCodeAttr, err := g.CIP.GetAttrSingle(1, 1, 3)
	if err != nil {
		return err
	}
	serialAttr, err := g.CIP.GetAttrSingle(1, 1, 6)
	if err != nil {
		return err
	}
	productNameAttr, err := g.CIP.GetAttrSingle(1, 1, 7)
	if err != nil {
		return err
	}

	vendorID, err := vendorIDAttr.Int16()
	if err != nil {
		return err
	}
	deviceType, err := deviceTypeAttr.Int16()
	if err != nil {
		return err
	}
	productCode, err := productCodeAttr.Int16()
	if err != nil {
		return err
	}
	serial, err := serialAttr.Uint32()
	if err != nil {
		return err
	}
	deviceName := decodeCIPString(attributePayload(productNameAttr))

	g.Log.Infof("EIP Device Information:")
	g.Log.Infof("    Device Name: %s", deviceName)
	g.Log.Infof("    Vendor ID: %v", vendorID)
	g.Log.Infof("    Device Type: %v", deviceType)
	g.Log.Infof("    Product Code: %v", productCode)
	g.Log.Infof("    Serial: %v", serial)

	return nil
}

func (g *EIPInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	// The poll this replaces reads nothing, so no value is lost: polls
	// sample, they do not subscribe.
	if g.climbDue() {
		g.disconnect()

		return nil, nil, service.ErrNotConnected
	}

	var msgs service.MessageBatch
	failed := 0
	// set when a failure was not a CIP status the controller answered with,
	// so the session itself may be at fault
	unexplained := false

	for _, item := range g.Items {
		err := ctx.Err()
		if err != nil {
			g.countDiscarded(msgs)
			return nil, nil, err
		}

		dataAsString, err := g.readTagsOrAttributes(item)
		if err != nil {
			if !g.CIP.Connected() || isTransportError(err) {
				g.Log.Errorf("Lost connection to EIP controller: %v", err)
				g.disconnect()
				g.emptyPoll()

				// the next Connect usually succeeds, so Benthos waits only
				// its fixed 100 ms, not its connect backoff: without a
				// pause, a PLC that drops every read would get many new
				// sessions per second, whatever the pollRate.
				// A session that delivered may have hit an idle timeout
				// behind a long pollRate, and pausing then would skip every
				// other poll.
				// The pause is in Connect, not here: Benthos reports the
				// lost connection only once ReadBatch returns.
				g.pauseBeforeConnect = !g.sessionDelivered

				g.countDiscarded(msgs)

				return nil, nil, service.ErrNotConnected
			}

			g.Log.Warnf("Skipping %s: %v", item.name(), err)
			if g.Drops != nil {
				g.Drops.Incr(1, "skipped_read")
			}
			failed++
			if !isControllerReply(err) {
				unexplained = true
			}
			continue
		}

		// convert the dataAsString into bytes
		dataAsBytes := []byte(dataAsString)

		// append the new message to the msgs slice
		msgs = append(msgs, CreateMessageFromValue(dataAsBytes, item))
	}

	if len(msgs) == 0 && failed > 0 {
		if !unexplained {
			// the controller answered every read, so the session works and
			// a reconnect would not change the answers. An empty batch is
			// not the end of the input: Benthos calls ReadBatch again after
			// its read backoff.
			g.Log.Warnf("No configured tag or attribute could be read: the controller answered every read with an error status, see the warning for each one above")
			g.emptyPoll()

			err := g.pause(ctx)
			if err != nil {
				return nil, nil, err
			}

			return nil, nil, nil
		}

		g.Log.Errorf("None of the %d configured items could be read, requesting reconnect", failed)
		g.disconnect()
		g.pauseBeforeConnect = true
		g.emptyPoll()

		return nil, nil, service.ErrNotConnected
	}

	if len(msgs) > 0 {
		g.sessionDelivered = true
		g.deliveredPoll()
	}

	err := g.pause(ctx)
	if err != nil {
		g.countDiscarded(msgs)
		return nil, nil, err
	}

	return msgs, func(_ context.Context, _ error) error {
		return nil
	}, nil
}

// countDiscarded counts the values a poll read and then did not hand to
// the pipeline, because the poll was interrupted: Benthos counts such a
// poll as no messages received, not as data lost, so the input counts its
// own drops. The per-item skip branch counts a skipped read itself, so a
// value that was never read never reaches msgs and is never counted here.
func (g *EIPInput) countDiscarded(msgs service.MessageBatch) {
	if len(msgs) > 0 && g.Drops != nil {
		g.Drops.Incr(int64(len(msgs)), "poll_interrupted")
	}
}

// pause waits one poll interval; see pauseFor.
func (g *EIPInput) pause(ctx context.Context) error {
	return g.pauseFor(ctx, g.PollRate)
}

// pauseFor waits d without holding a shutdown for the whole interval.
func (g *EIPInput) pauseFor(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
	}

	return nil
}

func (g *EIPInput) disconnect() {
	if g.CIP == nil || !g.CIP.Connected() {
		return
	}

	err := g.CIP.Disconnect()
	if err != nil {
		g.Log.Debugf("Disconnect failed: %v", err)
	}
}

func (g *EIPInput) Close(_ context.Context) error {
	g.disconnect()

	return nil
}
