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

// The values of messagingMode, per C4 of the stack's contracts: lowercase,
// declared as an enum so a typo is rejected at startup, and no default, so
// an unset field stays distinguishable from a pinned transport. Rung 10
// reads an unset field as connected and fail; rung 11 (ENG-8531) changes
// only what an unset field does, to walking the transports, and nothing a
// user wrote is rewritten.
const (
	messagingModeConnected   = "connected"
	messagingModeUnconnected = "unconnected"
)

// unconnectedHint is what the input appends to the error of a refused
// Forward Open: it names the field that reads the same controller without
// opening a CIP connection, and the ceiling that mode costs, so an operator
// at a controller that refuses every Forward Open learns the way out exists
// from the error they already see.
const unconnectedHint = "a controller that answers every Forward Open with a failure can be read without opening a CIP connection: set messagingMode: unconnected, which reads every tag as its own request and returns about 504 bytes per tag"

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
	// "unconnected", or "" when the field was left unset, which this rung
	// reads as connected and fail. It is exported only because the struct's
	// other configuration is.
	MessagingMode string

	// set once the device properties were queried, see Connect
	queriedDeviceProperties bool

	// set once the current session delivered a read, see ReadBatch
	sessionDelivered bool

	// set by ReadBatch when it gives up a session; the next Connect waits a
	// pollRate first, see ReadBatch
	pauseBeforeConnect bool

	// zero means socketTimeoutDefault; only tests set it
	socketTimeout time.Duration

	Log *service.Logger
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
		Description("How the input talks to the controller. 'connected' opens a CIP connection with a Forward Open request; 'unconnected' reads every tag as its own Unconnected Send request, without opening a CIP connection, which works at controllers that refuse every Forward Open. "+
			"Leave it unset to open a CIP connection. An unconnected reply carries about 504 bytes per tag, so a tag that needs more is refused at startup; a user-defined type or an Add-On Instruction, whose size lives in the controller, is not checked and fails per read instead, with the data that fit logged.").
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
	// absent field and a pinned one into the same parsed value, and rung 11
	// (ENG-8531) needs the absence to stay expressible. An absent optional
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
	}
	switch messagingMode {
	case "", messagingModeConnected, messagingModeUnconnected:
	default:
		// the enum rejects a typo at startup; this guards a value that
		// reached the constructor without the lint, such as through a
		// hand-built ParsedConfig
		return nil, fmt.Errorf("unsupported messagingMode %q: use 'connected' or 'unconnected'", messagingMode)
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
	// are bounded: a connected configuration keeps today's behaviour
	// unchanged, including items between 504 and 4000 bytes that work over a
	// Large Forward Open. It is a function over the items, not constructor
	// validation, because the cascade (ENG-8531) re-runs it per transport at
	// descent time.
	if messagingMode == messagingModeUnconnected {
		if err := refuseTagsOverUnconnectedCeiling(allItems, unconnectedReplyCeiling); err != nil {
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
// reconnect goes through Connect and gologixClient's cleanup. gologix's own
// reconnect inside a read would skip that cleanup and leak the session of a
// refused reconnect.
func (g *EIPInput) newCIPClient() CIPReader {
	timeout := g.socketTimeout
	if timeout == 0 {
		timeout = socketTimeoutDefault
	}

	// The transport is chosen here, where Connect builds the client, and the
	// client is built once and never replaced: a reconnect goes through the
	// same call on the same client, so an unconnected input stays unconnected
	// across reconnects instead of sending a Forward Open on the first one. A
	// mode implemented as "pick the transport at construction" cannot see a
	// reconnect, because the constructor runs once per process.
	if g.MessagingMode == messagingModeUnconnected {
		// no RPI is set: pollRate spaces reads through the RPI of a CIP
		// connection, which this transport never opens, and the pause before
		// a reconnect lives in ReadBatch, which is transport-agnostic.
		return unconnected.NewClient(*g.Controller, timeout)
	}

	return gologixClient{&gologix.Client{
		Controller:         *g.Controller,
		VendorId:           vendorIdDefault,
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
		// A Forward Open the controller answered with a CIP status is the one
		// error that messagingMode can fix, so it names the field and the
		// ceiling that mode costs. The signature is gologix's own text for a
		// refused Forward Open, which carries the controller's status ("bad
		// status on response status: Connection failure"), so the returned
		// error names it too. A dial failure, a RegisterSession failure, a
		// timeout and an encapsulation error are not refusals, and a
		// controller that refuses every Forward Open must not be drowned out
		// by hinting at every boot-time hiccup of a bridge that connects
		// fine once it is up. The encapsulation variant ("forward open
		// failed") is left out on purpose: its 0x0064 case is the artifact
		// of gologix ignoring a refused RegisterSession (ENG-8436), and
		// unconnected messaging needs that session too, so the hint would
		// point at a mode that fails the same way. When rung 5 (ENG-8525)
		// surfaces the connected transport's status through the C1 helper,
		// this detection reads the helper instead of the library's wording.
		if forwardOpenRefused(err) {
			return fmt.Errorf("the controller refused to open a CIP connection: %w. %s", err, unconnectedHint)
		}

		return err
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

	if g.MessagingMode == messagingModeUnconnected {
		// no CIP connection was opened on this transport, so the connected
		// line would say what did not happen: a session was registered, and
		// the tags are read over Unconnected Send
		g.Log.Infof("EIP unconnected session established at %s", g.Controller.IpAddress)
	} else {
		g.Log.Infof("EIP connection established at %s", g.Controller.IpAddress)
	}

	return nil
}

// forwardOpenRefused reports whether err is a Forward Open the controller
// answered with a CIP status, as gologix words it — the customer's
// controller answers every attempt with "bad status on response status:
// Connection failure". The text is pinned by the connect specs too
// (cipRefusal), so a gologix bump that rewords it fails CI here as well.
func forwardOpenRefused(err error) bool {
	return strings.Contains(err.Error(), "bad status on response")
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
	var msgs service.MessageBatch
	failed := 0

	for _, item := range g.Items {
		err := ctx.Err()
		if err != nil {
			return nil, nil, err
		}

		dataAsString, err := g.readTagsOrAttributes(item)
		if err != nil {
			if !g.CIP.Connected() || isTransportError(err) {
				g.Log.Errorf("Lost connection to EIP controller: %v", err)
				g.disconnect()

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

				return nil, nil, service.ErrNotConnected
			}

			g.Log.Warnf("Skipping %s: %v", item.name(), err)
			failed++
			continue
		}

		// convert the dataAsString into bytes
		dataAsBytes := []byte(dataAsString)

		// append the new message to the msgs slice
		msgs = append(msgs, CreateMessageFromValue(dataAsBytes, item))
	}

	if len(msgs) == 0 && failed > 0 {
		g.Log.Errorf("None of the %d configured items could be read, requesting reconnect", failed)
		g.disconnect()
		g.pauseBeforeConnect = true

		return nil, nil, service.ErrNotConnected
	}

	if len(msgs) > 0 {
		g.sessionDelivered = true
	}

	err := g.pause(ctx)
	if err != nil {
		return nil, nil, err
	}

	return msgs, func(_ context.Context, _ error) error {
		return nil
	}, nil
}

// pause spaces out polls without holding a shutdown for the whole interval
func (g *EIPInput) pause(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(g.PollRate):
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
