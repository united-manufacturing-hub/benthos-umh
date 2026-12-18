// Copyright 2026 UMH Systems GmbH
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

// This file is the whole of the OPC UA binding to the handshake engine: six
// methods, and the decisions that are OPC UA's rather than the engine's.
package opcua_plugin

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gopcua/opcua/id"
	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// An address is OPC UA's form of a unified address: what a script passes to
// read, write and call_method, for example { nodeId: "ns=2;s=Ready",
// dataType: "Boolean" }. A script writes OPC UA's own words, because a script
// is written against one machine; the engine above never sees them. [NodeID]
// is the grammar.
//
// For a method call the address carries both halves of the pair the Call
// service needs: objectID is the node the method lives on, and nodeID is the
// method itself.
//
// Only parseAddress makes one, so the node ids are parsed once, there. The
// strings are kept as the script wrote them, for error messages.
//
// [NodeID]: https://reference.opcfoundation.org/Core/Part3/v105/docs/8.2
type address struct {
	nodeID   string
	dataType string
	objectID string

	// accept names the statuses the script said it will take a value
	// under, by OPC UA's own names. nil when the address carried no
	// acceptStatusCodes; non-nil, possibly empty, when it did, because an
	// address that carried the field returns the same object shape from
	// every read.
	accept map[ua.StatusCode]bool

	node   *ua.NodeID // nodeID, parsed
	object *ua.NodeID // objectID, parsed; nil when the address has none
}

// A binding is one OPC UA connection, used by one handshake engine. It is not
// safe for concurrent use, which is what the engine promises it.
type binding struct {
	// client returns the OPC UA connection the binding runs on, read per
	// operation so a reconnect between two scripts is picked up. It returns
	// nil when the plugin is not connected. The indirection exists so tests
	// can hand the binding a machine that records every call in order.
	client func() opcuaClient

	log *service.Logger // may be nil
}

// opcuaClient is the slice of *opcua.Client the binding speaks through.
type opcuaClient interface {
	Read(ctx context.Context, req *ua.ReadRequest) (*ua.ReadResponse, error)
	Write(ctx context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error)
	Call(ctx context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error)
}

// A browser is a client that can browse the address space. *opcua.Client is
// one; the binding asks for the interface rather than assuming it, so a
// client that cannot browse keeps the Go-type mapping of method inputs.
// BrowseNext follows a result the server split into pages.
type browser interface {
	Browse(ctx context.Context, req *ua.BrowseRequest) (*ua.BrowseResponse, error)
	BrowseNext(ctx context.Context, req *ua.BrowseNextRequest) (*ua.BrowseNextResponse, error)
}

// newBinding binds the handshake engine to one OPC UA connection. The
// connection is read per operation, so the binding follows a reconnect and
// stays valid for the output's lifetime.
func newBinding(conn *OPCUAConnection) *binding {
	b := &binding{client: func() opcuaClient {
		// A nil *opcua.Client inside the interface would not compare equal
		// to nil in (*binding).conn, so it is turned into a nil interface
		// here.
		if conn == nil || conn.Client == nil {
			return nil
		}
		return conn.Client
	}}
	if conn != nil {
		b.log = conn.Log
	}
	return b
}

// The seam, checked at compile time rather than at the first write to a
// press. OPC UA has methods, so this binding also satisfies the optional half.
var (
	_ handshake.Binding[address] = (*binding)(nil)
	_ handshake.Caller[address]  = (*binding)(nil)
)

// Namespace is the word a script calls this protocol by: opcua.read,
// opcua.write.
func (b *binding) Namespace() string { return "opcua" }

// ParseAddress reads the object a script passed. What does not parse is a
// persistent fault: no retry makes a typo into an address. It performs no
// I/O.
func (b *binding) ParseAddress(raw map[string]any) (address, error) {
	return parseAddress(raw)
}

// parseAddress is ParseAddress, which needs no binding.
func parseAddress(raw map[string]any) (address, error) {
	if raw == nil {
		return address{}, persistentErr(`address is not an object, for example { nodeId: "ns=2;s=Ready", dataType: "Boolean" }`)
	}
	var a address
	var err error
	if a.nodeID, err = addressString(raw, "nodeId"); err != nil {
		return address{}, err
	}
	if a.nodeID == "" {
		return address{}, persistentErr(`address has no nodeId, for example { nodeId: "ns=2;s=Ready" }`)
	}
	if a.node, err = ua.ParseNodeID(a.nodeID); err != nil {
		return address{}, persistentErr("nodeId %q is not a node id: %v", a.nodeID, err)
	}
	if a.dataType, err = addressString(raw, "dataType"); err != nil {
		return address{}, err
	}
	if a.dataType != "" && !isSupportedDataType(a.dataType) {
		return address{}, unsupportedDataTypeErr(a.dataType)
	}
	if a.objectID, err = addressString(raw, "objectId"); err != nil {
		return address{}, err
	}
	if a.objectID != "" {
		if a.object, err = ua.ParseNodeID(a.objectID); err != nil {
			return address{}, persistentErr("objectId %q is not a node id: %v", a.objectID, err)
		}
	}
	if a.accept, err = acceptedStatuses(raw); err != nil {
		return address{}, err
	}
	if err = refuseUnknownKeys(raw); err != nil {
		return address{}, err
	}
	return a, nil
}

// addressKeys are the fields an address takes. A key outside this set is
// refused rather than ignored: a misspelled acceptStatusCodes read as
// nothing leaves the script failing every read while its author is looking
// at the option they thought they had set.
var addressKeys = map[string]bool{
	"nodeId": true, "dataType": true, "objectId": true, "acceptStatusCodes": true,
}

func refuseUnknownKeys(raw map[string]any) error {
	unknown := make([]string, 0, len(raw))
	for key := range raw {
		if !addressKeys[key] {
			unknown = append(unknown, strconv.Quote(key))
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return persistentErr("address has the unknown field %s: it takes nodeId, dataType, objectId and acceptStatusCodes",
		strings.Join(unknown, ", "))
}

// acceptedStatuses reads acceptStatusCodes: the OPC UA statuses the script
// will take a value under. It returns nil when the address does not carry
// the field, and a map, possibly empty, when it does.
//
// Only an Uncertain status can be named. A Good one is already a value, and
// the specification requires a server to send no value with a Bad one, so
// naming either is a mistake worth saying out loud rather than a setting
// that quietly does nothing.
func acceptedStatuses(raw map[string]any) (map[ua.StatusCode]bool, error) {
	v, exists := raw["acceptStatusCodes"]
	if !exists || v == nil {
		return nil, nil
	}
	list, ok := v.([]any)
	if !ok {
		return nil, persistentErr(
			`address field "acceptStatusCodes" is %T, not a list of status names, for example ["UncertainSensorNotAccurate"]`, v)
	}
	accept := make(map[ua.StatusCode]bool, len(list))
	for i, item := range list {
		name, ok := item.(string)
		if !ok {
			return nil, persistentErr(
				`acceptStatusCodes[%d] is %T, not a status name, for example "UncertainSensorNotAccurate"`, i, item)
		}
		code, known := statusByName(name)
		switch {
		case !known:
			return nil, persistentErr(
				"acceptStatusCodes names %q, which is not an OPC UA status code: the failed read's error names the one you want", name)
		case !isUncertainStatus(code):
			return nil, persistentErr(
				"acceptStatusCodes names %q, which is not an Uncertain status: a Good status already returns its value, and a Bad status carries none", name)
		}
		accept[code] = true
	}
	return accept, nil
}

// addressString reads one string field of an address object, refusing the
// fields that are present but not strings.
func addressString(raw map[string]any, key string) (string, error) {
	v, exists := raw[key]
	if !exists || v == nil {
		return "", nil
	}
	s, ok := v.(string)
	if !ok {
		return "", persistentErr("address field %q is %T, not a string", key, v)
	}
	return s, nil
}

// Describe renders an address the way an OPC UA engineer writes one, so an
// error names something they can paste into a client.
func (b *binding) Describe(a address) string {
	return a.nodeID + typeSuffix(a.dataType)
}

// An opError is a Read, Write or Call that failed, naming the operation and
// the address once, around whatever went wrong. Whether it is persistent is
// the wrapped error's to say: errors.Is finds handshake.ErrPersistent through
// it.
type opError struct {
	op   string // "read", "write" or "call"
	addr string // the address, as Describe renders it
	err  error
}

func (e *opError) Error() string { return e.op + " " + e.addr + ": " + e.err.Error() }
func (e *opError) Unwrap() error { return e.err }

// opErr wraps err in an opError, or returns nil for nil.
func (b *binding) opErr(op string, a address, err error) error {
	if err == nil {
		return nil
	}
	return &opError{op: op, addr: b.Describe(a), err: err}
}

// Read returns the node's value. Only a Good status returns it, unless the
// address named the status under acceptStatusCodes. An Uncertain value may
// be wrong, and a script must not decide from one without saying so; a Bad
// status carries no value at all, because the specification requires the
// server to send none.
func (b *binding) Read(ctx context.Context, a address) (handshake.ReadResponse, error) {
	value, err := b.read(ctx, a)
	if err != nil {
		return handshake.ReadResponse{}, b.opErr("read", a, err)
	}
	return handshake.ReadResponse{Value: value}, nil
}

func (b *binding) read(ctx context.Context, a address) (any, error) {
	// A wait's check must never confirm from a non-Good reading, and an
	// address that names acceptStatusCodes hands the check one. So the
	// address is refused there, before anything is sent: a wait polls for a
	// state, and a status that holds is not one it can wait through.
	if a.accept != nil && handshake.InWait(ctx) {
		return nil, persistentErr(
			"acceptStatusCodes cannot be used on a wait_until address: a wait confirms only from a Good reading. " +
				"Read the node with opcua.read to take its value under an accepted status")
	}
	c, err := b.conn()
	if err != nil {
		return nil, err
	}
	resp, err := c.Read(ctx, &ua.ReadRequest{
		NodesToRead: []*ua.ReadValueID{{NodeID: a.node, AttributeID: ua.AttributeIDValue}},
	})
	if err != nil {
		return nil, requestErr(err)
	}
	if len(resp.Results) == 0 || resp.Results[0] == nil {
		return nil, errNoResult
	}
	dv := resp.Results[0]
	// The low 16 bits of a status carry the DataValue's info bits, such as
	// the limit and overflow flags, not the condition. The condition is what
	// acceptStatusCodes names and what the classification below reads, so
	// both see the base code.
	status := baseStatus(dv.Status)
	if !isGoodStatus(status) && !a.accept[status] {
		if handshake.InWait(ctx) && isUncertainStatus(status) && !clearingStatuses[status] {
			return nil, waitHoldsErr(a, status)
		}
		return nil, readStatusErr(a, status)
	}
	value, err := variantToValue(dv.Value)
	if err != nil {
		return nil, err
	}
	if a.accept == nil {
		return value, nil
	}
	// An address that named any status answers the same shape every time,
	// Good reads included. A shape that followed the status could not be
	// written against: the script would have to test which one it got.
	return map[string]any{"value": value, "status": statusName(status)}, nil
}

// statusInfoBits are the low 16 bits of a StatusCode: the info type and the
// flags it carries (Part 4, 7.39), which qualify a condition without
// changing it. Every code the specification defines has them clear.
const statusInfoBits = ua.StatusCode(0xFFFF)

// baseStatus is code without its info bits, the condition alone.
func baseStatus(code ua.StatusCode) ua.StatusCode { return code &^ statusInfoBits }

// Write sends one value, converted to the address's declared type. A value
// that will not convert, or a status the server gives again for the same
// request, such as BadTypeMismatch, is marked [handshake.ErrPersistent];
// transport faults are not.
func (b *binding) Write(ctx context.Context, a address, value any) error {
	return b.opErr("write", a, b.write(ctx, a, value))
}

func (b *binding) write(ctx context.Context, a address, value any) error {
	c, err := b.conn()
	if err != nil {
		return err
	}
	if a.dataType == "" {
		return persistentErr("address has no dataType to convert the value to")
	}
	variant, err := convertValue(a.dataType, value)
	if err != nil {
		return err
	}
	resp, err := c.Write(ctx, &ua.WriteRequest{
		NodesToWrite: []*ua.WriteValue{{
			NodeID:      a.node,
			AttributeID: ua.AttributeIDValue,
			Value:       &ua.DataValue{Value: variant, EncodingMask: ua.DataValueValue},
		}},
	})
	if err != nil {
		return requestErr(err)
	}
	if len(resp.Results) == 0 {
		return errNoResult
	}
	code := resp.Results[0]
	if !isGoodStatus(code) {
		return statusErr(code)
	}
	b.noteGoodSubStatus("write", a, code)
	return nil
}

// Call invokes an OPC UA method, the method being a.nodeID on a.objectID, and
// returns its output arguments in the order the server declares them. The
// same split of persistent and transient applies, with the method's own
// status taking the place of the write's.
func (b *binding) Call(ctx context.Context, a address, inputs []any) (handshake.CallResponse, error) {
	outputs, err := b.call(ctx, a, inputs)
	if err != nil {
		return handshake.CallResponse{}, b.opErr("call", a, err)
	}
	return handshake.CallResponse{Outputs: outputs}, nil
}

func (b *binding) call(ctx context.Context, a address, inputs []any) ([]any, error) {
	c, err := b.conn()
	if err != nil {
		return nil, err
	}
	if a.object == nil {
		return nil, persistentErr(`address has no objectId, the node the method lives on, for example { nodeId: "ns=2;s=Start", objectId: "ns=2;s=Machine" }`)
	}
	// A strict server, opc-plc among them, refuses a call whose variants are
	// not the types the method declares, so each input is converted to its
	// declared type. An input without one keeps the Go-type mapping, which a
	// lenient server accepts. A call without inputs has nothing to convert,
	// so it skips the lookup.
	var types []string
	if len(inputs) > 0 {
		if types, err = b.declaredInputTypes(ctx, c, a); err != nil {
			return nil, err
		}
	}
	args := make([]*ua.Variant, len(inputs))
	for i, input := range inputs {
		var dataType string
		if i < len(types) {
			dataType = types[i]
		}
		if args[i], err = inputVariant(dataType, input); err != nil {
			return nil, fmt.Errorf("input %d%s: %w", i, typeSuffix(dataType), err)
		}
	}
	result, err := c.Call(ctx, &ua.CallMethodRequest{
		ObjectID:       a.object,
		MethodID:       a.node,
		InputArguments: args,
	})
	if err != nil {
		return nil, requestErr(err)
	}
	if !isGoodStatus(result.StatusCode) {
		return nil, statusErr(result.StatusCode)
	}
	b.noteGoodSubStatus("call", a, result.StatusCode)
	outputs := make([]any, len(result.OutputArguments))
	for i, variant := range result.OutputArguments {
		if outputs[i], err = variantToValue(variant); err != nil {
			return nil, fmt.Errorf("output %d: %w", i, err)
		}
	}
	return outputs, nil
}

// inputVariant converts one method input: to dataType when the method
// declares one the binding converts, by its Go type otherwise.
func inputVariant(dataType string, input any) (*ua.Variant, error) {
	if dataType == "" {
		return variantForValue(input)
	}
	return convertValue(dataType, input)
}

// typeSuffix renders a declared type after what it is declared on, as
// Describe does, or nothing when there is none.
func typeSuffix(dataType string) string {
	if dataType == "" {
		return ""
	}
	return " (" + dataType + ")"
}

// declaredInputTypes returns the types the method at a declares for its
// inputs, in declaration order, with "" for an input the binding cannot
// convert to its declared type. It returns nil, and Call then maps every
// input by its Go type, when the client cannot browse, when the method
// declares no InputArguments, or when the declaration cannot be read for good
// (a persistent fault, such as a server without the Browse service). A
// lookup that failed for a reason a retry can fix, such as a lost
// connection, is returned as a transient error, and no call is sent: the
// Go-type mapping would send a strict server variants it refuses.
func (b *binding) declaredInputTypes(ctx context.Context, c opcuaClient, a address) ([]string, error) {
	bc, ok := c.(browser)
	if !ok {
		return nil, nil
	}
	property, err := inputArgumentsNode(ctx, bc, a.node)
	if errors.Is(err, errNoInputArguments) {
		return nil, nil
	}
	var types []string
	if err == nil {
		types, err = argumentTypes(ctx, c, property)
	}
	if err != nil {
		if !errors.Is(err, handshake.ErrPersistent) {
			return nil, fmt.Errorf("look up the method's input types: %w", err)
		}
		b.log.Debugf("call %s: inputs keep the Go-type mapping: %v", b.Describe(a), err)
		return nil, nil
	}
	return types, nil
}

// errNoInputArguments is a method that declares no InputArguments property.
var errNoInputArguments = errors.New("the method has no InputArguments property")

// maxBrowsePages bounds how many BrowseNext pages the lookup follows, so a
// server that keeps returning continuation points cannot hold a call that
// has no deadline. A method has a handful of properties; a real server fits
// them on the first page.
const maxBrowsePages = 16

// inputArgumentsNode finds the InputArguments property of a method,
// following the continuation points of a server that pages its references,
// and releasing the one it no longer needs once the property is found.
func inputArgumentsNode(ctx context.Context, bc browser, method *ua.NodeID) (*ua.NodeID, error) {
	resp, err := bc.Browse(ctx, &ua.BrowseRequest{
		NodesToBrowse: []*ua.BrowseDescription{{
			NodeID:          method,
			BrowseDirection: ua.BrowseDirectionForward,
			ReferenceTypeID: ua.NewNumericNodeID(0, id.HasProperty),
			IncludeSubtypes: true,
			ResultMask:      uint32(ua.BrowseResultMaskAll),
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("browse the method: %w", requestErr(err))
	}
	results := resp.Results
	for page := 0; ; page++ {
		if len(results) == 0 || results[0] == nil {
			// Unlike an operation's missing result, which is transient, a
			// lookup that keeps coming back empty must not block every
			// call: it is persistent, and the inputs keep the Go-type
			// mapping.
			return nil, persistentError{fmt.Errorf("browse the method: %w", errNoResult)}
		}
		result := results[0]
		if !isGoodStatus(result.StatusCode) {
			return nil, fmt.Errorf("browse the method: %w", statusErr(result.StatusCode))
		}
		for _, ref := range result.References {
			if ref != nil && isStandardInputArguments(ref.BrowseName) && ref.NodeID != nil {
				if len(result.ContinuationPoint) > 0 {
					releaseContinuationPoint(ctx, bc, result.ContinuationPoint)
				}
				return ref.NodeID.NodeID, nil
			}
		}
		if len(result.ContinuationPoint) == 0 {
			return nil, errNoInputArguments
		}
		if page+1 >= maxBrowsePages {
			releaseContinuationPoint(ctx, bc, result.ContinuationPoint)
			return nil, persistentErr("browse the method: no InputArguments in the first %d pages", maxBrowsePages)
		}
		next, err := bc.BrowseNext(ctx, &ua.BrowseNextRequest{
			ContinuationPoints: [][]byte{result.ContinuationPoint},
		})
		if err != nil {
			// A failed request leaves the point's state unknown: the server
			// may still hold it. Releasing one it already freed is harmless.
			releaseContinuationPoint(ctx, bc, result.ContinuationPoint)
			return nil, fmt.Errorf("browse the method's next page: %w", requestErr(err))
		}
		results = next.Results
	}
}

// isStandardInputArguments reports whether a browse name is the standard
// InputArguments property, 0:InputArguments. A vendor may put a property of
// the same name in its own namespace, and that one holds whatever the vendor
// chose, not the argument list.
func isStandardInputArguments(name *ua.QualifiedName) bool {
	return name != nil && name.NamespaceIndex == 0 && name.Name == "InputArguments"
}

// releaseTimeout bounds the release of a continuation point. The release
// runs on its own clock, because the lookup often gives up on the point
// exactly when its context has ended, and a release sent on that context
// would never leave the client. It is short, so a server that does not
// answer the release holds the call up by this much at most.
const releaseTimeout = 500 * time.Millisecond

// releaseContinuationPoint tells the server to free a continuation point the
// lookup will not follow. A server holds only a few per session, so an
// abandoned one could starve the next browse until it times out. Its failure
// changes nothing for the call, so it is not returned.
func releaseContinuationPoint(ctx context.Context, bc browser, point []byte) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTimeout)
	defer cancel()
	_, _ = bc.BrowseNext(ctx, &ua.BrowseNextRequest{
		ReleaseContinuationPoints: true,
		ContinuationPoints:        [][]byte{point},
	})
}

// argumentTypes reads an InputArguments property and returns the type name
// of each argument, or "" for an array argument or a type the binding does
// not convert. An array has no single value form, so its declared element
// type cannot guide the conversion. A property that holds no argument list
// is persistent: the server would answer the same way again.
func argumentTypes(ctx context.Context, c opcuaClient, property *ua.NodeID) ([]string, error) {
	resp, err := c.Read(ctx, &ua.ReadRequest{NodesToRead: []*ua.ReadValueID{
		{NodeID: property, AttributeID: ua.AttributeIDValue},
	}})
	if err != nil {
		return nil, fmt.Errorf("read InputArguments: %w", requestErr(err))
	}
	if len(resp.Results) == 0 || resp.Results[0] == nil {
		// Persistent, as in inputArgumentsNode.
		return nil, persistentError{fmt.Errorf("read InputArguments: %w", errNoResult)}
	}
	if !isGoodStatus(resp.Results[0].Status) {
		return nil, fmt.Errorf("read InputArguments: %w", statusErr(resp.Results[0].Status))
	}
	if resp.Results[0].Value == nil {
		return nil, persistentErr("read InputArguments: no value")
	}
	eos, ok := resp.Results[0].Value.Value().([]*ua.ExtensionObject)
	if !ok {
		return nil, persistentErr("InputArguments is %T, not an argument list", resp.Results[0].Value.Value())
	}
	types := make([]string, len(eos))
	for i, eo := range eos {
		var arg *ua.Argument
		if eo != nil {
			arg, _ = eo.Value.(*ua.Argument)
		}
		if arg == nil || arg.DataType == nil {
			return nil, persistentErr("InputArguments entry %d is not an argument", i)
		}
		if arg.ValueRank < 0 { // a scalar
			types[i] = dataTypeName(arg.DataType)
		}
	}
	return types, nil
}

// noteGoodSubStatus logs a Good status that is not plain Good. The server
// accepted the operation, so the run goes on, but GoodClamped means the
// machine now holds a different number from the one the script sent, and
// GoodCompletesAsynchronously means it has not reached the device yet.
// Neither is a failure and neither should pass unsaid.
func (b *binding) noteGoodSubStatus(op string, a address, code ua.StatusCode) {
	if code == ua.StatusOK || code == ua.StatusGood || b.log == nil {
		return
	}
	b.log.Infof("%s %s: the server answered %s", op, b.Describe(a), statusName(code))
}

// conn returns the connection the next operation runs on. A missing
// connection is transient: the plugin reconnects, and the flow may ask again.
func (b *binding) conn() (opcuaClient, error) {
	if b.client == nil {
		return nil, errors.New("opcua: the binding has no connection")
	}
	c := b.client()
	if c == nil {
		return nil, errors.New("opcua: not connected")
	}
	return c, nil
}

// errNoResult is a response without the one result the request asked for.
// It is transient: nothing says the server would answer the same way again.
var errNoResult = errors.New("the server returned no result")

const (
	// statusSeverityMask reads the two bits that say how a status went: 00
	// Good, 01 Uncertain, 10 Bad.
	statusSeverityMask = ua.StatusCode(0xC0000000)
	// statusSeverityGood is the severity bits of a Good status.
	statusSeverityGood = ua.StatusCode(0)
	// statusSeverityUncertain is the severity bits of an Uncertain status.
	statusSeverityUncertain = ua.StatusCode(0x40000000)
)

// isGoodStatus reports whether the server answered Good, including a Good
// with a sub-code such as GoodLocalOverride. Uncertain is not Good: its value
// may be wrong, so it fails like Bad.
func isGoodStatus(code ua.StatusCode) bool {
	return code&statusSeverityMask == statusSeverityGood
}

// recurringStatuses are the ones the server will give again for the same
// request, so repeating cannot fix them. The rule applied: would the server
// answer the same way if this request were sent again unchanged? Transport
// faults, timeouts, session losses and overload are absent on purpose; those
// are the ones a retry can fix. Every entry carries its reason in
// TestStatusErr_MarksRecurringStatusesPersistent, which refuses a map entry
// without a row there.
var recurringStatuses = map[ua.StatusCode]bool{
	ua.StatusBadTypeMismatch:       true,
	ua.StatusBadNodeIDUnknown:      true,
	ua.StatusBadNodeIDInvalid:      true,
	ua.StatusBadAttributeIDInvalid: true,
	ua.StatusBadIndexRangeInvalid:  true,
	ua.StatusBadIndexRangeNoData:   true,
	ua.StatusBadNotWritable:        true,
	ua.StatusBadNotReadable:        true,
	ua.StatusBadOutOfRange:         true,
	ua.StatusBadNotSupported:       true,
	ua.StatusBadNotFound:           true,
	ua.StatusBadObjectDeleted:      true,
	ua.StatusBadWriteNotSupported:  true,
	ua.StatusBadUserAccessDenied:   true,
	ua.StatusBadServiceUnsupported: true,
	ua.StatusBadMethodInvalid:      true,
	ua.StatusBadArgumentsMissing:   true,
	ua.StatusBadInvalidArgument:    true,
	ua.StatusBadTooManyArguments:   true,
}

// requestErr classifies an error the request as a whole failed with, by its
// status without the info bits. A
// server that refuses the whole request, for example with
// BadServiceUnsupported, returns its status as the error, and that status is
// classed like a per-node one; anything else is a transport fault and stays
// transient.
func requestErr(err error) error {
	var code ua.StatusCode
	if errors.As(err, &code) && recurringStatuses[baseStatus(code)] {
		// The marker wraps err itself, so whatever err said around the
		// status stays reachable.
		return persistentError{err}
	}
	return err
}

// clearingStatuses are the Uncertain statuses that go away on their own once
// the plant does: the thing feeding the node comes back, and the next read is
// Good. Every other Uncertain status describes a condition that holds until a
// person changes something at the server, so an unlisted one is treated as
// holding. None of the Uncertain codes is defined by the specification as
// clearing, so the conservative default is the one that fails fast and tells
// the user which status to name.
var clearingStatuses = map[ua.StatusCode]bool{
	ua.StatusUncertainNoCommunicationLastUsableValue: true,
	ua.StatusUncertainLastUsableValue:                true,
	ua.StatusUncertain:                               true,
}

// waitingStatuses are the Bad statuses that mean the first value has not
// arrived from the device yet. The specification puts that state in Bad, not
// in Uncertain: Part 8 maps the fieldbus waiting state to Bad_NoCommunication,
// and open62541 answers BadWaitingForInitialData for a value not yet
// received. They are what a wait exists to poll through.
var waitingStatuses = map[ua.StatusCode]bool{
	ua.StatusBadWaitingForInitialData: true,
	ua.StatusBadNoCommunication:       true,
}

// readStatusErr turns a status the server answered a read with into the
// error the script and the log see. It names the status and the one remedy
// that applies to it, because the product has already decided which that is
// and a user who has to look it up has been handed that work back.
func readStatusErr(a address, code ua.StatusCode) error {
	return withStatus(code, readStatusMessage(a, code))
}

// waitHoldsErr is readStatusErr for a wait that read a status that holds.
// The remedy readStatusErr names, acceptStatusCodes, is one a wait refuses,
// so this one sends the script to opcua.read instead.
func waitHoldsErr(a address, code ua.StatusCode) error {
	name := statusName(code)
	return withStatus(code, noReadingErr("%w",
		persistentErr(
			"the server returned status %s. Only a Good status returns a value.\n"+
				"This status holds until the condition at the server changes, so waiting will not clear it.\n"+
				"A wait confirms only from a Good reading. To read the value under this status, read the node and name the status:\n\n"+
				"    opcua.read({ nodeId: %q, acceptStatusCodes: [%q] })",
			name, a.nodeID, name)))
}

// readStatusMessage is the sentence readStatusErr wraps, split out so the
// status code is attached in one place.
func readStatusMessage(a address, code ua.StatusCode) error {
	name := statusName(code)
	switch {
	case isUncertainStatus(code) && clearingStatuses[code]:
		return noReadingErr(
			"the server returned status %s. Only a Good status returns a value.\n"+
				"This status normally clears by itself. Wait for the node instead of reading it:\n"+
				"wait_until re-reads until the status is Good and your check passes, or the timeout runs out.\n\n"+
				"    opcua.wait_until({ nodeId: %q }, v => v === true, 5000)",
			name, a.nodeID)
	case isUncertainStatus(code):
		return noReadingErr("%w",
			persistentErr(
				"the server returned status %s. Only a Good status returns a value.\n"+
					"This status holds until the condition at the server changes, so waiting will not clear it.\n"+
					"To read the value under this status, name the status on the address:\n\n"+
					"    { nodeId: %q, acceptStatusCodes: [%q] }",
				name, a.nodeID, name))
	case waitingStatuses[code]:
		return noReadingErr(
			"the server returned status %s. A Bad status carries no value.\n"+
				"The device has not sent its first value yet, and this clears when it does. Wait for the node instead of reading it:\n"+
				"wait_until re-reads until the status is Good and your check passes, or the timeout runs out.\n\n"+
				"    opcua.wait_until({ nodeId: %q }, v => v === true, 5000)",
			name, a.nodeID)
	case recurringStatuses[code]:
		return persistentErr("the server returned status %s. A Bad status carries no value.", name)
	default:
		return fmt.Errorf("the server returned status %s. A Bad status carries no value", name)
	}
}

// A statusError keeps the status reachable through errors.Is while the
// message stays the one we wrote. gopcua's own text for a code is a
// sentence of its own, and appending it would say the same thing twice.
type statusError struct {
	code ua.StatusCode
	err  error
}

func (e statusError) Error() string   { return e.err.Error() }
func (e statusError) Unwrap() []error { return []error{e.err, e.code} }

// withStatus attaches the status a message is about.
func withStatus(code ua.StatusCode, err error) error {
	return statusError{code: code, err: err}
}

// isUncertainStatus reports whether the severity bits say Uncertain: the
// server answered, and what it answered may be wrong.
func isUncertainStatus(code ua.StatusCode) bool {
	return code&statusSeverityMask == statusSeverityUncertain
}

// statusName is the status as the OPC UA specification writes it, which is
// also what a script puts in acceptStatusCodes and what a vendor's client
// shows. gopcua's name carries a Status prefix no specification page has,
// and spells the three initialisms in Go's style.
func statusName(code ua.StatusCode) string {
	if d, ok := ua.StatusCodes[code]; ok && d.Name != "" {
		return specSpelling.Replace(strings.TrimPrefix(d.Name, "Status"))
	}
	return fmt.Sprintf("0x%08X", uint32(code))
}

// specSpelling turns gopcua's initialisms into the specification's, as in
// BadNodeIDUnknown to BadNodeIdUnknown. Both spellings are accepted when
// reading a name back, so a name copied from either source works.
var specSpelling = strings.NewReplacer("ID", "Id", "TCP", "Tcp", "URI", "Uri", "URL", "Url")

// statusByName is statusName backwards, for reading acceptStatusCodes.
func statusByName(name string) (ua.StatusCode, bool) {
	code, ok := statusCodeByName[name]
	return code, ok
}

// statusCodeByName indexes gopcua's table, which is keyed by code, under
// both the specification's spelling and gopcua's own.
var statusCodeByName = func() map[string]ua.StatusCode {
	byName := make(map[string]ua.StatusCode, 2*len(ua.StatusCodes))
	for code, desc := range ua.StatusCodes {
		name := strings.TrimPrefix(desc.Name, "Status")
		if name == "" {
			continue
		}
		byName[name] = code
		byName[specSpelling.Replace(name)] = code
	}
	return byName
}()

// statusErr returns a status the server sent as an error, marking the ones
// it will give again persistent. The info bits qualify a status without
// changing it, so the lookup ignores them, as the read path does.
func statusErr(code ua.StatusCode) error {
	if recurringStatuses[baseStatus(code)] {
		return persistentError{code}
	}
	return code
}

// A persistentError marks a fault that repeating cannot fix: errors.Is
// matches it to handshake.ErrPersistent. It adds nothing to the text, so the
// marker does not land in the middle of a message.
type persistentError struct{ err error }

func (e persistentError) Error() string        { return e.err.Error() }
func (e persistentError) Unwrap() error        { return e.err }
func (e persistentError) Is(target error) bool { return target == handshake.ErrPersistent }

// persistentErr builds a fault that repeating cannot fix.
func persistentErr(format string, args ...any) error {
	return persistentError{fmt.Errorf(format, args...)}
}

// A noReadingError marks a read the machine answered without a reading in
// it: errors.Is matches it to handshake.ErrNoReading, and to
// handshake.ErrPersistent as well when the error it wraps is one. Like
// persistentError it adds no text, so the marker never lands in the middle
// of a message.
type noReadingError struct{ err error }

func (e noReadingError) Error() string        { return e.err.Error() }
func (e noReadingError) Unwrap() error        { return e.err }
func (e noReadingError) Is(target error) bool { return target == handshake.ErrNoReading }

// noReadingErr builds a read the machine answered with no reading in it.
func noReadingErr(format string, args ...any) error {
	return noReadingError{fmt.Errorf(format, args...)}
}

// maxShownValue bounds how much of a value an error quotes. The error is
// logged and can be shipped off the host, so a large or sensitive value is
// cut short rather than copied into the log whole.
const maxShownValue = 128

// clipped renders a value for an error message, cut to maxShownValue bytes.
func clipped(value any) string {
	s := fmt.Sprint(value)
	if len(s) <= maxShownValue {
		return s
	}
	return fmt.Sprintf("%s…(%d bytes)", s[:maxShownValue], len(s))
}

// A uaType is one OPC UA built-in type a script may declare on an address.
type uaType struct {
	name string
	id   ua.TypeID
	// conv converts a script value to the Go value ua.NewVariant encodes as
	// this type, refusing what does not fit it.
	conv func(value any) (any, error)
}

// uaTypes are the types the binding converts, in TypeID order. The
// nodeMappings of the read-back path accept the same names, but convert with
// their own convertToVariant: a type added here is also accepted in
// nodeMappings, so convertToVariant must support it too.
// TestSupportedDataTypeNames_ArePinned fails until both are updated.
var uaTypes = []uaType{
	{"Boolean", ua.TypeIDBoolean, boolValue},
	{"SByte", ua.TypeIDSByte, signed[int8]},
	{"Byte", ua.TypeIDByte, unsigned[uint8]},
	{"Int16", ua.TypeIDInt16, signed[int16]},
	{"UInt16", ua.TypeIDUint16, unsigned[uint16]},
	{"Int32", ua.TypeIDInt32, signed[int32]},
	{"UInt32", ua.TypeIDUint32, unsigned[uint32]},
	{"Int64", ua.TypeIDInt64, signed[int64]},
	{"UInt64", ua.TypeIDUint64, unsigned[uint64]},
	{"Float", ua.TypeIDFloat, float32Value},
	{"Double", ua.TypeIDDouble, doubleValue},
	{"String", ua.TypeIDString, stringValue},
	{"DateTime", ua.TypeIDDateTime, dateTimeValue},
}

// lookupType returns the uaType called name.
func lookupType(name string) (uaType, bool) {
	for _, t := range uaTypes {
		if t.name == name {
			return t, true
		}
	}
	return uaType{}, false
}

// isSupportedDataType reports whether name is an OPC UA type a dataType may
// name.
func isSupportedDataType(name string) bool {
	_, ok := lookupType(name)
	return ok
}

// supportedDataTypeNames returns the names a dataType may take, in TypeID
// order.
func supportedDataTypeNames() []string {
	names := make([]string, len(uaTypes))
	for i, t := range uaTypes {
		names[i] = t.name
	}
	return names
}

// unsupportedDataTypeErr refuses a dataType the binding does not convert.
func unsupportedDataTypeErr(name string) error {
	return persistentErr("unsupported dataType %q: supported types are %s",
		name, strings.Join(supportedDataTypeNames(), ", "))
}

// dataTypeName returns the name of the built-in type with the data type
// NodeID, or "" for one the binding does not convert. The built-in types live
// in namespace 0 with a numeric id; a server's own type in another namespace
// may reuse the number, such as ns=2;i=7, and is not the built-in one.
func dataTypeName(nodeID *ua.NodeID) string {
	if nodeID == nil || nodeID.Namespace() != 0 {
		return ""
	}
	switch nodeID.Type() {
	case ua.NodeIDTypeTwoByte, ua.NodeIDTypeFourByte, ua.NodeIDTypeNumeric:
	default:
		return ""
	}
	id := nodeID.IntID()
	for _, t := range uaTypes {
		if uint32(t.id) == id {
			return t.name
		}
	}
	return ""
}

// convertValue converts one value an engine handed over into the declared
// OPC UA type. Only the Go types a script value exports as convert: bool,
// int64, float64 and string. Anything else is persistent, and nothing is
// sent.
func convertValue(dataType string, value any) (*ua.Variant, error) {
	t, ok := lookupType(dataType)
	if !ok {
		return nil, unsupportedDataTypeErr(dataType)
	}
	v, err := t.conv(value)
	if err != nil {
		return nil, err
	}
	variant, err := ua.NewVariant(v)
	if err != nil {
		// The same value would fail to encode again.
		return nil, persistentErr("%w", err)
	}
	return variant, nil
}

// typeErr refuses a value whose Go type the target type does not take; want
// names what it takes, such as "an integer".
func typeErr(value any, want string) error {
	return persistentErr("value %s of type %T is not %s", clipped(value), value, want)
}

// outOfRangeErr refuses a value the target type cannot hold.
func outOfRangeErr(value any) error {
	return persistentErr("value %s is out of range", clipped(value))
}

func boolValue(value any) (any, error) {
	v, ok := value.(bool)
	if !ok {
		return nil, typeErr(value, "a bool")
	}
	return v, nil
}

func stringValue(value any) (any, error) {
	v, ok := value.(string)
	if !ok {
		return nil, typeErr(value, "a string")
	}
	return v, nil
}

// signed converts a value to the signed integer type T, refusing one outside
// T's range: converting to T and back changes it.
func signed[T int8 | int16 | int32 | int64](value any) (any, error) {
	v, err := int64Value(value)
	if err != nil {
		return nil, err
	}
	if int64(T(v)) != v {
		return nil, outOfRangeErr(value)
	}
	return T(v), nil
}

// unsigned converts a value to the unsigned integer type T, refusing one
// outside T's range.
func unsigned[T uint8 | uint16 | uint32 | uint64](value any) (any, error) {
	v, err := uint64Value(value)
	if err != nil {
		return nil, err
	}
	if uint64(T(v)) != v {
		return nil, outOfRangeErr(value)
	}
	return T(v), nil
}

func float32Value(value any) (any, error) {
	v, err := float64Value(value)
	if err != nil {
		return nil, err
	}
	if v > math.MaxFloat32 || v < -math.MaxFloat32 {
		return nil, outOfRangeErr(value)
	}
	return float32(v), nil
}

func doubleValue(value any) (any, error) {
	return float64Value(value)
}

func dateTimeValue(value any) (any, error) {
	s, ok := value.(string)
	if !ok {
		return nil, typeErr(value, "a string")
	}
	return parseDateTime(s)
}

// maxExactInt is 2^53. From 2^53 on, the gap between neighboring float64
// values is 2 or more, so a float64 of that magnitude can stand for more than
// one integer, and a JavaScript number is a float64.
const maxExactInt = 1 << 53

// refuseAmbiguousInteger refuses a whole float64 that may not be the integer
// the message carried: 2^53 and 2^53+1 both arrive as 2^53, and writing it
// would put a number nobody asked for on the machine. The bound includes 2^53
// itself, because goja exports every integer up to 2^53 as int64; a float64
// of exactly 2^53 only arrives when arithmetic has already rounded. The value
// is printed with %g, because its exact digits are not the ones the message
// carried.
func refuseAmbiguousInteger(v float64) error {
	if v >= maxExactInt || v <= -maxExactInt {
		return persistentErr("value %g cannot be written exactly: a JavaScript number this large has lost its integer digits", v)
	}
	return nil
}

// wholeFloat refuses a float64 that is not one exact integer.
func wholeFloat(v float64) error {
	if v != math.Trunc(v) {
		return persistentErr("value %s is not an integer", clipped(v))
	}
	return refuseAmbiguousInteger(v)
}

// refuseAmbiguousInt is refuseAmbiguousInteger for an int64. goja keeps a
// number as an int64 only up to 2^53 and turns a whole float64 back into
// one, so an int64 of 2^53 is what a script holds after 2^53+1 was rounded
// to it, and is as ambiguous as the float64. A BigInt is exact: it reaches
// the binding as a *big.Int, which the integer and floating types take as
// they are (int64Value, uint64Value, float64Value).
func refuseAmbiguousInt(v int64) error {
	if v >= maxExactInt || v <= -maxExactInt {
		return persistentErr("value %d cannot be written exactly: a JavaScript number this large has lost its integer digits", v)
	}
	return nil
}

// int64Value reads a value as an int64, refusing what is not one. A
// JavaScript number is refused from 2^53 on, wholeFloat and
// refuseAmbiguousInt, because it may already be rounded; a BigInt is exact,
// so a *big.Int is taken as it is and must merely fit the type. wholeFloat
// refuses a float64 from 2^53 on, so the float-to-int conversion never sees
// one outside the int64 range, which Go leaves implementation-defined (arm64
// saturates, amd64 lands on MinInt64).
func int64Value(value any) (int64, error) {
	switch v := value.(type) {
	case int64:
		if err := refuseAmbiguousInt(v); err != nil {
			return 0, err
		}
		return v, nil
	case float64:
		if err := wholeFloat(v); err != nil {
			return 0, err
		}
		return int64(v), nil
	case *big.Int:
		// A BigInt is what the script wrote for a value beyond a number's
		// exact range, so it crosses as it is, without the number's bound.
		if !v.IsInt64() {
			return 0, outOfRangeErr(value)
		}
		return v.Int64(), nil
	default:
		return 0, typeErr(value, "an integer")
	}
}

// uint64Value reads a value as a uint64, refusing what is not one: a
// negative value, or a JavaScript number from 2^53 on, as int64Value does.
// A *big.Int is exact, so it may reach the range between MaxInt64 and
// MaxUint64 a UInt64 tag holds, which no number reaches exactly.
func uint64Value(value any) (uint64, error) {
	switch v := value.(type) {
	case int64:
		if v < 0 {
			return 0, outOfRangeErr(value)
		}
		if err := refuseAmbiguousInt(v); err != nil {
			return 0, err
		}
		return uint64(v), nil
	case float64:
		if err := wholeFloat(v); err != nil {
			return 0, err
		}
		if v < 0 {
			return 0, outOfRangeErr(value)
		}
		return uint64(v), nil
	case *big.Int:
		if !v.IsUint64() {
			return 0, outOfRangeErr(value)
		}
		return v.Uint64(), nil
	default:
		return 0, typeErr(value, "an integer")
	}
}

// float64Value reads a value as a finite float64. NaN and Infinity come from
// a script's arithmetic, such as a division by a missing field. No machine
// setpoint means them, so they are refused rather than written. A *big.Int
// converts through big.Float, with no range refusal: a floating-point type
// rounds anyway, and a value too large to convert lands on an infinity,
// which the finite check refuses.
func float64Value(value any) (float64, error) {
	var f float64
	switch v := value.(type) {
	case int64:
		return float64(v), nil
	case float64:
		f = v
	case *big.Int:
		f, _ = new(big.Float).SetInt(v).Float64()
	default:
		return 0, typeErr(value, "a number")
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, persistentErr("value %v is not a finite number", f)
	}
	return f, nil
}

// dateTimeFormats are the formats a DateTime may arrive in, the same ones the
// read-back path accepts.
var dateTimeFormats = []string{
	time.RFC3339,
	time.RFC3339Nano,
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

// The DateTimes a script may write. This is our bound, not the wire's: OPC UA
// carries 1601 to 9999, and gopcua has encoded that whole range since v0.9.4
// (ua/buffer.go WriteTime). It was the wire's bound once, which is where the
// numbers come from -- gopcua v0.9.1 encoded through time.Time.UnixNano, an
// int64 of nanoseconds since 1970, and sent anything outside it as some other
// date -- and it is kept deliberately now that the encoder is wider.
//
// The reason to keep it: in a write to a plant, a year outside this range is a
// script that computed its date wrongly far more often than an operator who
// meant it, and a timestamp that is wrong but valid-looking is the expensive
// kind. Refusing it names the mistake at the point it was made. Widen this if a
// real machine ever needs a date outside it; nothing below depends on the
// width.
//
// Each bound is the outermost whole 100 ns tick inside the old range, because a
// time between ticks is refused by the separate check in parseDateTime.
var (
	minWritableDateTime = time.Unix(0, math.MinInt64/dateTimeTick*dateTimeTick).UTC()
	maxWritableDateTime = time.Unix(0, math.MaxInt64/dateTimeTick*dateTimeTick).UTC()
)

// dateTimeTick is the resolution of an OPC UA DateTime: 100 ns.
const dateTimeTick = 100

// parseDateTime parses a DateTime the script passed as a string. It refuses
// two different things, both as persistent, and they no longer share a reason:
//
//   - A date outside minWritableDateTime..maxWritableDateTime, which is the
//     bound this package chooses. See the comment on those two.
//   - A time finer than one 100 ns tick, which the encoder would move to a
//     neighboring tick. That one is still the wire's: ua.Buffer.WriteTime
//     computes t.Nanosecond()/100 and truncates, in v0.9.4 as in v0.9.1.
//
// Either way the point is the same: writing the value would put a wrong,
// valid-looking date on the machine. The zero time (0001-01-01T00:00:00Z) is
// kept: the encoder sends it as tick 0, the OPC UA minimum DateTime.
func parseDateTime(s string) (time.Time, error) {
	// time.Parse keeps nine fractional digits and drops the rest, so
	// .0000001001 would arrive as a whole tick. The digits it drops are
	// checked here: any of them that is not 0 is finer than a tick.
	if frac := fractionalDigits(s); len(frac) > 9 && strings.Trim(frac[9:], "0") != "" {
		return time.Time{}, persistentErr("value %q is finer than the 100 ns an OPC UA DateTime holds, so it cannot be written exactly", clipped(s))
	}
	for _, format := range dateTimeFormats {
		if t, err := time.Parse(format, s); err == nil {
			if !t.IsZero() && (t.Before(minWritableDateTime) || t.After(maxWritableDateTime)) {
				return time.Time{}, persistentErr("value %q is outside the DateTime range the OPC UA output can send, %s to %s",
					clipped(s), formatTime(minWritableDateTime), formatTime(maxWritableDateTime))
			}
			// A whole second is a whole number of ticks, so the
			// nanoseconds within the second decide the alignment.
			if t.Nanosecond()%dateTimeTick != 0 {
				return time.Time{}, persistentErr("value %q is finer than the 100 ns an OPC UA DateTime holds, so it cannot be written exactly", clipped(s))
			}
			return t, nil
		}
	}
	return time.Time{}, persistentErr("value %q is not a recognized DateTime format", clipped(s))
}

// fractionalDigits returns the digits after the seconds' decimal point in a
// DateTime string, or "" when it has none. The seconds are the two digits
// after the second colon, so a date's own digits never count.
func fractionalDigits(s string) string {
	first := strings.IndexByte(s, ':')
	if first < 0 {
		return ""
	}
	second := strings.IndexByte(s[first+1:], ':')
	if second < 0 {
		return ""
	}
	rest := s[first+1+second+1:]
	if len(rest) < 3 || (rest[2] != '.' && rest[2] != ',') {
		return ""
	}
	end := 3
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	return rest[3:end]
}

// variantForValue converts one method input whose type is not declared to
// the variant its Go type names: bool, int64, float64 or string. A method
// whose declared input type is narrower needs the declared-type conversion in
// Call; this fallback serves the lenient server.
//
// A number gets the same checks as the declared-type conversion: an int64
// from 2^53 on may be a rounded one, and NaN or Infinity is no setpoint, so
// each is refused, as persistent, before anything is sent.
func variantForValue(value any) (*ua.Variant, error) {
	switch v := value.(type) {
	case int64:
		if err := refuseAmbiguousInt(v); err != nil {
			return nil, err
		}
		return ua.NewVariant(v)
	case float64:
		if _, err := float64Value(v); err != nil {
			return nil, err
		}
		// goja exports a whole number from 2^53 on as a float64, so this
		// is where 2^53+1 arrives, already rounded.
		if v == math.Trunc(v) {
			if err := refuseAmbiguousInteger(v); err != nil {
				return nil, err
			}
		}
		return ua.NewVariant(v)
	case bool, string:
		return ua.NewVariant(value)
	default:
		return nil, typeErr(value, "a bool, number or string")
	}
}

// variantToValue maps what the server holds into the Go types a script
// value imports as: bool, int64, float32, float64, string, *big.Int for a
// 64-bit integer type, or a slice of those for an array tag. A value that
// maps to none of them, such as a ByteString, is persistent.
func variantToValue(variant *ua.Variant) (any, error) {
	if variant == nil {
		return nil, nil
	}
	// gopcua decodes a matrix into nested slices, which have no script
	// form. Refused by name, so the error says what the node holds.
	if dims := variant.ArrayDimensions(); len(dims) > 1 {
		return nil, persistentErr("a script cannot read a %d-dimensional array: only one-dimensional arrays are read", len(dims))
	}
	switch v := variant.Value().(type) {
	case int64:
		// A 64-bit integer type is a *big.Int for every value, so the
		// script compares it as v === 5n and a node's JavaScript type
		// does not change with its value (ReadResponse.Value).
		return big.NewInt(v), nil
	case uint64:
		return new(big.Int).SetUint64(v), nil
	case []int64:
		out := make([]*big.Int, len(v))
		for i, e := range v {
			out[i] = big.NewInt(e)
		}
		return out, nil
	case []uint64:
		out := make([]*big.Int, len(v))
		for i, e := range v {
			out[i] = new(big.Int).SetUint64(e)
		}
		return out, nil
	case []uint8:
		// A ByteString. A Byte array decodes to ua.ByteArray, handled below.
		return nil, persistentErr("a script cannot read a ByteString: read it as a String, or as a Byte array if that is what the node holds")
	case ua.ByteArray:
		// gopcua decodes some types into its own defined types (ua.ByteArray,
		// ua.StatusCode, ua.XMLElement), which a type switch matches only by
		// name.
		return widen(v), nil
	case []int8:
		return widen(v), nil
	case []int16:
		return widen(v), nil
	case []int32:
		return widen(v), nil
	case []uint16:
		return widen(v), nil
	case []uint32:
		return widen(v), nil
	case []ua.StatusCode:
		return widen(v), nil
	case []float32:
		// A REAL stays a float32; the engine hands the script the float64
		// with the float32's shortest decimal, so a REAL 0.1 reads as 0.1
		// (ReadResponse.Value).
		for i, e := range v {
			if err := finiteRead(float64(e)); err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
		}
		return v, nil
	case []float64:
		for i, e := range v {
			if err := finiteRead(e); err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
		}
		return v, nil
	case []ua.XMLElement:
		out := make([]string, len(v))
		for i, e := range v {
			out[i] = string(e)
		}
		return out, nil
	case []time.Time:
		out := make([]string, len(v))
		for i, e := range v {
			out[i] = formatTime(e)
		}
		return out, nil
	case []bool, []string:
		return v, nil
	default:
		return scalarToValue(v)
	}
}

// scalarToValue converts the scalars variantToValue does not handle itself,
// and refuses a type it does not know.
func scalarToValue(v any) (any, error) {
	switch v := v.(type) {
	case float64:
		if err := finiteRead(v); err != nil {
			return nil, err
		}
		return v, nil
	case bool, string:
		return v, nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case ua.StatusCode:
		return int64(v), nil
	case float32:
		// A REAL is a float32, not a widened float64: the engine gives the
		// script 0.1 for a REAL 0.1, which a widened 0.10000000149011612
		// could no longer be told apart from an LREAL (ReadResponse.Value).
		if err := finiteRead(float64(v)); err != nil {
			return nil, err
		}
		return v, nil
	case ua.XMLElement:
		return string(v), nil
	case time.Time:
		return formatTime(v), nil
	default:
		return nil, persistentErr("a script cannot read a value of type %T", v)
	}
}

// finiteRead refuses a NaN or infinite value the server holds. A script
// that compares it gets an answer that means nothing, NaN !== NaN among
// them, and a write refuses the same values, so a read hands out none.
func finiteRead(f float64) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return persistentErr("value %v is not a finite number, which a script cannot compare", f)
	}
	return nil
}

// formatTime renders a DateTime the server holds for a script. The time
// arrives decoded, over the whole OPC UA range: gopcua's ua.Buffer.ReadTime
// has read 1601 to 9999 since v0.9.2, which is below the v0.9.4 this builds
// against. So a read is not bounded the way a write is, and a script can be
// handed a date it would not be allowed to write back.
func formatTime(t time.Time) string { return t.Format(time.RFC3339Nano) }

// widen converts a slice of any narrower integer type into int64s.
func widen[S ~[]E, E int8 | int16 | int32 | uint8 | uint16 | uint32 | ua.StatusCode](s S) []int64 {
	out := make([]int64, len(s))
	for i, e := range s {
		out[i] = int64(e)
	}
	return out
}
