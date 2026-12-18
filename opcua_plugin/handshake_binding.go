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

// This file and the handshake_binding_*.go files beside it are the OPC UA
// binding to the handshake engine: six methods, and the decisions that are
// OPC UA's rather than the engine's. This file holds the address and the
// operations; the others hold the method input lookup, status handling and
// value conversion.

package opcua_plugin

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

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
	b.noteAcceptedStatus(a, status)
	// An address that named any status answers the same shape every time,
	// Good reads included. A shape that followed the status could not be
	// written against: the script would have to test which one it got.
	return map[string]any{"value": value, "status": statusName(status)}, nil
}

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

// noteAcceptedStatus warns that a read returned a value under a non-Good
// status only because the address names it in acceptStatusCodes.
// acceptStatusCodes is an escape hatch: it turns off the check that stops a
// run on such a read, so the run is degraded, and the warning names the
// setting to remove once the node reads Good again.
func (b *binding) noteAcceptedStatus(a address, code ua.StatusCode) {
	if isGoodStatus(code) || b.log == nil {
		return
	}
	b.log.Warnf("read %s: the server answered %s, and the value was used because the address lists it in acceptStatusCodes. "+
		"Remove it from acceptStatusCodes once the node reads Good again", b.Describe(a), statusName(code))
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

func (e statusError) Error() string { return e.err.Error() }

func (e statusError) Unwrap() []error { return []error{e.err, e.code} }

func (e persistentError) Error() string { return e.err.Error() }

func (e persistentError) Unwrap() error { return e.err }

func (e persistentError) Is(target error) bool { return target == handshake.ErrPersistent }

func (e noReadingError) Error() string { return e.err.Error() }

func (e noReadingError) Unwrap() error { return e.err }

func (e noReadingError) Is(target error) bool { return target == handshake.ErrNoReading }
