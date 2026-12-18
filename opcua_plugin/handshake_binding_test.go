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

package opcua_plugin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// fakeMachine is the fake device the binding tests run against: it records
// every call in order and answers from canned handlers.
type fakeMachine struct {
	readFn  func(ctx context.Context, req *ua.ReadRequest) (*ua.ReadResponse, error)
	writeFn func(ctx context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error)
	callFn  func(ctx context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error)

	ctxs   []context.Context // the ctx of every call, in order
	ops    []string          // every call, in order
	writes int
}

func (f *fakeMachine) record(ctx context.Context, op string) {
	f.ctxs = append(f.ctxs, ctx)
	f.ops = append(f.ops, op)
}

func (f *fakeMachine) Read(ctx context.Context, req *ua.ReadRequest) (*ua.ReadResponse, error) {
	f.record(ctx, "read "+req.NodesToRead[0].NodeID.String())
	if f.readFn == nil {
		return nil, errors.New("fakeMachine: no readFn configured")
	}
	return f.readFn(ctx, req)
}

func (f *fakeMachine) Write(ctx context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error) {
	f.record(ctx, "write "+req.NodesToWrite[0].NodeID.String())
	f.writes++
	if f.writeFn == nil {
		return nil, errors.New("fakeMachine: no writeFn configured")
	}
	return f.writeFn(ctx, req)
}

func (f *fakeMachine) Call(ctx context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
	f.record(ctx, "call "+req.MethodID.String()+" on "+req.ObjectID.String())
	if f.callFn == nil {
		return nil, errors.New("fakeMachine: no callFn configured")
	}
	return f.callFn(ctx, req)
}

// newTestBinding binds the engine to one fake machine.
func newTestBinding(fake *fakeMachine) *binding {
	return &binding{client: func() opcuaClient { return fake }}
}

// mustAddress parses an address the way a script's is parsed, and panics on
// one the test wrote wrong.
func mustAddress(nodeID string, dataType string, objectID string) address {
	raw := map[string]any{"nodeId": nodeID}
	if dataType != "" {
		raw["dataType"] = dataType
	}
	if objectID != "" {
		raw["objectId"] = objectID
	}
	a, err := parseAddress(raw)
	if err != nil {
		panic(err)
	}
	return a
}

// mustVariant drops the error of ua.NewVariant, which cannot fail for the
// values the tests hand it.
func mustVariant(v *ua.Variant, err error) *ua.Variant {
	if err != nil {
		panic(err)
	}
	return v
}

// readValue answers one read with a status and a variant.
func readValue(status ua.StatusCode, v *ua.Variant) func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
	return func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
		return &ua.ReadResponse{Results: []*ua.DataValue{{Status: status, Value: v}}}, nil
	}
}

// writeStatus answers one write with a status.
func writeStatus(code ua.StatusCode) func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
	return func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
		return &ua.WriteResponse{Results: []ua.StatusCode{code}}, nil
	}
}

func TestBinding_NamespaceIsTheProtocolsOwnWord(t *testing.T) {
	if got := newTestBinding(&fakeMachine{}).Namespace(); got != "opcua" {
		t.Errorf("Namespace: got %q, want %q", got, "opcua")
	}
}

func TestParseAddress(t *testing.T) {
	b := newTestBinding(&fakeMachine{})
	cases := []struct {
		name    string
		raw     map[string]any
		want    address
		wantErr bool
	}{
		{
			name: "a nodeId alone",
			raw:  map[string]any{"nodeId": "ns=2;s=Ready"},
			want: address{nodeID: "ns=2;s=Ready", node: ua.NewStringNodeID(2, "Ready")},
		},
		{
			name: "nodeId with dataType",
			raw:  map[string]any{"nodeId": "ns=2;s=Setpoint", "dataType": "Int32"},
			want: address{nodeID: "ns=2;s=Setpoint", dataType: "Int32", node: ua.NewStringNodeID(2, "Setpoint")},
		},
		{
			name: "an objectId for a method call",
			raw:  map[string]any{"nodeId": "ns=2;s=Start", "objectId": "ns=2;s=Machine"},
			want: address{
				nodeID: "ns=2;s=Start", node: ua.NewStringNodeID(2, "Start"),
				objectID: "ns=2;s=Machine", object: ua.NewStringNodeID(2, "Machine"),
			},
		},
		{
			// gopcua stores a numeric id in the smallest encoding that holds
			// it: four bytes for a namespace below 256 and an id below 65536.
			name: "a numeric nodeId",
			raw:  map[string]any{"nodeId": "ns=3;i=1001"},
			want: address{nodeID: "ns=3;i=1001", node: ua.NewFourByteNodeID(3, 1001)},
		},
		{
			name:    "no nodeId",
			raw:     map[string]any{"dataType": "Int32"},
			wantErr: true,
		},
		{
			name:    "a nil address",
			raw:     nil,
			wantErr: true,
		},
		{
			name:    "a nodeId that is not a string",
			raw:     map[string]any{"nodeId": 42},
			wantErr: true,
		},
		{
			name:    "a nodeId whose namespace is out of range",
			raw:     map[string]any{"nodeId": "ns=70000;s=Ready"},
			wantErr: true,
		},
		{
			name:    "a nodeId that is not a number where one is needed",
			raw:     map[string]any{"nodeId": "i=abc"},
			wantErr: true,
		},
		{
			// gopcua's grammar: the s= prefix may be omitted for string node
			// ids in namespace 0, so a bare word is a node id.
			name: "a bare word is a ns=0 string id",
			raw:  map[string]any{"nodeId": "Ready"},
			want: address{nodeID: "Ready", node: ua.NewStringNodeID(0, "Ready")},
		},
		{
			name:    "an unknown dataType",
			raw:     map[string]any{"nodeId": "ns=2;s=Setpoint", "dataType": "Float42"},
			wantErr: true,
		},
		{
			name:    "a dataType that is not a string",
			raw:     map[string]any{"nodeId": "ns=2;s=Setpoint", "dataType": 42},
			wantErr: true,
		},
		{
			name:    "an objectId that is not a node id",
			raw:     map[string]any{"nodeId": "ns=2;s=Start", "objectId": "i=abc"},
			wantErr: true,
		},
		{
			// Reverses an earlier rule that ignored a field it did not
			// know. A misspelled acceptStatusCodes read as nothing leaves
			// the script failing every read while its author looks at the
			// option they believe they set, and no retry makes a typo into
			// a field.
			name:    "an unknown key is refused",
			raw:     map[string]any{"nodeId": "ns=2;s=Ready", "futureOption": true},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := b.ParseAddress(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected a persistent error, got address %+v", got)
				}
				if !errors.Is(err, handshake.ErrPersistent) {
					t.Errorf("a bad address is persistent, and no retry makes a typo into one: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
	// ParseAddress performs no I/O: nothing reached the machine.
	if len(b.client().(*fakeMachine).ops) != 0 {
		t.Errorf("ParseAddress touched the connection: %v", b.client().(*fakeMachine).ops)
	}
}

func TestBinding_Describe(t *testing.T) {
	b := newTestBinding(&fakeMachine{})
	if got := b.Describe(mustAddress("ns=2;s=Ready", "", "")); got != "ns=2;s=Ready" {
		t.Errorf("without a dataType: got %q, want %q", got, "ns=2;s=Ready")
	}
	if got := b.Describe(mustAddress("ns=2;s=Setpoint", "Int32", "")); got != "ns=2;s=Setpoint (Int32)" {
		t.Errorf("with a dataType: got %q", got)
	}
}

// A write or call status with info bits set is classed by its condition
// alone, as a read's is: BadTypeMismatch with an info bit is still a
// mismatch, and a retry cannot fix it.
func TestStatusErr_IgnoresTheInfoBits(t *testing.T) {
	withInfo := ua.StatusBadTypeMismatch | 0x0400 // an info type and a flag
	if err := statusErr(withInfo); !errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("statusErr(%#x) = %v, want persistent", uint32(withInfo), err)
	}
	if err := requestErr(fmt.Errorf("opcua: request 9: %w", withInfo)); !errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("requestErr(%#x) = %v, want persistent", uint32(withInfo), err)
	}
	if err := statusErr(ua.StatusBadTimeout | 0x0400); errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("BadTimeout with an info bit must stay transient: %v", err)
	}
}

// A status the server will give again for the same request is marked
// persistent; a fault of the moment is not. The rule applied: will the
// server answer the same way if the request is sent again unchanged? The
// table is written from the OPC UA meaning of each code, independently of
// the map it checks, so a code missing from the map is caught, and the codes
// that stay transient make that refusal visible too.
func TestStatusErr_MarksRecurringStatusesPersistent(t *testing.T) {
	cases := []struct {
		status     ua.StatusCode
		persistent bool
		why        string
	}{
		// The server refuses the request itself and will refuse it again.
		{ua.StatusBadTypeMismatch, true, "the value supplied is not of the attribute's type"},
		{ua.StatusBadNodeIDUnknown, true, "there is no such node in the address space"},
		{ua.StatusBadNodeIDInvalid, true, "the node id's syntax is not valid — a typo in the script"},
		{ua.StatusBadAttributeIDInvalid, true, "the node has no such attribute"},
		{ua.StatusBadIndexRangeInvalid, true, "the index range's syntax is invalid"},
		{ua.StatusBadIndexRangeNoData, true, "no data exists in the requested range"},
		{ua.StatusBadNotReadable, true, "the access level does not allow reading the node"},
		{ua.StatusBadNotWritable, true, "the access level does not allow writing the node"},
		{ua.StatusBadOutOfRange, true, "the value is out of range for the node — the server's own refusal of the request"},
		{ua.StatusBadNotSupported, true, "the requested operation is not supported"},
		{ua.StatusBadNotFound, true, "a requested item was not found"},
		{ua.StatusBadObjectDeleted, true, "the node was deleted; the request will never reach it again"},
		{ua.StatusBadWriteNotSupported, true, "the server does not support writing this combination of value, status and timestamps"},
		{ua.StatusBadUserAccessDenied, true, "the configured user may not perform the operation"},
		{ua.StatusBadServiceUnsupported, true, "the server does not offer the service"},
		{ua.StatusBadMethodInvalid, true, "the method id does not refer to a method of the object"},
		{ua.StatusBadArgumentsMissing, true, "the script did not pass all of the method's inputs"},
		{ua.StatusBadInvalidArgument, true, "one of the arguments is invalid"},
		{ua.StatusBadTooManyArguments, true, "the script passed more inputs than the method takes"},
		// Faults of the moment: a retry can fix these.
		{ua.StatusBadTimeout, false, "the operation timed out"},
		{ua.StatusBadCommunicationError, false, "a low-level communication error occurred"},
		{ua.StatusBadNoCommunication, false, "communication with the data source is defined but not established right now"},
		{ua.StatusBadNotConnected, false, "the official text reads as a permanent configuration gap, but a source that is not connected now may be connected later; left transient so a reconnected device is picked up"},
		{ua.StatusBadSessionIDInvalid, false, "the session was lost; a reconnect re-establishes it"},
		{ua.StatusBadSecureChannelClosed, false, "the secure channel closed; a reconnect re-establishes it"},
		{ua.StatusBadOutOfMemory, false, "a resource of the moment"},
		{ua.StatusBadResourceUnavailable, false, "a resource of the moment"},
		{ua.StatusBadTCPNotEnoughResources, false, "a resource of the moment"},
		{ua.StatusBadTooManyPublishRequests, false, "server overload of the moment"},
		{ua.StatusBadTooManyOperations, false, "server overload of the moment"},
		{ua.StatusBadInternalError, false, "an internal error occurred; the cause is unknown, so repeating may fix it"},
		{ua.StatusBadUnexpectedError, false, "an unexpected error; the cause is unknown"},
		{ua.StatusBadShutdown, false, "the server is shutting down; it comes back"},
		{ua.StatusBadServerHalted, false, "the server stopped; it comes back"},
		{ua.StatusBadDeviceFailure, false, "the device behind the node failed; it may be repaired"},
		{ua.StatusBadOutOfService, false, "the data source is not operational right now"},
		{ua.StatusBadNotExecutable, false, "the method's executable attribute says whether it can run *currently*; the machine may allow it later"},
		// Not in the map: Good is not an error, and a bare Uncertain is
		// transient. The Uncertain statuses a read can get are classified
		// in readStatusErr, which this map does not cover.
		{ua.StatusOK, false, "Good is not an error"},
		{ua.StatusUncertain, false, "a bare Uncertain gives no reason, so the next read may well be Good; readStatusErr classifies the Uncertain statuses a read gets"},
	}
	seen := map[ua.StatusCode]bool{}
	for _, tc := range cases {
		if seen[tc.status] {
			t.Errorf("%s appears twice in the table", tc.status)
		}
		seen[tc.status] = true
		err := statusErr(tc.status)
		if got := errors.Is(err, handshake.ErrPersistent); got != tc.persistent {
			t.Errorf("%s: persistent=%v, want %v (%s): %v", tc.status, got, tc.persistent, tc.why, err)
		}
	}
	// No status may enter the map without a row here: every classification
	// must carry its reason in this table.
	for code := range recurringStatuses {
		if !seen[code] {
			t.Errorf("%s is classified persistent but has no row in the table; add it with its reason", code)
		}
	}
}

// The docs page promises that read, write and call_method are one round
// trip each against a client that cannot browse: the fake machine records
// every call, so an extra Browse or Read would show.
func TestBinding_EachOperationIsOneRoundTrip(t *testing.T) {
	ctx := context.Background()
	fake := &fakeMachine{
		readFn:  readValue(ua.StatusOK, mustVariant(ua.NewVariant(true))),
		writeFn: writeStatus(ua.StatusOK),
		callFn: func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
		},
	}
	b := newTestBinding(fake)

	if _, err := b.Read(ctx, mustAddress("ns=2;s=Ready", "", "")); err != nil {
		t.Fatal(err)
	}
	if err := b.Write(ctx, mustAddress("ns=2;s=Setpoint", "Int32", ""), int64(42)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Call(ctx, mustAddress("ns=2;s=Start", "", "ns=2;s=Machine"), []any{true}); err != nil {
		t.Fatal(err)
	}

	want := []string{
		"read ns=2;s=Ready",
		"write ns=2;s=Setpoint",
		"call ns=2;s=Start on ns=2;s=Machine",
	}
	if strings.Join(fake.ops, "|") != strings.Join(want, "|") {
		t.Errorf("the machine saw %v, want exactly %v", fake.ops, want)
	}
}

// Only the Go types a script value exports as convert; anything else is
// persistent.
func TestConvert_RejectsUndocumentedTypes(t *testing.T) {
	cases := []struct {
		name     string
		dataType string
		value    any
	}{
		{"an object as Int32", "Int32", map[string]any{"value": 42}},
		{"an array as Int32", "Int32", []any{1, 2, 3}},
		{"nil as Boolean", "Boolean", nil},
		{"a struct as Double", "Double", struct{ X int }{1}},
		{"a time as String", "String", time.Now()},
		{"a bool as Int32", "Int32", true},
		{"an int64 as Boolean", "Boolean", int64(1)},
		{"an int64 as String", "String", int64(42)},
		{"a float as Boolean", "Boolean", 42.5},
		{"a string as Int32", "Int32", "42"},
		{"a string as Boolean", "Boolean", "true"},
		{"a string as DateTime", "DateTime", "not a time"},
		{"an unknown dataType", "Float42", 42.5},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			variant, err := convertValue(tc.dataType, tc.value)
			if err == nil {
				t.Fatalf("expected a persistent error, got variant %v", variant)
			}
			if !errors.Is(err, handshake.ErrPersistent) {
				t.Errorf("an inconvertible value is persistent: %v", err)
			}
		})
	}
}

// The documented types convert, to the address's declared type.
func TestConvert_ConvertsTheDocumentedTypes(t *testing.T) {
	cases := []struct {
		name     string
		dataType string
		value    any
		want     any
	}{
		{"bool to Boolean", "Boolean", true, true},
		{"int64 to Int32", "Int32", int64(42), int32(42)},
		{"integral float64 to Int32", "Int32", 42.0, int32(42)},
		{"float64 to Double", "Double", 42.5, 42.5},
		{"float64 to Float", "Float", 42.5, float32(42.5)},
		{"int64 to Float", "Float", int64(42), float32(42)},
		{"int64 to SByte", "SByte", int64(-42), int8(-42)},
		{"int64 to Byte", "Byte", int64(255), uint8(255)},
		{"int64 to Int16", "Int16", int64(-32768), int16(-32768)},
		{"int64 to UInt16", "UInt16", int64(65535), uint16(65535)},
		{"int64 to UInt32", "UInt32", int64(42), uint32(42)},
		{"int64 to Int64", "Int64", int64(-42), int64(-42)},
		{"int64 to UInt64", "UInt64", int64(42), uint64(42)},
		{"string to String", "String", "hello", "hello"},
		{"string to DateTime", "DateTime", "2024-03-15T12:00:00Z", time.Date(2024, 3, 15, 12, 0, 0, 0, time.UTC)},
		{"float64 just below 2^53 to Int64", "Int64", 9007199254740991.0, int64(9007199254740991)},
		{"float64 just below 2^53 to UInt64", "UInt64", 9007199254740991.0, uint64(9007199254740991)},
		{"int64 just below 2^53 to Int64", "Int64", int64(1<<53 - 1), int64(1<<53 - 1)},
		{"int64 just above -2^53 to Int64", "Int64", int64(-(1 << 53) + 1), int64(-(1 << 53) + 1)},
		{"int64 just below 2^53 to UInt64", "UInt64", int64(1<<53 - 1), uint64(1<<53 - 1)},
		{"int64 MaxInt8 to SByte", "SByte", int64(127), int8(127)},
		{"int64 MinInt32 to Int32", "Int32", int64(math.MinInt32), int32(math.MinInt32)},
		{"int64 MaxUint32 to UInt32", "UInt32", int64(math.MaxUint32), uint32(math.MaxUint32)},
		// A BigInt crosses as a *big.Int, exact beyond 2^53, so the 64-bit
		// integer types take it without the number's bound.
		{"*big.Int to Int64", "Int64", big.NewInt(9007199254740993), int64(9007199254740993)},
		{"*big.Int to UInt64", "UInt64", new(big.Int).SetUint64(9007199254740993), uint64(9007199254740993)},
		{"*big.Int MaxInt64 to Int64", "Int64", big.NewInt(math.MaxInt64), int64(math.MaxInt64)},
		{"*big.Int MaxUint64 to UInt64", "UInt64", new(big.Int).SetUint64(math.MaxUint64), uint64(math.MaxUint64)},
		// A floating-point type takes a *big.Int with no range refusal: a
		// float rounds anyway.
		{"*big.Int to Float", "Float", big.NewInt(42), float32(42)},
		{"*big.Int to Double", "Double", big.NewInt(9007199254740993), float64(9007199254740993)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			variant, err := convertValue(tc.dataType, tc.value)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			got := variant.Value()
			if fmt.Sprintf("%T(%v)", got, got) != fmt.Sprintf("%T(%v)", tc.want, tc.want) {
				t.Errorf("got %T(%v), want %T(%v)", got, got, tc.want, tc.want)
			}
		})
	}
	// From 2^53 on, a float64 cannot say which integer the message carried:
	// MinInt64 and MinInt64+1 are the same float64, as are 2^53 and 2^53+1.
	// Converting either would write a number nobody asked for, so both are
	// refused. A script that needs one of these writes it as a BigInt, which
	// crosses as a *big.Int and is taken as it is. goja turns a whole
	// float64 up to 2^53 back into an int64, so 2^53+1 rounded to 2^53 also
	// arrives as int64(2^53), and the int64 bound is the float64 one. No
	// exact int64 beyond 2^53 comes out of a script's numbers.
	inexact := []struct {
		name     string
		dataType string
		value    any
	}{
		{"float64 2^53+2 to Int64", "Int64", 9007199254740994.0},
		{"float64 MinInt64 boundary to Int64", "Int64", -9223372036854775808.0},
		{"int64 2^53 to Int64", "Int64", int64(1 << 53)},
		{"int64 -2^53 to Int64", "Int64", int64(-(1 << 53))},
		{"int64 2^53 to UInt64", "UInt64", int64(1 << 53)},
		{"int64 MaxInt64 to Int64", "Int64", int64(math.MaxInt64)},
		{"int64 MinInt64 to Int64", "Int64", int64(math.MinInt64)},
		{"int64 MaxInt64 to UInt64", "UInt64", int64(math.MaxInt64)},
	}
	for _, tc := range inexact {
		t.Run(tc.name+" is refused", func(t *testing.T) {
			if _, err := convertValue(tc.dataType, tc.value); err == nil {
				t.Error("converted a value whose digits JavaScript had already lost")
			} else if !strings.Contains(err.Error(), "cannot be written exactly") {
				t.Errorf("refused for the wrong reason: %v", err)
			} else if !errors.Is(err, handshake.ErrPersistent) {
				t.Errorf("an ambiguous integer is persistent: %v", err)
			}
		})
	}

	outOfRange := []struct {
		name     string
		dataType string
		value    any
	}{
		{"int64 to SByte out of range", "SByte", int64(128)},
		{"int64 to Byte out of range", "Byte", int64(-1)},
		{"int64 to Int16 out of range", "Int16", int64(40000)},
		{"int64 to UInt16 out of range", "UInt16", int64(-1)},
		{"int64 to Int32 out of range", "Int32", int64(5000000000)},
		{"int64 to UInt32 out of range", "UInt32", int64(-1)},
		{"float64 to Int32 fractional", "Int32", 42.5},
		{"float64 to Float out of range", "Float", 1e300},
		// An out-of-range float-to-int conversion is implementation-defined
		// in Go: a host that saturates would write the clamped value, and
		// arm64 and amd64 clamp differently, so these are refused first.
		{"float64 above the range to Int64", "Int64", 1e19},
		{"float64 below the range to Int64", "Int64", -1e19},
		{"float64 at 2^63 to Int64", "Int64", 9223372036854775808.0},
		{"float64 at 2^64 to UInt64", "UInt64", 18446744073709551616.0},
		{"float64 far above the range to UInt64", "UInt64", 1.8446744073709552e19},
		// A float64 of 2^53 is what both 2^53 and 2^53+1 arrive as, so it is
		// ambiguous, not merely large. goja exports a whole number up to
		// 2^53 as int64, so a float64 this large has already lost digits;
		// the int64 2^53 is refused with the inexact cases above.
		{"float64 at 2^53 to Int64", "Int64", 9007199254740992.0},
		{"float64 at -2^53 to Int64", "Int64", -9007199254740992.0},
		{"float64 at 2^53 to UInt64", "UInt64", 9007199254740992.0},
		// UInt64 refuses the ambiguous values Int64 refuses.
		{"float64 above 2^53 to UInt64", "UInt64", 1e19},
		{"float64 above 2^53 to UInt64, the Int64 twin", "UInt64", 9007199254740994.0},
		{"float64 negative to UInt64", "UInt64", -42.0},
		// A *big.Int is exact, so it is refused only when it does not fit the
		// type. One too large for a Float lands on an infinity, which the
		// finite check refuses.
		{"*big.Int above Int64 to Int64", "Int64", new(big.Int).SetUint64(math.MaxUint64)},
		{"*big.Int negative to UInt64", "UInt64", big.NewInt(-1)},
		{"*big.Int beyond every float to Float", "Float", new(big.Int).Exp(big.NewInt(10), big.NewInt(400), nil)},
	}
	for _, tc := range outOfRange {
		t.Run(tc.name, func(t *testing.T) {
			variant, err := convertValue(tc.dataType, tc.value)
			if err == nil {
				t.Fatalf("expected an error, got variant %v", variant)
			}
			if !errors.Is(err, handshake.ErrPersistent) {
				t.Errorf("a value that will not convert is persistent: %v", err)
			}
		})
	}
}

func TestBinding_Read(t *testing.T) {
	node := mustAddress("ns=2;s=Ready", "", "")
	ctx := context.Background()

	t.Run("returns the node's value", func(t *testing.T) {
		fake := &fakeMachine{readFn: readValue(ua.StatusOK, mustVariant(ua.NewVariant(int32(7))))}
		resp, err := newTestBinding(fake).Read(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Value != int64(7) {
			t.Errorf("got %#v, want int64(7)", resp.Value)
		}
		if got := fake.ops; len(got) != 1 || !strings.HasPrefix(got[0], "read ns=2;s=Ready") {
			t.Errorf("the machine recorded %v", got)
		}
		if fake.ctxs[0] != ctx {
			t.Error("the ctx must be the one the caller passed")
		}
	})

	t.Run("an Uncertain is a transient error, not a value", func(t *testing.T) {
		for _, status := range []ua.StatusCode{ua.StatusUncertain, ua.StatusUncertainLastUsableValue} {
			fake := &fakeMachine{readFn: readValue(status, mustVariant(ua.NewVariant(true)))}
			resp, err := newTestBinding(fake).Read(ctx, node)
			if err == nil || errors.Is(err, handshake.ErrPersistent) {
				t.Fatalf("%s: want a transient error, got %v", status, err)
			}
			if !errors.Is(err, status) {
				t.Errorf("%s: the error must carry the status: %v", status, err)
			}
			if resp.Value != nil {
				t.Errorf("%s: got %#v, want no value", status, resp.Value)
			}
		}
	})

	t.Run("a Good with a sub-code is a value", func(t *testing.T) {
		fake := &fakeMachine{readFn: readValue(ua.StatusGoodLocalOverride, mustVariant(ua.NewVariant(true)))}
		resp, err := newTestBinding(fake).Read(ctx, node)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Value != true {
			t.Errorf("got %#v, want true", resp.Value)
		}
	})

	t.Run("a Bad status is an error", func(t *testing.T) {
		for _, tc := range []struct {
			status     ua.StatusCode
			persistent bool
		}{
			{ua.StatusBadTimeout, false},
			{ua.StatusBadNodeIDUnknown, true},
		} {
			fake := &fakeMachine{readFn: readValue(tc.status, nil)}
			_, err := newTestBinding(fake).Read(ctx, node)
			if err == nil {
				t.Fatalf("%s: expected an error", tc.status)
			}
			if got := errors.Is(err, handshake.ErrPersistent); got != tc.persistent {
				t.Errorf("%s: persistent=%v, want %v: %v", tc.status, got, tc.persistent, err)
			}
		}
	})

	t.Run("a transport fault is transient", func(t *testing.T) {
		fake := &fakeMachine{readFn: func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
			return nil, errors.New("connection closed")
		}}
		_, err := newTestBinding(fake).Read(ctx, node)
		if err == nil {
			t.Fatal("expected an error")
		}
		if errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("a transport fault must not be persistent: %v", err)
		}
	})

	t.Run("no connection is transient", func(t *testing.T) {
		b := &binding{client: func() opcuaClient { return nil }}
		_, err := b.Read(ctx, node)
		if err == nil {
			t.Fatal("expected an error")
		}
		if errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("a missing connection must not be persistent: %v", err)
		}
	})

	t.Run("maps what the server holds into the documented Go types", func(t *testing.T) {
		cases := []struct {
			name string
			have *ua.Variant
			want any
		}{
			{"bool", mustVariant(ua.NewVariant(true)), true},
			{"int8", mustVariant(ua.NewVariant(int8(-1))), int64(-1)},
			{"uint16", mustVariant(ua.NewVariant(uint16(2))), int64(2)},
			// A REAL is a float32, not a widened float64: the engine gives
			// the script the float64 with the float32's shortest decimal, so
			// a REAL 0.1 reads as 0.1.
			{"float32", mustVariant(ua.NewVariant(float32(1.5))), float32(1.5)},
			{"a REAL 0.1", mustVariant(ua.NewVariant(float32(0.1))), float32(0.1)},
			{"string", mustVariant(ua.NewVariant("x")), "x"},
			{"DateTime", mustVariant(ua.NewVariant(time.Date(2024, 3, 15, 12, 0, 0, 0, time.UTC))), "2024-03-15T12:00:00Z"},
			{"array", mustVariant(ua.NewVariant([]int32{1, 2})), []int64{1, 2}},
		}
		for _, tc := range cases {
			fake := &fakeMachine{readFn: readValue(ua.StatusOK, tc.have)}
			resp, err := newTestBinding(fake).Read(ctx, node)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if fmt.Sprintf("%#v", resp.Value) != fmt.Sprintf("%#v", tc.want) {
				t.Errorf("%s: got %#v, want %#v", tc.name, resp.Value, tc.want)
			}
		}
	})

	t.Run("a value with no documented form is persistent", func(t *testing.T) {
		fake := &fakeMachine{readFn: readValue(ua.StatusOK, mustVariant(ua.NewVariant([]byte("bytes"))))}
		_, err := newTestBinding(fake).Read(ctx, node)
		if err == nil {
			t.Fatal("expected an error")
		}
		if !errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("a byte string has no documented form, so the fault is persistent: %v", err)
		}
	})
}

func TestBinding_Write(t *testing.T) {
	node := mustAddress("ns=2;s=Setpoint", "Int32", "")
	ctx := context.Background()

	t.Run("returns nil only when the machine accepted it", func(t *testing.T) {
		fake := &fakeMachine{writeFn: writeStatus(ua.StatusOK)}
		if err := newTestBinding(fake).Write(ctx, node, int64(42)); err != nil {
			t.Fatal(err)
		}
		if fake.ctxs[0] != ctx {
			t.Error("the ctx must be the one the caller passed")
		}
	})

	t.Run("sends the value in the address's declared type", func(t *testing.T) {
		var got *ua.Variant
		fake := &fakeMachine{writeFn: func(_ context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error) {
			got = req.NodesToWrite[0].Value.Value
			return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
		}}
		if err := newTestBinding(fake).Write(ctx, node, int64(42)); err != nil {
			t.Fatal(err)
		}
		if got == nil || got.Value() != int32(42) {
			t.Errorf("got %#v, want int32(42)", got)
		}
	})

	t.Run("a status the server gives again is persistent, a transport fault is not", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			writeFn    func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error)
			persistent bool
		}{
			{
				"BadTypeMismatch",
				writeStatus(ua.StatusBadTypeMismatch), true,
			},
			{
				"BadTimeout",
				writeStatus(ua.StatusBadTimeout), false,
			},
			{
				"no result",
				func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
					return &ua.WriteResponse{}, nil
				}, false,
			},
			{
				"connection closed",
				func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
					return nil, errors.New("connection closed")
				}, false,
			},
		} {
			fake := &fakeMachine{writeFn: tc.writeFn}
			err := newTestBinding(fake).Write(ctx, node, int64(42))
			if err == nil {
				t.Fatalf("%s: expected an error", tc.name)
			}
			if got := errors.Is(err, handshake.ErrPersistent); got != tc.persistent {
				t.Errorf("%s: persistent=%v, want %v: %v", tc.name, got, tc.persistent, err)
			}
			if fake.writes != 1 {
				t.Errorf("%s: the binding attempted the write %d times, want 1: it never retries", tc.name, fake.writes)
			}
		}
	})

	t.Run("an address without a dataType is persistent", func(t *testing.T) {
		fake := &fakeMachine{writeFn: writeStatus(ua.StatusOK)}
		err := newTestBinding(fake).Write(ctx, mustAddress("ns=2;s=Setpoint", "", ""), int64(42))
		if err == nil {
			t.Fatal("expected an error")
		}
		if !errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("a write without a declared type is persistent: %v", err)
		}
		if fake.writes != 0 {
			t.Errorf("nothing may reach the machine: %d writes", fake.writes)
		}
	})

	t.Run("a value that will not convert is persistent and never sent", func(t *testing.T) {
		fake := &fakeMachine{writeFn: writeStatus(ua.StatusOK)}
		err := newTestBinding(fake).Write(ctx, node, "not a number")
		if err == nil || !errors.Is(err, handshake.ErrPersistent) {
			t.Fatalf("expected a persistent error, got %v", err)
		}
		if fake.writes != 0 {
			t.Errorf("nothing may reach the machine: %d writes", fake.writes)
		}
	})
}

func TestBinding_Call(t *testing.T) {
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	ctx := context.Background()

	t.Run("returns the outputs in the order the machine declares them", func(t *testing.T) {
		fake := &fakeMachine{callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			if req.ObjectID.String() != "ns=2;s=Machine" {
				t.Errorf("object: got %s", req.ObjectID)
			}
			if req.MethodID.String() != "ns=2;s=Start" {
				t.Errorf("method: got %s", req.MethodID)
			}
			return &ua.CallMethodResult{
				StatusCode:      ua.StatusOK,
				OutputArguments: []*ua.Variant{mustVariant(ua.NewVariant("done")), mustVariant(ua.NewVariant(int32(3)))},
			}, nil
		}}
		resp, err := newTestBinding(fake).Call(ctx, method, []any{true})
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.Outputs) != 2 || resp.Outputs[0] != "done" || resp.Outputs[1] != int64(3) {
			t.Errorf("got %#v, want [done 3]", resp.Outputs)
		}
		if fake.ctxs[0] != ctx {
			t.Error("the ctx must be the one the caller passed")
		}
	})

	t.Run("converts the inputs the script passed", func(t *testing.T) {
		var got []*ua.Variant
		fake := &fakeMachine{callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			got = req.InputArguments
			return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
		}}
		if _, err := newTestBinding(fake).Call(ctx, method, []any{true, int64(42), "x", 1.5}); err != nil {
			t.Fatal(err)
		}
		want := []any{true, int64(42), "x", 1.5}
		if len(got) != len(want) {
			t.Fatalf("got %d inputs, want %d", len(got), len(want))
		}
		for i := range want {
			if fmt.Sprintf("%T(%v)", got[i].Value(), got[i].Value()) != fmt.Sprintf("%T(%v)", want[i], want[i]) {
				t.Errorf("input %d: got %T(%v), want %T(%v)", i, got[i].Value(), got[i].Value(), want[i], want[i])
			}
		}
	})

	t.Run("an address without an objectId is persistent", func(t *testing.T) {
		fake := &fakeMachine{}
		_, err := newTestBinding(fake).Call(ctx, mustAddress("ns=2;s=Start", "", ""), nil)
		if err == nil || !errors.Is(err, handshake.ErrPersistent) {
			t.Fatalf("expected a persistent error, got %v", err)
		}
		if len(fake.ops) != 0 {
			t.Errorf("nothing may reach the machine: %v", fake.ops)
		}
	})

	t.Run("the method's own status is classified like a write's", func(t *testing.T) {
		for _, tc := range []struct {
			status     ua.StatusCode
			persistent bool
		}{
			{ua.StatusBadMethodInvalid, true},
			{ua.StatusBadTimeout, false},
		} {
			fake := &fakeMachine{callFn: func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
				return &ua.CallMethodResult{StatusCode: tc.status}, nil
			}}
			_, err := newTestBinding(fake).Call(ctx, method, nil)
			if err == nil {
				t.Fatalf("%s: expected an error", tc.status)
			}
			if got := errors.Is(err, handshake.ErrPersistent); got != tc.persistent {
				t.Errorf("%s: persistent=%v, want %v: %v", tc.status, got, tc.persistent, err)
			}
		}
	})

	t.Run("a transport fault is transient", func(t *testing.T) {
		fake := &fakeMachine{callFn: func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			return nil, errors.New("connection closed")
		}}
		_, err := newTestBinding(fake).Call(ctx, method, nil)
		if err == nil {
			t.Fatal("expected an error")
		}
		if errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("a transport fault must not be persistent: %v", err)
		}
	})

	t.Run("an input with no documented form is persistent", func(t *testing.T) {
		fake := &fakeMachine{}
		_, err := newTestBinding(fake).Call(ctx, method, []any{map[string]any{}})
		if err == nil || !errors.Is(err, handshake.ErrPersistent) {
			t.Fatalf("expected a persistent error, got %v", err)
		}
		if len(fake.ops) != 0 {
			t.Errorf("nothing may reach the machine: %v", fake.ops)
		}
	})
}

// typedMethodFake is a machine that declares its method's inputs the way a
// real server does, as a HasProperty reference named InputArguments whose
// value is the argument list; strictCall refuses a call whose variants are not
// the declared types, the way opc-plc does.
type typedMethodFake struct {
	*fakeMachine
	declared []*ua.Argument
}

func (f *typedMethodFake) Browse(ctx context.Context, req *ua.BrowseRequest) (*ua.BrowseResponse, error) {
	f.record(ctx, "browse "+req.NodesToBrowse[0].NodeID.String())
	return &ua.BrowseResponse{Results: []*ua.BrowseResult{{
		References: []*ua.ReferenceDescription{{
			NodeID:     ua.NewExpandedNodeID(ua.NewStringNodeID(2, "Start.InArgs"), "", 0),
			BrowseName: &ua.QualifiedName{Name: "InputArguments"},
			NodeClass:  ua.NodeClassVariable,
		}},
	}}}, nil
}

func (f *typedMethodFake) BrowseNext(ctx context.Context, _ *ua.BrowseNextRequest) (*ua.BrowseNextResponse, error) {
	f.record(ctx, "browse next")
	return nil, errors.New("typedMethodFake: the first page holds every reference")
}

// methodReadArguments answers the read of the InputArguments property with
// the fake's declared argument list.
func methodReadArguments(declared []*ua.Argument) func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
	return func(_ context.Context, _ *ua.ReadRequest) (*ua.ReadResponse, error) {
		eos := make([]*ua.ExtensionObject, len(declared))
		for i, a := range declared {
			eos[i] = ua.NewExtensionObject(a)
		}
		return &ua.ReadResponse{Results: []*ua.DataValue{{
			Status: ua.StatusOK,
			Value:  mustVariant(ua.NewVariant(eos)),
		}}}, nil
	}
}

// strictCall answers a call by checking every input variant against the
// declared type, as a strict server does.
func strictCall(declared []*ua.Argument, output *ua.Variant) func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
	return func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
		if len(req.InputArguments) != len(declared) {
			return &ua.CallMethodResult{StatusCode: ua.StatusBadArgumentsMissing}, nil
		}
		for i, arg := range req.InputArguments {
			if arg.Type() != ua.TypeID(declared[i].DataType.IntID()) {
				return &ua.CallMethodResult{
					StatusCode:           ua.StatusBadInvalidArgument,
					InputArgumentResults: []ua.StatusCode{ua.StatusBadTypeMismatch},
				}, nil
			}
		}
		return &ua.CallMethodResult{StatusCode: ua.StatusOK, OutputArguments: []*ua.Variant{output}}, nil
	}
}

func TestCall_ConvertsInputsToTheTypesTheMethodDeclares(t *testing.T) {
	ctx := context.Background()
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")

	t.Run("a method that declares Float and UInt32 accepts a float64 and an int64 from the script", func(t *testing.T) {
		fake := &typedMethodFake{fakeMachine: &fakeMachine{
			readFn: methodReadArguments([]*ua.Argument{
				{Name: "Float value", DataType: ua.NewNumericNodeID(0, 10), ValueRank: -1},
				{Name: "UInt32 value", DataType: ua.NewNumericNodeID(0, 7), ValueRank: -1},
			}),
			callFn: strictCall([]*ua.Argument{
				{Name: "Float value", DataType: ua.NewNumericNodeID(0, 10), ValueRank: -1},
				{Name: "UInt32 value", DataType: ua.NewNumericNodeID(0, 7), ValueRank: -1},
			}, mustVariant(ua.NewVariant(float32(5.5)))),
		}, declared: []*ua.Argument{
			{Name: "Float value", DataType: ua.NewNumericNodeID(0, 10), ValueRank: -1},
			{Name: "UInt32 value", DataType: ua.NewNumericNodeID(0, 7), ValueRank: -1},
		}}
		resp, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{2.5, int64(3)})
		if err != nil {
			t.Fatalf("the call must invoke the method with its declared types: %v", err)
		}
		// A method's Float output crosses as a float32, like a REAL a read
		// returns: the engine gives the script the float64 with the float32's
		// shortest decimal.
		if len(resp.Outputs) != 1 || resp.Outputs[0] != any(float32(5.5)) {
			t.Errorf("outputs: got %#v, want [float32(5.5)]", resp.Outputs)
		}
	})

	t.Run("a value that will not convert to the declared type is persistent and never sent", func(t *testing.T) {
		declared := []*ua.Argument{{Name: "Float value", DataType: ua.NewNumericNodeID(0, 10), ValueRank: -1}}
		fake := &typedMethodFake{fakeMachine: &fakeMachine{
			readFn: methodReadArguments(declared),
			callFn: strictCall(declared, nil),
		}}
		_, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{"not a number"})
		if err == nil || !errors.Is(err, handshake.ErrPersistent) {
			t.Fatalf("expected a persistent error, got %v", err)
		}
		for _, op := range fake.ops {
			if strings.HasPrefix(op, "call ") {
				t.Errorf("nothing may reach the machine: %v", fake.ops)
			}
		}
	})

	t.Run("a client that cannot browse keeps the Go-type mapping", func(t *testing.T) {
		var got []*ua.Variant
		fake := &fakeMachine{callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			got = req.InputArguments
			return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
		}}
		if _, err := newTestBinding(fake).Call(ctx, method, []any{2.5}); err != nil {
			t.Fatal(err)
		}
		if got[0].Type() != ua.TypeIDDouble || got[0].Value() != 2.5 {
			t.Errorf("input 0: got %T(%v), want a float64 double", got[0].Value(), got[0].Value())
		}
	})

	t.Run("the Go-type mapping keeps Int64 and Double for numbers it can send exactly", func(t *testing.T) {
		var got []*ua.Variant
		fake := &fakeMachine{callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			got = req.InputArguments
			return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
		}}
		if _, err := newTestBinding(fake).Call(ctx, method, []any{int64(42), 2.5, int64(maxExactInt - 1)}); err != nil {
			t.Fatal(err)
		}
		if len(got) != 3 || got[0].Type() != ua.TypeIDInt64 || got[1].Type() != ua.TypeIDDouble || got[2].Type() != ua.TypeIDInt64 {
			t.Errorf("inputs: got %v, want Int64, Double, Int64", got)
		}
	})

	for _, tc := range []struct {
		name  string
		value any
	}{
		{"Infinity", math.Inf(1)},
		{"-Infinity", math.Inf(-1)},
		{"NaN", math.NaN()},
		{"an int64 of 2^53", int64(maxExactInt)},
		{"an int64 of -2^53", int64(-maxExactInt)},
		{"a whole float64 above 2^53, as goja exports 2^53+1", float64(maxExactInt) * 2},
		{"a whole float64 of -1e20", -1e20},
	} {
		t.Run("the Go-type mapping refuses "+tc.name+" as persistent and sends nothing", func(t *testing.T) {
			fake := &fakeMachine{}
			_, err := newTestBinding(fake).Call(ctx, method, []any{tc.value})
			if err == nil || !errors.Is(err, handshake.ErrPersistent) {
				t.Fatalf("expected a persistent error, got %v", err)
			}
			for _, op := range fake.ops {
				if strings.HasPrefix(op, "call ") {
					t.Errorf("nothing may reach the machine: %v", fake.ops)
				}
			}
		})
	}

	t.Run("a server type in another namespace that reuses a built-in id keeps the Go-type mapping", func(t *testing.T) {
		// ns=2;i=7 is not UInt32 (ns=0;i=7); converting to UInt32 would
		// refuse 2.5 as not an integer.
		declared := []*ua.Argument{{Name: "custom", DataType: ua.NewNumericNodeID(2, 7), ValueRank: -1}}
		var got []*ua.Variant
		fake := &typedMethodFake{fakeMachine: &fakeMachine{
			readFn: methodReadArguments(declared),
			callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
				got = req.InputArguments
				return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
			},
		}, declared: declared}
		if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{2.5}); err != nil {
			t.Fatalf("an unrecognized declared type must keep the Go-type mapping: %v", err)
		}
		if len(got) != 1 || got[0].Type() != ua.TypeIDDouble || got[0].Value() != 2.5 {
			t.Errorf("inputs: got %v, want one Double 2.5", got)
		}
	})
}

// A method input declared as an array (ValueRank >= 0) has no single value
// form, so its declared element type must not guide the conversion: the
// Go-type mapping takes it. The assertions are on the variant the server
// receives, which converting to the declared scalar type would change (an
// int64 sent as Int32) or prevent (a float64 refused as not an integer).
func TestCall_DeclaredArrayInputKeepsTheGoTypeMapping(t *testing.T) {
	ctx := context.Background()
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")

	// One argument declared as an array of Int32 (ValueRank >= 0 is OPC UA's
	// "an array"): DataType names the scalar element type, Int32.
	arrayArg := &ua.Argument{Name: "values", DataType: ua.NewNumericNodeID(0, 6), ValueRank: 1}

	call := func(t *testing.T, input any) ([]*ua.Variant, error) {
		t.Helper()
		var received []*ua.Variant
		fake := &typedMethodFake{fakeMachine: &fakeMachine{
			readFn: methodReadArguments([]*ua.Argument{arrayArg}),
			callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
				received = req.InputArguments
				return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
			},
		}, declared: []*ua.Argument{arrayArg}}
		_, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{input})
		return received, err
	}

	t.Run("an int64 input is sent as the Go type, not the declared scalar type", func(t *testing.T) {
		received, err := call(t, int64(5))
		if err != nil {
			t.Fatalf("a scalar to an array-declared input must keep the Go-type mapping: %v", err)
		}
		if len(received) != 1 {
			t.Fatalf("the machine received %d variants, want 1", len(received))
		}
		// The Go-type mapping sends an int64 as Int64; the declared scalar
		// type would send Int32.
		if received[0].Type() != ua.TypeIDInt64 || received[0].Value() != int64(5) {
			t.Errorf("input 0: got type %v value %v, want the Go-type mapping's Int64 5 (an array-declared input must not be converted to the declared scalar type Int32)",
				received[0].Type(), received[0].Value())
		}
	})

	t.Run("a float64 input is sent as a Double, not refused as an Int32", func(t *testing.T) {
		received, err := call(t, 2.5)
		if err != nil {
			t.Fatalf("a float64 to an array-declared input must keep working: %v", err)
		}
		if len(received) != 1 {
			t.Fatalf("the machine received %d variants, want 1", len(received))
		}
		if received[0].Type() != ua.TypeIDDouble || received[0].Value() != 2.5 {
			t.Errorf("input 0: got type %v value %v, want the Go-type mapping's Double 2.5",
				received[0].Type(), received[0].Value())
		}
	})
}

// pagedMethodFake is a server that splits the method's references into
// pages, handing out a continuation point per further page, and records
// which points the client releases.
type pagedMethodFake struct {
	*fakeMachine
	pages     [][]*ua.ReferenceDescription
	browseErr error         // returned by Browse when set
	nextErr   error         // returned by a BrowseNext that follows a point, when set
	empty     bool          // Browse answers without a result
	status    ua.StatusCode // the first page's status; Good when zero
	released  []string      // continuation points the client released
}

func (f *pagedMethodFake) page(i int) *ua.BrowseResult {
	r := &ua.BrowseResult{StatusCode: ua.StatusOK, References: f.pages[i]}
	if i == 0 && f.status != 0 {
		r.StatusCode = f.status
	}
	if i+1 < len(f.pages) {
		r.ContinuationPoint = []byte(fmt.Sprintf("page %d", i+1))
	}
	return r
}

func (f *pagedMethodFake) Browse(ctx context.Context, req *ua.BrowseRequest) (*ua.BrowseResponse, error) {
	f.record(ctx, "browse "+req.NodesToBrowse[0].NodeID.String())
	if f.browseErr != nil {
		return nil, f.browseErr
	}
	if f.empty {
		return &ua.BrowseResponse{}, nil
	}
	return &ua.BrowseResponse{Results: []*ua.BrowseResult{f.page(0)}}, nil
}

func (f *pagedMethodFake) BrowseNext(ctx context.Context, req *ua.BrowseNextRequest) (*ua.BrowseNextResponse, error) {
	point := string(req.ContinuationPoints[0])
	if req.ReleaseContinuationPoints {
		f.record(ctx, "release "+point)
		f.released = append(f.released, point)
		return &ua.BrowseNextResponse{Results: []*ua.BrowseResult{{StatusCode: ua.StatusOK}}}, nil
	}
	f.record(ctx, "browse next "+point)
	if f.nextErr != nil {
		return nil, f.nextErr
	}
	var i int
	if _, err := fmt.Sscanf(point, "page %d", &i); err != nil || i >= len(f.pages) {
		return &ua.BrowseNextResponse{Results: []*ua.BrowseResult{{StatusCode: ua.StatusBadContinuationPointInvalid}}}, nil
	}
	return &ua.BrowseNextResponse{Results: []*ua.BrowseResult{f.page(i)}}, nil
}

// propertyRef is a HasProperty reference of the given name.
func propertyRef(name string) *ua.ReferenceDescription {
	return &ua.ReferenceDescription{
		NodeID:     ua.NewExpandedNodeID(ua.NewStringNodeID(2, "Start."+name), "", 0),
		BrowseName: &ua.QualifiedName{Name: name},
		NodeClass:  ua.NodeClassVariable,
	}
}

// A server may page a method's references; the declaration on a later page
// still converts the inputs, and the point left over once it is found is
// released.
func TestCall_FollowsBrowseContinuationPoints(t *testing.T) {
	ctx := context.Background()
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	declared := []*ua.Argument{{Name: "UInt32 value", DataType: ua.NewNumericNodeID(0, 7), ValueRank: -1}}
	fake := &pagedMethodFake{
		fakeMachine: &fakeMachine{readFn: methodReadArguments(declared), callFn: strictCall(declared, nil)},
		pages: [][]*ua.ReferenceDescription{
			{propertyRef("Description")},
			{propertyRef("InputArguments")},
			{propertyRef("OutputArguments")},
		},
	}
	if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{int64(3)}); err != nil {
		t.Fatalf("the declaration on the second page must convert the input: %v", err)
	}
	want := []string{
		"browse ns=2;s=Start",
		"browse next page 1",
		"release page 2",
		"read ns=2;s=Start.InputArguments",
		"call ns=2;s=Start on ns=2;s=Machine",
	}
	if !reflect.DeepEqual(fake.ops, want) {
		t.Errorf("ops: got %q, want %q", fake.ops, want)
	}

	t.Run("a method without InputArguments on any page keeps the Go-type mapping", func(t *testing.T) {
		var got []*ua.Variant
		fake := &pagedMethodFake{
			fakeMachine: &fakeMachine{callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
				got = req.InputArguments
				return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
			}},
			pages: [][]*ua.ReferenceDescription{{propertyRef("Description")}, {propertyRef("OutputArguments")}},
		}
		if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{2.5}); err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0].Type() != ua.TypeIDDouble {
			t.Errorf("inputs: got %v, want one Double", got)
		}
		if len(fake.released) != 0 {
			t.Errorf("the last page has no point to release, released %q", fake.released)
		}
	})

	t.Run("a BrowseNext that fails releases the point it asked for and sends nothing", func(t *testing.T) {
		fake := &pagedMethodFake{
			fakeMachine: &fakeMachine{},
			pages:       [][]*ua.ReferenceDescription{{propertyRef("Description")}, {propertyRef("InputArguments")}},
			nextErr:     errors.New("connection reset"),
		}
		if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{2.5}); err == nil {
			t.Fatal("a failed lookup must fail the call")
		}
		if want := []string{"page 1"}; !reflect.DeepEqual(fake.released, want) {
			t.Errorf("released: got %q, want %q", fake.released, want)
		}
		for _, op := range fake.ops {
			if strings.HasPrefix(op, "call ") {
				t.Errorf("nothing may reach the machine: %v", fake.ops)
			}
		}
	})

	t.Run("a server that pages past the cap is released and keeps the Go-type mapping", func(t *testing.T) {
		var got []*ua.Variant
		fake := &pagedMethodFake{fakeMachine: &fakeMachine{callFn: func(_ context.Context, req *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			got = req.InputArguments
			return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
		}}}
		for i := 0; i < maxBrowsePages+4; i++ {
			fake.pages = append(fake.pages, []*ua.ReferenceDescription{propertyRef(fmt.Sprintf("Property%d", i))})
		}
		if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{2.5}); err != nil {
			t.Fatal(err)
		}
		if want := []string{fmt.Sprintf("page %d", maxBrowsePages)}; !reflect.DeepEqual(fake.released, want) {
			t.Errorf("released: got %q, want %q", fake.released, want)
		}
		if len(got) != 1 || got[0].Type() != ua.TypeIDDouble {
			t.Errorf("inputs: got %v, want one Double", got)
		}
	})
}

// A lookup that failed for a reason a retry can fix is transient, and the
// call is not sent: mapped by Go type, the inputs could reach a strict server
// as variants it refuses. A lookup the server will refuse again, such as one
// without the Browse service, keeps the Go-type mapping.
func TestCall_InputTypeLookupFailures(t *testing.T) {
	ctx := context.Background()
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	okCall := func(_ context.Context, _ *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
		return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
	}
	called := func(ops []string) bool {
		for _, op := range ops {
			if strings.HasPrefix(op, "call ") {
				return true
			}
		}
		return false
	}

	for _, tc := range []struct {
		name      string
		browseErr error
		status    ua.StatusCode
		readFn    func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error)
	}{
		{name: "a browse result with a Bad communication status", status: ua.StatusBadCommunicationError},
		{name: "a browse result with an Uncertain status", status: ua.StatusUncertain},
		{name: "a browse that lost the connection", browseErr: errors.New("connection reset")},
		{name: "a browse that timed out", browseErr: ua.StatusBadTimeout},
		{
			name: "a read of InputArguments that lost the connection",
			readFn: func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
				return nil, errors.New("connection reset")
			},
		},
		{name: "a read of InputArguments with a Bad communication status", readFn: readValue(ua.StatusBadCommunicationError, nil)},
		{name: "a read of InputArguments with an Uncertain status", readFn: readValue(ua.StatusUncertain, nil)},
	} {
		t.Run(tc.name+" is transient and sends no call", func(t *testing.T) {
			fake := &pagedMethodFake{
				fakeMachine: &fakeMachine{readFn: tc.readFn, callFn: okCall},
				pages:       [][]*ua.ReferenceDescription{{propertyRef("InputArguments")}},
				browseErr:   tc.browseErr,
				status:      tc.status,
			}
			_, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{int64(1)})
			if err == nil || errors.Is(err, handshake.ErrPersistent) {
				t.Fatalf("want a transient error, got %v", err)
			}
			if called(fake.ops) {
				t.Errorf("nothing may be called: %v", fake.ops)
			}
		})
	}

	// A server that answers the lookup without a result would answer every
	// call's lookup that way; blocking on it would stop every call.
	for _, tc := range []struct {
		name   string
		empty  bool
		readFn func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error)
	}{
		{name: "a browse without a result", empty: true},
		{
			name: "a read of InputArguments without a result",
			readFn: func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
				return &ua.ReadResponse{}, nil
			},
		},
	} {
		t.Run(tc.name+" keeps the Go-type mapping", func(t *testing.T) {
			fake := &pagedMethodFake{
				fakeMachine: &fakeMachine{readFn: tc.readFn, callFn: okCall},
				pages:       [][]*ua.ReferenceDescription{{propertyRef("InputArguments")}},
				empty:       tc.empty,
			}
			if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{int64(1)}); err != nil {
				t.Fatal(err)
			}
			if !called(fake.ops) {
				t.Errorf("the call must be sent: %v", fake.ops)
			}
		})
	}

	t.Run("a server without the Browse service keeps the Go-type mapping", func(t *testing.T) {
		fake := &pagedMethodFake{
			fakeMachine: &fakeMachine{callFn: okCall},
			pages:       [][]*ua.ReferenceDescription{nil},
			browseErr:   ua.StatusBadServiceUnsupported,
		}
		if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{int64(1)}); err != nil {
			t.Fatal(err)
		}
		if !called(fake.ops) {
			t.Errorf("the call must be sent: %v", fake.ops)
		}
	})
}

// A call without inputs has nothing to convert, so it does not look up the
// declaration.
func TestCall_WithoutInputsSkipsTheLookup(t *testing.T) {
	fake := &pagedMethodFake{
		fakeMachine: &fakeMachine{callFn: func(_ context.Context, _ *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			return &ua.CallMethodResult{StatusCode: ua.StatusOK}, nil
		}},
		pages: [][]*ua.ReferenceDescription{{propertyRef("InputArguments")}},
	}
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(context.Background(), method, nil); err != nil {
		t.Fatal(err)
	}
	if want := []string{"call ns=2;s=Start on ns=2;s=Machine"}; !reflect.DeepEqual(fake.ops, want) {
		t.Errorf("ops: got %q, want %q", fake.ops, want)
	}
}

// gopcua decodes a Byte array into ua.ByteArray, a defined type, so a Go
// type switch's `case []uint8` does not match it; the test decodes real wire
// bytes for that reason. A ByteString decodes to a plain []uint8 and is
// refused, because a script has no value form for it.
func TestVariantToValue_AByteArrayOffTheWireIsAnIntegerArray(t *testing.T) {
	// TypeIDByte (3) with the array-values bit (0x80), length 3, then the
	// bytes. This is what a PLC's Byte[] tag looks like on the wire.
	wire := []byte{0x80 | 3, 3, 0, 0, 0, 1, 2, 250}
	var v ua.Variant
	if _, err := v.Decode(wire); err != nil {
		t.Fatalf("decoding the wire bytes: %v", err)
	}
	if v.Type() != ua.TypeIDByte {
		t.Fatalf("decoded as %v, want TypeIDByte -- this test's premise has moved", v.Type())
	}

	got, err := variantToValue(&v)
	if err != nil {
		t.Fatalf("a Byte array off the wire was refused: %v", err)
	}
	want := []int64{1, 2, 250}
	gotSlice, ok := got.([]int64)
	if !ok || len(gotSlice) != len(want) {
		t.Fatalf("got %T(%v), want %T(%v)", got, got, want, want)
	}
	for i := range want {
		if gotSlice[i] != want[i] {
			t.Fatalf("got %v, want %v", gotSlice, want)
		}
	}

	// A ByteString is a different thing and still has no value form.
	byteString, err := ua.NewVariant([]byte{1, 2, 250})
	if err != nil {
		t.Fatalf("building the ByteString: %v", err)
	}
	if byteString.Type() != ua.TypeIDByteString {
		t.Fatalf("expected a ByteString, got %v", byteString.Type())
	}
	if _, convErr := variantToValue(byteString); convErr == nil {
		t.Error("a ByteString was converted; a script has no value form for it")
	} else if !strings.Contains(convErr.Error(), "ByteString") {
		t.Errorf("the refusal should name what it refused, got %v", convErr)
	}
}

// gopcua's decoder produces its own defined types, which a type switch
// treats as distinct from what they wrap: StatusCode is a uint32, XMLElement
// a string, and a DateTime array a slice of a scalar the binding converts.
// The variants are encoded and decoded through the wire form, because an
// in-process ua.NewVariant does not reproduce what a server sends.
func TestVariantToValue_TheDecodersOwnDefinedTypesConvert(t *testing.T) {
	roundTrip := func(t *testing.T, value any) *ua.Variant {
		t.Helper()
		built, err := ua.NewVariant(value)
		if err != nil {
			t.Fatalf("building a variant from %T: %v", value, err)
		}
		wire, err := built.Encode()
		if err != nil {
			t.Fatalf("encoding %T: %v", value, err)
		}
		var decoded ua.Variant
		if _, err := decoded.Decode(wire); err != nil {
			t.Fatalf("decoding %T: %v", value, err)
		}
		return &decoded
	}

	now := time.Date(2026, 11, 26, 16, 30, 0, 0, time.UTC)

	for _, tc := range []struct {
		name  string
		value any
		want  any
	}{
		{
			name:  "a status code",
			value: ua.StatusCode(0x80340000),
			want:  int64(0x80340000),
		},
		{
			name:  "an array of status codes",
			value: []ua.StatusCode{ua.StatusOK, ua.StatusCode(0x80340000)},
			want:  []int64{0, 0x80340000},
		},
		{
			name:  "an XML element",
			value: ua.XMLElement("<a/>"),
			want:  "<a/>",
		},
		{
			name:  "an array of XML elements",
			value: []ua.XMLElement{"<a/>", "<b/>"},
			want:  []string{"<a/>", "<b/>"},
		},
		{
			name:  "an array of timestamps",
			value: []time.Time{now},
			want:  []string{now.Format(time.RFC3339Nano)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := variantToValue(roundTrip(t, tc.value))
			if err != nil {
				t.Fatalf("refused: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %T(%v), want %T(%v)", got, got, tc.want, tc.want)
			}
		})
	}

	// Structured types have no value form a script can hold, so they stay
	// refused.
	for _, value := range []any{
		ua.NewStringNodeID(2, "Setpoint"),
		&ua.QualifiedName{NamespaceIndex: 2, Name: "Setpoint"},
	} {
		if _, err := variantToValue(roundTrip(t, value)); err == nil {
			t.Errorf("%T was converted; a script has no value form for it", value)
		}
	}
}

// NaN and Infinity come from a script's arithmetic, never from a setpoint a
// machine means, so a Double or Float node never receives them.
func TestConvertValue_RefusesNonFiniteFloats(t *testing.T) {
	for _, dataType := range []string{"Double", "Float"} {
		for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			_, err := convertValue(dataType, v)
			if !errors.Is(err, handshake.ErrPersistent) {
				t.Errorf("%s %v: want a persistent refusal, got %v", dataType, v, err)
			}
		}
	}
}

// A 64-bit integer type crosses as a *big.Int for every value, so the
// script compares it as v === 5n and a node's JavaScript type does not
// change with its value: the engine would refuse a Go integer beyond ±2^53,
// and a smaller one would read as a number.
func TestVariantToValue_ReturnsInt64AsABigInt(t *testing.T) {
	for _, tc := range []struct {
		value any
		want  *big.Int
	}{
		{int64(5), big.NewInt(5)},
		{int64(-(1 << 53)), big.NewInt(-(1 << 53))},
		// Beyond 2^53 a JavaScript number would round; a BigInt is exact.
		{int64(1<<53 + 1), big.NewInt(1<<53 + 1)},
		{int64(math.MaxInt64), big.NewInt(math.MaxInt64)},
		{uint64(1<<53 + 1), new(big.Int).SetUint64(1<<53 + 1)},
		{uint64(math.MaxUint64), new(big.Int).SetUint64(math.MaxUint64)},
	} {
		variant, err := ua.NewVariant(tc.value)
		if err != nil {
			t.Fatalf("NewVariant(%v): %v", tc.value, err)
		}
		got, err := variantToValue(variant)
		if err != nil {
			t.Fatalf("%T %v: %v", tc.value, tc.value, err)
		}
		if got.(*big.Int).Cmp(tc.want) != 0 {
			t.Errorf("%T %v: got %v, want %v", tc.value, tc.value, got, tc.want)
		}
	}
	// An array tag of a 64-bit integer type is an array of BigInts.
	for _, v := range []any{[]int64{1, 1<<53 + 1}, []uint64{1, 1<<53 + 1}} {
		variant, err := ua.NewVariant(v)
		if err != nil {
			t.Fatalf("NewVariant(%v): %v", v, err)
		}
		got, err := variantToValue(variant)
		if err != nil {
			t.Fatalf("%T %v: %v", v, v, err)
		}
		arr, ok := got.([]*big.Int)
		if !ok || len(arr) != 2 || arr[1].Cmp(big.NewInt(1<<53+1)) != 0 {
			t.Errorf("%T %v: got %#v, want an array of BigInts", v, v, got)
		}
	}
}

// A server that refuses a whole request returns its status as the call's
// error. The status is classed like a per-node one, so an unsupported
// service is persistent; a transport fault stays transient.
func TestBinding_RequestLevelStatusIsClassed(t *testing.T) {
	fake := &fakeMachine{
		readFn: func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
			return nil, ua.StatusBadServiceUnsupported
		},
		writeFn: func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
			return nil, ua.StatusBadUserAccessDenied
		},
		callFn: func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			return nil, errors.New("EOF")
		},
	}
	b := newTestBinding(fake)
	if _, err := b.Read(context.Background(), mustAddress("ns=2;s=Ready", "", "")); !errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("read refused with BadServiceUnsupported: want persistent, got %v", err)
	}
	if err := b.Write(context.Background(), mustAddress("ns=2;s=Setpoint", "Int32", ""), int64(1)); !errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("write refused with BadUserAccessDenied: want persistent, got %v", err)
	}
	_, err := b.Call(context.Background(), mustAddress("ns=2;s=Start", "", "ns=2;s=Machine"), nil)
	if err == nil || errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("call that hit a transport fault: want transient, got %v", err)
	}
}

// An error quotes at most maxShownValue bytes of a value, so a large or
// sensitive payload is not copied into the log whole.
func TestConvertValue_QuotesAValueCutShort(t *testing.T) {
	_, err := convertValue("Int32", strings.Repeat("x", 1<<20))
	if err == nil {
		t.Fatal("a string is not an Int32")
	}
	if len(err.Error()) > 1024 {
		t.Errorf("the error quotes %d bytes; want the value cut short", len(err.Error()))
	}
}

// An error names the operation, the address with its type, and the reason
// once each, and stays persistent through the wrapping.
func TestBinding_ErrorsNameTheOperationAddressAndReason(t *testing.T) {
	ctx := context.Background()
	fake := &fakeMachine{writeFn: writeStatus(ua.StatusBadTypeMismatch)}
	b := newTestBinding(fake)

	for _, tc := range []struct {
		name    string
		err     error
		address string // appears exactly once
		want    []string
	}{
		{
			"a value out of range",
			b.Write(ctx, mustAddress("ns=2;s=Setpoint", "Int16", ""), int64(40000)),
			"ns=2;s=Setpoint",
			[]string{"write ns=2;s=Setpoint (Int16): ", "40000", "out of range"},
		},
		{
			"a value of the wrong type",
			b.Write(ctx, mustAddress("ns=2;s=Setpoint", "Int32", ""), "42"),
			"ns=2;s=Setpoint",
			[]string{"write ns=2;s=Setpoint (Int32): ", "string", "not an integer"},
		},
		{
			"a status the server gives again",
			b.Write(ctx, mustAddress("ns=2;s=Setpoint", "Int32", ""), int64(1)),
			"ns=2;s=Setpoint",
			[]string{"write ns=2;s=Setpoint (Int32): ", "BadTypeMismatch"},
		},
		{
			"a declared input type",
			func() error {
				declared := []*ua.Argument{{Name: "Float value", DataType: ua.NewNumericNodeID(0, uint32(ua.TypeIDFloat)), ValueRank: -1}}
				typed := &typedMethodFake{fakeMachine: &fakeMachine{readFn: methodReadArguments(declared)}}
				_, err := (&binding{client: func() opcuaClient { return typed }}).Call(ctx, mustAddress("ns=2;s=Start", "", "ns=2;s=Machine"), []any{"x"})
				return err
			}(),
			"ns=2;s=Start",
			[]string{"call ns=2;s=Start: input 0 (Float): ", "not a number"},
		},
		{
			"an output a script cannot read",
			func() error {
				byteString, err := ua.NewVariant([]byte{1, 2})
				if err != nil {
					t.Fatalf("building the ByteString: %v", err)
				}
				outputs := &fakeMachine{callFn: func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
					return &ua.CallMethodResult{StatusCode: ua.StatusOK, OutputArguments: []*ua.Variant{ua.MustVariant(true), byteString}}, nil
				}}
				_, err = newTestBinding(outputs).Call(ctx, mustAddress("ns=2;s=Start", "", "ns=2;s=Machine"), nil)
				return err
			}(),
			"ns=2;s=Start",
			[]string{"call ns=2;s=Start: output 1: ", "ByteString"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, handshake.ErrPersistent) {
				t.Fatalf("want a persistent error, got %v", tc.err)
			}
			if n := strings.Count(tc.err.Error(), tc.address); n != 1 {
				t.Errorf("%q names %q %d times, want once", tc.err, tc.address, n)
			}
			for _, w := range tc.want {
				if !strings.Contains(tc.err.Error(), w) {
					t.Errorf("%q does not contain %q", tc.err, w)
				}
			}
		})
	}
}

// The server's status survives every layer the output wraps it in, so a
// caller can still ask which status it was: the OutcomeError the output
// returns, the opError naming the operation, and the persistentError marker.
func TestBinding_StatusSurvivesTheWrapping(t *testing.T) {
	b := newTestBinding(&fakeMachine{writeFn: writeStatus(ua.StatusBadTypeMismatch)})
	writeErr := b.Write(context.Background(), mustAddress("ns=2;s=Setpoint", "Int32", ""), int64(1))
	var err error = &outcomeError{
		Outcome: handshake.Persistent,
		Err:     fmt.Errorf("write ns=2;s=Setpoint (Int32) failed: %w", writeErr),
	}

	var op *opError
	if !errors.As(err, &op) || op.op != "write" {
		t.Errorf("errors.As does not find the opError: %v", err)
	}
	var code ua.StatusCode
	if !errors.As(err, &code) {
		t.Fatalf("errors.As does not find the status in %v", err)
	}
	if code != ua.StatusBadTypeMismatch {
		t.Errorf("status: got %v, want BadTypeMismatch", code)
	}
}

// The names a dataType may take are pinned, because the deprecated
// nodeMappings accept every name in uaTypes but convert with their own
// convertToVariant. A type added to uaTypes must be added here, and to
// convertToVariant, which the second half checks.
func TestSupportedDataTypeNames_ArePinned(t *testing.T) {
	want := []string{
		"Boolean", "SByte", "Byte", "Int16", "UInt16", "Int32", "UInt32",
		"Int64", "UInt64", "Float", "Double", "String", "DateTime",
	}
	if got := supportedDataTypeNames(); !reflect.DeepEqual(got, want) {
		t.Errorf("supportedDataTypeNames() = %v, want %v", got, want)
	}
	output := &OPCUAOutput{}
	for _, name := range supportedDataTypeNames() {
		// The value is wrong for every type; only the refusal's reason matters.
		if _, err := output.convertToVariant(struct{}{}, name); err != nil && strings.Contains(err.Error(), "unsupported data type") {
			t.Errorf("convertToVariant does not support %s, which nodeMappings accept: %v", name, err)
		}
	}
}

// Every Uncertain status a server can answer a read with is classified, and
// the classification carries its reason here. None of them is defined by the
// specification as clearing on its own, so the default is the condition that
// holds: the message then names the status to put in acceptStatusCodes,
// instead of the message spending its retry budget on a node nobody is going
// to touch.
func TestReadStatusErr_ClassifiesEveryUncertainStatus(t *testing.T) {
	a := mustAddress("ns=2;s=Ready", "", "")
	cases := []struct {
		status ua.StatusCode
		clears bool
		why    string
	}{
		{ua.StatusUncertain, true, "no reason given, so the benefit of the doubt: the next read may be Good"},
		{ua.StatusUncertainLastUsableValue, true, "whatever was updating the node has stopped; it resumes"},
		{ua.StatusUncertainNoCommunicationLastUsableValue, true, "the server cannot reach the device right now; the device comes back"},
		{ua.StatusUncertainSubstituteValue, false, "an operator wrote the value by hand; it stands until they undo it"},
		{ua.StatusUncertainTransducerInManual, false, "the transducer is in manual; a person put it there"},
		{ua.StatusUncertainSimulatedValue, false, "the node is simulated, which is a commissioning decision"},
		{ua.StatusUncertainInitialValue, false, "the node is out of service while it is configured"},
		{ua.StatusUncertainSensorNotAccurate, false, "the value is at a sensor limit; the process has to move"},
		{ua.StatusUncertainSensorCalibration, false, "the sensor needs calibrating, which is an engineer with a tool"},
		{ua.StatusUncertainEngineeringUnitsExceeded, false, "outside the range configured for the parameter"},
		{ua.StatusUncertainSubNormal, false, "fewer Good sources than the node requires"},
		{ua.StatusUncertainDataSubNormal, false, "fewer Good sources than the node requires"},
		{ua.StatusUncertainConfigurationError, false, "a configuration issue at the server"},
		{ua.StatusUncertainDominantValueChanged, false, "an engineering unit changed and has not been applied"},
		{ua.StatusUncertainDependentValueChanged, false, "an engineering unit changed and has not been applied"},
		{ua.StatusUncertainNotAllNodesAvailable, false, "a node the server needs is missing; someone restores it"},
		{ua.StatusUncertainReferenceNotDeleted, false, "an address space edit the server would not fully make"},
		{ua.StatusUncertainReferenceOutOfServer, false, "the reference points outside this server"},
	}
	seen := map[ua.StatusCode]bool{}
	for _, tc := range cases {
		if seen[tc.status] {
			t.Errorf("%s appears twice in the table", tc.status)
		}
		seen[tc.status] = true
		err := readStatusErr(a, tc.status)
		if !errors.Is(err, handshake.ErrNoReading) {
			t.Errorf("%s: the machine answered, so the read has no reading in it rather than having failed (%s): %v",
				statusName(tc.status), tc.why, err)
		}
		if got := errors.Is(err, handshake.ErrPersistent); got == tc.clears {
			t.Errorf("%s: persistent=%v, want %v (%s)", statusName(tc.status), got, !tc.clears, tc.why)
		}
		if !errors.Is(err, tc.status) {
			t.Errorf("%s: the error must still carry the status: %v", statusName(tc.status), err)
		}
	}
	// A status the specification adds later must be classified here rather
	// than falling into whichever branch happens to catch it.
	for code := range ua.StatusCodes {
		if isUncertainStatus(code) && !seen[code] {
			t.Errorf("%s is an Uncertain status with no row in the table; classify it with its reason", statusName(code))
		}
	}
}

// The two Bad statuses that mean "the first value has not arrived yet" are
// the ones a wait exists to poll through. The specification puts that state
// in Bad, not in Uncertain.
func TestStatusErr_MarksWaitingStatusesNoReading(t *testing.T) {
	a := mustAddress("ns=2;s=Level", "", "")
	for _, status := range []ua.StatusCode{ua.StatusBadWaitingForInitialData, ua.StatusBadNoCommunication} {
		err := readStatusErr(a, status)
		if !errors.Is(err, handshake.ErrNoReading) {
			t.Errorf("%s: want a read with no reading in it, so a wait polls through it: %v", statusName(status), err)
		}
		if errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("%s: want transient, because the value is on its way: %v", statusName(status), err)
		}
	}
	// A Bad status that is not one of those is a plain failure: waiting
	// cannot produce a value the server says does not exist.
	err := readStatusErr(a, ua.StatusBadNodeIDUnknown)
	if errors.Is(err, handshake.ErrNoReading) {
		t.Errorf("BadNodeIdUnknown: a wait must not poll through a node that is not there: %v", err)
	}
	if !errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("BadNodeIdUnknown: want persistent: %v", err)
	}
}

// The error is where this feature is taught, so it names the status and the
// one remedy that applies to it, and never two. The product has already
// decided which remedy that is; a user who has to look it up has been handed
// that work back.
func TestReadError_SuggestsTheOneRemedyThatApplies(t *testing.T) {
	a := mustAddress("ns=2;s=Ready", "", "")
	cases := []struct {
		name    string
		status  ua.StatusCode
		says    []string
		saysNot []string
	}{
		{
			name:    "a status that clears sends the reader to wait_until",
			status:  ua.StatusUncertainLastUsableValue,
			says:    []string{"UncertainLastUsableValue", "clears by itself", "opcua.wait_until({ nodeId: \"ns=2;s=Ready\" }"},
			saysNot: []string{"acceptStatusCodes"},
		},
		{
			name:    "a status that holds sends the reader to acceptStatusCodes, spelled out",
			status:  ua.StatusUncertainSensorNotAccurate,
			says:    []string{"UncertainSensorNotAccurate", "holds until the condition at the server changes", `acceptStatusCodes: ["UncertainSensorNotAccurate"]`},
			saysNot: []string{"wait_until"},
		},
		{
			name:    "a Bad status offers neither, because neither would work",
			status:  ua.StatusBadNodeIDUnknown,
			says:    []string{"BadNodeIdUnknown", "A Bad status carries no value"},
			saysNot: []string{"wait_until", "acceptStatusCodes"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := readStatusErr(a, tc.status).Error()
			for _, want := range tc.says {
				if !strings.Contains(got, want) {
					t.Errorf("the error does not say %q:\n%s", want, got)
				}
			}
			for _, unwanted := range tc.saysNot {
				if strings.Contains(got, unwanted) {
					t.Errorf("the error offers %q as well, and one remedy applies:\n%s", unwanted, got)
				}
			}
		})
	}
}

// An address that named a status answers the same shape from every read,
// Good ones included. A shape that followed the server's answer could not be
// written against: the script would have to test which one it got.
func TestRead_AcceptStatusCodesReturnsTheSameShapeForEveryStatus(t *testing.T) {
	a, err := parseAddress(map[string]any{
		"nodeId":            "ns=2;s=Oven.Temp",
		"acceptStatusCodes": []any{"UncertainSensorNotAccurate"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status ua.StatusCode
		want   string
	}{
		{ua.StatusUncertainSensorNotAccurate, "UncertainSensorNotAccurate"},
		{ua.StatusOK, "Good"},
	} {
		fake := &fakeMachine{readFn: readValue(tc.status, mustVariant(ua.NewVariant(float64(212.4))))}
		resp, err := newTestBinding(fake).Read(context.Background(), a)
		if err != nil {
			t.Fatalf("%s: %v", statusName(tc.status), err)
		}
		got, ok := resp.Value.(map[string]any)
		if !ok {
			t.Fatalf("%s: got %#v, want an object with value and status", statusName(tc.status), resp.Value)
		}
		if got["value"] != float64(212.4) || got["status"] != tc.want {
			t.Errorf("%s: got %#v, want value 212.4 and status %q", statusName(tc.status), got, tc.want)
		}
	}
}

// acceptStatusCodes is an escape hatch, so a value it lets through under a
// non-Good status is logged as a warning that names the node, the status and
// the setting. A Good read through the same address logs nothing.
func TestRead_AnAcceptedStatusIsLoggedAsAWarning(t *testing.T) {
	a, err := parseAddress(map[string]any{
		"nodeId":            "ns=2;s=Oven.Temp",
		"acceptStatusCodes": []any{"UncertainSensorNotAccurate"},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		status ua.StatusCode
		warns  bool
	}{
		{ua.StatusUncertainSensorNotAccurate, true},
		{ua.StatusOK, false},
	} {
		logs := &strings.Builder{}
		b := newTestBinding(&fakeMachine{readFn: readValue(tc.status, mustVariant(ua.NewVariant(float64(212.4))))})
		b.log = service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(logs, nil)))
		if _, err := b.Read(context.Background(), a); err != nil {
			t.Fatalf("%s: %v", statusName(tc.status), err)
		}
		got := logs.String()
		if !tc.warns {
			if got != "" {
				t.Errorf("a Good read must log nothing, got: %s", got)
			}
			continue
		}
		for _, want := range []string{"level=WARN", "ns=2;s=Oven.Temp", "UncertainSensorNotAccurate", "acceptStatusCodes"} {
			if !strings.Contains(got, want) {
				t.Errorf("the warning must say %q, got: %s", want, got)
			}
		}
	}
}

// A Bad status is never accepted, however the address is written. The
// specification requires the server to send no value with one, so there is
// nothing to accept.
func TestRead_AcceptStatusCodesDoesNotApplyToBad(t *testing.T) {
	a, err := parseAddress(map[string]any{
		"nodeId":            "ns=2;s=Oven.Temp",
		"acceptStatusCodes": []any{"UncertainSensorNotAccurate"},
	})
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeMachine{readFn: readValue(ua.StatusBadNodeIDUnknown, mustVariant(ua.NewVariant(true)))}
	resp, readErr := newTestBinding(fake).Read(context.Background(), a)
	if readErr == nil {
		t.Fatalf("the read returned %#v, want a failure", resp.Value)
	}
	if !errors.Is(readErr, handshake.ErrPersistent) {
		t.Errorf("want persistent: %v", readErr)
	}
}

// A name that cannot do what the script expects of it is refused where the
// script is loaded, not on the first read against the machine.
func TestParseAddress_RefusesUnknownOrInapplicableStatusCodes(t *testing.T) {
	for _, tc := range []struct {
		name string
		list any
		says string
	}{
		{"a misspelling", []any{"UncertainSensorNotAcurate"}, "not an OPC UA status code"},
		{"a Good status, which already returns its value", []any{"Good"}, "not an Uncertain status"},
		{"a Bad status, which carries no value to accept", []any{"BadNodeIdUnknown"}, "not an Uncertain status"},
		{"a number where a name belongs", []any{int64(3)}, "not a status name"},
		{"a bare string instead of a list", "UncertainSensorNotAccurate", "not a list of status names"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseAddress(map[string]any{"nodeId": "ns=2;s=Oven.Temp", "acceptStatusCodes": tc.list})
			if err == nil {
				t.Fatal("the address was accepted")
			}
			if !errors.Is(err, handshake.ErrPersistent) {
				t.Errorf("a bad address is persistent: %v", err)
			}
			if !strings.Contains(err.Error(), tc.says) {
				t.Errorf("the error does not say %q: %v", tc.says, err)
			}
		})
	}
}

// A write the server accepted is a write that succeeded, whatever Good
// sub-status it answered with. GoodClamped and GoodCompletesAsynchronously
// are Write result codes in the specification's own table, so failing them
// dead-letters a setpoint the machine took.
func TestWrite_AcceptsEveryGoodSeverityStatus(t *testing.T) {
	a := mustAddress("ns=2;s=Setpoint", "Int32", "")
	for _, status := range []ua.StatusCode{ua.StatusOK, ua.StatusGoodClamped, ua.StatusGoodCompletesAsynchronously} {
		fake := &fakeMachine{writeFn: writeStatus(status)}
		if err := newTestBinding(fake).Write(context.Background(), a, int64(7)); err != nil {
			t.Errorf("%s: %v", statusName(status), err)
		}
	}
	// Uncertain and Bad still fail: the machine did not say it took the value.
	for _, status := range []ua.StatusCode{ua.StatusUncertain, ua.StatusBadNotWritable} {
		fake := &fakeMachine{writeFn: writeStatus(status)}
		if err := newTestBinding(fake).Write(context.Background(), a, int64(7)); err == nil {
			t.Errorf("%s: the write was treated as a success", statusName(status))
		}
	}
}

func TestCall_AcceptsEveryGoodSeverityStatus(t *testing.T) {
	a := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	for _, status := range []ua.StatusCode{ua.StatusOK, ua.StatusGoodCompletesAsynchronously} {
		fake := &fakeMachine{callFn: func(context.Context, *ua.CallMethodRequest) (*ua.CallMethodResult, error) {
			return &ua.CallMethodResult{StatusCode: status}, nil
		}}
		if _, err := newTestBinding(fake).Call(context.Background(), a, nil); err != nil {
			t.Errorf("%s: %v", statusName(status), err)
		}
	}
}

// A name the error prints is a name acceptStatusCodes takes. If the two
// spellings drifted apart, the product would show a user a name and then
// refuse it when they pasted it back.
func TestStatusName_RoundTripsThroughAcceptStatusCodes(t *testing.T) {
	for code := range ua.StatusCodes {
		if !isUncertainStatus(code) {
			continue
		}
		name := statusName(code)
		got, known := statusByName(name)
		if !known || got != code {
			t.Errorf("the error prints %q, which acceptStatusCodes does not take (known=%v)", name, known)
		}
	}
}

// The low 16 bits of a status are info bits, such as the limit flags. They
// qualify the condition without changing it, so a status the address
// accepted is still accepted with them set, and a clearing status still
// clears.
func TestRead_StatusInfoBitsDoNotChangeTheCondition(t *testing.T) {
	const limitHigh = ua.StatusCode(0x0400 | 0x0200) // InfoType DataValue, LimitHigh

	accepted, err := parseAddress(map[string]any{
		"nodeId":            "ns=2;s=Oven.Temp",
		"acceptStatusCodes": []any{"UncertainSensorNotAccurate"},
	})
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeMachine{readFn: readValue(ua.StatusUncertainSensorNotAccurate|limitHigh, mustVariant(ua.NewVariant(212.4)))}
	resp, err := newTestBinding(fake).Read(context.Background(), accepted)
	if err != nil {
		t.Fatalf("an accepted status with its limit bits set was refused: %v", err)
	}
	if got := resp.Value.(map[string]any)["status"]; got != "UncertainSensorNotAccurate" {
		t.Errorf("status: got %v, want the base name UncertainSensorNotAccurate", got)
	}

	fake = &fakeMachine{readFn: readValue(ua.StatusUncertainLastUsableValue|limitHigh, mustVariant(ua.NewVariant(true)))}
	_, err = newTestBinding(fake).Read(context.Background(), mustAddress("ns=2;s=Tank.Level", "", ""))
	if err == nil || errors.Is(err, handshake.ErrPersistent) {
		t.Fatalf("a clearing status with its limit bits set must stay transient: %v", err)
	}
	if !strings.Contains(err.Error(), "UncertainLastUsableValue") {
		t.Errorf("the error must name the base status: %v", err)
	}
}

// A wait confirms on the first value its check passes. An address that names
// acceptStatusCodes hands the check a reading under a non-Good status, such
// as an operator's manual override, so a wait refuses that address before it
// reads, while opcua.read keeps taking it.
func TestWait_RefusesAnAddressThatAcceptsStatusCodes(t *testing.T) {
	fake := &fakeMachine{readFn: readValue(ua.StatusUncertainSubstituteValue, mustVariant(ua.NewVariant(true)))}
	output := newHandshakeOutput(t, fake, `
		opcua.wait_until({ nodeId: "ns=2;s=Done", acceptStatusCodes: ["UncertainSubstituteValue"] },
			v => v.value === true, 1000);
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	assertOutcome(t, err, "persistent")
	if err != nil && !strings.Contains(err.Error(), "acceptStatusCodes cannot be used on a wait_until address") {
		t.Errorf("the error must say why the address was refused: %v", err)
	}
	if len(fake.ops) != 0 {
		t.Errorf("the wait must not read the machine, it saw %v", fake.ops)
	}

	read := newHandshakeOutput(t, fake, `
		const r = opcua.read({ nodeId: "ns=2;s=Done", acceptStatusCodes: ["UncertainSubstituteValue"] });
		if (r.status !== "UncertainSubstituteValue") { return opcua.error_persistent("got " + r.status); }
		return opcua.success({});
	`, "", "")
	defer func() { _ = read.Close(context.Background()) }()
	if err := read.runHandshake(context.Background(), structuredMessage(map[string]any{})); err != nil {
		t.Errorf("opcua.read must keep taking the accepted status: %v", err)
	}
}

// A wait that reads a status that holds is not sent to acceptStatusCodes,
// which a wait refuses, but to opcua.read.
func TestWait_AStatusThatHoldsPointsToRead(t *testing.T) {
	fake := &fakeMachine{readFn: readValue(ua.StatusUncertainSensorNotAccurate, mustVariant(ua.NewVariant(212.4)))}
	output := newHandshakeOutput(t, fake, `
		opcua.wait_until({ nodeId: "ns=2;s=Oven.Temp" }, v => v > 200, 1000);
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	assertOutcome(t, err, "persistent")
	if err != nil && !strings.Contains(err.Error(), `opcua.read({ nodeId: "ns=2;s=Oven.Temp", acceptStatusCodes: ["UncertainSensorNotAccurate"] })`) {
		t.Errorf("the error must send the script to opcua.read: %v", err)
	}
}

// Only 0:InputArguments is the standard property. A vendor's property of the
// same name in its own namespace is skipped, and the standard one found after
// it converts the inputs.
func TestCall_MatchesInputArgumentsInNamespaceZeroOnly(t *testing.T) {
	declared := []*ua.Argument{{Name: "UInt32 value", DataType: ua.NewNumericNodeID(0, 7), ValueRank: -1}}
	vendor := propertyRef("InputArguments")
	vendor.BrowseName = &ua.QualifiedName{NamespaceIndex: 2, Name: "InputArguments"}
	vendor.NodeID = ua.NewExpandedNodeID(ua.NewStringNodeID(2, "Start.VendorInArgs"), "", 0)
	fake := &pagedMethodFake{
		fakeMachine: &fakeMachine{readFn: methodReadArguments(declared), callFn: strictCall(declared, nil)},
		pages:       [][]*ua.ReferenceDescription{{vendor, propertyRef("InputArguments")}},
	}
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(context.Background(), method, []any{int64(3)}); err != nil {
		t.Fatalf("the standard declaration must convert the input: %v", err)
	}
	for _, op := range fake.ops {
		if strings.Contains(op, "VendorInArgs") {
			t.Errorf("the vendor's property was read: %v", fake.ops)
		}
	}
}

// A lookup whose context has ended still releases the point it holds: the
// release runs on a short clock of its own, so it reaches the server.
func TestCall_ReleasesTheContinuationPointAfterTheDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	fake := &releaseCtxFake{pagedMethodFake: &pagedMethodFake{
		fakeMachine: &fakeMachine{},
		pages:       [][]*ua.ReferenceDescription{{propertyRef("Description")}, {propertyRef("InputArguments")}},
		nextErr:     errors.New("context canceled"),
	}, cancel: cancel}
	method := mustAddress("ns=2;s=Start", "", "ns=2;s=Machine")
	if _, err := (&binding{client: func() opcuaClient { return fake }}).Call(ctx, method, []any{2.5}); err == nil {
		t.Fatal("a lookup cut off by its context must fail the call")
	}
	if len(fake.releaseErrs) != 1 {
		t.Fatalf("got %d releases, want 1", len(fake.releaseErrs))
	}
	if fake.releaseErrs[0] != nil {
		t.Errorf("the release ran on the ended context: %v", fake.releaseErrs[0])
	}
}

// releaseCtxFake cancels the call's context on the BrowseNext that follows a
// page, and records the context each release was sent with.
type releaseCtxFake struct {
	*pagedMethodFake
	cancel      context.CancelFunc
	releaseErrs []error
}

func (f *releaseCtxFake) BrowseNext(ctx context.Context, req *ua.BrowseNextRequest) (*ua.BrowseNextResponse, error) {
	if req.ReleaseContinuationPoints {
		f.releaseErrs = append(f.releaseErrs, ctx.Err())
	} else {
		f.cancel()
	}
	return f.pagedMethodFake.BrowseNext(ctx, req)
}

// NaN and infinity mean nothing to a comparison, and a write refuses them,
// so a read refuses them too, scalar or in an array, for float64 and float32.
func TestVariantToValue_RefusesNonFiniteNumbers(t *testing.T) {
	for _, v := range []any{
		math.Inf(1), math.NaN(), float32(math.Inf(-1)),
		[]float64{1, math.NaN()},
		[]float32{1, float32(math.Inf(1))},
	} {
		_, err := variantToValue(mustVariant(ua.NewVariant(v)))
		if !errors.Is(err, handshake.ErrPersistent) {
			t.Errorf("%T %v: want a persistent refusal, got %v", v, v, err)
		}
	}
	got, err := variantToValue(mustVariant(ua.NewVariant([]float64{1.5, -2})))
	if err != nil || !reflect.DeepEqual(got, []float64{1.5, -2}) {
		t.Errorf("finite values must pass: got %#v, %v", got, err)
	}
}

// A matrix decodes into nested slices, which have no script form; it is
// refused by name rather than as an unknown Go type.
func TestVariantToValue_RefusesAMultiDimensionalArray(t *testing.T) {
	built, err := ua.NewVariant([][]int32{{1, 2}, {3, 4}})
	if err != nil {
		t.Fatalf("building the matrix: %v", err)
	}
	wire, err := built.Encode()
	if err != nil {
		t.Fatalf("encoding: %v", err)
	}
	var decoded ua.Variant
	if _, err := decoded.Decode(wire); err != nil {
		t.Fatalf("decoding: %v", err)
	}
	_, err = variantToValue(&decoded)
	if !errors.Is(err, handshake.ErrPersistent) || !strings.Contains(err.Error(), "2-dimensional array") {
		t.Errorf("want a persistent refusal naming the dimensions, got %v", err)
	}
}

// time.Parse keeps nine fractional digits and drops the rest. A tenth digit
// that is not 0 is finer than a tick and refused; zeros are the same tick.
func TestDateTime_ChecksTheDigitsTimeParseDrops(t *testing.T) {
	if _, err := convertValue("DateTime", "1970-01-01T00:00:00.0000001001Z"); !errors.Is(err, handshake.ErrPersistent) {
		t.Errorf("a time finer than a tick beyond nine digits must be refused, got %v", err)
	}
	variant, err := convertValue("DateTime", "1970-01-01T00:00:00.0000001000Z")
	if err != nil {
		t.Fatalf("trailing zeros are the same tick: %v", err)
	}
	got, err := variant.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if want := dateTimeVariantBytes(116444736000000001); !bytes.Equal(got, want) {
		t.Errorf("wire bytes = % x, want % x", got, want)
	}
}

// A request refused as a whole keeps the error the client wrapped around
// the status, and its class.
func TestRequestErr_KeepsTheWrappedError(t *testing.T) {
	wrapped := fmt.Errorf("opcua: request 7: %w", ua.StatusBadUserAccessDenied)
	err := requestErr(wrapped)
	if !errors.Is(err, handshake.ErrPersistent) || !errors.Is(err, wrapped) || err.Error() != wrapped.Error() {
		t.Errorf("got %v, want the wrapped error, persistent", err)
	}
	transient := fmt.Errorf("opcua: request 8: %w", ua.StatusBadTimeout)
	if err := requestErr(transient); errors.Is(err, handshake.ErrPersistent) || !errors.Is(err, transient) {
		t.Errorf("got %v, want the same transient error", err)
	}
}
