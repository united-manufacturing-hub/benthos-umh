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
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/gopcua/opcua/ua"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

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
