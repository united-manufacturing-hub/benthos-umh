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
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// These tests run the output's glue between the message and the handshake
// engine: the same script the config accepts, against a fake machine through
// the real binding.

// newHandshakeOutput builds an output whose engine runs against one fake
// machine, the way newOPCUAOutput builds it against a connection.
func newHandshakeOutput(t *testing.T, fake *fakeMachine, script string, onSuccess string, onError string) *OPCUAOutput {
	t.Helper()
	engine, err := handshake.New(handshake.Config{
		Script:              script,
		OnSuccess:           onSuccess,
		OnError:             onError,
		MaxScriptRuntime:    5 * time.Second,
		MaxOnSuccessRuntime: 5 * time.Second,
		MaxOnErrorRuntime:   5 * time.Second,
		PollInterval:        100 * time.Millisecond,
	}, &binding{client: func() opcuaClient { return fake }})
	if err != nil {
		t.Fatalf("the engine refused a configuration the config accepted: %v", err)
	}
	return &OPCUAOutput{
		OPCUAConnection: &OPCUAConnection{Log: service.MockResources().Logger()},
		handshakeEngine: engine,
	}
}

// structuredMessage is a message whose content is v, as Write receives it.
func structuredMessage(v any) *service.Message {
	msg := service.NewMessage(nil)
	msg.SetStructured(v)
	return msg
}

// okMachine answers reads of Ready with true and accepts every write.
func okMachine() *fakeMachine {
	return &fakeMachine{
		readFn: func(_ context.Context, _ *ua.ReadRequest) (*ua.ReadResponse, error) {
			return &ua.ReadResponse{Results: []*ua.DataValue{
				{Status: ua.StatusOK, Value: mustVariant(ua.NewVariant(true))},
			}}, nil
		},
		writeFn: writeStatus(ua.StatusOK),
	}
}

// A delivered run hands back no error, and the machine saw the script's
// operations and the onSuccess block's, in order.
func TestRunHandshake_DeliveredReturnsNil(t *testing.T) {
	fake := okMachine()
	var written *ua.Variant // the value the script wrote to ns=2;s=Value
	fake.writeFn = func(_ context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error) {
		if req.NodesToWrite[0].NodeID.String() == "ns=2;s=Value" {
			written = req.NodesToWrite[0].Value.Value
		}
		return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
	}
	// onSuccess and onError write different nodes, so running the wrong
	// cleanup shows in the machine's log.
	output := newHandshakeOutput(t, fake, `
		const READY = { nodeId: "ns=2;s=Ready" };
		if (opcua.read(READY) !== true) { return opcua.error_not_ready(); }
		opcua.write({ nodeId: "ns=2;s=Value", dataType: "Int32" }, msg.payload.value);
		return opcua.success({ value: msg.payload.value });
	`, `
		opcua.write({ nodeId: "ns=2;s=Done", dataType: "Boolean" }, true);
	`, `
		opcua.write({ nodeId: "ns=2;s=Failed", dataType: "Boolean" }, true);
	`)
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{
		"payload": map[string]any{"value": json.Number("7")},
	}))
	if err != nil {
		t.Fatalf("a delivered run is not an error: %v", err)
	}
	want := []string{
		"read ns=2;s=Ready",
		"write ns=2;s=Value",
		"write ns=2;s=Done", // onSuccess, not onError's ns=2;s=Failed
	}
	if strings.Join(fake.ops, "|") != strings.Join(want, "|") {
		t.Errorf("the machine saw %v, want %v", fake.ops, want)
	}
	// The value the script wrote was converted through the binding: 7 as an
	// Int32, from the message's json.Number.
	if fake.writes != 2 {
		t.Errorf("got %d writes, want 2", fake.writes)
	}
	if written == nil {
		t.Fatal("the script's write to ns=2;s=Value carried no value")
	}
	if got, ok := written.Value().(int32); !ok || got != 7 {
		t.Errorf("the script wrote %v (%T), want int32(7)", written.Value(), written.Value())
	}
}

// A delivered run hands the script's result back through the sync-response
// store: the payload is what success returned, the metadata says delivered,
// and the message the pipeline acknowledges keeps the write request.
func TestRunHandshake_DeliveredAddsTheResultAsASyncResponse(t *testing.T) {
	fake := okMachine()
	output := newHandshakeOutput(t, fake, `
		opcua.write({ nodeId: "ns=2;s=Value", dataType: "Int32" }, msg.payload.value);
		return opcua.success({ taken: true });
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	orig, store := structuredMessage(map[string]any{
		"payload": map[string]any{"value": json.Number("7")},
	}).WithSyncResponseStore()
	if err := output.runHandshake(context.Background(), orig); err != nil {
		t.Fatalf("a delivered run is not an error: %v", err)
	}

	batches := store.Read()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("a delivered run adds exactly one response, got %d batches", len(batches))
	}
	res := batches[0][0]
	data, err := res.AsStructured()
	if err != nil {
		t.Fatalf("the response payload should be structured: %v", err)
	}
	if !reflect.DeepEqual(data, map[string]any{"taken": true}) {
		t.Errorf("the response payload should be the script's result, got %#v", data)
	}
	if v, ok := res.MetaGet("handshake_outcome"); !ok || v != "delivered" {
		t.Errorf("the response should say delivered, got %q (found %v)", v, ok)
	}
	if _, ok := res.MetaGet("handshake_cleanup_error"); ok {
		t.Error("a clean onSuccess must not leave a cleanup error in the response")
	}
	// The response is a copy: the original message keeps the write request.
	origData, err := orig.AsStructured()
	if err != nil {
		t.Fatalf("the original message should still parse: %v", err)
	}
	if _, keeps := origData.(map[string]any)["payload"]; !keeps {
		t.Errorf("the original message must keep the write request, got %#v", origData)
	}
}

// A delivered run whose onSuccess did not finish still delivers, and the
// cleanup failure rides along as metadata. A success without an argument
// has no data, which the response renders as JSON null.
func TestRunHandshake_ADeliveredCleanupFailureRidesAlongAsMetadata(t *testing.T) {
	fake := okMachine()
	fake.writeFn = func(_ context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error) {
		if req.NodesToWrite[0].NodeID.String() == "ns=2;s=Done" {
			return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusBadNotWritable}}, nil
		}
		return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
	}
	output := newHandshakeOutput(t, fake, `
		return opcua.success();
	`, `
		opcua.write({ nodeId: "ns=2;s=Done", dataType: "Boolean" }, true);
	`, "")
	defer func() { _ = output.Close(context.Background()) }()

	msg, store := structuredMessage(map[string]any{}).WithSyncResponseStore()
	if err := output.runHandshake(context.Background(), msg); err != nil {
		t.Fatalf("a delivered run is not an error, however the cleanup ended: %v", err)
	}

	batches := store.Read()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("a delivered run adds exactly one response, got %d batches", len(batches))
	}
	res := batches[0][0]
	if v, ok := res.MetaGet("handshake_outcome"); !ok || v != "delivered" {
		t.Errorf("the outcome must still be delivered, got %q (found %v)", v, ok)
	}
	if v, ok := res.MetaGet("handshake_cleanup_error"); !ok || !strings.Contains(v, "onSuccess did not finish") {
		t.Errorf("the response must name the cleanup that did not finish, got %q (found %v)", v, ok)
	}
	if b, err := res.AsBytes(); err != nil || string(b) != "null" {
		t.Errorf("a success without data renders the payload as null, got %q (err %v)", b, err)
	}
}

// A run that did not deliver adds nothing: the error, not a response, is
// how a failed run reaches the flow.
func TestRunHandshake_ARunThatDidNotDeliverAddsNoResponse(t *testing.T) {
	output := newHandshakeOutput(t, okMachine(), `
		return opcua.error_not_ready();
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	msg, store := structuredMessage(map[string]any{}).WithSyncResponseStore()
	if err := output.runHandshake(context.Background(), msg); err == nil {
		t.Fatal("a transient run must still be handed back as an error")
	}
	if batches := store.Read(); len(batches) != 0 {
		t.Errorf("a run that did not deliver must add no response, got %d", len(batches))
	}
}

// Outside a pipeline with sync responses there is no store; the missing
// store is ignored and the delivery stands exactly as before.
func TestRunHandshake_DeliveredWithoutAStoreStillAcks(t *testing.T) {
	output := newHandshakeOutput(t, okMachine(), `
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	if err != nil {
		t.Fatalf("no store must not turn a delivery into an error: %v", err)
	}
}

// A run the script ended transient is handed back as a transient error; the
// flow around the output decides what to do with it.
func TestRunHandshake_TransientIsHandedBack(t *testing.T) {
	fake := &fakeMachine{
		readFn: func(context.Context, *ua.ReadRequest) (*ua.ReadResponse, error) {
			return &ua.ReadResponse{Results: []*ua.DataValue{
				{Status: ua.StatusOK, Value: mustVariant(ua.NewVariant(false))},
			}}, nil
		},
		writeFn: writeStatus(ua.StatusOK),
	}
	output := newHandshakeOutput(t, fake, `
		if (opcua.read({ nodeId: "ns=2;s=Ready" }) !== true) { return opcua.error_not_ready(); }
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	if err == nil {
		t.Fatal("a transient run must be handed back as an error")
	}
	var outcome *handshake.OutcomeError
	if !errors.As(err, &outcome) || outcome.Outcome != handshake.Transient {
		t.Errorf("the run must be handed back as a transient outcome: %v", err)
	}
}

// A run the script ended persistent is handed back naming the class, and a
// cleanup that did not finish makes that visible.
func TestRunHandshake_PersistentIsHandedBack(t *testing.T) {
	fake := &fakeMachine{
		readFn: readValue(ua.StatusOK, mustVariant(ua.NewVariant(true))),
		writeFn: func(_ context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error) {
			if req.NodesToWrite[0].NodeID.String() == "ns=2;s=Bad" {
				return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusBadTypeMismatch}}, nil
			}
			return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
		},
	}
	output := newHandshakeOutput(t, fake, `
		return opcua.error_persistent("the machine will not take it");
	`, "", `
		opcua.write({ nodeId: "ns=2;s=Bad", dataType: "Int32" }, 5);
	`)
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	if err == nil {
		t.Fatal("a persistent run must be handed back as an error")
	}
	var outcome *handshake.OutcomeError
	if !errors.As(err, &outcome) || outcome.Outcome != handshake.Persistent {
		t.Errorf("the run must be handed back as a persistent outcome: %v", err)
	}
	if !strings.Contains(err.Error(), "onError did not finish") {
		t.Errorf("a cleanup that did not finish must be named: %v", err)
	}
	if !strings.Contains(err.Error(), "the machine will not take it") {
		t.Errorf("the error must carry the script's detail, wrapped: %v", err)
	}
}

// A message that is not a JSON object cannot be seen by the script, and no
// retry changes that, so it is persistent.
func TestRunHandshake_RefusesAMessageThatIsNotAMap(t *testing.T) {
	output := newHandshakeOutput(t, okMachine(), `
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(context.Background(), structuredMessage([]any{"not", "a", "map"}))
	if err == nil {
		t.Fatal("a non-map message must be refused")
	}
	if !strings.Contains(err.Error(), "not a JSON object") {
		t.Errorf("the error must say what the message was: %v", err)
	}
	assertOutcome(t, err, "persistent")
}

// readyMachine answers every read of Ready with true and accepts every
// write, like okMachine, and closes the returned channel at the first read:
// the moment the script has reached the machine. A test cancels the run then,
// so the stop lands inside the script and not before or after it.
func readyMachine() (*fakeMachine, <-chan struct{}) {
	reached := make(chan struct{})
	var once sync.Once
	fake := okMachine()
	fake.readFn = func(_ context.Context, _ *ua.ReadRequest) (*ua.ReadResponse, error) {
		once.Do(func() { close(reached) })
		return &ua.ReadResponse{Results: []*ua.DataValue{
			{Status: ua.StatusOK, Value: mustVariant(ua.NewVariant(true))},
		}}, nil
	}
	return fake, reached
}

// cancelWhenReached cancels ctx once the script has reached the machine.
func cancelWhenReached(t *testing.T, reached <-chan struct{}) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		select {
		case <-reached:
		case <-time.After(10 * time.Second):
		}
		cancel()
	}()
	return ctx
}

// A run cut short because the output is stopping says nothing about the
// message, so it is handed back without the persistent class and is not
// parked.
func TestRunHandshake_AStopIsNotPersistent(t *testing.T) {
	fake, reached := readyMachine()
	output := newHandshakeOutput(t, fake, `
		opcua.wait_until({ nodeId: "ns=2;s=Ready" }, v => v === "never", 4000);
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	ctx := cancelWhenReached(t, reached)
	err := output.runHandshake(ctx, structuredMessage(map[string]any{}))
	if err == nil {
		t.Fatal("an interrupted run is not a delivery")
	}
	var outcome *handshake.OutcomeError
	if errors.As(err, &outcome) {
		t.Errorf("an interrupted run must not carry a class, it ended %s: %v", outcome.Outcome, err)
	}
	if !strings.Contains(err.Error(), "interrupted") || !errors.Is(err, context.Canceled) {
		t.Errorf("the error must say the stop interrupted the run: %v", err)
	}
}

// A Write that arrives while the output is already stopping never starts:
// the engine refuses it, and the run is handed back the same unclassed,
// retryable error a mid-run stop produces, without touching the machine.
func TestRunHandshake_AWriteThatNeverStartsIsHandedBackUnclassed(t *testing.T) {
	fake := okMachine()
	output := newHandshakeOutput(t, fake, `
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already stopped when the Write arrives
	err := output.runHandshake(ctx, structuredMessage(map[string]any{}))
	if err == nil {
		t.Fatal("a run that never started is not a delivery")
	}
	var outcome *handshake.OutcomeError
	if errors.As(err, &outcome) {
		t.Errorf("a run that never started must not carry a class, it ended %s: %v", outcome.Outcome, err)
	}
	if !strings.Contains(err.Error(), "interrupted") || !errors.Is(err, context.Canceled) {
		t.Errorf("the error must say the stop interrupted the run: %v", err)
	}
	if len(fake.ops) != 0 {
		t.Errorf("the machine must not be touched, it saw %v", fake.ops)
	}
}

// A stop does not hide an onError that did not finish: the machine's state is
// unknown, so the run stays persistent and names the cleanup.
func TestRunHandshake_AStopKeepsAFailedCleanup(t *testing.T) {
	fake, reached := readyMachine()
	fake.writeFn = writeStatus(ua.StatusBadNotWritable)
	output := newHandshakeOutput(t, fake, `
		opcua.wait_until({ nodeId: "ns=2;s=Ready" }, v => v === "never", 4000);
		return opcua.success({});
	`, "", `opcua.write({ nodeId: "ns=2;s=Request", dataType: "Boolean" }, false);`)
	defer func() { _ = output.Close(context.Background()) }()

	ctx := cancelWhenReached(t, reached)
	err := output.runHandshake(ctx, structuredMessage(map[string]any{}))
	assertOutcome(t, err, "persistent")
	if err != nil && !strings.Contains(err.Error(), "the machine's state is unknown") {
		t.Errorf("the error must name the cleanup that did not finish: %v", err)
	}
}

// A script that ended persistent on its own stays persistent when the stop
// arrives only while onError runs: the stop did not interrupt the script, so
// the class is the script's verdict, not an artifact of the stop.
func TestRunHandshake_AStopDuringOnErrorKeepsThePersistentClass(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fake := okMachine()
	fake.writeFn = func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
		cancel() // the output starts stopping while onError runs
		return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
	}
	output := newHandshakeOutput(t, fake, `
		return opcua.error_persistent("the machine will not take it");
	`, "", `opcua.write({ nodeId: "ns=2;s=Request", dataType: "Boolean" }, false);`)
	defer func() { _ = output.Close(context.Background()) }()

	err := output.runHandshake(ctx, structuredMessage(map[string]any{}))
	if ctx.Err() == nil {
		t.Fatal("onError never wrote, so the stop never arrived and the test proves nothing")
	}
	assertOutcome(t, err, "persistent")
	var outcome *handshake.OutcomeError
	if !errors.As(err, &outcome) {
		t.Errorf("the script's persistent ending must be handed back as an outcome: %v", err)
	}
	if err != nil && !strings.Contains(err.Error(), "the machine will not take it") {
		t.Errorf("the error must carry the script's detail: %v", err)
	}
}

// A script its own deadline stopped stays persistent when the caller's
// context runs out of time only while onError runs: both deadlines end with
// context.DeadlineExceeded, but only the caller's is a stop, and it did not
// interrupt the script.
func TestRunHandshake_ACallerDeadlineDuringOnErrorKeepsThePersistentClass(t *testing.T) {
	// The caller's context is made just before the run, below, so building
	// the engine cannot use up its 300 ms; the closure reads it then.
	var ctx context.Context
	fake := okMachine()
	fake.writeFn = func(context.Context, *ua.WriteRequest) (*ua.WriteResponse, error) {
		<-ctx.Done() // the caller's deadline passes while onError runs
		return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
	}
	engine, err := handshake.New(handshake.Config{
		Script:            `while (true) {}`,
		OnError:           `opcua.write({ nodeId: "ns=2;s=Request", dataType: "Boolean" }, false);`,
		MaxScriptRuntime:  50 * time.Millisecond,
		MaxOnErrorRuntime: 5 * time.Second,
		PollInterval:      10 * time.Millisecond,
	}, &binding{client: func() opcuaClient { return fake }})
	if err != nil {
		t.Fatalf("build the engine: %v", err)
	}
	output := &OPCUAOutput{
		OPCUAConnection: &OPCUAConnection{Log: service.MockResources().Logger()},
		handshakeEngine: engine,
	}
	defer func() { _ = output.Close(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err = output.runHandshake(ctx, structuredMessage(map[string]any{}))
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatal("the caller's deadline never passed, so the test proves nothing")
	}
	var outcome *handshake.OutcomeError
	if !errors.As(err, &outcome) || outcome.Outcome != handshake.Persistent {
		t.Fatalf("the script's own deadline must keep the persistent class: %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("the error must carry the script's deadline: %v", err)
	}
	if outcome.CleanupErr != nil {
		t.Errorf("onError finished, so no cleanup failure is expected: %v", outcome.CleanupErr)
	}
}

// After Close, a Write is refused instead of falling through to the
// read-back path, which would acknowledge the message without writing. The
// refusal is not service.ErrNotConnected, which would make Benthos call
// Connect and open a session nothing closes.
func TestWrite_AfterCloseIsRefused(t *testing.T) {
	output := newHandshakeOutput(t, okMachine(), `return opcua.success({});`, "", "")
	if err := output.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	err := output.Write(context.Background(), service.NewMessage([]byte(`{}`)))
	if !errors.Is(err, errOutputClosed) {
		t.Fatalf("a Write after Close must report errOutputClosed, got %v", err)
	}
	if errors.Is(err, service.ErrNotConnected) {
		t.Errorf("a Write after Close must not ask Benthos to reconnect: %v", err)
	}
}

// After Close, Connect refuses before it dials, so nothing reopens a session.
func TestConnect_AfterCloseIsRefused(t *testing.T) {
	output := newHandshakeOutput(t, okMachine(), `return opcua.success({});`, "", "")
	if err := output.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := output.Connect(context.Background()); !errors.Is(err, errOutputClosed) {
		t.Errorf("a Connect after Close must report errOutputClosed, got %v", err)
	}
	if output.Client != nil {
		t.Error("a Connect after Close must not open a client")
	}
}

// A run that reaches a closed engine, such as one racing Close, is refused
// the same way and touches nothing.
func TestRunHandshake_AClosedEngineIsRefused(t *testing.T) {
	fake := okMachine()
	output := newHandshakeOutput(t, fake, `opcua.read({ nodeId: "ns=2;s=Ready" }); return opcua.success({});`, "", "")
	if err := output.handshakeEngine.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	err := output.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	if !errors.Is(err, errOutputClosed) {
		t.Errorf("a run on a closed engine must report errOutputClosed, got %v", err)
	}
	if len(fake.ops) != 0 {
		t.Errorf("a closed engine must not touch the machine, it saw %v", fake.ops)
	}
}

// A REAL reads as its own shortest decimal: a float32 0.1 reaches the script
// as 0.1, not as the widened 0.10000000149011612, so a value the node holds
// compares equal to the number that wrote it.
func TestRunHandshake_AREALReadsAsItsShortestDecimal(t *testing.T) {
	fake := &fakeMachine{
		readFn:  readValue(ua.StatusOK, mustVariant(ua.NewVariant(float32(0.1)))),
		writeFn: writeStatus(ua.StatusOK),
	}
	output := newHandshakeOutput(t, fake, `
		const TEMP = { nodeId: "ns=2;s=Temp" };
		const v = opcua.read(TEMP);
		if (v !== 0.1) { return opcua.error_persistent("a REAL 0.1 read as " + v); }
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	if err := output.runHandshake(context.Background(), structuredMessage(map[string]any{})); err != nil {
		t.Fatalf("a REAL 0.1 must read as 0.1: %v", err)
	}
}

// An Int64 crosses as a BigInt, exactly as the node holds it, also beyond
// 2^53, where a JavaScript number would round: a script compares it as
// v === 9007199254740993n.
func TestRunHandshake_AnInt64ReadsAsABigInt(t *testing.T) {
	fake := &fakeMachine{
		readFn:  readValue(ua.StatusOK, mustVariant(ua.NewVariant(int64(9007199254740993)))),
		writeFn: writeStatus(ua.StatusOK),
	}
	output := newHandshakeOutput(t, fake, `
		const ID = { nodeId: "ns=2;s=OrderId" };
		const v = opcua.read(ID);
		if (v !== 9007199254740993n) { return opcua.error_persistent("the id read as " + v); }
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	if err := output.runHandshake(context.Background(), structuredMessage(map[string]any{})); err != nil {
		t.Fatalf("an Int64 must read as a BigInt of the value the node holds: %v", err)
	}
}

// A BigInt writes to an Int64 exactly, beyond 2^53; a JavaScript number of
// 2^53 is refused, because the write cannot tell it from a larger number
// that was rounded down to it.
func TestRunHandshake_ABigIntWritesToAnInt64Exactly(t *testing.T) {
	var written *ua.Variant
	fake := okMachine()
	fake.writeFn = func(_ context.Context, req *ua.WriteRequest) (*ua.WriteResponse, error) {
		written = req.NodesToWrite[0].Value.Value
		return &ua.WriteResponse{Results: []ua.StatusCode{ua.StatusOK}}, nil
	}
	output := newHandshakeOutput(t, fake, `
		opcua.write({ nodeId: "ns=2;s=Value", dataType: "Int64" }, 9007199254740993n);
		return opcua.success({});
	`, "", "")
	defer func() { _ = output.Close(context.Background()) }()

	if err := output.runHandshake(context.Background(), structuredMessage(map[string]any{})); err != nil {
		t.Fatalf("a BigInt must write to an Int64 exactly: %v", err)
	}
	if written == nil {
		t.Fatal("the write carried no value")
	}
	if got, ok := written.Value().(int64); !ok || got != 9007199254740993 {
		t.Errorf("the script wrote %v (%T), want int64(9007199254740993)", written.Value(), written.Value())
	}

	number := newHandshakeOutput(t, fake, `
		opcua.write({ nodeId: "ns=2;s=Value", dataType: "Int64" }, 9007199254740992);
		return opcua.success({});
	`, "", "")
	defer func() { _ = number.Close(context.Background()) }()
	err := number.runHandshake(context.Background(), structuredMessage(map[string]any{}))
	assertOutcome(t, err, "persistent")
	if err != nil && !strings.Contains(err.Error(), "cannot be written exactly") {
		t.Errorf("the refusal must say the number lost its digits: %v", err)
	}
}
