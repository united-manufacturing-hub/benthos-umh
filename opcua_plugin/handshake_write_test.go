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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// These tests go through the output's public Write, the method benthos calls
// for every message, with a handshake script configured. The other handshake
// tests build the engine by hand and call runHandshake directly, so none of
// them notices if Write stops handing the message to the handshake: these
// would, because a Write that skipped the script would acknowledge without
// writing, or write nothing and still return nil.
//
// Each one parses the same YAML a deployed config carries, builds the output
// with newOPCUAOutput, connects it to a fault server on a real socket and
// writes one message.

// newWriteTestOutput parses a config whose handshake block holds script and
// onSuccess, points it at srv, and connects it. The output is closed on
// cleanup, before the server, for the reason runFaultHandshake gives: the
// cleanup registered last runs first, and the server has to close before the
// client so a held service loop cannot stall the client's CloseSession.
func newWriteTestOutput(t *testing.T, srv *faultopcua.Server, script, onSuccess string) *OPCUAOutput {
	t.Helper()
	return newWriteTestOutputWithin(t, srv, script, onSuccess, 5*time.Second)
}

// newWriteTestOutputWithin is newWriteTestOutput with the script's own
// runtime budget, for a scenario that has to end on that budget rather than
// on the machine.
func newWriteTestOutputWithin(t *testing.T, srv *faultopcua.Server, script, onSuccess string, maxScriptRuntime time.Duration) *OPCUAOutput {
	t.Helper()
	yaml := `
endpoint: "` + srv.Endpoint() + `"
securityMode: "None"
securityPolicy: "None"
insecure: true
directConnect: true
handshake:
  maxScriptRuntimeMs: ` + strconv.FormatInt(maxScriptRuntime.Milliseconds(), 10) + `
  maxOnSuccessRuntimeMs: 5000
  script: |
` + indentScript(script)
	if onSuccess != "" {
		yaml += `  onSuccess: |
` + indentScript(onSuccess)
	}

	conf, err := opcuaOutputConfig().ParseYAML(yaml, nil)
	if err != nil {
		t.Fatalf("parse the output config: %v\n%s", err, yaml)
	}
	out, err := newOPCUAOutput(conf, service.MockResources())
	if err != nil {
		t.Fatalf("build the output: %v", err)
	}
	if out.handshakeEngine == nil {
		t.Fatal("the config sets a handshake script, but the output built no engine")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := out.Connect(ctx); err != nil {
		t.Fatalf("connect to the fault server at %s: %v", srv.Endpoint(), err)
	}
	t.Cleanup(func() { _ = out.Close(context.Background()) })
	t.Cleanup(func() { _ = srv.Close() })
	return out
}

// indentScript indents each line of a script by four spaces, so it sits
// inside a YAML block scalar under handshake.
func indentScript(script string) string {
	lines := strings.Split(strings.Trim(script, "\n"), "\n")
	for i, line := range lines {
		lines[i] = "    " + strings.TrimLeft(line, "\t")
	}
	return strings.Join(lines, "\n") + "\n"
}

// writeMessage calls the output's Write with one raw message.
func writeMessage(t *testing.T, out *OPCUAOutput, raw string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return out.Write(ctx, service.NewMessage([]byte(raw)))
}

// A script that writes the message's value and returns success: Write
// acknowledges, and the value is on the machine, written once. The single
// write matters as much as the value: a Write that ran the script and then
// fell through to the deprecated write path would write twice.
func TestHandshakeWrite_DeliveredWritesTheValueAndAcknowledges(t *testing.T) {
	srv, node := startFaultServer(t, "Setpoint", int32(0))
	out := newWriteTestOutput(t, srv, `
opcua.write({ nodeId: "`+node.ID()+`", dataType: "Int32" }, msg.value);
return opcua.success({});
`, "")

	if err := writeMessage(t, out, `{"value":42}`); err != nil {
		t.Fatalf("the script returned success, but Write returned %v", err)
	}
	if got := node.Value(); got != int32(42) {
		t.Errorf("the machine holds %v (%T), want int32 42", got, got)
	}
	if n := node.Writes(); n != 1 {
		t.Errorf("the node was written %d time(s), want exactly 1", n)
	}
}

// A script that says the machine is not ready: Write returns an error the
// flow retries, classed transient, and nothing reached the machine. The
// write after the return is unreachable on purpose: it is there so a script
// that ran past its own ending would show up as a write.
func TestHandshakeWrite_NotReadyIsTransientAndWritesNothing(t *testing.T) {
	srv, node := startFaultServer(t, "Setpoint", int32(0))
	out := newWriteTestOutput(t, srv, `
if (true) { return opcua.error_not_ready(); }
opcua.write({ nodeId: "`+node.ID()+`", dataType: "Int32" }, msg.value);
return opcua.success({});
`, "")

	err := writeMessage(t, out, `{"value":42}`)
	assertOutcome(t, err, "transient")
	if n := node.Writes(); n != 0 {
		t.Errorf("the node was written %d time(s), want none", n)
	}
	if got := node.Value(); got != int32(0) {
		t.Errorf("the machine holds %v, want the original 0", got)
	}
}

// A script that declares the message can never be delivered: Write returns
// an error classed persistent, so the flow parks it rather than retrying.
func TestHandshakeWrite_PersistentIsMarkedPersistent(t *testing.T) {
	srv, node := startFaultServer(t, "Setpoint", int32(0))
	out := newWriteTestOutput(t, srv, `
return opcua.error_persistent("x");
`, "")

	err := writeMessage(t, out, `{"value":42}`)
	assertOutcome(t, err, "persistent")
	if n := node.Writes(); n != 0 {
		t.Errorf("the node was written %d time(s), want none", n)
	}
}

// A message that is not a JSON object cannot be handed to the script, and
// retrying it changes nothing, so Write must fail it as persistent rather
// than acknowledge it or have the flow retry it forever.
func TestHandshakeWrite_AMessageThatIsNotAnObjectIsPersistent(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"a JSON array", `[1,2]`},
		{"not JSON at all", `not json`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, node := startFaultServer(t, "Setpoint", int32(0))
			out := newWriteTestOutput(t, srv, `
opcua.write({ nodeId: "`+node.ID()+`", dataType: "Int32" }, 1);
return opcua.success({});
`, "")

			err := writeMessage(t, out, tc.raw)
			assertOutcome(t, err, "persistent")
			if n := node.Writes(); n != 0 {
				t.Errorf("the node was written %d time(s), want none", n)
			}
		})
	}
}

// The script delivered, then onSuccess failed: the machine refuses the
// cleanup write. The delivery stands, so Write acknowledges. Failing the
// message here would have the flow run the whole procedure again against a
// machine that already acted on it.
func TestHandshakeWrite_ADeliveryStandsWhenOnSuccessFails(t *testing.T) {
	srv := faultopcua.New(t)
	setpoint := srv.AddVariable("Setpoint", int32(0))
	done := srv.AddVariable("Done", false)
	hook, hits := refuseWrite(t, ua.StatusBadTypeMismatch)
	srv.Behave(done, hook)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("start fault server: %v", err)
	}

	out := newWriteTestOutput(t, srv, `
opcua.write({ nodeId: "`+setpoint.ID()+`", dataType: "Int32" }, msg.value);
return opcua.success({});
`, `
opcua.write({ nodeId: "`+done.ID()+`", dataType: "Boolean" }, true);
`)

	if err := writeMessage(t, out, `{"value":42}`); err != nil {
		t.Fatalf("the script delivered, but Write returned %v after onSuccess failed", err)
	}
	if got := setpoint.Value(); got != int32(42) {
		t.Errorf("the machine holds %v, want 42", got)
	}
	// Without the hook running, onSuccess succeeded and the test proved only
	// the delivered case again.
	assertHookRan(t, hits, "the write-refusing hook on Done")
}

// holdWriteUntilClose is a Write hook that never answers: it holds the
// service loop until the server closes, which is the release contract every
// blocking hook has to keep.
//
// released is closed only after Done has let the hook go, so a scenario can
// tell a write that was held from one that was never held: a hook that holds
// closes it at Close, and one that did not would close it the moment the
// write arrived.
func holdWriteUntilClose(srv *faultopcua.Server) (b faultopcua.Behavior, hits *atomic.Int64, released <-chan struct{}) {
	var n atomic.Int64
	out := make(chan struct{})
	var once sync.Once
	return faultopcua.Behavior{
		Write: func(_ *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
			n.Add(1)
			<-srv.Done()
			once.Do(func() { close(out) })
			return ua.StatusBadServerHalted, true // answered nothing, stored nothing
		},
	}, &n, out
}

// The machine never answers the committing write. Nothing comes back, so the
// only thing that can end the run is its own deadline: a Write that waited on
// the machine would hold the pipeline for as long as the machine stayed
// silent, and a silent machine is the one case that has no end of its own.
func TestHandshakeWrite_AWriteTheMachineNeverAnswersEndsOnTheRunsDeadline(t *testing.T) {
	srv, node := startFaultServer(t, "Apply", false)
	hook, hits, released := holdWriteUntilClose(srv)
	srv.Behave(node, hook)

	out := newWriteTestOutputWithin(t, srv, `
opcua.write({ nodeId: "`+node.ID()+`", dataType: "Boolean" }, true);
return opcua.success({});
`, "", 700*time.Millisecond)

	start := time.Now()
	err := writeMessage(t, out, `{"value":true}`)
	waited := time.Since(start)

	assertOutcome(t, err, "persistent")
	assertHookRan(t, hits, "the never-answering write hook on Apply")
	if waited > 2500*time.Millisecond {
		t.Errorf("Write took %v, so it waited on the machine rather than on the run's own deadline", waited)
	}
	// The hook is still holding at the moment Write gives up. Without this
	// the deadline could have ended a write the machine had already
	// answered, and the scenario would prove nothing.
	select {
	case <-released:
		t.Error("the hook had already let go when Write gave up, so the deadline ended something other than a held write")
	default:
	}
	if n := node.Writes(); n != 1 {
		t.Errorf("the node saw %d write(s), want exactly 1", n)
	}
	if got := node.Value(); got != false {
		t.Errorf("the machine holds %v; a write it never answered must not land", got)
	}

	// Close releases the held hook and returns. A Close that hung here would
	// mean a blocking hook can wedge the server for good.
	closed := make(chan struct{})
	go func() {
		_ = srv.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close never returned: the held hook was never released")
	}
}
