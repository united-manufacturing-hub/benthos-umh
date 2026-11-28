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
	"strings"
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
	yaml := `
endpoint: "` + srv.Endpoint() + `"
securityMode: "None"
securityPolicy: "None"
insecure: true
directConnect: true
handshake:
  maxScriptRuntimeMs: 5000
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
			if err == nil {
				t.Fatal("a message the script cannot see was acknowledged")
			}
			if !strings.Contains(err.Error(), "persistent") {
				t.Errorf("the error should mark the message persistent, got %v", err)
			}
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
	fault := srv.RefuseWrite(done, ua.StatusBadTypeMismatch)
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
	// Without the fault firing, onSuccess succeeded and the test proved
	// only the delivered case again.
	assertFired(t, fault, "RefuseWrite on Done")
}
