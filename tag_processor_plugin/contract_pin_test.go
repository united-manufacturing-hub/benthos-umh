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

// What this plugin does with what a user's script returns, pinned before
// ENG-8128 merges the three JavaScript runtimes into one. The companion file is
// nodered_js_plugin/contract_pin_test.go, which pins the same cases on the
// other side; its header explains why the pins exist.
//
// A test here pins what the plugin does TODAY. Where today's answer is wrong,
// the test says so and names the ticket that changes it. Read a pinned defect
// as a record, never as the contract.
package tag_processor_plugin_test

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"

	_ "github.com/united-manufacturing-hub/benthos-umh/tag_processor_plugin"
)

// emitted is one output message as a customer's downstream sees it.
type emitted struct {
	payload  string // payloadAbsent when the message carries no bytes at all
	metaKeys []string
}

const payloadAbsent = "<absent>"

// The three keys this plugin requires before it will emit a message.
const required = `msg.meta.location_path = "ent.site";
msg.meta.data_contract = "_raw";
msg.meta.tag_name = "t";
`

// runDefaults pushes one message with one metadata key through a tag_processor
// whose defaults stage is code, and reports every message that reached the
// output.
func runDefaults(t *testing.T, code string, wantAtLeast int) []emitted {
	var mu sync.Mutex
	start := time.Now()
	t.Helper()

	var indented strings.Builder
	for _, line := range strings.Split(strings.TrimRight(code, "\n"), "\n") {
		indented.WriteString("    " + line + "\n")
	}
	yaml := "tag_processor:\n  defaults: |\n" + indented.String()

	b := service.NewStreamBuilder()
	producer, err := b.AddProducerFunc()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.AddProcessorYAML(yaml); err != nil {
		t.Fatal(err)
	}
	var got []emitted
	if err := b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		e := emitted{payload: payloadAbsent}
		if bs, err := m.AsBytes(); err == nil && len(bs) > 0 {
			e.payload = string(bs)
		}
		_ = m.MetaWalkMut(func(k string, _ any) error { e.metaKeys = append(e.metaKeys, k); return nil })
		sort.Strings(e.metaKeys)
		mu.Lock()
		got = append(got, e)
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	done := make(chan struct{})
	var runErr error
	go func() { runErr = stream.Run(ctx); close(done) }()

	m := service.NewMessage(nil)
	m.SetStructured(map[string]any{"v": 1})
	m.MetaSetMut("incoming_key", "from-upstream")
	if err := producer(ctx, m); err != nil {
		t.Fatal(err)
	}
	// Poll rather than sleep a fixed time: under load a fixed wait makes the
	// tests that expect messages flaky, and the tests that expect none pass
	// without the stream ever having run.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= wantAtLeast && (wantAtLeast > 0 || time.Since(start) > 900*time.Millisecond) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if runErr != nil && !errors.Is(runErr, context.Canceled) && !errors.Is(runErr, context.DeadlineExceeded) {
		t.Fatalf("the stream failed, so this test proves nothing: %v", runErr)
	}
	mu.Lock()
	defer mu.Unlock()
	return got
}

// KNOWN DEFECT, pinned so the fix shows up as a change to this test.
//
// A script that returns a message object with no payload key gets the incoming
// payload substituted (tag_processor_plugin.go, the else branch beside
// SetStructured). nodered_js and Node-RED both emit no payload here, and that
// is the answer ENG-8128 keeps: a script that builds an object without a
// payload meant to have none.
//
// Changing this side stops emitting a payload customers receive today. The
// mechanism it needs now exists — pkg/compat, ENG-8183, merged as PR #524 on
// 2026-11-30 — so what it waits for is the convergence PR that uses it.
func TestAReturnWithNoPayloadKeyGetsTheIncomingPayloadBack(t *testing.T) {
	out := runDefaults(t, required+`return {meta: msg.meta};`, 1)
	if len(out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(out), out)
	}
	if !strings.Contains(out[0].payload, `\"v\":1`) {
		t.Errorf("pinned defect changed: want the incoming payload back, got %q", out[0].payload)
	}
}

// A script that returns nothing drops the message. Both plugins agree, so
// ENG-8128 keeps it. The drop is silent: messages_dropped{reason="deliberate"}
// and no log line, which is the defect ENG-8375 covers. This test pins only
// the drop; nothing here asserts the metric reason or the silence.
func TestAScriptThatReturnsNothingDropsTheMessage(t *testing.T) {
	out := runDefaults(t, required, 0)
	if len(out) != 0 {
		t.Fatalf("want the message dropped, got %d: %v", len(out), out)
	}
}

// One malformed element in a returned array is skipped and the others flow.
//
// This is what Node-RED does and the answer ENG-8128 keeps. nodered_js drops
// the whole array instead, which is the side that has to change.
func TestOneBadArrayElementIsSkippedAndTheOthersFlow(t *testing.T) {
	out := runDefaults(t, required+`return [{payload: {ok: 1}, meta: msg.meta}, {payload: {ok: 2}, meta: "not-an-object"}];`, 1)
	if len(out) != 1 {
		t.Fatalf("want the good element only, got %d: %v", len(out), out)
	}
	if !strings.Contains(out[0].payload, `\"ok\":1`) {
		t.Errorf("want the good element, got %q", out[0].payload)
	}
}

// KNOWN DEFECT, pinned so the fix shows up as a change to this test.
//
// This plugin stores two pieces of its own state on the message before running
// a user's script, so a later stage can read them back: _initialMetadata, a
// JSON copy of the incoming metadata, and _incomingKeys. Because they are
// message metadata, a script sees them in msg.meta beside its own keys, and
// they also travel out onto the wire. nodered_js has nothing like them.
//
// ENG-8350 covers both halves. Hiding them from the script changes what a
// script walking msg.meta copies onto its output, and taking them off the wire
// removes metadata customers receive today, so both wait for ENG-8183.
func TestAScriptSeesThePluginsOwnMetadataAndSoDoesTheWire(t *testing.T) {
	out := runDefaults(t, `msg.payload = Object.keys(msg.meta).sort().join(",");
`+required+`return msg;`, 1)
	if len(out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(out), out)
	}
	for _, internal := range []string{"_initialMetadata", "_incomingKeys"} {
		if !strings.Contains(out[0].payload, internal) {
			t.Errorf("pinned defect changed: a script no longer sees %s: %q", internal, out[0].payload)
		}
		if !strings.Contains(strings.Join(out[0].metaKeys, ","), internal) {
			t.Errorf("pinned defect changed: %s no longer leaves on the wire: %v", internal, out[0].metaKeys)
		}
	}
}

// An element that is not a message object at all is dropped on its own, the
// same as the malformed-meta element above.
//
// Before this the plugin disagreed with itself: it skipped a malformed-meta
// element and carried on, but let a non-object element take the whole array
// down. The fix only adds messages that were dropped.
func TestANonObjectArrayElementIsDroppedAndTheOthersFlow(t *testing.T) {
	out := runDefaults(t, required+`return [{payload: {ok: 1}, meta: msg.meta}, 42];`, 1)
	if len(out) != 1 {
		t.Fatalf("want the good element only, got %d: %v", len(out), out)
	}
	if !strings.Contains(out[0].payload, `\"ok\":1`) {
		t.Errorf("want the good element, got %q", out[0].payload)
	}
}
