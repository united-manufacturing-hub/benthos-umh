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
// ENG-8128 merges the three JavaScript runtimes into one.
//
// The three runtimes disagree about these cases, and the disagreements are
// accidents rather than decisions. Unifying them means picking one answer per
// case, so each answer has to be written down first: otherwise the refactor
// either changes behavior silently or carries both behaviors forward as a
// conditional inside the shared code, which is the three copies surviving in
// one file.
//
// A test here pins what the plugin does TODAY. Where today's answer is wrong,
// the test says so and names the ticket that changes it. Read a pinned defect
// as a record, never as the contract.
package nodered_js_plugin_test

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

	_ "github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
)

// emitted is one output message as a customer's downstream sees it.
type emitted struct {
	payload  string // payloadAbsent when the message carries no bytes at all
	metaKeys []string
}

const payloadAbsent = "<absent>"

// runScript pushes one message with one metadata key through a nodered_js
// configured with code, and reports every message that reached the output.
func runScript(t *testing.T, code string, wantAtLeast int) []emitted {
	var mu sync.Mutex
	start := time.Now()
	t.Helper()

	var indented strings.Builder
	for _, line := range strings.Split(strings.TrimRight(code, "\n"), "\n") {
		indented.WriteString("    " + line + "\n")
	}
	yaml := "nodered_js:\n  code: |\n" + indented.String()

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

// A script that returns a message object with no payload key emits a message
// with no payload.
//
// This is what Node-RED's function node does, and it is the answer ENG-8128
// keeps: a script that builds an object without a payload meant to have none.
// tag_processor substitutes the incoming payload here instead, which is the
// side that has to change, and that change removes a payload customers receive
// today. The mechanism it needs now exists — pkg/compat, ENG-8183, merged as
// PR #524 on 2026-11-30 — so what it waits for is the convergence PR that uses
// it, not the mechanism.
func TestAReturnWithNoPayloadKeyEmitsNoPayload(t *testing.T) {
	out := runScript(t, `return {meta: {a: "1"}};`, 1)
	if len(out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(out), out)
	}
	if out[0].payload != payloadAbsent {
		t.Errorf("want no payload, got %q", out[0].payload)
	}
	if strings.Join(out[0].metaKeys, ",") != "a" {
		t.Errorf("want only the meta the script set, got %v", out[0].metaKeys)
	}
}

// A script that returns nothing drops the message.
//
// Returning nothing and `return;` are the same value in JavaScript, so this
// cannot be told apart from a deliberate drop and is not treated as a mistake.
// Both plugins already agree here, so ENG-8128 keeps it.
//
// Worth knowing while reading this: the drop is silent. It bumps
// messages_dropped{reason="deliberate"} and writes no log line, so a user who
// forgot to return loses the message with nothing to find. That is the defect
// ENG-8375 covers. This test pins only the drop; nothing here asserts the
// metric reason or the silence.
func TestAScriptThatReturnsNothingDropsTheMessage(t *testing.T) {
	out := runScript(t, `msg.payload.touched = true;`, 0)
	if len(out) != 0 {
		t.Fatalf("want the message dropped, got %d: %v", len(out), out)
	}
}

// A malformed element in a returned array is dropped on its own and the others
// flow, as in Node-RED. A script fanning one message into five whose third has
// a bad meta value still emits the other four.
func TestOneBadArrayElementIsDroppedAndTheOthersFlow(t *testing.T) {
	out := runScript(t, `return [{payload: {ok: 1}}, {payload: {ok: 2}, meta: "not-an-object"}];`, 1)
	if len(out) != 1 {
		t.Fatalf("want the good element only, got %d: %v", len(out), out)
	}
	if !strings.Contains(out[0].payload, `"ok":1`) {
		t.Errorf("want the good element, got %q", out[0].payload)
	}
}

// The sibling of the case above, reached by a different check: an element that
// is not a message object at all, rather than one whose meta is malformed. It
// too is dropped on its own, so both kinds of bad element get one answer.
func TestANonObjectArrayElementIsDroppedAndTheOthersFlow(t *testing.T) {
	out := runScript(t, `return [{payload: {ok: 1}}, 42];`, 1)
	if len(out) != 1 {
		t.Fatalf("want the good element only, got %d: %v", len(out), out)
	}
	if !strings.Contains(out[0].payload, `"ok":1`) {
		t.Errorf("want the good element, got %q", out[0].payload)
	}
}

// A cyclic value is logged without taking the process down. The drop log
// describes the rejected value, and formatting a cyclic Go map with %v
// overflows the stack, which no recover catches. The cyclic element is dropped
// like any other bad element, and its sibling flows.
func TestACyclicArrayElementIsDroppedAndTheOthersFlow(t *testing.T) {
	out := runScript(t, `var o = {payload: 1, meta: "x"}; o.self = o; return [{payload: 2}, o];`, 1)
	if len(out) != 1 || out[0].payload != "2" {
		t.Fatalf("want the good element only, got %v", out)
	}
}

// The single-return counterpart: a cyclic bad return, read by a script that
// also made msg cyclic, is dropped. Both values appear in the drop log.
func TestACyclicReturnIsDropped(t *testing.T) {
	out := runScript(t, `msg.self = msg; var o = {payload: 1, meta: "x"}; o.self = o; return o;`, 0)
	if len(out) != 0 {
		t.Fatalf("want the message dropped, got %d: %v", len(out), out)
	}
}
