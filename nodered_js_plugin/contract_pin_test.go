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

// What nodered_js does with a script's return value, and what metadata a
// script sees, as a customer observes it through a benthos config. A test
// marked KNOWN DEFECT pins today's wrong answer and names the ticket that
// changes it.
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
	payload    string
	hasPayload bool
	metaKeys   []string
}

// pinRun is what one message through nodered_js produced: the output messages
// and the metrics the plugin recorded.
type pinRun struct {
	out     []emitted
	metrics *counterCaptureMetrics
}

// dropped returns how many messages the plugin dropped with reason.
func (r pinRun) dropped(t *testing.T, reason string) int64 {
	t.Helper()
	return r.metrics.labeledValue("messages_dropped", reason)
}

// runScript pushes one message with one metadata key through a nodered_js
// configured with code.
func runScript(t *testing.T, code string) pinRun {
	t.Helper()

	var indented strings.Builder
	for _, line := range strings.Split(strings.TrimRight(code, "\n"), "\n") {
		indented.WriteString("    " + line + "\n")
	}
	yaml := "nodered_js:\n  code: |\n" + indented.String()

	env := service.NewEnvironment()
	metrics := &counterCaptureMetrics{mu: &sync.Mutex{}, counts: map[string]int64{}}
	if err := env.RegisterMetricsExporter("pinmetrics", service.NewConfigSpec(),
		func(_ *service.ParsedConfig, _ *service.Logger) (service.MetricsExporter, error) {
			return metrics, nil
		}); err != nil {
		t.Fatal(err)
	}

	b := env.NewStreamBuilder()
	if err := b.SetMetricsYAML("pinmetrics: {}"); err != nil {
		t.Fatal(err)
	}
	producer, err := b.AddProducerFunc()
	if err != nil {
		t.Fatal(err)
	}
	if err := b.AddProcessorYAML(yaml); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var got []emitted
	if err := b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
		var e emitted
		if bs, err := m.AsBytes(); err == nil && len(bs) > 0 {
			e.payload, e.hasPayload = string(bs), true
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

	// The producer returns once the message was delivered or dropped. A stream
	// that fails to start never takes the message, so wait on both.
	produced := make(chan error, 1)
	go func() { produced <- producer(ctx, m) }()
	select {
	case err := <-produced:
		if err != nil {
			select {
			case <-done:
				t.Fatalf("the stream failed, so this test proves nothing: %v", runErr)
			case <-time.After(time.Second):
			}
			t.Fatal(err)
		}
	case <-done:
		t.Fatalf("the stream failed, so this test proves nothing: %v", runErr)
	}

	mu.Lock()
	out := append([]emitted(nil), got...)
	mu.Unlock()

	cancel()
	<-done
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		t.Fatalf("the stream failed, so this test proves nothing: %v", runErr)
	}
	return pinRun{out: out, metrics: metrics}
}

// A script that returns a message object with no payload key emits a message
// with no payload. Node-RED's function node does the same: a script that
// builds an object without a payload meant to have none.
func TestAReturnWithNoPayloadKeyEmitsNoPayload(t *testing.T) {
	r := runScript(t, `return {meta: {a: "1"}};`)
	if len(r.out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(r.out), r.out)
	}
	if r.out[0].hasPayload {
		t.Errorf("want no payload, got %q", r.out[0].payload)
	}
	if strings.Join(r.out[0].metaKeys, ",") != "a" {
		t.Errorf("want only the meta the script set, got %v", r.out[0].metaKeys)
	}
}

// A script that ends without a return statement drops the message as a
// deliberate drop. The drop is silent: ENG-8375.
func TestAScriptThatReturnsNothingDropsTheMessage(t *testing.T) {
	r := runScript(t, `msg.payload.touched = true;`)
	if len(r.out) != 0 {
		t.Fatalf("want the message dropped, got %d: %v", len(r.out), r.out)
	}
	if n := r.dropped(t, "deliberate"); n != 1 {
		t.Errorf("want 1 drop with reason deliberate, got %d", n)
	}
}

// A script sees the incoming metadata in msg.meta and nothing else. The plugin
// adds no keys of its own, so a script that copies msg.meta onto its output
// sends on only what arrived.
func TestWhatAScriptSeesInMsgMetaIsTheIncomingMetadata(t *testing.T) {
	r := runScript(t, `return {payload: Object.keys(msg.meta).sort().join(",")};`)
	if len(r.out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(r.out), r.out)
	}
	if r.out[0].payload != `"incoming_key"` {
		t.Errorf("want the script to see only incoming_key, got %s", r.out[0].payload)
	}
}

// KNOWN DEFECT (ENG-8373): one element whose meta is not an object drops every
// element of the returned array. A script fanning one message into five loses
// all five because one has a bad meta value. tag_processor and Node-RED skip
// the bad element and let the rest flow.
func TestKnownDefectOneBadArrayElementDropsTheWholeArray(t *testing.T) {
	r := runScript(t, `return [{payload: {ok: 1}}, {payload: {ok: 2}, meta: "not-an-object"}];`)
	if len(r.out) != 0 {
		t.Fatalf("pinned defect changed: want 0 messages, got %d: %v", len(r.out), r.out)
	}
	if n := r.dropped(t, "bad_array_element"); n != 1 {
		t.Errorf("want 1 drop with reason bad_array_element, got %d", n)
	}
}

// KNOWN DEFECT (ENG-8373): an element that is not a message object at all
// drops every element of the returned array too. tag_processor also drops the
// whole array for this kind, but skips the malformed-meta kind above, so the
// two plugins give two answers to one question.
func TestKnownDefectANonObjectArrayElementDropsTheWholeArray(t *testing.T) {
	r := runScript(t, `return [{payload: {ok: 1}}, 42];`)
	if len(r.out) != 0 {
		t.Fatalf("pinned defect changed: want 0 messages, got %d: %v", len(r.out), r.out)
	}
	if n := r.dropped(t, "bad_array_element"); n != 1 {
		t.Errorf("want 1 drop with reason bad_array_element, got %d", n)
	}
}
