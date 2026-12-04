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

// Pins what a script's return value does to the message. A pin named
// TestKnownDefect... records today's wrong answer; its comment names the ticket.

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
// hasPayload is false only for a message whose content was never set: a
// payload of "" or null still counts as a payload.
type emitted struct {
	payload    string
	hasPayload bool
	metaKeys   []string
}

// runScript pushes one message through a nodered_js configured with code. It
// returns every message that reached the output and the messages_dropped
// counters.
func runScript(t *testing.T, code string) ([]emitted, *counterCaptureMetrics) {
	t.Helper()

	var indented strings.Builder
	for _, line := range strings.Split(strings.TrimRight(code, "\n"), "\n") {
		indented.WriteString("    " + line + "\n")
	}
	yaml := "nodered_js:\n  code: |\n" + indented.String()

	env := service.NewEnvironment()
	var metricsMu sync.Mutex
	drops := &counterCaptureMetrics{mu: &metricsMu, counts: map[string]int64{}}
	if err := env.RegisterMetricsExporter("testmetrics", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) { return drops, nil }); err != nil {
		t.Fatal(err)
	}

	b := env.NewStreamBuilder()
	if err := b.SetMetricsYAML("testmetrics: {}"); err != nil {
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
		hasPayload := m.HasBytes() || m.HasStructured()
		bs, err := m.AsBytes()
		if err != nil {
			return err
		}
		e := emitted{payload: string(bs), hasPayload: hasPayload}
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
	go func() {
		runErr = stream.Run(ctx)
		close(done)
		// A stream that failed never reads the message. Canceling releases
		// the producer instead of leaving it to the deadline.
		cancel()
	}()

	m := service.NewMessage(nil)
	m.SetStructured(map[string]any{"v": 1})
	m.MetaSetMut("incoming_key", "from-upstream")
	// The producer returns once the message reached the consumer or was
	// dropped, so nothing below has to wait for it.
	if err := producer(ctx, m); err != nil {
		select {
		case <-done:
			if runErr != nil && !errors.Is(runErr, context.Canceled) {
				t.Fatalf("the stream failed, so this test proves nothing: %v", runErr)
			}
		case <-time.After(5 * time.Second):
		}
		t.Fatalf("the message never went through the stream: %v", err)
	}

	mu.Lock()
	out := append([]emitted(nil), got...)
	mu.Unlock()
	cancel()
	<-done
	if runErr != nil && !errors.Is(runErr, context.Canceled) {
		t.Fatalf("the stream failed, so this test proves nothing: %v", runErr)
	}
	// Run returns on cancel without stopping the components; Stop does.
	if err := stream.StopWithin(5 * time.Second); err != nil {
		t.Fatalf("the stream did not stop: %v", err)
	}
	return out, drops
}

// wantOneDrop fails unless the message was dropped exactly once, with reason.
// The total catches a second drop under another reason.
func wantOneDrop(t *testing.T, drops *counterCaptureMetrics, reason string, prefix string) {
	t.Helper()
	if n := drops.labeledValue("messages_dropped", reason); n != 1 {
		t.Errorf("%swant messages_dropped{reason=%q} == 1, got %v", prefix, reason, n)
	}
	if n := drops.labeledValue("messages_dropped"); n != 1 {
		t.Errorf("%swant messages_dropped total == 1, got %v", prefix, n)
	}
}

// A message object without a payload key emits a message without a payload,
// carrying only the meta the script set.
func TestAReturnWithNoPayloadKeyEmitsNoPayload(t *testing.T) {
	out, _ := runScript(t, `return {meta: {a: "1"}};`)
	if len(out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(out), out)
	}
	if out[0].hasPayload {
		t.Errorf("want no payload, got %q", out[0].payload)
	}
	if strings.Join(out[0].metaKeys, ",") != "a" {
		t.Errorf("want only the meta the script set, got %v", out[0].metaKeys)
	}
}

// KNOWN DEFECT (ENG-8375): a script that forgets to return loses the message
// without a warning, counted as a deliberate drop.
func TestKnownDefectAScriptThatReturnsNothingIsCountedAsADeliberateDrop(t *testing.T) {
	out, drops := runScript(t, `msg.payload.touched = true;`)
	if len(out) != 0 {
		t.Fatalf("pinned defect changed: want the message dropped, got %d: %v", len(out), out)
	}
	wantOneDrop(t, drops, "deliberate", "pinned defect changed: ")
}

// msg.meta holds the incoming metadata and nothing the plugin adds, so a
// script that returns msg.meta sends on only what arrived.
func TestWhatAScriptSeesInMsgMetaIsTheIncomingMetadata(t *testing.T) {
	out, _ := runScript(t, `return {payload: Object.keys(msg.meta).sort().join(","), meta: msg.meta};`)
	if len(out) != 1 {
		t.Fatalf("want 1 message, got %d: %v", len(out), out)
	}
	if out[0].payload != `"incoming_key"` {
		t.Errorf("want the script to see only incoming_key, got %s", out[0].payload)
	}
	if strings.Join(out[0].metaKeys, ",") != "incoming_key" {
		t.Errorf("want only incoming_key on the output, got %v", out[0].metaKeys)
	}
}

// KNOWN DEFECT (ENG-8373): one element whose meta is not an object drops every
// element of the array. tag_processor skips only the bad element.
func TestKnownDefectAnArrayElementWithBadMetaDropsTheWholeArray(t *testing.T) {
	out, drops := runScript(t, `return [{payload: {ok: 1}}, {payload: {ok: 2}, meta: "not-an-object"}];`)
	if len(out) != 0 {
		t.Fatalf("pinned defect changed: want 0 messages, got %d: %v", len(out), out)
	}
	wantOneDrop(t, drops, "bad_array_element", "pinned defect changed: ")
}

// KNOWN DEFECT (ENG-8373): an element that is not a message object drops every
// element of the array. The good element should flow.
func TestKnownDefectANonObjectArrayElementDropsTheWholeArray(t *testing.T) {
	out, drops := runScript(t, `return [{payload: {ok: 1}}, 42];`)
	if len(out) != 0 {
		t.Fatalf("pinned defect changed: want 0 messages, got %d: %v", len(out), out)
	}
	wantOneDrop(t, drops, "bad_array_element", "pinned defect changed: ")
}
