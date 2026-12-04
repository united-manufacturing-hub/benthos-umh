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

package tag_processor_plugin_test

import (
	"context"
	"errors"
	"slices"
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
// hasPayload is false only for a message whose content was never set: a
// payload of "" or null still counts as a payload.
type emitted struct {
	payload    string
	hasPayload bool
	metaKeys   []string
}

// runDefaults pushes one message through a tag_processor whose defaults stage
// is code. It returns every message that reached the output and the
// messages_dropped counters.
//
// The incoming message already carries the keys the plugin requires. A
// message the plugin wrongly passes through therefore reaches the output, so
// a test that expects no output cannot pass because of a missing key.
func runDefaults(t *testing.T, code string) ([]emitted, *counterCaptureMetrics) {
	t.Helper()

	var indented strings.Builder
	for _, line := range strings.Split(strings.TrimRight(code, "\n"), "\n") {
		indented.WriteString("    " + line + "\n")
	}
	yaml := "tag_processor:\n  defaults: |\n" + indented.String()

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
	m.MetaSetMut("location_path", "ent.site")
	m.MetaSetMut("data_contract", "_raw")
	m.MetaSetMut("tag_name", "t")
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

// KNOWN DEFECT (ENG-8620): a message object without a payload key keeps
// msg.payload as the script left it. This script leaves it untouched, so the
// incoming payload goes out. nodered_js emits no payload here.
func TestKnownDefectAReturnWithNoPayloadKeyGetsTheIncomingPayload(t *testing.T) {
	out, _ := runDefaults(t, `return {meta: msg.meta};`)
	if len(out) != 1 {
		t.Fatalf("pinned defect changed: want 1 message carrying the incoming payload, got %d: %v", len(out), out)
	}
	// The plugin stringifies the payload into "value", so {"v":1} arrives
	// with its quotes escaped.
	if !strings.Contains(out[0].payload, `\"v\":1`) {
		t.Errorf("pinned defect changed: want the incoming payload back, got %q", out[0].payload)
	}
}

// KNOWN DEFECT (ENG-8375): a script that forgets to return loses the message
// without a warning, counted as a deliberate drop.
func TestKnownDefectAScriptThatReturnsNothingIsCountedAsADeliberateDrop(t *testing.T) {
	out, drops := runDefaults(t, `msg.meta.seen = "yes";`)
	if len(out) != 0 {
		t.Fatalf("pinned defect changed: want the message dropped, got %d: %v", len(out), out)
	}
	wantOneDrop(t, drops, "deliberate", "pinned defect changed: ")
}

// An array element whose meta is not an object is dropped as bad_return, and
// the other elements still flow.
func TestAnArrayElementWithBadMetaIsSkippedAndTheOthersFlow(t *testing.T) {
	out, drops := runDefaults(t, `return [{payload: {ok: 1}, meta: msg.meta}, {payload: {ok: 2}, meta: "not-an-object"}];`)
	if len(out) != 1 {
		t.Fatalf("want the good element only, got %d: %v", len(out), out)
	}
	if !strings.Contains(out[0].payload, `\"ok\":1`) {
		t.Errorf("want the good element, got %q", out[0].payload)
	}
	wantOneDrop(t, drops, "bad_return", "")
}

// KNOWN DEFECT (ENG-8350): the plugin keeps its own state in msg.meta as
// _initialMetadata and _incomingKeys, and `return msg` sends both on.
func TestKnownDefectAScriptSeesThePluginsInternalMetadataAndItLeaks(t *testing.T) {
	out, _ := runDefaults(t, `msg.payload = Object.keys(msg.meta).sort().join(",");
return msg;`)
	if len(out) != 1 {
		t.Fatalf("pinned defect changed: want 1 message, got %d: %v", len(out), out)
	}
	for _, internal := range []string{"_initialMetadata", "_incomingKeys"} {
		if !strings.Contains(out[0].payload, internal) {
			t.Errorf("pinned defect changed: a script no longer sees %s: %q", internal, out[0].payload)
		}
		if !slices.Contains(out[0].metaKeys, internal) {
			t.Errorf("pinned defect changed: %s no longer leaves on the wire: %v", internal, out[0].metaKeys)
		}
	}
}

// KNOWN DEFECT (ENG-8373): an element that is not a message object drops every
// element of the array, while an element with bad meta drops only itself. The
// good element should flow.
func TestKnownDefectANonObjectArrayElementDropsTheWholeArray(t *testing.T) {
	out, drops := runDefaults(t, `return [{payload: {ok: 1}, meta: msg.meta}, 42];`)
	if len(out) != 0 {
		t.Fatalf("pinned defect changed: want 0 messages, got %d: %v", len(out), out)
	}
	wantOneDrop(t, drops, "bad_array_element", "pinned defect changed: ")
}
