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

package tag_processor_plugin

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// requiredMeta is the metadata the final stage needs, so a message that no
// stage drops reaches the output.
const requiredMeta = `msg.meta.location_path = "a.b"; msg.meta.data_contract = "_raw"; msg.meta.tag_name = "t";` + "\n"

// poisonConsole makes console read-only and non-configurable on the runtime
// the script ran on, so the next bind on that runtime fails to set console.
const poisonConsole = `Object.defineProperty(globalThis, "console", {value: 1, writable: false, configurable: false});` + "\n"

// recordingHandler is a slog.Handler that keeps every message it receives.
// The processor's logger is the only place the drop's reason and stage are
// observable from inside the package: the counter it bumps with the same
// reason is a no-op on MockResources.
type recordingHandler struct {
	mu    *sync.Mutex
	lines *[]string
}

func newRecordingLogger() (*service.Logger, func() []string) {
	h := recordingHandler{mu: &sync.Mutex{}, lines: &[]string{}}
	snapshot := func() []string {
		h.mu.Lock()
		defer h.mu.Unlock()
		return append([]string(nil), *h.lines...)
	}
	return service.NewLoggerFromSlog(slog.New(h)), snapshot
}

func (recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	*h.lines = append(*h.lines, r.Message)
	return nil
}
func (h recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h recordingHandler) WithGroup(string) slog.Handler      { return h }

// dropLines returns the RecordDrop lines among the logged lines.
func dropLines(lines []string) []string {
	var out []string
	for _, l := range lines {
		if strings.Contains(l, "tag_processor: dropped message") {
			out = append(out, l)
		}
	}
	return out
}

// jsErrorLines returns the lines logJSError wrote among the logged lines.
func jsErrorLines(lines []string) []string {
	var out []string
	for _, l := range lines {
		if strings.HasPrefix(l, "JavaScript execution failed:") {
			out = append(out, l)
		}
	}
	return out
}

func newMessage(payload any) *service.Message {
	m := service.NewMessage(nil)
	m.SetStructured(payload)
	return m
}

func countMessages(batches []service.MessageBatch) int {
	n := 0
	for _, b := range batches {
		n += len(b)
	}
	return n
}

// A stage that draws a pooled runtime an earlier stage poisoned fails to bind
// its globals. The processor must drop that message as js_throw, at the stage
// that drew the runtime, with the "JS environment setup failed" text — the
// errJSEnvironment wrap in the production error paths, not one this test
// builds. TestIsScriptFaultClassifiesEveryErrorRunCanReturn classifies the
// error; this drives the whole processor through it, once for each of the two
// wrap sites: Run (advanced) and RunBool (condition-if). It also checks the
// Warn line logJSError writes for the failure, with the failing stage's own
// source under "Code:".
//
// The defaults stage poisons the runtime it ran on, and the next stage draws
// from the same pool. Which runtime sync.Pool hands back is not ours to
// decide: the draw right after a release usually gets the same runtime, but a
// pooled entry dies on its second GC and a goroutine can move to another P,
// so the next stage may get a fresh runtime whose bind succeeds and the
// message passes. Each attempt therefore builds a fresh processor and tries
// again, up to a hundred times, and fails loudly — never skips — if no
// attempt hits the poisoned runtime. ENG-8467 records this retry as a known
// limit of testing through sync.Pool.
func TestABindFailureDropsTheMessageAsJSThrow(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config TagProcessorConfig
		stage  string
		code   string // the failing stage's source, as logJSError prints it
	}{
		{
			name: "advanced stage (Run)",
			config: TagProcessorConfig{
				Defaults:           requiredMeta + poisonConsole + "return msg;",
				AdvancedProcessing: "return msg;",
			},
			stage: "advanced",
			code:  "return msg;",
		},
		{
			name: "condition if (RunBool)",
			config: TagProcessorConfig{
				Defaults:   requiredMeta + poisonConsole + "return msg;",
				Conditions: []ConditionConfig{{If: "msg.payload === 1", Then: "return msg;"}},
			},
			stage: "condition-if",
			code:  "msg.payload === 1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for attempt := 0; attempt < 100; attempt++ {
				logger, logged := newRecordingLogger()
				p, err := newTagProcessor(tc.config, logger, service.MockResources().Metrics())
				if err != nil {
					t.Fatalf("construct: %v", err)
				}
				out, err := p.ProcessBatch(context.Background(), service.MessageBatch{newMessage(1)})
				if err != nil {
					t.Fatalf("ProcessBatch returned an error rather than dropping the message: %v", err)
				}
				lines := logged()
				drops := dropLines(lines)
				if n := countMessages(out); n == 1 && len(drops) == 0 {
					// The stage drew a fresh runtime; the bind succeeded.
					continue
				} else if n != 0 {
					t.Fatalf("want the message either dropped or passed whole, got %d message(s), drop lines %q", n, drops)
				}

				if len(drops) != 1 {
					t.Fatalf("want exactly one drop line, got %q", drops)
				}
				line := drops[0]
				for _, want := range []string{
					"reason=js_throw",
					"stage=" + tc.stage,
					"JS environment setup failed: failed to set console in JS environment",
				} {
					if !strings.Contains(line, want) {
						t.Errorf("drop line does not contain %q: %s", want, line)
					}
				}

				jsErrors := jsErrorLines(lines)
				if len(jsErrors) != 1 {
					t.Fatalf("want exactly one %q line, got %q", "JavaScript execution failed", jsErrors)
				}
				for _, want := range []string{
					// logJSError prints the engine's exception, which the bind
					// failure's error chain ends in.
					"Cannot assign to read only property 'console'",
					"Code:\n" + tc.code + "\nMessage content:",
				} {
					if !strings.Contains(jsErrors[0], want) {
						t.Errorf("JavaScript error line does not contain %q: %s", want, jsErrors[0])
					}
				}
				return
			}
			t.Fatalf("a hundred attempts after poisoning never hit the poisoned runtime; " +
				"the bind-failure path looks unreachable, which is a defect and not a flake")
		})
	}
}

// A Go panic raised inside a function bound into the runtime must drop that
// message, not the process, and the messages after it must still process.
//
// tag_processor builds its own cache inside newTagProcessor, and nothing a
// script can reach through the real bindings panics on demand: the protobuf
// bindings recover their own panics, and the in-memory cache and console do
// not panic on any input. So this test replaces the processor's runner with
// one built by the same jsruntime.NewNodeREDRunner with a cache that panics,
// and drives the real ProcessBatch, wrap and drop path through it.
// The swap is test-only; production has no hook for it.
//
// The test's own recover is what makes a regression legible: without it the
// panic would take the test binary down and the package would report no
// useful failure.
func TestANativePanicDropsTheMessageNotTheProcess(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("a panic escaped ProcessBatch and would have taken the process down: %v", r)
		}
	}()

	logger, logged := newRecordingLogger()
	p, err := newTagProcessor(TagProcessorConfig{
		Defaults: requiredMeta + `if (msg.payload === 2) { cache.set("k", 1); }` + "\nreturn msg;",
	}, logger, service.MockResources().Metrics())
	if err != nil {
		t.Fatalf("construct: %v", err)
	}
	p.runner = jsruntime.NewNodeREDRunner(logger, panickingCacheForGuardTest{})

	ctx := context.Background()
	out, err := p.ProcessBatch(ctx, service.MessageBatch{newMessage(1), newMessage(2), newMessage(3)})
	if err != nil {
		t.Fatalf("ProcessBatch returned an error rather than dropping the message: %v", err)
	}
	if got := finalValues(t, out); got != "1,3" {
		t.Errorf("want the messages around the panic to pass (values 1,3), got %q", got)
	}

	drops := dropLines(logged())
	if len(drops) != 1 {
		t.Fatalf("want exactly one drop line, got %q", drops)
	}
	for _, want := range []string{"reason=js_throw", "stage=defaults", "native binding panicked"} {
		if !strings.Contains(drops[0], want) {
			t.Errorf("drop line does not contain %q: %s", want, drops[0])
		}
	}

	// The next batch processes normally. That the runtime which saw the
	// panic leaves the pool is pkg/jsruntime's to check, in
	// panic_discard_test.go.
	out, err = p.ProcessBatch(ctx, service.MessageBatch{newMessage(4)})
	if err != nil {
		t.Fatalf("ProcessBatch after the panic: %v", err)
	}
	if got := finalValues(t, out); got != "4" {
		t.Errorf("want the next batch to process after the panic (value 4), got %q", got)
	}
}

// finalValues returns the "value" field of every emitted message, in order,
// joined by commas.
func finalValues(t *testing.T, batches []service.MessageBatch) string {
	t.Helper()
	var vals []string
	for _, b := range batches {
		for _, m := range b {
			s, err := m.AsStructured()
			if err != nil {
				t.Fatalf("emitted message is not structured: %v", err)
			}
			obj, ok := s.(map[string]any)
			if !ok {
				t.Fatalf("emitted message is not an object: %#v", s)
			}
			vals = append(vals, fmt.Sprint(obj["value"]))
		}
	}
	return strings.Join(vals, ",")
}
