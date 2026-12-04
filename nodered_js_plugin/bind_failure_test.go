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

package nodered_js_plugin_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/dop251/goja"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
)

// Every name SetupJSEnvironment binds is a fixed identifier and every value is
// one goja accepts, so no payload or metadata shape makes the bind fail on a
// runtime that has not yet run a user's program. A pooled runtime can fail it;
// see TestAPoisonedPooledRuntimeFailsTheBind.
func TestNoMessageShapeFailsTheBindOnAFreshRuntime(t *testing.T) {
	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		`msg.payload = 1;`,
		service.MockResources().Logger(),
		service.MockResources().Metrics(),
		cache.NewMemoryStore(0),
	)
	if err != nil {
		t.Fatalf("construct: %v", err)
	}

	payloads := [][]byte{
		[]byte(`{"a":1}`),
		[]byte(`[1,2,3]`),
		[]byte(`"a string"`),
		[]byte(`null`),
		[]byte(``),
		[]byte(`not json at all`),
		{0x00, 0xff, 0xfe},
		[]byte(`{"nested":{"deep":{"deeper":[{"x":null}]}}}`),
		[]byte(`{"__proto__":{"polluted":true}}`),
		[]byte(`{"constructor":1,"toString":2,"valueOf":3}`),
	}

	for _, p := range payloads {
		msg := service.NewMessage(p)
		msg.MetaSetMut("plain", "value")
		msg.MetaSetMut("struct", map[string]any{"k": []any{1, nil, "s"}})
		msg.MetaSetMut("func", func() {})

		jsMsg, convErr := nodered_js_plugin.ConvertMessageToJSObject(msg)
		if convErr != nil {
			t.Fatalf("convert payload %q: %v", p, convErr)
		}
		meta := make(map[string]any)
		_ = msg.MetaWalkMut(func(k string, v any) error { meta[k] = v; return nil })
		jsMsg["meta"] = meta

		if err := proc.SetupJSEnvironment(context.Background(), goja.New(), jsMsg); err != nil {
			t.Errorf("a message shape alone reached the bind path, from payload %q: %v", p, err)
		}
	}
}

// KNOWN DEFECT, pinned: ENG-8380.
//
// A script that makes console, cache or protobuf read-only poisons the runtime
// it ran on. clearVMState resets msg and nothing else, so the runtime goes back
// into the pool in that state, and every later message fails the bind and is
// dropped. (A read-only msg makes clearVMState fail instead, and the runtime is
// discarded.) The bridge keeps running and delivers nothing. Each lost
// message is recorded as js_throw, and its WARN log shows the user's code.
//
// This pins the loss, not an endorsement of it. When ENG-8380 is fixed this
// test changes, which is what makes the fix visible.
func TestAPoisonedPooledRuntimeFailsTheBind(t *testing.T) {
	const script = `Object.defineProperty(globalThis, "console",
		{value: 1, writable: false, configurable: false});
	return msg;`

	logs := &logSink{}
	logger := service.NewLoggerFromSlog(slog.New(logs))
	code := nodered_js_plugin.WrapScript(script)
	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		code, logger, service.MockResources().Metrics(), cache.NewMemoryStore(0),
	)
	if err != nil {
		t.Fatalf("construct: %v", err)
	}

	// sync.Pool may hand back a fresh runtime instead of the poisoned one, so
	// the loss is not on a fixed message. What is guaranteed is that once the
	// pool holds a poisoned runtime, some later message gets it and is lost.
	const runs = 10
	lost := 0
	for i := 0; i < runs; i++ {
		logs.reset()
		batches, procErr := proc.ProcessBatch(context.Background(), service.MessageBatch{
			service.NewMessage([]byte(`{"n":1}`)),
		})
		if procErr != nil {
			t.Fatalf("message %d: %v", i+1, procErr)
		}
		n := 0
		for _, b := range batches {
			n += len(b)
		}
		if n == 0 {
			lost++
			got := logs.warnings()
			if !strings.Contains(got, "reason=js_throw") {
				t.Errorf("message %d was lost but not recorded as js_throw. WARN logs:\n%s", i+1, got)
			}
			if !strings.Contains(got, "Code:\n"+code) {
				t.Errorf("message %d was lost but its WARN log does not show the user's code. WARN logs:\n%s", i+1, got)
			}
		}
	}

	if lost == 0 {
		t.Fatalf("pinned defect changed: all %d messages were delivered. "+
			"If a poisoned runtime is no longer pooled, ENG-8380 is fixed and this test should be deleted.", runs)
	}
}

// logSink collects the WARN records the processor logs.
type logSink struct {
	mu    sync.Mutex
	lines []string
}

func (s *logSink) Enabled(context.Context, slog.Level) bool { return true }

func (s *logSink) Handle(_ context.Context, r slog.Record) error {
	if r.Level != slog.LevelWarn {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines = append(s.lines, r.Message)
	return nil
}

func (s *logSink) WithAttrs([]slog.Attr) slog.Handler { return s }
func (s *logSink) WithGroup(string) slog.Handler      { return s }

func (s *logSink) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines = nil
}

func (s *logSink) warnings() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.lines, "\n")
}
