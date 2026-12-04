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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// isScriptFault is the split 5b added: Run and RunBool return both a fault in
// the script's own run and a failure to bind the script's globals from one
// call, and only this function decides which drop text and which log the
// message gets. This is the classification matrix behind the two texts:
//
//	"JS environment setup failed: …"      for a bind failure
//	"JavaScript error in <stage>: …"      for a fault in the run
//
// Every error kind Runner.Run and Runner.RunBool can return is produced here
// for real — by running a program, not by synthesizing an error — and
// classified. The one documented exception: there is no context error from
// the cache, because neither the old setupCache nor the new bindCache calls
// the cache while binding; the four cache methods only capture the context
// and call it from inside the script's run, where a failure is logged by the
// binding and never returned by Run. That half of the matrix is reading, not
// testing.
func TestIsScriptFaultClassifiesEveryErrorRunCanReturn(t *testing.T) {
	res := service.MockResources()
	newRunner := func(c cache.Cache) *jsruntime.Runner {
		return jsruntime.New(
			jsruntime.WithNodeRED(res.Logger()),
			jsruntime.WithCache(c),
			jsruntime.WithProtobuf(),
		)
	}

	ctx := context.Background()

	throwing, err := jsruntime.Compile("throwing.js", `throw new Error("user throw");`)
	if err != nil {
		t.Fatalf("compile throwing: %v", err)
	}
	poisoning, err := jsruntime.Compile("poisoning.js",
		`Object.defineProperty(globalThis, "console", {value: 1, writable: false, configurable: false}); return msg;`)
	if err != nil {
		t.Fatalf("compile poisoning: %v", err)
	}
	panicking, err := jsruntime.Compile("panicking.js", `cache.set("k", 1); return msg;`)
	if err != nil {
		t.Fatalf("compile panicking: %v", err)
	}
	innocent, err := jsruntime.Compile("innocent.js", `return msg;`)
	if err != nil {
		t.Fatalf("compile innocent: %v", err)
	}

	// A cache whose Set panics: the one Go code bound into the runtime that a
	// test can make panic on demand.
	panickingCache := panickingCacheForGuardTest{}

	// bindFailure produces the error a run gets when it draws a pooled runtime
	// an earlier script poisoned.
	//
	// Which runtime sync.Pool hands back is not ours to decide. It is per-P and
	// LIFO, so the draw right after a release usually gets that same runtime —
	// but a pooled entry dies on its second GC, and under load the next draw is
	// a fresh runtime whose bind then succeeds. Written as a single
	// poison-then-draw, this case produced no error about once in every few
	// hundred runs, and `ginkgo -p --race` reached that rate within three runs
	// because the race detector slows every process down and eleven of them run
	// at once.
	//
	// Retrying is what makes it deterministic: poison again, draw again. It
	// never gives up quietly — if a hundred draws in a row all miss, the
	// bind-failure path is unreachable, and that is a finding rather than a
	// reason to skip. ENG-8467 records this retry as a known limit of testing
	// through sync.Pool.
	bindFailure := func(draw func(*jsruntime.Runner) (error, bool)) error {
		t.Helper()
		for attempt := 0; attempt < 100; attempt++ {
			r := newRunner(cache.NewMemoryStore(0))
			if _, err := r.Run(ctx, poisoning, nil); err != nil {
				t.Fatalf("the poisoning run must succeed: %v", err)
			}
			if err, ok := draw(r); ok {
				return err
			}
		}
		t.Fatalf("a hundred draws after poisoning never hit the poisoned runtime; " +
			"the bind-failure path looks unreachable, which is a defect and not a flake")
		return nil
	}

	cases := []struct {
		name    string
		err     error
		fault   bool
		textBit string // what the drop line will carry
	}{
		{
			name:    "script throw from Run",
			err:     func() error { _, err := newRunner(cache.NewMemoryStore(0)).Run(ctx, throwing, nil); return err }(),
			fault:   true,
			textBit: "user throw",
		},
		{
			name: "script throw from RunBool",
			err: func() error {
				_, err := newRunner(cache.NewMemoryStore(0)).RunBool(ctx, throwing, nil)
				return err
			}(),
			fault:   true,
			textBit: "user throw",
		},
		{
			name: "native panic from Run",
			err: func() error {
				_, err := newRunner(panickingCache).Run(ctx, panicking, nil)
				return err
			}(),
			fault:   true,
			textBit: "native binding panicked",
		},
		{
			name: "native panic from RunBool",
			err: func() error {
				_, err := newRunner(panickingCache).RunBool(ctx, panicking, nil)
				return err
			}(),
			fault:   true,
			textBit: "native binding panicked",
		},
		{
			name: "bind failure from Run (a pooled runtime the previous script poisoned)",
			err: bindFailure(func(r *jsruntime.Runner) (error, bool) {
				_, err := r.Run(ctx, innocent, nil)
				return err, err != nil
			}),
			fault:   false,
			textBit: "failed to set console in JS environment",
		},
		{
			name: "bind failure from RunBool (same poisoning, the condition-if path)",
			err: bindFailure(func(r *jsruntime.Runner) (error, bool) {
				_, err := r.RunBool(ctx, innocent, nil)
				return err, err != nil
			}),
			fault:   false,
			textBit: "failed to set console in JS environment",
		},
		{
			name: "a fault wrapped the way executeCompiledProgram wraps it",
			err: func() error {
				_, err := newRunner(cache.NewMemoryStore(0)).Run(ctx, throwing, nil)
				return fmt.Errorf("JavaScript error in %s: %w", "defaults", err)
			}(),
			fault:   true,
			textBit: "user throw",
		},
		{
			name: "a bind failure wrapped the way the error paths wrap it",
			err: fmt.Errorf("%w: %w", errJSEnvironment,
				bindFailure(func(r *jsruntime.Runner) (error, bool) {
					_, err := r.Run(ctx, innocent, nil)
					return err, err != nil
				})),
			fault:   false,
			textBit: "JS environment setup failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err == nil {
				t.Fatalf("the case produced no error, so it classifies nothing")
			}
			if got := isScriptFault(tc.err); got != tc.fault {
				t.Errorf("isScriptFault(%v) = %v, want %v — this mislabels the drop line and the log", tc.err, got, tc.fault)
			}
			if !strings.Contains(tc.err.Error(), tc.textBit) {
				t.Errorf("the error text changed: want it to contain %q, got %q", tc.textBit, tc.err.Error())
			}
			// The classification must survive the wrapping the drop paths add.
			if tc.fault && errors.Is(tc.err, errJSEnvironment) {
				t.Errorf("a script fault must not also carry errJSEnvironment, or the wrong half of the split fires")
			}
		})
	}
}

// panickingCacheForGuardTest is a cache whose Set panics, standing in for any
// Go code bound into the runtime that can panic.
type panickingCacheForGuardTest struct{}

func (panickingCacheForGuardTest) Set(context.Context, string, any) error {
	panic("native binding panicked")
}
func (panickingCacheForGuardTest) Get(context.Context, string) (any, bool) { return nil, false }
func (panickingCacheForGuardTest) Delete(context.Context, string) error    { return nil }
func (panickingCacheForGuardTest) Close() error                            { return nil }
