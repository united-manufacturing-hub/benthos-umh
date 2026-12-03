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
	"errors"
	"strings"
	"testing"

	"github.com/dop251/goja"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
)

// panickingCache is a cache whose Set panics, standing in for any Go code
// bound into the runtime that can panic: the cache is the one such dependency
// a test can inject, and the plugin binds four of its methods into every VM.
type panickingCache struct{}

func (panickingCache) Set(context.Context, string, any) error  { panic("native binding panicked") }
func (panickingCache) Get(context.Context, string) (any, bool) { return nil, false }
func (panickingCache) Delete(context.Context, string) error    { return nil }
func (panickingCache) Close() error                            { return nil }

// A Go panic raised inside a function bound into the runtime must drop the
// message, not the process.
//
// RED before this change: goja does not recover panics from native functions,
// so the panic unwinds out of vm.RunProgram, out of ProcessBatch, and with no
// recovery above it takes the pipeline down. The repository already knows
// this — setupProtobuf says so in a comment and guards its own two bindings —
// but nothing guards the run itself, so every other binding is unprotected.
//
// The test's own recover is what makes the failure legible: without it the
// test binary dies and the package reports no useful failure.
func TestANativePanicDropsTheMessageNotTheProcess(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("a panic escaped ProcessBatch and would have taken the process down: %v", r)
		}
	}()

	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		`cache.set("k", 1);`,
		service.MockResources().Logger(),
		service.MockResources().Metrics(),
		panickingCache{},
	)
	if err != nil {
		t.Fatalf("construct: %v", err)
	}

	batches, err := proc.ProcessBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"value":1}`)),
	})
	if err != nil {
		t.Fatalf("ProcessBatch returned an error rather than dropping the message: %v", err)
	}
	for _, b := range batches {
		if len(b) != 0 {
			t.Errorf("the message survived a native panic: %d message(s) returned", len(b))
		}
	}
}

// The guard both plugins share, on its own. tag_processor's two run sites use
// the same function but cannot be driven to panic from a test: its cache is
// constructed inside newTagProcessor rather than injected, and nothing else
// bound into its runtime panics on demand. Those two sites are covered by this
// test plus review of the three-line wiring, and by the container UAT — not by
// a behavior test of their own.
func TestRunProgramTurnsANativePanicIntoAnError(t *testing.T) {
	vm := goja.New()
	if err := vm.Set("boom", func() { panic("native binding panicked") }); err != nil {
		t.Fatalf("bind: %v", err)
	}
	prog, err := goja.Compile("fn.js", `boom();`, false)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}

	// RED before this change: this line takes the test binary down.
	_, err = nodered_js_plugin.RunProgram(vm, prog)
	if err == nil {
		t.Fatal("a native panic produced no error")
	}
	if !errors.Is(err, nodered_js_plugin.ErrNativePanic) {
		t.Errorf("error does not identify itself as a native panic: %v", err)
	}
	if !strings.Contains(err.Error(), "native binding panicked") {
		t.Errorf("error does not carry what panicked: %v", err)
	}
}
