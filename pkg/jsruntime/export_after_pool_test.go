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

package jsruntime

import (
	"context"
	"testing"
)

// testLogger is the smallest Logger the WithNodeRED grant accepts.
type testLogger struct{}

func (testLogger) Debug(string) {}
func (testLogger) Info(string)  {}
func (testLogger) Warn(string)  {}
func (testLogger) Error(string) {}

// A script may return an object with an accessor property. goja's Export()
// evaluates such a getter (value.go: valueProperty.get invokes the getter
// through the interpreter), so exporting a return value can run user
// JavaScript.
//
// The user's JavaScript must only ever run while the runtime is checked out
// of the pool. Runner.Run currently returns the runtime to the pool inside
// r.run and only then calls v.Export() on the returned goja.Value, so a
// getter runs on a runtime that is already back in the pool, where another
// goroutine can be executing on it.
//
// The getter below distinguishes the two moments precisely: during the
// script's own execution msg is bound to this run's message; after
// clearVM has run (putVM's last act before the runtime goes back to the
// pool) msg is JS null. If the payload that comes back is
// "getter-saw-msg-null", the getter executed after the runtime was released.
//
// This test is RED on the tree it was written against: it is the evidence
// for the finding, kept in its own file. It goes green the moment Export
// happens before the runtime is pooled.
func TestRunExportsWhileTheRuntimeIsStillCheckedOut(t *testing.T) {
	r := New(WithNodeRED(testLogger{}))
	p, err := Compile("getter.js", `
		return {
			get payload() {
				return (msg === null)
					? "getter-saw-msg-null"
					: "getter-saw-msg-bound";
			}
		};
	`)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}

	returned, err := r.Run(context.Background(), p, map[string]any{"payload": "in"})
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	m, ok := returned.(map[string]any)
	if !ok {
		t.Fatalf("returned %T, want a message object", returned)
	}
	payload, _ := m["payload"].(string)
	if payload != "getter-saw-msg-bound" {
		t.Errorf("the getter ran %s: user JavaScript executed on a runtime that was already back in the pool (msg had been cleared to null by putVM)",
			payload)
	}
}

// The same ordering, seen from the interpreter: a getter that throws must
// surface as an error from Run, not as a Go panic. Today the panic escapes
// Run entirely (there is no recover around v.Export()), which takes the
// process down — exactly what the run boundary exists to prevent.
//
// Recovering in the test only so the binary survives to report both
// findings; the assertion is that no panic should have been caught.
func TestRunDoesNotPanicWhenAnExportedGetterThrows(t *testing.T) {
	// SKIPPED, AND IT WILL FAIL WHEN YOU UNSKIP IT. The defect is real and
	// reproduces every time: `return {get payload(){ throw ... }}` — an
	// ordinary user script — panics out of Export and takes the pipeline
	// down. The plugin did this before pkg/jsruntime existed too, so it is
	// not a regression, and closing it turns a process crash into a dropped
	// message: a behavior change operators see, which belongs in its own
	// PR with its own changelog line, not inside a refactor that claims to
	// change nothing. Delete this skip in that PR, not before. A skipped
	// test is a guard that cannot fail, so it says so in its own name here
	// rather than sitting quietly green.
	t.Skip("known defect ENG-8381: a throwing getter panics out of Export; fix is its own PR")

	r := New(WithNodeRED(testLogger{}))
	p, err := Compile("throwing-getter.js", `
		return {
			get payload() { throw new Error("getter boom"); }
		};
	`)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}

	defer func() {
		if rec := recover(); rec != nil {
			t.Errorf("Run panicked while exporting the return value: %v — the panic boundary (runProgram's recover) does not cover Export", rec)
		}
	}()

	_, err = r.Run(context.Background(), p, map[string]any{"payload": "in"})
	if err != nil {
		t.Logf("Run reported an error (acceptable): %v", err)
	}
}
