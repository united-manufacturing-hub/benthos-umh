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
	"errors"
	"strings"
	"testing"
)

// TestNativePanicIsAnError pins the run boundary: a Go panic raised inside a
// binding comes back as an error that wraps ErrNativePanic and does not
// reach the process.
//
// It would catch a removed or misplaced recover (the panic would take the
// test process down rather than fail it — goja re-panics a binding's panic
// out of RunProgram, so the guard in Run is the only thing standing between
// a cache bug and the pipeline), and a recover that swallows the sentinel:
// errors.Is(err, ErrNativePanic) must find it. It also asserts the error is
// NOT a ScriptError, so a caller cannot mistake a host fault for the user's
// fault.
func TestNativePanicIsAnError(t *testing.T) {
	r := New(WithCache(&panicCache{}))
	p, err := Compile("panic.js", `cache.set("k", 1); return "never reached";`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Run(context.Background(), p, nil)
	if err == nil {
		t.Fatal("a panic in a binding must come back as an error; it did not")
	}
	if !errors.Is(err, ErrNativePanic) {
		t.Fatalf("the error must wrap ErrNativePanic; got: %v", err)
	}
	var se *ScriptError
	if errors.As(err, &se) {
		t.Fatalf("a native panic is a host fault, not a script fault; errors.As matched *ScriptError for: %v", err)
	}
}

// TestJSThrowIsScriptError pins the other half of the boundary: a script's
// own throw comes back as a *ScriptError the caller can address with
// errors.As, carrying the script's name, the line the user wrote and the
// engine-formatted stack each through its own accessor — fields captured
// when the error was built, not text re-parsed out of Error().
//
// It would catch a wrap that shifts the user's line numbers (Line() would
// report the line the wrapper added rather than the one the user wrote),
// an accessor that re-parses Error() and breaks on the first unparseable
// message, and a ScriptError that stops satisfying errors.As or errors.Is.
func TestJSThrowIsScriptError(t *testing.T) {
	src := "var a = 1;\nvar b = 2;\nthrow new Error('boom');\n"
	p, err := Compile("lineprobe.js", src)
	if err != nil {
		t.Fatal(err)
	}
	_, err = New().Run(context.Background(), p, nil)
	if err == nil {
		t.Fatal("a throw must come back as an error; it did not")
	}
	var se *ScriptError
	if !errors.As(err, &se) {
		t.Fatalf("a script's own throw must be a *ScriptError; got %T: %v", err, err)
	}
	if se.Script() != "lineprobe.js" {
		t.Errorf("Script() = %q, want %q", se.Script(), "lineprobe.js")
	}
	if se.Line() != 3 {
		t.Errorf("Line() = %d, want 3 (the line the user wrote; the wrap adds none)", se.Line())
	}
	if !strings.Contains(se.Stack(), "lineprobe.js:3") {
		t.Errorf("Stack() must carry the user's frame lineprobe.js:3; got:\n%s", se.Stack())
	}
	if !strings.Contains(se.Error(), "boom") {
		t.Errorf("Error() must carry the thrown message; got: %v", se.Error())
	}
	// errors.Is works on the same value: a throw is not a native panic.
	if errors.Is(err, ErrNativePanic) {
		t.Errorf("errors.Is must not report a script throw as ErrNativePanic: %v", err)
	}
}

// panicCache is a cache.Cache whose Set panics, to drive a Go panic through
// the run boundary from inside a binding.
type panicCache struct{}

func (*panicCache) Set(context.Context, string, any) error { panic("boom from a Go binding") }
func (*panicCache) Get(context.Context, string) (any, bool) {
	panic("unreachable in these tests")
}
func (*panicCache) Delete(context.Context, string) error { panic("unreachable in these tests") }
func (*panicCache) Close() error                         { return nil }
