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
	"errors"
	"strings"
	"testing"

	"github.com/dop251/goja"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
)

// A user's line N must be reported as line N.
//
// RED before this change for nodered_js, which opened its wrapper with a
// newline and indented the source, so a user who wrote line 1 read line 4.
func TestReportedLineIsTheLineTheUserWrote(t *testing.T) {
	for _, tc := range []struct {
		name, source, want string
	}{
		{"first line", `throw new Error("boom");`, "fn.js:1:"},
		{"third line", "var a = 1;\nvar b = 2;\nthrow new Error(\"boom\");", "fn.js:3:"},
		{"after a blank line", "\n\nthrow new Error(\"boom\");", "fn.js:3:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prog, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(tc.source), false)
			if err != nil {
				t.Fatalf("compile: %v", err)
			}
			_, runErr := goja.New().RunProgram(prog)
			if runErr == nil {
				t.Fatal("expected the script to throw")
			}
			var ex *goja.Exception
			if !errors.As(runErr, &ex) {
				t.Fatalf("expected a goja.Exception, got %T", runErr)
			}
			if got := ex.String(); !strings.Contains(got, tc.want) {
				t.Errorf("stack does not name the user's line\n got: %s\nwant it to contain: %s", got, tc.want)
			}
		})
	}
}

// The wrapper adds no lines, so a script that catches its own error and reads
// e.stack sees its own line numbers too. Compensating in Go could never have
// fixed this: e.stack is the engine's own value and never passes through our
// formatting.
func TestAScriptReadsItsOwnLineNumbers(t *testing.T) {
	src := `try { throw new Error("boom"); } catch (e) { globalThis.out = String(e.stack); }`
	prog, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(src), false)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	vm := goja.New()
	if _, err := vm.RunProgram(prog); err != nil {
		t.Fatalf("run: %v", err)
	}
	got := vm.Get("out").String()
	if !strings.Contains(got, "fn.js:1:") {
		t.Errorf("a script's own e.stack does not name its line\n got: %s", got)
	}
}

// A script whose last line is a // comment must compile.
//
// RED before this change for tag_processor, whose wrapper put the closing
// })() on that same line: the comment swallowed it and the plugin refused to
// start. It needs a source with no trailing newline, which is what a YAML |-
// or quoted scalar produces.
func TestAScriptEndingInALineCommentCompiles(t *testing.T) {
	for _, src := range []string{
		`msg.payload = "ok"; return msg; // trailing comment`,
		"msg.payload = \"ok\";\nreturn msg; // trailing comment",
		`return msg; //`,
	} {
		if _, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(src), false); err != nil {
			t.Errorf("source ending in a line comment did not compile: %v\nsource: %q", err, src)
		}
	}
}

// The wrapper exists so a Node-RED function may end in a top-level return,
// which goja rejects in an unwrapped program.
func TestWrapScriptAllowsATopLevelReturn(t *testing.T) {
	if _, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(`return 42;`), false); err != nil {
		t.Errorf("a top-level return did not compile: %v", err)
	}
}

// The wrapper makes the script strict, which both plugins have always relied
// on and which users' scripts are already written against.
func TestWrapScriptIsStrict(t *testing.T) {
	prog, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(`undeclared = 1;`), false)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := goja.New().RunProgram(prog); err == nil {
		t.Error("an undeclared assignment did not throw, so the script was not strict")
	}
}
