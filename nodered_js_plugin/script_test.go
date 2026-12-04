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

// A throw on the user's line N is reported as line N.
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

// A script that catches its own error and reads e.stack sees the line it
// wrote, since e.stack comes from goja and not from our error formatting.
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

// A script whose last line is a // comment and has no trailing newline, as a
// YAML |- or quoted scalar produces, compiles.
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

// A script may end in a top-level return, which goja rejects in an unwrapped
// program.
func TestWrapScriptAllowsATopLevelReturn(t *testing.T) {
	if _, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(`return 42;`), false); err != nil {
		t.Errorf("a top-level return did not compile: %v", err)
	}
}

// The wrapped script runs in strict mode, so an undeclared assignment throws.
func TestWrapScriptIsStrict(t *testing.T) {
	prog, err := goja.Compile("fn.js", nodered_js_plugin.WrapScript(`undeclared = 1;`), false)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := goja.New().RunProgram(prog); err == nil {
		t.Error("an undeclared assignment did not throw, so the script was not strict")
	}
}
