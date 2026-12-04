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

package nodered_js_plugin

// wrapScript returns source the way jsruntime.Compile wraps it before
// compiling: inside (function(){ 'use strict'; ... })(), so that it may end in
// a top-level return, which goja rejects at the top level of a program. This
// plugin compiles through jsruntime.Compile and uses this copy only for the
// "Code:" section of an execution error, which has always logged the wrapped
// source. Keep it byte-identical to pkg/jsruntime's wrapScript; the tests in
// script_test.go pin its shape.
//
// The user's source starts on the wrapper's own first line, so their line 1 is
// line 1 of what goja compiles and every reported line number is the one they
// wrote. Only the first line's columns are shifted, by the length of the
// header. The closing })() sits on the line after the source, so a script
// ending in a // comment does not comment it out.
func wrapScript(source string) string {
	return "(function(){'use strict';" + source + "\n})()"
}
