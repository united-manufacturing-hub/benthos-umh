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

// WrapScript wraps a user's script in a strict-mode function that is called
// immediately, so the script may end in a top-level return. The user's line 1
// is line 1 of the result; only the first line's columns shift.
func WrapScript(source string) string {
	// The source follows the header on the same line, so the wrapper adds no
	// lines before it and goja's line numbers, including those in e.stack, are
	// the user's. The closer is on its own line, so a script ending in a //
	// comment does not comment it out.
	return "(function(){'use strict';" + source + "\n})()"
}
