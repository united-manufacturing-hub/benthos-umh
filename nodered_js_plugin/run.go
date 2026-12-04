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

import (
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/dop251/goja"
)

// ErrNativePanic reports that Go code bound into the runtime panicked. That is
// a bug in benthos-umh, not in the user's script, so callers drop the message
// as infra_failed.
var ErrNativePanic = errors.New("internal benthos-umh bug, not a script error " +
	"(please report it with this log): a Go function bound into the JavaScript runtime panicked")

// WithRuntime takes a runtime from get, runs fn on it and hands it back to
// put. All per-message work that touches the runtime belongs in fn, because
// goja re-panics a Go panic from a bound function out of RunProgram and
// Runtime.Set alike, and a user's setter can make any Set call a binding.
//
// On such a panic WithRuntime returns ErrNativePanic with the stack, and the
// runtime is not pooled: its state after an unexpected Go panic is not known
// to be sound. Bindings that can expect a panic, such as protobuf, recover it
// themselves into a catchable JS exception; this is the backstop for the rest.
func WithRuntime(get func() *goja.Runtime, put func(*goja.Runtime), fn func(*goja.Runtime)) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v\n%s", ErrNativePanic, r, debug.Stack())
		}
	}()
	vm := get()
	fn(vm)
	put(vm)
	return nil
}
