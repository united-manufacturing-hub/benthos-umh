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

	"github.com/dop251/goja"
)

// ErrNativePanic reports that Go code bound into the runtime panicked. The
// message is dropped, and the runtime that saw the panic is discarded rather
// than pooled: the panic unwound goja's interpreter without goja's own
// cleanup, so what that runtime's internal state is afterwards is unknown.
var ErrNativePanic = errors.New("a function bound into the JavaScript runtime panicked")

// RunProgram runs prog on vm, turning a Go panic raised inside a bound
// function into an error.
//
// goja does not recover such panics: they unwind out of vm.RunProgram, and
// with no recovery above it one message takes the whole pipeline down instead
// of being dropped. setupProtobuf already guards its own two bindings this
// way; every other binding — the four cache methods, the console, anything
// added later — is unguarded, which is why the guard belongs at the run
// rather than at each binding.
// The value return is unnamed because on the panic path it is nil by
// construction: the panic unwinds out of vm.RunProgram before its result is
// ever assigned, so there is nothing for the deferred function to clear.
func RunProgram(vm *goja.Runtime, prog *goja.Program) (_ goja.Value, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrNativePanic, r)
		}
	}()
	return vm.RunProgram(prog)
}
