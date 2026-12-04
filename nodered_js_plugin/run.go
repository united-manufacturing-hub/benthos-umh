// Copyright 2026 UMH Systems GmbH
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
	"bytes"
	"errors"
	"fmt"
	"runtime/debug"

	"github.com/dop251/goja"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// errNativePanic marks a Go panic in the processor's own code, which is a bug
// in benthos-umh, not in the user's script.
var errNativePanic = errors.New("internal benthos-umh bug, not a script error; please report this warning to UMH")

// WithRuntime runs fn on a runtime from get and hands the runtime to put. A Go
// panic in fn is returned as an error; one in put is logged, and fn's result
// stands. Either way the runtime is not pooled.
func WithRuntime(logger *service.Logger, get func() *goja.Runtime, put func(*goja.Runtime), fn func(*goja.Runtime)) error {
	vm := get()
	// goja re-panics a Go panic from a bound function out of RunProgram and
	// Runtime.Set alike, and a script's setter can make any Set call one, so
	// fn must hold all the per-message work that touches vm. The runtime's
	// state after such a panic is not known to be sound, so it is dropped.
	if err := recoverPanic(func() { fn(vm) }); err != nil {
		return err
	}
	// put clears msg, which can run a script's setter too.
	if err := recoverPanic(func() { put(vm) }); err != nil {
		logger.Warnf("discarded a JavaScript runtime after processing the message: %v", err)
	}
	return nil
}

func recoverPanic(f func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v\n%s", errNativePanic, r, debug.Stack())
		}
	}()
	f()
	return nil
}

// ExportResult exports a script's return value. Export runs the value's
// getters outside the script, so a throwing getter is returned as the
// *goja.Exception instead of panicking.
func ExportResult(vm *goja.Runtime, result goja.Value) (any, error) {
	var exported any
	if ex := vm.Try(func() { exported = result.Export() }); ex != nil {
		return nil, ex
	}
	return exported, nil
}

// JSError is a JavaScript exception formatted while its runtime was still
// held. Formatting a *goja.Exception runs the thrown value's toString on its
// runtime, which after the runtime is back in the pool may be running another
// message on another goroutine.
type JSError struct {
	Msg   string
	Stack string
}

func (e *JSError) Error() string { return e.Msg }

// DetachJSError returns err as a *JSError if it holds a *goja.Exception, and
// err unchanged otherwise. vm must be the runtime that threw, still held.
func DetachJSError(vm *goja.Runtime, err error) error {
	var ex *goja.Exception
	var msg string
	if tryEx := vm.Try(func() {
		if errors.As(err, &ex) {
			// The only call that runs the thrown value's toString, so a
			// toString with side effects runs once.
			msg = err.Error()
		}
	}); tryEx != nil {
		// The thrown value's toString threw too. The wrapping context is
		// in the same Error call, so it is lost; the stack still says where.
		msg = "a thrown value that cannot be converted to a string"
	} else if ex == nil {
		return err
	}
	var stack bytes.Buffer
	if ex != nil {
		for _, frame := range ex.Stack() {
			stack.WriteString("\tat ")
			frame.Write(&stack)
			stack.WriteByte('\n')
		}
	}
	return &JSError{Msg: msg, Stack: stack.String()}
}
