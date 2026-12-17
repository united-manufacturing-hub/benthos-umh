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

package handshake

import (
	"fmt"
	"runtime/debug"

	"github.com/dop251/goja"
)

// A BindingPanicError reports that the binding panicked while performing Op,
// which is a bug in the engine's own protocol code, not a mistake in the
// script. Error is one line, for a customer's log; the Go stack the panic was
// raised on is in Stack, for whoever debugs the bug. Read it with errors.As:
//
//	var bp *handshake.BindingPanicError
//	if errors.As(res.Err, &bp) {
//		logger.Error("the binding panicked", "op", bp.Op, "stack", string(bp.Stack))
//	}
type BindingPanicError struct {
	// Op is the operation the binding was performing: parse, read,
	// wait_until read, write, call or describe.
	Op string
	// Value is the value the panic carried.
	Value any
	// Stack is the Go stack the panic was raised on.
	Stack []byte
}

func (e *BindingPanicError) Error() string {
	return fmt.Sprintf("the binding panicked during %s: %v", e.Op, e.Value)
}

// A ScriptPanicError reports a Go panic, outside the binding, that unwound
// out of the script's run. A script's own mistakes are JavaScript errors,
// not panics, so this is a bug in the engine's Go code. Stack is the Go
// stack the panic was raised on; see BindingPanicError for how to log it.
type ScriptPanicError struct {
	// Value is the value the panic carried.
	Value any
	// Stack is the Go stack the panic was raised on.
	Stack []byte
}

func (e *ScriptPanicError) Error() string {
	return fmt.Sprintf("the engine panicked while running the script: %v", e.Value)
}

// A bindingPanic is a panic that escaped one call into the binding, with the
// operation and the stack it was raised on. The guards around the calls raise
// it; runProgram's recover reports it as a *BindingPanicError, so a UMH bug
// in the binding is told apart from a script fault in a customer's log and
// can be debugged from the stack.
type bindingPanic struct {
	op    string
	value any
	stack []byte
}

// Error is one line, like BindingPanicError's, because recoverEvidence
// records the panic as cleanup evidence as it is (panicAsError).
func (p *bindingPanic) Error() string {
	return fmt.Sprintf("the binding panicked during %s: %v", p.op, p.value)
}

// guardBinding runs one call into the binding that returns a value and an
// error, and turns a panic that escapes it into a *bindingPanic (see
// repanicBinding).
func guardBinding[T any](op string, call func() (T, error)) (T, error) {
	defer repanicBinding(op)
	return call()
}

// guardBindingErr is guardBinding for a call that returns only an error.
func guardBindingErr(op string, call func() error) error {
	defer repanicBinding(op)
	return call()
}

// guardBindingValue is guardBinding for a call that returns only a value.
func guardBindingValue[T any](op string, call func() T) T {
	defer repanicBinding(op)
	return call()
}

// repanicBinding, deferred around one call into the binding, re-raises a
// panic that escaped the call as a *bindingPanic that carries the stack.
// goja's own unwinding passes through untouched, so the guard changes no
// control flow the script can see (gojaUnwinding).
func repanicBinding(op string) {
	x := recover()
	if x == nil {
		return
	}
	if !gojaUnwinding(x) {
		x = &bindingPanic{op: op, value: x, stack: debug.Stack()}
	}
	panic(x)
}

// gojaUnwinding reports whether x is a panic value goja itself raised: a
// throw, an interrupt, or a stack overflow. The binding did not produce it,
// so it must keep unwinding as it is: a throw stays catchable by the script,
// and an interrupt still reads as the context's own error (wrapRunError).
func gojaUnwinding(x any) bool {
	switch x.(type) {
	case *goja.Exception, *goja.InterruptedError, *goja.StackOverflowError:
		return true
	}
	return false
}
