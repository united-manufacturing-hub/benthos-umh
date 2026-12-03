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
	"errors"

	"github.com/dop251/goja"
)

// A ScriptError is a fault in the user's script rather than in the host. It
// carries the script's name and the line the user wrote as fields of their
// own — Script() and Line(), read off the engine's stack at the point the
// error is built, not re-parsed out of its text — and the stack as the engine
// formatted it, so a plugin can log all three without importing goja:
//
//	se := &jsruntime.ScriptError{}
//	if errors.As(err, &se) { fmt.Println(err, se.Script(), se.Line(), se.Stack()) }
//
// An Error() string a caller must parse is not a replacement for the
// *goja.Exception the plugins stop reaching for: they log the name, the
// line and the stack separately today, and would keep importing goja to get
// them back if that were the only way.
type ScriptError struct {
	err    error  // the engine's own exception; Error() delegates to it
	stack  string // the stack as the engine formatted it (ex.String())
	script string // the name the caller gave Compile/CompileExpression
	line   int    // the user's line the innermost script frame sits on
}

// newScriptError wraps a script's own throw. The stack is captured eagerly,
// so the wrapped exception is never needed again; so are the script name and
// line, read off the engine's own stack frames. The topmost frames of a throw
// that started inside a Go binding are native (the binding's), so the name
// and line come from the first frame that belongs to a script — the frame
// the user's code was executing, at the line the user wrote. The wrap puts
// the user's line 1 on the engine's line 1, so that number needs no offset.
func newScriptError(ex *goja.Exception) *ScriptError {
	se := &ScriptError{err: ex, stack: ex.String()}
	for _, f := range ex.Stack() {
		p := f.Position()
		if p.Line == 0 {
			continue // a native frame: no script, no user line
		}
		se.script = f.SrcName()
		se.line = p.Line
		break
	}
	return se
}

// Error reports the fault in the user's script: the message and the top
// stack frame, exactly as the engine formats an uncaught exception. Because
// RecordDrop logs the error with %v, this is also the text on the
// messages_dropped log line.
func (e *ScriptError) Error() string {
	return e.err.Error()
}

// Script returns the name the caller gave Compile or CompileExpression for
// the program that faulted, exactly as the engine stamps it into every
// stack frame. Empty when no script frame is on the stack.
func (e *ScriptError) Script() string {
	return e.script
}

// Line returns the line the user wrote that the fault sits on — not a line
// the wrapper added. Zero when no script frame is on the stack.
func (e *ScriptError) Line() int {
	return e.line
}

// Stack returns the stack as the engine formatted it: the message and every
// frame, one per line.
func (e *ScriptError) Stack() string {
	return e.stack
}

// Unwrap returns the engine's own error underneath the ScriptError, so
// errors.As can walk past it.
func (e *ScriptError) Unwrap() error {
	return e.err
}

// ErrNativePanic marks an error raised by a Go panic inside a binding, which
// the run boundary recovers rather than letting it reach the process. The
// runtime that saw the panic is discarded rather than pooled: the panic
// unwound the interpreter without its own cleanup, so what that runtime's
// internal state is afterwards is unknown.
var ErrNativePanic = errors.New("a function bound into the JavaScript runtime panicked")
