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

// Package jsruntime is the one JavaScript runner shared by the nodered_js and
// tag_processor plugins: one compile path for wrapped strict programs, one for
// raw expressions, and one pooled Runner both plugins use for every stage.
//
// A Runner states what the scripts it runs may reach, and nothing is
// reachable unless it was granted: New with no options runs scripts that can
// compute and return a value, and reach nothing else. A capability not
// granted is absent, not stubbed: typeof cache is "undefined", and reaching
// for it is an ordinary ReferenceError.
//
// There is no time limit. Run does not bound a run in any way — the context it
// takes is there for the cache's operations, nothing more — and this package
// contains no interrupt, deadline or timeout machinery.
//
// Globals are not reset between runs. A runtime goes back to the pool with
// the global object as the last script left it, exactly as upstream Benthos
// does; only the per-run msg binding is reset (to null, never deleted). Which
// runtime a run draws is up to the pool, so a global one run leaves behind
// may or may not be visible to a later run: carry-over is not a contract.
//
// There is nothing to close. A Runner holds a pool of runtimes, not a
// resource with a lifecycle, so it has no Close method and needs none.
//
// One pool serves a Runner: every program run through a Runner — however many
// kinds of program a caller compiles — shares that one pool, which is why the
// run methods are on the Runner and not on the Program.
//
// RunBool reports the truthiness of a result as the JavaScript engine (goja)
// computes it, not as Go does: an empty array is true and NaN is false,
// because the engine says so.
package jsruntime

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/dop251/goja"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
)

// A Program is a compiled JavaScript program, ready to run on any runtime.
type Program struct {
	prog *goja.Program
}

// Compile wraps source in (function(){ 'use strict'; ... })() so the program
// may end in a top-level return.
//
// The user's source starts on the wrapper's own first line, so their line 1
// is line 1 of what the engine compiles and every reported line number is the
// one they wrote. The wrap adds no newline after its header, and its closing
// })() sits on the line after the source, so a script ending in a // comment
// does not comment it out.
func Compile(name string, source string) (*Program, error) {
	return compile(name, WrapScript(source))
}

// CompileExpression compiles source unwrapped and non-strict, so the
// program's value is the expression's value. This is the dialect
// tag_processor's condition `if` is written in: an expression, whose value
// the caller reads with RunBool.
func CompileExpression(name string, source string) (*Program, error) {
	return compile(name, source)
}

func compile(name string, source string) (*Program, error) {
	prog, err := goja.Compile(name, source, false)
	if err != nil {
		return nil, err
	}
	return &Program{prog: prog}, nil
}

// WrapScript returns the exact source Compile compiles for source: the
// user's script inside (function(){ 'use strict'; ... })(), so that it may
// end in a top-level return, which the engine rejects at the top level of a
// program. A caller that logs the compiled source (nodered_js's "Code:"
// section) logs this. Strictness comes from the directive inside the wrap,
// not from the engine's strict compile flag, so error columns on the first
// line are shifted only by the length of the header.
//
// Do not add a newline after the header. Every error path would have to
// subtract a line offset again, and one of them cannot: e.stack read inside
// the user's own script is the engine's value and never passes through our
// formatting.
func WrapScript(source string) string {
	return "(function(){'use strict';" + source + "\n})()"
}

// A Runner executes programs on a pool of runtimes. New grants nothing: a
// runner built with no options runs scripts that can compute and return a
// value, and reach nothing else.
type Runner struct {
	pool sync.Pool // no New: Get returns nil when empty, and we construct then

	granted []string // capability names, in the order they were granted

	// Capabilities. A nil/zero value means "not granted".
	msg      bool        // the msg global (part of the Node-RED grant)
	logger   Logger      // console.debug/log/info/warn/error; also logs cache errors
	cache    cache.Cache // cache.set/get/exists/delete
	protobuf bool        // protobuf.encode/decode
}

// New builds a Runner. Each option grants one capability; a Runner built
// with no options grants none.
func New(opts ...Option) *Runner {
	r := &Runner{}
	for _, o := range opts {
		if o == nil {
			continue
		}
		o.apply(r)
	}
	return r
}

// Run returns what the program produced, exported to Go. msg is bound as the
// global the script reads and returns (when the Node-RED grant gave it one);
// a nil msg is an empty message. A null or undefined result exports to a nil
// any, which is how a caller recognizes a deliberate drop.
//
// Run DOES NOT bound the run in time: the context is for the cache's
// operations, and canceling it does not interrupt the script.
func (r *Runner) Run(ctx context.Context, p *Program, msg map[string]any) (any, error) {
	var out any
	// Export runs INSIDE run, while the runtime is still checked out.
	// Export is not a pure data conversion: it reads the object's properties,
	// and a property with a getter is user JavaScript that goja executes on
	// this runtime, through the same single vm RunProgram used. Exporting
	// after run returned would run that script on a runtime already back in
	// the pool, which another goroutine may have taken — a script returning
	// {get payload(){...}} is enough. The plugin did it in this order before
	// the move and must keep doing it.
	err := r.run(ctx, p, msg, func(v goja.Value) { out = v.Export() })
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RunBool returns its truthiness, as the engine computes it. An empty array
// is true; NaN, 0, "" and null are false.
//
// RunBool DOES NOT bound the run in time either: same context, same rule.
func (r *Runner) RunBool(ctx context.Context, p *Program, msg map[string]any) (bool, error) {
	var out bool
	// Inside run for the same reason as Run, though ToBoolean does not
	// invoke getters: the rule is "touch the value while you hold the
	// runtime", and an exception to it is the next regression.
	err := r.run(ctx, p, msg, func(v goja.Value) { out = v.ToBoolean() })
	if err != nil {
		return false, err
	}
	return out, nil
}

// run is the shared body of Run and RunBool: acquire a runtime, bind the
// granted globals, execute under the panic guard, and hand the result to
// convert before the runtime goes back to the pool. convert is where the
// caller turns the goja.Value into a Go value, and it must happen here: see
// Run's comment for what exporting after the release costs.
//
// convert runs outside the panic guard, which is where the plugin ran its
// own Export before the move. A getter that throws therefore still panics
// out of here, exactly as it did before — that is a real defect, filed
// separately, and closing it inside a refactor would be a behavior change
// hidden in a PR that claims none.
func (r *Runner) run(ctx context.Context, p *Program, msg map[string]any, convert func(goja.Value)) error {
	vm := r.getVM()
	// A runtime that saw a native panic is not returned to the pool: the
	// panic unwound the interpreter without its own cleanup, so the
	// runtime's internal state is unknown. A runtime whose bind failed is
	// still pooled — a script that made its own globals read-only poisons
	// only itself, and discarding it would fix ENG-8380 unflagged.
	pooled := true
	defer func() {
		if pooled {
			r.putVM(vm)
		}
	}()

	if err := r.bind(ctx, vm, msg); err != nil {
		return err
	}

	result, err := runProgram(vm, p.prog)
	if err != nil {
		if errors.Is(err, ErrNativePanic) {
			pooled = false
		}
		return err
	}
	convert(result)
	return nil
}

// runProgram runs prog on vm, turning a Go panic raised inside a bound
// function into an error, and a script's own throw into a *ScriptError.
//
// goja does not recover such panics: they unwind out of vm.RunProgram, and
// with no recovery above it one message takes the whole pipeline down instead
// of being dropped.
// The value return is unnamed because on the panic path it is nil by
// construction: the panic unwinds out of vm.RunProgram before its result is
// ever assigned, so there is nothing for the deferred function to clear.
func runProgram(vm *goja.Runtime, prog *goja.Program) (_ goja.Value, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("%w: %v", ErrNativePanic, rec)
		}
	}()

	val, err := vm.RunProgram(prog)
	if err != nil {
		var ex *goja.Exception
		if errors.As(err, &ex) {
			return nil, newScriptError(ex)
		}
		return nil, err
	}
	return val, nil
}

// bind binds the granted globals onto vm, in the order the plugins have
// always used: msg, console, cache, protobuf. The error texts are the ones
// the plugins logged before this package existed.
func (r *Runner) bind(ctx context.Context, vm *goja.Runtime, msg map[string]any) error {
	if r.msg {
		if msg == nil {
			msg = map[string]any{}
		}
		if err := vm.Set("msg", msg); err != nil {
			return fmt.Errorf("failed to set message in JS environment: %w", err)
		}
	}
	if r.logger != nil {
		if err := bindConsole(vm, r.logger); err != nil {
			return fmt.Errorf("failed to set console in JS environment: %w", err)
		}
	}
	if r.cache != nil {
		if err := bindCache(ctx, vm, r.cache, r.logger); err != nil {
			return fmt.Errorf("failed to set cache in JS environment: %w", err)
		}
	}
	if r.protobuf {
		if err := bindProtobuf(vm); err != nil {
			return fmt.Errorf("failed to set protobuf in JS environment: %w", err)
		}
	}
	return nil
}

// getVM acquires a runtime from the pool, constructing one when the pool is
// empty. sync.Pool hands back the runtime most recently put on the same P,
// which keeps a warm runtime in use instead of constructing a new one. The
// pool may also drop runtimes at any GC, so a global left on a runtime is not
// guaranteed to reach any later run; carry-over between runs is not a
// contract. Whether a global reaches a later message is pool timing, which
// is why probe_behavior cannot record it (ENG-8467).
func (r *Runner) getVM() *goja.Runtime {
	if v := r.pool.Get(); v != nil {
		return v.(*goja.Runtime)
	}
	return goja.New()
}

// putVM returns a runtime to the pool after resetting the per-run msg
// binding. A runtime whose reset fails is not pooled.
func (r *Runner) putVM(vm *goja.Runtime) {
	if err := r.clearVM(vm); err != nil {
		if r.logger != nil {
			r.logger.Error(fmt.Sprintf("Failed to clear VM state: %v", err))
		}
		return
	}
	r.pool.Put(vm)
}

// clearVM resets only msg, and to null, never deleting it: ToValue(nil) is JS
// null, so the binding stays present-as-null rather than absent. The global
// object is otherwise left as the last script left it.
func (r *Runner) clearVM(vm *goja.Runtime) error {
	vm.ClearInterrupt()
	if !r.msg {
		// Nothing was bound, so nothing is reset: setting msg here would
		// create the global on a surface that never granted it.
		return nil
	}
	return vm.GlobalObject().Set("msg", nil)
}
