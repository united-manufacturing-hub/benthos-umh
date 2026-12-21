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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"math/big"
	"reflect"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/dop251/goja"
	"github.com/dop251/goja/ast"
)

// compile wraps the source as (function(){'use strict'; ... })(), so a
// script may use a top-level return, and compiles it. It returns the parsed
// tree beside the program, so Validate reads the script's waits from the
// same parse.
//
// The prefix sits on the user's first line, so a line number in an error
// is the user's own line: a script that throws on its first line reaches the
// flow as "Error: boom at script:1:...", in the dead-letter reason and in
// the operator's logs. Only columns on that first line are shifted, by the
// prefix's length. The suffix starts on a new line, so a trailing // comment
// cannot swallow it. TestCompile_AUsersFirstLineIsLineOne pins this.
func compile(name string, source string) (*goja.Program, *ast.Program, error) {
	wrapped := "(function(){'use strict';" + source + "\n})()"
	tree, err := goja.Parse(name, wrapped)
	if err == nil {
		var program *goja.Program
		if program, err = goja.CompileAST(tree, false); err == nil {
			return program, tree, nil
		}
	}
	return nil, nil, fmt.Errorf("%s does not compile: %w", name, err)
}

// runProgram binds globals into a fresh goja runtime and executes prog, so
// nothing a script leaves behind reaches the next run. The globals are
// bound as they are: they are the engine's own, such as the namespace's
// functions, and a caller's message has been through jsValue first. The deadline comes
// from ctx: the watcher goroutine interrupts the runtime when ctx is done,
// and the returned error wraps ctx.Err(). The runtime is discarded after
// the run, so an interrupt that arrives late cannot hurt the next one.
//
// The script's return value is discarded, not exported: exporting an
// object runs its getters, and a getter that throws would fail a block
// that finished. What a script hands back goes through success.
func runProgram(ctx context.Context, prog *goja.Program, globals map[string]any) (err error) {
	// No panic from a script or a binding leaves Run: a binding is protocol
	// code that can blow up on a machine's bad answer, and in Benthos an
	// escaped panic ends the process, with the machine left armed and
	// neither cleanup run. A recovered panic is a persistent fault, and the
	// cleanup still runs, because Run reads the error like any other. The
	// guards around the calls into the binding (guard.go) mark which side
	// panicked: a *bindingPanic is a UMH bug in the binding, any other
	// panic one in the engine (ScriptPanicError). Both carry the stack, so
	// the log says which side failed and where.
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		if bp, ok := r.(*bindingPanic); ok {
			err = &BindingPanicError{Op: bp.op, Value: bp.value, Stack: bp.stack}
			return
		}
		err = &ScriptPanicError{Value: r, Stack: debug.Stack()}
	}()
	vm := goja.New()
	for name, value := range globals {
		if bindErr := vm.Set(name, value); bindErr != nil {
			return fmt.Errorf("cannot bind global %q: %w", name, bindErr)
		}
	}
	stop := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			vm.Interrupt(ctx.Err())
		case <-stop:
		}
	}()
	// Deferred, so a binding that panics through RunProgram stops the
	// watcher too; otherwise it waits for a ctx that, in an unbudgeted
	// cleanup, is never done. It runs before the recover above.
	defer func() {
		close(stop)
		<-watchDone
	}()
	if _, runErr := vm.RunProgram(prog); runErr != nil {
		return wrapRunError(settleException(runErr))
	}
	return nil
}

// settleException renders a script's exception to plain text while the
// watcher still guards the runtime. goja renders an *Exception lazily: its
// Error() calls the thrown value's toString, which is the script's own code
// when the script threw an object. Rendered after runProgram returns, a
// toString that never ends would hang whoever logs Result.Err, with no
// deadline left to stop it. Here, the interrupt still stops it, and the
// text says the value could not be rendered.
//
// The error a binding's fault carries stays reachable (Unwrap), so classify
// and a caller still find it with errors.As and errors.Is.
func settleException(err error) error {
	var ex *goja.Exception
	if !errors.As(err, &ex) {
		return err
	}
	return &scriptError{text: renderException(ex), cause: ex.Unwrap()}
}

// renderException is ex.Error(), or a placeholder when rendering it threw
// or was interrupted.
func renderException(ex *goja.Exception) (text string) { //nolint:nonamedreturns // a deferred recover assigns to it; naming is the mechanism
	defer func() {
		if recover() != nil {
			text = "the script threw a value that could not be rendered as text"
		}
	}()
	return ex.Error()
}

// A scriptError is a script's exception, rendered (settleException).
type scriptError struct {
	text  string
	cause error // the Go error the exception carries, such as a *fault, or nil
}

func (e *scriptError) Error() string { return e.text }
func (e *scriptError) Unwrap() error { return e.cause }

// jsValue prepares one Go value for the boundary into the script, so every
// message crosses as the plain JavaScript values a decoded JSON message
// would be, whatever Go types carried it:
//
//   - A json.Number - the type a structured message carries - is a number:
//     goja would bind that string-kind type as a string, and the script
//     would see msg.setpoint === 1.5 fail on a message that arrived as
//     JSON. A json.Number that no Go parser reads as a finite number, such
//     as 1e999, crosses as its own text rather than as a broken number.
//   - An integer is a number while a JavaScript number holds it exactly,
//     inside ±(2^53−1). One beyond it crosses as a *big.Int, which the
//     script sees as a BigInt and compares as v === 9007199254740993n; a
//     JavaScript number would round it without an error. A message carries
//     no type, so its size decides, for a json.Number (jsonNumber) and a Go
//     integer alike. A binding's value follows the binding's rule instead
//     (ReadResponse.Value, bindingValue).
//   - Every map whose keys are strings or integers becomes a plain object,
//     integer keys in their decimal form; every slice and array becomes a
//     plain array, a nil one an empty array. That holds for typed
//     containers ([]int, map[string]int, nested ones) too, which goja would
//     otherwise bind by reflection, so Array.isArray would be false and a
//     script's write would reach the caller's own map or backing array.
//     The containers are copied, so the caller's message is never written to.
//   - A float32, such as a REAL a binding read, crosses as the float64
//     whose shortest decimal is the float32's own, so a REAL 0.1 reads as
//     0.1 rather than 0.10000000149011612 and converts back to the same
//     float32 when the script writes it (shortestFloat). A named float32
//     type crosses the same way.
//   - A float64 or float32 that is not finite crosses as the JavaScript
//     number it is: Infinity, -Infinity or NaN. success refuses to return
//     one, because it cannot be encoded as JSON.
//   - A Go struct, a pointer, a channel, a func or a map with other keys is
//     refused with an error. goja would bind it by reflection: the script
//     could write the caller's own fields, and success would hand back the
//     caller's object itself, so Result.Data would change with every later
//     write. Copying it through JSON instead would run the caller's
//     MarshalJSON while Run holds the engine, where nothing stops one that
//     never returns. A func would run the caller's code inside the script,
//     with the engine held. A time.Time and a *big.Int cross as they are:
//     goja copies both, and a script cannot write either. A nil *big.Int is
//     null: goja would make it 0n, a number nobody sent. A decoded JSON
//     message holds none of these.
//   - A value nested deeper than maxMessageDepth is refused with an error.
//     A message that contains itself, such as a map holding itself, would
//     otherwise be copied until the Go stack overflows, which kills the
//     process and cannot be recovered. A decoded JSON message cannot
//     contain itself and is never nested that deep.
//   - A value whose copy would visit more than maxMessageValues maps,
//     slices and elements is refused with an error. A map or slice is
//     copied once for every path that reaches it, so a message built of
//     shared parts, the same map under two keys at each of 30 levels,
//     would take 2^30 copies, and the depth limit does not see it.
//   - A value of a named scalar type, such as a type Mode string, crosses
//     as its plain value, a string here. goja would bind it by reflection,
//     and success would hand back the caller's typed value, whose own
//     MarshalJSON then runs with the engine held. A complex number is
//     refused like a struct.
//
// Everything else, such as a uint8, crosses as it is.
func jsValue(v any) (any, error) {
	c := copier{left: maxMessageValues}
	return c.copy(v, 0)
}

// bindingValue is jsValue for a value a binding returned. A binding gives a
// 64-bit integer type as a *big.Int (ReadResponse.Value), so a Go integer
// beyond ±(2^53−1) is a binding that broke that rule, and it is refused
// rather than converted.
func bindingValue(v any) (any, error) {
	c := copier{left: maxMessageValues, ints: refuseWide}
	return c.copy(v, 0)
}

// copyExport copies a value the script handed out of the VM -- the data it
// gave success, the value it wrote, the inputs it passed call_method -- by
// jsValue's rules, refusals included, so no live VM handle reaches a binding
// or Result.Data. Besides what jsValue refused on the way in, a Go value
// here is one goja exports of its own, holding a live handle into the VM or
// the engine: a *goja.Promise, whose state the script can still settle after
// success, a goja.Proxy or an ArrayBuffer, a script's function, or the Go
// error a caught binding error carries in its value property. The binding
// error itself is still the run's error on the Go side, for errors.Is and
// errors.As.
//
// An integer the script exported is already what the script held, a
// JavaScript number or a BigInt, so it leaves with the Go type goja gave it.
// jsValue's limits apply here too: a value whose copy would visit more than
// maxMessageValues values, or nest deeper than maxMessageDepth, is refused,
// whatever the script built it for.
func copyExport(v any) (any, error) {
	c := copier{left: maxMessageValues, ints: keepInts}
	return c.copy(v, 0)
}

// maxMessageDepth is how deeply jsValue nests containers before it refuses
// the message as one that contains itself.
const maxMessageDepth = 1000

// maxMessageValues is how many maps, slices and elements one copy may
// visit. It bounds the work, not the message: a handshake's message is a
// few fields, and a decoded JSON message of a million values is megabytes,
// far beyond anything a machine handshake carries. A message of shared
// parts hits it in milliseconds rather than running for hours with the
// engine held.
const maxMessageValues = 1_000_000

// maxSafeInteger is the largest integer a JavaScript number holds exactly,
// 2^53−1 (Number.MAX_SAFE_INTEGER).
const maxSafeInteger = 1<<53 - 1

// maxIntegerDigits bounds the digits jsonNumber reads exactly: 39 holds any
// 128-bit integer, beyond what a machine's integer type holds. Parsing an
// integer costs time quadratic in its digits, so a message carrying a
// million-digit number would hold the engine for seconds.
const maxIntegerDigits = 39

// An intRule is what a copy does with a Go integer beyond ±(2^53−1).
type intRule uint8

const (
	widenWide  intRule = iota // a *big.Int, the script's BigInt (jsValue)
	refuseWide                // an error: the binding broke its rule (bindingValue)
	keepInts                  // as it is: the script's own value (copyExport)
)

// A copier is one jsValue, bindingValue or copyExport copy, and what it may
// still spend.
type copier struct {
	left int // maps, slices and elements the copy may still visit
	ints intRule
}

// charge spends n of the copy's budget. A container is charged for itself
// and its elements before it is allocated or walked.
func (c *copier) charge(n int) error {
	if n > c.left {
		return fmt.Errorf(
			"the value takes more than %d values to copy, or holds the same map or slice many times",
			maxMessageValues)
	}
	c.left -= n
	return nil
}

// goValue refuses a Go value goja would bind by reflection. The error names
// the type only, because formatting the value could recurse on one that
// contains itself.
func goValue(v any) (any, error) {
	return nil, fmt.Errorf(
		"the value holds a Go %T, which cannot cross into or out of the script; "+
			"pass plain data: maps, slices, numbers, strings and booleans", v)
}

// plainTypes maps each scalar kind to its plain Go type, so a value of a
// named scalar type converts to the plain value goja copies.
var plainTypes = map[reflect.Kind]reflect.Type{
	reflect.Bool:    reflect.TypeFor[bool](),
	reflect.String:  reflect.TypeFor[string](),
	reflect.Int:     reflect.TypeFor[int](),
	reflect.Int8:    reflect.TypeFor[int8](),
	reflect.Int16:   reflect.TypeFor[int16](),
	reflect.Int32:   reflect.TypeFor[int32](),
	reflect.Int64:   reflect.TypeFor[int64](),
	reflect.Uint:    reflect.TypeFor[uint](),
	reflect.Uint8:   reflect.TypeFor[uint8](),
	reflect.Uint16:  reflect.TypeFor[uint16](),
	reflect.Uint32:  reflect.TypeFor[uint32](),
	reflect.Uint64:  reflect.TypeFor[uint64](),
	reflect.Uintptr: reflect.TypeFor[uintptr](),
	reflect.Float32: reflect.TypeFor[float32](),
	reflect.Float64: reflect.TypeFor[float64](),
}

// copy is one step of a copy. depth is how many containers enclose v.
func (c *copier) copy(v any, depth int) (any, error) {
	if depth > maxMessageDepth {
		return nil, fmt.Errorf(
			"the value is nested more than %d levels deep, or contains itself", maxMessageDepth)
	}
	switch t := v.(type) {
	case nil, string, bool, float64, time.Time:
		return v, nil
	case float32:
		return shortestFloat(t), nil
	case int, int64, uint, uint64, uintptr:
		return c.integer(v, v)
	case *big.Int:
		// goja would bind a nil *big.Int as 0n, a number the caller never
		// sent.
		if t == nil {
			return nil, nil
		}
		return v, nil
	case json.Number:
		return jsonNumber(t), nil
	case map[string]any:
		return c.copyMap(len(t), maps.All(t), depth)
	case []any:
		return c.copySlice(len(t), func(i int) any { return t[i] }, depth)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Map:
		key := mapKey(rv.Type().Key().Kind())
		if key == nil {
			return goValue(v)
		}
		entries := func(yield func(string, any) bool) {
			for it := rv.MapRange(); it.Next(); {
				if !yield(key(it.Key()), it.Value().Interface()) {
					return
				}
			}
		}
		return c.copyMap(rv.Len(), entries, depth)
	case reflect.Slice, reflect.Array:
		return c.copySlice(rv.Len(), func(i int) any { return rv.Index(i).Interface() }, depth)
	default:
		if plain, ok := plainTypes[rv.Kind()]; ok {
			// A named integer type is held to the same range as its plain
			// one, and a named float32 type converts like a float32.
			converted := rv.Convert(plain).Interface()
			if f, ok := converted.(float32); ok {
				return shortestFloat(f), nil
			}
			return c.integer(converted, v)
		}
		// A struct, a pointer, a channel, a func, a complex number.
		return goValue(v)
	}
}

// shortestFloat converts f to the float64 whose shortest decimal is f's
// own: 0.1 for a float32 0.1, where widening gives 0.10000000149011612.
// float32 of the result is f again, so a value read and written back keeps
// its bits; where parsing the shortest decimal double-rounds away from f
// (two float32 values exist whose shortest decimal lands on the neighbor
// when read back through float64, ±7.038531e-26), the exact widening is
// returned instead, which keeps the bits and gives up only the shortest
// decimal. A value that is not finite widens as it is.
func shortestFloat(f float32) float64 {
	w := float64(f)
	if math.IsNaN(w) || math.IsInf(w, 0) {
		return w
	}
	d, err := strconv.ParseFloat(strconv.FormatFloat(w, 'g', -1, 32), 64)
	if err != nil || float32(d) != f {
		return w
	}
	return d
}

// copyMap copies a map of n entries into a plain object, each value by
// copy's rules. A container is charged for itself and its entries before
// it is allocated or walked.
func (c *copier) copyMap(n int, entries iter.Seq2[string, any], depth int) (any, error) {
	if err := c.charge(1 + n); err != nil {
		return nil, err
	}
	out := make(map[string]any, n)
	for k, e := range entries {
		conv, err := c.copy(e, depth+1)
		if err != nil {
			return nil, err
		}
		out[k] = conv
	}
	return out, nil
}

// copySlice copies a slice or array of n elements, element i read by at,
// into a plain array, charged like copyMap.
func (c *copier) copySlice(n int, at func(int) any, depth int) (any, error) {
	if err := c.charge(1 + n); err != nil {
		return nil, err
	}
	out := make([]any, n)
	for i := range out {
		conv, err := c.copy(at(i), depth+1)
		if err != nil {
			return nil, err
		}
		out[i] = conv
	}
	return out, nil
}

// integer applies the copy's intRule to an int, int64, uint, uint64 or
// uintptr beyond ±(2^53−1). Any other value crosses as it is. original is
// the value as the binding returned it, so a refusal names its own type.
func (c *copier) integer(v any, original any) (any, error) {
	if c.ints == keepInts {
		return v, nil
	}
	var wide *big.Int
	switch t := v.(type) {
	case int:
		if int64(t) >= -maxSafeInteger && int64(t) <= maxSafeInteger {
			return v, nil
		}
		wide = big.NewInt(int64(t))
	case int64:
		if t >= -maxSafeInteger && t <= maxSafeInteger {
			return v, nil
		}
		wide = big.NewInt(t)
	case uint:
		if uint64(t) <= maxSafeInteger {
			return v, nil
		}
		wide = new(big.Int).SetUint64(uint64(t))
	case uint64:
		if t <= maxSafeInteger {
			return v, nil
		}
		wide = new(big.Int).SetUint64(t)
	case uintptr:
		if uint64(t) <= maxSafeInteger {
			return v, nil
		}
		wide = new(big.Int).SetUint64(uint64(t))
	default:
		return v, nil
	}
	if c.ints == refuseWide {
		return nil, fmt.Errorf(
			"the binding returned the integer %s as a Go %T, which a JavaScript number cannot hold exactly: "+
				"a binding returns a 64-bit integer type as a *big.Int", wide, original)
	}
	return wide, nil
}

// jsonNumber converts a json.Number by its size: an integer written in
// plain digits inside ±(2^53−1) is an int64, a larger one of up to
// maxIntegerDigits digits a *big.Int, which also holds an integer beyond
// int64 such as ULInt's maximum, and anything else a float64. An integer
// written with a fraction or an exponent, such as 1.0 or 1e20, is a float64
// like any other. One no Go parser reads as a finite number, such as 1e999,
// stays its own text.
func jsonNumber(n json.Number) any {
	if i, err := n.Int64(); err == nil && i >= -maxSafeInteger && i <= maxSafeInteger {
		return i
	}
	if len(n) <= maxIntegerDigits+1 { // +1 for a sign
		if wide, ok := new(big.Int).SetString(n.String(), 10); ok {
			return wide
		}
	}
	if f, err := n.Float64(); err == nil {
		return f
	}
	return n.String()
}

// scriptValue hands a value the binding returned to the script, through
// bindingValue, so a read crosses the boundary by the same rules a message
// does: a json.Number is a number, a typed container is a plain copy, and the
// script never writes into the binding's own map or backing array. A value
// bindingValue refuses is thrown as a TypeError, which the script can catch.
func scriptValue(vm *goja.Runtime, v any) goja.Value {
	converted, err := bindingValue(v)
	if err != nil {
		panic(vm.NewTypeError("%s", err.Error()))
	}
	return vm.ToValue(converted)
}

// mapKey renders a map key of the given kind as an object key, or is nil
// for a kind that has no natural object key, so the map crosses as it is.
func mapKey(kind reflect.Kind) func(reflect.Value) string {
	switch kind {
	case reflect.String:
		return func(k reflect.Value) string { return k.String() }
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return func(k reflect.Value) string { return strconv.FormatInt(k.Int(), 10) }
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return func(k reflect.Value) string { return strconv.FormatUint(k.Uint(), 10) }
	default:
		return nil
	}
}

// wrapRunError keeps an interrupt recognizable as ctx's own error, by
// leaving the chain intact; every other error is a script fault for the
// engine to classify.
func wrapRunError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fmt.Errorf("script was stopped before it ended: %w", err)
	}
	return err
}

// namespace builds the object a script calls its machine through, under the
// binding's own word for itself (Namespace, and from nowhere else). Every
// entry is a goja native function — func(FunctionCall, *Runtime) Value —
// so the entry, not goja's reflective wrapper, owns what happens at the
// dispatch boundary. Endings are offered to the script only: a cleanup
// block returns the machine to idle and has nothing to end.
//
// The entries are the dispatch boundary of a cleanup block: every
// operation a block can ask for goes through one of them, so a failure
// that surfaces at one means the block did not hand the machine back,
// whatever line inside the operation produced it. Each entry records it
// (cleanupEvidence), whichever of three ways it arrives:
//
//   - The operation returns an error, such as a refused write or a wait
//     that ran out. The entry records it before throwing it to the script.
//   - A callback the script passed, such as the wait's predicate, throws.
//     goja unwinds the entry's Go frame by panic, so nothing returns. The
//     entry recovers the panic, records it and re-raises the same value,
//     so the script sees the same exception (recoverEvidence).
//   - An argument fails its conversion before the operation runs. The
//     entry converts its own arguments, so the failure is an error it
//     records and then throws as a TypeError with goja's wording
//     (argObject and the other arg functions).
//
// read is exempt while the block has time: it cannot change the machine,
// so a cleanup may probe, catch the refusal, and carry on. A read the
// block's budget cut off is evidence, because what the block meant to do
// after it did not happen. A read inside wait_until is not exempt, because
// that error surfaces at the wait's entry, not read's.
func (e *Engine[UnifiedAddress]) namespace(rs *runState, endings bool) map[string]any {
	ns := map[string]any{
		"read": func(call goja.FunctionCall, vm *goja.Runtime) goja.Value {
			// A read cannot change the machine, so its refusal, a bad
			// argument included, is not the cleanup's failure. A read the
			// block's budget cut off is: the block ran out of time, and
			// whatever it meant to do after the read did not happen, even if
			// it catches the error and ends before the interrupt lands.
			raw, convErr := argObject(call, 0)
			if convErr != nil {
				panic(vm.NewTypeError("%s", convErr.Error()))
			}
			v, err := e.readOp(rs, raw)
			if err != nil {
				if rs.ctx.Err() != nil {
					rs.cleanupEvidence("read", err)
				}
				panic(vm.NewGoError(err))
			}
			return scriptValue(vm, v)
		},
		"write": rs.entry("write", func(call goja.FunctionCall, _ *goja.Runtime) (goja.Value, error) {
			raw, err := argObject(call, 0)
			if err != nil {
				return nil, &argError{err}
			}
			// The value crosses to the binding as plain data only, a
			// copy (copyExport) whose refusal becomes a TypeError like
			// any other bad argument, before the machine is asked:
			// Export alone would hand the binding a live VM handle.
			value, err := copyExport(call.Argument(1).Export())
			if err != nil {
				return nil, &argError{err}
			}
			return goja.Undefined(), e.writeOp(rs, raw, value)
		}),
		"wait_until": rs.entry("wait_until", func(call goja.FunctionCall, vm *goja.Runtime) (goja.Value, error) {
			args, err := argWait(call, vm)
			if err != nil {
				return nil, &argError{err}
			}
			w, err := e.newWait(rs, args)
			if err != nil {
				return nil, err
			}
			v, err := e.pollUntil(rs, w)
			if err != nil {
				return nil, err
			}
			return scriptValue(vm, v), nil
		}),
	}
	if caller, ok := e.bind.(Caller[UnifiedAddress]); ok {
		ns["call_method"] = rs.entry("call_method", func(call goja.FunctionCall, vm *goja.Runtime) (goja.Value, error) {
			raw, convErr := argObject(call, 0)
			var inputs []any
			if convErr == nil {
				inputs, convErr = argInputs(call, 1)
			}
			if convErr != nil {
				return nil, &argError{convErr}
			}
			v, err := e.callOp(rs, caller, raw, inputs)
			if err != nil {
				return nil, err
			}
			return scriptValue(vm, v), nil
		})
	}
	if endings {
		ns["success"] = func(call goja.FunctionCall, vm *goja.Runtime) goja.Value {
			// The data leaves the engine in Result.Data. Export copies a
			// script-built object, but a container a read returned, alone or
			// nested in an object, is exported as the container itself, so
			// a script that catches the ending could still write to it.
			// Result.Data is a copy (copyExport) that nothing the script does
			// later reaches, of plain data only: copyExport refuses a Go
			// value, such as a Promise, by jsValue's rules.
			//
			// Data that does not encode -- an object that contains itself, a
			// NaN -- is refused here as a script mistake rather than handed
			// to a caller whose logging or encoding would choke on it. The
			// copy is what is checked, because the copy is what leaves.
			data, err := copyExport(call.Argument(0).Export())
			if err == nil {
				_, err = json.Marshal(data)
			}
			if err != nil {
				panic(vm.NewTypeError("success() was given data that cannot be encoded as JSON: %v", err))
			}
			if rs.finish(endSuccess, nil) {
				rs.data = data
			}
			panic(vm.NewGoError(errEnded))
		}
		ns["error_not_ready"] = func(_ goja.FunctionCall, vm *goja.Runtime) goja.Value {
			rs.finish(endNotReady, nil)
			panic(vm.NewGoError(errEnded))
		}
		ns["error_transient"] = func(call goja.FunctionCall, vm *goja.Runtime) goja.Value {
			rs.finish(endTransient, call.Argument(0).Export())
			panic(vm.NewGoError(errEnded))
		}
		ns["error_persistent"] = func(call goja.FunctionCall, vm *goja.Runtime) goja.Value {
			rs.finish(endPersistent, call.Argument(0).Export())
			panic(vm.NewGoError(errEnded))
		}
	}
	return ns
}

// entry wraps op as a dispatch entry (see namespace). run converts the
// arguments, returning a conversion failure as an *argError so it is thrown
// as a TypeError, and then runs the operation.
func (rs *runState) entry(
	op string, run func(goja.FunctionCall, *goja.Runtime) (goja.Value, error),
) func(goja.FunctionCall, *goja.Runtime) goja.Value {
	return func(call goja.FunctionCall, vm *goja.Runtime) (ret goja.Value) { //nolint:nonamedreturns // a deferred recover assigns to it; naming is the mechanism
		own := false
		defer rs.recoverEvidence(op, &own)
		v, err := run(call, vm)
		var conv *argError
		if errors.As(err, &conv) {
			rs.cleanupEvidence(op, conv.err)
			own = true
			panic(vm.NewTypeError("%s", conv.err.Error()))
		}
		rs.cleanupEvidence(op, err)
		if err != nil {
			own = true
			panic(vm.NewGoError(err))
		}
		return v
	}
}

// An argError is an argument that failed its conversion before the
// operation ran (entry).
type argError struct{ err error }

func (e *argError) Error() string { return e.err.Error() }

// recoverEvidence records a panic that unwinds through a dispatch entry as
// the cleanup's evidence, then re-raises the same value, so control flow
// does not change (see namespace). A callback the script passed into an
// operation, such as wait_until's predicate, that throws does not return
// through the entry: goja unwinds the Go frame by panic. An interrupt and a
// Go runtime fault pass through the same way, recorded and then raised
// untouched.
//
// own marks the throws the entry raised itself, whose evidence the entry
// already recorded, so a failure is recorded exactly once. entry defers
// recoverEvidence directly, because recover only sees a panic when
// the deferred function calls it itself.
func (rs *runState) recoverEvidence(op string, own *bool) {
	x := recover()
	if x == nil {
		return
	}
	if !*own {
		rs.cleanupEvidence(op, panicAsError(x))
	}
	panic(x) // the same value unwinds on, so control flow does not change
}

// panicAsError turns a recovered panic into the error the boundary
// records. A JavaScript throw arrives as goja's own *Exception (Error()
// renders the script's message); an interrupt or a Go runtime fault is an
// error already. The wrapper is a record of what unwound, never a
// replacement for it: the original value is re-raised untouched.
func panicAsError(x any) error {
	switch x1 := x.(type) {
	case *goja.Exception:
		return fmt.Errorf("the callback threw: %w", x1)
	case error:
		return x1
	default:
		return fmt.Errorf("the operation panicked: %v", x1)
	}
}

// argObject converts argument i of a call into the address object a script
// passes whole, a copy (copyExport) of plain data only: Export alone would
// hand the binding the map the script built, which holds a live *goja.Promise
// it could still settle or a function it could still call in an extra field.
// The entry converts its own arguments rather than leaving it to goja's
// reflective wrapper, which raises its TypeError before the entry's body
// runs, where the entry cannot record it. The message keeps the wording of
// goja's reflective conversion. A missing or null argument converts to a
// nil address, so ParseAddress owns that refusal.
func argObject(call goja.FunctionCall, i int) (map[string]any, error) {
	v := call.Argument(i)
	if v == goja.Undefined() || v == goja.Null() {
		return nil, nil
	}
	m, ok := v.Export().(map[string]any)
	if !ok {
		return nil, fmt.Errorf(
			"could not convert function call parameter %d: could not convert %v to map[string]interface {}", i, v)
	}
	copied, err := copyExport(m)
	if err != nil {
		return nil, err
	}
	return copied.(map[string]any), nil
}

// argOptions converts wait_until's options object, which the engine reads
// itself rather than handing to the binding: onTimeout may be a function,
// whose JavaScript kind the refusal names (describeOption), so the object
// crosses uncopied, by argObject's wording and nil rule.
func argOptions(call goja.FunctionCall, i int) (map[string]any, error) {
	v := call.Argument(i)
	if v == goja.Undefined() || v == goja.Null() {
		return nil, nil
	}
	m, ok := v.Export().(map[string]any)
	if !ok {
		return nil, fmt.Errorf(
			"could not convert function call parameter %d: could not convert %v to map[string]interface {}", i, v)
	}
	return m, nil
}

// argInputs converts call_method's second argument into the method's input
// array, a copy by copyExport's rules so no live VM handle crosses into the
// binding; see argObject for why the entry owns the conversion.
func argInputs(call goja.FunctionCall, i int) ([]any, error) {
	v := call.Argument(i)
	if v == goja.Undefined() || v == goja.Null() {
		return nil, nil
	}
	s, ok := v.Export().([]any)
	if !ok {
		return nil, fmt.Errorf(
			"could not convert function call parameter %d: could not convert %v to []interface {}", i, v)
	}
	copied, err := copyExport(s)
	if err != nil {
		return nil, err
	}
	return copied.([]any), nil
}

// argNumber converts a call's numeric argument; see argObject for why the
// entry owns the conversion. A JS number exports as int64 or float64,
// whichever it fits, and both convert. A missing or null argument is 0, so
// a caller that must refuse one, as wait_until refuses a missing timeout,
// tells it apart before calling.
func argNumber(call goja.FunctionCall, i int) (float64, error) {
	v := call.Argument(i)
	if v == goja.Undefined() || v == goja.Null() {
		return 0, nil
	}
	if n, ok := number(v.Export()); ok {
		return n, nil
	}
	// Like goja's reflective conversion, accept what ToFloat accepts,
	// such as a numeric string or a boolean. A timeout read out of a
	// message often arrives as a string.
	if f := v.ToFloat(); !math.IsNaN(f) {
		return f, nil
	}
	return 0, fmt.Errorf(
		"could not convert function call parameter %d: could not convert %v to float64", i, v)
}

// optNumber converts a numeric option the way argNumber converts a numeric
// argument: a JS number in whichever Go type carried it, and otherwise what
// ToFloat makes of it, so a numeric string is accepted. Anything that is no
// number comes back as NaN, for the caller to refuse with its own message.
func optNumber(vm *goja.Runtime, v any) float64 {
	if n, ok := number(v); ok {
		return n
	}
	return vm.ToValue(v).ToFloat()
}

// argWait converts wait_until's four arguments; see argObject for why the
// entry owns the conversion. The first argument that fails its conversion
// is the error. The timeout is required: a call that gives none, or gives
// undefined or null, leaves it nil for newWait to refuse, because
// argNumber would read it as 0, a timeout no wait can read with.
func argWait(call goja.FunctionCall, vm *goja.Runtime) (waitArgs, error) {
	var a waitArgs
	var err error
	if a.raw, err = argObject(call, 0); err != nil {
		return a, err
	}
	if a.pred, err = argPredicate(vm, call.Argument(1)); err != nil {
		return a, err
	}
	if v := call.Argument(2); v != goja.Undefined() && v != goja.Null() {
		var ms float64
		if ms, err = argNumber(call, 2); err != nil {
			return a, err
		}
		a.timeoutMs = &ms
	}
	if a.opts, err = argOptions(call, 3); err != nil {
		return a, err
	}
	if v, ok := a.opts["pollMs"]; ok && v != nil {
		ms := optNumber(vm, v)
		a.pollMs = &ms
	}
	return a, nil
}

// argPredicate converts wait_until's second argument into the Go callback
// the wait polls with; see argObject for why the entry owns the conversion.
// A missing or null predicate stays nil, so waitUntil's own error names
// that wrong script; a predicate that is not a function fails the
// conversion like any other argument. The callback reads the result with
// ToBoolean, so a truthy non-boolean satisfies the wait as JavaScript says
// it should, and a throw unwinds the Go frame as a panic, for the entry to
// record (recoverEvidence).
func argPredicate(vm *goja.Runtime, v goja.Value) (func(any) bool, error) {
	if v == goja.Undefined() || v == goja.Null() {
		return nil, nil
	}
	fn, ok := goja.AssertFunction(v)
	if !ok {
		return nil, fmt.Errorf(
			"could not convert function call parameter 1: could not convert %v to func(interface {}) bool", v)
	}
	return func(arg any) bool {
		res, err := fn(goja.Undefined(), scriptValue(vm, arg))
		if err != nil {
			panic(err) // the callback's throw unwinds the entry's frame
		}
		// A truthy non-boolean, such as v.length, 1 or "ok", satisfies the
		// wait. A Go type assertion would read every one of them as false.
		return res.ToBoolean()
	}, nil
}

// live is checked before every request to the binding. After the run has
// ended it refuses with errEnded: the ending functions abort the script by
// throwing errEnded, and a throw is catchable, so the operations refuse
// too. Once the run's clock has run out it refuses with the context's
// error.
func (rs *runState) live() error {
	if rs.end != endNone {
		return errEnded
	}
	return rs.ctx.Err()
}

// address is the first step of every operation that reaches the binding.
// It refuses when the run is no longer live, and otherwise parses the
// script's address, and records a refused parse like any operation's
// fault, so what a binding marks is what Run reports.
func (e *Engine[UnifiedAddress]) address(rs *runState, raw map[string]any) (UnifiedAddress, error) {
	var none UnifiedAddress
	if err := rs.live(); err != nil {
		return none, err
	}
	addr, err := guardBinding("parse", func() (UnifiedAddress, error) {
		return e.bind.ParseAddress(raw)
	})
	if err != nil {
		return none, rs.fail("parse address", err)
	}
	return addr, nil
}

// readWithin is one read of a wait, of the address the wait parsed once
// (newWait), bounded by the wait's own end rather than the run's deadline.
// It reports whether the read was cut off by that bound while the run
// still had time, which is a wait running out rather than a machine fault --
// and so is NOT recorded as one. A reply that arrives at or after the bound
// is cut off too, even with a value: a binding that does not stop at its
// context must not let a late answer confirm the wait.
func (e *Engine[UnifiedAddress]) readWithin(
	rs *runState, addr UnifiedAddress, bound time.Time,
) (value any, cutOff bool, err error) { //nolint:nonamedreturns // three results, and the middle one is the question
	// A run that ended since the last poll reports its own end.
	if err = rs.live(); err != nil {
		return nil, false, err
	}
	// A wait whose end has already passed is over without a read: a read
	// sent now could not count. A timeout that converts to nothing is
	// refused before the wait starts (waitTimeout), so what reaches here
	// is a wait whose end passed between its start and this read.
	if !pollNow().Before(bound) {
		return nil, true, nil
	}
	ctx, cancel := context.WithDeadline(context.WithValue(rs.ctx, waitKey{}, true), bound)
	defer cancel()
	resp, err := guardBinding("wait_until read", func() (ReadResponse, error) {
		return e.bind.Read(ctx, addr)
	})
	// The wait's own bound passed during the read and the run's did not.
	// While the run's context is live, the child ends only at the bound.
	late := rs.ctx.Err() == nil && (ctx.Err() != nil || !pollNow().Before(bound))
	if err != nil {
		// The machine did not answer in the time the wait had, which is
		// exactly what a wait running out means. Recording it as a binding
		// fault would make the run persistent for a machine that was merely
		// slow. Only the bound's own error says that: any other error is
		// the binding's fault however late it came, and a wait told
		// onTimeout persistent must not turn a transient fault into a
		// persistent timeout. A refusal the binding marked persistent is a
		// fault too: repeating will not fix it.
		if late && errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrPersistent) {
			return nil, true, err
		}
		return nil, false, rs.fail("read "+e.describe(addr), err)
	}
	if late {
		return nil, true, nil
	}
	return resp.Value, false, nil
}

// describe renders an address for an error message, in the binding's own
// notation, guarded like every call into the binding during a run: a Describe that
// panics is as much a UMH bug as a Read that does.
func (e *Engine[UnifiedAddress]) describe(addr UnifiedAddress) string {
	return guardBindingValue("describe", func() string { return e.bind.Describe(addr) })
}

// readOp runs one read and records the fault if it failed.
func (e *Engine[UnifiedAddress]) readOp(rs *runState, raw map[string]any) (any, error) {
	addr, err := e.address(rs, raw)
	if err != nil {
		return nil, err
	}
	resp, err := guardBinding("read", func() (ReadResponse, error) {
		return e.bind.Read(rs.ctx, addr)
	})
	if err != nil {
		return nil, rs.fail("read "+e.describe(addr), err)
	}
	return resp.Value, nil
}

// writeOp sends one value, attempted once. A failure is recorded like any
// operation's, for the script's outcome; inside a cleanup block the
// dispatch boundary records what a refused write means (cleanupEvidence):
// a refused write leaves the machine's state unknown, which a cleanup
// block must not be able to catch its way around.
func (e *Engine[UnifiedAddress]) writeOp(rs *runState, raw map[string]any, value any) error {
	addr, err := e.address(rs, raw)
	if err != nil {
		return err
	}
	if err := guardBindingErr("write", func() error {
		return e.bind.Write(rs.ctx, addr, value)
	}); err != nil {
		return rs.fail("write "+e.describe(addr), err)
	}
	return nil
}

// callOp invokes a callable address; a protocol without methods never reaches
// here, because the engine offers call_method only when the binding can call.
// A failure is recorded like any operation's, for the script's outcome; inside
// a cleanup block the dispatch boundary records what a refused call means
// (cleanupEvidence): a refused call leaves the machine's state unknown, like
// a write's.
func (e *Engine[UnifiedAddress]) callOp(
	rs *runState, caller Caller[UnifiedAddress], raw map[string]any, inputs []any,
) (any, error) {
	addr, err := e.address(rs, raw)
	if err != nil {
		return nil, err
	}
	resp, err := guardBinding("call", func() (CallResponse, error) {
		return caller.Call(rs.ctx, addr, inputs)
	})
	if err != nil {
		return nil, rs.fail("call "+e.describe(addr), err)
	}
	return resp.Outputs, nil
}
