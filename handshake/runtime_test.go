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
	"math"
	"math/big"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// The script's own variables are reset for every run. A script's globals
// must not reach the next message: a handshake has no memory between
// messages.
func TestRun_CarriesNothingBetweenRuns(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			if (typeof globalThis.x === "undefined") {
				globalThis.x = 1;
				return opcua.error_transient("first run");
			}
			return opcua.success({carried: globalThis.x});
		`
	})

	// The first run leaves a global behind; the second run must not see it.
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("first run: outcome %v, err %v", res.Outcome, res.Err)
	}
	res = engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("a global reached the next message: outcome %v, data %v", res.Outcome, res.Data)
	}
}

// The value a binding returns reaches the script unchanged. The
// binding decides what counts as a value and what counts as an error.
func TestRead_PassesTheBindingsValueThroughUnchanged(t *testing.T) {
	values := map[string]any{
		"flag":  true,
		"count": int64(-5),
		"name":  "keep me",
		"ratio": 1.5,
	}
	for addr, want := range values {
		t.Run(fmt.Sprintf("%T", want), func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{addr: want}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = fmt.Sprintf(`
					const v = opcua.read({nodeId: %q});
					if (v !== %s) { return opcua.error_persistent("changed: " + v); }
					return opcua.success({saw: v});
				`, addr, jsLiteral(want))
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Delivered {
				t.Fatalf("value did not pass through unchanged: outcome %v, err %v",
					res.Outcome, res.Err)
			}
		})
	}
}

// jsLiteral renders a Go value the way the script wrote it.
func jsLiteral(v any) string {
	switch v := v.(type) {
	case bool:
		return fmt.Sprintf("%v", v)
	case int64:
		return fmt.Sprintf("%d", v)
	case float64:
		return fmt.Sprintf("%v", v)
	case string:
		return fmt.Sprintf("%q", v)
	}
	return "undefined"
}

// The engine offers call_method only when the binding implements Caller, and
// a callable address carries its object and its method in one object the
// script passes whole.
func TestRun_OffersCallMethodOnlyWhenTheBindingCanCall(t *testing.T) {
	t.Run("offered when the binding can call", func(t *testing.T) {
		b := &fakeCaller{fakeBinding: fakeBinding{}, outputs: []any{int64(7)}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				const out = opcua.call_method({nodeId: "ns=2;s=Method", objectId: "ns=2;s=Object"}, [1, 2]);
				if (out[0] !== 7) { return opcua.error_persistent("wrong outputs: " + out); }
				return opcua.success({called: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Delivered {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		if n := b.count("call ns=2;s=Method([1 2])"); n != 1 {
			t.Fatalf("method called %d times, want 1", n)
		}
	})

	t.Run("absent when the binding cannot", func(t *testing.T) {
		b := &fakeBinding{}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `return opcua.success({});`
		})
		// Assert the absence, not an outcome: a wrong script and a method
		// that always refuses look alike from the result.
		ns := engine.namespace(&runState{}, true)
		if _, offered := ns["call_method"]; offered {
			t.Fatalf("call_method was offered to a binding that cannot call")
		}
		for _, want := range []string{"read", "write", "wait_until", "success", "error_not_ready", "error_transient", "error_persistent"} {
			if _, ok := ns[want]; !ok {
				t.Fatalf("%s missing from the namespace", want)
			}
		}
	})
}

// A script fault a user reads must be the fault they wrote, not a
// placeholder. This test throws a real exception through the real runtime
// and demands its own text back in Result.Err.
func TestRun_AScriptFaultReachesTheResultUnmangled(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `throw new Error("distinctive script fault 9001");`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "distinctive script fault 9001") {
		t.Fatalf("the script's own text did not reach Result.Err: %v", res.Err)
	}
}

// The runtime must stop a running script when its context is done. The
// engine tests reach the runtime only indirectly; this drives it directly.
func TestRuntime_TheRealRuntimeStopsWhenItsContextIsDone(t *testing.T) {
	program, _, err := compile("spin", `for (;;) {}`)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	runErr := runProgram(ctx, program, nil)
	if runErr == nil || !errors.Is(runErr, context.DeadlineExceeded) {
		t.Fatalf("a run under an expired context must stop with ctx's own error, got %v", runErr)
	}
	if wall := time.Since(start); wall > 2*time.Second {
		t.Fatalf("the runtime did not stop when ctx was done: %v", wall)
	}
}

// A json.Number that is a number to neither Go parser — 1e999 overflows
// Float64 and is not integer syntax for Int64, and encoding/json with
// UseNumber preserves such a literal from the wire — crosses to the script
// as its own text rather than as a broken number. The script's author sees
// exactly what the message carried.
func TestRun_AJSONNumberThatIsNoNumberCrossesAsItsOwnText(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			if (typeof msg.x !== "string" || msg.x !== "1e999") {
				return opcua.error_persistent("msg.x is a " + typeof msg.x + ": " + msg.x);
			}
			return opcua.success({saw: msg.x});
		`
	})

	res := engine.Run(t.Context(), map[string]any{"x": json.Number("1e999")})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: an unparsable json.Number must cross as its text", res.Outcome, res.Err)
	}
	d, ok := res.Data.(map[string]any)
	if !ok || d["saw"] != "1e999" {
		t.Fatalf("Data is %#v, want the number's own text", res.Data)
	}
}

// read's entry converts its own argument, so a bad address argument is a
// TypeError with the wording of goja's reflective conversion, and the
// machine is never asked for anything.
func TestRead_ANonObjectAddressIsATypeErrorTheScriptCanCatch(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			try {
				opcua.read(7);
			} catch (e) {
				return opcua.success({caught: String(e), typeError: e instanceof TypeError});
			}
			return opcua.error_transient("not caught");
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: the TypeError must be catchable", res.Outcome, res.Err)
	}
	d, ok := res.Data.(map[string]any)
	if !ok || !strings.Contains(fmt.Sprint(d["caught"]), "could not convert function call parameter 0") {
		t.Fatalf("the conversion failure must keep goja's own wording, got %v", d["caught"])
	}
	if d["typeError"] != true {
		t.Fatalf("the conversion failure must be a TypeError, got %v", d["caught"])
	}
	if ops := b.snapshot(); len(ops) != 0 {
		t.Fatalf("the machine was asked for something (ops: %v)", ops)
	}
}

// A refused parse is the run's own fault: what a binding marks is what Run
// reports, and the fault wraps the binding's error so errors.Is still works.
func TestRead_AnAddressThatDoesNotParseIsTheRunsOwnFault(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.read({});` // no nodeId: ParseAddress refuses, marked persistent
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a parse refusal the binding marked persistent is persistent", res.Outcome, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "parse address failed") {
		t.Fatalf("Err must name the refused parse, got %v", res.Err)
	}
	if !errors.Is(res.Err, ErrPersistent) {
		t.Fatalf("Err must wrap the binding's marked error, got %v", res.Err)
	}
}

// wait_until's predicate argument has the same rule as every other argument:
// a value that is not a function is a conversion failure with the wording of
// goja's reflective conversion, not the missing-predicate error. Both are a
// wrong script.
func TestWaitUntil_APredicateThatIsNotAFunctionIsATypeError(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			try {
				opcua.wait_until({nodeId: "Loaded"}, 5, 10);
			} catch (e) {
				return opcua.success({caught: String(e), typeError: e instanceof TypeError});
			}
			return opcua.error_transient("not caught");
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: the TypeError must be catchable", res.Outcome, res.Err)
	}
	d, ok := res.Data.(map[string]any)
	if !ok || !strings.Contains(fmt.Sprint(d["caught"]), "could not convert function call parameter 1") {
		t.Fatalf("the conversion failure must keep goja's own wording, got %v", d["caught"])
	}
	if d["typeError"] != true {
		t.Fatalf("the conversion failure must be a TypeError, got %v", d["caught"])
	}
	if ops := b.snapshot(); len(ops) != 0 {
		t.Fatalf("the machine was asked for something (ops: %v)", ops)
	}
}

// call_method's entry converts its own arguments, so a bad argument is
// evidence at the dispatch boundary: a cleanup block that catches the throw
// has still not handed the machine back. The machine is never asked.
func TestCallMethod_ANonObjectArgumentIsEvidenceTheBoundaryRecords(t *testing.T) {
	caller := &fakeCaller{fakeBinding: fakeBinding{values: map[string]any{}}}
	engine := newTestEngine(t, caller, func(c *Config) {
		c.Script = `return opcua.error_transient("machine busy");`
		c.OnError = `try { opcua.call_method(42, []); } catch (err) { }`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a swallowed conversion failure still means the machine was not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil {
		t.Fatalf("the boundary's evidence is not reported in CleanupErr")
	}
	if !strings.Contains(res.CleanupErr.Error(), "call_method") ||
		!strings.Contains(res.CleanupErr.Error(), "could not convert") {
		t.Fatalf("the cleanup failure must name call_method and the conversion, got %v", res.CleanupErr)
	}
	if ops := caller.snapshot(); len(ops) != 0 {
		t.Fatalf("the machine was asked for something (ops: %v)", ops)
	}
}

// call_method's inputs argument may be omitted: a method with no inputs is
// called with none, not refused: a missing argument converts to nil, and
// refusing it is the binding's Call's decision, not the entry's.
func TestCallMethod_AnOmittedInputsArgumentMeansNoInputs(t *testing.T) {
	caller := &fakeCaller{fakeBinding: fakeBinding{values: map[string]any{}}, outputs: []any{int64(1)}}
	engine := newTestEngine(t, caller, func(c *Config) {
		c.Script = `
			const out = opcua.call_method({nodeId: "Reset"});
			if (out[0] !== 1) { return opcua.error_persistent("wrong outputs: " + out); }
			return opcua.success({called: true});
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: a method with no inputs must be callable", res.Outcome, res.Err)
	}
	if n := caller.count("call Reset([])"); n != 1 {
		t.Fatalf("the method was called %d times, want 1 (ops: %v)", n, caller.snapshot())
	}
	if caller.lastCall != nil {
		t.Fatalf("the binding received inputs %v, want none", caller.lastCall)
	}
	// nil, not an empty slice: the omitted argument converts to nil
	// (argInputs), and the binding sees that, not a substitute.
	if !caller.lastNil {
		t.Fatalf("the binding received an empty inputs slice, want nil for an omitted argument")
	}
}

// The other half of the inputs conversion: an argument that is present but
// not an array is a conversion failure, and in a cleanup block it is the
// boundary's evidence: caught or not, the block did not finish.
func TestCallMethod_ANonArrayInputsArgumentIsEvidenceTheBoundaryRecords(t *testing.T) {
	caller := &fakeCaller{fakeBinding: fakeBinding{values: map[string]any{}}}
	engine := newTestEngine(t, caller, func(c *Config) {
		c.Script = `return opcua.error_transient("machine busy");`
		c.OnError = `try { opcua.call_method({nodeId: "Reset"}, 5); } catch (err) { }`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a swallowed conversion failure still means the machine was not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil ||
		!strings.Contains(res.CleanupErr.Error(), "could not convert function call parameter 1") {
		t.Fatalf("the cleanup failure must name the conversion, got %v", res.CleanupErr)
	}
	if ops := caller.snapshot(); len(ops) != 0 {
		t.Fatalf("the machine was asked for something (ops: %v)", ops)
	}
}

// A script can hold live JavaScript objects -- a function, a Promise, a
// Proxy, an ArrayBuffer -- but none of them is data a binding can take: each
// holds a live handle into the VM, such as a promise the script can still
// settle and a proxy whose traps it can still call. write and call_method
// copy what the script passes like success does (copyExport), so the refusal
// is a TypeError like any other bad argument, the machine is never asked,
// and nesting the value inside an object or an array does not hide it.
func TestWriteAndCallMethod_ALiveJavaScriptObjectIsRefusedBeforeTheMachineIsAsked(t *testing.T) {
	for _, tc := range []struct{ name, value string }{
		{"a function", `function () {}`},
		{"a Promise", `new Promise(() => {})`},
		{"a Proxy", `new Proxy({}, {})`},
		{"an ArrayBuffer", `new ArrayBuffer(8)`},
	} {
		for _, call := range []struct{ name, op string }{
			{"written", `opcua.write({nodeId: "Set"}, %[1]s)`},
			{"written in an object", `opcua.write({nodeId: "Set"}, {v: %[1]s})`},
			{"written in an array", `opcua.write({nodeId: "Set"}, [%[1]s])`},
			{"a call input", `opcua.call_method({nodeId: "Method"}, [%[1]s])`},
			{"a call input in an object", `opcua.call_method({nodeId: "Method"}, [{v: %[1]s}])`},
		} {
			t.Run(tc.name+" "+call.name, func(t *testing.T) {
				caller := &fakeCaller{fakeBinding: fakeBinding{}, outputs: []any{}}
				engine := newTestEngine(t, caller, func(c *Config) {
					c.Script = fmt.Sprintf(`
						try {
							%[2]s;
							return opcua.error_transient("the value was not refused");
						} catch (e) {
							return opcua.success({typeError: e instanceof TypeError, text: String(e)});
						}
					`, tc.value, fmt.Sprintf(call.op, tc.value))
				})

				res := engine.Run(t.Context(), map[string]any{})
				if res.Outcome != Delivered {
					t.Fatalf("outcome %v, err %v: the refusal must be catchable", res.Outcome, res.Err)
				}
				d, ok := res.Data.(map[string]any)
				if !ok || d["typeError"] != true {
					t.Fatalf("the refusal must be a TypeError, got %v", d["text"])
				}
				if !strings.Contains(fmt.Sprint(d["text"]), "cannot cross") {
					t.Fatalf("the refusal must say the value cannot cross, got %v", d["text"])
				}
				if ops := caller.snapshot(); len(ops) != 0 {
					t.Fatalf("the machine was asked for something (ops: %v)", ops)
				}
			})
		}
	}
}

// In a cleanup block the refusal is the boundary's evidence like any other
// bad argument: caught or not, the block did not hand the machine back, so
// the run is persistent and CleanupErr names the operation.
func TestWriteAndCallMethod_ALiveValueInACleanupBlockIsEvidenceTheBoundaryRecords(t *testing.T) {
	for _, tc := range []struct{ name, op string }{
		{"write", `opcua.write({nodeId: "Set"}, function () {});`},
		{"call_method", `opcua.call_method({nodeId: "Method"}, [new Promise(() => {})]);`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			caller := &fakeCaller{fakeBinding: fakeBinding{}, outputs: []any{}}
			engine := newTestEngine(t, caller, func(c *Config) {
				c.Script = `return opcua.error_transient("machine busy");`
				c.OnError = fmt.Sprintf("try { %s } catch (err) { }", tc.op)
			})

			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Persistent {
				t.Fatalf("outcome %v, err %v: a swallowed refusal still means the machine was not handed back",
					res.Outcome, res.Err)
			}
			if res.CleanupErr == nil ||
				!strings.Contains(res.CleanupErr.Error(), tc.name) ||
				!strings.Contains(res.CleanupErr.Error(), "cannot cross") {
				t.Fatalf("the cleanup failure must name %s and the refusal, got %v", tc.name, res.CleanupErr)
			}
			if ops := caller.snapshot(); len(ops) != 0 {
				t.Fatalf("the machine was asked for something (ops: %v)", ops)
			}
		})
	}
}

// The address crosses to the binding as plain data only, like the value: an
// extra field that holds a live function or Promise is a TypeError the script
// can catch, thrown before the address is parsed or the machine asked, so the
// binding records nothing.
func TestWriteAndRead_ALiveValueInTheAddressIsATypeErrorBeforeTheBinding(t *testing.T) {
	for _, tc := range []struct{ name, extra string }{
		{"a function", `{f: function () {}}`},
		{"a Promise", `{p: new Promise(() => {})}`},
	} {
		for _, call := range []struct{ name, op string }{
			{"write", `opcua.write({nodeId: "Set", extra: %s}, 1)`},
			{"read", `opcua.read({nodeId: "Set", extra: %s})`},
		} {
			t.Run(tc.name+" "+call.name, func(t *testing.T) {
				b := &fakeBinding{values: map[string]any{}}
				engine := newTestEngine(t, b, func(c *Config) {
					c.Script = fmt.Sprintf(`
						try {
							%s;
							return opcua.error_transient("the address was not refused");
						} catch (e) {
							return opcua.success({typeError: e instanceof TypeError, text: String(e)});
						}
					`, fmt.Sprintf(call.op, tc.extra))
				})

				res := engine.Run(t.Context(), map[string]any{})
				if res.Outcome != Delivered {
					t.Fatalf("outcome %v, err %v: the refusal must be catchable", res.Outcome, res.Err)
				}
				d, ok := res.Data.(map[string]any)
				if !ok || d["typeError"] != true {
					t.Fatalf("the refusal must be a TypeError, got %v", d["text"])
				}
				if !strings.Contains(fmt.Sprint(d["text"]), "cannot cross") {
					t.Fatalf("the refusal must say the value cannot cross, got %v", d["text"])
				}
				if ops := b.snapshot(); len(ops) != 0 {
					t.Fatalf("the machine was asked for something (ops: %v)", ops)
				}
				if len(b.parses) != 0 {
					t.Fatalf("the binding parsed an address (parses: %v)", b.parses)
				}
			})
		}
	}
}

// An address with extra plain fields is still an address: the copy copies
// the whole object, and the binding parses it with every field the script
// gave.
func TestWrite_AnAddressWithExtraPlainFieldsStillParses(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			opcua.write({nodeId: "Set", extra: {n: 1, s: "x", list: [2, 3]}}, 1);
			return opcua.success({});
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: the write must reach the machine", res.Outcome, res.Err)
	}
	if ops := b.snapshot(); !slices.Equal(ops, []string{"write Set=1"}) {
		t.Fatalf("the machine was sent %v", ops)
	}
}

// The plain data the script passes still reaches the binding: a string, a
// bool, a number, a BigInt, an object and an array cross in write and in
// call_method's inputs as the plain Go types of the copy, and a value goja
// exports as plain data keeps its export shape -- a Symbol its description
// string, a Map its [key, value] pairs, a RegExp an empty map, an invalid
// Date nil -- as Write's doc lists. bigint_test.go pins a 64-bit integer's
// exactness.
func TestWriteAndCallMethod_PlainDataStillReachesTheBinding(t *testing.T) {
	caller := &fakeCaller{fakeBinding: fakeBinding{}, outputs: []any{}}
	engine := newTestEngine(t, caller, func(c *Config) {
		c.Script = `
			opcua.write({nodeId: "Str"}, "text");
			opcua.write({nodeId: "Bool"}, true);
			opcua.write({nodeId: "Int"}, 7);
			opcua.write({nodeId: "Float"}, 1.5);
			opcua.write({nodeId: "Big"}, 9007199254740993n);
			opcua.write({nodeId: "Obj"}, {a: 1, list: [2, "x"]});
			opcua.write({nodeId: "Arr"}, [1, "two", {k: 3.5}]);
			opcua.write({nodeId: "Sym"}, Symbol("desc"));
			opcua.write({nodeId: "Map"}, new Map([["a", 1], [2, "b"]]));
			opcua.write({nodeId: "Rx"}, /ab+c/g);
			opcua.write({nodeId: "BadDate"}, new Date("no"));
			opcua.call_method({nodeId: "Method"}, ["text", true, 7, 1.5, 9007199254740993n, {a: 1, list: [2, "x"]}, [1, "two", {k: 3.5}], Symbol("desc"), new Map([["a", 1], [2, "b"]]), /ab+c/g, new Date("no")]);
			return opcua.success({});
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	ops := caller.snapshot()
	want := []string{
		"write Str=text",
		"write Bool=true",
		"write Int=7",
		"write Float=1.5",
		"write Big=9007199254740993",
		"write Obj=map[a:1 list:[2 x]]",
		"write Arr=[1 two map[k:3.5]]",
		"write Sym=desc",
		"write Map=[[a 1] [2 b]]",
		"write Rx=map[]",
		"write BadDate=<nil>",
		"call Method([text true 7 1.5 9007199254740993 map[a:1 list:[2 x]] [1 two map[k:3.5]] desc [[a 1] [2 b]] map[] <nil>])",
	}
	if !slices.Equal(ops, want) {
		t.Fatalf("the machine was sent %v, want %v", ops, want)
	}
	// The inputs kept their exact Go types through the copy.
	caller.mu.Lock()
	in := caller.lastCall
	caller.mu.Unlock()
	mapPairs := []any{[]any{"a", int64(1)}, []any{int64(2), "b"}}
	wantInputs := []any{
		"text", true, int64(7), float64(1.5), bigInt(t, twoTo53Plus1),
		map[string]any{"a": int64(1), "list": []any{int64(2), "x"}},
		[]any{int64(1), "two", map[string]any{"k": float64(3.5)}},
		"desc", mapPairs,
		map[string]any{},
		nil,
	}
	if !reflect.DeepEqual(in, wantInputs) {
		t.Fatalf("the method was given %#v, want %#v", in, wantInputs)
	}
}

// A call_method under a transaction that has already been decided is
// refused before the machine is asked: the first ending decided the
// transaction, and nothing may extend it.
func TestCallMethod_ACallUnderAnEndedTransactionIsRefused(t *testing.T) {
	caller := &fakeCaller{fakeBinding: fakeBinding{values: map[string]any{}}, outputs: []any{}}
	engine := newTestEngine(t, caller, func(c *Config) {
		c.Script = `
			try { return opcua.success({done: true}); } catch (e) { }
			try { opcua.call_method({nodeId: "Reset"}); } catch (e) { }
			return opcua.error_transient("unreachable in practice");
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: the first ending wins", res.Outcome, res.Err)
	}
	d, ok := res.Data.(map[string]any)
	if !ok || d["done"] != true {
		t.Fatalf("Data is %#v, want the first ending's object", res.Data)
	}
	if n := caller.count("call Reset([])"); n != 0 {
		t.Fatalf("the machine was called under a transaction that had already ended (ops: %v)", caller.snapshot())
	}
}

// A panic from Go code the script called -- here a global bound straight
// into the runtime, in the engine the plumbing a native entry runs -- is
// recovered as an engine bug, with the stack for the log, and the
// watcher that interrupts the VM on ctx must still stop. Under a ctx that
// is never done, as an unbudgeted cleanup's is, a skipped stop leaks one
// goroutine per run.
func TestRuntime_APanicFromScriptSideGoCodeDoesNotLeakTheWatcher(t *testing.T) {
	program, _, err := compile("script", `boom();`)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	globals := map[string]any{"boom": func() { panic("script-side Go code blew up") }}

	before := runtime.NumGoroutine()
	for range 20 {
		runErr := runProgram(context.Background(), program, globals)
		var sp *ScriptPanicError
		if !errors.As(runErr, &sp) {
			t.Fatalf("the panic must come back as the script's, got %v", runErr)
		}
		if !strings.HasPrefix(sp.Error(), "the engine panicked while running the script: script-side Go code blew up") {
			t.Fatalf("Err must say the engine panicked while running the script, got %q", sp.Error())
		}
		if !strings.Contains(string(sp.Stack), "TestRuntime_APanicFromScriptSideGoCodeDoesNotLeakTheWatcher") {
			t.Fatalf("the stack must show where the panic was raised, got:\n%s", sp.Stack)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines before 20 panicking runs, %d after: the watcher leaked",
				before, runtime.NumGoroutine())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Typed Go containers in a message cross as plain JavaScript arrays and
// objects, as a decoded JSON message would, nested ones included, and they
// are copies: a script that writes to msg does not write to the caller's map
// or slice.
func TestRun_TypedContainersInTheMessageCrossAsPlainCopies(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			if (!Array.isArray(msg.ints) || !Array.isArray(msg.nested.y) || !Array.isArray(msg.fixed)) {
				return opcua.error_persistent("a typed slice is not an array");
			}
			const seen = JSON.stringify([msg.ints, msg.counts, msg.nested, msg.fixed, msg.byID, msg.none]);
			msg.ints[0] = 99;
			msg.counts.x = 99;
			msg.nested.y[0] = 99;
			return opcua.success({seen: seen, sum: msg.ints.reduce((a, v) => a + v, 0)});
		`
	})

	ints := []int{1, 2}
	counts := map[string]int{"x": 1}
	nested := map[string][]float64{"y": {1.5}}
	res := engine.Run(t.Context(), map[string]any{
		"ints":   ints,
		"counts": counts,
		"nested": nested,
		"fixed":  [2]string{"p", "q"},
		"byID":   map[int]bool{7: true},
		"none":   []int(nil),
	})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	d, ok := res.Data.(map[string]any)
	if !ok {
		t.Fatalf("Data is %#v", res.Data)
	}
	if want := `[[1,2],{"x":1},{"y":[1.5]},["p","q"],{"7":true},[]]`; d["seen"] != want {
		t.Errorf("the script saw %v, want %v", d["seen"], want)
	}
	if d["sum"] != int64(101) {
		t.Errorf("the script's own copy did not take its write: sum %#v", d["sum"])
	}
	if ints[0] != 1 || counts["x"] != 1 || nested["y"][0] != 1.5 {
		t.Fatalf("the script wrote to the caller's message: %v %v %v", ints, counts, nested)
	}
}

// A Go float that is not finite crosses as the JavaScript number it is, so a
// script can test it with Number.isFinite. A json.Number too large for any
// float is covered by TestRun_AJSONNumberThatIsNoNumberCrossesAsItsOwnText.
func TestRun_NonFiniteFloatsInTheMessageCrossAsJavaScriptNumbers(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			if (msg.inf !== Infinity || msg.ninf !== -Infinity || !Number.isNaN(msg.nan) || msg.small !== Infinity) {
				return opcua.error_persistent("got " + [msg.inf, msg.ninf, msg.nan, msg.small].join(","));
			}
			return opcua.success({finite: [msg.inf, msg.ninf, msg.nan].some(Number.isFinite)});
		`
	})
	res := engine.Run(t.Context(), map[string]any{
		"inf":   math.Inf(1),
		"ninf":  math.Inf(-1),
		"nan":   math.NaN(),
		"small": []float32{float32(math.Inf(1))}[0],
	})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if d, _ := res.Data.(map[string]any); d["finite"] != false {
		t.Fatalf("Data is %#v", res.Data)
	}

	// Returning one is refused: it cannot be encoded as JSON.
	engine = newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.success({v: msg.inf});`
	})
	res = engine.Run(t.Context(), map[string]any{"inf": math.Inf(1)})
	if res.Outcome != Persistent || !strings.Contains(res.Err.Error(), "cannot be encoded") {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
}

// selfMap is a typed map, which jsValue copies by reflection rather than by
// its map[string]any case.
type selfMap map[string]any

// A message that contains itself cannot cross into the script: copying it
// would recurse until the Go stack overflows, which kills the process. The
// run is refused as a script-side mistake, Persistent and not a machine
// fault, before the script runs. The failure messages never format the
// message itself, which %v would also recurse on.
func TestRun_AMessageThatContainsItselfIsRefusedNotACrash(t *testing.T) {
	m := map[string]any{}
	m["self"] = m
	s := []any{nil}
	s[0] = s
	typed := selfMap{}
	typed["self"] = typed
	for _, tc := range []struct {
		name string
		msg  map[string]any
	}{
		{"a map holding itself", m},
		{"a slice holding itself", map[string]any{"list": s}},
		{"a typed map holding itself", map[string]any{"typed": typed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Ready": true}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.read({nodeId: "Ready"}); return opcua.success({});`
			})
			res := engine.Run(t.Context(), tc.msg)
			if res.Outcome != Persistent {
				t.Fatalf("outcome %v, want Persistent (err %v)", res.Outcome, res.Err)
			}
			if res.Err == nil || !strings.Contains(res.Err.Error(), "contains itself") {
				t.Fatalf("Err does not say the message contains itself: %v", res.Err)
			}
			var f *fault
			if errors.As(res.Err, &f) {
				t.Fatalf("a message that cannot cross is not a machine fault: %v", res.Err)
			}
			if ops := b.snapshot(); len(ops) != 0 {
				t.Fatalf("the script ran on a message it cannot see: %v", ops)
			}
		})
	}
}

// recipe is a Go object a caller might put into a message by mistake.
type recipe struct {
	Setpoint float64
}

// A Go object cannot cross into the script, in a message or in what a read
// returns. goja would bind it by reflection: the script could write the
// caller's fields, and success would hand back the object itself, so
// Result.Data would change with every later write.
func TestRun_AGoObjectIsRefusedAtTheBoundary(t *testing.T) {
	t.Run("in the message", func(t *testing.T) {
		r := &recipe{Setpoint: 1}
		b := &fakeBinding{values: map[string]any{"Ready": true}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = 300 * time.Millisecond
			c.Script = `
				opcua.read({nodeId: "Ready"});
				try { opcua.success(msg.recipe); } catch (e) { }
				msg.recipe.Setpoint = 99;
				return opcua.success({});
			`
		})
		res := engine.Run(t.Context(), map[string]any{"recipe": r})
		if res.Outcome != Persistent || res.Err == nil ||
			!strings.Contains(res.Err.Error(), "*handshake.recipe, which cannot cross") {
			t.Fatalf("outcome %v, err %v: want the Go object refused", res.Outcome, res.Err)
		}
		if r.Setpoint != 1 {
			t.Fatalf("the script wrote into the caller's object: %v", r.Setpoint)
		}
		if ops := b.snapshot(); len(ops) != 0 {
			t.Fatalf("the script ran on a message it cannot see: %v", ops)
		}
	})
	t.Run("in a read", func(t *testing.T) {
		b := &fakeBinding{values: map[string]any{"Recipe": []any{recipe{Setpoint: 1}}}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				try { opcua.read({nodeId: "Recipe"}); } catch (e) {
					return opcua.error_persistent(String(e));
				}
				return opcua.success({});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Persistent || res.Err == nil ||
			!strings.Contains(res.Err.Error(), "TypeError") ||
			!strings.Contains(res.Err.Error(), "handshake.recipe, which cannot cross") {
			t.Fatalf("outcome %v, err %v: want the read refused as a TypeError", res.Outcome, res.Err)
		}
	})
	// A func would run the caller's code inside the script, with the
	// engine held.
	t.Run("a func in the message", func(t *testing.T) {
		called := false
		b := &fakeBinding{values: map[string]any{"Ready": true}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				opcua.read({nodeId: "Ready"});
				msg.hook();
				return opcua.success({});
			`
		})
		res := engine.Run(t.Context(), map[string]any{"hook": func() { called = true }})
		if res.Outcome != Persistent || res.Err == nil ||
			!strings.Contains(res.Err.Error(), "func(), which cannot cross") {
			t.Fatalf("outcome %v, err %v: want the func refused", res.Outcome, res.Err)
		}
		if called {
			t.Fatal("the script ran the caller's func")
		}
		if ops := b.snapshot(); len(ops) != 0 {
			t.Fatalf("the script ran on a message it cannot see: %v", ops)
		}
	})
	// goja would bind a nil *big.Int as 0n, a number nobody sent.
	t.Run("a nil *big.Int is null", func(t *testing.T) {
		engine := newTestEngine(t, &fakeBinding{}, func(c *Config) {
			c.Script = `return opcua.success({isNull: msg.n === null, big: msg.big});`
		})
		res := engine.Run(t.Context(), map[string]any{"n": (*big.Int)(nil), "big": big.NewInt(7)})
		if res.Outcome != Delivered {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		data, _ := res.Data.(map[string]any)
		if data["isNull"] != true {
			t.Fatalf("a nil *big.Int did not cross as null: %v", res.Data)
		}
		if n, ok := data["big"].(*big.Int); !ok || n.Int64() != 7 {
			t.Fatalf("a *big.Int did not cross as it is: %#v", data["big"])
		}
	})
	// What goja exports of its own is refused from success too, so
	// Result.Data holds plain data only: a Promise the script could still
	// settle after success, a script's function, and the Go error a caught
	// binding error carries in its value property.
	t.Run("goja's own exports are refused from success", func(t *testing.T) {
		for _, tc := range []struct {
			name, script, want string
		}{
			{"a Promise", `return opcua.success({p: new Promise(() => {})});`, "*goja.Promise, which cannot cross"},
			{"a function", `return opcua.success({f: function () {}});`, "which cannot cross"},
			{
				"a caught binding error", `
				try { opcua.read({nodeId: "Missing"}); } catch (e) { return opcua.success({e: e.value}); }`,
				"which cannot cross",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				engine := newTestEngine(t, &fakeBinding{values: map[string]any{}}, func(c *Config) { c.Script = tc.script })
				res := engine.Run(t.Context(), map[string]any{})
				if res.Outcome == Delivered || res.Err == nil || !strings.Contains(res.Err.Error(), tc.want) {
					t.Fatalf("outcome %v, data %#v, err %v: want success refused with %q",
						res.Outcome, res.Data, res.Err, tc.want)
				}
			})
		}
	})
	// A value of a named scalar type crosses as its plain value, so success
	// hands back plain data rather than the caller's typed value.
	t.Run("a named scalar crosses as its plain value", func(t *testing.T) {
		engine := newTestEngine(t, &fakeBinding{}, func(c *Config) {
			c.Script = `return opcua.success({mode: msg.mode, isString: typeof msg.mode === "string"});`
		})
		res := engine.Run(t.Context(), map[string]any{"mode": mode("auto")})
		if res.Outcome != Delivered {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		data, _ := res.Data.(map[string]any)
		if data["isString"] != true {
			t.Fatalf("a named string did not cross as a string: %#v", res.Data)
		}
		if _, ok := data["mode"].(string); !ok {
			t.Fatalf("Result.Data holds %T, want a plain string", data["mode"])
		}
	})
}

// mode is a named scalar type a caller might put into a message.
type mode string

// blockingJSON is a Go value whose MarshalJSON does not return until the
// test ends.
type blockingJSON struct {
	release <-chan struct{}
}

func (b blockingJSON) MarshalJSON() ([]byte, error) {
	<-b.release
	return []byte(`"released"`), nil
}

// An ending's detail is rendered after the script, with the engine held
// and no clock left, so it must not run a caller's code. A Go value is
// refused before the script sees it, so its MarshalJSON never runs.
func TestRun_AnEndingsDetailNeverRunsACallersMarshalJSON(t *testing.T) {
	release := make(chan struct{})
	engine := newTestEngine(t, &fakeBinding{}, func(c *Config) {
		c.Script = `return opcua.error_transient(msg.detail);`
	})
	t.Cleanup(func() { close(release) }) // runs before Close, so a hung Run returns
	done := make(chan Result, 1)
	go func() { done <- engine.Run(t.Context(), map[string]any{"detail": blockingJSON{release: release}}) }()
	select {
	case res := <-done:
		if res.Outcome != Persistent || res.Err == nil || !strings.Contains(res.Err.Error(), "cannot cross") {
			t.Fatalf("outcome %v, err %v: want the Go value refused", res.Outcome, res.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run hung on the detail's MarshalJSON")
	}
}

// The script's return value is discarded, not exported: exporting runs an
// object's getters, and a getter that throws must not fail a block that
// finished.
func TestRun_AReturnValueWithAThrowingGetterIsNotAnError(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.success({});`
		c.OnSuccess = `opcua.write({nodeId: "Reset"}, true); return {get x() { throw new Error("boom"); }};`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered || res.CleanupErr != nil {
		t.Fatalf("outcome %v, cleanup %v: a block that finished is not a failure", res.Outcome, res.CleanupErr)
	}
}

// sharedParts is a message of depth levels, each holding the level below
// under two keys, so a copy that follows every path visits 2^depth maps.
func sharedParts(depth int) map[string]any {
	m := map[string]any{"leaf": 1}
	for range depth {
		m = map[string]any{"a": m, "b": m}
	}
	return m
}

// A value built of shared parts is refused once its copy has visited
// maxMessageValues values, in a message or in what a read returns, rather
// than copied for hours with the engine held. The depth limit does not see
// it: 18 levels is shallow. 18 levels is just above the limit (about 1.3
// million values), so without the limit the copy still finishes in moments
// and the test fails on the missing refusal rather than hanging in Close.
func TestRun_AValueOfSharedPartsIsRefusedQuickly(t *testing.T) {
	shared := sharedParts(18)
	for _, tc := range []struct {
		name   string
		values map[string]any
		msg    map[string]any
		script string
	}{
		{
			"in the message",
			map[string]any{},
			map[string]any{"shared": shared},
			`return opcua.success({});`,
		},
		{
			"in a read",
			map[string]any{"Shared": shared},
			map[string]any{},
			`opcua.read({nodeId: "Shared"}); return opcua.success({});`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newTestEngine(t, &fakeBinding{values: tc.values}, func(c *Config) { c.Script = tc.script })
			done := make(chan Result, 1)
			go func() { done <- engine.Run(t.Context(), tc.msg) }()
			select {
			case res := <-done:
				if res.Outcome != Persistent || res.Err == nil || !strings.Contains(res.Err.Error(), "values to copy") {
					t.Fatalf("outcome %v, err %v: want the value refused", res.Outcome, res.Err)
				}
			case <-time.After(30 * time.Second):
				t.Fatal("copying a value of shared parts did not stop")
			}
		})
	}
}

// realValue is a named float32 type, as a binding's own REAL type might be.
type realValue float32

// writeRecorder is a fakeBinding that keeps every written value with its Go
// type, which the ops log's %v cannot show.
type writeRecorder struct {
	fakeBinding
	written map[string]any
}

func (w *writeRecorder) Write(ctx context.Context, addr string, value any) error {
	w.mu.Lock()
	w.written[addr] = value
	w.mu.Unlock()
	return w.fakeBinding.Write(ctx, addr, value)
}

// A REAL a binding returns as a float32 reaches the script as the decimal a
// PLC tool shows for it, so a script compares it with === 0.1 and a
// wait_until on it passes. Writing it back sends a float64 that converts to
// the same float32, so the machine gets the bits it held.
func TestRead_AREALReadsAsItsShortestDecimalAndWritesBackItsOwnBits(t *testing.T) {
	b := &writeRecorder{
		fakeBinding: fakeBinding{values: map[string]any{
			"Real":   float32(0.1),
			"Reals":  []any{float32(0.1), float32(0.2)},
			"Named":  realValue(0.3),
			"Inf":    float32(math.Inf(1)),
			"NaN":    float32(math.NaN()),
			"LReal":  float64(0.1),
			"Rounds": float32(16777217), // 2^24+1, which a float32 rounds to 2^24
		}},
		written: map[string]any{},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			const r = opcua.read({nodeId: "Real"});
			const rs = opcua.read({nodeId: "Reals"});
			const n = opcua.read({nodeId: "Named"});
			const inf = opcua.read({nodeId: "Inf"});
			const nan = opcua.read({nodeId: "NaN"});
			const l = opcua.read({nodeId: "LReal"});
			const big = opcua.read({nodeId: "Rounds"});
			if (r !== 0.1 || rs.join(",") !== "0.1,0.2" || n !== 0.3 || inf !== Infinity ||
					!Number.isNaN(nan) || l !== 0.1 || big !== 16777216) {
				return opcua.error_persistent("read " + [r, rs, n, inf, nan, l, big].join(" "));
			}
			opcua.wait_until({nodeId: "Real"}, (v) => v === 0.1, 1000);
			opcua.write({nodeId: "Real"}, r);
			opcua.write({nodeId: "Typed"}, new Float32Array([0.1]));
			return opcua.success({});
		`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	back, ok := b.written["Real"].(float64)
	if !ok || back != 0.1 || float32(back) != float32(0.1) {
		t.Fatalf("the REAL was written back as %#v", b.written["Real"])
	}
	typed, _ := b.written["Typed"].([]any)
	if len(typed) != 1 || typed[0] != float64(0.1) {
		t.Fatalf("a Float32Array was written as %#v", b.written["Typed"])
	}
}

// Every float32 survives the conversion: the float64 it crosses as converts
// back to the same float32, so no REAL is changed by being read and
// written back.
func TestShortestFloat_EveryFloat32ConvertsBackToItself(t *testing.T) {
	edges := []float32{
		0, float32(math.Copysign(0, -1)), math.MaxFloat32, -math.MaxFloat32,
		math.SmallestNonzeroFloat32, -math.SmallestNonzeroFloat32,
		0.1, 0.2, 0.3, 1.0 / 3, 16777216, 16777217, 1e-38, 3.4e38,
		// The two float32 values whose shortest decimal double-rounds to
		// the neighbor when it is parsed back through float64.
		math.Float32frombits(0x15ae43fd), math.Float32frombits(0x95ae43fd),
	}
	for _, f := range edges {
		if got := float32(shortestFloat(f)); got != f || math.Signbit(float64(got)) != math.Signbit(float64(f)) {
			t.Fatalf("%v converted back to %v", f, got)
		}
	}
	// A spread of bit patterns across every exponent, NaNs excluded.
	for bits := uint32(0); bits < math.MaxUint32-1<<12; bits += 1<<12 + 7 {
		f := math.Float32frombits(bits)
		if f != f || math.IsInf(float64(f), 0) {
			continue
		}
		if got := float32(shortestFloat(f)); got != f {
			t.Fatalf("%v (bits %#x) converted back to %v", f, bits, got)
		}
	}
	if !math.IsNaN(shortestFloat(float32(math.NaN()))) || !math.IsInf(shortestFloat(float32(math.Inf(-1))), -1) {
		t.Fatal("a value that is not finite changed")
	}
}
