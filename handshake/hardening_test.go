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
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// lateWriteBinding counts the writes that reach it after their context is
// done, which a binding that does not check ctx would send to the machine.
type lateWriteBinding struct {
	*fakeBinding
	late atomic.Int32
}

func (b *lateWriteBinding) Write(ctx context.Context, addr string, value any) error {
	if ctx.Err() != nil {
		b.late.Add(1)
	}
	return b.fakeBinding.Write(ctx, addr, value)
}

func TestRun_NoOperationReachesTheBindingAfterTheDeadline(t *testing.T) {
	fake := &fakeBinding{values: map[string]any{}}
	fake.blockRead = func(ctx context.Context) (ReadResponse, error) {
		<-ctx.Done()
		return ReadResponse{}, ctx.Err()
	}
	b := &lateWriteBinding{fakeBinding: fake}
	engine, err := New(Config{
		Script:           `try { opcua.read({nodeId: "A"}) } catch (e) {} opcua.write({nodeId: "B"}, 1); return opcua.success({});`,
		MaxScriptRuntime: 100 * time.Millisecond,
	}, Binding[string](b))
	if err != nil {
		t.Fatal(err)
	}
	for range 20 {
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Persistent {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
	}
	if n := b.late.Load(); n > 0 {
		t.Fatalf("%d write(s) reached the binding after the deadline", n)
	}
}

func TestRun_ASelfReferencingEndingDetailDoesNotCrash(t *testing.T) {
	engine := newTestEngine(t, &fakeBinding{}, func(c *Config) {
		c.Script = `const o = {}; o.self = o; return opcua.error_transient(o);`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
}

func TestRun_SuccessDataThatCannotBeEncodedIsAScriptMistake(t *testing.T) {
	engine := newTestEngine(t, &fakeBinding{}, func(c *Config) {
		c.Script = `const o = {}; o.self = o; return opcua.success(o);`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !strings.Contains(res.Err.Error(), "cannot be encoded") {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
}

func TestWaitUntil_ASubMillisecondPollIsOneMillisecond(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 100, {pollMs: 0.5}); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	// The wait must have polled and run out: a pollMs refused before the
	// first read would also leave the read count low.
	if res.Outcome != Transient || res.Err == nil || !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("outcome %v, err %v: want the wait's transient timeout", res.Outcome, res.Err)
	}
	// 100ms at 1ms is at most about 100 reads; no pause at all is thousands.
	if n := b.count("read Loaded"); n <= 1 || n > 200 {
		t.Fatalf("%d reads in a 100ms wait: want more than one, and no flood from an interval truncated to zero", n)
	}
}

func TestWaitUntil_RefusesANegativeTimeout(t *testing.T) {
	engine := newTestEngine(t, &fakeBinding{values: map[string]any{"Loaded": false}}, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, -1e13); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
}

func TestRun_TheFaultThatStoppedTheRunDecidesTheClassOverAnEarlierCaughtOne(t *testing.T) {
	b := &fakeBinding{
		values: map[string]any{"A": 1},
		errs: map[string]error{
			"read:A":  io.EOF,
			"write:B": fmt.Errorf("refused: %w: %w", ErrPersistent, io.EOF),
		},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `try { opcua.read({nodeId: "A"}) } catch (e) {} opcua.write({nodeId: "B"}, 1); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !strings.Contains(res.Err.Error(), "write B") {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
}

// A NaN timeout is a computed timeout gone wrong, such as a missing message
// field times 1000. The wait refuses it before it reads the machine, with a
// message that says so, and the refusal is a script fault: Persistent.
func TestWaitUntil_RefusesANaNTimeout(t *testing.T) {
	for _, timeout := range []string{"NaN", "0/0", "msg.missing * 1000"} {
		t.Run(timeout, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Loaded": true}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, ` + timeout + `); return opcua.success({});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Persistent || res.Err == nil || !strings.Contains(res.Err.Error(), "not a number") {
				t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
			}
			if n := b.count("read Loaded"); n != 0 {
				t.Fatalf("a refused wait read the machine %d time(s)", n)
			}
		})
	}
}

// A script that catches its own success and calls success again delivers
// once, with the data of the first call: the first ending decides the
// transaction, and the second cannot rewrite what it returned.
func TestRun_TheFirstSuccessDataWins(t *testing.T) {
	engine := newTestEngine(t, &fakeBinding{}, func(c *Config) {
		c.Script = `try { opcua.success({n: 1}) } catch (e) {} return opcua.success({n: 2});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	d, ok := res.Data.(map[string]any)
	if !ok || d["n"] != int64(1) {
		t.Fatalf("Data is %#v, want the first success's {n: 1}", res.Data)
	}
}

// A typo in a wait's options must not read as the default, or a wait meant
// to end persistent ends Transient and the message is retried. Validate
// refuses a literal one, naming the block and the value.
func TestConfig_ValidateRefusesAnUnknownWaitOption(t *testing.T) {
	for _, tc := range []struct{ name, opts, want string }{
		{"a misspelled onTimeout value", `{onTimeout: "persitent"}`, `"persitent"`},
		{"an onTimeout value of the wrong case", `{"onTimeout": "Persistent"}`, `"Persistent"`},
		{"a misspelled option", `{onTimout: "persistent"}`, `"onTimout"`},
		{"an onTimeout that is a boolean", `{onTimeout: true}`, `a boolean`},
		{"an onTimeout that is a number", `{onTimeout: 1}`, `a number`},
		{"an onTimeout that is an object", `{onTimeout: {}}`, `an object`},
	} {
		// Every spelling of the call that literalWaitTotal counts is
		// checked the same way.
		for _, callee := range []string{`opcua.wait_until`, `opcua.wait_until?.`, `opcua["wait_until"]`} {
			t.Run(tc.name+" via "+callee, func(t *testing.T) {
				cfg := validConfig()
				cfg.OnError = callee + `({nodeId: "Idle"}, v => v === true, 100, ` + tc.opts + `);`
				err := cfg.Validate()
				if err == nil {
					t.Fatalf("Validate accepted the options %s", tc.opts)
				}
				for _, want := range []string{"onError", tc.want} {
					if !strings.Contains(err.Error(), want) {
						t.Fatalf("the refusal must name %s, got: %v", want, err)
					}
				}
			})
		}
	}
	for _, opts := range []string{
		`{onTimeout: "persistent"}`, `{onTimeout: "transient", pollMs: 10}`, `{}`, `{onTimeout: msg.mode}`,
		`{onTimeout: null}`,
	} {
		cfg := validConfig()
		cfg.Script = `opcua.wait_until({nodeId: "Idle"}, v => v === true, 100, ` + opts + `); return opcua.success({});`
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate refused the options %s: %v", opts, err)
		}
	}
}

// A computed onTimeout value is checked when the wait runs: a wrong one is a
// wrong script, Persistent, refused before the machine is read.
func TestWaitUntil_RefusesAComputedUnknownOnTimeout(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50, {onTimeout: msg.mode}); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{"mode": "persitent"})
	if res.Outcome != Persistent || res.Err == nil || !strings.Contains(res.Err.Error(), `"persitent"`) {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if n := b.count("read Loaded"); n != 0 {
		t.Fatalf("a refused wait read the machine %d time(s)", n)
	}

	res = engine.Run(t.Context(), map[string]any{"mode": "transient"})
	if res.Outcome != Transient {
		t.Fatalf("an explicit transient wait that ran out: outcome %v, err %v", res.Outcome, res.Err)
	}
}

// An onTimeout the script computed is checked at run time, and the refusal
// names a value that is not a string by its type only: formatting an object
// that contains itself would recurse until the Go stack overflows.
func TestWaitUntil_AnOnTimeoutThatContainsItselfIsRefusedByItsType(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			const mode = {}; mode.self = mode;
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50, {onTimeout: mode});
			return opcua.success({});
		`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || res.Err == nil || !strings.Contains(res.Err.Error(), "was given onTimeout as an object") {
		t.Fatalf("outcome %v, err %v: want the onTimeout refused by its type", res.Outcome, res.Err)
	}
}

// A fractional timeout is that many milliseconds, not zero: converting
// before multiplying would hand the binding an expired context, and a
// machine that is already ready would time out.
func TestWaitUntil_AFractionalTimeoutIsNotZero(t *testing.T) {
	for ms, want := range map[float64]time.Duration{
		0.5: 500 * time.Microsecond, 1: time.Millisecond, 2.25: 2250 * time.Microsecond,
	} {
		if got := millis(ms); got != want {
			t.Errorf("millis(%v) = %v, want %v", ms, got, want)
		}
	}
}

// A read the binding refuses as persistent after the wait's own end is a
// persistent fault, not the wait running out: repeating will not fix it.
func TestWaitUntil_APersistentRefusalAtTheWaitsEndStaysPersistent(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	b.blockRead = func(ctx context.Context) (ReadResponse, error) {
		<-ctx.Done()
		return ReadResponse{}, fmt.Errorf("session closed: %w", ErrPersistent)
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !errors.Is(res.Err, ErrPersistent) {
		t.Fatalf("outcome %v, err %v: want the persistent refusal", res.Outcome, res.Err)
	}
}

// What success returns is a copy: a script that catches its own ending and
// then writes to a container a read returned cannot change Result.Data,
// nor smuggle a value into it that does not encode.
func TestRun_SuccessDataIsACopyTheScriptCannotChangeLater(t *testing.T) {
	values := []any{1.0, 2.0}
	b := &fakeBinding{values: map[string]any{"Recipe": values}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = 300 * time.Millisecond
		c.Script = `
			const recipe = opcua.read({nodeId: "Recipe"});
			try { opcua.success({recipe: recipe}); } catch (e) { }
			recipe[0] = Infinity;
			return opcua.success({});
		`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	d, _ := res.Data.(map[string]any)
	got, _ := d["recipe"].([]any)
	if len(got) != 2 || got[0] != 1.0 {
		t.Fatalf("Result.Data is %#v, want the recipe as success saw it", res.Data)
	}
	if values[0] != 1.0 {
		t.Fatalf("the script wrote into the binding's own slice: %v", values)
	}
}

// An exception is rendered while the run's clock still guards the runtime,
// so a thrown object whose toString never ends cannot hang whoever logs
// Result.Err.
func TestRun_AThrownValueThatCannotBeRenderedDoesNotHang(t *testing.T) {
	// Not newTestEngine: its cleanup calls Close, which waits for a Run
	// that hung, so the watchdog's failure would hang the test anyway.
	cfg := validConfig()
	cfg.MaxScriptRuntime = 200 * time.Millisecond
	cfg.Script = `throw { toString() { for (;;) { } } };`
	engine, err := New[string](cfg, &fakeBinding{})
	if err != nil {
		t.Fatalf("New refused a valid config: %v", err)
	}
	done := make(chan Result, 1)
	go func() {
		res := engine.Run(t.Context(), map[string]any{})
		_ = res.Err.Error() // what a caller's log does
		done <- res
	}()
	select {
	case res := <-done:
		if res.Outcome != Persistent {
			t.Fatalf("outcome %v, err %v: want a persistent run", res.Outcome, res.Err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("rendering the thrown value hung past the script's deadline")
	}
}

// The namespace is read once, in New, so a binding's Namespace is never
// called where a panic would escape Run.
func TestNew_ReadsTheNamespaceOnce(t *testing.T) {
	b := &countingNamespace{fakeBinding: fakeBinding{values: map[string]any{}}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.OnError = `opcua.write({nodeId: "Reset"}, false);`
		c.Script = `return opcua.error_not_ready();`
	})
	engine.Run(t.Context(), map[string]any{})
	engine.Run(t.Context(), map[string]any{})
	if n := b.calls.Load(); n != 1 {
		t.Fatalf("Namespace was called %d times, want once, in New", n)
	}
}

type countingNamespace struct {
	fakeBinding
	calls atomic.Int32
}

func (c *countingNamespace) Namespace() string {
	c.calls.Add(1)
	return "opcua"
}

// A cleanup read that its budget cuts off is the cleanup's failure even when
// the block catches it and ends: the work after the read never ran.
func TestRunCleanup_ABudgetCutOffReadTheBlockCatchesIsReported(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Idle": false}}
	b.blockRead = func(ctx context.Context) (ReadResponse, error) {
		<-ctx.Done()
		return ReadResponse{}, ctx.Err()
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_not_ready();`
		c.MaxOnErrorRuntime = 10 * time.Millisecond
		c.OnError = `
			let idle = false;
			try { idle = opcua.read({nodeId: "Idle"}); } catch (e) { }
			if (idle) { opcua.write({nodeId: "Reset"}, false); }
		`
	})
	// End to end, the read returning and the watcher's interrupt race at
	// the budget's end, and either way the block is reported unfinished.
	res := engine.Run(t.Context(), map[string]any{})
	if res.CleanupErr == nil || !errors.Is(res.CleanupErr, context.DeadlineExceeded) {
		t.Fatalf("CleanupErr is %v: a read the budget cut off must be reported", res.CleanupErr)
	}
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v: an unfinished cleanup makes the run persistent", res.Outcome)
	}

	// The path the race hides: the block catches the read's error and ends
	// before any interrupt. The block runs under a runtime whose watcher
	// never fires, so it always finishes, and only the read entry's
	// evidence can report it.
	rs := &runState{cleanup: true}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	rs.ctx = ctx
	rs.deadline, _ = ctx.Deadline()
	globals := map[string]any{engine.ns: engine.namespace(rs, false)}
	if err := runProgram(context.Background(), engine.blocks["onError"], globals); err != nil {
		t.Fatalf("the block did not finish on its own: %v", err)
	}
	if !errors.Is(rs.mutErr, context.DeadlineExceeded) || rs.mutWhere != "read Idle" {
		t.Fatalf("dispatch recorded %q: %v, want the cut-off read Idle", rs.mutWhere, rs.mutErr)
	}
	if n := b.count("write Reset=false"); n != 0 {
		t.Fatalf("the block wrote Reset after a read it never got (ops: %v)", b.snapshot())
	}
}

// A refused read in a cleanup that still has time is not the cleanup's
// failure: a read cannot change the machine.
func TestRunCleanup_ARefusedReadWithinTheBudgetIsNotReported(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}, errs: map[string]error{"read:Idle": io.EOF}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_not_ready();`
		c.OnError = `try { opcua.read({nodeId: "Idle"}); } catch (e) { }`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.CleanupErr != nil || res.Outcome != Transient {
		t.Fatalf("outcome %v, CleanupErr %v: a refused read is not a failed cleanup", res.Outcome, res.CleanupErr)
	}
}

// A device fault is not the deadline's: when the clock runs out after the
// binding returned a fault of its own, the deadline's error does not carry
// that fault.
func TestRun_ADeviceFaultIsNotNamedAsTheOperationTheDeadlineCutOff(t *testing.T) {
	b := &slowDescribe{fakeBinding: fakeBinding{values: map[string]any{}, errs: map[string]error{"read:A": io.EOF}}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = 100 * time.Millisecond
		c.Script = `try { opcua.read({nodeId: "A"}); } catch (e) { } for (;;) { }`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !errors.Is(res.Err, context.DeadlineExceeded) {
		t.Fatalf("outcome %v, err %v: the deadline stopped the run", res.Outcome, res.Err)
	}
	if errors.Is(res.Err, io.EOF) {
		t.Fatalf("the deadline's error carries a device fault it did not cause: %v", res.Err)
	}
}

// slowDescribe lets the run's clock run out while the engine names an
// operation, after the binding has already answered.
type slowDescribe struct{ fakeBinding }

func (s *slowDescribe) Describe(addr string) string {
	time.Sleep(150 * time.Millisecond)
	return addr
}

func TestConfig_ValidateRefusesAnEmptyScript(t *testing.T) {
	for _, script := range []string{"", "  \n\t"} {
		cfg := validConfig()
		cfg.Script = script
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "script is empty") {
			t.Fatalf("Validate(%q) = %v, want the empty script refused", script, err)
		}
	}
}

// A read's value crosses into the script by the rules a message does: a
// json.Number is a number, and a typed slice is a plain array.
func TestRead_AValueCrossesLikeAMessage(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"N": json.Number("1.5"), "L": []int{1, 2}}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			const n = opcua.read({nodeId: "N"});
			const l = opcua.read({nodeId: "L"});
			return opcua.success({n: n === 1.5, l: Array.isArray(l)});
		`
	})
	res := engine.Run(t.Context(), map[string]any{})
	d, _ := res.Data.(map[string]any)
	if res.Outcome != Delivered || d["n"] != true || d["l"] != true {
		t.Fatalf("outcome %v, data %#v, err %v", res.Outcome, res.Data, res.Err)
	}
}

// The scan for literal waits walks each node once. A function's var
// declarations are reachable twice, from its body and its declaration
// list, so a walk that revisits them doubles its work at every level of
// nesting, and a deploy would stall on a script of nested functions.
func TestConfig_ValidateWalksNestedFunctionsOnce(t *testing.T) {
	const depth = 40
	script := strings.Repeat("var f = function () { var g = opcua.wait_until; ", depth) +
		strings.Repeat("};", depth) + " return opcua.success({});"
	cfg := validConfig()
	cfg.Script = script
	done := make(chan error, 1)
	go func() { done <- cfg.Validate() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Validate: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Validate stalled on nested functions")
	}
}
