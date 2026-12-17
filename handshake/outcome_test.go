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
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

// The zero value of Outcome is Unknown, not Delivered, so a Result built
// without its outcome can never read as a delivery: a caller that routes on
// the outcome would send a failure to the acknowledgement.
func TestOutcome_ZeroValueIsUnknownNotDelivered(t *testing.T) {
	var zero Outcome
	if zero != Unknown {
		t.Fatalf("the zero Outcome is %v, want Unknown", zero)
	}
	if zero == Delivered {
		t.Fatalf("the zero Outcome reads as Delivered")
	}
	var res Result
	if res.Outcome != Unknown {
		t.Fatalf("a zero Result has outcome %v, want Unknown", res.Outcome)
	}
}

// A fault marked ErrPersistent is persistent; an unmarked error is
// transient. The outcome follows the fault, not whether the script returned
// it or a call threw it.
func TestRun_TreatsAnUnmarkedBindingErrorAsTransient(t *testing.T) {
	t.Run("unmarked error is transient", func(t *testing.T) {
		b := &fakeBinding{
			values: map[string]any{},
			errs:   map[string]error{"write:Apply": errors.New("machine unreachable")},
		}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				opcua.write({nodeId: "Apply"}, true);
				return opcua.success({done: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Transient {
			t.Fatalf("unmarked fault: outcome %v, err %v", res.Outcome, res.Err)
		}
		if res.Err == nil {
			t.Fatalf("a failed run carries its error")
		}
		if res.Data != nil {
			t.Fatalf("a failed run carries no data, got %v", res.Data)
		}
	})

	t.Run("persistent-marked error is persistent", func(t *testing.T) {
		b := &fakeBinding{
			values: map[string]any{},
			errs:   map[string]error{"write:Apply": fmt.Errorf("BadTypeMismatch: %w", ErrPersistent)},
		}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				opcua.write({nodeId: "Apply"}, true);
				return opcua.success({done: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Persistent {
			t.Fatalf("marked fault: outcome %v, err %v", res.Outcome, res.Err)
		}
		if !errors.Is(res.Err, ErrPersistent) {
			t.Fatalf("Err does not carry the binding's own fault: %v", res.Err)
		}
	})
}

// The engine never retries: one failed operation is attempted once.
// The output classifies and the flow retries.
func TestRun_AttemptsEachOperationOnce(t *testing.T) {
	t.Run("a failed write", func(t *testing.T) {
		b := &fakeBinding{
			values: map[string]any{},
			errs:   map[string]error{"write:Apply": errors.New("machine unreachable")},
		}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				opcua.write({nodeId: "Apply"}, true);
				return opcua.success({done: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Transient {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		if n := b.count("write Apply=true"); n != 1 {
			t.Fatalf("the library attempted a failed write %d times", n)
		}
	})

	t.Run("a failed read", func(t *testing.T) {
		b := &fakeBinding{
			values: map[string]any{},
			errs:   map[string]error{"read:Ready": errors.New("machine unreachable")},
		}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				opcua.read({nodeId: "Ready"});
				return opcua.success({done: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Transient {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		if n := b.count("read Ready"); n != 1 {
			t.Fatalf("the library attempted a failed read %d times", n)
		}
	})
}

// The outcome is decided before the cleanup runs, and a cleanup cannot
// turn a failure into a delivery. Here the cleanup succeeds completely and
// still does not rescue a persistent ending.
func TestRun_DecidesTheOutcomeBeforeCleanupRuns(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			opcua.write({nodeId: "ScriptDone"}, true);
			return opcua.error_persistent("the machine refused");
		`
		c.OnError = `opcua.write({nodeId: "CleanupDone"}, true);`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("a succeeded cleanup rescued the outcome: %v", res.Outcome)
	}
	if res.Data != nil {
		t.Fatalf("a failed run carries no data, got %v", res.Data)
	}
	// The script ran to its end before the cleanup started: the machine saw
	// the script's write first, and the outcome was already fixed by then.
	ops := b.snapshot()
	if len(ops) != 2 || ops[0] != "write ScriptDone=true" || ops[1] != "write CleanupDone=true" {
		t.Fatalf("script and cleanup interleaved: %v", ops)
	}
}

// A cleanup cannot turn a failure into a delivery, however well it
// goes.
func TestRun_CleanupCannotTurnAFailureIntoADelivery(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Ready": true}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("busy");`
		c.OnError = `
			opcua.read({nodeId: "Ready"});
			opcua.write({nodeId: "Apply"}, false);
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if res.Data != nil {
		t.Fatalf("a failed run carries no data, got %v", res.Data)
	}
	if res.Err == nil {
		t.Fatalf("the script's fault is still reported")
	}
}

// A run whose cleanup did not finish is persistent, whatever the fault
// was: the machine's state is unknown.
func TestRun_IsPersistentWhenTheCleanupDidNotFinish(t *testing.T) {
	b := &fakeBinding{
		values: map[string]any{},
		errs:   map[string]error{"write:Apply": errors.New("machine unreachable")},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("busy");`
		c.OnError = `opcua.write({nodeId: "Apply"}, false);`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if res.CleanupErr == nil {
		t.Fatalf("the result does not report the cleanup that failed")
	}
	if !strings.Contains(res.CleanupErr.Error(), "onError") {
		t.Fatalf("the cleanup failure does not name its block: %v", res.CleanupErr)
	}
}

// A transient fault whose cleanup finished is transient, so the message
// is safe to run again unchanged.
func TestRun_IsTransientWhenTheCleanupFinished(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("busy");`
		c.OnError = `opcua.write({nodeId: "Apply"}, false);`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if res.CleanupErr != nil {
		t.Fatalf("a finished cleanup is not a fault: %v", res.CleanupErr)
	}
}

// A cleanup whose write the machine refused has not handed the machine back,
// whether or not the block's script swallowed the refusal. The outcome is
// persistent, because the flow must not retry a machine that was never
// returned to idle, and CleanupErr names the block and the refused operation.
func TestRun_IsPersistentWhenTheCleanupWriteWasRefusedAndTheBlockCaughtIt(t *testing.T) {
	b := &fakeBinding{
		values: map[string]any{},
		errs:   map[string]error{"write:Abort": errors.New("machine refused the write")},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("not ready");`
		c.OnError = `try { opcua.write({nodeId: "Abort"}, true); } catch (err) { }`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a swallowed refusal still means the machine was not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil {
		t.Fatalf("the swallowed refusal is not reported in CleanupErr")
	}
	if !strings.Contains(res.CleanupErr.Error(), "onError") {
		t.Fatalf("the cleanup failure does not name its block: %v", res.CleanupErr)
	}
	if !strings.Contains(res.CleanupErr.Error(), "Abort") {
		t.Fatalf("the cleanup failure does not name the refused operation: %v", res.CleanupErr)
	}
}

// The same rule for call_method: a refused call in a cleanup block is an
// operation that can change the machine and did not reach it, caught or not,
// so the cleanup did not finish.
func TestRun_IsPersistentWhenTheCleanupCallWasRefusedAndTheBlockCaughtIt(t *testing.T) {
	caller := &fakeCaller{
		fakeBinding: fakeBinding{values: map[string]any{}},
		callErr:     errors.New("machine refused the call"),
	}
	engine := newTestEngine(t, caller, func(c *Config) {
		c.Script = `return opcua.error_transient("not ready");`
		c.OnError = `try { opcua.call_method({nodeId: "Reset"}, []); } catch (err) { }`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a swallowed call refusal still means the machine was not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil || !strings.Contains(res.CleanupErr.Error(), "onError") {
		t.Fatalf("the cleanup failure must name onError, got %v", res.CleanupErr)
	}
}

// The other half of the rule, and why only operations that can change the
// machine count: a cleanup may probe. A read cannot change the machine, so a
// probe whose refusal the block caught has not failed to hand the machine
// back — this is how a script expresses an expected failure in a cleanup.
func TestRun_AProbeTheCleanupCaughtIsNotAFailedCleanup(t *testing.T) {
	b := &fakeBinding{
		values: map[string]any{},
		errs:   map[string]error{"read:Flag": errors.New("machine refused the read")},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("not ready");`
		c.OnError = `
			try {
				if (opcua.read({nodeId: "Flag"}) === true) {
					opcua.write({nodeId: "Abort"}, false);
				}
			} catch (err) { } // the flag is not readable on every machine
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: a caught read refusal does not mean the machine was not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr != nil {
		t.Fatalf("a probe the block caught is not a failed cleanup: %v", res.CleanupErr)
	}
}

// The write's counterpart to the probe rule above: a cleanup write whose
// address does not parse never reached the machine, so the handback did not
// happen, caught or not. The dispatch boundary records it (cleanupEvidence),
// unlike a probe the block carried on from.
func TestRun_ACleanupWriteWhoseAddressDoesNotParseIsAFailedCleanup(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("not ready");`
		c.OnError = `try { opcua.write({dataType: "Boolean"}, true); } catch (err) { }`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a cleanup write that never reached the machine did not hand it back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil || !strings.Contains(res.CleanupErr.Error(), "onError") {
		t.Fatalf("the cleanup failure must name onError, got %v", res.CleanupErr)
	}
	if !strings.Contains(res.CleanupErr.Error(), "parse") {
		t.Fatalf("the cleanup failure must name the refused parse, got: %v", res.CleanupErr)
	}
}

// The same rule on the success side: an onSuccess write the machine refused
// and the block swallowed still means the cleanup did not finish. The
// delivery stands, with CleanupErr naming onSuccess beside it.
func TestRun_ReportsASwallowedCleanupFailureAfterADelivery(t *testing.T) {
	b := &fakeBinding{
		values: map[string]any{},
		errs:   map[string]error{"write:Ack": errors.New("machine refused the write")},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.success({delivered: true});`
		c.OnSuccess = `try { opcua.write({nodeId: "Ack"}, false); } catch (err) { }`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("a failed cleanup changed a delivery: outcome %v, err %v", res.Outcome, res.Err)
	}
	if !reflect.DeepEqual(res.Data, map[string]any{"delivered": true}) {
		t.Fatalf("the delivery's data was lost: %v", res.Data)
	}
	if res.CleanupErr == nil || !strings.Contains(res.CleanupErr.Error(), "onSuccess") {
		t.Fatalf("the cleanup failure does not name its block: %v", res.CleanupErr)
	}
	if !strings.Contains(res.CleanupErr.Error(), "Ack") {
		t.Fatalf("the cleanup failure does not name the refused operation: %v", res.CleanupErr)
	}
	if res.Err != nil {
		t.Fatalf("a delivery carries no fault: %v", res.Err)
	}
}

// A script that exceeds its deadline is stopped, and the run is
// persistent: the deadline is configuration, so repeating cannot fix it.
func TestRun_IsPersistentWhenTheDeadlineStopsTheScript(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = 100 * time.Millisecond
		c.Script = `for (;;) {}`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if !errors.Is(res.Err, context.DeadlineExceeded) {
		t.Fatalf("Err does not name the deadline: %v", res.Err)
	}
}

// A cleanup that fails after a delivery does not change the outcome;
// the result still carries the delivery, with the cleanup failure beside it.
func TestRun_ReportsCleanupFailureAfterADeliveryWithoutChangingTheOutcome(t *testing.T) {
	b := &fakeBinding{
		values: map[string]any{},
		errs:   map[string]error{"write:SuccessMarker": errors.New("machine unreachable")},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.success({delivered: true});`
		c.OnSuccess = `opcua.write({nodeId: "SuccessMarker"}, true);`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("a failed cleanup changed a delivery: outcome %v, err %v", res.Outcome, res.Err)
	}
	if !reflect.DeepEqual(res.Data, map[string]any{"delivered": true}) {
		t.Fatalf("the delivery's data was lost: %v", res.Data)
	}
	if res.CleanupErr == nil || !strings.Contains(res.CleanupErr.Error(), "onSuccess") {
		t.Fatalf("the cleanup failure does not name its block: %v", res.CleanupErr)
	}
	if res.Err != nil {
		t.Fatalf("a delivery carries no fault: %v", res.Err)
	}
}

// The same rule for wait_until: a wait that runs out inside a cleanup block
// means the block's job, returning the machine to a state it can be asked
// from, did not complete, caught or not, so the cleanup did not finish and
// the run is persistent.
func TestRun_IsPersistentWhenTheCleanupWaitTimedOutAndTheBlockCaughtIt(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Busy": true}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.PollInterval = 20 * time.Millisecond
		c.Script = `return opcua.error_transient("machine busy");`
		c.OnError = `
			try {
				opcua.wait_until({nodeId: "Busy"}, function(v){ return v === false; }, 200);
				opcua.write({nodeId: "Reset"}, true);
			} catch (err) { }
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a cleanup wait that timed out means the machine was not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil {
		t.Fatalf("the swallowed wait timeout is not reported in CleanupErr")
	}
	for _, want := range []string{"onError", "Busy"} {
		if !strings.Contains(res.CleanupErr.Error(), want) {
			t.Fatalf("the cleanup failure must name %s, got: %v", want, res.CleanupErr)
		}
	}
	// The reset inside the same try never ran: the timeout throws, and a
	// throw skips the rest of the try, caught or not. The block that wants
	// to reset anyway catches the wait alone; that shape is the next test.
	if n := b.count("write Reset=true"); n != 0 {
		t.Fatalf("a throw inside the try skips the reset; it was attempted %d times", n)
	}
}

// The other half: a wait timeout inside a cleanup ends nothing, so a block
// that catches the wait alone and resets still reaches the machine. "The
// machine is not touched after the script has ended" protects the
// transaction a script's first ending decided; a cleanup has no transaction
// left to protect, because the outcome was decided before it ran, and the
// handback is its job. So the timeout records the failure without disarming
// the block's remaining writes.
func TestRun_TheCleanupCarriesOnAfterACaughtWaitTimeout(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Busy": true}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.PollInterval = 20 * time.Millisecond
		c.Script = `return opcua.error_transient("machine busy");`
		c.OnError = `
			try {
				opcua.wait_until({nodeId: "Busy"}, function(v){ return v === false; }, 200);
			} catch (err) { }
			opcua.write({nodeId: "Reset"}, true);
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: the wait still timed out, so the machine was still not handed back",
			res.Outcome, res.Err)
	}
	if res.CleanupErr == nil {
		t.Fatalf("the caught wait timeout is not reported in CleanupErr")
	}
	if n := b.count("write Reset=true"); n != 1 {
		t.Fatalf("the reset after a caught timeout was attempted %d times, want once", n)
	}
}

// The same cleanup, written both ways, must agree, for every way a cleanup
// block's operations can fail. The block that catches the failure and
// carries on, and the block that lets it throw, describe the same machine
// state, so they must report the same outcome and the same CleanupErr. The
// table covers each way a failure reaches a dispatch entry: an error the
// operation returns, a callback that throws and unwinds the entry's Go frame
// by panic, and an argument that fails its conversion before the operation
// runs (see namespace).
func TestRun_TheCaughtAndUncaughtCleanupFailuresAgree(t *testing.T) {
	// Each failure is one way a cleanup block's operation can fail. call is
	// the statement as the block writes it; machine configures the fake so
	// that statement fails; names are the fragments the caught shape's
	// CleanupErr must mention (the recorded failure names the operation), and
	// uncaughtNames the uncaught shape's: there the block aborted, so
	// CleanupErr carries goja's own text for the throw, which names the
	// address only when the underlying error does (the timeout's message says
	// "on Busy"; a refused read's says only what the binding said). withCaller
	// binds the engine to a fakeCaller for call_method.
	failures := []struct {
		name          string
		call          string
		machine       func(*fakeBinding)
		withCaller    bool
		names         []string
		uncaughtNames []string
	}{
		{
			name: "timeout",
			call: `opcua.wait_until({nodeId: "Busy"}, function(v){ return v === false; }, 200)`,
			machine: func(b *fakeBinding) {
				b.values["Busy"] = true // never false, so the wait runs out
			},
			names:         []string{"Busy"},
			uncaughtNames: []string{"Busy"},
		},
		{
			name: "refused read inside the wait",
			call: `opcua.wait_until({nodeId: "Busy"}, function(v){ return v === false; }, 200)`,
			machine: func(b *fakeBinding) {
				b.values["Busy"] = false
				b.errs = map[string]error{"read:Busy": errors.New("machine unreachable")}
			},
			names: []string{"Busy"},
		},
		{
			name:    "wait address does not parse",
			call:    `opcua.wait_until({}, function(v){ return v === false; }, 200)`,
			machine: func(_ *fakeBinding) {},
			names:   []string{"parse"},
		},
		{
			// A wait_until called without its predicate is a wrong script
			// that returns before the machine is touched, so the operation
			// log stays empty, and the machine is still not handed back.
			name: "wait without its predicate",
			call: `opcua.wait_until({nodeId: "Idle"})`,
			machine: func(b *fakeBinding) {
				b.values["Idle"] = false
			},
			names:         []string{"wait_until", "predicate"},
			uncaughtNames: []string{"predicate"},
		},
		{
			// A callback the block passed into an operation, the wait's
			// predicate, throws. goja unwinds the entry's Go frame by
			// panic, so nothing returns through the entry, and the reset
			// the throw skipped never reaches the machine.
			name: "a predicate that throws",
			call: `opcua.wait_until({nodeId: "Busy"}, function(v){ throw new Error("boom"); }, 1000)`,
			machine: func(b *fakeBinding) {
				b.values["Busy"] = false // the predicate throws on the first poll
			},
			names:         []string{"wait_until", "boom"},
			uncaughtNames: []string{"boom"},
		},
		{
			// An argument that does not convert. The TypeError is raised
			// before the operation runs. Every entry with a typed parameter
			// can fail this way; write's is the one tested. The ops log
			// stays empty: the machine was never asked for anything, and
			// not handed back.
			name:          "an argument that does not convert",
			call:          `opcua.write(42, false)`,
			machine:       func(*fakeBinding) {},
			names:         []string{"write", "could not convert"},
			uncaughtNames: []string{"could not convert"},
		},
		{
			name:          "call_method address does not parse",
			call:          `opcua.call_method({}, [])`,
			machine:       func(*fakeBinding) {},
			withCaller:    true,
			names:         []string{"parse"},
			uncaughtNames: []string{"nodeId"},
		},
	}
	for _, d := range failures {
		t.Run(d.name, func(t *testing.T) {
			run := func(catch bool) Result {
				var bind Binding[string]
				if d.withCaller {
					// call_method exists only where the binding can call, so
					// those cases run against a fakeCaller. The machine is
					// the caller's own embedded fakeBinding; a copy would
					// move the lock (go vet) and the ops log with it.
					c := &fakeCaller{fakeBinding: fakeBinding{values: map[string]any{}}}
					bind = c
					d.machine(&c.fakeBinding)
				} else {
					b := &fakeBinding{values: map[string]any{}}
					bind = b
					d.machine(b)
				}
				onError := "\n\t\t\t\t" + d.call + ";\n\t\t\t\t\topcua.write({nodeId: \"Reset\"}, true);\n\t\t\t"
				if catch {
					onError = "try {" + onError + "} catch (err) { }"
				}
				engine := newTestEngine(t, bind, func(c *Config) {
					c.PollInterval = 20 * time.Millisecond
					c.Script = `return opcua.error_transient("machine busy");`
					c.OnError = onError
				})
				return engine.Run(t.Context(), map[string]any{})
			}

			caught, uncaught := run(true), run(false)
			if caught.Outcome != uncaught.Outcome {
				t.Fatalf("the caught %s is outcome %v, the uncaught one %v: the same cleanup must agree",
					d.name, caught.Outcome, uncaught.Outcome)
			}
			if (caught.CleanupErr == nil) != (uncaught.CleanupErr == nil) {
				t.Fatalf("the caught %s reports CleanupErr %v, the uncaught one %v: the same cleanup must agree",
					d.name, caught.CleanupErr, uncaught.CleanupErr)
			}
			for name, res := range map[string]Result{"caught": caught, "uncaught": uncaught} {
				t.Logf("%s: outcome=%v cleanupErr=%v", name, res.Outcome, res.CleanupErr)
				if res.Outcome != Persistent {
					t.Errorf("%s: outcome %v, err %v: a cleanup whose operation failed did not hand the machine back",
						name, res.Outcome, res.Err)
				}
				if res.CleanupErr == nil {
					t.Errorf("%s: the %s must be reported in CleanupErr", name, d.name)
					continue
				}
				want := d.names
				if name == "uncaught" {
					want = d.uncaughtNames
				}
				for _, fragment := range append([]string{"onError"}, want...) {
					if !strings.Contains(res.CleanupErr.Error(), fragment) {
						t.Errorf("%s: the cleanup failure must name %s, got: %v", name, fragment, res.CleanupErr)
					}
				}
			}
		})
	}
}

// The boundary the two tests above stand on: a cleanup wait that holds in
// time is not a failure. The block waited, the machine answered, the reset
// landed, so the handback finished and the fault stays retryable.
func TestRun_ACleanupWaitThatHeldIsNotAFailedCleanup(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Busy": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.PollInterval = 20 * time.Millisecond
		c.MaxOnErrorRuntime = 10 * time.Second // the wait below needs its budget
		c.Script = `return opcua.error_transient("machine busy");`
		c.OnError = `
			opcua.wait_until({nodeId: "Busy"}, function(v){ return v === false; }, 5000);
			opcua.write({nodeId: "Reset"}, true);
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: a cleanup wait that held hands the machine back", res.Outcome, res.Err)
	}
	if res.CleanupErr != nil {
		t.Fatalf("a cleanup wait that held is not a failed cleanup: %v", res.CleanupErr)
	}
	if n := b.count("write Reset=true"); n != 1 {
		t.Fatalf("the reset was attempted %d times, want once", n)
	}
}

func TestOutcome_String(t *testing.T) {
	for o, want := range map[Outcome]string{
		Unknown:     "unknown",
		Delivered:   "delivered",
		Transient:   "transient",
		Persistent:  "persistent",
		Outcome(42): "Outcome(42)",
	} {
		if got := o.String(); got != want {
			t.Errorf("Outcome(%d).String() = %q, want %q", uint8(o), got, want)
		}
	}
}

// The flow routes by the text's prefix, so the prefix carries the class, and
// errors.Is and errors.As reach both the fault and the cleanup's error.
func TestOutcomeError(t *testing.T) {
	fault := fmt.Errorf("write ns=2;s=Apply failed: %w", ErrPersistent)
	cleanup := errors.New("onError did not finish: write ns=2;s=Reset failed: EOF")

	cases := []struct {
		name string
		err  *OutcomeError
		want string
	}{
		{
			"transient",
			&OutcomeError{Outcome: Transient, Err: errors.New("machine not ready")},
			"handshake ended transient: machine not ready",
		},
		{
			"persistent",
			&OutcomeError{Outcome: Persistent, Err: fault},
			"handshake ended persistent: " + fault.Error(),
		},
		{
			"persistent with a cleanup that did not finish",
			&OutcomeError{Outcome: Persistent, Err: fault, CleanupErr: cleanup},
			"handshake ended persistent: " + fault.Error() + "; the machine's state is unknown: " + cleanup.Error(),
		},
		{
			"an unknown outcome reads as persistent",
			&OutcomeError{Outcome: Outcome(42), Err: fault},
			"handshake ended persistent: unknown outcome Outcome(42): " + fault.Error(),
		},
		{
			"delivered is not a failure and reads as persistent",
			&OutcomeError{Outcome: Delivered, Err: fault},
			"handshake ended persistent: unknown outcome delivered: " + fault.Error(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}

	var err error = &OutcomeError{Outcome: Persistent, Err: fault, CleanupErr: cleanup}
	if !errors.Is(err, ErrPersistent) {
		t.Error("errors.Is does not reach the fault")
	}
	if !errors.Is(err, cleanup) {
		t.Error("errors.Is does not reach the cleanup's error")
	}
	var oe *OutcomeError
	if !errors.As(err, &oe) || oe.Outcome != Persistent {
		t.Errorf("errors.As: got %v", oe)
	}
	if errs := (&OutcomeError{Outcome: Transient, Err: fault}).Unwrap(); len(errs) != 1 || !errors.Is(errs[0], fault) {
		t.Errorf("Unwrap without a cleanup error: got %v, want only the fault", errs)
	}
}

// errors.As reaches a typed fault through an OutcomeError, whatever the
// outcome, so a caller can read the status a binding wrapped.
func TestOutcomeError_AsReachesTheWrappedFault(t *testing.T) {
	status := &statusFault{code: "BadTypeMismatch"}
	fault := fmt.Errorf("write ns=2;s=Apply failed: %w", status)
	for _, o := range []Outcome{Transient, Persistent} {
		t.Run(o.String(), func(t *testing.T) {
			var err error = &OutcomeError{Outcome: o, Err: fault}
			var got *statusFault
			if !errors.As(err, &got) || got != status {
				t.Errorf("errors.As(%q) = %v, want the wrapped status", err, got)
			}
		})
	}
}

// statusFault stands in for a binding's typed status error.
type statusFault struct{ code string }

func (f *statusFault) Error() string { return f.code }

// A binding that names the operation and the address in its own error, as
// the OPC UA one does, must not have them said twice in one line: "read
// ns=2;s=Ready failed: read ns=2;s=Ready: ..." reads as two failures.
func TestClassify_NamesTheFailedOperationOnce(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Ready": true}}
	b.errs = map[string]error{
		"read:Ready": errors.New("read Ready: the server returned status UncertainSensorNotAccurate"),
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.read({nodeId: "Ready"}); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Err == nil {
		t.Fatal("want a failure")
	}
	if got := strings.Count(res.Err.Error(), "read Ready"); got != 1 {
		t.Errorf("the operation is named %d times, want 1: %v", got, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "read Ready failed: the server returned status UncertainSensorNotAccurate") {
		t.Errorf("unexpected message: %v", res.Err)
	}
}

// A success the ending's own throw stopped is Delivered even when the
// context died before the run was classified: the machine confirmed, and
// a cancellation in the window between the confirmation and the
// classification does not unconfirm it, so the flow must not write to
// the machine twice. The delivery carries its data, because the
// acknowledgement path forwards the result object as it is. The window
// is not deterministically constructible through Run, where a mid-run
// cancel makes the watcher's interrupt beat success() at the next VM
// instruction, so this drives classify directly, on the run state and
// run error a stopped success leaves behind.
func TestClassify_ASuccessTheThrowStoppedStaysDeliveredUnderADeadContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rs := &runState{ctx: ctx, end: endSuccess, data: map[string]any{"confirmed": true}}
	// The error runProgram returns for the ending's uncaught throw:
	// settleException renders it and keeps errEnded reachable underneath.
	runErr := &scriptError{text: "the script ended", cause: errEnded}

	res := classify(ctx, rs, runErr)

	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: a success the ending's throw stopped stays delivered",
			res.Outcome, res.Err)
	}
	if !reflect.DeepEqual(res.Data, map[string]any{"confirmed": true}) {
		t.Fatalf("the delivery's data was lost: %v", res.Data)
	}
	if res.Err != nil {
		t.Fatalf("a delivery carries no fault: %v", res.Err)
	}
}

// The boundary the rescue stops at: the same dead context and the same
// recorded success, but the script caught the ending's throw and carried
// on, so the clock's interrupt, not errEnded, is its run error. The run
// is today's conservative Persistent with no data, because a caught
// success may stand for a transaction the clock cut in half.
func TestClassify_ACaughtSuccessUnderADeadContextStaysPersistent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rs := &runState{ctx: ctx, end: endSuccess, data: map[string]any{"confirmed": true}}
	// The error runProgram returns when the clock stops a script: the
	// watcher's interrupt, which wrapRunError wraps once.
	runErr := fmt.Errorf("script was stopped before it ended: %w", context.Canceled)

	res := classify(ctx, rs, runErr)

	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a caught success does not rescue a run the clock stopped",
			res.Outcome, res.Err)
	}
	if res.Data != nil {
		t.Fatalf("a run the clock stopped carries no data, got %v", res.Data)
	}
	if !errors.Is(res.Err, context.Canceled) {
		t.Fatalf("Err does not name the cancellation: %v", res.Err)
	}
}

// A not-ready the ending's own throw stopped is Transient even when the
// context died before the run was classified: the script's declaration
// that the machine is ready to be asked again is a fact about the
// machine, and a cancellation in the window between the declaration
// and the classification does not change the machine, so the message
// must be retried, not dead-lettered. The cleanup that follows still
// demotes the run when it does not finish, so the Transient the caller
// sees still means the machine was handed back. As with success, the
// window is not deterministically constructible through Run, so this
// drives classify directly, on the run state and run error the ending's
// throw leaves behind.
func TestClassify_ANotReadyTheThrowStoppedStaysTransientUnderADeadContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rs := &runState{ctx: ctx, end: endNotReady}
	// The error runProgram returns for the ending's uncaught throw:
	// settleException renders it and keeps errEnded reachable underneath.
	runErr := &scriptError{text: "the script ended", cause: errEnded}

	res := classify(ctx, rs, runErr)

	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: a not-ready the ending's throw stopped stays transient",
			res.Outcome, res.Err)
	}
	if res.Err == nil || !strings.Contains(res.Err.Error(), "machine not ready") {
		t.Fatalf("Err must name the machine's unreadiness, got %v", res.Err)
	}
	if res.Data != nil {
		t.Fatalf("a failed run carries no data, got %v", res.Data)
	}
}

// The same rescue for the fault the script reported: a transient ending
// the ending's own throw stopped keeps both its class and its detail
// under a dead context, for the declaration is a fact about the
// machine and the cancelled context is only a fact about our own
// process.
func TestClassify_ATransientFaultTheThrowStoppedStaysTransientUnderADeadContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rs := &runState{ctx: ctx, end: endTransient, detail: "the oven door is open"}
	// The error runProgram returns for the ending's uncaught throw:
	// settleException renders it and keeps errEnded reachable underneath.
	runErr := &scriptError{text: "the script ended", cause: errEnded}

	res := classify(ctx, rs, runErr)

	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: a transient fault the ending's throw stopped stays transient",
			res.Outcome, res.Err)
	}
	if res.Err == nil || !strings.Contains(res.Err.Error(), "script reported a transient fault") {
		t.Fatalf("Err must name the reported fault, got %v", res.Err)
	}
	if !strings.Contains(res.Err.Error(), "the oven door is open") {
		t.Fatalf("Err must carry the script's detail, got %v", res.Err)
	}
	if res.Data != nil {
		t.Fatalf("a failed run carries no data, got %v", res.Data)
	}
}

// The boundary the rescue stops at: the same dead context and the same
// recorded transient ending, but the script caught the ending's throw
// and carried on, so the clock's interrupt, not errEnded, is its run
// error. The run stays Persistent, and the message still names the
// ending the script did not stop for: the rescue does not extend past
// the ending's own throw.
func TestClassify_ACaughtTransientEndingUnderADeadContextStaysPersistent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rs := &runState{ctx: ctx, end: endTransient, detail: "machine busy"}
	// The error runProgram returns when the clock stops a script: the
	// watcher's interrupt, which wrapRunError wraps once.
	runErr := fmt.Errorf("script was stopped before it ended: %w", context.Canceled)

	res := classify(ctx, rs, runErr)

	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: a caught ending does not rescue a run the clock stopped",
			res.Outcome, res.Err)
	}
	if res.Data != nil {
		t.Fatalf("a run the clock stopped carries no data, got %v", res.Data)
	}
	if !errors.Is(res.Err, context.Canceled) {
		t.Fatalf("Err does not name the cancellation: %v", res.Err)
	}
	if !strings.Contains(res.Err.Error(), "after an ending it did not stop for") {
		t.Fatalf("Err must still name the ending the script did not stop for, got %v", res.Err)
	}
}
