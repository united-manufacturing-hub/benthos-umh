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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// wait_until re-reads at the configured interval, which a script
// overrides per call with { pollMs }, and stops at its own timeout rather than
// the script's deadline.
func TestWaitUntil_StopsAtItsOwnTimeoutNotTheScriptDeadline(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = 10 * time.Second // far past the wait's own timeout
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 100);
			return opcua.success({waited: true});
		`
	})

	start := time.Now()
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("Err does not name the wait: %v", res.Err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("the wait stopped at the script's deadline, not its own: %v", elapsed)
	}
}

// fakePollClock replaces the wait's clock for one test. The clock stands
// still while the wait reads and moves only by the pauses the wait asks
// for, which return at once, so the test sees the exact intervals asked for
// however late the scheduler runs. It starts at the real time of the first
// reading, so a clamp against the run's real deadline still applies. The
// returned function reports the pauses asked for so far.
//
// Each read still runs under a real deadline at the wait's end, so a test
// that counts reads uses waits of minutes, with a budget to match: a fake
// pause costs nothing, and a slow runner cannot reach the wait's end in real
// time and cut a read off.
func fakePollClock(t *testing.T) func() []time.Duration {
	t.Helper()
	var (
		mu     sync.Mutex
		now    time.Time
		pauses []time.Duration
	)
	pollNow = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		if now.IsZero() {
			now = time.Now()
		}
		return now
	}
	pollAfter = func(d time.Duration) <-chan time.Time {
		mu.Lock()
		defer mu.Unlock()
		pauses = append(pauses, d)
		now = now.Add(d)
		ch := make(chan time.Time, 1)
		ch <- now
		return ch
	}
	t.Cleanup(func() { pollNow, pollAfter = time.Now, time.After })
	return func() []time.Duration {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(pauses)
	}
}

// evenPauses is n pauses of d each.
func evenPauses(n int, d time.Duration) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = d
	}
	return out
}

// The interval is the configured one, or the call's { pollMs }. The wait's
// clock is faked (fakePollClock), so the pauses and the read count are
// exact: a read at t=0 and after each pause, the last pause cut to the
// wait's end, and no read once the wait's end is reached.
func TestWaitUntil_PollsAtTheConfiguredInterval(t *testing.T) {
	t.Run("at the configured interval", func(t *testing.T) {
		pauses := fakePollClock(t)
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = MaxInterval
			c.PollInterval = 25 * time.Second
			c.Script = `
				opcua.wait_until({nodeId: "Loaded"}, v => v === true, 500000);
				return opcua.success({waited: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Transient || !strings.Contains(res.Err.Error(), "wait_until timed out") {
			t.Fatalf("outcome %v, err %v: want the wait's own timeout", res.Outcome, res.Err)
		}
		// Reads at t=0, 25s, ..., 475s; the pause after the last one ends
		// the wait at t=500s.
		if got, want := pauses(), evenPauses(20, 25*time.Second); !slices.Equal(got, want) {
			t.Fatalf("the wait paused %v, want %v", got, want)
		}
		if n := b.count("read Loaded"); n != 20 {
			t.Fatalf("%d reads at a 25s interval in 500s, want 20", n)
		}
	})

	t.Run("overridden per call", func(t *testing.T) {
		pauses := fakePollClock(t)
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = MaxInterval
			c.PollInterval = 25 * time.Second
			c.Script = `
				opcua.wait_until({nodeId: "Loaded"}, v => v === true, 1000000, { pollMs: 100000 });
				return opcua.success({waited: true});
			`
		})
		engine.Run(t.Context(), map[string]any{})
		// Reads at t=0, 100s, ..., 900s, and none at t=1000s.
		if got, want := pauses(), evenPauses(10, 100*time.Second); !slices.Equal(got, want) {
			t.Fatalf("the wait paused %v, want %v", got, want)
		}
		if n := b.count("read Loaded"); n != 10 {
			t.Fatalf("%d reads at a 100s pollMs in 1000s, want 10", n)
		}
	})

	t.Run("the last pause is cut to the wait's end", func(t *testing.T) {
		pauses := fakePollClock(t)
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = MaxInterval
			c.Script = `
				opcua.wait_until({nodeId: "Loaded"}, v => v === true, 250000, { pollMs: 100000 });
				return opcua.success({waited: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Transient || !strings.Contains(res.Err.Error(), "wait_until timed out") {
			t.Fatalf("outcome %v, err %v: want the wait's own timeout", res.Outcome, res.Err)
		}
		want := []time.Duration{100 * time.Second, 100 * time.Second, 50 * time.Second}
		if got := pauses(); !slices.Equal(got, want) {
			t.Fatalf("the wait paused %v, want %v", got, want)
		}
		// Reads at t=0, 100s and 200s. The wait's end follows the cut pause,
		// so no read starts on a context that is already done.
		if n := b.count("read Loaded"); n != 3 {
			t.Fatalf("%d reads, want 3 (ops: %v)", n, b.snapshot())
		}
	})

	t.Run("until the predicate holds", func(t *testing.T) {
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		b.flip("Loaded", 2) // true on the third read
		engine := newTestEngine(t, b, func(c *Config) {
			c.PollInterval = 10 * time.Millisecond
			c.Script = `
				opcua.wait_until({nodeId: "Loaded"}, v => v === true, 5000);
				return opcua.success({waited: true});
			`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Outcome != Delivered {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		if n := b.count("read Loaded"); n != 3 {
			t.Fatalf("the wait re-read %d times, want 3", n)
		}
	})
}

// A wait_until that runs out of time is transient, and a script
// overrides that per call with { onTimeout: "persistent" }.
func TestWaitUntil_TimeoutIsTransient(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50);
			return opcua.success({waited: true});
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if res.Data != nil {
		t.Fatalf("a failed run carries no data, got %v", res.Data)
	}
}

// A wait_until whose timeout is missing, undefined, null, 0 or a fraction
// below a nanosecond can never read: a missing one reads as 0, and a
// timeout that converts to no duration ends the wait before its first
// read. Each is refused before the machine is read, like a negative or
// NaN timeout: a wrong script, Persistent, not a transient timeout the
// message would be retried on. The predicate already holds, so only the
// refusal stands between the call and a delivered run.
func TestWaitUntil_RefusesATimeoutTheWaitCanNeverReadWith(t *testing.T) {
	for _, tc := range []struct{ name, timeout, errSays string }{
		{"missing", ``, "needs a timeout"},
		{"undefined", `, undefined`, "needs a timeout"},
		{"null", `, null`, "needs a timeout"},
		{"zero", `, 0`, "must be at least 1ns"},
		{"below a nanosecond", `, 9e-7`, "must be at least 1ns"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Loaded": true}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true` +
					tc.timeout + `); return opcua.success({});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Persistent || res.Err == nil ||
				!strings.Contains(res.Err.Error(), "timeout") || !strings.Contains(res.Err.Error(), tc.errSays) {
				t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
			}
			if n := b.count("read Loaded"); n != 0 {
				t.Fatalf("a refused wait read the machine %d time(s)", n)
			}
		})
	}
}

// onTimeout persistent overrides it: only the script's author knows the flag is never coming.
func TestWaitUntil_OnTimeoutPersistentOverridesIt(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50, { onTimeout: "persistent" });
			return opcua.success({waited: true});
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("Err does not name the wait: %v", res.Err)
	}
}

// wait_until clamps its own timeout to the time remaining before the script
// deadline, and when the clamp bites, the wait ends exactly as a wait that
// reached its own timeout does. The point is that the deadline must never
// fire in the middle of a transaction, because that is persistent and
// leaves the machine blocked.
//
// The wait's timeout comes from the message, because Validate refuses a
// literal wait that does not clear the deadline: the literal check is the
// early friendly error, and the clamp is the safety mechanism for computed
// waits.
func TestWaitUntil_ClampsItsTimeoutToTheScriptDeadline(t *testing.T) {
	clampScript := func(onTimeout string) string {
		return `
			opcua.write({nodeId: "Apply"}, true);
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, msg.payload.waitMs` + onTimeout + `);
			return opcua.success({waited: true});
		`
	}
	msg := map[string]any{"payload": map[string]any{"waitMs": 10000}}

	t.Run("transient when the clamp bites", func(t *testing.T) {
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = 300 * time.Millisecond
			c.Script = clampScript("")
		})

		start := time.Now()
		res := engine.Run(t.Context(), msg)
		if res.Outcome != Transient {
			t.Fatalf("the clamp did not end the wait as its own timeout: outcome %v, err %v",
				res.Outcome, res.Err)
		}
		if !strings.Contains(res.Err.Error(), "wait_until timed out") {
			t.Fatalf("Err does not name the wait: %v", res.Err)
		}
		// The wait lasted until the clamp, 50ms before the 300ms deadline,
		// however long the run took to reach it: the clamp is measured from
		// the deadline, and a sleep never ends early. The Transient outcome
		// above shows it did not last until the deadline.
		if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
			t.Fatalf("the clamp cut the wait short: %v", elapsed)
		}
	})

	t.Run("persistent when the call said so", func(t *testing.T) {
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = 300 * time.Millisecond
			c.Script = clampScript(`, { onTimeout: "persistent" }`)
		})

		res := engine.Run(t.Context(), msg)
		if res.Outcome != Persistent {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
		if !strings.Contains(res.Err.Error(), "wait_until timed out") {
			t.Fatalf("Err does not name the wait: %v", res.Err)
		}
	})
}

// A wait that timed out is itself an ending, so a script that catches its
// throw must not be able to start another wait under a transaction that has
// already been decided. address refuses every operation once the run has
// ended, before it parses the address.
func TestWaitUntil_AWaitUnderAnEndedTransactionIsRefused(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"A": false, "B": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.PollInterval = 20 * time.Millisecond
		c.Script = `
			try { opcua.wait_until({nodeId: "A"}, v => v === true, 60); } catch (e) { }
			try { opcua.wait_until({nodeId: "B"}, v => v === true, 60); } catch (e) { }
			return opcua.success({second: true});
		`
	})

	res := engine.Run(t.Context(), map[string]any{})
	// The first wait's timeout is the ending; the later success cannot
	// overwrite it, so the run is the first wait's transient timeout.
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: the first wait's timeout must be the ending", res.Outcome, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("Err does not name the wait: %v", res.Err)
	}
	if n := b.count("read A"); n < 1 {
		t.Fatalf("the first wait never polled (ops: %v)", b.snapshot())
	}
	if n := b.count("read B"); n != 0 {
		t.Fatalf("the machine was read under a transaction that had already ended (ops: %v)", b.snapshot())
	}

	// Because address refuses before it parses, a post-end wait whose
	// address does not parse records no binding fault, so the
	// deadline-stopped run below does not blame that parse refusal, which
	// happened after the transaction had been decided.
	b2 := &fakeBinding{values: map[string]any{"A": false}}
	engine2 := newTestEngine(t, b2, func(c *Config) {
		c.MaxScriptRuntime = 250 * time.Millisecond
		c.PollInterval = 20 * time.Millisecond
		c.Script = `
			try { opcua.wait_until({nodeId: "A"}, v => v === true, 60); } catch (e) { }
			try { opcua.wait_until({dataType: "Boolean"}, v => v === true, 60); } catch (e) { }
			for (;;) { }
		`
	})
	res2 := engine2.Run(t.Context(), map[string]any{})
	if res2.Outcome != Persistent {
		t.Fatalf("outcome %v, err %v: the deadline stopped the script", res2.Outcome, res2.Err)
	}
	if strings.Contains(res2.Err.Error(), "parse address") {
		t.Fatalf("a fault recorded after the transaction ended reached the result: %v", res2.Err)
	}
	// The message above omits the parse even if the parse ran and the
	// script caught its refusal, so the parse itself is what is pinned.
	b2.mu.Lock()
	unparsable := b2.parses[""]
	b2.mu.Unlock()
	if unparsable != 0 {
		t.Fatalf("the address was parsed %d times after the transaction ended", unparsable)
	}
	if !strings.Contains(res2.Err.Error(), "script stopped before it ended") {
		t.Fatalf("Err does not name the stop: %v", res2.Err)
	}
}

// PollInterval is how often wait_until re-reads "when a call does not say";
// a config that does not set it must get the documented default, not a
// zero interval (a busy loop against the machine) and not silence.
func TestWaitUntil_APollIntervalOfZeroMeansTheDocumentedDefault(t *testing.T) {
	pauses := fakePollClock(t)
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = MaxInterval
		c.PollInterval = 0
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 100000);
			return opcua.success({waited: true});
		`
	})

	engine.Run(t.Context(), map[string]any{})
	if got, want := pauses(), evenPauses(1000, 100*time.Millisecond); !slices.Equal(got, want) {
		t.Fatalf("the wait paused %v, want the documented 100ms default: %v", got, want)
	}
}

// number must read pollMs in whichever Go type carried it: a JS number
// exports as int64 or float64, and a value that rode in from the message can
// be a plain Go int, because jsValue copies the message's containers but
// leaves an int as it is.
func TestWaitUntil_ReadsPollMsInEveryNumericFormItCanArrive(t *testing.T) {
	t.Run("a fractional JS number exports as float64", func(t *testing.T) {
		pauses := fakePollClock(t)
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = MaxInterval
			c.PollInterval = 100 * time.Second // the fallback if pollMs is dropped
			c.Script = `
				opcua.wait_until({nodeId: "Loaded"}, v => v === true, 300000, { pollMs: 4687.5 });
				return opcua.success({waited: true});
			`
		})
		engine.Run(t.Context(), map[string]any{})
		if got, want := pauses(), evenPauses(64, 4687500*time.Microsecond); !slices.Equal(got, want) {
			t.Fatalf("the wait paused %v, want %v: a fractional pollMs was dropped", got, want)
		}
	})

	t.Run("an int that rode in from the message", func(t *testing.T) {
		pauses := fakePollClock(t)
		b := &fakeBinding{values: map[string]any{"Loaded": false}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.MaxScriptRuntime = MaxInterval
			c.PollInterval = 0 // the fallback would be the 100ms default
			c.Script = `
				opcua.wait_until({nodeId: "Loaded"}, v => v === true, 420000, msg.opts);
				return opcua.success({waited: true});
			`
		})
		engine.Run(t.Context(), map[string]any{"opts": map[string]any{"pollMs": 7000}})
		if got, want := pauses(), evenPauses(60, 7*time.Second); !slices.Equal(got, want) {
			t.Fatalf("the wait paused %v, want %v: a Go int pollMs from the message was dropped", got, want)
		}
	})
}

// clampWait's own edge: when less than twice the margin remains before the
// deadline, halving is what keeps the wait strictly inside it, because a
// deadline that fires mid-transaction is persistent. Pinned directly, and
// end-to-end: a computed wait with less than the margin left still ends as
// its own timeout, transient, having polled.
//
// The end-to-end budget is just under the margin, so the halving branch runs
// however long the run takes to reach the wait, and the time before the wait
// can grow on a loaded runner without eating the whole budget.
func TestWaitUntil_AClampInsideTheMarginStillEndsBeforeTheDeadline(t *testing.T) {
	if got := clampWait(30 * time.Millisecond); got != 15*time.Millisecond {
		t.Fatalf("inside the margin the clamp halves the remainder, got %v", got)
	}
	if got := clampWait(60 * time.Millisecond); got != 30*time.Millisecond {
		t.Fatalf("inside twice the margin the clamp halves the remainder, got %v", got)
	}
	if got := clampWait(200 * time.Millisecond); got != 150*time.Millisecond {
		t.Fatalf("outside twice the margin the clamp leaves the margin, got %v", got)
	}
	// More time left never gives a shorter wait, or a wait that fits would
	// be cut because the deadline was further away. The clamp also always
	// ends before the deadline.
	prev := time.Duration(0)
	for left := time.Duration(1); left <= 300*time.Millisecond; left += 100 * time.Microsecond {
		got := clampWait(left)
		if got < prev {
			t.Fatalf("clampWait(%v) = %v, shorter than %v for less time left", left, got, prev)
		}
		if got >= left {
			t.Fatalf("clampWait(%v) = %v, not before the deadline", left, got)
		}
		prev = got
	}

	b := &fakeBinding{values: map[string]any{"Never": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = 49 * time.Millisecond
		c.PollInterval = 5 * time.Millisecond
		c.Script = `
			opcua.write({nodeId: "Apply"}, true);
			opcua.wait_until({nodeId: "Never"}, v => v === true, msg.payload.waitMs);
			return opcua.success({waited: true});
		`
	})

	res := engine.Run(t.Context(), map[string]any{"payload": map[string]any{"waitMs": 10000}})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: a wait clamped inside the margin ends as its own timeout", res.Outcome, res.Err)
	}
	if !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("Err does not name the wait: %v", res.Err)
	}
	if n := b.count("read Never"); n < 1 {
		t.Fatalf("the clamped wait ended before it ever polled (ops: %v)", b.snapshot())
	}
}

// A pollMs converts like the timeout does, so a numeric string from a
// message is the interval it spells.
func TestWaitUntil_APollMsStringIsConvertedLikeTheTimeout(t *testing.T) {
	pauses := fakePollClock(t)
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = MaxInterval
		c.PollInterval = 100 * time.Second // the fallback if pollMs is dropped
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 300000, { pollMs: msg.pollMs });
			return opcua.success({waited: true});
		`
	})
	res := engine.Run(t.Context(), map[string]any{"pollMs": "5000"})
	if res.Outcome != Transient {
		t.Fatalf("outcome %v, err %v: the wait should run out", res.Outcome, res.Err)
	}
	if got, want := pauses(), evenPauses(60, 5*time.Second); !slices.Equal(got, want) {
		t.Fatalf("the wait paused %v, want %v: a pollMs of \"5000\" was dropped", got, want)
	}
}

// A pollMs that is not a positive number is a wrong script: Persistent,
// refused before the machine is read, rather than silently replaced by the
// default interval.
func TestWaitUntil_RefusesAPollMsThatIsNotAPositiveNumber(t *testing.T) {
	for _, tc := range []struct{ name, pollMs, errSays string }{
		{"zero", `0`, "must be a positive number"},
		{"negative", `-5`, "must be a positive number"},
		{"NaN", `NaN`, "not a number"},
		{"a string that is no number", `"fast"`, "not a number"},
		{"a missing message field times 1000", `msg.missing * 1000`, "not a number"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Loaded": true}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 100, { pollMs: ` +
					tc.pollMs + ` }); return opcua.success({});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Persistent || res.Err == nil ||
				!strings.Contains(res.Err.Error(), "pollMs") || !strings.Contains(res.Err.Error(), tc.errSays) {
				t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
			}
			if n := b.count("read Loaded"); n != 0 {
				t.Fatalf("a refused wait read the machine %d time(s)", n)
			}
		})
	}
}

// A wait that would end inside the clamp's margin before the script deadline
// is clamped too: the margin is what keeps the deadline from firing
// mid-transaction, so a wait ending 10ms before the deadline is as wrong as
// one ending after it. The pollMs is longer than the wait, so the wait reads
// once and its only pause is cut to the wait's end, which is the clamped
// timeout.
//
// The budget is seconds long, so a slow runner reaches the wait well before
// its end and the one read is not cut off.
func TestWaitUntil_AWaitEndingInsideTheMarginIsClamped(t *testing.T) {
	const budget = 10 * time.Second
	pauses := fakePollClock(t)
	b := &fakeBinding{values: map[string]any{"Loaded": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = budget
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, msg.waitMs, { pollMs: 20000 });
			return opcua.success({waited: true});
		`
	})
	before := time.Now()
	res := engine.Run(t.Context(), map[string]any{"waitMs": 9990})
	if res.Outcome != Transient || !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("outcome %v, err %v: want the wait's own timeout", res.Outcome, res.Err)
	}
	// Unclamped, the wait would pause its full 9990ms. Clamped, it ends the
	// margin before the deadline. The deadline is set between before and
	// the wait's start, so the pause is at most the budget less the margin,
	// and short of that by no more than the time the run took to reach the
	// wait.
	got := pauses()
	if len(got) != 1 {
		t.Fatalf("the wait paused %v, want one pause", got)
	}
	waitStarted := pollNow().Add(-got[0]) // the fake clock moved only by the pause
	most := budget - 50*time.Millisecond
	least := most - waitStarted.Sub(before)
	if got[0] > most || got[0] < least {
		t.Fatalf("the wait paused %v, want one pause in [%v, %v], the margin before the deadline", got[0], least, most)
	}
}

// A reply that arrives after the wait's end is the wait running out, even
// with the value the predicate waits for. The binding here answers true only
// once the wait's own bound has fired, as one that ignores its context
// would; the run's context is still live.
func TestWaitUntil_AReplyAfterTheWaitsEndIsATimeout(t *testing.T) {
	for _, tc := range []struct {
		name, opts string
		want       Outcome
	}{
		{"transient by default", ``, Transient},
		{"persistent when the call said so", `, { onTimeout: "persistent" }`, Persistent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Loaded": false}}
			b.blockRead = func(ctx context.Context) (ReadResponse, error) {
				<-ctx.Done()
				return ReadResponse{Value: true}, nil
			}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50` + tc.opts + `);
					return opcua.success({waited: true});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != tc.want || res.Err == nil || !strings.Contains(res.Err.Error(), "wait_until timed out") {
				t.Fatalf("outcome %v, err %v: want %v and the wait's timeout", res.Outcome, res.Err, tc.want)
			}
			if n := b.count("read Loaded"); n != 1 {
				t.Fatalf("%d reads, want the one that answered late (ops: %v)", n, b.snapshot())
			}
		})
	}
}

// A binding fault that ends a wait is reported as itself, and the onTimeout
// the script asked for still decides the run.
//
// This reverses an earlier rule, which classed such a fault transient even
// under onTimeout persistent, on the grounds that onTimeout is about a
// machine that never confirms rather than about a flaky connection. The two
// are the same situation for the thing onTimeout protects: after the
// committing write, a wait that does not finish leaves the machine in a
// state nobody has read, whether the confirmation never came or the
// connection went away before it could be read. Retrying there is what the
// script wrote onTimeout persistent to prevent.
//
// The message still names the fault rather than reading as a plain timeout,
// which is the half of the old rule that was right: someone reading the log
// must be able to tell a silent machine from a dropped connection.
func TestWaitUntil_AFaultThatEndsAWaitIsNamedAndHonoursOnTimeout(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    string
		readErr func(ctx context.Context) error
		want    Outcome
		errSays string
	}{
		{
			name:    "an unmarked fault, under onTimeout persistent",
			opts:    `, { onTimeout: "persistent" }`,
			readErr: func(context.Context) error { return errors.New("connection reset by peer") },
			want:    Persistent,
			errSays: "connection reset by peer",
		},
		{
			name:    "the same fault, with no onTimeout",
			opts:    "",
			readErr: func(context.Context) error { return errors.New("connection reset by peer") },
			want:    Transient,
			errSays: "connection reset by peer",
		},
		{
			name:    "the bound's own error, wrapped",
			opts:    `, { onTimeout: "persistent" }`,
			readErr: func(ctx context.Context) error { return fmt.Errorf("read timed out: %w", ctx.Err()) },
			want:    Persistent,
			errSays: "wait_until timed out",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Loaded": false}}
			b.blockRead = func(ctx context.Context) (ReadResponse, error) {
				<-ctx.Done()
				return ReadResponse{}, tc.readErr(ctx)
			}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 50` + tc.opts + `);
					return opcua.success({waited: true});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != tc.want || res.Err == nil || !strings.Contains(res.Err.Error(), tc.errSays) {
				t.Fatalf("outcome %v, err %v: want %v naming %q", res.Outcome, res.Err, tc.want, tc.errSays)
			}
		})
	}
}

// dispatchCounter counts every Read the engine dispatches, before the fake
// binding looks at its context: the fake returns early on an expired
// context without logging, so its log alone cannot show a read was skipped.
type dispatchCounter struct {
	*fakeBinding
	mu    sync.Mutex
	reads int
}

func (d *dispatchCounter) Read(ctx context.Context, addr string) (ReadResponse, error) {
	d.mu.Lock()
	d.reads++
	d.mu.Unlock()
	return d.fakeBinding.Read(ctx, addr)
}

// A wait whose end has already passed when its read would be sent times out
// without dispatching the read: a read sent then could not count. A timeout
// small enough to end the wait at once is refused as a wrong script
// (TestWaitUntil_RefusesATimeoutTheWaitCanNeverReadWith), so the wait's
// clock is faked: every reading after the wait's start is past its end.
func TestWaitUntil_AWaitThatHasEndedSendsNoRead(t *testing.T) {
	d := &dispatchCounter{fakeBinding: &fakeBinding{values: map[string]any{"Loaded": true}}}
	engine := newTestEngine(t, d, func(c *Config) {
		c.Script = `
			opcua.wait_until({nodeId: "Loaded"}, v => v === true, 100);
			return opcua.success({});
		`
	})
	base := time.Now()
	var mu sync.Mutex
	started := false
	pollNow = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		if !started {
			started = true
			return base // the wait's start (pollUntil)
		}
		return base.Add(time.Hour) // every later reading, past the wait's end
	}
	t.Cleanup(func() { pollNow = time.Now })

	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient || res.Err == nil || !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("outcome %v, err %v: want the wait timed out", res.Outcome, res.Err)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.reads != 0 {
		t.Fatalf("the engine dispatched %d reads for a wait that had ended", d.reads)
	}
}

// A machine that replies without a reading in it has not refused: it has
// said "not yet". That is the condition a wait exists for, so the wait
// pauses and reads again instead of ending the run on the first one.
func TestWaitUntil_PollsThroughANoReadingRead(t *testing.T) {
	b := &fakeBinding{
		values:       map[string]any{"Loaded": true},
		noReadingFor: map[string]int{"Loaded": 2},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `const v = opcua.wait_until({nodeId: "Loaded"}, v => v === true, 5000, { pollMs: 1 });
			return opcua.success({loaded: v});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: want the wait to ride out the two reads with no reading in them", res.Outcome, res.Err)
	}
	if n := b.count("read Loaded"); n != 3 {
		t.Errorf("%d reads, want 3: two that answered with no reading and the one that answered true (ops: %v)", n, b.snapshot())
	}
}

// The same answer marked as one that holds ends the wait on the spot. A node
// an operator left in manual reads the same way in five seconds as it does
// now, so spending the timeout on it delays the message and changes nothing.
func TestWaitUntil_EndsAtOnceOnAPersistentNoReading(t *testing.T) {
	b := &fakeBinding{
		values:         map[string]any{"Loaded": true},
		noReadingFor:   map[string]int{"Loaded": -1},
		noReadingHolds: map[string]bool{"Loaded": true},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 5000, { pollMs: 1 });
			return opcua.success({});`
	})
	start := time.Now()
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || res.Err == nil ||
		!strings.Contains(res.Err.Error(), "UncertainLastUsableValue") {
		t.Fatalf("outcome %v, err %v: want persistent, naming the status", res.Outcome, res.Err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("the wait took %v: it spent its timeout on a condition that was never going to clear", took)
	}
	if n := b.count("read Loaded"); n != 1 {
		t.Errorf("%d reads, want 1: a condition that holds is not polled (ops: %v)", n, b.snapshot())
	}
}

// Outside a wait the same answer is an ordinary failed read. Polling belongs
// to wait_until, and a read that quietly re-read would be a retry nobody
// asked for and nothing bounds.
func TestRead_NoReadingOutsideAWaitIsAnOrdinaryFailure(t *testing.T) {
	b := &fakeBinding{
		values:       map[string]any{"Level": int64(7)},
		noReadingFor: map[string]int{"Level": 1},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `const v = opcua.read({nodeId: "Level"});
			return opcua.success({level: v});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Transient || res.Err == nil ||
		!strings.Contains(res.Err.Error(), "UncertainLastUsableValue") {
		t.Fatalf("outcome %v, err %v: want transient, naming the status", res.Outcome, res.Err)
	}
	if n := b.count("read Level"); n != 1 {
		t.Errorf("%d reads, want 1: read reads once (ops: %v)", n, b.snapshot())
	}
}

// A wait that runs out against a machine that kept answering with no reading
// says what the machine kept saying. "Timed out" on its own sends the reader
// to the network for a node that was answering all along.
func TestWaitUntil_NamesTheCauseInTheTimeoutError(t *testing.T) {
	b := &fakeBinding{
		values:       map[string]any{"Loaded": true},
		noReadingFor: map[string]int{"Loaded": -1},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 60, { pollMs: 1 });
			return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Err == nil || !strings.Contains(res.Err.Error(), "timed out") ||
		!strings.Contains(res.Err.Error(), "UncertainLastUsableValue") {
		t.Fatalf("err %v: want both the timeout and the status the machine kept answering", res.Err)
	}
}

// onTimeout decides the run whenever the wait did not finish, including when
// every read answered with no reading. The script wrote it because a wait
// that does not finish leaves the machine in a state nobody has read.
func TestWaitUntil_HonoursOnTimeoutWhenEveryReadFailed(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts string
		want Outcome
	}{
		{"with no onTimeout", `, { pollMs: 1 }`, Transient},
		{"under onTimeout persistent", `, { pollMs: 1, onTimeout: "persistent" }`, Persistent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &fakeBinding{
				values:       map[string]any{"Loaded": true},
				noReadingFor: map[string]int{"Loaded": -1},
			}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.wait_until({nodeId: "Loaded"}, v => v === true, 60` + tc.opts + `);
					return opcua.success({});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != tc.want {
				t.Fatalf("outcome %v, err %v: want %v", res.Outcome, res.Err, tc.want)
			}
		})
	}
}

// The predicate decides a handshake, so it is handed a value the machine
// answered Good and nothing else. A predicate that saw a value from a failed
// read could confirm a write from a reading the machine did not vouch for.
func TestWaitUntil_NeverCallsThePredicateOnAFailedRead(t *testing.T) {
	b := &fakeBinding{
		values:       map[string]any{"Loaded": true},
		noReadingFor: map[string]int{"Loaded": 2},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `let seen = [];
			opcua.wait_until({nodeId: "Loaded"}, v => { seen.push(v); return v === true; }, 5000, { pollMs: 1 });
			return opcua.success({seen: seen.length});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v: want delivered", res.Outcome, res.Err)
	}
	data, _ := res.Data.(map[string]any)
	if n, _ := number(data["seen"]); n != 1 {
		t.Errorf("the predicate ran %v times, want 1: the two reads with no reading in them must never reach it (data %v)", n, res.Data)
	}
}

// wait_until parses its address once and re-reads the parsed address on
// every poll, so a wait of several polls costs one ParseAddress.
func TestWaitUntil_ParsesItsAddressOncePerWait(t *testing.T) {
	b := &fakeBinding{
		values:    map[string]any{"Ready": false},
		flipAfter: map[string]int{"Ready": 3},
		reads:     map[string]int{},
	}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			opcua.wait_until({nodeId: "Ready"}, v => v === true, 5000, {pollMs: 1});
			return opcua.success({});
		`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if n := b.count("read Ready"); n != 4 {
		t.Fatalf("the wait read %d times, want 4", n)
	}
	b.mu.Lock()
	parses := b.parses["Ready"]
	b.mu.Unlock()
	if parses != 1 {
		t.Fatalf("a wait of 4 polls parsed its address %d times, want once", parses)
	}
}
