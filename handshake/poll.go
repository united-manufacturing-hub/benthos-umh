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
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/dop251/goja"
)

// waitArgs are a wait_until call's arguments, as its dispatch entry
// converted them (argWait).
type waitArgs struct {
	raw       map[string]any
	pred      func(any) bool
	timeoutMs *float64       // the timeout, as argNumber converted it; nil when the call gave none
	pollMs    *float64       // the pollMs option, converted like the timeout (optNumber); nil when unset
	opts      map[string]any // whole, for waitOptions to check its keys and read onTimeout
}

// A waitCall is one wait_until call that passed its checks: the address,
// parsed once for the whole wait, and the intervals, as Durations inside
// MaxInterval.
type waitCall[UnifiedAddress any] struct {
	addr       UnifiedAddress
	describe   string // addr in the binding's notation, for every message
	pred       func(any) bool
	timeout    time.Duration
	poll       time.Duration
	persistent bool // a wait that runs out ends the run persistent (onTimeout)
}

// newWait checks a wait_until call before the machine is read and parses its
// address. The call must give a predicate and a timeout in milliseconds. A
// refused argument is a wrong script, persistent: repeating it will not
// change the argument.
func (e *Engine[UnifiedAddress]) newWait(rs *runState, a waitArgs) (waitCall[UnifiedAddress], error) {
	var w waitCall[UnifiedAddress]
	// Persistent, so the fault propagates as an exception rather than being
	// recorded as a binding fault.
	if a.pred == nil {
		return w, fmt.Errorf(
			"wait_until needs a predicate as its second argument, such as v => v === true")
	}
	// A missing timeout would read as 0, which cannot read the machine
	// (waitTimeout), so it is a wrong script, like a missing predicate.
	if a.timeoutMs == nil {
		return w, fmt.Errorf(
			"wait_until needs a timeout in milliseconds as its third argument, such as 5000")
	}
	// A wait after the run has ended is refused like every other operation:
	// a wait that timed out is itself an ending, so a script that catches
	// it cannot start another one under the ended transaction.
	addr, err := e.address(rs, a.raw)
	if err != nil {
		return w, err
	}
	describe := e.describe(addr)
	timeout, err := waitTimeout(*a.timeoutMs)
	if err != nil {
		return w, fmt.Errorf("wait_until on %s %w", describe, err)
	}
	poll := e.cfg.PollInterval
	if a.pollMs != nil {
		if poll, err = pollInterval(*a.pollMs); err != nil {
			return w, fmt.Errorf("wait_until on %s %w", describe, err)
		}
	}
	persistent, err := waitOptions(a.opts)
	if err != nil {
		return w, fmt.Errorf("wait_until on %s %w", describe, err)
	}
	return waitCall[UnifiedAddress]{
		addr: addr, describe: describe, pred: a.pred,
		timeout: timeout, poll: poll, persistent: persistent,
	}, nil
}

// waitTimeout converts a wait's timeout, refusing one that is not a number
// of milliseconds that converts to at least a nanosecond, inside MaxInterval.
// A timeout that converts to nothing ends the wait before its first read,
// so it is a wrong script, not a wait that ran out.
func waitTimeout(ms float64) (time.Duration, error) {
	// A computed timeout gone wrong (0/0, a missing field times 1000), not a
	// long one, so it gets its own message before the bound below.
	if math.IsNaN(ms) {
		return 0, errors.New("was given a timeout that is not a number (NaN)")
	}
	if ms < 0 {
		return 0, fmt.Errorf("was given a negative timeout of %v ms", ms)
	}
	// A wait_until watches a machine confirm one instruction, so a timeout
	// over MaxInterval is a unit mistake far more often than an intention,
	// and taking it at face value holds a message on a machine for an hour
	// while the bridge reports healthy.
	//
	// Compared as milliseconds and not as a Duration. Converting first lets
	// a wildly large number overflow int64 nanoseconds, and the product then
	// wraps past this very check -- and which way it wraps is per
	// architecture (arm64 saturates to max where amd64 turns max into min),
	// so the comparison has to happen before the conversion. Written as a
	// negated <= so that it also refuses a NaN.
	if !(ms <= maxIntervalMillis) {
		return 0, fmt.Errorf(
			"was given a timeout of %.0f ms, longer than the %v a handshake is allowed: check the units -- this is milliseconds",
			ms, MaxInterval)
	}
	// A timeout that converts to no nanoseconds, 0 or a fraction below one,
	// ends the wait before its first read: the wait would time out without
	// ever looking at the machine. It converts only here, below the bound.
	d := millis(ms)
	if d <= 0 {
		return 0, fmt.Errorf("was given a timeout of %v ms: it must be at least 1ns", ms)
	}
	return d, nil
}

// pollInterval converts a call's pollMs option, the pause between two
// reads, refusing one that is not a positive number of milliseconds inside
// MaxInterval. A refused pollMs is not read as the default: the script asked
// for an interval, and silently polling at another one hides the mistake,
// such as a computed interval gone wrong or a typo.
func pollInterval(ms float64) (time.Duration, error) {
	if math.IsNaN(ms) {
		return 0, errors.New("was given a pollMs that is not a number (NaN)")
	}
	if ms <= 0 {
		return 0, fmt.Errorf("was given a pollMs of %v: it must be a positive number of milliseconds", ms)
	}
	// Bounded before the conversion, as waitTimeout's timeout is.
	// time.Duration(1e13) * time.Millisecond wraps negative, and a negative
	// pause is none, so the wait would read the machine at wire speed until
	// its timeout, which may be up to an hour. The outcome would stay right,
	// because the deadline clamp holds; the damage is to the PLC and its
	// network.
	if !(ms <= maxIntervalMillis) {
		return 0, fmt.Errorf(
			"was given a pollMs of %.0f, longer than the %v a handshake is allowed: check the units -- this is milliseconds",
			ms, MaxInterval)
	}
	// Below 1ms the conversion truncates to no pause at all.
	return max(millis(ms), minPollInterval), nil
}

// pollUntil reads w's address until the predicate holds or the wait runs
// out. The timeout is clamped to the time remaining before the block's
// deadline, so the deadline never fires mid-transaction, which would make
// the run persistent. A wait that runs out ends the run transient, unless
// the call passed { onTimeout: "persistent" }. Inside a cleanup block,
// which has no ending, a failed wait is recorded as the cleanup's failure
// instead (cleanupEvidence).
//
// The wait's end is one instant, and a read counts only if it starts and
// returns before it. A read that returns in time is evaluated, even when the
// end passes while the predicate runs. A reply that arrives at or after the
// end is the wait running out, whatever its value, because the machine did
// not confirm within the time the wait had (readWithin). No read starts at
// or after the end: its context would already be done.
func (e *Engine[UnifiedAddress]) pollUntil(rs *runState, w waitCall[UnifiedAddress]) (any, error) {
	timeout := w.timeout
	// One clock reading for both the clamp and the wait's end, so the wait
	// cannot end after the deadline because the scheduler paused between
	// two readings.
	start := pollNow()
	if !rs.deadline.IsZero() {
		// Compared after the margin, so a wait that would end inside the
		// margin before the deadline is clamped too.
		if clamped := clampWait(rs.deadline.Sub(start)); clamped < timeout {
			timeout = clamped
		}
	}

	// Each read is bounded by the wait's own end, not the run's deadline,
	// so a read that starts near the end and overruns ends the wait as a
	// transient timeout rather than as a persistent deadline stop. The
	// bound is exact: a read that can start before the end is never
	// skipped, even when the previous read was slow.
	waitEnds := start.Add(timeout)
	// The last read that answered without a reading, so a wait that runs out
	// names what the machine kept saying instead of only how long it took.
	var lastNoReading error
	ranOut := func(elapsed time.Duration, cause error) error {
		return e.waitRanOut(rs, w.describe, elapsed, w.persistent, cause)
	}
	for {
		value, cutOff, err := e.readWithin(rs, w.addr, waitEnds)
		if cutOff {
			// The machine did not answer within the time the wait had.
			return nil, ranOut(pollNow().Sub(start), lastNoReading)
		}
		switch {
		case err == nil:
			if w.pred(value) {
				return value, nil
			}
		case errors.Is(err, ErrPersistent):
			// The machine answered, and what it answered holds until
			// something changes at the machine. Waiting cannot clear it, so
			// the wait ends now with the binding's own error rather than
			// spending its timeout on a reading that will not come.
			return nil, err
		case errors.Is(err, ErrNoReading):
			// The machine answered without a reading in it, and the
			// condition is one that clears. That is a poll that did not
			// pass, not a fault: pause and read again.
			lastNoReading = err
		default:
			// A fault of the binding's own, such as the connection going
			// away. The wait is over, but it ends through waitRanOut so the
			// onTimeout the script asked for still decides the run, and the
			// message names the fault rather than reading as a plain
			// timeout.
			return nil, ranOut(pollNow().Sub(start), err)
		}
		elapsed := pollNow().Sub(start)
		if elapsed >= timeout {
			return nil, ranOut(elapsed, lastNoReading)
		}
		select {
		case <-rs.ctx.Done():
			// A cancellation ends the run as a deadline does; the run is
			// classed from the context, not from here.
			return nil, rs.ctx.Err()
		case <-pollAfter(min(w.poll, timeout-elapsed)):
		}
		// The last pause is cut to the wait's end, so after it the wait has
		// run out. A read started now would run on a context that is
		// already done.
		if elapsed := pollNow().Sub(start); elapsed >= timeout {
			return nil, ranOut(elapsed, lastNoReading)
		}
	}
}

// pollNow and pollAfter are the wait's clock. Tests replace them to check
// the intervals a wait asks for without depending on how late the
// scheduler wakes it.
var (
	pollNow   = time.Now
	pollAfter = time.After
)

// millis converts a script's milliseconds to a Duration, multiplying
// before the conversion, so a fractional value such as 0.5 is half a
// millisecond and not zero. Callers bound ms by MaxInterval first, which
// keeps the product far inside a Duration.
func millis(ms float64) time.Duration {
	return time.Duration(ms * float64(time.Millisecond))
}

// number reads a JS number out of an options object, in whichever Go type
// the runtime's reflection handed it back.
func number(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	}
	return 0, false
}

// clampWait leaves a margin so the wait ends strictly before the deadline,
// never on it: a deadline that fires mid-transaction is persistent, and the
// clamp exists so it never does. Close to the deadline the margin shrinks to
// half of what is left, so the wait still gets the other half. The result
// grows with the time left: a wait that fits must never be cut shorter
// because more time remained.
func clampWait(remaining time.Duration) time.Duration {
	const margin = 50 * time.Millisecond
	return max(remaining/2, remaining-margin)
}

// waitRanOut ends a wait that did not see what it was waiting for. In the
// script it records the wait_until ending.
//
// A cleanup has no ending to record, and setting rs.end there would refuse
// every operation after the throw as errEnded, before the block could hand
// the machine back. The dispatch boundary records the timeout as the
// cleanup's failure instead (cleanupEvidence), and the block carries on:
// a wait-for-idle followed by a reset has the reset as its point. The
// recorded failure still makes the run persistent, so a human looks at the
// machine.
// cause is what ended the wait, or nil when nothing but the clock did: the
// last read that answered with no reading, or the binding fault that cut the
// wait short. It is named in the message and wrapped, so a reader of the log
// and errors.Is both find it.
func (e *Engine[UnifiedAddress]) waitRanOut(
	rs *runState, describe string, elapsed time.Duration, persistent bool, cause error,
) error {
	took := elapsed.Round(time.Millisecond)
	var err error
	switch {
	case cause == nil:
		err = fmt.Errorf("wait_until timed out after %v on %s", took, describe)
	case errors.Is(cause, ErrNoReading):
		err = fmt.Errorf("wait_until timed out after %v on %s, and the last read returned no value: %w",
			took, describe, cause)
	default:
		err = fmt.Errorf("wait_until on %s ended after %v: %w", describe, took, cause)
	}
	if rs.cleanup {
		return err
	}
	if rs.finish(endWaitTimeout, describe) {
		rs.waitPersistent = persistent
		// The run reports the same sentence the script was thrown, so the
		// cause reaches the log rather than stopping at the script.
		rs.waitErr = err
	}
	return err
}

// waitOptions checks wait_until's options object and reports whether a wait
// that runs out ends persistent. An unknown option or onTimeout value is a
// wrong script, refused rather than read as the default, which would make a
// timeout silently transient. Validate applies the same check to literal
// options at deploy time (checkWaitOptions).
func waitOptions(opts map[string]any) (bool, error) {
	for key := range opts {
		if err := waitOptionKey(key); err != nil {
			return false, err
		}
	}
	return onTimeoutValue(opts["onTimeout"])
}

// waitOptionKey refuses an option wait_until does not take.
func waitOptionKey(key string) error {
	switch key {
	case "pollMs", "onTimeout":
		return nil
	default:
		return fmt.Errorf("was given the unknown option %q: it takes pollMs and onTimeout", key)
	}
}

// onTimeoutValue reads the onTimeout option; absent is transient.
func onTimeoutValue(v any) (bool, error) {
	switch v {
	case nil, "transient":
		return false, nil
	case "persistent":
		return true, nil
	default:
		return false, fmt.Errorf(`was given onTimeout %s: it must be "transient" or "persistent"`, describeOption(v))
	}
}

// describeOption names an option's value for an error message: a string
// quoted, anything else by its JavaScript kind only, in the words
// Validate uses for a literal (checkOnTimeoutLiteral). Formatting the value
// itself with %v would recurse forever on an object that contains itself,
// which kills the process.
func describeOption(v any) string {
	switch t := v.(type) {
	case string:
		return strconv.Quote(t)
	case bool:
		return "as a boolean"
	case int64, float64:
		return "as a number"
	case map[string]any:
		return "as an object"
	case []any:
		return "as an array"
	case func(goja.FunctionCall) goja.Value:
		return "as a function"
	default:
		return "as a value that is not a string"
	}
}
