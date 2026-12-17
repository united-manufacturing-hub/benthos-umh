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
	"strings"
)

// classify turns how the script ended into the outcome half of a Result.
// Whether the machine got the data is decided here; the cleanup that runs
// afterwards can only make a failure persistent.
//
// The case order is the precedence. success, error_not_ready and
// error_transient declare a fact about the machine, so they outrank a
// dead context, but only when the ending's own throw stopped the script
// (errors.Is(runErr, errEnded)): a script that caught the ending carried
// on, and the context decides. A wait timeout declares nothing about the
// machine, so the context decides it. Below the context, an ending
// outranks a fault, and a fault decides the outcome only when the script
// did not catch it, that is, when the run's error carries it.
func classify(ctx context.Context, rs *runState, runErr error) Result {
	switch {
	case rs.end == endSuccess && (errors.Is(runErr, errEnded) || ctx.Err() == nil):
		// The machine confirmed, and either the ending's throw is what
		// stopped the script or the run's clock is still alive: the
		// delivery stands either way, carrying the data the
		// acknowledgement path forwards.
		return Result{Outcome: Delivered, Data: rs.data}
	case (rs.end == endNotReady || rs.end == endTransient) && errors.Is(runErr, errEnded):
		// The declaration is a fact about the machine, the cancelled
		// context a fact about our own process, and the machine's fact
		// outranks ours once the ending's own throw stopped the
		// script. A script that caught the ending and was stopped by
		// the clock is not rescued: the interrupt, not errEnded, is
		// its run error, so the context case below decides it. The
		// cleanup that follows still demotes the run when it does not
		// finish, so the Transient the caller sees still means the
		// machine was handed back.
		return declared(rs)
	case ctx.Err() != nil:
		// The run's own clock ran out, so the script never finished. A
		// script that catches an ending carries on until the clock stops
		// it, and a caught success must not run onSuccess on a transaction
		// cut in half: it did not stop for the ending, so the case above
		// does not take it, however close the deadline and the ending
		// were. An operation the clock cut off is named, and is part of
		// the same stop, not a retryable machine fault. Only an error
		// that is the clock's own is recorded (fail), so a fault the
		// script caught, or one the binding returned on its own, never
		// appears here.
		//
		// A panic the run was carrying when the clock read its stop, such
		// as a binding call that blocked until the context died and then
		// blew up, is folded in beside the clock's own error: its stack is
		// the diagnosis a log needs, and errors.Is still finds the stop. A
		// panic outranks the recorded operation, because it names a bug
		// rather than an operation the clock merely cut off.
		what := "script stopped before it ended"
		if rs.end != endNone {
			what += " after an ending it did not stop for"
		}
		var bp *BindingPanicError
		var sp *ScriptPanicError
		switch {
		case errors.As(runErr, &bp):
			return failed(Persistent, fmt.Errorf("%s (%w): %w", what, bp, ctx.Err()))
		case errors.As(runErr, &sp):
			return failed(Persistent, fmt.Errorf("%s (%w): %w", what, sp, ctx.Err()))
		case rs.opErr != nil:
			return failed(Persistent, fmt.Errorf(
				"%s (%s failed: %w): %w", what, rs.opWhere, rs.opErr, ctx.Err()))
		}
		return failed(Persistent, fmt.Errorf("%s: %w", what, ctx.Err()))
	case rs.end == endNotReady, rs.end == endTransient, rs.end == endPersistent:
		return declared(rs)
	case rs.end == endWaitTimeout:
		what := rs.waitErr
		if what == nil {
			what = detailErr("wait_until timed out", rs.detail)
		}
		if rs.waitPersistent {
			return failed(Persistent, what)
		}
		return failed(Transient, what)
	case runErr != nil:
		// Something stopped the script. If it was an operation's fault,
		// the fault travels with the exception, uncaught or rethrown, and
		// errors.As finds it. A fault the script caught and carried on from
		// is not in the run's error, so it cannot decide the class: a script
		// that caught a flaky read and then hit a bug of its own is that
		// bug, not a retryable machine fault.
		var f *fault
		if errors.As(runErr, &f) {
			// The outcome follows the fault, not whether the script
			// returned it or a call threw it.
			if errors.Is(f.err, ErrPersistent) {
				return failed(Persistent, faultMessage(f))
			}
			return failed(Transient, faultMessage(f))
		}
		// A script fault: an uncaught exception, or a call to a name the
		// protocol does not offer. A fault the script caught does not
		// explain this, and saying so would send someone to the network.
		return failed(Persistent, runErr)
	default:
		return failed(Persistent, errors.New(
			"script ended without calling success, error_not_ready, error_transient or error_persistent"))
	}
}

// declared is the outcome of a run the script ended with error_not_ready,
// error_transient or error_persistent.
func declared(rs *runState) Result {
	switch rs.end {
	case endNotReady:
		return failed(Transient, detailErr("machine not ready", rs.detail))
	case endTransient:
		return failed(Transient, detailErr("script reported a transient fault", rs.detail))
	default:
		return failed(Persistent, detailErr("script reported a persistent fault", rs.detail))
	}
}

// faultMessage names the operation that failed, once. A binding that names
// the operation and the address in its own error, as the OPC UA one does so
// that a script catching the throw can tell which node it was, would
// otherwise have them said twice in the same line, which reads as two
// failures rather than one.
func faultMessage(f *fault) error {
	if rest, cut := strings.CutPrefix(f.err.Error(), f.where+": "); cut {
		return prefixedFault{msg: f.where + " failed: " + rest, err: f.err}
	}
	return fmt.Errorf("%s failed: %w", f.where, f.err)
}

// A prefixedFault carries a message of its own while errors.Is and
// errors.As still reach the binding's error underneath.
type prefixedFault struct {
	msg string
	err error
}

func (p prefixedFault) Error() string { return p.msg }
func (p prefixedFault) Unwrap() error { return p.err }

// failed builds the Result of a run that did not deliver.
func failed(outcome Outcome, err error) Result {
	return Result{Outcome: outcome, Err: err}
}

// detailErr renders an ending's optional detail argument.
func detailErr(what string, detail any) error {
	if detail == nil {
		return errors.New(what)
	}
	// JSON, not %v: a script can pass an object that contains itself, and
	// %v recurses on it until the Go runtime dies, which recover cannot stop.
	// Marshal runs here, with the engine held and no clock, so it must not
	// run a caller's code: a detail holds only what goja exports of its
	// own, because jsValue refuses a Go value, and with it a MarshalJSON
	// that could block, before the script sees it.
	if text, ok := detail.(string); ok {
		return fmt.Errorf("%s: %s", what, text)
	}
	b, err := json.Marshal(detail)
	if err != nil {
		return fmt.Errorf("%s: <detail that cannot be rendered: %w>", what, err)
	}
	return fmt.Errorf("%s: %s", what, b)
}

// String returns the outcome's name as the flow reads it: "unknown",
// "delivered", "transient" or "persistent".
func (o Outcome) String() string {
	switch o {
	case Unknown:
		return "unknown"
	case Delivered:
		return "delivered"
	case Transient:
		return "transient"
	case Persistent:
		return "persistent"
	default:
		return fmt.Sprintf("Outcome(%d)", uint8(o))
	}
}

// An OutcomeError is a run that did not deliver, as an error: build it from a
// Result whose Outcome is not Delivered. Its text starts with "handshake ended
// transient:" or "handshake ended persistent:", because a flow sees only the
// text and routes by that prefix. An outcome this package does not know reads
// as persistent, the conservative side, and so does Delivered, which is not a
// failure and has no OutcomeError of its own.
//
// Callers read Outcome for the class. errors.Is and errors.As reach the
// wrapped faults, Err and CleanupErr, and so do not name the class: a
// Transient OutcomeError whose fault is marked ErrPersistent still matches
// errors.Is(err, ErrPersistent).
type OutcomeError struct {
	Outcome    Outcome
	Err        error // Result.Err
	CleanupErr error // Result.CleanupErr
}

// Error renders the outcome, the fault and, when there is one, the cleanup
// that did not finish.
func (e *OutcomeError) Error() string {
	var b strings.Builder
	switch e.Outcome {
	case Transient, Persistent:
		b.WriteString("handshake ended " + e.Outcome.String() + ": ")
	default:
		b.WriteString("handshake ended persistent: unknown outcome " + e.Outcome.String() + ": ")
	}
	if e.Err != nil {
		b.WriteString(e.Err.Error())
	} else {
		b.WriteString("no error recorded")
	}
	if e.CleanupErr != nil {
		b.WriteString("; the machine's state is unknown: ")
		b.WriteString(e.CleanupErr.Error())
	}
	return b.String()
}

// Unwrap returns Err and CleanupErr, so errors.Is and errors.As reach the
// binding's own errors through either.
func (e *OutcomeError) Unwrap() []error {
	errs := make([]error, 0, 2)
	for _, err := range []error{e.Err, e.CleanupErr} {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}
