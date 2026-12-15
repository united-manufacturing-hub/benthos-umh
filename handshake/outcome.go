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
// The order of the cases is the precedence, and its exception is the
// endings that declare a fact about the machine: a success, the
// machine's own confirmation, and a transient ending, the script's
// declaration that the machine is ready to be asked again. Such a
// declaration outranks the context when the ending's own throw stopped
// the script, because a fact about the machine outranks a fact about
// our own process once the machine fact exists. A deadline that lands
// in the same instant behaves the same way: the ending's throw, not
// the clock, is what stopped the script. The throw must be what
// stopped it (errors.Is(runErr, errEnded)): a script that merely caught
// the ending carried on, and the clock that stopped that run still
// decides. A wait timeout declares nothing about the machine: it is a
// fact about the clock, not the machine, so the context case decides
// it. The context decides every run without a declared fact: a run
// whose own clock ran out is never a delivery, however it ended on
// the way -- the ending functions abort by throwing, a throw is
// catchable, and an ending decides the outcome only when the script
// stopped for it. Below that, an explicit ending outranks a binding
// fault, because a script that reached an ending caught whatever
// failed and chose how to finish. A fault decides the outcome on its
// own only when the script did not catch it, that is, when the run's
// error carries it.
func classify(ctx context.Context, rs *runState, runErr error) Result {
	switch {
	case rs.end == endSuccess && (errors.Is(runErr, errEnded) || ctx.Err() == nil):
		// The machine confirmed, and either the ending's throw is what
		// stopped the script or the run's clock is still alive: the
		// delivery stands either way, carrying the data the
		// acknowledgement path forwards.
		return Result{Outcome: Delivered, Data: rs.data}
	case rs.end == endNotReady && errors.Is(runErr, errEnded):
		// The declaration is a fact about the machine, the cancelled
		// context a fact about our own process, and the machine's fact
		// outranks ours once the ending's own throw stopped the
		// script. A script that caught the ending and was stopped by
		// the clock is not rescued: the interrupt, not errEnded, is
		// its run error, so the context case below decides it. The
		// cleanup that follows still demotes the run when it does not
		// finish, so the Transient the caller sees still means the
		// machine was handed back.
		return failed(Transient, detailErr("machine not ready", rs.detail))
	case rs.end == endTransient && errors.Is(runErr, errEnded):
		// The same rescue, for the fault the script reported: the
		// declaration stands however our own process's clock ended.
		return failed(Transient, detailErr("script reported a transient fault", rs.detail))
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
		what := "script stopped before it ended"
		if rs.end != endNone {
			what += " after an ending it did not stop for"
		}
		if rs.opErr != nil {
			return failed(Persistent, fmt.Errorf(
				"%s (%s failed: %w): %w", what, rs.opWhere, rs.opErr, ctx.Err()))
		}
		return failed(Persistent, fmt.Errorf("%s: %w", what, ctx.Err()))
	case rs.end == endNotReady:
		return failed(Transient, detailErr("machine not ready", rs.detail))
	case rs.end == endTransient:
		return failed(Transient, detailErr("script reported a transient fault", rs.detail))
	case rs.end == endPersistent:
		return failed(Persistent, detailErr("script reported a persistent fault", rs.detail))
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
