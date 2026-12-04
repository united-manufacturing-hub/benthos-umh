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

package opcua_plugin

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gopcua/opcua/ua"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// The handshake exists to survive a machine behaving badly, and opc-plc
// answers correctly by design. These drive the real script through the
// real engine, the real binding and a real socket into a server that
// refuses, stalls and drops.
//
// Each scenario asserts twice. What the output did with the message, and
// that the fault actually fired -- on the handle the arm method returned,
// which is the only witness: a fault that silently failed to arm would
// otherwise read as a fault the handshake handled.

// TestFault_AWriteTheMachineNeverApplies is the reason the read-back rule
// exists. The machine answers Good and keeps its old value, so only reading
// it back finds out, and the message must not be acknowledged.
func TestFault_AWriteTheMachineNeverApplies(t *testing.T) {
	srv, node := startFaultServer(t, "Setpoint", int32(7))
	hook, hits := acceptWriteNeverApply()
	srv.Behave(node, hook)

	err := runFaultHandshake(t, srv, handshake.Config{
		Script: `
			const SETPOINT = { nodeId: "` + node.ID() + `", dataType: "Int32" };
			opcua.write(SETPOINT, 4200);
			if (opcua.read(SETPOINT) !== 4200) {
				return opcua.error_persistent("the machine did not take the setpoint");
			}
			return opcua.success({});
		`,
		MaxScriptRuntime: 5 * time.Second,
		PollInterval:     50 * time.Millisecond,
	}, map[string]any{})

	assertOutcome(t, err, "persistent")
	// The error has to carry the script's own detail. Without it, a run
	// that failed persistent for any other reason -- a write the binding
	// refused, a read that did not convert -- would pass as the read-back
	// catching the machine.
	if err != nil && !strings.Contains(err.Error(), "the machine did not take the setpoint") {
		t.Errorf("the failure should be the script's read-back detail, got %v", err)
	}
	assertHookRan(t, hits, "the write-never-applies hook on Setpoint")
}

// TestFault_AReadTheMachineRefuses is the classification the whole outcome
// model turns on. The same shape of refusal carries both answers, and the
// status code is the only thing that separates a message worth retrying
// from one that must be parked.
func TestFault_AReadTheMachineRefuses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status ua.StatusCode
		want   string
	}{
		{"a machine that may answer next time", ua.StatusBadCommunicationError, "transient"},
		{"a node that does not exist", ua.StatusBadNodeIDUnknown, "persistent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, node := startFaultServer(t, "Ready", true)
			hook, hits := refuseRead(t, tc.status)
			srv.Behave(node, hook)

			err := runFaultHandshake(t, srv, handshake.Config{
				Script: `
					opcua.read({ nodeId: "` + node.ID() + `" });
					return opcua.success({});
				`,
				MaxScriptRuntime: 5 * time.Second,
				PollInterval:     50 * time.Millisecond,
			}, map[string]any{})

			assertOutcome(t, err, tc.want)
			// The error has to name the status the machine answered with,
			// in the spelling the specification uses, because that is the
			// name the user searches for and the name acceptStatusCodes
			// takes. Without this, a binding that ignored the status
			// entirely still failed the run -- the empty value would not
			// convert -- and the scenario passed for a reason that has
			// nothing to do with what it is testing. A mutation proved
			// exactly that.
			if name := statusName(tc.status); err != nil && !strings.Contains(err.Error(), name) {
				t.Errorf("the failure should name %s, got %v", name, err)
			}
			assertHookRan(t, hits, "the read-refusing hook on Ready")
		})
	}
}

// TestFault_AMachineThatConfirmsLate is the ordinary case wait_until exists
// for, and the one a fixture whose flag is already up never reaches. The
// machine is working; it is just not finished yet.
func TestFault_AMachineThatConfirmsLate(t *testing.T) {
	srv, node := startFaultServer(t, "Loaded", true)
	// The 500ms window starts at the first read the hook answers, not when
	// it is installed: a stall between the two must not eat the window and
	// let the first read see the flag already up. start is that first read,
	// so connection time does not count towards the wait, and lowered
	// records that the hook really answered with the flag down.
	//
	// This window is a clock rather than a channel the scenario closes,
	// unlike the package's own specs. The flag has to come up while the
	// engine is inside its own wait, and the scenario is blocked in
	// runHandshake for all of that wait, so there is no point at which it
	// could close a channel. The engine owns the timing here, and the window
	// is what it has to outlast. A stall of the scenario's goroutine can only
	// make waited larger, never smaller, so it cannot fail a correct run.
	var hits, lowered, firstRead atomic.Int64
	arm := func() {
		srv.Behave(node, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue {
				hits.Add(1)
				now := time.Now().UnixNano()
				firstRead.CompareAndSwap(0, now)
				if time.Duration(now-firstRead.Load()) < 500*time.Millisecond {
					lowered.Add(1)
					return faultopcua.Reading(false)
				}
				return nil // then the value the node really holds
			},
		})
	}

	err := runFaultHandshakeArmed(t, srv, handshake.Config{
		Script: `
			opcua.wait_until({ nodeId: "` + node.ID() + `" }, v => v === true, 5000, { pollMs: 50 });
			return opcua.success({});
		`,
		MaxScriptRuntime: 10 * time.Second,
		PollInterval:     50 * time.Millisecond,
	}, map[string]any{}, arm)

	assertOutcome(t, err, "delivered")
	if lowered.Load() == 0 {
		t.Error("no read saw the flag down, so the scenario never waited for it")
	}
	if first := firstRead.Load(); first != 0 {
		if waited := time.Since(time.Unix(0, first)); waited < 400*time.Millisecond {
			t.Errorf("the run finished %v after its first read, so it never waited for the flag", waited)
		}
	}
	assertHookRan(t, &hits, "the late-flag hook on Loaded")
}

// TestFault_AMachineThatAnswersTooLate is the deadline. The machine answers
// correctly throughout, so nothing is wrong with it except the clock, and
// the run has to end on its own timing rather than on the machine's.
func TestFault_AMachineThatAnswersTooLate(t *testing.T) {
	srv, node := startFaultServer(t, "Ready", true)
	hook, hits := answerLate(t, srv, 3*time.Second)
	srv.Behave(node, hook)

	// start is taken just before the message runs, so connection setup and
	// compiling the script do not count towards the deadline.
	var start time.Time
	err := runFaultHandshakeArmed(t, srv, handshake.Config{
		Script: `
			opcua.read({ nodeId: "` + node.ID() + `" });
			return opcua.success({});
		`,
		MaxScriptRuntime: 700 * time.Millisecond,
		PollInterval:     50 * time.Millisecond,
	}, map[string]any{}, func() { start = time.Now() })

	assertOutcome(t, err, "persistent")
	if waited := time.Since(start); waited > 2500*time.Millisecond {
		t.Errorf("the run took %v, so it waited on the machine rather than on its own deadline", waited)
	}
	assertHookRan(t, hits, "the late-answer hook on Ready")
}

// TestFault_TheSessionDropsOnTheCommittingWrite is the half-state onError
// exists for. The write reached the machine, the socket died before any
// answer, and nobody can now say whether it landed.
func TestFault_TheSessionDropsOnTheCommittingWrite(t *testing.T) {
	srv, node := startFaultServer(t, "Apply", false)
	hook, hits, cutDone := cutHook()
	srv.Behave(node, hook)

	err := runFaultHandshake(t, srv, handshake.Config{
		Script: `
			opcua.write({ nodeId: "` + node.ID() + `", dataType: "Boolean" }, true);
			return opcua.success({});
		`,
		MaxScriptRuntime: 5 * time.Second,
		PollInterval:     50 * time.Millisecond,
	}, map[string]any{})

	// Without an onError there is nothing that could leave the machine in a
	// known state, and a dropped session is a machine that may answer next
	// time, so the message goes back to the flow to be retried.
	assertOutcome(t, err, "transient")
	assertHookRan(t, hits, "the session-dropping hook on Apply")
	// Neither assertion here needs the fence today: hits is written before
	// the cut, and Cuts is interlocked by the proxy's own lock. It is here
	// so that an assertion added after the cut is safe by construction
	// rather than by whoever adds it noticing.
	awaitHook(t, cutDone, "the session-dropping hook on Apply")
	if n := srv.Cuts(); n == 0 {
		t.Error("no connection was closed, so the run failed for some other reason")
	}
}

// startFaultServer brings up a fault server holding one node, and hands back
// the handle to it. The handle is the thing a fault is armed against and the
// thing the script addresses, so there is no name to spell differently
// between the two.
func startFaultServer(t *testing.T, name string, value any) (*faultopcua.Server, *faultopcua.Variable) {
	t.Helper()
	srv := faultopcua.New(t)
	node := srv.AddVariable(name, value)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("start fault server: %v", err)
	}
	// New has already registered srv.Close with t.Cleanup, but that
	// registration is the oldest one there is, so LIFO runs it after the
	// connection's close -- the wrong way round. runFaultHandshake
	// registers the copy that has to go first; see the note there.
	return srv, node
}

// runFaultHandshake drives one message down the path a deployed config
// takes: the output's own handshake entry, the engine, the binding, and a
// gopcua client on a real socket.
func runFaultHandshake(t *testing.T, srv *faultopcua.Server, cfg handshake.Config, msg map[string]any) error {
	t.Helper()
	return runFaultHandshakeArmed(t, srv, cfg, msg, nil)
}

// runFaultHandshakeArmed is runFaultHandshake with arm called once the
// client has connected and the engine is built, just before the message
// runs, for a fault or a measurement whose timing starts when it is armed.
func runFaultHandshakeArmed(t *testing.T, srv *faultopcua.Server, cfg handshake.Config, msg map[string]any, arm func()) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	conn := &OPCUAConnection{
		Endpoint:      srv.Endpoint(),
		Insecure:      true,
		DirectConnect: true,
		Log:           service.MockResources().Logger(),
	}
	if err := conn.connect(ctx); err != nil {
		t.Fatalf("connect to the fault server at %s: %v", srv.Endpoint(), err)
	}
	// The server closes BEFORE the connection, and LIFO makes that the
	// reverse of how these read. gopcua's server runs one service loop, so
	// a fault still holding it also holds this connection's CloseSession,
	// and the client then waits out its 10s default RequestTimeout. The
	// server's own close releases the held handler, which is why it has to
	// go first.
	//
	// New has already registered its own Close, at creation time, which
	// LIFO therefore runs last of all. The copy registered here runs
	// first, ahead of the connection's close, and New's runs again
	// afterwards, which Close tolerates.
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	t.Cleanup(func() { _ = srv.Close() })

	engine, err := handshake.New(cfg, newBinding(conn))
	if err != nil {
		t.Fatalf("build the handshake engine: %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })

	if arm != nil {
		arm()
	}

	out := &OPCUAOutput{OPCUAConnection: conn, handshakeEngine: engine}
	return out.runHandshake(ctx, structuredMessage(msg))
}

// assertOutcome reads the outcome off the error the output hands the flow,
// which is the only place the class appears -- an output is a sink, so the
// class travels as a prefix on an error. A benthos output terminates a
// pipeline and has no downstream, so there is nowhere else for it to go.
func assertOutcome(t *testing.T, err error, want string) {
	t.Helper()
	switch want {
	case "delivered":
		if err != nil {
			t.Errorf("the run should have delivered, got %v", err)
		}
	default:
		if err == nil {
			t.Errorf("the run should have ended %s, but the message was acknowledged", want)
			return
		}
		if !outcomeIs(err, want) {
			t.Errorf("the run should have ended %s, got %v", want, err)
		}
	}
}

// assertHookRan is the second half of every scenario. A hook that silently
// failed to run reads exactly like a machine the client handled, and the
// scenario then proves nothing about what it is named for. what names the
// hook in the failure message, because a counter carries no node or kind the
// test can read.
//
// The counter says the hook ran, not that the node misbehaved, because every
// hook below increments it as its first statement on every path. That is the
// rule faultopcua's doc.go states: a counter inside the misbehaving branch
// says only that the branch was reached. Where a scenario needs more than
// "the hook ran" -- that the flag was really down, that a socket really
// closed -- it asserts that separately.
func assertHookRan(t *testing.T, hits *atomic.Int64, what string) {
	t.Helper()
	if hits.Load() == 0 {
		t.Errorf("%s never ran, so this scenario proved nothing", what)
	}
}

// rejectGood fails the test when a refusing hook is handed a status that is
// not a refusal. A hook built that way answers honestly, the scenario passes,
// and it proves nothing about the refusal it is named for -- the exact
// failure the counter beside it exists to catch. The old fault constructors
// checked this and the hook API cannot, so the helpers do.
func rejectGood(t *testing.T, who string, status ua.StatusCode) {
	t.Helper()
	// Good is both severity bits clear, the top two. Uncertain and Bad are
	// not Good.
	const severity ua.StatusCode = 0xC0000000
	if status&severity == 0 {
		t.Fatalf("%s: status must not be Good, got %v", who, status)
	}
}

// The hooks below are the misbehaviours these scenarios drive the handshake
// against. Each returns the Behavior to hand to Server.Behave and the counter
// the scenario asserts on, and each increments that counter as its first
// statement.

// acceptWriteNeverApply answers a write Good and leaves the node holding its
// old value, as some controllers do in a state that does not take the
// parameter. Only a read-back finds it.
func acceptWriteNeverApply() (faultopcua.Behavior, *atomic.Int64) {
	var hits atomic.Int64
	return faultopcua.Behavior{
		Write: func(_ *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
			hits.Add(1)
			return ua.StatusOK, true // answered Good, stored nothing
		},
	}, &hits
}

// refuseRead answers a read with status instead of a value.
func refuseRead(t *testing.T, status ua.StatusCode) (faultopcua.Behavior, *atomic.Int64) {
	t.Helper()
	rejectGood(t, "refuseRead", status)
	var hits atomic.Int64
	return faultopcua.Behavior{
		Read: func(_ *faultopcua.Conn) *ua.DataValue {
			hits.Add(1)
			return faultopcua.Status(status)
		},
	}, &hits
}

// refuseWrite answers a write with status and changes nothing.
func refuseWrite(t *testing.T, status ua.StatusCode) (faultopcua.Behavior, *atomic.Int64) {
	t.Helper()
	rejectGood(t, "refuseWrite", status)
	var hits atomic.Int64
	return faultopcua.Behavior{
		Write: func(_ *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
			hits.Add(1)
			return status, true
		},
	}, &hits
}

// answerLate answers reads and writes correctly, but delay late. It selects
// on Done as well, so a request it is holding when the server closes is let
// go: a write released that way is answered BadServerHalted and not stored,
// because the store itself refuses once the server is closing.
func answerLate(t *testing.T, srv *faultopcua.Server, delay time.Duration) (faultopcua.Behavior, *atomic.Int64) {
	t.Helper()
	if delay <= 0 {
		t.Fatalf("answerLate: delay must be positive, got %v; a hook that is not late tests nothing", delay)
	}
	var hits atomic.Int64
	hold := func() {
		select {
		case <-time.After(delay):
		case <-srv.Done():
		}
	}
	return faultopcua.Behavior{
		Read: func(_ *faultopcua.Conn) *ua.DataValue {
			hits.Add(1)
			hold()
			return nil // then the value the node really holds
		},
		Write: func(_ *faultopcua.Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
			hits.Add(1)
			hold()
			return ua.StatusOK, false // then store it, as an honest server would
		},
	}, &hits
}

// flapValue alternates the node between other and its real value on every
// read, starting with other, as a machine with two controllers does.
func flapValue(other any) (faultopcua.Behavior, *atomic.Int64) {
	var reads atomic.Int64
	return faultopcua.Behavior{
		Read: func(_ *faultopcua.Conn) *ua.DataValue {
			// The counter is also the phase, which keeps the increment
			// first: odd reads answer other, so the flag is down on the
			// first read and the wait has to come back for another.
			if reads.Add(1)%2 == 1 {
				return faultopcua.Reading(other)
			}
			return nil
		},
	}, &reads
}

// serveInstead answers served instead of the node's value on every read, so
// a flag the script waits for never comes up.
func serveInstead(served any) (faultopcua.Behavior, *atomic.Int64) {
	var hits atomic.Int64
	return faultopcua.Behavior{
		Read: func(_ *faultopcua.Conn) *ua.DataValue {
			hits.Add(1)
			return faultopcua.Reading(served)
		},
	}, &hits
}

// awaitHook waits for a hook that cuts to finish, which a scenario must do
// before reading anything the hook wrote after the cut.
func awaitHook(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s never finished", what)
	}
}

// The scenarios below are UAT cases of the handshake package re-run against a
// real machine; each names the handshake test it re-runs. The point is that
// the same situation then has two witnesses: the fake machine in handshake/uat_test.go, which
// answers from a plan, and a server on a socket, which answers from its own
// state. A fake that quietly disagrees with a real server is the most
// expensive kind of test there is, and the only way to find one is to run
// both.
//
// The UAT cases NOT re-run here are the ones about the engine rather than
// the machine: an uncaught exception, a script with no ending, a script that
// catches its own ending, nothing carrying between runs, a config refused at
// deploy time. A real server cannot say anything about those.

// The machine is never ready. The wait runs out, and
// what that means is the script's to declare -- try again later by default,
// park it when the script knows the flag is never coming.
//
// See handshake.TestUAT02_NeverReadyIsTransient and
// handshake.TestUAT03_NeverReadyOnTimeoutPersistent.
func TestFault_AMachineThatIsNeverReady(t *testing.T) {
	for _, tc := range []struct {
		name      string
		onTimeout string
		want      string
	}{
		{"by default the message is worth retrying", "", "transient"},
		{"the script knows better and says so", `, { onTimeout: "persistent" }`, "persistent"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, node := startFaultServer(t, "Ready", true)
			// The flag never comes up at all, which is what this scenario is
			// named for; there is no window for the wait to outlast.
			hook, hits := serveInstead(false)
			srv.Behave(node, hook)

			err := runFaultHandshake(t, srv, handshake.Config{
				Script: `
					opcua.wait_until({ nodeId: "` + node.ID() + `" }, v => v === true, 300` +
					tc.onTimeout + `);
					return opcua.success({});
				`,
				MaxScriptRuntime: 5 * time.Second,
				PollInterval:     50 * time.Millisecond,
			}, map[string]any{})

			assertOutcome(t, err, tc.want)
			assertHookRan(t, hits, "the never-ready hook on Ready")
		})
	}
}

// The machine refuses the committing write. Whether the
// message can be retried is the status code's to say, and this is the
// commonest persistent fault a plant produces -- a value the machine will
// not take. A simulator never produces it, because a simulator takes
// everything.
//
// See handshake.TestUAT06_CommitWriteFailsPersistent and
// handshake.TestUAT07_CommitWriteFailsUnmarked.
func TestFault_TheMachineRefusesTheCommittingWrite(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status ua.StatusCode
		want   string
	}{
		{"a value this machine will never accept", ua.StatusBadTypeMismatch, "persistent"},
		{"a machine that is briefly unreachable", ua.StatusBadCommunicationError, "transient"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, node := startFaultServer(t, "Setpoint", int32(0))
			hook, hits := refuseWrite(t, tc.status)
			srv.Behave(node, hook)

			err := runFaultHandshake(t, srv, handshake.Config{
				Script: `
					opcua.write({ nodeId: "` + node.ID() + `", dataType: "Int32" }, 4200);
					return opcua.success({});
				`,
				MaxScriptRuntime: 5 * time.Second,
				PollInterval:     50 * time.Millisecond,
			}, map[string]any{})

			assertOutcome(t, err, tc.want)
			assertHookRan(t, hits, "the write-refusing hook on Setpoint")
		})
	}
}

// The flag flaps. Two controllers, or a machine that raises a flag
// and drops it again, so one read says done and the next says not. A
// handshake that confirms on a single read believes the first answer it
// likes; wait_until's predicate has to hold on the read that satisfies it.
//
// See handshake.TestUAT19_FlappingFlagReadSkew.
func TestFault_AFlagThatFlaps(t *testing.T) {
	srv, node := startFaultServer(t, "Loaded", true)
	hook, reads := flapValue(false)
	srv.Behave(node, hook)

	err := runFaultHandshake(t, srv, handshake.Config{
		Script: `
			opcua.wait_until({ nodeId: "` + node.ID() + `" }, v => v === true, 3000, { pollMs: 20 });
			return opcua.success({});
		`,
		MaxScriptRuntime: 10 * time.Second,
		PollInterval:     20 * time.Millisecond,
	}, map[string]any{})

	// A flapping flag is still up half the time, so the wait is satisfied.
	// What this scenario pins is that it is satisfied by a read that saw
	// the flag up, rather than by a stale or skipped one.
	assertOutcome(t, err, "delivered")
	assertHookRan(t, reads, "the flapping hook on Loaded")

	// Asserting "delivered" alone would pass against a flag that never
	// flapped at all, so count the reads: the flag is down on the first one
	// and the wait has to come back for another. One read means the
	// scenario never exercised the flapping it is named for. The hook counts
	// every read it answered, which is the same count.
	if n := reads.Load(); n < 2 {
		t.Errorf("the flag was read %d time(s); the wait was satisfied without ever seeing it down", n)
	}
}

// outcomeIs reads the outcome class off the error the output hands the flow.
//
// It matches the prefix, not the whole string. The text of a
// handshake.OutcomeError starts with the class ("handshake ended transient:
// ..."), and everything after it is the fault's detail, which the script
// partly writes. Matching anywhere in the string would let a run that ended
// transient satisfy a "persistent" assertion whenever the detail contained
// the word, which is exactly the direction a misclassification regression
// takes. TestOutcomeIs_ReadsTheClassAndNotTheDetail checks both.
func outcomeIs(err error, want string) bool {
	return err != nil && strings.HasPrefix(err.Error(), "handshake ended "+want+":")
}

func TestOutcomeIs_ReadsTheClassAndNotTheDetail(t *testing.T) {
	transientRunWithAMisleadingDetail := errors.New(
		"handshake ended transient: script reported a transient fault: the machine reports a persistent refusal")
	if outcomeIs(transientRunWithAMisleadingDetail, "persistent") {
		t.Error("a transient run satisfied a persistent assertion because its detail said the word")
	}
	if !outcomeIs(transientRunWithAMisleadingDetail, "transient") {
		t.Error("a transient run did not satisfy a transient assertion")
	}
	if outcomeIs(nil, "persistent") {
		t.Error("a delivered run satisfied a persistent assertion")
	}
}
