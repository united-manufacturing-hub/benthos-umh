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

package faultopcua

import (
	"fmt"
	"sync"
	"time"

	"github.com/gopcua/opcua/ua"
)

// A Fault is one armed misbehavior. The method that armed it returns it, and
// the test asserts that it fired: a fault that failed to inject looks exactly
// like a fault the client handled.
type Fault struct {
	kind faultKind

	// node is the node's StringID, e.g. "Setpoint" rather than
	// "ns=2;s=Setpoint".
	node string

	status  ua.StatusCode // RefuseWrite's and RefuseRead's answer
	delay   time.Duration // how late AnswerLate answers
	after   time.Duration // how long RaiseFlagLate serves its value, from armedAt
	served  any           // the value FlapValue and RaiseFlagLate answer instead of the node's
	armedAt time.Time

	// flap is FlapValue's phase. It is per fault, so two flapping nodes
	// alternate independently.
	flap bool

	// ns is the namespace the fault is armed in; nil if it was never armed.
	ns *faultNamespace

	// disarmed is closed by Disarm, and releases a request that
	// NeverAnswer or AnswerLate is holding.
	disarmed   chan struct{}
	disarmOnce sync.Once

	mu   sync.Mutex
	hits int
}

// Fired reports whether the fault took effect at least once.
func (f *Fault) Fired() bool { return f.Count() > 0 }

// Count is how many times the fault took effect.
func (f *Fault) Count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits
}

// Disarm stops the fault, leaving an honest machine and freeing the node for
// another fault. A request the fault is holding is answered at once:
// AnswerLate's with the real answer, NeverAnswer's with BadServerHalted. The
// count is kept, so a test can disarm and still assert that the fault fired.
func (f *Fault) Disarm() {
	if f.ns == nil {
		return // never armed
	}
	f.disarmOnce.Do(func() { close(f.disarmed) })
	f.ns.mu.Lock()
	defer f.ns.mu.Unlock()
	// A fault armed on the node after this one was disarmed is not ours
	// to remove.
	if f.ns.faults[f.node] == f {
		delete(f.ns.faults, f.node)
	}
}

// tookEffect records one request the fault answered.
func (f *Fault) tookEffect() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hits++
}

// toggle flips the flap phase under f.mu and returns it. gopcua reads
// monitored items from its own goroutine, concurrently with the service loop.
func (f *Fault) toggle() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.flap = !f.flap
	return f.flap
}

// The arm methods below each take the node and the fault's own parameters.
// An arm method that refuses its arguments calls Fatalf on the test passed to
// New, so call it from that test's goroutine, not from a subtest or another
// goroutine.

// AcceptWriteNeverApply answers a write with Good and leaves the node holding
// its old value, as some controllers do in a state that does not take the
// parameter. Only a read-back finds it.
func (s *Server) AcceptWriteNeverApply(v *Variable) *Fault {
	s.t.Helper()
	return s.arm(v, &Fault{kind: faultAcceptWriteNeverApply})
}

// RefuseWrite answers a write with status and changes nothing. status must
// not be Good.
func (s *Server) RefuseWrite(v *Variable, status ua.StatusCode) *Fault {
	s.t.Helper()
	if isGood(status) {
		return s.refuse("faultopcua: RefuseWrite: status must not be Good, got %v", status)
	}
	return s.arm(v, &Fault{kind: faultRefuseWrite, status: status})
}

// RefuseRead answers a read with status instead of a value. status must not
// be Good.
func (s *Server) RefuseRead(v *Variable, status ua.StatusCode) *Fault {
	s.t.Helper()
	if isGood(status) {
		return s.refuse("faultopcua: RefuseRead: status must not be Good, got %v", status)
	}
	return s.arm(v, &Fault{kind: faultRefuseRead, status: status})
}

// RefuseReadFor answers a read with status for after, then lets the real
// value through: a status the server clears by itself, such as
// BadWaitingForInitialData before the first value arrives from the device.
// RefuseRead is the same answer with no end to it. status must not be Good
// and after must be positive.
func (s *Server) RefuseReadFor(v *Variable, status ua.StatusCode, after time.Duration) *Fault {
	s.t.Helper()
	if isGood(status) {
		return s.refuse("faultopcua: RefuseReadFor: status must not be Good, got %v", status)
	}
	if after <= 0 {
		return s.refuse("faultopcua: RefuseReadFor: after must be positive, got %v", after)
	}
	return s.arm(v, &Fault{kind: faultRefuseReadFor, status: status, after: after})
}

// FlapValue alternates the node between other and its real value on every
// read, starting with other, as a machine with two controllers does.
func (s *Server) FlapValue(v *Variable, other any) *Fault {
	s.t.Helper()
	return s.arm(v, &Fault{kind: faultFlapValue, served: other})
}

// AnswerLate answers reads and writes correctly, but delay late. A write it
// is holding when the server closes is answered BadServerHalted and not
// stored. delay must be positive.
func (s *Server) AnswerLate(v *Variable, delay time.Duration) *Fault {
	s.t.Helper()
	if delay <= 0 {
		return s.refuse("faultopcua: AnswerLate: delay must be positive, got %v", delay)
	}
	return s.arm(v, &Fault{kind: faultAnswerLate, delay: delay})
}

// NeverAnswer does not answer reads or writes until the fault is disarmed or
// the server closes.
func (s *Server) NeverAnswer(v *Variable) *Fault {
	s.t.Helper()
	return s.arm(v, &Fault{kind: faultNeverAnswer})
}

// RaiseFlagLate answers until instead of the node's value for after, then
// lets the real value through: a machine that confirms late rather than
// never. after must be positive.
func (s *Server) RaiseFlagLate(v *Variable, until any, after time.Duration) *Fault {
	s.t.Helper()
	if after <= 0 {
		return s.refuse("faultopcua: RaiseFlagLate: after must be positive, got %v", after)
	}
	return s.arm(v, &Fault{kind: faultRaiseFlagLate, served: until, after: after})
}

// DropSession closes the client's connection when it touches the node. On a
// write, the value is never stored, but the client cannot tell whether the
// write landed.
func (s *Server) DropSession(v *Variable) *Fault {
	s.t.Helper()
	return s.arm(v, &Fault{kind: faultDropSession})
}

// arm publishes f against v's node and returns it. f must be complete: once
// it is in the map, the request handlers can read it.
//
// A node holds one armed fault. Arming a second fails the test, because
// replacing the first would leave it in the caller's hand, never firing.
func (s *Server) arm(v *Variable, f *Fault) *Fault {
	s.t.Helper()
	if v == nil {
		return s.refuse("faultopcua: %s: nil Variable", f.kind)
	}
	if v.ns != s.ns {
		return s.refuse("faultopcua: %s: the Variable was not added by this Server", f.kind)
	}
	f.node = v.id.StringID()
	f.ns = s.ns
	f.armedAt = time.Now()
	f.disarmed = make(chan struct{})
	s.ns.mu.Lock()
	other := s.ns.faults[f.node]
	if other == nil {
		s.ns.faults[f.node] = f
	}
	s.ns.mu.Unlock()
	if other != nil {
		return s.refuse("faultopcua: %s: %q already has %s armed; Disarm it first",
			f.kind, f.node, other.kind)
	}
	return f
}

// refuse fails the test, and returns an unarmed fault for a TB whose Fatalf
// returns.
func (s *Server) refuse(format string, args ...any) *Fault {
	s.t.Helper()
	s.t.Fatalf(format, args...)
	return &Fault{}
}

// isGood reports whether status is Good: both severity bits, the top two,
// are clear. Uncertain and Bad statuses are not Good.
func isGood(status ua.StatusCode) bool {
	const severity ua.StatusCode = 0xC0000000
	return status&severity == 0
}

func (k faultKind) String() string {
	switch k {
	case faultAcceptWriteNeverApply:
		return "AcceptWriteNeverApply"
	case faultRefuseWrite:
		return "RefuseWrite"
	case faultRefuseRead:
		return "RefuseRead"
	case faultRefuseReadFor:
		return "RefuseReadFor"
	case faultFlapValue:
		return "FlapValue"
	case faultAnswerLate:
		return "AnswerLate"
	case faultNeverAnswer:
		return "NeverAnswer"
	case faultDropSession:
		return "DropSession"
	case faultRaiseFlagLate:
		return "RaiseFlagLate"
	default:
		return fmt.Sprintf("faultKind(%d)", uint8(k))
	}
}
