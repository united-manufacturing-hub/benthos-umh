// Copyright 2026 UMH Systems GmbH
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

package faulteip

import (
	"fmt"
	"slices"
	"sync"
)

// A Fault is one armed misbehavior. The method that armed it returns it, and
// the test asserts that it fired: a fault that failed to inject looks exactly
// like a fault the client handled.
type Fault struct {
	kind faultKind
	srv  *Server

	mu   sync.Mutex
	hits int
}

type faultKind int

const (
	faultRefuseForwardOpen faultKind = iota + 1
	faultRefuseLargeForwardOpen
	faultFailForwardOpenEncapsulation
	faultTruncateForwardOpenReply
	faultNeverAnswerForwardOpen
	faultDropOnForwardOpen
	faultNeverAnswerRegisterSession
	faultRefuseRegisterSession
	faultDropOnGetAttribute
)

// slot is the request a fault answers in place of the honest server. One slot
// holds at most one fault.
type slot int

const (
	slotRegisterSession slot = iota + 1
	slotForwardOpen
	slotGetAttribute
)

// kindInfo is what the server needs to know about a fault kind: its name, the
// request it answers, and, for a Forward Open fault, which variants. Every
// kind has a row in kinds; a kind without one panics when it is armed.
type kindInfo struct {
	name string
	slot slot
	// services are the Forward Open variants the fault answers; nil means
	// every request in the slot
	services []byte
}

var kinds = map[faultKind]kindInfo{
	faultRefuseForwardOpen:            {name: "RefuseForwardOpen", slot: slotForwardOpen},
	faultRefuseLargeForwardOpen:       {name: "RefuseLargeForwardOpen", slot: slotForwardOpen, services: []byte{serviceLargeFwdOpen}},
	faultFailForwardOpenEncapsulation: {name: "FailForwardOpenEncapsulation", slot: slotForwardOpen},
	faultTruncateForwardOpenReply:     {name: "TruncateForwardOpenReply", slot: slotForwardOpen},
	faultNeverAnswerForwardOpen:       {name: "NeverAnswerForwardOpen", slot: slotForwardOpen},
	faultDropOnForwardOpen:            {name: "DropOnForwardOpen", slot: slotForwardOpen},
	faultNeverAnswerRegisterSession:   {name: "NeverAnswerRegisterSession", slot: slotRegisterSession},
	faultRefuseRegisterSession:        {name: "RefuseRegisterSession", slot: slotRegisterSession},
	faultDropOnGetAttribute:           {name: "DropOnGetAttribute", slot: slotGetAttribute},
}

func (k faultKind) info() kindInfo {
	info, ok := kinds[k]
	if !ok {
		panic(fmt.Sprintf("faulteip: faultKind(%d) has no row in kinds", int(k)))
	}

	return info
}

func (k faultKind) slot() slot { return k.info().slot }

// answers reports whether the fault answers a request with the given
// service in its slot.
func (k faultKind) answers(service byte) bool {
	services := k.info().services

	return services == nil || slices.Contains(services, service)
}

func (k faultKind) String() string {
	info, ok := kinds[k]
	if !ok {
		return fmt.Sprintf("faultKind(%d)", int(k))
	}

	return info.name
}

// Fired reports whether the fault took effect at least once.
func (f *Fault) Fired() bool { return f.Count() > 0 }

// Count returns the number of times the fault took effect. A firing is counted before
// its reply is written or its socket closed, so a client that has seen the
// fault always finds it counted. A firing whose reply could not be written is
// still counted; the write error is reported like any other server error.
func (f *Fault) Count() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.hits
}

// Disarm stops the fault and leaves an honest server for every later request.
// The count is kept, so a test can disarm and still assert that the fault
// fired. A request NeverAnswerForwardOpen already swallowed stays unanswered:
// its client has timed out or will, and a late reply would desynchronize it.
func (f *Fault) Disarm() {
	if f.srv == nil {
		return // never armed
	}

	f.srv.mu.Lock()
	defer f.srv.mu.Unlock()
	// a fault armed in the slot after this one was disarmed is not ours to
	// remove
	if f.srv.faults[f.kind.slot()] == f {
		delete(f.srv.faults, f.kind.slot())
	}
}

func (f *Fault) tookEffect() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.hits++
}

// The arm methods below each arm one fault. Arming a fault on a request that
// already has one calls Fatalf on the test passed to New, so call them from
// that test's goroutine.
//
// Each Forward Open fault answers the Large Forward Open (service 0x5B) and the
// standard one (0x54) alike, except RefuseLargeForwardOpen. gologix tries the
// Large one first and falls back to the standard one on the same socket, so a
// fault that answers both makes the whole connect fail.

// RefuseForwardOpen answers every Forward Open with CIP general status 0x01
// ("connection failure") and extended status 0x0100 ("connection in use or
// duplicate Forward Open"), the status gologix logs as "Connection failure".
// The session stays registered and its socket open.
func (s *Server) RefuseForwardOpen() *Fault {
	s.t.Helper()

	return s.arm(faultRefuseForwardOpen)
}

// RefuseLargeForwardOpen refuses only the Large Forward Open, as
// RefuseForwardOpen does, and opens a standard one honestly, as a PLC that
// supports only standard connections would. A client that falls back gets
// connected.
func (s *Server) RefuseLargeForwardOpen() *Fault {
	s.t.Helper()

	return s.arm(faultRefuseLargeForwardOpen)
}

// FailForwardOpenEncapsulation answers every Forward Open with encapsulation
// status 0x0003 ("incorrect data") and no CIP reply. The client fails at
// another point than with RefuseForwardOpen: before it reads any CIP status.
// The session stays registered and its socket open.
func (s *Server) FailForwardOpenEncapsulation() *Fault {
	s.t.Helper()

	return s.arm(faultFailForwardOpenEncapsulation)
}

// TruncateForwardOpenReply answers every Forward Open with a success status and
// nothing after it: a reply cut off after the CIP status, which the client
// cannot read the connection ids from. The session stays registered and its
// socket open.
func (s *Server) TruncateForwardOpenReply() *Fault {
	s.t.Helper()

	return s.arm(faultTruncateForwardOpenReply)
}

// NeverAnswerForwardOpen never answers a Forward Open, as a PLC that hangs
// would. The client waits out its own socket timeout. The session stays
// registered and its socket open, and the server keeps reading it.
func (s *Server) NeverAnswerForwardOpen() *Fault {
	s.t.Helper()

	return s.arm(faultNeverAnswerForwardOpen)
}

// DropOnForwardOpen closes the socket instead of answering a Forward Open, as a
// PLC that restarts mid-handshake would. A connection it closed reports
// [TCPConnection.Dropped]. The server cannot see whether the client later
// closes its own end; [Server.ClientSockets] can.
func (s *Server) DropOnForwardOpen() *Fault {
	s.t.Helper()

	return s.arm(faultDropOnForwardOpen)
}

// NeverAnswerRegisterSession never answers RegisterSession, so the client
// times out before it has a session, and before any Forward Open. The socket
// stays open, and the server keeps reading it.
func (s *Server) NeverAnswerRegisterSession() *Fault {
	s.t.Helper()

	return s.arm(faultNeverAnswerRegisterSession)
}

// RefuseRegisterSession answers every RegisterSession with encapsulation
// status 0x69 and no session, as a target that does not support the
// requested protocol version must. Vol. 2 §2-4.4.3: "If the target was
// unable to register, the Status field shall be set to 0x69 (unsupported
// encapsulation protocol revision)", and of the Session Handle: "This field
// shall be valid only if the Status field is zero (0)." The socket stays
// open, and every later request on it lacks a session.
func (s *Server) RefuseRegisterSession() *Fault {
	s.t.Helper()

	return s.arm(faultRefuseRegisterSession)
}

// DropOnGetAttribute closes the socket instead of answering a connected Get
// Attribute Single, as a PLC that restarts or resets its connections would.
// Requests other than Get Attribute Single are answered honestly. A
// connection it closed reports [TCPConnection.Dropped].
func (s *Server) DropOnGetAttribute() *Fault {
	s.t.Helper()

	return s.arm(faultDropOnGetAttribute)
}

func (s *Server) arm(kind faultKind) *Fault {
	s.t.Helper()

	f := &Fault{kind: kind, srv: s}

	s.mu.Lock()
	other := s.faults[kind.slot()]
	if other == nil {
		s.faults[kind.slot()] = f
	}
	s.mu.Unlock()

	if other != nil {
		return s.refuse(kind, "%s is already armed on the same request; Disarm it first", other.kind)
	}

	return f
}

// refuse fails the test for a fault that cannot be armed. Fatalf does not
// return under testing or Ginkgo; the unarmed Fault is for a TB whose Fatalf
// does, and never fires.
func (s *Server) refuse(kind faultKind, format string, args ...any) *Fault {
	s.t.Helper()

	s.t.Fatalf("faulteip: %s: %s", kind, fmt.Sprintf(format, args...))

	return &Fault{kind: kind}
}

// armed returns the fault in slot, or nil when the server answers honestly.
func (s *Server) armed(sl slot) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.faults[sl]
}
