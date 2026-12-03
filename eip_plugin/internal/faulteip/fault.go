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

	// status, remainingPathSize and additional are what a refusal answers
	// with: the CIP general status, the number of connection path words the
	// reply reports as unprocessed, and its additional status words in wire
	// order. Only the refuse kinds read them.
	status            byte
	remainingPathSize byte
	additional        []uint16

	// tag is the tag a read fault answers, the tag table's entry PutTag
	// handed back. Only the tag kinds read it.
	tag *Tag

	// keep is how many bytes of the tag's value a PartialTagRead answer
	// carries: the part that fits into a reply the controller would not have
	// had room for. Only faultPartialTagRead reads it.
	keep int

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
	faultRefuseTagRead
	faultPartialTagRead
)

// slot is the request a fault answers in place of the honest server. A slot
// holds more than one fault when they never answer the same request; the
// tag-read slot holds one fault per tag, as a tag fault answers only its own
// tag.
type slot int

const (
	slotRegisterSession slot = iota + 1
	slotForwardOpen
	slotGetAttribute
	slotTagRead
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
	faultRefuseTagRead:                {name: "RefuseTagRead", slot: slotTagRead},
	faultPartialTagRead:               {name: "PartialTagRead", slot: slotTagRead},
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

// conflictsWith reports whether a fault of this kind cannot be armed beside
// one of the other kind: the two would answer the same request with the same
// precedence. It decides for the kinds that answer by request; the tag kinds
// are decided by [Fault.conflictsWith], which knows the tag.
func (k faultKind) conflictsWith(other faultKind) bool {
	a, b := k.info().services, other.info().services
	if a == nil || b == nil {
		// one of them answers every request in the slot; they conflict only
		// when both do
		return a == nil && b == nil
	}
	for _, s := range a {
		if slices.Contains(b, s) {
			return true
		}
	}

	return false
}

func (k faultKind) String() string {
	info, ok := kinds[k]
	if !ok {
		return fmt.Sprintf("faultKind(%d)", int(k))
	}

	return info.name
}

// conflictsWith reports whether this fault cannot be armed beside other:
// the two would answer the same request. A fault in a request slot is
// decided by its kind; a fault in the tag-read slot answers only the tag it
// was armed on, so two conflict only on the same tag.
func (f *Fault) conflictsWith(other *Fault) bool {
	if f.kind.slot() == slotTagRead {
		return f.tag == other.tag
	}

	return f.kind.conflictsWith(other.kind)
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
	sl := f.kind.slot()
	if i := slices.Index(f.srv.faults[sl], f); i >= 0 {
		faults := slices.Delete(f.srv.faults[sl], i, i+1)
		if len(faults) == 0 {
			delete(f.srv.faults, sl)
		} else {
			f.srv.faults[sl] = faults
		}
	}
}

func (f *Fault) tookEffect() {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.hits++
}

// The arm methods below each arm one fault. Arming a fault that would answer
// a request one already armed answers calls Fatalf on the test passed to New,
// so call them from that test's goroutine.
//
// Each Forward Open fault answers the Large Forward Open (service 0x5B) and the
// standard one (0x54) alike, except RefuseLargeForwardOpen. gologix tries the
// Large one first and falls back to the standard one on the same socket, so a
// fault that answers both makes the whole connect fail.

// RefuseForwardOpen answers every Forward Open with the given CIP general
// status, remaining path size, and additional status words in wire order,
// echoing the request's connection triad, as a controller does. gologix logs
// a 0x01 as "Connection failure". The session stays registered and its socket
// open.
func (s *Server) RefuseForwardOpen(status byte, remainingPathSize byte, additional ...uint16) *Fault {
	s.t.Helper()

	return s.armRefusal(faultRefuseForwardOpen, status, remainingPathSize, additional)
}

// RefuseLargeForwardOpen refuses only the Large Forward Open (service 0x5B)
// with the given status, as RefuseForwardOpen does, and opens a standard one
// honestly, as a PLC that supports only standard connections would. A client
// that falls back gets connected.
func (s *Server) RefuseLargeForwardOpen(status byte, remainingPathSize byte, additional ...uint16) *Fault {
	s.t.Helper()

	return s.armRefusal(faultRefuseLargeForwardOpen, status, remainingPathSize, additional)
}

// armRefusal arms a refusal after the arm-time guards doc.go's "Adding a
// fault" explains.
func (s *Server) armRefusal(kind faultKind, status byte, remainingPathSize byte, additional []uint16) *Fault {
	s.t.Helper()

	if status == 0 {
		return s.refuse(kind, "general status 0x00 is a success, so it cannot refuse a request")
	}
	if len(additional) > 255 {
		return s.refuse(kind, "the reply announces the additional status words in a size byte, so %d of them overflow it", len(additional))
	}

	return s.arm(kind, status, remainingPathSize, additional)
}

// FailForwardOpenEncapsulation answers every Forward Open with encapsulation
// status 0x0003 ("incorrect data") and no CIP reply. The client fails at
// another point than with RefuseForwardOpen: before it reads any CIP status.
// The session stays registered and its socket open.
func (s *Server) FailForwardOpenEncapsulation() *Fault {
	s.t.Helper()

	return s.arm(faultFailForwardOpenEncapsulation, 0, 0, nil)
}

// TruncateForwardOpenReply answers every Forward Open with a success status and
// nothing after it: a reply cut off after the CIP status, which the client
// cannot read the connection ids from. The session stays registered and its
// socket open.
func (s *Server) TruncateForwardOpenReply() *Fault {
	s.t.Helper()

	return s.arm(faultTruncateForwardOpenReply, 0, 0, nil)
}

// NeverAnswerForwardOpen never answers a Forward Open, as a PLC that hangs
// would. The client waits out its own socket timeout. The session stays
// registered and its socket open, and the server keeps reading it.
func (s *Server) NeverAnswerForwardOpen() *Fault {
	s.t.Helper()

	return s.arm(faultNeverAnswerForwardOpen, 0, 0, nil)
}

// DropOnForwardOpen closes the socket instead of answering a Forward Open, as a
// PLC that restarts mid-handshake would. A connection it closed reports
// [Conn.Dropped]. The server cannot see whether the client later closes its
// own end; [Server.ClientSockets] can.
func (s *Server) DropOnForwardOpen() *Fault {
	s.t.Helper()

	return s.arm(faultDropOnForwardOpen, 0, 0, nil)
}

// NeverAnswerRegisterSession never answers RegisterSession, so the client
// times out before it has a session, and before any Forward Open. The socket
// stays open, and the server keeps reading it.
func (s *Server) NeverAnswerRegisterSession() *Fault {
	s.t.Helper()

	return s.arm(faultNeverAnswerRegisterSession, 0, 0, nil)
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

	return s.arm(faultRefuseRegisterSession, 0, 0, nil)
}

// DropOnGetAttribute closes the socket instead of answering a connected Get
// Attribute Single, as a PLC that restarts or resets its connections would.
// Requests other than Get Attribute Single are answered honestly. A
// connection it closed reports [Conn.Dropped].
func (s *Server) DropOnGetAttribute() *Fault {
	s.t.Helper()

	return s.arm(faultDropOnGetAttribute, 0, 0, nil)
}

// RefuseTagRead answers every unconnected Read Tag and Get Attribute Single
// for the tag with the given CIP general status and its additional status
// words in wire order, and no data. The tag is the handle [Server.PutTag]
// handed back, so the refusal cannot name a tag the server does not have:
// only the tag table hands out handles. Reads of every other tag are still
// answered from the tag table, and the session stays registered and its
// socket open.
func (s *Server) RefuseTagRead(tag *Tag, status byte, additional ...uint16) *Fault {
	s.t.Helper()

	if tag == nil {
		return s.refuse(faultRefuseTagRead, "the tag handle is nil: only PutTag hands one back, and a fault armed without one can never fire")
	}
	if status == 0 {
		return s.refuse(faultRefuseTagRead, "general status 0x00 is a success, so it cannot refuse a read")
	}
	if len(additional) > 255 {
		return s.refuse(faultRefuseTagRead, "the reply announces the additional status words in a size byte, so %d of them overflow it", len(additional))
	}

	return s.armFault(&Fault{
		kind:       faultRefuseTagRead,
		srv:        s,
		tag:        tag,
		status:     status,
		additional: additional,
	})
}

// PartialTagRead answers the tag's Read Tag with general status 0x06 and the
// first keep bytes of its value, as a controller does when the value does not
// fit into the reply: 1756-PM020I-EN-P p. 18: "Any data that fits into the
// reply packet is returned, even if it does not all fit. If all the data does
// not fit into the packet, the error 0x06 is returned along with the data."
// The tag is the handle [Server.PutTag] handed back, as for RefuseTagRead. A
// Get Attribute Single of the tag is still answered honestly: the fault
// says the tag's value does not fit a Read Tag reply, not that the tag cannot
// be read, and the input's device-properties queries do not hit it. The
// session stays registered and its socket open.
func (s *Server) PartialTagRead(tag *Tag, keep int) *Fault {
	s.t.Helper()

	if tag == nil {
		return s.refuse(faultPartialTagRead, "the tag handle is nil: only PutTag hands one back, and a fault armed without one can never fire")
	}
	if keep < 0 {
		return s.refuse(faultPartialTagRead, "keep %d is negative: a reply cannot carry %d of the tag's %d bytes", keep, keep, len(tag.value))
	}
	if keep >= len(tag.value) {
		return s.refuse(faultPartialTagRead, "keep %d is the tag's whole value of %d bytes or more of it: data that all fits is returned with a success status, so no part of it is partial", keep, len(tag.value))
	}

	return s.armFault(&Fault{
		kind: faultPartialTagRead,
		srv:  s,
		tag:  tag,
		keep: keep,
	})
}

func (s *Server) arm(kind faultKind, status byte, remainingPathSize byte, additional []uint16) *Fault {
	s.t.Helper()

	return s.armFault(&Fault{
		kind:              kind,
		srv:               s,
		status:            status,
		remainingPathSize: remainingPathSize,
		additional:        additional,
	})
}

// armFault stores a fault in its slot, or fails the test when a fault is
// armed there that would answer the same request.
func (s *Server) armFault(f *Fault) *Fault {
	s.t.Helper()

	s.mu.Lock()
	var other *Fault
	for _, armed := range s.faults[f.kind.slot()] {
		if f.conflictsWith(armed) {
			other = armed
			break
		}
	}
	if other == nil {
		s.faults[f.kind.slot()] = append(s.faults[f.kind.slot()], f)
	}
	s.mu.Unlock()

	if other != nil {
		if f.kind.slot() == slotTagRead {
			return s.refuse(f.kind, "%s is already armed on the same tag; Disarm it first", other.kind)
		}
		return s.refuse(f.kind, "%s is already armed on the same request; Disarm it first", other.kind)
	}

	return f
}

// armedTagRead returns the fault armed to answer reads of tag, or nil when
// the server answers from the tag table.
func (s *Server) armedTagRead(tag *Tag) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, f := range s.faults[slotTagRead] {
		if f.tag == tag {
			return f
		}
	}

	return nil
}

// refuse fails the test for a fault that cannot be armed. Fatalf does not
// return under testing or Ginkgo; the unarmed Fault is for a TB whose Fatalf
// does, and never fires.
func (s *Server) refuse(kind faultKind, format string, args ...any) *Fault {
	s.t.Helper()

	s.t.Fatalf("faulteip: %s: %s", kind, fmt.Sprintf(format, args...))

	return &Fault{kind: kind}
}

// armed returns the fault that answers a request with the given service in
// slot, or nil when the server answers honestly.
func (s *Server) armed(sl slot, service byte) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()

	var every *Fault
	for _, f := range s.faults[sl] {
		if !f.kind.answers(service) {
			continue
		}
		if f.kind.info().services != nil {
			return f
		}
		every = f
	}

	return every
}
