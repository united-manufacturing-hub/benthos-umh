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

	// refusal is what a refuse kind answers with; nil for every other kind
	refusal *refusal

	// tag is the tag a tag read refusal answers the reads of, or nil.
	tag *Tag

	// keep is how many bytes of the tag's value a PartialTagRead answer
	// carries: the part that fits into a reply the controller would not have
	// had room for. Only faultPartialTagRead reads it.
	keep int

	mu   sync.Mutex
	hits int
}

// refusal is the error a refuse kind answers with.
type refusal struct {
	status byte // CIP general status
	// remainingPathSize is the Connection_Path size, in words, at the point
	// a Forward Open failed, or 0 (Vol. 1 p. 3-68). A Forward Open refusal's
	// reply always carries it, as that page's format "for all Forward_Open
	// failures" does; a tag read refusal's reply does not.
	remainingPathSize byte
	additional        []uint16 // additional status words, in wire order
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
	faultRouteRefuseTagRead
)

// slot is the request a fault answers in place of the honest server. A slot
// can hold more than one fault as long as no two have the same precedence:
// a fault that names its variants answers them before one that answers every
// request in the slot. Faults on different tags never answer the same read.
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
	faultRouteRefuseTagRead:           {name: "RouteRefuseTagRead", slot: slotTagRead},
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
// precedence.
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
// both answer the same tag, or no tag, and their kinds conflict.
func (f *Fault) conflictsWith(other *Fault) bool {
	return f.tag == other.tag && f.kind.conflictsWith(other.kind)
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
// standard one (0x54) alike, except RefuseLargeForwardOpen. A client that
// fails its Large Forward Open falls back to the standard one on the same
// socket only when the refusal is about the size — extended status 0x0109, or
// general status 0x08 from a controller without the optional service — so a
// fault that answers both makes the whole connect fail whatever status it
// refuses with, and a RefuseLargeForwardOpen fails the connect unless it is
// armed with one of those two.

// RefuseForwardOpen answers every Forward Open with the given CIP general
// status, remaining path size (in 16-bit words of the Connection_Path, 0 if
// none), and additional status words in wire order, echoing the request's
// connection triad, as a controller does. gologix logs a 0x01 as "Connection
// failure". The session stays registered and its socket open.
func (s *Server) RefuseForwardOpen(status byte, remainingPathSize byte, additional ...uint16) *Fault {
	s.t.Helper()

	return s.armRefusal(&Fault{kind: faultRefuseForwardOpen}, refusal{status: status, remainingPathSize: remainingPathSize, additional: additional})
}

// RefuseLargeForwardOpen refuses only the Large Forward Open (service 0x5B)
// with the given status, as RefuseForwardOpen does, and opens a standard one
// honestly, as a PLC that supports only standard connections would, unless
// another armed Forward Open fault answers it. A client demotes to the
// standard size on this refusal only when the status is one of the two size
// answers — extended status 0x0109, or general status 0x08 — and such a
// client gets connected. On any other status the connect fails on the Large
// Forward Open and no standard one is sent.
func (s *Server) RefuseLargeForwardOpen(status byte, remainingPathSize byte, additional ...uint16) *Fault {
	s.t.Helper()

	return s.armRefusal(&Fault{kind: faultRefuseLargeForwardOpen}, refusal{status: status, remainingPathSize: remainingPathSize, additional: additional})
}

// armRefusal arms f to answer with r after the arm-time guards doc.go's
// "Adding a fault" explains. It keeps its own copy of r's additional status
// words.
func (s *Server) armRefusal(f *Fault, r refusal) *Fault {
	s.t.Helper()

	if r.status == 0 {
		return s.refuse(f.kind, "general status 0x00 is a success, so it cannot refuse a request")
	}
	if len(r.additional) > 255 {
		return s.refuse(f.kind, "the reply announces the additional status words in a size byte, so %d of them overflow it", len(r.additional))
	}
	r.additional = slices.Clone(r.additional)
	f.refusal = &r

	return s.armFault(f)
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
// [Conn.Dropped]. The server cannot see whether the client later closes its
// own end; [Server.ClientSockets] can.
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

// DropOnGetAttribute closes the socket instead of answering a Get Attribute
// Single, connected or unconnected, as a PLC that restarts or resets its
// connections would. Requests other than Get Attribute Single are answered
// honestly. A connection it closed reports [Conn.Dropped].
func (s *Server) DropOnGetAttribute() *Fault {
	s.t.Helper()

	return s.arm(faultDropOnGetAttribute)
}

// RefuseTagRead answers every unconnected Read Tag and Get Attribute Single
// of tag with the given CIP general status, its additional status words in
// wire order, and no data. General status 0x06 is refused: it is returned
// along with the bytes of the value that fit the reply, which
// [Server.PartialTagRead] sends, so a refusal carrying it and no data is one
// no controller sends. Reads of other tags are served from the tag table,
// and the session stays registered and its socket open.
func (s *Server) RefuseTagRead(tag *Tag, status byte, additional ...uint16) *Fault {
	s.t.Helper()

	if tag == nil {
		return s.refuse(faultRefuseTagRead, "the tag is nil: only PutTag hands one back, and a fault armed without one can never fire")
	}
	if status == 0x06 {
		return s.refuse(faultRefuseTagRead, "general status 0x06 is returned along with the bytes of the value that fit the reply, and a refusal sends none, so it is a reply no controller sends: arm PartialTagRead, which sends those bytes")
	}

	return s.armRefusal(&Fault{kind: faultRefuseTagRead, tag: tag}, refusal{status: status, additional: additional})
}

// RouteRefuseTagRead answers every Unconnected Send that carries a read of
// the tag with the Unconnected Send's own reply, service 0xD2: the given CIP
// general status, its additional status words in wire order and the
// remaining path size, as the Connection Manager answers a request it could
// not route. Volume 1 Table 3-5.24 sends the remaining path size with routing
// errors only, such as general status 0x01 with 0x0311, so arm it with one.
// The tag is the handle [Server.PutTag] handed back, as for RefuseTagRead,
// and the session stays registered and its socket open.
func (s *Server) RouteRefuseTagRead(tag *Tag, status byte, remainingPathSize byte, additional ...uint16) *Fault {
	s.t.Helper()

	if tag == nil {
		return s.refuse(faultRouteRefuseTagRead, "the tag is nil: only PutTag hands one back, and a fault armed without one can never fire")
	}

	return s.armRefusal(&Fault{kind: faultRouteRefuseTagRead, tag: tag}, refusal{status: status, remainingPathSize: remainingPathSize, additional: additional})
}

// PartialTagRead answers the tag's Read Tag with general status 0x06 and the
// first keep bytes of its value, as a controller does when the value does not
// fit into the reply: 1756-PM020I-EN-P p. 18: "Any data that fits into the
// reply packet is returned, even if it does not all fit. If all the data does
// not fit into the packet, the error 0x06 is returned along with the data."
// The tag is the handle [Server.PutTag] handed back, as for RefuseTagRead. A
// Get Attribute Single of the tag is still answered honestly and not counted
// as a firing: the fault says the tag's value does not fit a Read Tag reply,
// not that the tag cannot be read, and the input's device-properties queries
// do not hit it. The session stays registered and its socket open.
func (s *Server) PartialTagRead(tag *Tag, keep int) *Fault {
	s.t.Helper()

	if tag == nil {
		return s.refuse(faultPartialTagRead, "the tag is nil: only PutTag hands one back, and a fault armed without one can never fire")
	}
	if keep < 0 {
		return s.refuse(faultPartialTagRead, "keep %d is negative: a reply cannot carry %d of the tag's %d bytes", keep, keep, len(tag.value))
	}
	if keep >= len(tag.value) {
		return s.refuse(faultPartialTagRead, "keep %d is the tag's whole value of %d bytes or more of it: data that all fits is returned with a success status, so no part of it is partial", keep, len(tag.value))
	}

	return s.armFault(&Fault{kind: faultPartialTagRead, tag: tag, keep: keep})
}

func (s *Server) arm(kind faultKind) *Fault {
	s.t.Helper()

	return s.armFault(&Fault{kind: kind})
}

// armFault stores f in its slot and ties it to s. It fails the test instead
// when f answers a tag the table does not hold, or when a fault is armed in
// the slot that would answer the same request. Both are checked under the
// lock that stores f, so a PutTag cannot replace f's tag in between.
func (s *Server) armFault(f *Fault) *Fault {
	s.t.Helper()

	s.mu.Lock()
	held := f.tag == nil || s.tags[string(f.tag.path)] == f.tag
	var other *Fault
	if held {
		for _, armed := range s.faults[f.kind.slot()] {
			if f.conflictsWith(armed) {
				other = armed
				break
			}
		}
		if other == nil {
			f.srv = s
			s.faults[f.kind.slot()] = append(s.faults[f.kind.slot()], f)
		}
	}
	s.mu.Unlock()

	if !held {
		return s.refuse(f.kind, "the tag table does not hold this tag: a later PutTag replaced it, or another server's PutTag handed it back, so a fault armed on it can never fire")
	}
	if other != nil {
		return s.refuse(f.kind, "%s is already armed on the same request; Disarm it first", other.kind)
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

// armed returns the fault that answers a request with the given service in
// slot, or nil when the server answers honestly.
func (s *Server) armed(sl slot, service byte) *Fault {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.armedLocked(sl, service, nil)
}

// armedLocked returns the fault armed on tag that answers a request with the
// given service in slot, or nil. The caller holds s.mu.
func (s *Server) armedLocked(sl slot, service byte, tag *Tag) *Fault {
	var every *Fault
	for _, f := range s.faults[sl] {
		if f.tag != tag || !f.kind.answers(service) {
			continue
		}
		if f.kind.info().services != nil {
			return f
		}
		every = f
	}

	return every
}
