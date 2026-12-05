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

package faulteip_test

import (
	"strings"
	"testing"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The tests in this file pin PartialTagRead, the fault that answers a Read
// Tag with general status 0x06 and the bytes of the tag's value that fit: the
// reply a controller sends when the value does not fit into the reply packet,
// 1756-PM020I-EN-P p. 18: "Any data that fits into the reply packet is
// returned, even if it does not all fit. If all the data does not fit into
// the packet, the error 0x06 is returned along with the data."
//
// The assertions are on a raw socket, for the reason unconnected_test.go
// gives: the gologix client has no send path for an unconnected read, and a
// client that could send one reads the additional status words into a local
// slice and drops them, so the bytes the reply carries are what has to be
// compared, byte for byte.

// TestPartialTagReadSendsTheStatusAndTheBytesThatFit pins the fault on the
// wire: the reply carries the Read Tag reply service, general status 0x06, no
// additional words, the type word and exactly the keep bytes of the value —
// the framing of the honest reply with the status and the truncation changed.
// A Get Attribute Single of the same tag is answered honestly, as the arm
// method documents, and another tag is served from the table; the session
// survives all of it.
func TestPartialTagReadSendsTheStatusAndTheBytesThatFit(t *testing.T) {
	srv := faulteip.New(t)
	dint := srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	srv.PutTag(tagPath("real"), 0xC4, dint12345())
	partial := srv.PartialTagRead(dint, 2)
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// the partial transfer: status 0x06, the type word and the first two of
	// the DINT's four bytes
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00, 0x39, 0x30}))
	if partial.Count() != 1 {
		t.Errorf("Count = %d, want 1", partial.Count())
	}

	// the same read again: the fault is armed for as long as the test leaves
	// it, and the session survived the first partial answer
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00, 0x39, 0x30}))
	if partial.Count() != 2 {
		t.Errorf("Count = %d, want 2: the fault must answer its own tag on every read", partial.Count())
	}

	// a Get Attribute Single of the same tag is answered honestly: the fault
	// says the value does not fit a Read Tag reply, not that the tag cannot
	// be read, and an honest answer is not a firing
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(getAttrSingleRequest(tagPath("dint"))),
		rrCIP([]byte{0x8E, 0x00, 0x00, 0x00, 0x39, 0x30, 0x00, 0x00}))
	if partial.Count() != 2 {
		t.Errorf("Count = %d, want 2: an honest Get Attribute Single answer is not a partial transfer", partial.Count())
	}

	// another tag is served from the table, and the partial answer does not
	// reach it
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("real"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))

	if c.UnconnectedReads() != 4 {
		t.Errorf("UnconnectedReads = %d, want 4: a partial answer is a read", c.UnconnectedReads())
	}
	if !c.Open() {
		t.Fatal("the server closed the connection on a partial transfer")
	}
}

// TestPartialTagReadGuards pins the arm-time guards the fault needs: a nil
// handle can never fire, a negative keep would make the reply carry a negative
// count of bytes, a keep of the whole value or more of it answers a read that
// all fit with an error, which no controller sends, and a fault already armed
// on the tag would answer the same request. Each refused arming fails the
// test, and the server is left honest. A keep of zero arms, because a reply
// into which not one byte of the value fit is what a controller sends for a
// value larger than the whole reply budget, and the case below pins it on the
// wire.
func TestPartialTagReadGuards(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	t.Cleanup(tb.runCleanups)
	tag := srv.PutTag(tagPath("dint"), 0xC4, dint12345())

	if f := srv.PartialTagRead(nil, 2); f.Fired() {
		t.Error("a fault armed without a tag fired")
	}
	if !strings.Contains(tb.fatal.String(), "nil") {
		t.Errorf("arming without a tag did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	if f := srv.PartialTagRead(tag, -1); f.Fired() {
		t.Error("a fault armed with a negative keep fired")
	}
	if !strings.Contains(tb.fatal.String(), "negative") {
		t.Errorf("arming a negative keep did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	if f := srv.PartialTagRead(tag, 4); f.Fired() {
		t.Error("a fault armed with the whole value fired")
	}
	if !strings.Contains(tb.fatal.String(), "whole value") {
		t.Errorf("arming the whole value did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	if f := srv.PartialTagRead(tag, 5); f.Fired() {
		t.Error("a fault armed past the whole value fired")
	}
	if !strings.Contains(tb.fatal.String(), "whole value") {
		t.Errorf("arming past the whole value did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	empty := srv.PutTag(tagPath("empty"), 0xC4, nil)
	if f := srv.PartialTagRead(empty, 0); f.Fired() {
		t.Error("a fault armed on an empty value fired")
	}
	if !strings.Contains(tb.fatal.String(), "whole value") {
		t.Errorf("arming an empty value did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	refuse := srv.RefuseTagRead(tag, 0x04)
	_ = srv.PartialTagRead(tag, 2)
	if !strings.Contains(tb.fatal.String(), "already armed") {
		t.Errorf("arming a partial read beside a refusal on one tag did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	refuse.Disarm()
	tb.fatal.Reset()

	// a keep of zero arms: a reply into which not one byte fit, and the
	// wire carries the status and the type word and nothing after them
	nothing := srv.PartialTagRead(tag, 0)
	if tb.fatal.Len() != 0 {
		t.Fatalf("arming a keep of zero failed the test; Fatalf got %q", tb.fatal.String())
	}
	conn, handle := dialSession(t, srv)
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00}))
	if nothing.Count() != 1 {
		t.Errorf("Count = %d, want 1", nothing.Count())
	}
}
