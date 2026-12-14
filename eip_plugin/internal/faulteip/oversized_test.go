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
	"slices"
	"strings"
	"testing"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The tests in this file pin PutTag's guards on both sides: the largest
// value a Read Tag reply can carry and the longest request path a read can
// carry are stored and served whole, and a value one byte over, or a path
// no request can frame, fails the test. See maxTagValueBytes for where the
// value limit comes from.

// TestPutTagRejectsAValueAReplyCannotCarry pins the guard's rejection: a
// value one byte over the limit fails the test instead of being stored. The
// tag is not in the table, so a read of it gets the path destination unknown
// status, and a refusal armed on it is refused the way armFault refuses a
// tag the table does not hold, and stays unfired when that tag is read.
func TestPutTagRejectsAValueAReplyCannotCarry(t *testing.T) {
	tb := newFakeTB(t)
	srv := faulteip.New(tb)
	tag := srv.PutTag(tagPath("big"), typeDINT, make([]byte, 65514))

	if !strings.Contains(tb.fatal.String(), "does not fit in a Read Tag reply") {
		t.Fatalf("PutTag of a 65,514-byte value did not fail the test with the size guard; Fatalf got %q", tb.fatal.String())
	}

	// the tag was not stored: a read of it is answered with the path
	// destination unknown status, not a misframed reply
	conn, handle := dialSession(t, srv)
	waitForConn(t, srv)
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("big"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x05, 0x00}))

	// a refusal armed on the rejected tag is refused, and reading that tag
	// still gets the path destination unknown status. Whether the refusal
	// fired is not asserted: arming it failed the test above, so that
	// assertion could not fail on its own and would read as a guard.
	srv.RefuseTagRead(tag, 0x04)
	if !strings.Contains(tb.fatal.String(), "the tag table does not hold this tag") {
		t.Fatalf("a refusal armed on the rejected tag was not refused; Fatalf got %q", tb.fatal.String())
	}
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("big"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x05, 0x00}))
}

// TestPutTagAcceptsTheLargestValueAReplyCanCarry pins the guard's other
// side: a 65,513-byte value, the most a Read Tag reply can carry, is stored
// and served whole. The reply's encapsulation length field announces the
// full body, 65,535 bytes, and every byte of the value comes back.
func TestPutTagAcceptsTheLargestValueAReplyCanCarry(t *testing.T) {
	srv := faulteip.New(t)
	value := make([]byte, 65513)
	for i := range value {
		value[i] = byte(i)
	}
	srv.PutTag(tagPath("big"), typeDINT, value)

	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	send(t, conn, request{
		cmd:    cmdSendRRData,
		handle: handle,
		body:   unconnectedSendBody(readTagRequest(tagPath("big"), 1)),
	})
	reply, body, ok := readReply(conn, within)
	if !ok || reply.cmd != cmdSendRRData || reply.status != 0 {
		t.Fatalf("reply ok = %v, command 0x%02X, status 0x%04X, want the SendRRData reply", ok, reply.cmd, reply.status)
	}
	// readReply reads the body the length field announces, so a body of
	// 65,535 bytes is the length field announcing the whole reply
	if len(body) != 65535 {
		t.Fatalf("the reply announced a body of %d bytes, want 65,535: the length field must carry the whole reply", len(body))
	}

	want := rrCIP(slices.Concat([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00}, value))
	if !slices.Equal(body, want) {
		t.Fatal("the reply does not carry the value whole: it is not byte for byte a Read Tag reply of it")
	}

	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
}

// TestPutTagRejectsAPathNoReadCanCarry pins the path guard's rejection: a
// request path is announced in Request Path Size, one byte of words, so a
// path that is not whole words, or longer than 255 of them, is not stored.
// A refusal armed on the tag PutTag hands back is refused the way armFault
// refuses a tag the table does not hold, so it can never sit armed on a
// tag no read can match.
func TestPutTagRejectsAPathNoReadCanCarry(t *testing.T) {
	for _, tt := range []struct {
		name string
		path []byte
	}{
		{
			// 0x91, 1 and 'x': a segment cut short, one byte over a word
			"a path of three bytes",
			[]byte{0x91, 0x01, 'x'},
		},
		{
			// two ANSI Extended Symbol segments, 258 and 254 bytes, because
			// one segment's length byte cannot carry a name past 255 bytes
			"a path of 512 bytes",
			slices.Concat(tagPath(strings.Repeat("a", 255)), tagPath(strings.Repeat("b", 252))),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tb := newFakeTB(t)
			srv := faulteip.New(tb)
			tag := srv.PutTag(tt.path, typeDINT, dint12345())

			if !strings.Contains(tb.fatal.String(), "a request path is whole words, at most 255 of them") {
				t.Fatalf("PutTag of a %d-byte path did not fail the test with the path guard; Fatalf got %q", len(tt.path), tb.fatal.String())
			}

			// the tag was not stored: a refusal armed on it is refused, so
			// it can never fire on a tag no read can match
			srv.RefuseTagRead(tag, 0x04)
			if !strings.Contains(tb.fatal.String(), "the tag table does not hold this tag") {
				t.Fatalf("a refusal armed on the rejected tag was not refused; Fatalf got %q", tb.fatal.String())
			}
		})
	}
}

// TestPutTagAcceptsTheLongestPathAReadCanCarry pins the path guard's other
// side: a path of 510 bytes, 255 words, the most a request path size byte
// can announce, is stored and served whole. The read carries it in a
// request path size byte of 255, so the boundary is on the wire too.
func TestPutTagAcceptsTheLongestPathAReadCanCarry(t *testing.T) {
	srv := faulteip.New(t)
	// two ANSI Extended Symbol segments, 258 and 252 bytes, because one
	// segment's length byte cannot carry a name past 255 bytes
	path := slices.Concat(tagPath(strings.Repeat("a", 255)), tagPath(strings.Repeat("b", 250)))
	if len(path) != 510 {
		t.Fatalf("the test built a path of %d bytes, not 510", len(path))
	}
	srv.PutTag(path, typeDINT, dint12345())

	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(path, 1)),
		dint12345ReadReply())

	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
}
