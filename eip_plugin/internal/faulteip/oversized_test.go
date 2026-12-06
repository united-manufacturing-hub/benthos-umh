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

// The tests in this file pin PutTag's size guard. A Read Tag reply carries
// the value under the encapsulation header's 16-bit Length field, so a value
// big enough overflows it: before the guard, a 65,514-byte value's reply
// announced zero and wrote 65,536 body bytes anyway, and a client reading
// the announced length found an empty reply with the rest of the body left
// to desynchronize the socket.

// TestPutTagRejectsAValueAReplyCannotCarry pins the guard's rejection: a
// 65,514-byte value, one more than a reply can carry, fails the test instead
// of storing a tag whose reply would wrap the length field. The tag is not
// in the table, so a read of it gets the path destination unknown status, and
// a refusal armed on it is refused the way armFault refuses a tag the table
// does not hold.
func TestPutTagRejectsAValueAReplyCannotCarry(t *testing.T) {
	tb := &fakeTB{}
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

	// a refusal armed on the rejected tag cannot fire, and arming it fails
	// the test instead
	refuse := srv.RefuseTagRead(tag, 0x04)
	if !strings.Contains(tb.fatal.String(), "the tag table does not hold this tag") {
		t.Fatalf("a refusal armed on the rejected tag was not refused; Fatalf got %q", tb.fatal.String())
	}
	if refuse.Fired() {
		t.Error("a refusal armed on a tag PutTag rejected fired")
	}

	tb.runCleanups()
	if tb.errors.Len() > 0 {
		t.Errorf("the server reported an error: %s", tb.errors.String())
	}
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
