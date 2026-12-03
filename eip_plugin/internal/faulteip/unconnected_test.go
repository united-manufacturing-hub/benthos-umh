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
	"encoding/binary"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The tests in this file pin the server's unconnected side: an Unconnected
// Send unwrapped the way Volume 1 Tables 2-4.1 and 3-5.22 frame it, reads
// served from the tag table, the per-tag refusal, and the counters. Most of
// them talk over a raw socket, for the reason refusal_test.go gives: the
// additional status words cannot be seen through the gologix client, and the
// client cannot send an Unconnected Send at all.
//
// The wrapper here is not gologix's. Its server's 0x52 case reads the
// Connection Manager path, a timeout it takes for a UINT of a different
// meaning, and the embedded path sizes in its own order, and it leaves the
// route path to the service handlers at the tail; a parser transcribed from
// it would answer only the dialect's bytes, so these requests are built from
// the tables, not from that source.

// dint12345 is the value the pinned read reply carries: a DINT 12345,
// little-endian 39 30 00 00.
func dint12345() []byte {
	return binary.LittleEndian.AppendUint32(nil, 12345)
}

// tagPath is the requested path of a tag read: the symbolic segment of name,
// 0x91, the name's length, the name's bytes and the pad of an odd one, whole
// words.
func tagPath(name string) []byte {
	p := []byte{0x91, byte(len(name))}
	p = append(p, name...)
	if len(p)%2 == 1 {
		p = append(p, 0)
	}

	return p
}

// readTagRequest is a Read Tag request for path with count elements: the
// service, the requested path size in words, the path, the element count.
func readTagRequest(path []byte, count uint16) []byte {
	req := []byte{serviceReadTag, byte(len(path) / 2)}
	req = append(req, path...)

	return binary.LittleEndian.AppendUint16(req, count)
}

// getAttrSingleRequest is a Get Attribute Single request for path: the
// service, the requested path size and the path, and no service data.
func getAttrSingleRequest(path []byte) []byte {
	req := []byte{serviceGetAttrSingle, byte(len(path) / 2)}

	return append(req, path...)
}

// unconnectedSend wraps an embedded CIP request in an Unconnected Send the
// way Volume 1 Tables 2-4.1 and 3-5.22 frame it: the service, the request
// path to the Connection Manager, the tick fields, the embedded size, the
// embedded request, the pad of an odd one, the route path size, the Reserved
// byte behind it and the route path behind them. The tick fields are
// arbitrary test data — the server ignores them, and the tables define the
// fields, not values to fill them with. The route path is port 1, link 0:
// one word, no hops.
func unconnectedSend(embedded []byte) []byte {
	cip := []byte{serviceUnconnectedSend, 0x02, 0x20, 0x06, 0x24, 0x01, 0x11, 0x22}
	cip = binary.LittleEndian.AppendUint16(cip, uint16(len(embedded)))
	cip = append(cip, embedded...)
	if len(embedded)%2 == 1 {
		// Table 3-5.22: the pad of an odd embedded request, so the route
		// path size is not read one byte late
		cip = append(cip, 0x00)
	}
	// the route path size 1 word, the Reserved byte Table 3-5.22 sets to
	// zero, then the port segment: port 1, link 0
	cip = append(cip, 0x01, 0x00, 0x01, 0x00)

	return cpf(0x0000, nil, 0x00B2, cip)
}

// rrCIP is the SendRRData reply body the server sends for a CIP reply of
// cip bytes: the common packet format, item for item, so a test can compare
// a whole reply byte for byte.
func rrCIP(cip []byte) []byte {
	out := binary.LittleEndian.AppendUint32(nil, 0) // interface handle
	out = binary.LittleEndian.AppendUint16(out, 0)  // timeout
	out = binary.LittleEndian.AppendUint16(out, 2)  // item count
	out = binary.LittleEndian.AppendUint16(out, 0x0000)
	out = binary.LittleEndian.AppendUint16(out, 0) // the null address item
	out = binary.LittleEndian.AppendUint16(out, 0x00B2)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(cip)))

	return append(out, cip...)
}

// expectUnconnectedReply sends a SendRRData body and fails the test unless
// the reply body is exactly want, byte for byte: a reply with a field in the
// wrong place does not pass as one with the right bytes somewhere in it.
func expectUnconnectedReply(t *testing.T, conn net.Conn, handle uint32, body, want []byte) {
	t.Helper()

	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: body})
	reply, rbody, ok := readReply(conn, within)
	if !ok || reply.cmd != cmdSendRRData || reply.status != 0 {
		t.Fatalf("reply ok = %v, command 0x%02X, status 0x%04X, want the SendRRData reply", ok, reply.cmd, reply.status)
	}
	if !slices.Equal(rbody, want) {
		t.Fatalf("reply body % X, want % X", rbody, want)
	}
}

// expectReported sends a SendRRData body the server must refuse to parse
// and fails the test unless the server reports it through Err and answers it
// not at all: a request that stops short is an error, not a read past its
// end. serve has no recover, so a length guard relaxed by one byte does not
// fail this test — it panics in the server's goroutine and takes the whole
// test binary down, which is worse and not a pass either.
func expectReported(t *testing.T, srv *faulteip.Server, conn net.Conn, handle uint32, body []byte, want string) {
	t.Helper()

	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: body})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("a request the server cannot parse was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(srv.Err().Error(), want) {
		t.Fatalf("Err = %v, want %q", srv.Err(), want)
	}
	// answered not at all: a reply to a request that stopped short would be
	// the next thing on the socket
	if _, _, ok := readReply(conn, openFor); ok {
		t.Error("the server answered a request it could not parse")
	}
}

// TestSpec_1_2_4_1_AnUnconnectedReadIsServed pins Volume 1 Table 2-4.1: a
// CIP request carries its service, its request path size in words, its
// request path and its service data. The wrapper request is framed that way
// around its path to the Connection Manager, and the embedded read is framed
// that way around its path to the tag. The reply is the Read Tag reply of
// Volume 1 with the reply bit on the service, reserved, the general status,
// the additional-status size, the type word — whose low byte is the type
// code and whose high byte is the reply's pad — and the value; a DINT 12345
// is CC 00 00 00 C4 00 39 30 00 00, and the test pins the whole reply byte
// for byte against it. That byte string comes from gologix's test server,
// not from a controller, so it cross-checks this table against a second
// implementation and does not stand in for a capture.
func TestSpec_1_2_4_1_AnUnconnectedReadIsServed(t *testing.T) {
	srv := faulteip.New(t)
	tag := srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	if tag == nil {
		t.Fatal("PutTag handed back no handle")
	}
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))

	// the read was counted, and the connection and its session survived it
	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
	if !c.Open() {
		t.Fatal("the connection was closed by an unconnected read")
	}
	expectProbeIsNextReply(t, conn, handle)
}

// TestSpec_1_3_5_22_AnOddEmbeddedRequestIsPadded pins the one field of
// Volume 1 Table 3-5.22 no even request ever carries: the pad byte after an
// odd embedded request, which keeps the route path size where the table
// puts it. A Read Tag or Get Attribute Single is always even, so the
// embedded request here is synthetic: a service the server does not serve,
// one word of path and one byte of data, five bytes. The server must still
// unwrap past the pad and answer, and a request after it must find the
// connection in step, which is what a parser that reads the route path size
// one byte late cannot do.
func TestSpec_1_3_5_22_AnOddEmbeddedRequestIsPadded(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// Get Attribute All, a requested path of one word, one byte of data:
	// five bytes, so the wrapper carries the pad
	odd := []byte{0x01, 0x01, 0x20, 0x64, 0x01}
	expectUnconnectedReply(t, conn, handle, unconnectedSend(odd),
		rrCIP([]byte{0x81, 0x00, 0x08, 0x00}))

	// the connection is in step: a well-formed read after the padded one is
	// served, not desynchronized by a route path read one byte late
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))

	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1: a service the server does not serve is not a read", c.UnconnectedReads())
	}
}

// TestSpec_1_3_5_22_TheReservedByteIsCarriedAndConsumed pins the field of
// Table 3-5.22 between the route path size and the route path: a Reserved
// byte, whose row reads, verbatim, "Reserved byte. Shall be set to zero (0)."
// A parser that read the route path straight behind the size would refuse
// every conformant send — libplctag and node-ethernet-ip both write the
// byte (read in their sources: src/libplctag/protocols/ab/eip_cip.c, the
// "*data = 0; /* reserved/pad */" after the route path size, and
// src/cip/unconnected-send.ts, the route path header's second byte, the
// reserved 0x00), and gologix's own server only tolerates a conformant send
// because it reads the size as a uint16 and swallows the byte
// (server_unconnected.go in the vendored v0.35.1-beta). The bytes here are
// laid out from the table, not built by the wrapper above, so the dialect
// cannot drift from it again: a send that carries the Reserved byte is
// conformant and must be served, whatever value the byte carries — the
// table reserves it without giving it a meaning — so the second send
// below carries 0xFF and is served all the same.
func TestSpec_1_3_5_22_TheReservedByteIsCarriedAndConsumed(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// the Unconnected Send of Volume 1, field for field: the service, the
	// request path to the Connection Manager, the tick fields, the embedded
	// size, the embedded Read Tag, then the route path size of 1 word, the
	// Reserved byte 0x00, and the route path: port 1, link 0
	embedded := readTagRequest(tagPath("dint"), 1)
	cip := []byte{serviceUnconnectedSend, 0x02, 0x20, 0x06, 0x24, 0x01, 0x11, 0x22}
	cip = binary.LittleEndian.AppendUint16(cip, uint16(len(embedded)))
	cip = append(cip, embedded...)
	cip = append(cip, 0x01, 0x00, 0x01, 0x00)

	expectUnconnectedReply(t, conn, handle, cpf(0x0000, nil, 0x00B2, cip),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))

	// the same send with 0xFF in the Reserved byte: the parse consumes the
	// byte and does not check its value, so the read is served all the same
	// — on the wire, not only in the parse's comment
	nonzero := slices.Clone(cip)
	nonzero[len(nonzero)-3] = 0xFF // the Reserved byte, one byte before the two-byte route path
	expectUnconnectedReply(t, conn, handle, cpf(0x0000, nil, 0x00B2, nonzero),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))

	if c.UnconnectedReads() != 2 {
		t.Errorf("UnconnectedReads = %d, want 2: both sends, the zero and the non-zero Reserved byte, were served", c.UnconnectedReads())
	}
}

// TestATruncatedUnconnectedSendIsReported pins the length guard of the
// wrapper parse, which the fault lookup never hides: an Unconnected Send
// whose route path size announces two words but carries one is reported
// through Err and answered not at all, even with a read refusal armed,
// instead of being counted as answered or read past its end.
func TestATruncatedUnconnectedSendIsReported(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	tag := srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	refuse := srv.RefuseTagRead(tag, 0x04, 0x0311)
	conn, handle := dialSession(t, srv)

	// a route path size of two words, the Reserved byte, then one word of
	// route path after it
	cip := []byte{serviceUnconnectedSend, 0x02, 0x20, 0x06, 0x24, 0x01, 0x11, 0x22}
	embedded := readTagRequest(tagPath("dint"), 1)
	cip = binary.LittleEndian.AppendUint16(cip, uint16(len(embedded)))
	cip = append(cip, embedded...)
	cip = append(cip, 0x02, 0x00, 0x01, 0x00)
	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: cpf(0x0000, nil, 0x00B2, cip)})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("a truncated Unconnected Send was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(srv.Err().Error(), "route path") {
		t.Fatalf("Err = %v, want the truncated route path", srv.Err())
	}
	if refuse.Fired() {
		t.Error("a request too short to parse was counted as answered by the refusal")
	}
	if c := onlyConn(t, srv); c.UnconnectedReads() != 0 {
		t.Errorf("UnconnectedReads = %d, want 0: a request too short to parse was counted as a read", c.UnconnectedReads())
	}

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), "route path") {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

// TestEveryUnconnectedSendFieldIsCheckedAgainstTheLengthItAnnounces pins the
// other side of every length guard the wrapper parse holds: the doc promises
// "every field is checked against the length it announces", and the guards'
// short side — the tests above — only pins that a request that stops short
// is refused. The cases below attack each guard from the other side with a
// request that carries exactly one byte less than the guard requires (or,
// for the last one, more route path than its size announces), because a
// guard relaxed by one byte does not refuse such a request — it panics on
// it, and a malformed request, the exact input this server exists to
// survive, is not allowed to take the test binary down. Each is reported
// through Err and answered not at all.
func TestEveryUnconnectedSendFieldIsCheckedAgainstTheLengthItAnnounces(t *testing.T) {
	// the conformant frame every case below breaks one field of: the service,
	// the two-word path to the Connection Manager, the tick fields, the
	// embedded size and a 10-byte embedded Read Tag of the tag "dint"
	frame := []byte{serviceUnconnectedSend, 0x02, 0x20, 0x06, 0x24, 0x01, 0x11, 0x22}
	embedded := readTagRequest(tagPath("dint"), 1)
	head := binary.LittleEndian.AppendUint16(slices.Clone(frame), uint16(len(embedded)))
	head = append(head, embedded...)

	for _, tt := range []struct {
		name string
		cip  []byte
		want string
	}{
		{
			"a bare service byte",
			[]byte{serviceUnconnectedSend},
			"has no request path size",
		},
		{
			"a request path of two words announced in five bytes",
			[]byte{serviceUnconnectedSend, 0x02, 0x20, 0x06, 0x24},
			"no request path of 2 words",
		},
		{
			"an unconnected data item with no service byte",
			nil,
			"has no service",
		},
		{
			"tick fields and an embedded size announced in three bytes",
			[]byte{serviceUnconnectedSend, 0x01, 0x20, 0x06, 0x11, 0x22, 0x05},
			"no tick fields and embedded size",
		},
		{
			"an embedded size of five bytes announced over four",
			slices.Concat(
				frame,
				binary.LittleEndian.AppendUint16(nil, 5),
				[]byte{0x4C, 0x01, 0x20, 0x64}, // the four bytes the size of five announces over
			),
			"has no embedded request of 5 bytes",
		},
		{
			"an odd embedded request with no pad after it",
			slices.Concat(
				frame,
				binary.LittleEndian.AppendUint16(nil, 5),
				[]byte{0x4C, 0x01, 0x20, 0x64, 0x01}, // the five-byte embedded request, nothing after it
			),
			"has no pad after an embedded request of 5 bytes",
		},
		{
			"an embedded requested path of three words announced in seven bytes",
			slices.Concat(
				frame,
				binary.LittleEndian.AppendUint16(nil, 7),
				[]byte{0x4C, 0x03, 0x91, 0x04, 0x64, 0x00, 0x00}, // the seven-byte embedded request
				[]byte{0x00},                   // the pad of the odd one
				[]byte{0x01, 0x00, 0x01, 0x00}, // route path size, Reserved, route path
			),
			"no requested path of 3 words",
		},
		{
			"a route path size with no Reserved byte behind it",
			slices.Concat(head, []byte{0x01}),
			"no route path size and Reserved byte",
		},
		{
			"an embedded request of one byte",
			slices.Concat(
				frame,
				binary.LittleEndian.AppendUint16(nil, 1),
				[]byte{0x4C, 0x00},             // the one-byte embedded request and its pad
				[]byte{0x01, 0x00, 0x01, 0x00}, // route path size, Reserved, route path
			),
			"has no requested path size",
		},
		{
			"a route path of two words behind a size of one",
			slices.Concat(head, []byte{0x01, 0x00, 0x01, 0x00, 0x01, 0x00}),
			"route path bytes after a size of 1 words",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// a server that reports the malformed request has an Err at
			// cleanup, so it is built on a TB that records the failure
			// instead of stopping the test before it can check it
			tb := &fakeTB{}
			srv := faulteip.New(tb)
			srv.PutTag(tagPath("dint"), 0xC4, dint12345())
			conn, handle := dialSession(t, srv)

			expectReported(t, srv, conn, handle, cpf(0x0000, nil, 0x00B2, tt.cip), tt.want)

			// the cleanup the server registered fails the test with the same
			// error, so a test that forgets to check Err still fails
			tb.runCleanups()
			if !strings.Contains(tb.errors.String(), tt.want) {
				t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
			}
		})
	}
}

// TestUnconnectedGetAttributeSingleIsServedFromTheTagTable pins the second
// service the tag table serves: a Get Attribute Single is answered with the
// attribute's value and no type word, as the service's reply carries the
// value in the type its object defines.
func TestUnconnectedGetAttributeSingleIsServedFromTheTagTable(t *testing.T) {
	srv := faulteip.New(t)
	// class 100, instance 1, attribute 3: a path the table has, read with
	// the service that reads attributes
	path := []byte{0x20, 0x64, 0x24, 0x01, 0x30, 0x03}
	srv.PutTag(path, 0xC4, dint12345())
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle, unconnectedSend(getAttrSingleRequest(path)),
		rrCIP([]byte{0x8E, 0x00, 0x00, 0x00, 0x39, 0x30, 0x00, 0x00}))

	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
}

// TestAnUnknownTagIsAnsweredNotDropped pins the reason this server serves
// reads at all: a read of a path the tag table does not have is answered
// with a CIP status — path destination unknown, the general status gologix
// names CIPStatus_PathDestinationUnknown — and not by dropping the
// connection, which is what gologix's own server does, so the refusal path
// cannot be exercised against it at all.
func TestAnUnknownTagIsAnsweredNotDropped(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("missing"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x05, 0x00}))

	// the connection, its session and the honest tag all survived the
	// unknown one
	if !c.Open() {
		t.Fatal("the server dropped the connection on an unknown tag")
	}
	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1: the unknown tag was answered, so it was read", c.UnconnectedReads())
	}
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
}

// TestPutTagOnAPathTheTableHoldsReplacesTheEntry pins PutTag's replacement
// semantics: putting a path the table already holds replaces that entry, so
// reads of the path are answered from the new tag. A table that silently
// ignored the re-put would keep answering from the old value.
func TestPutTagOnAPathTheTableHoldsReplacesTheEntry(t *testing.T) {
	srv := faulteip.New(t)
	path := tagPath("dint")
	srv.PutTag(path, 0xC4, dint12345())
	srv.PutTag(path, 0xC4, binary.LittleEndian.AppendUint32(nil, 54321))
	conn, handle := dialSession(t, srv)

	// a DINT 54321 is 31 D4 00 00, little-endian
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(path, 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x31, 0xD4, 0x00, 0x00}))
}

// TestAFaultOnAReplacedTagStopsFiring pins the other half of the replacement
// semantics, the reason the handle exists: a fault cannot name a tag the
// table does not hold, and the replace takes the replaced handle out of the
// table, so a refusal armed on it stops firing. A refusal that kept firing
// would answer reads of a tag the table no longer holds.
func TestAFaultOnAReplacedTagStopsFiring(t *testing.T) {
	srv := faulteip.New(t)
	path := tagPath("dint")
	replaced := srv.PutTag(path, 0xC4, dint12345())
	refuse := srv.RefuseTagRead(replaced, 0x04, 0x0311)
	srv.PutTag(path, 0xC4, binary.LittleEndian.AppendUint32(nil, 54321))
	conn, handle := dialSession(t, srv)

	// the table holds the new tag, not the replaced one, so the read is
	// served from it and the refusal does not answer
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(path, 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x31, 0xD4, 0x00, 0x00}))
	if refuse.Count() != 0 {
		t.Errorf("Count = %d, want 0: the table no longer holds the tag the refusal was armed on", refuse.Count())
	}
}

// TestRefuseTagReadSendsTheStatusItWasArmedWith pins that the per-tag
// refusal carries exactly what it was armed with, asserted on the socket
// for the reason refusal_test.go gives: the additional status words cannot
// be seen through a client. The refusal takes the handle PutTag handed
// back, answers every read of that tag, of both services, and leaves reads
// of every other tag to the tag table.
func TestRefuseTagReadSendsTheStatusItWasArmedWith(t *testing.T) {
	srv := faulteip.New(t)
	dint := srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	real := srv.PutTag(tagPath("real"), 0xC4, dint12345())
	refuse := srv.RefuseTagRead(dint, 0x04, 0x0311, 0x0312)
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// the general status and both additional words in wire order
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x04, 0x02, 0x11, 0x03, 0x12, 0x03}))
	if refuse.Count() != 1 {
		t.Errorf("Count = %d, want 1", refuse.Count())
	}

	// a Get Attribute Single of the same tag is refused alike, with its own
	// reply service
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(getAttrSingleRequest(tagPath("dint"))),
		rrCIP([]byte{0x8E, 0x00, 0x04, 0x02, 0x11, 0x03, 0x12, 0x03}))

	// another tag is still served from the table, and the refusal does not
	// answer it
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("real"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
	if refuse.Count() != 2 || real == nil {
		t.Errorf("Count = %d, want 2: the refusal must answer only its own tag", refuse.Count())
	}

	if c.UnconnectedReads() != 3 {
		t.Errorf("UnconnectedReads = %d, want 3: a refused read is a read", c.UnconnectedReads())
	}
	if !c.Open() {
		t.Fatal("the server closed the connection on a refused read")
	}
}

// TestTagRefusalGuards pins the arm-time guards the per-tag refusal needs: a
// nil handle can never fire, a success status accepts the read it is armed to
// refuse, more than 255 additional words overflow the reply's one-byte count
// of them, and two refusals on one tag would answer the same request; the
// full 255 words arm and reach the wire, as the case below pins. Each
// refused arming fails the test, and the server is left honest.
func TestTagRefusalGuards(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	t.Cleanup(tb.runCleanups)
	tag := srv.PutTag(tagPath("dint"), 0xC4, dint12345())

	if f := srv.RefuseTagRead(nil, 0x01); f.Fired() {
		t.Error("a fault armed without a tag fired")
	}
	if !strings.Contains(tb.fatal.String(), "nil") {
		t.Errorf("arming a refusal without a tag did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	if f := srv.RefuseTagRead(tag, 0x00); f.Fired() {
		t.Error("a fault armed with a success status fired")
	}
	if !strings.Contains(tb.fatal.String(), "0x00") || !strings.Contains(tb.fatal.String(), "success") {
		t.Errorf("arming a refusal with a success status did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	words := make([]uint16, 256)
	if f := srv.RefuseTagRead(tag, 0x01, words...); f.Fired() {
		t.Error("a fault armed with 256 additional words fired")
	}
	if !strings.Contains(tb.fatal.String(), "256") {
		t.Errorf("arming 256 additional words did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	tb.fatal.Reset()

	first := srv.RefuseTagRead(tag, 0x04, 0x0311)
	_ = srv.RefuseTagRead(tag, 0x08)
	if !strings.Contains(tb.fatal.String(), "already armed") {
		t.Errorf("arming a second refusal on one tag did not fail the test; Fatalf got %q", tb.fatal.String())
	}
	first.Disarm()
	tb.fatal.Reset()

	// 255 additional words are the most the reply's one-byte count of them
	// can announce, so they arm and reach the wire, like the Forward Open
	// refusals of TestTheFullAdditionalStatusWordCountCanBeArmed; a guard
	// that refused 255 too would fail the arming here, for a legal one
	words255 := make([]uint16, 255)
	full := srv.RefuseTagRead(tag, 0x04, words255...)
	if tb.fatal.Len() != 0 {
		t.Fatalf("arming the full 255 additional words failed the test; Fatalf got %q", tb.fatal.String())
	}

	// the refusal carries the full count: 0xFF in the size byte and the
	// words themselves after the status
	conn, handle := dialSession(t, srv)
	want := append([]byte{0xCC, 0x00, 0x04, 0xFF}, make([]byte, 2*len(words255))...)
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)), rrCIP(want))
	full.Disarm()

	// the slot is free again and the server honest: the tag reads from the
	// table
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
	if first.Count() != 0 {
		t.Errorf("Count = %d after Disarm, want 0", first.Count())
	}
}

// TestTagRefusalsOnDifferentTagsAnswerIndependently pins that the tag slot
// holds one refusal per tag: two tags can be refused at once, each with its
// own status, and neither answers the other's reads.
func TestTagRefusalsOnDifferentTagsAnswerIndependently(t *testing.T) {
	srv := faulteip.New(t)
	a := srv.PutTag(tagPath("a"), 0xC4, binary.LittleEndian.AppendUint32(nil, 1))
	b := srv.PutTag(tagPath("b"), 0xC4, binary.LittleEndian.AppendUint32(nil, 2))
	refuseA := srv.RefuseTagRead(a, 0x04, 0x0311)
	refuseB := srv.RefuseTagRead(b, 0x08)
	conn, handle := dialSession(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("a"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x04, 0x01, 0x11, 0x03}))
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("b"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x08, 0x00}))

	if refuseA.Count() != 1 || refuseB.Count() != 1 {
		t.Errorf("Count: a = %d, b = %d, want 1 each", refuseA.Count(), refuseB.Count())
	}
}

// TestUnconnectedReadsAreCounted pins the unconnected-read counter's
// positive control: a read over the unconnected transport is counted, and
// connected traffic on the same connection is not — and the two counters
// are disjoint in both directions, so the unconnected read is not counted by
// the connected counter either, and the connected Read Tag the connected
// traffic sends is counted by it.
func TestUnconnectedReadsAreCounted(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	if c.UnconnectedReads() != 0 {
		t.Fatalf("UnconnectedReads = %d on a connection that carried nothing, want 0", c.UnconnectedReads())
	}
	if c.ConnectedRequests() != 0 {
		t.Fatalf("ConnectedRequests = %d on a connection that carried nothing, want 0", c.ConnectedRequests())
	}
	expectUnconnectedReply(t, conn, handle,
		unconnectedSend(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
	if c.UnconnectedReads() != 1 {
		t.Fatalf("UnconnectedReads = %d after an unconnected read, want 1", c.UnconnectedReads())
	}
	if c.ConnectedRequests() != 0 {
		t.Errorf("ConnectedRequests = %d after an unconnected read, want 0: the two counters are disjoint", c.ConnectedRequests())
	}

	// connected traffic on the same connection is not unconnected reads:
	// an open, then a connected Read Tag on the connection it opened
	ot, _ := openCIP(t, conn, handle, serviceForwardOpen, 1)
	send(t, conn, request{cmd: cmdSendUnitData, handle: handle, body: unitData(ot, serviceReadTag)})
	if _, _, ok := readReply(conn, within); !ok {
		t.Fatal("no reply to the connected request")
	}
	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d after connected traffic, want 1: the connected request was counted as an unconnected read", c.UnconnectedReads())
	}
	if c.ConnectedRequests() != 1 {
		t.Errorf("ConnectedRequests = %d after a connected Read Tag, want 1: a connected request is counted whatever service it carries", c.ConnectedRequests())
	}
}

// TestADroppedConnectedRequestIsCounted pins the connected counter's place on
// the fault path: a request is counted before the reply or the socket close,
// honest or by a fault, so a Get Attribute Single that DropOnGetAttribute
// closes the socket on is still counted. The counter is what says a dropped
// request arrived at all, so it must not lie on the fault path, which is the
// path this package exists to test.
func TestADroppedConnectedRequestIsCounted(t *testing.T) {
	srv := faulteip.New(t)
	srv.DropOnGetAttribute()
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	ot, _ := openCIP(t, conn, handle, serviceForwardOpen, 1)
	send(t, conn, request{cmd: cmdSendUnitData, handle: handle, body: unitData(ot, serviceGetAttrSingle)})

	deadline := time.Now().Add(within)
	for !c.Dropped() {
		if time.Now().After(deadline) {
			t.Fatal("the connected Get Attribute Single was not dropped")
		}
		time.Sleep(time.Millisecond)
	}
	if c.ConnectedRequests() != 1 {
		t.Errorf("ConnectedRequests = %d, want 1: a dropped request is a request", c.ConnectedRequests())
	}
}

// TestATruncatedSendUnitDataIsReported is the SendUnitData twin of
// TestATruncatedUnconnectedSendIsReported: a connected request that stops
// short of its service byte is reported through Err and counted not at all,
// instead of being counted as a request the server cannot answer.
func TestATruncatedSendUnitDataIsReported(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// a connected request with a sequence count and no service byte after it
	id := binary.LittleEndian.AppendUint32(nil, 0x10203040)
	send(t, conn, request{cmd: cmdSendUnitData, handle: handle,
		body: cpf(0x00A1, id, 0x00B1, []byte{0x01, 0x00})})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("a truncated SendUnitData was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(srv.Err().Error(), "SendUnitData") {
		t.Fatalf("Err = %v, want the truncated SendUnitData", srv.Err())
	}
	if c.ConnectedRequests() != 0 {
		t.Errorf("ConnectedRequests = %d, want 0: a request too short to parse was counted as a request", c.ConnectedRequests())
	}

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), "SendUnitData") {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

// TestConnectedRequestsAreCounted pins the connected-request counter's
// positive control. ConnectedRequests = 0 is an absence claim — a counter
// that is never incremented also stays zero — so a real connected client
// must be counted, and the unconnected traffic of its connect must not be:
// the Forward Open that opens the connection is not a read.
func TestConnectedRequestsAreCounted(t *testing.T) {
	srv := faulteip.New(t)
	client := newClient(t, srv)

	if err := client.Connect(); err != nil {
		t.Fatalf("could not set the test up: Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })
	c := onlyConn(t, srv)

	if c.ConnectedRequests() != 0 {
		t.Fatalf("ConnectedRequests = %d after a connect that sent none, want 0", c.ConnectedRequests())
	}
	if c.UnconnectedReads() != 0 {
		t.Fatalf("UnconnectedReads = %d after a connect, want 0: the Forward Open is not a read", c.UnconnectedReads())
	}

	// the server answers a connected request with "service not supported",
	// which gologix does not check; the counter is what says it arrived
	if _, err := client.GetAttrSingle(1, 1, 1); err != nil {
		t.Fatalf("GetAttrSingle: %v: the request never reached the server", err)
	}
	if c.ConnectedRequests() != 1 {
		t.Fatalf("ConnectedRequests = %d after a connected request, want 1: a connected client was not counted", c.ConnectedRequests())
	}
	if c.UnconnectedReads() != 0 {
		t.Errorf("UnconnectedReads = %d after a connected request, want 0", c.UnconnectedReads())
	}

	if _, err := client.GetAttrSingle(1, 1, 2); err != nil {
		t.Fatalf("GetAttrSingle: %v: the request never reached the server", err)
	}
	if c.ConnectedRequests() != 2 {
		t.Errorf("ConnectedRequests = %d after a second request, want 2", c.ConnectedRequests())
	}
}
