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
// served from the tag table, the tag read refusal, and the counters. Most of
// them talk over a raw socket, for the reason refusal_test.go gives, and
// because the gologix client cannot send an Unconnected Send at all. The
// requests are built from the tables, field for field.
//
// The refusals are armed with additional status words 0x1234 and 0x5678.
// They are arbitrary: the server copies them to the wire without reading
// them, and they match no additional status Volume 1 defines.

// dint12345 is the value of a DINT 12345.
func dint12345() []byte {
	return binary.LittleEndian.AppendUint32(nil, 12345)
}

// typeDINT is the type word of a DINT: the Vol. 1 Table C-6.1 type code
// 0xC4 in 16 bits.
const typeDINT = 0x00C4

// dintTag puts the tag name, a DINT 12345, in srv's tag table.
func dintTag(srv *faulteip.Server, name string) *faulteip.Tag {
	return srv.PutTag(tagPath(name), typeDINT, dint12345())
}

// dint54321 is the value of a DINT 54321.
func dint54321() []byte {
	return binary.LittleEndian.AppendUint32(nil, 54321)
}

// dint12345ReadReply is the reply body to a Read Tag of one element of the
// DINT 12345: the reply service 0xCC, reserved, status 0, no additional
// status, the DINT type word C4 00 and the value 39 30 00 00. It is a
// literal, so a reply the server builds wrong cannot match it by being built
// the same way.
func dint12345ReadReply() []byte {
	return rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00})
}

// dint54321ReadReply is dint12345ReadReply for the DINT 54321, 31 D4 00 00.
func dint54321ReadReply() []byte {
	return rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x31, 0xD4, 0x00, 0x00})
}

// tagPath is the request path of a tag read: the ANSI Extended Symbol data
// segment of name (Vol. 1 §C-1.4.5.2), 0x91, the name's length, the name's
// bytes and a pad byte after an odd one, whole words.
func tagPath(name string) []byte {
	p := []byte{0x91, byte(len(name))}
	p = append(p, name...)
	if len(p)%2 == 1 {
		p = append(p, 0)
	}

	return p
}

// readTagRequest is a Read Tag request for path with count elements: the
// service, the request path size in words, the path, the element count.
func readTagRequest(path []byte, count uint16) []byte {
	req := []byte{serviceReadTag, byte(len(path) / 2)}
	req = append(req, path...)

	return binary.LittleEndian.AppendUint16(req, count)
}

// getAttrSingleRequest is a Get Attribute Single request for path: the
// service, the request path size and the path, and no service data.
func getAttrSingleRequest(path []byte) []byte {
	req := []byte{serviceGetAttrSingle, byte(len(path) / 2)}

	return append(req, path...)
}

// unconnectedSendHeader is the start of every Unconnected Send the tests
// build: the service, the request path to the Connection Manager (class 6,
// instance 1) and the two tick fields. Its Priority/Time_tick 0x0A keeps the
// bits §3-5.5.1.3 reserves zero.
func unconnectedSendHeader() []byte {
	return []byte{serviceUnconnectedSend, 0x02, 0x20, 0x06, 0x24, 0x01, 0x0A, 0x22}
}

// unconnectedSendCIP is the Unconnected Send of embedded, framed as Volume 1
// Table 3-5.22 frames it.
func unconnectedSendCIP(embedded []byte) []byte {
	cip := binary.LittleEndian.AppendUint16(unconnectedSendHeader(), uint16(len(embedded)))
	cip = append(cip, embedded...)
	if len(embedded)%2 == 1 {
		cip = append(cip, 0x00) // the pad of an odd embedded request
	}
	// the route path size 1 word, the Reserved byte Table 3-5.22 sets to
	// zero, then the route path: one port segment (§C-1.4.1), port 1, link 0
	return append(cip, 0x01, 0x00, 0x01, 0x00)
}

// unconnectedSendBody is the SendRRData body that carries the Unconnected
// Send of embedded.
func unconnectedSendBody(embedded []byte) []byte {
	return rrCIP(unconnectedSendCIP(embedded))
}

// expectUnconnectedReply sends a SendRRData body and fails the test unless
// the reply body is exactly want, byte for byte: a reply with a field in the
// wrong place does not pass as one with the right bytes somewhere in it.
func expectUnconnectedReply(t *testing.T, conn net.Conn, handle uint32, body []byte, want []byte) {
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

// expectReported sends a request the server must refuse to parse and fails
// the test unless the server reports it through Err and answers it not at
// all. A guard relaxed so the server reads past the request panics in the
// server's goroutine instead, which ends the whole test binary with a
// failure.
func expectReported(t *testing.T, srv *faulteip.Server, conn net.Conn, r request, want string) {
	t.Helper()

	send(t, conn, r)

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

// TestSpecV1_Table2_4_1_AnUnconnectedReadIsServed pins Volume 1 Table 2-4.1:
// a request carries its service, its request path size in words, its request
// path and its service data. Both the Unconnected Send and the read it embeds
// are framed that way, and the reply is served whole.
func TestSpecV1_Table2_4_1_AnUnconnectedReadIsServed(t *testing.T) {
	srv := faulteip.New(t)
	dintTag(srv, "dint")
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		dint12345ReadReply())

	// the read was counted, and the connection and its session survived it
	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
	if !c.Open() {
		t.Fatal("the connection was closed by an unconnected read")
	}
	expectProbeIsNextReply(t, conn, handle)
}

// TestSpecV1_Table3_5_22_AnOddEmbeddedRequestIsPadded pins the one field
// of Volume 1 Table 3-5.22 no even request ever carries: the pad byte after
// an odd embedded request. The Read Tag and Get Attribute Single requests
// the other tests send are even, so the embedded request here is synthetic.
// A parser that did not skip the pad would read the route path size one
// byte late and refuse the send, so an answer shows the pad was skipped.
func TestSpecV1_Table3_5_22_AnOddEmbeddedRequestIsPadded(t *testing.T) {
	srv := faulteip.New(t)
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// Get Attribute All, a request path of one word, one byte of data:
	// five bytes, so the Unconnected Send carries the pad
	odd := []byte{0x01, 0x01, 0x20, 0x64, 0x01}
	expectUnconnectedReply(t, conn, handle, unconnectedSendBody(odd),
		rrCIP([]byte{0x81, 0x00, 0x08, 0x00}))

	if c.UnconnectedReads() != 0 {
		t.Errorf("UnconnectedReads = %d, want 0: a service the server does not serve is not a read",
			c.UnconnectedReads())
	}
}

// TestSpecV1_Table3_5_22_TheReservedByteIsCarriedAndConsumed pins the field
// of Table 3-5.22 between the route path size and the route path: "Reserved
// byte. Shall be set to zero (0)." The server consumes the byte, so a send
// that carries it is served. The server does not check the byte's value
// either. A send with 0xFF there breaks the table's rule, and the server is
// lenient and serves it all the same.
func TestSpecV1_Table3_5_22_TheReservedByteIsCarriedAndConsumed(t *testing.T) {
	srv := faulteip.New(t)
	dintTag(srv, "dint")
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// a send that carries the Reserved byte as zero
	body := unconnectedSendBody(readTagRequest(tagPath("dint"), 1))
	expectUnconnectedReply(t, conn, handle, body, dint12345ReadReply())

	// the same send with 0xFF in the Reserved byte, which the table does not
	// allow and the server serves all the same
	body[len(body)-3] = 0xFF // the Reserved byte, before the two-byte route path
	expectUnconnectedReply(t, conn, handle, body, dint12345ReadReply())

	if c.UnconnectedReads() != 2 {
		t.Errorf("UnconnectedReads = %d, want 2: both sends, the zero and the non-zero Reserved byte, were served",
			c.UnconnectedReads())
	}
}

// TestATruncatedUnconnectedSendIsReported pins the length guard of the
// Unconnected Send parse, which the fault lookup never hides: an
// Unconnected Send whose route path size announces two words but carries one
// is reported even with a tag read refusal armed, and is not counted as
// answered.
func TestATruncatedUnconnectedSendIsReported(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	tag := dintTag(srv, "dint")
	refuse := srv.RefuseTagRead(tag, 0x04, 0x1234)
	conn, handle := dialSession(t, srv)

	// a route path size of two words in front of one word of route path
	body := unconnectedSendBody(readTagRequest(tagPath("dint"), 1))
	body[len(body)-4] = 0x02 // the route path size, before the Reserved byte
	expectReported(t, srv, conn, request{cmd: cmdSendRRData, handle: handle, body: body}, "route path")

	if refuse.Fired() {
		t.Error("a request too short to parse was counted as answered by the refusal")
	}
	if c := onlyConn(t, srv); c.UnconnectedReads() != 0 {
		t.Errorf("UnconnectedReads = %d, want 0: a request too short to parse was counted as a read",
			c.UnconnectedReads())
	}

	expectCleanupReports(t, tb, "route path")
}

// TestEveryUnconnectedSendFieldIsCheckedAgainstTheLengthItAnnounces sends,
// for each length guard of the Unconnected Send parse, a request one byte
// shorter than the guard requires. The last case instead carries more route
// path than its size announces. The request path and embedded size guards
// each get a second row, of one word and of 258 bytes, sizes no other row
// carries: a parse that fixes the request path size at the Connection
// Manager's two words, or reads Message_Request_Size as one byte, cannot
// echo those rows' sizes and pass as one reading the wire.
func TestEveryUnconnectedSendFieldIsCheckedAgainstTheLengthItAnnounces(t *testing.T) {
	// an Unconnected Send of a read, without the route path size, Reserved
	// byte and route path
	read := unconnectedSendCIP(readTagRequest(tagPath("dint"), 1))
	beforeRoutePath := read[:len(read)-4]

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
			"a request path of one word announced in three bytes",
			[]byte{serviceUnconnectedSend, 0x01, 0x20},
			"no request path of 1 words",
		},
		{
			"tick fields and an embedded size announced in three bytes",
			[]byte{serviceUnconnectedSend, 0x01, 0x20, 0x06, 0x0A, 0x22, 0x05},
			"no tick fields and embedded size",
		},
		{
			"an embedded size of five bytes announced over four",
			slices.Concat(
				unconnectedSendHeader(),
				binary.LittleEndian.AppendUint16(nil, 5),
				[]byte{0x4C, 0x01, 0x20, 0x64}, // the four bytes the size of five announces over
			),
			"has no embedded request of 5 bytes",
		},
		{
			"an embedded size of 258 bytes announced over 257",
			slices.Concat(
				unconnectedSendHeader(),
				binary.LittleEndian.AppendUint16(nil, 258),
				// the 258-byte read, one byte short: a 252-char name, the
				// most one ANSI Extended Symbol segment's length byte carries
				readTagRequest(tagPath(strings.Repeat("a", 252)), 1)[:257],
			),
			"has no embedded request of 258 bytes",
		},
		{
			"an odd embedded request with no pad after it",
			slices.Concat(
				unconnectedSendHeader(),
				binary.LittleEndian.AppendUint16(nil, 5),
				[]byte{0x4C, 0x01, 0x20, 0x64, 0x01}, // the five-byte embedded request, nothing after it
			),
			"has no pad after an embedded request of 5 bytes",
		},
		{
			"an embedded request path of three words announced in seven bytes",
			slices.Concat(
				unconnectedSendHeader(),
				binary.LittleEndian.AppendUint16(nil, 7),
				[]byte{0x4C, 0x03, 0x91, 0x04, 0x64, 0x00, 0x00}, // the seven-byte embedded request
				[]byte{0x00},                   // the pad of the odd one
				[]byte{0x01, 0x00, 0x01, 0x00}, // route path size, Reserved, route path
			),
			"no request path of 3 words",
		},
		{
			"a route path size with no Reserved byte behind it",
			slices.Concat(beforeRoutePath, []byte{0x01}),
			"no route path size and Reserved byte",
		},
		{
			"an embedded request of one byte",
			slices.Concat(
				unconnectedSendHeader(),
				binary.LittleEndian.AppendUint16(nil, 1),
				[]byte{0x4C, 0x00},             // the one-byte embedded request and its pad
				[]byte{0x01, 0x00, 0x01, 0x00}, // route path size, Reserved, route path
			),
			"has no request path size",
		},
		{
			"a route path of two words behind a size of one",
			slices.Concat(beforeRoutePath, []byte{0x01, 0x00, 0x01, 0x00, 0x01, 0x00}),
			"route path bytes after a size of 1 words",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// a server that reports the malformed request has an Err at
			// cleanup, so it is built on a TB that records the failure
			// instead of stopping the test before it can check it
			tb := &fakeTB{}
			srv := faulteip.New(tb)
			dintTag(srv, "dint")
			conn, handle := dialSession(t, srv)

			body := rrCIP(tt.cip)
			expectReported(t, srv, conn, request{cmd: cmdSendRRData, handle: handle, body: body}, tt.want)

			expectCleanupReports(t, tb, tt.want)
		})
	}
}

// TestSpec_Table2_6_1_AMisframedUnconnectedRequestIsReported pins the
// common packet format of a SendRRData request, Volume 2 Table 2-6.1: at
// least two items, the null address item (Table 2-6.4), then the unconnected
// data item 0x00B2 (Table 2-6.7), whose Length covers the message. Each case
// breaks one of these rules, or stops short of a field the server reads.
func TestSpec_Table2_6_1_AMisframedUnconnectedRequestIsReported(t *testing.T) {
	read := unconnectedSendCIP(readTagRequest(tagPath("dint"), 1))
	valid := unconnectedSendBody(readTagRequest(tagPath("dint"), 1))

	for _, tt := range []struct {
		name string
		body []byte
		want string
	}{
		{
			"a body of 7 bytes",
			valid[:7],
			"ends before its item count",
		},
		{
			"a body of 11 bytes",
			valid[:11],
			"ends before its address item",
		},
		{
			"a body of 15 bytes",
			valid[:15],
			"ends before its data item's type and length",
		},
		{
			"an item count of 1",
			// the 3-index slice keeps the append from writing over valid
			slices.Concat(binary.LittleEndian.AppendUint16(valid[:6:6], 1), valid[8:]),
			"carries 1 items",
		},
		{
			"a connected address item with a length of 0",
			cpf(itemConnectedAddress, nil, itemUnconnectedData, read),
			"address item 0x00A1 of 0 bytes",
		},
		{
			"a null address item with a length of 4",
			cpf(itemNull, make([]byte, 4), itemUnconnectedData, read),
			"address item 0x0000 of 4 bytes",
		},
		{
			"a connected data item",
			cpf(itemNull, nil, itemConnectedData, read),
			"data item 0x00B1",
		},
		{
			"a data item one byte longer than the request carries",
			valid[:len(valid)-1],
			"has no unconnected data item of",
		},
		{
			"an unconnected data item with no service byte",
			rrCIP(nil),
			"has no service",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tb := &fakeTB{}
			srv := faulteip.New(tb)
			dintTag(srv, "dint")
			conn, handle := dialSession(t, srv)

			expectReported(t, srv, conn, request{cmd: cmdSendRRData, handle: handle, body: tt.body}, tt.want)

			expectCleanupReports(t, tb, tt.want)
		})
	}
}

// TestSpec_2_6_1_AnItemAfterTheDataItemIsIgnored pins Volume 2 §2-6.1, of
// the common packet format: "Additional optional items may follow." §3-3.9.1
// places Sockaddr Info items there, so a read followed by one is served. The
// data item is cut to its Length, so the item behind it is not read as route
// path.
func TestSpec_2_6_1_AnItemAfterTheDataItemIsIgnored(t *testing.T) {
	srv := faulteip.New(t)
	dintTag(srv, "dint")
	conn, handle := dialSession(t, srv)

	valid := unconnectedSendBody(readTagRequest(tagPath("dint"), 1))
	// Sockaddr Info, O->T: type id 0x8000 (Table 2-6.3), then the 16 bytes
	// of Table 2-6.9, in big endian order: sin_family AF_INET = 2, sin_port
	// 0x08AE, sin_addr 127.0.0.1, eight bytes of sin_zero
	sockaddr := slices.Concat(
		[]byte{0x00, 0x80, 0x10, 0x00},
		[]byte{0x00, 0x02, 0x08, 0xAE, 0x7F, 0x00, 0x00, 0x01},
		make([]byte, 8),
	)
	body := slices.Concat(
		// the 3-index slice keeps the append from writing over valid
		binary.LittleEndian.AppendUint16(valid[:6:6], 3),
		valid[8:],
		sockaddr,
	)

	expectUnconnectedReply(t, conn, handle, body, dint12345ReadReply())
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
	srv.PutTag(path, typeDINT, dint12345())
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle, unconnectedSendBody(getAttrSingleRequest(path)),
		rrCIP([]byte{0x8E, 0x00, 0x00, 0x00, 0x39, 0x30, 0x00, 0x00}))

	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d, want 1", c.UnconnectedReads())
	}
}

// TestAnUnknownTagIsAnsweredNotDropped pins that a read of a path the tag
// table does not have is answered with general status 0x05, path
// destination unknown, and the connection stays open.
func TestAnUnknownTagIsAnsweredNotDropped(t *testing.T) {
	srv := faulteip.New(t)
	dintTag(srv, "dint")
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("missing"), 1)),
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
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		dint12345ReadReply())
}

// TestPutTagOnAPathTheTableHoldsReplacesTheTag pins PutTag's replacement
// semantics: putting a path the table already holds replaces that tag, so
// reads of the path are answered from the new tag. A table that silently
// ignored the re-put would keep answering from the old value.
func TestPutTagOnAPathTheTableHoldsReplacesTheTag(t *testing.T) {
	srv := faulteip.New(t)
	path := tagPath("dint")
	srv.PutTag(path, typeDINT, dint12345())
	srv.PutTag(path, typeDINT, dint54321())
	conn, handle := dialSession(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(path, 1)),
		dint54321ReadReply())
}

// TestPutTagCopiesItsArguments pins that PutTag keeps its own copy of path
// and value: a caller that reuses its buffers after PutTag changes neither
// what the tag answers with nor the tag a refusal is armed on.
func TestPutTagCopiesItsArguments(t *testing.T) {
	srv := faulteip.New(t)
	path := tagPath("dint")
	value := dint12345()
	tag := srv.PutTag(path, typeDINT, value)
	copy(path, tagPath("evil"))
	copy(value, []byte{0xFF, 0xFF, 0xFF, 0xFF})
	conn, handle := dialSession(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		dint12345ReadReply())

	srv.RefuseTagRead(tag, 0x04)
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x04, 0x00}))
}

// TestAFaultOnAReplacedTagStopsFiring pins the other half of the replacement
// semantics, the reason PutTag returns the tag: a fault cannot name a tag the
// table does not hold, and the replace takes the replaced tag out of the
// table, so a refusal armed on it stops firing. A refusal that kept firing
// would answer reads of a tag the table no longer holds.
func TestAFaultOnAReplacedTagStopsFiring(t *testing.T) {
	srv := faulteip.New(t)
	path := tagPath("dint")
	replaced := srv.PutTag(path, typeDINT, dint12345())
	srv.RefuseTagRead(replaced, 0x04, 0x1234)
	srv.PutTag(path, typeDINT, dint54321())
	conn, handle := dialSession(t, srv)

	// the table holds the new tag, not the replaced one, so the read is
	// served from it and the refusal does not answer
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(path, 1)),
		dint54321ReadReply())
}

// TestRefuseTagReadSendsTheStatusItWasArmedWith pins that the tag read
// refusal carries exactly what it was armed with, answers both read
// services of its tag, and leaves every other tag to the tag table.
func TestRefuseTagReadSendsTheStatusItWasArmedWith(t *testing.T) {
	srv := faulteip.New(t)
	dint := dintTag(srv, "dint")
	dintTag(srv, "other")
	refuse := srv.RefuseTagRead(dint, 0x04, 0x1234, 0x5678)
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	// the general status and both additional words in wire order
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x04, 0x02, 0x34, 0x12, 0x78, 0x56}))
	if refuse.Count() != 1 {
		t.Errorf("Count = %d, want 1", refuse.Count())
	}

	// a Get Attribute Single of the same tag is refused alike, with its own
	// reply service
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(getAttrSingleRequest(tagPath("dint"))),
		rrCIP([]byte{0x8E, 0x00, 0x04, 0x02, 0x34, 0x12, 0x78, 0x56}))

	// another tag is still served from the table, and the refusal does not
	// answer it
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("other"), 1)),
		dint12345ReadReply())
	if refuse.Count() != 2 {
		t.Errorf("Count = %d, want 2: the refusal must answer only its own tag", refuse.Count())
	}

	if c.UnconnectedReads() != 3 {
		t.Errorf("UnconnectedReads = %d, want 3: a refused read is a read", c.UnconnectedReads())
	}
	if !c.Open() {
		t.Fatal("the server closed the connection on a refused read")
	}
}

// TestRouteRefuseTagReadSendsTheUnconnectedSendReply pins the routing
// refusal on the wire: the reply service is the Unconnected Send's own,
// 0xD2, not the embedded read's, and the remaining path size follows the
// status words. Another tag is still served from the table.
func TestRouteRefuseTagReadSendsTheUnconnectedSendReply(t *testing.T) {
	srv := faulteip.New(t)
	dint := dintTag(srv, "dint")
	dintTag(srv, "real")
	refuse := srv.RouteRefuseTagRead(dint, 0x01, 3, 0x0311)
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	routingReply := rrCIP([]byte{0xD2, 0x00, 0x01, 0x01, 0x11, 0x03, 0x03})
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)), routingReply)
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(getAttrSingleRequest(tagPath("dint"))), routingReply)
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("real"), 1)), dint12345ReadReply())
	if refuse.Count() != 2 {
		t.Errorf("Count = %d, want 2: the refusal must answer both reads of its own tag and nothing else", refuse.Count())
	}
	if !c.Open() {
		t.Error("the server closed the connection on a refused read")
	}
}

// TestRouteRefuseTagReadGuards pins the arm-time guards RouteRefuseTagRead
// shares with RefuseTagRead: a nil handle, a success status and more than
// 255 additional words each fail the test and arm nothing.
func TestRouteRefuseTagReadGuards(t *testing.T) {
	for _, tt := range []struct {
		name string
		arm  func(srv *faulteip.Server, tag *faulteip.Tag)
		want []string
	}{
		{
			"a nil tag",
			func(srv *faulteip.Server, _ *faulteip.Tag) { srv.RouteRefuseTagRead(nil, 0x01, 3, 0x0311) },
			[]string{"nil"},
		},
		{
			"a success status",
			func(srv *faulteip.Server, tag *faulteip.Tag) { srv.RouteRefuseTagRead(tag, 0x00, 3) },
			[]string{"0x00", "success"},
		},
		{
			"256 additional words",
			func(srv *faulteip.Server, tag *faulteip.Tag) {
				srv.RouteRefuseTagRead(tag, 0x01, 3, make([]uint16, 256)...)
			},
			[]string{"256"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tb := newFakeTB(t)
			srv := faulteip.New(tb)
			tag := dintTag(srv, "dint")

			tt.arm(srv, tag)
			for _, want := range tt.want {
				if !strings.Contains(tb.fatal.String(), want) {
					t.Errorf("arming the refusal did not fail the test with %q; Fatalf got %q", want, tb.fatal.String())
				}
			}

			// the arming that failed left no refusal: the tag reads from the
			// table
			conn, handle := dialSession(t, srv)
			expectUnconnectedReply(t, conn, handle,
				unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
				dint12345ReadReply())
		})
	}
}

// TestTagRefusalGuards pins the arm-time guards of the tag read refusal. A
// nil tag, a replaced tag and another server's tag can never fire. A success
// status accepts the read it is armed to refuse. A partial-transfer status
// is one no refusal can carry: 0x06 travels with the bytes that fit the
// reply, and PartialTagRead sends those. More than 255 additional words
// overflow the reply's one-byte count of them. Two refusals on one tag
// would answer the same request. Each such arming fails the test and leaves
// the server honest. The full 255 words arm and reach the wire.
func TestTagRefusalGuards(t *testing.T) {
	for _, tt := range []struct {
		name string
		arm  func(t *testing.T, srv *faulteip.Server, tag *faulteip.Tag)
		want []string
	}{
		{
			"a nil tag",
			func(_ *testing.T, srv *faulteip.Server, _ *faulteip.Tag) { srv.RefuseTagRead(nil, 0x01) },
			[]string{"nil"},
		},
		{
			"a success status",
			func(_ *testing.T, srv *faulteip.Server, tag *faulteip.Tag) { srv.RefuseTagRead(tag, 0x00) },
			[]string{"0x00", "success"},
		},
		{
			"a partial-transfer status",
			func(_ *testing.T, srv *faulteip.Server, tag *faulteip.Tag) { srv.RefuseTagRead(tag, 0x06) },
			[]string{"0x06", "PartialTagRead"},
		},
		{
			"256 additional words",
			func(_ *testing.T, srv *faulteip.Server, tag *faulteip.Tag) {
				srv.RefuseTagRead(tag, 0x01, make([]uint16, 256)...)
			},
			[]string{"256"},
		},
		{
			// a tag a later PutTag replaced is not in this table, so a
			// refusal armed on it could never fire
			"a replaced tag",
			func(_ *testing.T, srv *faulteip.Server, _ *faulteip.Tag) {
				replaced := dintTag(srv, "old")
				dintTag(srv, "old")
				srv.RefuseTagRead(replaced, 0x01)
			},
			[]string{"does not hold this tag"},
		},
		{
			"another server's tag",
			func(t *testing.T, srv *faulteip.Server, _ *faulteip.Tag) {
				srv.RefuseTagRead(dintTag(faulteip.New(t), "dint"), 0x01)
			},
			[]string{"does not hold this tag"},
		},
		{
			"a second refusal on one tag",
			func(_ *testing.T, srv *faulteip.Server, tag *faulteip.Tag) {
				first := srv.RefuseTagRead(tag, 0x04, 0x1234)
				srv.RefuseTagRead(tag, 0x08)
				first.Disarm()
			},
			[]string{"already armed"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tb := newFakeTB(t)
			srv := faulteip.New(tb)
			tag := dintTag(srv, "dint")

			tt.arm(t, srv, tag)
			for _, want := range tt.want {
				if !strings.Contains(tb.fatal.String(), want) {
					t.Errorf("arming the refusal did not fail the test with %q; Fatalf got %q", want, tb.fatal.String())
				}
			}

			// the arming that failed left no refusal: the tag reads from the
			// table
			conn, handle := dialSession(t, srv)
			expectUnconnectedReply(t, conn, handle,
				unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
				dint12345ReadReply())
		})
	}

	t.Run("the full 255 additional words", func(t *testing.T) {
		// 255 additional words are the most the reply's one-byte count of
		// them can announce, as for the Forward Open refusals of
		// TestTheFullAdditionalStatusWordCountCanBeArmed. A guard that
		// refused 255 too would fail this arming.
		srv := faulteip.New(t)
		tag := dintTag(srv, "dint")
		words := make([]uint16, 255)
		full := srv.RefuseTagRead(tag, 0x04, words...)

		// the refusal carries the full count: 0xFF in the size byte and the
		// words themselves after the status
		conn, handle := dialSession(t, srv)
		want := append([]byte{0xCC, 0x00, 0x04, 0xFF}, make([]byte, 2*len(words))...)
		expectUnconnectedReply(t, conn, handle,
			unconnectedSendBody(readTagRequest(tagPath("dint"), 1)), rrCIP(want))
		full.Disarm()

		// the slot is free again and the server honest: the tag reads from
		// the table
		expectUnconnectedReply(t, conn, handle,
			unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
			dint12345ReadReply())
	})
}

// TestRefuseTagReadKeepsItsOwnAdditionalWords pins that the refusal copies
// the additional status words it was armed with: a caller that reuses its
// slice after arming does not change what the refusal sends.
func TestRefuseTagReadKeepsItsOwnAdditionalWords(t *testing.T) {
	srv := faulteip.New(t)
	tag := dintTag(srv, "dint")
	words := []uint16{0x1234}
	srv.RefuseTagRead(tag, 0x04, words...)
	words[0] = 0xFFFF
	conn, handle := dialSession(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x04, 0x01, 0x34, 0x12}))
}

// TestTagRefusalsOnDifferentTagsAnswerIndependently pins that each tag holds
// its own tag read refusal: two tags can be refused at once, each with its
// own status, and neither answers the other's reads.
func TestTagRefusalsOnDifferentTagsAnswerIndependently(t *testing.T) {
	srv := faulteip.New(t)
	a := srv.PutTag(tagPath("a"), typeDINT, binary.LittleEndian.AppendUint32(nil, 1))
	b := srv.PutTag(tagPath("b"), typeDINT, binary.LittleEndian.AppendUint32(nil, 2))
	refuseA := srv.RefuseTagRead(a, 0x04, 0x1234)
	refuseB := srv.RefuseTagRead(b, 0x08)
	conn, handle := dialSession(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("a"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x04, 0x01, 0x34, 0x12}))
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("b"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x08, 0x00}))

	if refuseA.Count() != 1 || refuseB.Count() != 1 {
		t.Errorf("Count: a = %d, b = %d, want 1 each", refuseA.Count(), refuseB.Count())
	}
}

// TestUnconnectedReadsAreCounted pins that an unconnected read is counted,
// and connected traffic on the same connection is not. The two counters are
// disjoint in both directions: the connected counter does not count the
// unconnected read, and it does count the connected Read Tag.
func TestUnconnectedReadsAreCounted(t *testing.T) {
	srv := faulteip.New(t)
	dintTag(srv, "dint")
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	if c.UnconnectedReads() != 0 {
		t.Fatalf("UnconnectedReads = %d on a connection that carried only RegisterSession, want 0",
			c.UnconnectedReads())
	}
	if c.ConnectedRequests() != 0 {
		t.Fatalf("ConnectedRequests = %d on a connection that carried only RegisterSession, want 0",
			c.ConnectedRequests())
	}
	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		dint12345ReadReply())
	if c.UnconnectedReads() != 1 {
		t.Fatalf("UnconnectedReads = %d after an unconnected read, want 1", c.UnconnectedReads())
	}
	if c.ConnectedRequests() != 0 {
		t.Errorf("ConnectedRequests = %d after an unconnected read, want 0: the two counters are disjoint",
			c.ConnectedRequests())
	}

	// connected traffic on the same connection is not unconnected reads:
	// an open, then a connected Read Tag on the connection it opened
	ot, _ := openCIP(t, conn, handle, serviceForwardOpen, 1)
	send(t, conn, request{cmd: cmdSendUnitData, handle: handle, body: unitData(ot, serviceReadTag)})
	if _, _, ok := readReply(conn, within); !ok {
		t.Fatal("no reply to the connected request")
	}
	if c.UnconnectedReads() != 1 {
		t.Errorf("UnconnectedReads = %d after connected traffic, want 1: "+
			"the connected request was counted as an unconnected read", c.UnconnectedReads())
	}
	if c.ConnectedRequests() != 1 {
		t.Errorf("ConnectedRequests = %d after a connected Read Tag, want 1: "+
			"a connected request is counted whatever service it carries", c.ConnectedRequests())
	}
}

// TestADroppedConnectedRequestIsCounted pins that a Get Attribute Single
// that DropOnGetAttribute closes the socket on is still counted: the counter
// is what says a dropped request arrived at all.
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

// TestDropOnGetAttributeDropsAnUnconnectedGetAttributeSingle pins that the
// drop fault answers an unconnected Get Attribute Single the way it answers a
// connected one, by closing the socket, while an unconnected Read Tag is still
// served from the tag table, and the dropped read is still counted.
func TestDropOnGetAttributeDropsAnUnconnectedGetAttributeSingle(t *testing.T) {
	srv := faulteip.New(t)
	srv.PutTag(tagPath("dint"), 0xC4, dint12345())
	drop := srv.DropOnGetAttribute()
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	expectUnconnectedReply(t, conn, handle,
		unconnectedSendBody(readTagRequest(tagPath("dint"), 1)),
		rrCIP([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
	if drop.Count() != 0 {
		t.Fatalf("Count = %d after a Read Tag, want 0: the fault answers only Get Attribute Single", drop.Count())
	}

	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: unconnectedSendBody(getAttrSingleRequest(tagPath("dint")))})
	deadline := time.Now().Add(within)
	for !c.Dropped() {
		if time.Now().After(deadline) {
			t.Fatal("the unconnected Get Attribute Single was not dropped")
		}
		time.Sleep(time.Millisecond)
	}
	if drop.Count() != 1 {
		t.Errorf("Count = %d, want 1", drop.Count())
	}
	if c.UnconnectedReads() != 2 {
		t.Errorf("UnconnectedReads = %d, want 2: a dropped read is a read", c.UnconnectedReads())
	}
}

// TestATruncatedSendUnitDataIsReported pins the length guards of the
// connected request parse: a request that stops short of its connected data
// item, a data item that announces more bytes than the request carries, and
// one too short for a sequence count and a service byte are each reported
// and counted not at all.
func TestATruncatedSendUnitDataIsReported(t *testing.T) {
	id := binary.LittleEndian.AppendUint32(nil, 0x10203040)
	valid := unitData(0x10203040, serviceGetAttrSingle)

	for _, tt := range []struct {
		name string
		body []byte
		want string
	}{
		{
			"a body of 19 bytes",
			valid[:19],
			"ends before its connected data item",
		},
		{
			"a data item one byte longer than the request carries",
			valid[:len(valid)-1],
			"has no connected data item of 4 bytes",
		},
		{
			"a sequence count and no service byte",
			cpf(itemConnectedAddress, id, itemConnectedData, []byte{0x01, 0x00}),
			"SendUnitData request of 22 bytes has no service",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tb := &fakeTB{}
			srv := faulteip.New(tb)
			conn, handle := dialSession(t, srv)
			c := waitForConn(t, srv)

			expectReported(t, srv, conn, request{cmd: cmdSendUnitData, handle: handle, body: tt.body}, tt.want)
			if c.ConnectedRequests() != 0 {
				t.Errorf("ConnectedRequests = %d, want 0: a request too short to parse was counted as a request",
					c.ConnectedRequests())
			}

			expectCleanupReports(t, tb, tt.want)
		})
	}
}

// TestConnectedRequestsAreCounted pins that a real connected client's
// requests are counted, since a counter that never counts also reads 0, and
// that the Forward Open of its connect is not counted as a read.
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
		t.Fatalf("ConnectedRequests = %d after a connected request, want 1: a connected client was not counted",
			c.ConnectedRequests())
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
