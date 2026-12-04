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

package unconnected

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/danomagnum/gologix"
)

// A raw target this file scripts, for the replies faulteip cannot produce:
// a partial transfer, a routing error, an illegal reply service, a
// reply with the wrong sender context, an encapsulation-status refusal, a
// RegisterSession reply no honest target sends, and the replies that stop
// one byte short of a length guard. It answers RegisterSession honestly
// unless the test scripts it, and hands every SendRRData to the test's
// handler, which returns the exact reply bytes. The assertions this file
// makes are on what the client does with bytes built for it, the pattern
// faulteip's own refusal tests give: a parser may only be trusted against
// bytes built for it.

// fakeReply is the answer the scripted target writes to one SendRRData.
type fakeReply struct {
	// encapStatus is the reply header's encapsulation status.
	encapStatus uint32
	// context, when set, replaces the request's sender context in the
	// reply: the way a desynchronized or broken target answers.
	context *uint64
	// cip is the CIP part of the unconnected data item.
	cip []byte
}

// registerScript is the answer the scripted target writes to a
// RegisterSession. Every field is nil when the test sets none, and then
// the reply is the honest one: the request's own sender context and the
// four bytes of Table 2-4.7, protocol version 1 and session options 0.
type registerScript struct {
	// context, when set, replaces the request's sender context in the
	// reply: the way a desynchronized or broken target answers.
	context *uint64
	// body, when set, replaces the reply's body.
	body []byte
}

// fakeTarget is a raw EtherNet/IP target that answers RegisterSession and
// hands every SendRRData to a handler the test sets.
type fakeTarget struct {
	ln net.Listener

	mu       sync.Mutex
	handler  func(hdr rawHeader, body []byte) fakeReply
	register registerScript
	requests int
}

func newFakeTarget(t *testing.T) *fakeTarget {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}

	target := &fakeTarget{ln: ln}
	go target.serve()
	t.Cleanup(func() { _ = ln.Close() })

	return target
}

// Host is the IP address a client dials.
func (f *fakeTarget) Host() string {
	return f.ln.Addr().(*net.TCPAddr).IP.String()
}

// Port is the TCP port a client dials.
func (f *fakeTarget) Port() uint {
	return uint(f.ln.Addr().(*net.TCPAddr).Port)
}

// setHandler answers every SendRRData through handler, which receives the
// request's header, sender context included, and its body.
func (f *fakeTarget) setHandler(handler func(hdr rawHeader, body []byte) fakeReply) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.handler = handler
}

// setRegisterScript answers every RegisterSession through script.
func (f *fakeTarget) setRegisterScript(script registerScript) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.register = script
}

// sendRRRequests returns how many SendRRData requests the target has
// answered, however it answered them.
func (f *fakeTarget) sendRRRequests() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.requests
}

func (f *fakeTarget) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.serveConn(conn)
	}
}

func (f *fakeTarget) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	for {
		hdr, body, err := readRawFrame(conn)
		if err != nil {
			return
		}

		switch hdr.Command {
		case 0x65: // RegisterSession: honest unless the test scripted it
			f.mu.Lock()
			register := f.register
			f.mu.Unlock()

			reply := []byte{0x01, 0x00, 0x00, 0x00} // protocol version 1, options 0
			if register.body != nil {
				reply = register.body
			}
			context := hdr.Context
			if register.context != nil {
				context = *register.context
			}
			_ = writeRawFrame(conn, rawHeader{
				Command: 0x65,
				Handle:  0x11223344,
				Context: context,
			}, reply)

		case 0x6F: // SendRRData: answered by the handler
			f.mu.Lock()
			f.requests++
			handler := f.handler
			f.mu.Unlock()

			reply := fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00}}
			if handler != nil {
				reply = handler(hdr, body)
			}
			context := hdr.Context
			if reply.context != nil {
				context = *reply.context
			}
			_ = writeRawFrame(conn, rawHeader{
				Command: 0x6F,
				Handle:  0x11223344,
				Status:  reply.encapStatus,
				Context: context,
			}, rrReply(reply.cip))

		default:
			return // no client under test sends anything else
		}
	}
}

// rawHeader is the 24-byte encapsulation header, as this file reads and
// writes it.
type rawHeader struct {
	Command uint16
	Length  uint16
	Handle  uint32
	Status  uint32
	Context uint64
	Options uint32
}

func readRawFrame(conn net.Conn) (rawHeader, []byte, error) {
	hdr := rawHeader{}
	if err := binary.Read(conn, binary.LittleEndian, &hdr); err != nil {
		return hdr, nil, err
	}
	body := make([]byte, hdr.Length)
	if len(body) > 0 {
		if _, err := io.ReadFull(conn, body); err != nil {
			return hdr, nil, err
		}
	}

	return hdr, body, nil
}

func writeRawFrame(conn net.Conn, hdr rawHeader, body []byte) error {
	hdr.Length = uint16(len(body))
	if err := binary.Write(conn, binary.LittleEndian, &hdr); err != nil {
		return err
	}
	if len(body) > 0 {
		if _, err := conn.Write(body); err != nil {
			return err
		}
	}

	return nil
}

// rrReply wraps a CIP reply in the common packet format of a SendRRData
// reply: the null address item and the unconnected data item.
func rrReply(cip []byte) []byte {
	out := binary.LittleEndian.AppendUint32(nil, 0) // interface handle
	out = binary.LittleEndian.AppendUint16(out, 0)  // timeout
	out = binary.LittleEndian.AppendUint16(out, 2)  // item count
	out = binary.LittleEndian.AppendUint16(out, 0x0000)
	out = binary.LittleEndian.AppendUint16(out, 0) // the null address item
	out = binary.LittleEndian.AppendUint16(out, 0x00B2)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(cip)))

	return append(out, cip...)
}

// fakeClient returns a client connected to the scripted target.
func fakeClient(t *testing.T, target *fakeTarget) *Client {
	t.Helper()

	path, err := gologix.ParsePath("1,0")
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
	client := NewClient(gologix.Controller{
		IpAddress: target.Host(),
		Port:      target.Port(),
		Path:      path,
	}, testTimeout)
	if err := client.Connect(); err != nil {
		t.Fatalf("could not set the test up: Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })

	return client
}

// TestAPartialTransferIsNeverAValue pins that a reply with general status
// 0x06 carries data and is never a value. An over-budget Read Tag comes
// back as an error whose status carries the bytes that fit, the
// destination is not written, the session survives — the target answered —
// and the request is sent exactly once: a retry of an over-budget read
// returns the same partial reply.
func TestAPartialTransferIsNeverAValue(t *testing.T) {
	target := newFakeTarget(t)
	// the reply to a Read Tag of two DINTs that fits one: the type word,
	// then the one element that fit
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: []byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}}
	})
	client := fakeClient(t, target)

	arr := []int32{-1, -1}
	err := client.Read("arr", arr)
	if err == nil {
		t.Fatal("a partial transfer was handed over as a value")
	}
	if arr[0] != -1 || arr[1] != -1 {
		t.Errorf("the partial transfer wrote %v into the destination, want it untouched", arr)
	}

	status, ok := statusOf(err)
	if !ok {
		t.Fatalf("statusOf found no status in %q", err)
	}
	if status.general != 0x06 {
		t.Errorf("general status = 0x%02X, want 0x06", status.general)
	}
	// the type word is the reply's framing, not the data: the bytes that
	// fit are what the status carries
	want := []byte{0x39, 0x30, 0x00, 0x00}
	if !strings.Contains(err.Error(), fmt.Sprintf("% X", want)) {
		t.Errorf("the error %q does not show the partial data % X", err, want)
	}
	if !slices.Equal(status.data, want) {
		t.Errorf("data = % X, want the bytes that fit 39 30 00 00", status.data)
	}
	if !strings.Contains(err.Error(), "partial data") {
		t.Errorf("the error %q does not name its partial data", err)
	}
	if !strings.Contains(err.Error(), "arr") {
		t.Errorf("the error %q does not name the tag", err)
	}

	if !client.Connected() {
		t.Error("a partial transfer dropped the session")
	}
	if n := target.sendRRRequests(); n != 1 {
		t.Errorf("the client sent %d requests, want 1: an over-budget read is never retried", n)
	}
}

// TestARoutingErrorCarriesTheRemainingPathSize pins Volume 1 Tables
// 3-5.24 and 3-5.25: a routing error (here 0x01 with additional status
// 0x0311, an invalid port in the route path) carries one more byte, the
// Remaining Path Size, which is exposed as such and never as partial data.
// It is classified by its status, whichever reply service code carries it,
// and the session survives: the router answered.
func TestARoutingErrorCarriesTheRemainingPathSize(t *testing.T) {
	for _, service := range []byte{0xD2, 0xCC} {
		t.Run(fmt.Sprintf("reply service 0x%02X", service), func(t *testing.T) {
			target := newFakeTarget(t)
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{cip: []byte{service, 0x00, 0x01, 0x01, 0x11, 0x03, 0x02}}
			})
			client := fakeClient(t, target)

			var v int32
			err := client.Read("dint", &v)
			if err == nil {
				t.Fatal("a routing error was handed over as a value")
			}
			if v != 0 {
				t.Errorf("the routing error wrote %d into the destination, want it untouched", v)
			}

			status, ok := statusOf(err)
			if !ok {
				t.Fatalf("statusOf found no status in %q", err)
			}
			if status.general != 0x01 || !slices.Equal(status.additional, []uint16{0x0311}) {
				t.Errorf("status 0x%02X %04X, want 0x01 0311", status.general, status.additional)
			}
			if !status.routing || status.remainingPath != 2 {
				t.Errorf("routing %v, remaining path %d, want a routing error with 2 words left", status.routing, status.remainingPath)
			}
			if len(status.data) != 0 {
				t.Errorf("the remaining path size rode as partial data % X", status.data)
			}
			if !strings.Contains(err.Error(), "2 words of the route path") || strings.Contains(err.Error(), "partial data") {
				t.Errorf("the error %q does not name the remaining path size, or names partial data", err)
			}
			if !client.Connected() {
				t.Error("a routing error dropped the session")
			}
		})
	}
}

// TestAStatusOutsideTheRoutingTableIsTheTargetsOwn pins the other side of
// the classification: a 0xD2 reply whose status is not in Table 3-5.25 is
// an ordinary refusal, and a routing status that carries no Remaining Path
// Size byte is the target's own, not a router's.
func TestAStatusOutsideTheRoutingTableIsTheTargetsOwn(t *testing.T) {
	for _, tt := range []struct {
		name string
		cip  []byte
	}{
		{"service not supported on 0xD2", []byte{0xD2, 0x00, 0x08, 0x00}},
		{"a routing status with no remaining path byte", []byte{0xD2, 0x00, 0x01, 0x01, 0x11, 0x03}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := newFakeTarget(t)
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{cip: tt.cip}
			})
			client := fakeClient(t, target)

			var v int32
			status, ok := statusOf(client.Read("dint", &v))
			if !ok {
				t.Fatal("the refusal carried no status")
			}
			if status.routing {
				t.Error("an ordinary refusal was classified as a routing error")
			}
			if !client.Connected() {
				t.Error("a refusal dropped the session")
			}
		})
	}
}

// TestAnIllegalReplyServiceIsRejected pins the other side of accepting both
// legal codes: a reply service that is neither the embedded service with
// the reply bit nor 0xD2 is an error, not a success, and the session is
// dropped, because a reply that is not shaped like an answer leaves the
// stream untrustworthy.
func TestAnIllegalReplyServiceIsRejected(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: []byte{0x99, 0x00, 0x00, 0x00}}
	})
	client := fakeClient(t, target)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("a reply with an illegal service byte was accepted")
	}
	if !strings.Contains(err.Error(), "0x99") {
		t.Errorf("the error %q does not name the illegal service", err)
	}
	if v != 0 {
		t.Errorf("the illegal reply wrote %d into the destination, want it untouched", v)
	}
	if client.Connected() {
		t.Error("a reply the client cannot trust left the session up")
	}
}

// TestAReplyWithTheWrongSenderContextIsNotTheAnswer pins the reply
// matching: a reply that does not carry
// the waiting request's sender context is not its answer, the stale value
// is not consumed, and the session is dropped, so the next read cannot
// take this reply for its own and publish a value under the wrong tag.
func TestAReplyWithTheWrongSenderContextIsNotTheAnswer(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		// a reply to something else: a success for a different value,
		// carrying a context that is not this request's
		wrongContext := uint64(0xBADBADBADBADBAD0)

		return fakeReply{
			cip:     []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0xE5, 0x32, 0x00, 0x00},
			context: &wrongContext,
		}
	})
	client := fakeClient(t, target)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("a reply with the wrong sender context was taken as the answer")
	}
	if v != 0 {
		t.Errorf("the stale reply wrote %d into the destination, want it untouched", v)
	}
	if !strings.Contains(err.Error(), "sender context") {
		t.Errorf("the error %q does not name the mismatch", err)
	}
	if client.Connected() {
		t.Error("a desynchronized reply left the session up, so the next read would consume it")
	}
}

// TestAReplyWhoseContextDiffersOnlyInAHighByteIsNotTheAnswer pins the
// context match at full width: a reply whose context differs from the
// request's only in a high byte is not the request's answer either, so the
// match cannot degrade to a compare of the low byte alone.
func TestAReplyWhoseContextDiffersOnlyInAHighByteIsNotTheAnswer(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(hdr rawHeader, _ []byte) fakeReply {
		// the request's own context with its highest byte flipped: equal in
		// every low byte, so a compare that looked no further than the low
		// byte would take this reply for the answer
		wrongContext := hdr.Context ^ 0xFF00000000000000

		return fakeReply{
			cip:     []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0xE5, 0x32, 0x00, 0x00},
			context: &wrongContext,
		}
	})
	client := fakeClient(t, target)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("a reply whose context differs only in a high byte was taken as the answer")
	}
	if v != 0 {
		t.Errorf("the stale reply wrote %d into the destination, want it untouched", v)
	}
	if !strings.Contains(err.Error(), "sender context") {
		t.Errorf("the error %q does not name the mismatch", err)
	}
	if client.Connected() {
		t.Error("a reply that is not the answer left the session up, so the next read would consume it")
	}
}

// TestARegisterSessionReplyWithTheWrongSenderContextIsNotTheAnswer pins
// the reply matching on Connect's own request: a RegisterSession reply is
// the request's only if it carries the request's sender context, and the
// handle a mismatched reply carries is never used, so the attempt fails
// and closes the socket it opened. Connect's RegisterSession is the
// client's first request, so its sender context is 1; the reply's context
// differs from it only in the highest byte, so a match that looked no
// further than a low byte would take the reply for the answer.
func TestARegisterSessionReplyWithTheWrongSenderContextIsNotTheAnswer(t *testing.T) {
	target := newFakeTarget(t)
	wrongContext := uint64(0x0100000000000001)
	target.setRegisterScript(registerScript{context: &wrongContext})
	client := NewClient(gologix.Controller{
		IpAddress: target.Host(),
		Port:      target.Port(),
	}, testTimeout)

	err := client.Connect()
	if err == nil {
		t.Fatal("a RegisterSession reply with the wrong sender context was taken as the answer")
	}
	if !strings.Contains(err.Error(), "sender context") {
		t.Errorf("the error %q does not name the mismatch", err)
	}
	if client.Connected() {
		t.Error("a mismatched RegisterSession reply left the client connected")
	}
}

// TestARegisterSessionReplyOneByteShortOfTheProtocolVersionIsRefused pins
// the protocol-version guard at its boundary: Volume 2 §2-4.4.3 says "The
// Protocol Version field shall equal the requested version if the
// originator was successfully registered", and a reply that stops one
// byte short of the field carries no version to compare, so the session
// is never registered. The fixture sits exactly one byte short, so a
// guard relaxed by one byte reads past the reply and takes the test down
// instead of refusing with the same message.
func TestARegisterSessionReplyOneByteShortOfTheProtocolVersionIsRefused(t *testing.T) {
	target := newFakeTarget(t)
	target.setRegisterScript(registerScript{body: []byte{0x01}})
	client := NewClient(gologix.Controller{
		IpAddress: target.Host(),
		Port:      target.Port(),
	}, testTimeout)

	err := client.Connect()
	if err == nil || !strings.Contains(err.Error(), "protocol version") {
		t.Fatalf("Connect against a one-byte RegisterSession body returned %v, want the protocol-version error", err)
	}
	if client.Connected() {
		t.Error("a RegisterSession reply with no protocol version left the client connected")
	}
}

// TestTheLengthGuardsRefuseAReplyThatStopsOneByteShort pins the length
// guards of the client's reply parses at their boundary: the type word a
// Read Tag reply frames its value in, the structure header a *any reads,
// the size a string announces. Each fixture carries exactly one byte less
// than its guard requires, so a guard relaxed by one byte reads past the
// reply and takes the test down instead of refusing with the same
// message.
func TestTheLengthGuardsRefuseAReplyThatStopsOneByteShort(t *testing.T) {
	for _, tt := range []struct {
		name string
		// cip is the CIP part of the reply, one byte shorter than the
		// guard named by the case allows.
		cip  []byte
		want string
		// call is the read whose parse holds the guard.
		call func(*Client) error
	}{
		{
			name: "a reply one byte short of the type word",
			// the type word is two bytes; the reply carries one
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xC4},
			want: "carries no type word",
			call: func(c *Client) error {
				var v int32
				return c.Read("dint", &v)
			},
		},
		{
			name: "a reply one byte short of the structure header",
			// the two-byte structure header behind the type word; the
			// reply carries one byte of it
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x42},
			want: "no structure header",
			call: func(c *Client) error {
				var v any
				return c.Read("udt", &v)
			},
		},
		{
			name: "a string that announces one more byte than it carries",
			// the string announces six bytes and carries five
			cip: slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x00, 0x00},
				binary.LittleEndian.AppendUint32(nil, 6),
				[]byte("Hello"),
			),
			want: "announces 6 bytes and the reply carries 5",
			call: func(c *Client) error {
				var s string
				return c.Read("str", &s)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := newFakeTarget(t)
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{cip: tt.cip}
			})
			client := fakeClient(t, target)

			if err := tt.call(client); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("the read returned %v, want an error naming %q", err, tt.want)
			}
		})
	}
}

// TestAnUnreadableReplyBodyDropsTheSession pins the one rule for a reply
// that was framed and matched to its request but whose body cannot be
// decoded: the read fails and the session is dropped, because the answer
// the request waits for may still be behind it.
func TestAnUnreadableReplyBodyDropsTheSession(t *testing.T) {
	for _, tt := range []struct {
		name string
		cip  []byte
		want string
		call func(*Client) error
	}{
		{
			name: "no type word",
			cip:  []byte{0xCC, 0x00, 0x00, 0x00},
			want: "no type word",
			call: func(c *Client) error { var v int32; return c.Read("dint", &v) },
		},
		{
			name: "a struct reply short of its header",
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x42},
			want: "no structure header",
			call: func(c *Client) error { var v any; return c.Read("udt", &v) },
		},
		{
			name: "a DINT cut short",
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00},
			want: "ends inside its",
			call: func(c *Client) error { var v int32; return c.Read("dint", &v) },
		},
		{
			name: "an array cut short",
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02},
			want: "element 1",
			call: func(c *Client) error { return c.Read("arr", make([]int32, 2)) },
		},
		{
			name: "a string cut short of its header",
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F, 0x05},
			want: "string 0",
			call: func(c *Client) error { var s string; return c.Read("str", &s) },
		},
		{
			name: "a string cut short of its bytes",
			cip: slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 6),
				[]byte("Hello"),
			),
			want: "announces 6 bytes",
			call: func(c *Client) error { var s string; return c.Read("str", &s) },
		},
		{
			name: "the value of a bit access cut short",
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x20},
			want: "ends inside its",
			call: func(c *Client) error { var b bool; return c.Read("dint.5", &b) },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := newFakeTarget(t)
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{cip: tt.cip}
			})
			client := fakeClient(t, target)

			err := tt.call(client)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("the read returned %v, want an error naming %q", err, tt.want)
			}
			if !strings.Contains(err.Error(), "reconnecting") {
				t.Errorf("the error %q does not say what happens next", err)
			}
			if client.Connected() {
				t.Error("an unreadable reply left the session up")
			}
		})
	}
}

// TestAReplyOfAnotherTypeIsAMismatchThatKeepsTheSession pins that the
// reply's type word, not the configured type, decides how the value is
// parsed: a DINT reply to a struct or string read is a type mismatch, not
// a struct's bytes, and the session survives, because the reply was
// readable.
func TestAReplyOfAnotherTypeIsAMismatchThatKeepsTheSession(t *testing.T) {
	for _, tt := range []struct {
		name string
		call func(*Client) error
	}{
		{"a struct read", func(c *Client) error { var v any; return c.Read("udt", &v) }},
		{"a string read", func(c *Client) error { var s string; return c.Read("str", &s) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			target := newFakeTarget(t)
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}}
			})
			client := fakeClient(t, target)

			err := tt.call(client)
			if err == nil || !strings.Contains(err.Error(), "the tag holds CIP type") {
				t.Fatalf("the read returned %v, want the type-mismatch error", err)
			}
			if !client.Connected() {
				t.Error("a readable reply of another type dropped the session")
			}
		})
	}
}

// TestAnEmptyStringReadsAsEmpty pins the empty STRING at the end of a
// reply: the length 0 and no bytes after it read as "", not as an error.
func TestAnEmptyStringReadsAsEmpty(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F, 0x00, 0x00, 0x00, 0x00}}
	})
	client := fakeClient(t, target)

	s := "untouched"
	if err := client.Read("str", &s); err != nil {
		t.Fatalf("Read of an empty string: %v", err)
	}
	if s != "" {
		t.Errorf("Read got %q, want the empty string", s)
	}
	if !client.Connected() {
		t.Error("an empty string dropped the session")
	}
}

// TestASuccessfulReplyMayCarryTheUnconnectedSendsServiceCode pins Volume 1
// §3-5.5.4 and Table 3-5.23: a successful reply may carry 0xD2 with the
// embedded service's data, which is parsed exactly like the embedded
// service's own reply, for a Read Tag and a Get Attribute Single.
func TestASuccessfulReplyMayCarryTheUnconnectedSendsServiceCode(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, body []byte) fakeReply {
		// the embedded service sits behind the SendRRData items (16 bytes)
		// and the Unconnected Send's head (10 bytes)
		if body[16+10] == 0x0E {
			return fakeReply{cip: []byte{0xD2, 0x00, 0x00, 0x00, 0xEF, 0xBE, 0xAD, 0xDE}}
		}

		return fakeReply{cip: []byte{0xD2, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}}
	})
	client := fakeClient(t, target)

	var v int32
	if err := client.Read("dint", &v); err != nil {
		t.Fatalf("Read: %v", err)
	}
	if v != 12345 {
		t.Errorf("Read got %d, want 12345", v)
	}

	item, err := client.GetAttrSingle(gologix.CIPClass(1), gologix.CIPInstance(1), gologix.CIPAttribute(6))
	if err != nil {
		t.Fatalf("GetAttrSingle: %v", err)
	}
	if serial, err := item.Uint32(); err != nil || serial != 0xDEADBEEF {
		t.Errorf("GetAttrSingle got 0x%08X, %v, want 0xDEADBEEF", serial, err)
	}
	if !client.Connected() {
		t.Error("a successful 0xD2 reply dropped the session")
	}
}

// TestAnInvalidSessionReplyDropsTheSession pins the one encapsulation
// status that means the session itself is gone: 0x0064, an originator used
// an invalid session handle. Every later request would fail the same way,
// so the session is dropped and the input's connect loop registers a new
// one.
func TestAnInvalidSessionReplyDropsTheSession(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{encapStatus: 0x0064}
	})
	client := fakeClient(t, target)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("an invalid-session reply was taken as an answer")
	}
	if !strings.Contains(err.Error(), "invalid session handle") {
		t.Errorf("the error %q does not name the invalid session", err)
	}
	if client.Connected() {
		t.Error("an invalid session left the client connected")
	}
}

// TestAnotherEncapsulationStatusIsAnErrorThatKeepsTheSession pins the
// encapsulation refusals that are about the request, not the session: the
// target answered, so the session is up and only the request failed.
func TestAnotherEncapsulationStatusIsAnErrorThatKeepsTheSession(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{encapStatus: 0x0001}
	})
	client := fakeClient(t, target)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("an encapsulation refusal was taken as an answer")
	}
	if !strings.Contains(err.Error(), "0x0001") {
		t.Errorf("the error %q does not name the encapsulation status", err)
	}
	if !client.Connected() {
		t.Error("an encapsulation refusal about one request dropped the session")
	}
}

// TestTheRoutePathGoesOutPadded pins the route on the wire: an IP address
// segment gologix's ParsePath leaves odd is sent padded, behind a
// Route_Path_Size that counts every word of it.
func TestTheRoutePathGoesOutPadded(t *testing.T) {
	target := newFakeTarget(t)
	requests := make(chan []byte, 1)
	target.setHandler(func(_ rawHeader, body []byte) fakeReply {
		requests <- slices.Clone(body)

		return fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x01, 0x00, 0x00, 0x00}}
	})
	path, err := gologix.ParsePath("2,10.0.0.12")
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
	client := NewClient(gologix.Controller{IpAddress: target.Host(), Port: target.Port(), Path: path}, testTimeout)
	if err := client.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })

	var v int32
	if err := client.Read("dint", &v); err != nil {
		t.Fatalf("Read: %v", err)
	}

	request := <-requests
	route := slices.Concat([]byte{0x06, 0x00}, []byte{0x12, 0x09}, []byte("10.0.0.12"), []byte{0x00})
	if !slices.Equal(request[len(request)-len(route):], route) {
		t.Errorf("the request ends % X, want the route size, Reserved and the padded route % X", request, route)
	}
}

// TestConnectRefusesARoutePathThatIsNotPortSegments pins the route check:
// a path that cannot be read as port segments fails Connect, naming the
// path setting, before anything is dialed.
func TestConnectRefusesARoutePathThatIsNotPortSegments(t *testing.T) {
	target := newFakeTarget(t)
	client := NewClient(gologix.Controller{
		IpAddress: target.Host(),
		Port:      target.Port(),
		Path:      bytes.NewBuffer([]byte{0x20, 0x06}),
	}, testTimeout)

	err := client.Connect()
	if err == nil || !strings.Contains(err.Error(), "path setting") {
		t.Fatalf("Connect returned %v, want the route path error", err)
	}
	if client.Connected() {
		t.Error("a bad route path left the client connected")
	}
}
