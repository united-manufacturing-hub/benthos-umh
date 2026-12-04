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

package unconnected_test

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/danomagnum/gologix"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/unconnected"
)

// A raw target this file scripts, for the replies faulteip cannot produce:
// a partial transfer, a wrapper-level failure, an illegal reply service, a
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
func fakeClient(t *testing.T, target *fakeTarget) *unconnected.Client {
	t.Helper()

	path, err := gologix.ParsePath("1,0")
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
	client := unconnected.NewClient(gologix.Controller{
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

// TestAPartialTransferIsNeverAValue pins C3: a reply with general status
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

	status, ok := unconnected.StatusOf(err)
	if !ok {
		t.Fatalf("StatusOf found no status in %q", err)
	}
	if status.GeneralStatus() != 0x06 {
		t.Errorf("GeneralStatus = 0x%02X, want 0x06", status.GeneralStatus())
	}
	// the type word is the reply's framing, not the data: the bytes that
	// fit are what the status carries
	want := []byte{0x39, 0x30, 0x00, 0x00}
	if !strings.Contains(err.Error(), fmt.Sprintf("% X", want)) {
		t.Errorf("the error %q does not show the partial data % X", err, want)
	}
	if !slices.Equal(status.ReplyData(), want) {
		t.Errorf("ReplyData = % X, want the bytes that fit 39 30 00 00", status.ReplyData())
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

// TestAWrapperLevelFailureArrivesAsTheUnconnectedSendsOwnReply pins the
// second legal reply service code: a Connection Manager that would not
// route the request answers with the Unconnected Send's own reply (0xD2),
// and its status — the route-path reason in its additional words —
// surfaces through the helper like any refusal.
func TestAWrapperLevelFailureArrivesAsTheUnconnectedSendsOwnReply(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: []byte{0xD2, 0x00, 0x01, 0x01, 0x11, 0x03}}
	})
	client := fakeClient(t, target)

	var v int32
	err := client.Read("dint", &v)
	if err == nil {
		t.Fatal("a wrapper-level failure was handed over as a value")
	}
	if v != 0 {
		t.Errorf("the wrapper-level failure wrote %d into the destination, want it untouched", v)
	}

	status, ok := unconnected.StatusOf(err)
	if !ok {
		t.Fatalf("StatusOf found no status in %q", err)
	}
	if status.GeneralStatus() != 0x01 {
		t.Errorf("GeneralStatus = 0x%02X, want 0x01", status.GeneralStatus())
	}
	if len(status.AdditionalStatus()) != 1 || status.AdditionalStatus()[0] != 0x0311 {
		t.Errorf("AdditionalStatus = %04X, want the Connection Manager's 0311", status.AdditionalStatus())
	}
	if !strings.Contains(err.Error(), "Connection Manager") {
		t.Errorf("the error %q does not say the wrapper, not the tag, refused", err)
	}
	if !client.Connected() {
		t.Error("a wrapper-level refusal dropped the session")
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
// matching, and closes ENG-8438 for this path: a reply that does not carry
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
	client := unconnected.NewClient(gologix.Controller{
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
	client := unconnected.NewClient(gologix.Controller{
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
		call func(*unconnected.Client) error
	}{
		{
			name: "a reply one byte short of the type word",
			// the type word is two bytes; the reply carries one
			cip:  []byte{0xCC, 0x00, 0x00, 0x00, 0xC4},
			want: "carries no type word",
			call: func(c *unconnected.Client) error {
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
			call: func(c *unconnected.Client) error {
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
			call: func(c *unconnected.Client) error {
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

// TestAStructReplyShortOfItsHeaderDropsTheSession pins the trust rule the
// short-reply guards share: a success-status reply that stops short of the
// two-byte structure header it announced is unreadable — the frame was
// fully read and its sender context matched — not a refusal, so the
// session is dropped, exactly as a reply too short for its type word is.
func TestAStructReplyShortOfItsHeaderDropsTheSession(t *testing.T) {
	target := newFakeTarget(t)
	// the reply to a Read Tag of a struct: the type word, then one byte
	// of the two-byte structure header
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x42}}
	})
	client := fakeClient(t, target)

	var v any
	err := client.Read("udt", &v)
	if err == nil {
		t.Fatal("a reply short of its structure header was handed over as a value")
	}
	if !strings.Contains(err.Error(), "no structure header") {
		t.Errorf("the error %q does not name the missing structure header", err)
	}
	if client.Connected() {
		t.Error("an unreadable struct reply left the session up")
	}
}

// TestAWrapperReplyWithASuccessStatusCarriesNoValue pins the shape that
// cannot be an answer: the Unconnected Send's own reply service with a
// success status. A wrapper-level reply carries a refusal, never the
// embedded request's value, so it is an error, and the session is dropped:
// the reply the request waits for may still be behind it.
func TestAWrapperReplyWithASuccessStatusCarriesNoValue(t *testing.T) {
	target := newFakeTarget(t)
	target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: []byte{0xD2, 0x00, 0x00, 0x00}}
	})
	client := fakeClient(t, target)

	var v int32
	if err := client.Read("dint", &v); err == nil {
		t.Fatal("a wrapper reply with a success status was taken for a value")
	}
	if v != 0 {
		t.Errorf("the wrapper reply wrote %d into the destination, want it untouched", v)
	}
	if client.Connected() {
		t.Error("a wrapper reply with a success status left the session up")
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
