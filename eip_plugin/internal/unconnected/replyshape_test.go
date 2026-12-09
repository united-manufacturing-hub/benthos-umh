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
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A raw target this file scripts, for the replies faulteip cannot produce:
// a partial transfer, a routing error, an illegal reply service, a
// reply with the wrong sender context, an encapsulation-status refusal, a
// RegisterSession reply no honest target sends, and the replies that stop
// one byte short of a length guard, and the bodies a misconfigured tag gets
// back. It answers RegisterSession honestly
// unless the spec scripts it, and hands every SendRRData to the spec's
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
	// options is the reply header's encapsulation options.
	options uint32
	// cip is the CIP part of the unconnected data item.
	cip []byte
}

// registerScript is the answer the scripted target writes to a
// RegisterSession. Every field is nil when the test sets none, and then
// the reply is the honest one: the request's own sender context and the
// four bytes of Table 2-4.8, protocol version 1 and session options 0.
type registerScript struct {
	// context, when set, replaces the request's sender context in the
	// reply: the way a desynchronized or broken target answers.
	context *uint64
	// options is the reply header's encapsulation options.
	options uint32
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
	accepts  int
	// clientClosed is closed once the client closed a connection it
	// opened: the scripted target closes a socket only when the spec ends,
	// so the end of a connection is the client's doing.
	clientClosed chan struct{}
}

// newFakeTarget starts a scripted target that stops when the spec ends.
func newFakeTarget() *fakeTarget {
	GinkgoHelper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred(), "could not set the test up")

	target := &fakeTarget{ln: ln, clientClosed: make(chan struct{})}
	go target.serve()
	DeferCleanup(func() { _ = ln.Close() })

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

// acceptedConns returns how many TCP connections the target has accepted.
func (f *fakeTarget) acceptedConns() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.accepts
}

// closedByClient is closed once the client closed a connection it opened.
func (f *fakeTarget) closedByClient() <-chan struct{} {
	return f.clientClosed
}

// recordClientClose closes the client-closed witness when the connection
// the client opened ended with err: the scripted target closes a socket
// only when the spec ends, so an end of the socket is the client's doing.
func (f *fakeTarget) recordClientClose(err error) {
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) &&
		!errors.Is(err, syscall.ECONNRESET) && !errors.Is(err, syscall.EPIPE) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	select {
	case <-f.clientClosed:
	default:
		close(f.clientClosed)
	}
}

func (f *fakeTarget) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		f.accepts++
		f.mu.Unlock()
		f.serveConn(conn)
	}
}

func (f *fakeTarget) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	for {
		hdr, body, err := readRawFrame(conn)
		if err != nil {
			f.recordClientClose(err)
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
				Options: register.options,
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
				Options: reply.options,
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

// fakeClient returns a client connected to the scripted target,
// disconnected when the spec ends.
func fakeClient(target *fakeTarget) *Client {
	GinkgoHelper()

	path, err := gologix.ParsePath("1,0")
	Expect(err).NotTo(HaveOccurred(), "could not set the test up")
	client := NewClient(gologix.Controller{
		IpAddress: target.Host(),
		Port:      target.Port(),
		Path:      path,
	}, testTimeout)
	Expect(client.Connect()).To(Succeed(), "could not set the test up")
	DeferCleanup(func() { _ = client.Disconnect() })

	return client
}

// answerAlways returns a handler that answers every SendRRData with cip.
func answerAlways(cip []byte) func(rawHeader, []byte) fakeReply {
	return func(_ rawHeader, _ []byte) fakeReply {
		return fakeReply{cip: cip}
	}
}

// expectTargetClosedByClient waits until the scripted target sees the
// client close its socket. A session the client dropped must close its
// socket too, or the target holds a connection the client abandoned.
// The spec must turn the GC off with withoutGC before the session drops.
func expectTargetClosedByClient(target *fakeTarget, description string) {
	GinkgoHelper()

	Eventually(target.closedByClient()).WithTimeout(within).Should(BeClosed(), description)
}

// withoutGC turns the GC off for the rest of the spec. A socket a failed
// Connect or a dropped session abandons without closing it is
// unreachable, and the GC would close it through its finalizer while the
// spec waits for the close, and pass a spec whose client never closed it. An explicit runtime.GC()
// would still run; nothing on this path calls one.
func withoutGC() {
	DeferCleanup(debug.SetGCPercent, debug.SetGCPercent(-1))
	DeferCleanup(debug.SetMemoryLimit, debug.SetMemoryLimit(math.MaxInt64))
}

var _ = Describe("Client against scripted replies", func() {
	// Pins that a reply with general status 0x06 carries data and is never
	// a value. An over-budget Read Tag comes back as an error whose status
	// carries the bytes that fit, the destination is not written, the
	// session survives — the target answered — and the request is sent
	// exactly once: a retry of an over-budget read returns the same partial
	// reply.
	It("never hands a partial transfer over as a value", func() {
		target := newFakeTarget()
		// the reply to a Read Tag of two DINTs that fits one: the type
		// word, then the one element that fit
		target.setHandler(answerAlways([]byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
		client := fakeClient(target)

		arr := []int32{-1, -1}
		err := client.Read("arr", arr)
		Expect(err).To(HaveOccurred(), "a partial transfer was handed over as a value")
		Expect(arr).To(Equal([]int32{-1, -1}), "the partial transfer wrote into the destination, want it untouched")

		status, ok := statusOf(err)
		Expect(ok).To(BeTrue(), "statusOf found no status in %q", err)
		Expect(status.general).To(Equal(byte(0x06)))
		// the type word is the reply's framing, not the data: the bytes
		// that fit are what the status carries
		want := []byte{0x39, 0x30, 0x00, 0x00}
		Expect(err.Error()).To(ContainSubstring(fmt.Sprintf("% X", want)), "the error does not show the partial data")
		Expect(status.data).To(equalBytes(want), "want the bytes that fit 39 30 00 00")
		Expect(err.Error()).To(ContainSubstring("partial data"), "the error does not name its partial data")
		Expect(err.Error()).To(ContainSubstring("arr"), "the error does not name the tag")

		Expect(client.Connected()).To(BeTrue(), "a partial transfer dropped the session")
		Expect(target.sendRRRequests()).To(Equal(1), "an over-budget read is never retried")
	})

	// Pins Volume 1 Tables 3-5.24 and 3-5.25: a routing error (here 0x01
	// with additional status 0x0311, an invalid port in the route path)
	// carries one more byte, the Remaining Path Size, which is exposed as
	// such and never as partial data. It is classified by its status,
	// whichever reply service code carries it, and the session survives:
	// the router answered.
	DescribeTable("a routing error carries the Remaining Path Size",
		func(service byte) {
			target := newFakeTarget()
			// the Remaining Path Size 1: the whole one-word route "1,0"
			target.setHandler(answerAlways([]byte{service, 0x00, 0x01, 0x01, 0x11, 0x03, 0x01}))
			client := fakeClient(target)

			var v int32
			err := client.Read("dint", &v)
			Expect(err).To(HaveOccurred(), "a routing error was handed over as a value")
			Expect(v).To(BeZero(), "the routing error wrote into the destination, want it untouched")

			status, ok := statusOf(err)
			Expect(ok).To(BeTrue(), "statusOf found no status in %q", err)
			Expect(status.general).To(Equal(byte(0x01)))
			Expect(status.additional).To(Equal([]uint16{0x0311}))
			Expect(status.routing).To(BeTrue(), "want a routing error")
			Expect(status.remainingPath).To(Equal(byte(1)), "want 1 word of the route path left")
			Expect(status.data).To(BeEmpty(), "the remaining path size rode as partial data")
			Expect(err.Error()).To(ContainSubstring("1 word of the route path"),
				"the error does not name the remaining path size")
			Expect(err.Error()).To(ContainSubstring("check the path setting"),
				"the error does not say what to check")
			Expect(err.Error()).NotTo(ContainSubstring("partial data"), "the error names partial data")
			Expect(client.Connected()).To(BeTrue(), "a routing error dropped the session")
		},
		Entry("reply service 0xD2", byte(0xD2)),
		Entry("reply service 0xCC", byte(0xCC)),
	)

	// Pins the other side of the classification: a 0xD2 reply whose status
	// is not in Table 3-5.25 is an ordinary refusal, and a routing status
	// that carries no Remaining Path Size byte is the target's own, not a
	// router's.
	DescribeTable("a status outside the routing table is the target's own",
		func(cip []byte) {
			target := newFakeTarget()
			target.setHandler(answerAlways(cip))
			client := fakeClient(target)

			var v int32
			status, ok := statusOf(client.Read("dint", &v))
			Expect(ok).To(BeTrue(), "the refusal carried no status")
			Expect(status.routing).To(BeFalse(), "an ordinary refusal was classified as a routing error")
			Expect(client.Connected()).To(BeTrue(), "a refusal dropped the session")
		},
		Entry("service not supported on 0xD2", []byte{0xD2, 0x00, 0x08, 0x00}),
		Entry("a routing status with no remaining path byte", []byte{0xD2, 0x00, 0x01, 0x01, 0x11, 0x03}),
	)

	// Pins the other side of accepting both legal codes: a reply service
	// that is neither the embedded service with the reply bit nor 0xD2 is
	// an error, not a success, and the session is dropped, because a reply
	// that is not shaped like an answer leaves the stream untrustworthy.
	It("rejects an illegal reply service and drops the session", func() {
		withoutGC()
		target := newFakeTarget()
		target.setHandler(answerAlways([]byte{0x99, 0x00, 0x00, 0x00}))
		client := fakeClient(target)

		var v int32
		err := client.Read("dint", &v)
		Expect(err).To(MatchError(ContainSubstring("0x99")),
			"a reply with an illegal service byte was accepted, or the error does not name the service")
		Expect(v).To(BeZero(), "the illegal reply wrote into the destination, want it untouched")
		Expect(client.Connected()).To(BeFalse(), "a reply the client cannot trust left the session up")
		expectTargetClosedByClient(target, "the dropped session left its socket open on the target")
	})

	Describe("sender context matching", func() {
		// Pins the reply matching: a reply that does not carry the waiting
		// request's sender context is not its answer, the stale value is
		// not consumed, and the session is dropped, so the next read cannot
		// take this reply for its own and publish a value under the wrong
		// tag.
		It("does not take a reply with the wrong sender context for the answer", func() {
			withoutGC()
			target := newFakeTarget()
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				// a reply to something else: a success for a different
				// value, carrying a context that is not this request's
				wrongContext := uint64(0xBADBADBADBADBAD0)

				return fakeReply{
					cip:     []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0xE5, 0x32, 0x00, 0x00},
					context: &wrongContext,
				}
			})
			client := fakeClient(target)

			var v int32
			err := client.Read("dint", &v)
			Expect(err).To(MatchError(ContainSubstring("sender context")),
				"a reply with the wrong sender context was taken as the answer, or the error does not name the mismatch")
			Expect(v).To(BeZero(), "the stale reply wrote into the destination, want it untouched")
			Expect(client.Connected()).To(BeFalse(),
				"a desynchronized reply left the session up, so the next read would consume it")
			expectTargetClosedByClient(target, "the dropped session left its socket open on the target")
		})

		// Pins the context match at full width: a reply whose context
		// differs from the request's only in a high byte is not the
		// request's answer either, so the match cannot degrade to a compare
		// of the low byte alone.
		It("does not take a reply whose context differs only in a high byte for the answer", func() {
			withoutGC()
			target := newFakeTarget()
			target.setHandler(func(hdr rawHeader, _ []byte) fakeReply {
				// the request's own context with its highest byte flipped:
				// equal in every low byte, so a compare that looked no
				// further than the low byte would take this reply for the
				// answer
				wrongContext := hdr.Context ^ 0xFF00000000000000

				return fakeReply{
					cip:     []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0xE5, 0x32, 0x00, 0x00},
					context: &wrongContext,
				}
			})
			client := fakeClient(target)

			var v int32
			err := client.Read("dint", &v)
			Expect(err).To(MatchError(ContainSubstring("sender context")),
				"a reply whose context differs only in a high byte was taken as the answer, or the error does not name the mismatch")
			Expect(v).To(BeZero(), "the stale reply wrote into the destination, want it untouched")
			Expect(client.Connected()).To(BeFalse(),
				"a reply that is not the answer left the session up, so the next read would consume it")
			expectTargetClosedByClient(target, "the dropped session left its socket open on the target")
		})

		// Pins the reply matching on Connect's own request: a
		// RegisterSession reply is the request's only if it carries the
		// request's sender context, and the handle a mismatched reply
		// carries is never used, so the attempt fails and closes the socket
		// it opened. Connect's RegisterSession is the client's first
		// request, so its sender context is 1; the reply's context differs
		// from it only in the highest byte, so a match that looked no
		// further than a low byte would take the reply for the answer.
		It("does not take a RegisterSession reply with the wrong sender context for the answer", func() {
			target := newFakeTarget()
			wrongContext := uint64(0x0100000000000001)
			target.setRegisterScript(registerScript{context: &wrongContext})
			client := NewClient(gologix.Controller{
				IpAddress: target.Host(),
				Port:      target.Port(),
			}, testTimeout)

			Expect(client.Connect()).To(MatchError(ContainSubstring("sender context")),
				"a RegisterSession reply with the wrong sender context was taken as the answer, or the error does not name the mismatch")
			Expect(client.Connected()).To(BeFalse(), "a mismatched RegisterSession reply left the client connected")
		})
	})

	Describe("length guards", func() {
		// Pins the RegisterSession reply of Volume 2 Table 2-4.8: exactly
		// the protocol version and the session options, two bytes each, the
		// version the one requested (§2-4.4.3: "The Protocol Version field
		// shall equal the requested version if the originator was
		// successfully registered") and the options 0 (§2-4.4.3: "This value
		// shall be zero."). The short bodies stop one byte short of a field,
		// so a guard relaxed by one byte reads past the reply and takes the
		// spec down instead of refusing.
		DescribeTable("refuse a RegisterSession reply that is not Table 2-4.8's",
			func(body []byte, want string) {
				target := newFakeTarget()
				target.setRegisterScript(registerScript{body: body})
				client := NewClient(gologix.Controller{
					IpAddress: target.Host(),
					Port:      target.Port(),
				}, testTimeout)

				err := client.Connect()
				Expect(err).To(MatchError(ContainSubstring(want)))
				Expect(err).To(MatchError(ContainSubstring("check that it is an EtherNet/IP device")),
					"the error does not say what to check")
				Expect(client.Connected()).To(BeFalse(),
					"a RegisterSession reply that is not Table 2-4.8's left the client connected")
			},
			Entry("one byte short of the protocol version", []byte{0x01}, "not the 4 bytes of protocol version and session options"),
			Entry("one byte short of the session options", []byte{0x01, 0x00, 0x00}, "not the 4 bytes"),
			Entry("one byte past the session options", []byte{0x01, 0x00, 0x00, 0x00, 0x00}, "not the 4 bytes"),
			Entry("another protocol version", []byte{0x02, 0x00, 0x00, 0x00}, "protocol version 1"),
			Entry("session options that are not 0", []byte{0x01, 0x00, 0x01, 0x00}, "session options 0x0001"),
		)

		// Pins Volume 2 §2-3.7 on Connect's own request: the receiver
		// "shall discard encapsulated packets with a non-zero option field",
		// so a RegisterSession reply with options is no registration.
		It("refuse a RegisterSession reply with encapsulation options", func() {
			target := newFakeTarget()
			target.setRegisterScript(registerScript{options: 0x00000001})
			client := NewClient(gologix.Controller{
				IpAddress: target.Host(),
				Port:      target.Port(),
			}, testTimeout)

			Expect(client.Connect()).To(MatchError(ContainSubstring("encapsulation options 0x00000001")))
			Expect(client.Connected()).To(BeFalse(), "a RegisterSession reply with options left the client connected")
		})

		// Pins the length guards of the client's reply parses at their
		// boundary: the type word a Read Tag reply frames its value in; the
		// guards of the structure header and of the size a string announces
		// are in the table below. Each fixture carries exactly one byte less than
		// its guard requires, so a guard relaxed by one byte reads past the
		// reply and takes the spec down instead of refusing with the same
		// message.
		DescribeTable("refuse a reply that stops one byte short",
			// cip is the CIP part of the reply, one byte shorter than the
			// guard named by the entry allows; call is the read whose parse
			// holds the guard.
			func(cip []byte, want string, call func(*Client) error) {
				target := newFakeTarget()
				target.setHandler(answerAlways(cip))
				client := fakeClient(target)

				Expect(call(client)).To(MatchError(ContainSubstring(want)))
			},
			Entry("a reply one byte short of the type word",
				// the type word is two bytes; the reply carries one
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4},
				"carries no type word",
				func(c *Client) error {
					var v int32
					return c.Read("dint", &v)
				}),
		)
	})

	// Pins the rule for a reply that was framed and matched to its request
	// but whose body does not fit the configured type: the frame can be
	// trusted, so only that tag's read fails, with what to check, and the
	// session stays up. One misconfigured tag would otherwise make the
	// input reconnect every poll and starve the healthy tags; a later read
	// of a healthy tag on the same session succeeds.
	DescribeTable("a reply body that does not fit keeps the session",
		func(cip []byte, want string, call func(*Client) error) {
			target := newFakeTarget()
			target.setHandler(answerAlways(cip))
			client := fakeClient(target)

			err := call(client)
			Expect(err).To(MatchError(ContainSubstring(want)))
			Expect(err.Error()).To(ContainSubstring("check the"), "the error does not say what to check")
			Expect(client.Connected()).To(BeTrue(), "a reply body that does not fit dropped the session")

			target.setHandler(answerAlways([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
			var v int32
			Expect(client.Read("healthy", &v)).To(Succeed(), "a healthy read after the misfit")
			Expect(v).To(Equal(int32(12345)))
		},
		Entry("no type word",
			[]byte{0xCC, 0x00, 0x00, 0x00},
			"no type word",
			func(c *Client) error { var v int32; return c.Read("dint", &v) }),
		Entry("a struct reply short of its header",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x42},
			"no structure header",
			func(c *Client) error { var v any; return c.Read("udt", &v) }),
		Entry("a DINT cut short",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00},
			"ends inside its",
			func(c *Client) error { var v int32; return c.Read("dint", &v) }),
		Entry("an array cut short",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02},
			"element 1",
			func(c *Client) error { return c.Read("arr", make([]int32, 2)) }),
		// a reply that carries two DINTs to a read of one: the extra value
		// is not the read's to ignore — the first DINT would be published
		// as the tag's value — so bytes past the requested elements are a
		// misfit, for no Read Tag reply pads what follows them
		Entry("a reply with more values than the read asked for",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00},
				binary.LittleEndian.AppendUint32(nil, 12345),
				binary.LittleEndian.AppendUint32(nil, 6789),
			),
			"the reply carries 4 bytes after its 1 values",
			func(c *Client) error { var v int32; return c.Read("dint", &v) }),
		Entry("a string cut short of its header",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F, 0x05},
			"string 0",
			func(c *Client) error { var s string; return c.Read("str", &s) }),
		// one byte short of what the string announces, so a guard
		// relaxed by one byte reads past the reply
		Entry("a string that announces one more byte than it carries",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 6),
				[]byte("Hello"),
			),
			"announces 6 bytes and the reply carries 5",
			func(c *Client) error { var s string; return c.Read("str", &s) }),
		// a STRING array element whose LEN is above the 82 bytes every
		// element carries: without the guard the announced length would cut
		// the value out of the element past its end and take the spec down
		Entry("a STRING array element that announces more than 82 bytes",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 83), make([]byte, 82),
				binary.LittleEndian.AppendUint32(nil, 3), []byte("two"), make([]byte, 79),
			),
			"announces 83 bytes in an 82-byte element",
			func(c *Client) error { return c.Read("strs", make([]string, 2)) }),
		// a single string followed by its structure one byte short: the
		// rest a reply may carry is the whole of the structure or none of
		// it, so a size check relaxed by one byte takes a structure that is
		// not a STRING for one
		Entry("a string whose structure is one byte short",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 1), []byte("H"), make([]byte, 82),
			),
			"the reply carries 82 bytes after its 1 strings",
			func(c *Client) error { var s string; return c.Read("str", &s) }),
		// and one byte past it, so a size check relaxed the other way takes
		// a longer structure for a STRING
		Entry("a string whose structure is one byte long",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 1), []byte("H"), make([]byte, 84),
			),
			"the reply carries 84 bytes after its 1 strings",
			func(c *Client) error { var s string; return c.Read("str", &s) }),
		Entry("the value of a bit access cut short",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x20},
			"ends inside its",
			func(c *Client) error { var b bool; return c.Read("dint.5", &b) }),
		// the same reply that carries two DINTs, read for its bit: the
		// extra value is not the read's to ignore either, so a bit access
		// takes the value whole and refuses what follows it
		Entry("a bit access whose reply carries more than the value",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00},
				binary.LittleEndian.AppendUint32(nil, 12345),
				binary.LittleEndian.AppendUint32(nil, 6789),
			),
			"the reply carries 4 bytes after its 0xC4 - DINT value",
			func(c *Client) error { var b bool; return c.Read("dint.5", &b) }),
		Entry("a bit outside the value's width",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xC2, 0x00, 0x01},
			"bit 12 is outside the 8 bits of a SINT",
			func(c *Client) error { var b bool; return c.Read("sint.12", &b) }),
		// a STRING20[3] configured as arrayofstring: each element is a
		// DINT length and 20 bytes, not the 82 bytes of a Logix STRING
		Entry("a STRING20[3] read as an array of STRING",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 3), []byte("one"), make([]byte, 17),
				binary.LittleEndian.AppendUint32(nil, 3), []byte("two"), make([]byte, 17),
				binary.LittleEndian.AppendUint32(nil, 5), []byte("three"), make([]byte, 15),
			),
			"string 0 needs the 82 bytes of a STRING array element and the reply carries 68",
			func(c *Client) error { return c.Read("strs", make([]string, 3)) }),
		// a UDT of a DINT 42 and a REAL configured as string: the DINT
		// reads as a length of 42 bytes
		Entry("a UDT read as a STRING",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0x34, 0x12},
				binary.LittleEndian.AppendUint32(nil, 42),
				binary.LittleEndian.AppendUint32(nil, math.Float32bits(1.5)),
			),
			"announces 42 bytes",
			func(c *Client) error { var s string; return c.Read("udt", &s) }),
		// the same UDT with its DINT 1: the DINT reads as LEN 1, the first
		// byte of the REAL would come back as a one-byte string, and the
		// REAL's other three bytes are left over — which no string leaves —
		// so a length the reply carries past must fail the read, not
		// publish the wrong string
		Entry("a UDT whose first field reads as length 1",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0x34, 0x12},
				binary.LittleEndian.AppendUint32(nil, 1),
				binary.LittleEndian.AppendUint32(nil, math.Float32bits(1.5)),
			),
			"the reply carries 3 bytes after its 1 strings",
			func(c *Client) error { var s string; return c.Read("udt", &s) }),
		Entry("a DINT read as a STRING",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00},
			"the tag holds CIP type",
			func(c *Client) error { var s string; return c.Read("dint", &s) }),
	)

	// Pins the struct read of an atomic tag, as gologix's Read_single does
	// it: the reply's type word decides how the value is parsed, so a DINT
	// reply to a struct read is the DINT's value, not a struct's bytes, and
	// the transport is a drop-in for the connected one.
	It("hands a struct read of an atomic tag the value", func() {
		target := newFakeTarget()
		target.setHandler(answerAlways([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
		client := fakeClient(target)

		var v any
		Expect(client.Read("dint", &v)).To(Succeed(), "a struct read of a DINT")
		Expect(v).To(Equal(int32(12345)))
		Expect(client.Connected()).To(BeTrue(), "a struct read of a DINT dropped the session")
	})

	// Pins the empty STRING at the end of a reply: the length 0 and no
	// bytes after it read as "", not as an error.
	It("reads an empty string as empty", func() {
		target := newFakeTarget()
		target.setHandler(answerAlways([]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F, 0x00, 0x00, 0x00, 0x00}))
		client := fakeClient(target)

		s := "untouched"
		Expect(client.Read("str", &s)).To(Succeed(), "Read of an empty string")
		Expect(s).To(BeEmpty())
		Expect(client.Connected()).To(BeTrue(), "an empty string dropped the session")
	})

	// Pins Volume 1 §3-5.5.4 and Table 3-5.23: a successful reply may carry
	// 0xD2 with the embedded service's data, which is parsed exactly like
	// the embedded service's own reply, for a Read Tag and a Get Attribute
	// Single.
	It("accepts a successful reply that carries the Unconnected Send's service code", func() {
		target := newFakeTarget()
		target.setHandler(func(_ rawHeader, body []byte) fakeReply {
			// the embedded service sits behind the SendRRData items (16
			// bytes) and the Unconnected Send's head (10 bytes)
			if body[16+10] == 0x0E {
				return fakeReply{cip: []byte{0xD2, 0x00, 0x00, 0x00, 0xEF, 0xBE, 0xAD, 0xDE}}
			}

			return fakeReply{cip: []byte{0xD2, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}}
		})
		client := fakeClient(target)

		var v int32
		Expect(client.Read("dint", &v)).To(Succeed())
		Expect(v).To(Equal(int32(12345)))

		item, err := client.GetAttrSingle(gologix.CIPClass(1), gologix.CIPInstance(1), gologix.CIPAttribute(6))
		Expect(err).NotTo(HaveOccurred())
		serial, err := item.Uint32()
		Expect(err).NotTo(HaveOccurred())
		Expect(serial).To(Equal(uint32(0xDEADBEEF)))
		Expect(client.Connected()).To(BeTrue(), "a successful 0xD2 reply dropped the session")
	})

	Describe("encapsulation status", func() {
		// Pins the one encapsulation status that means the session itself
		// is gone: 0x0064, an originator used an invalid session handle.
		// Every later request would fail the same way, so the session is
		// dropped and the input's connect loop registers a new one.
		It("drops the session on an invalid session handle", func() {
			withoutGC()
			target := newFakeTarget()
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{encapStatus: 0x0064}
			})
			client := fakeClient(target)

			var v int32
			Expect(client.Read("dint", &v)).To(MatchError(ContainSubstring("invalid session handle")),
				"an invalid-session reply was taken as an answer, or the error does not name the invalid session")
			Expect(client.Connected()).To(BeFalse(), "an invalid session left the client connected")
			expectTargetClosedByClient(target, "the dropped session left its socket open on the target")
		})

		// Pins the encapsulation refusals that are about the request, not
		// the session: the target answered, so the session is up and only
		// the request failed.
		It("keeps the session on any other status", func() {
			target := newFakeTarget()
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{encapStatus: 0x0001}
			})
			client := fakeClient(target)

			var v int32
			err := client.Read("dint", &v)
			Expect(err).To(MatchError(ContainSubstring("0x0001")),
				"an encapsulation refusal was taken as an answer, or the error does not name the status")
			Expect(err).To(MatchError(ContainSubstring("check that it is an EtherNet/IP device")),
				"the error does not say what to check")
			Expect(client.Connected()).To(BeTrue(), "an encapsulation refusal about one request dropped the session")
		})

		// Pins Volume 2 §2-3.7: the receiver "shall discard encapsulated
		// packets with a non-zero option field". Such a reply is no
		// answer, and the one the request waits for may still be behind
		// it, so the stale value is not consumed and the session is
		// dropped.
		It("drops the session on a reply with encapsulation options", func() {
			withoutGC()
			target := newFakeTarget()
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{
					options: 0x00000001,
					cip:     []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00},
				}
			})
			client := fakeClient(target)

			var v int32
			Expect(client.Read("dint", &v)).To(MatchError(ContainSubstring("encapsulation options 0x00000001")),
				"a reply with options was taken as the answer, or the error does not name the options")
			Expect(v).To(BeZero(), "the discarded reply wrote into the destination, want it untouched")
			Expect(client.Connected()).To(BeFalse(), "a reply with options left the session up")
			expectTargetClosedByClient(target, "the dropped session left its socket open on the target")
		})
	})

	// Pins the size limits a read checks before it sends anything: the
	// element count of a Read Tag is 16 bits, and Volume 2 §2-3.1 limits
	// a UCMM message to 504 bytes. A read past either fails with what to
	// change, sends nothing and keeps the session.
	DescribeTable("a read past a size limit sends nothing",
		func(want string, call func(*Client) error) {
			target := newFakeTarget()
			client := fakeClient(target)

			Expect(call(client)).To(MatchError(ContainSubstring(want)))
			Expect(target.sendRRRequests()).To(BeZero(), "the read past the limit was sent")
			Expect(client.Connected()).To(BeTrue(), "a read past a size limit dropped the session")
		},
		Entry("an array of 65536 elements", "lower the tag's length setting",
			func(c *Client) error { return c.Read("arr", make([]int32, math.MaxUint16+1)) }),
		Entry("a BOOL array of 65536 words", "lower the tag's length setting",
			func(c *Client) error { return c.Read("bools", make([]bool, 32*(math.MaxUint16+1))) }),
		// two 250-byte parts: a 508-byte Read Tag
		Entry("a tag name too long for one message", "shorten the tag name",
			func(c *Client) error {
				var v int32
				return c.Read(strings.Repeat("a", 250)+"."+strings.Repeat("b", 250), &v)
			}),
	)

	Describe("the route path", func() {
		// Pins the route on the wire: an IP address segment gologix's
		// ParsePath leaves odd is sent padded, behind a Route_Path_Size
		// that counts every word of it.
		It("goes out padded", func() {
			target := newFakeTarget()
			requests := make(chan []byte, 1)
			target.setHandler(func(_ rawHeader, body []byte) fakeReply {
				requests <- slices.Clone(body)

				return fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x01, 0x00, 0x00, 0x00}}
			})
			path, err := gologix.ParsePath("2,10.0.0.12")
			Expect(err).NotTo(HaveOccurred(), "could not set the test up")
			client := NewClient(gologix.Controller{IpAddress: target.Host(), Port: target.Port(), Path: path}, testTimeout)
			Expect(client.Connect()).To(Succeed())
			DeferCleanup(func() { _ = client.Disconnect() })

			var v int32
			Expect(client.Read("dint", &v)).To(Succeed())

			var request []byte
			Expect(requests).To(Receive(&request))
			route := slices.Concat([]byte{0x06, 0x00}, []byte{0x12, 0x09}, []byte("10.0.0.12"), []byte{0x00})
			Expect(bytes.HasSuffix(request, route)).To(BeTrue(),
				"the request ends % X, want the route size, Reserved and the padded route % X", request, route)
		})

		// Pins the odd path allowOddLengthPath lets through: "1,0,1" goes
		// out unchanged, as the connected transport sends it, behind a
		// Route_Path_Size of its whole words, so a tolerant controller
		// that read it over the connected transport reads it here too.
		It("passes an odd path through unchanged", func() {
			target := newFakeTarget()
			requests := make(chan []byte, 1)
			target.setHandler(func(_ rawHeader, body []byte) fakeReply {
				requests <- slices.Clone(body)

				return fakeReply{cip: []byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x01, 0x00, 0x00, 0x00}}
			})
			path, err := gologix.ParsePath("1,0,1")
			Expect(err).NotTo(HaveOccurred(), "could not set the test up")
			client := NewClient(gologix.Controller{IpAddress: target.Host(), Port: target.Port(), Path: path}, testTimeout)
			Expect(client.Connect()).To(Succeed())
			DeferCleanup(func() { _ = client.Disconnect() })

			var v int32
			Expect(client.Read("dint", &v)).To(Succeed())

			var request []byte
			Expect(requests).To(Receive(&request))
			route := []byte{0x01, 0x00, 0x01, 0x00, 0x01} // one word, Reserved, then 01 00 01
			Expect(bytes.HasSuffix(request, route)).To(BeTrue(),
				"the request ends % X, want the route size, Reserved and the route % X", request, route)
		})

		// Pins the route check: a path that cannot be sent as a route path
		// fails Connect, naming the path setting, before anything is
		// dialed.
		DescribeTable("that cannot be sent fails Connect",
			func(route []byte) {
				target := newFakeTarget()
				client := NewClient(gologix.Controller{
					IpAddress: target.Host(),
					Port:      target.Port(),
					Path:      bytes.NewBuffer(route),
				}, testTimeout)

				Expect(client.Connect()).To(MatchError(ContainSubstring("check the path setting")),
					"Connect did not return the route path error")
				Expect(client.Connected()).To(BeFalse(), "a bad route path left the client connected")
				Consistently(target.acceptedConns, 100*time.Millisecond).Should(BeZero(),
					"Connect dialed the target before it checked the route path")
			},
			Entry("a logical segment", []byte{0x20, 0x06}),
			Entry("port 0", []byte{0x00, 0x00}),
			Entry("256 words", bytes.Repeat([]byte{0x01, 0x00}, 256)),
		)
	})
})
