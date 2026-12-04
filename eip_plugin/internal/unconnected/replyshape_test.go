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
	"sync"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// A raw target this file scripts, for the replies faulteip cannot produce:
// a partial transfer, a routing error, an illegal reply service, a
// reply with the wrong sender context, an encapsulation-status refusal, a
// RegisterSession reply no honest target sends, and the replies that stop
// one byte short of a length guard. It answers RegisterSession honestly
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

// newFakeTarget starts a scripted target that stops when the spec ends.
func newFakeTarget() *fakeTarget {
	GinkgoHelper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred(), "could not set the test up")

	target := &fakeTarget{ln: ln}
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
			target.setHandler(answerAlways([]byte{service, 0x00, 0x01, 0x01, 0x11, 0x03, 0x02}))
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
			Expect(status.remainingPath).To(Equal(byte(2)), "want 2 words of the route path left")
			Expect(status.data).To(BeEmpty(), "the remaining path size rode as partial data")
			Expect(err.Error()).To(ContainSubstring("2 words of the route path"),
				"the error does not name the remaining path size")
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
		target := newFakeTarget()
		target.setHandler(answerAlways([]byte{0x99, 0x00, 0x00, 0x00}))
		client := fakeClient(target)

		var v int32
		err := client.Read("dint", &v)
		Expect(err).To(MatchError(ContainSubstring("0x99")),
			"a reply with an illegal service byte was accepted, or the error does not name the service")
		Expect(v).To(BeZero(), "the illegal reply wrote into the destination, want it untouched")
		Expect(client.Connected()).To(BeFalse(), "a reply the client cannot trust left the session up")
	})

	Describe("sender context matching", func() {
		// Pins the reply matching: a reply that does not carry the waiting
		// request's sender context is not its answer, the stale value is
		// not consumed, and the session is dropped, so the next read cannot
		// take this reply for its own and publish a value under the wrong
		// tag.
		It("does not take a reply with the wrong sender context for the answer", func() {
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
		})

		// Pins the context match at full width: a reply whose context
		// differs from the request's only in a high byte is not the
		// request's answer either, so the match cannot degrade to a compare
		// of the low byte alone.
		It("does not take a reply whose context differs only in a high byte for the answer", func() {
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
		// Pins the protocol-version guard at its boundary: Volume 2
		// §2-4.4.3 says "The Protocol Version field shall equal the
		// requested version if the originator was successfully registered",
		// and a reply that stops one byte short of the field carries no
		// version to compare, so the session is never registered. The
		// fixture sits exactly one byte short, so a guard relaxed by one
		// byte reads past the reply and takes the spec down instead of
		// refusing with the same message.
		It("refuse a RegisterSession reply one byte short of the protocol version", func() {
			target := newFakeTarget()
			target.setRegisterScript(registerScript{body: []byte{0x01}})
			client := NewClient(gologix.Controller{
				IpAddress: target.Host(),
				Port:      target.Port(),
			}, testTimeout)

			Expect(client.Connect()).To(MatchError(ContainSubstring("protocol version")),
				"Connect against a one-byte RegisterSession body did not return the protocol-version error")
			Expect(client.Connected()).To(BeFalse(),
				"a RegisterSession reply with no protocol version left the client connected")
		})

		// Pins the length guards of the client's reply parses at their
		// boundary: the type word a Read Tag reply frames its value in, the
		// structure header a *any reads, the size a string announces. Each
		// fixture carries exactly one byte less than its guard requires, so
		// a guard relaxed by one byte reads past the reply and takes the
		// spec down instead of refusing with the same message.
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
			Entry("a reply one byte short of the structure header",
				// the two-byte structure header behind the type word; the
				// reply carries one byte of it
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x42},
				"no structure header",
				func(c *Client) error {
					var v any
					return c.Read("udt", &v)
				}),
			Entry("a string that announces one more byte than it carries",
				// the string announces six bytes and carries five
				slices.Concat(
					[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x0F, 0x00, 0x00},
					binary.LittleEndian.AppendUint32(nil, 6),
					[]byte("Hello"),
				),
				"announces 6 bytes and the reply carries 5",
				func(c *Client) error {
					var s string
					return c.Read("str", &s)
				}),
		)
	})

	// Pins the one rule for a reply that was framed and matched to its
	// request but whose body cannot be decoded: the read fails and the
	// session is dropped, because the answer the request waits for may
	// still be behind it.
	DescribeTable("an unreadable reply body drops the session",
		func(cip []byte, want string, call func(*Client) error) {
			target := newFakeTarget()
			target.setHandler(answerAlways(cip))
			client := fakeClient(target)

			err := call(client)
			Expect(err).To(MatchError(ContainSubstring(want)))
			Expect(err.Error()).To(ContainSubstring("reconnecting"), "the error does not say what happens next")
			Expect(client.Connected()).To(BeFalse(), "an unreadable reply left the session up")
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
		Entry("a string cut short of its header",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F, 0x05},
			"string 0",
			func(c *Client) error { var s string; return c.Read("str", &s) }),
		Entry("a string cut short of its bytes",
			slices.Concat(
				[]byte{0xCC, 0x00, 0x00, 0x00, 0xA0, 0x02, 0xCE, 0x0F},
				binary.LittleEndian.AppendUint32(nil, 6),
				[]byte("Hello"),
			),
			"announces 6 bytes",
			func(c *Client) error { var s string; return c.Read("str", &s) }),
		Entry("the value of a bit access cut short",
			[]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x20},
			"ends inside its",
			func(c *Client) error { var b bool; return c.Read("dint.5", &b) }),
	)

	// Pins that the reply's type word, not the configured type, decides
	// how the value is parsed: a DINT reply to a struct or string read is a
	// type mismatch, not a struct's bytes, and the session survives,
	// because the reply was readable.
	DescribeTable("a reply of another type is a mismatch that keeps the session",
		func(call func(*Client) error) {
			target := newFakeTarget()
			target.setHandler(answerAlways([]byte{0xCC, 0x00, 0x00, 0x00, 0xC4, 0x00, 0x39, 0x30, 0x00, 0x00}))
			client := fakeClient(target)

			Expect(call(client)).To(MatchError(ContainSubstring("the tag holds CIP type")),
				"the read did not return the type-mismatch error")
			Expect(client.Connected()).To(BeTrue(), "a readable reply of another type dropped the session")
		},
		Entry("a struct read", func(c *Client) error { var v any; return c.Read("udt", &v) }),
		Entry("a string read", func(c *Client) error { var s string; return c.Read("str", &s) }),
	)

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
			target := newFakeTarget()
			target.setHandler(func(_ rawHeader, _ []byte) fakeReply {
				return fakeReply{encapStatus: 0x0064}
			})
			client := fakeClient(target)

			var v int32
			Expect(client.Read("dint", &v)).To(MatchError(ContainSubstring("invalid session handle")),
				"an invalid-session reply was taken as an answer, or the error does not name the invalid session")
			Expect(client.Connected()).To(BeFalse(), "an invalid session left the client connected")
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
			Expect(client.Read("dint", &v)).To(MatchError(ContainSubstring("0x0001")),
				"an encapsulation refusal was taken as an answer, or the error does not name the status")
			Expect(client.Connected()).To(BeTrue(), "an encapsulation refusal about one request dropped the session")
		})
	})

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

		// Pins the route check: a path that cannot be read as port segments
		// fails Connect, naming the path setting, before anything is
		// dialed.
		It("that is not port segments fails Connect", func() {
			target := newFakeTarget()
			client := NewClient(gologix.Controller{
				IpAddress: target.Host(),
				Port:      target.Port(),
				Path:      bytes.NewBuffer([]byte{0x20, 0x06}),
			}, testTimeout)

			Expect(client.Connect()).To(MatchError(ContainSubstring("path setting")),
				"Connect did not return the route path error")
			Expect(client.Connected()).To(BeFalse(), "a bad route path left the client connected")
		})
	})
})
