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
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"sync"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// tagPathBytes is the requested path of a tag name: one ANSI Extended
// Symbol Segment, 0x91, the length, the bytes and the pad of an odd one.
func tagPathBytes(name string) []byte {
	p := []byte{0x91, byte(len(name))}
	p = append(p, name...)
	if len(p)%2 == 1 {
		p = append(p, 0)
	}

	return p
}

// attrPathBytes is the requested path of a Get Attribute Single: class,
// instance, attribute, each in its 8-bit logical segment.
func attrPathBytes(cls byte, inst byte, attr byte) []byte {
	return []byte{0x20, cls, 0x24, inst, 0x30, attr}
}

// putDint puts a tag in the target's table whose reply announces a DINT.
func putDint(srv *faulteip.Server, name string, value int32) *faulteip.Tag {
	return srv.PutTag(tagPathBytes(name), 0xC4, binary.LittleEndian.AppendUint32(nil, uint32(value)))
}

// connectedClient returns a client connected to srv, disconnected when the
// spec ends.
func connectedClient(srv *faulteip.Server) *Client {
	GinkgoHelper()

	client := newTestClient(srv)
	Expect(client.Connect()).To(Succeed(), "could not set the test up")
	DeferCleanup(func() { _ = client.Disconnect() })

	return client
}

var _ = Describe("Client reads against faulteip", func() {
	Describe("Read", func() {
		// Pins the whole read against faulteip's reply bytes: a DINT 12345
		// reads back as one unconnected Read Tag, answered
		// CC 00 00 00 C4 00 39 30 00 00.
		It("reads a DINT in one unconnected Read Tag", func() {
			srv := faulteip.New(GinkgoT())
			putDint(srv, "dint", 12345)
			client := connectedClient(srv)

			var v int32
			Expect(client.Read("dint", &v)).To(Succeed())
			Expect(v).To(Equal(int32(12345)))

			c := onlyConn(srv)
			Expect(c.UnconnectedReads()).To(Equal(1))
			Expect(c.LargeForwardOpens()+c.ForwardOpens()).To(BeZero(),
				"the read opened a CIP connection, which this transport never does")
			Expect(c.Open()).To(BeTrue(), "the read closed the session")
		})

		// Pins the scalar types the input reads, each against the type the
		// target's table announces.
		It("reads a REAL, a BOOL and a STRING", func() {
			srv := faulteip.New(GinkgoT())
			srv.PutTag(tagPathBytes("real"), 0xCA, binary.LittleEndian.AppendUint32(nil, math.Float32bits(12345)))
			srv.PutTag(tagPathBytes("bool"), 0xC1, []byte{0x01})
			srv.PutTag(tagPathBytes("str"), 0x0FA0,
				slices.Concat(make([]byte, 2), binary.LittleEndian.AppendUint32(nil, 5), []byte("Hello")))
			client := connectedClient(srv)

			var f float32
			Expect(client.Read("real", &f)).To(Succeed(), "Read real")
			Expect(f).To(Equal(float32(12345)))

			var b bool
			Expect(client.Read("bool", &b)).To(Succeed(), "Read bool")
			Expect(b).To(BeTrue())

			var s string
			Expect(client.Read("str", &s)).To(Succeed(), "Read string")
			Expect(s).To(Equal("Hello"))
		})

		// Pins the whole structure a controller sends for a single STRING:
		// the structure handle, LEN, the string, the rest of the 82-byte
		// buffer and the 2 pad bytes, zero past the string. The reply a
		// controller sends for a STRING tag carries the structure whole, so
		// a decoder that takes only the string's own bytes refuses it.
		It("reads a STRING the controller sends as its whole structure", func() {
			srv := faulteip.New(GinkgoT())
			srv.PutTag(tagPathBytes("str"), 0x0FA0,
				slices.Concat(
					binary.LittleEndian.AppendUint16(nil, 0x0FCE),
					binary.LittleEndian.AppendUint32(nil, 5),
					[]byte("Hello"),
					make([]byte, 77),
					[]byte{0, 0},
				))
			client := connectedClient(srv)

			var s string
			Expect(client.Read("str", &s)).To(Succeed(), "Read string")
			Expect(s).To(Equal("Hello"))
		})

		// Pins that the bytes behind LEN are not the decoder's to judge: a
		// program that shortens a string by writing .LEN leaves the old
		// characters in DATA, and the pad bytes are the structure's, so a
		// single STRING reads as LEN says whatever they hold, as an array
		// element does.
		It("reads a STRING whose structure holds old characters after LEN", func() {
			srv := faulteip.New(GinkgoT())
			stale := make([]byte, 82)
			copy(stale, "Hello, world")
			srv.PutTag(tagPathBytes("str"), 0x0FA0,
				slices.Concat(
					binary.LittleEndian.AppendUint16(nil, 0x0FCE),
					binary.LittleEndian.AppendUint32(nil, 5),
					stale,
					[]byte{0xAB, 0xCD},
				))
			client := connectedClient(srv)

			var s string
			Expect(client.Read("str", &s)).To(Succeed(), "Read string")
			Expect(s).To(Equal("Hello"))
		})

		// Pins the bit access: a tag name like "dint.5" sends only the
		// tag's segment — CIP carries no bit on the wire — and the bit is
		// taken from the value the reply carries, so the target's table
		// needs one entry for the tag, not for the bit.
		It("reads a bit of a DINT from the DINT's value", func() {
			srv := faulteip.New(GinkgoT())
			putDint(srv, "dint", 1<<5)
			client := connectedClient(srv)

			var bit bool
			Expect(client.Read("dint.5", &bit)).To(Succeed(), "Read dint.5")
			Expect(bit).To(BeTrue(), "Read dint.5 got false, want the bit 5 of 32")

			bit = true
			Expect(client.Read("dint.0", &bit)).To(Succeed(), "Read dint.0")
			Expect(bit).To(BeFalse(), "Read dint.0 got true, want bit 0 of 32")
		})

		// Pins an array read: one unconnected Read Tag for all elements,
		// answered with the type word and every element's bytes.
		It("reads an array in one request", func() {
			srv := faulteip.New(GinkgoT())
			value := slices.Concat(
				binary.LittleEndian.AppendUint32(nil, 10),
				binary.LittleEndian.AppendUint32(nil, 20),
				binary.LittleEndian.AppendUint32(nil, 30),
			)
			srv.PutTag(tagPathBytes("arr"), 0xC4, value)
			client := connectedClient(srv)

			arr := make([]int32, 3)
			Expect(client.Read("arr", arr)).To(Succeed(), "Read arr")
			Expect(arr).To(Equal([]int32{10, 20, 30}))
			Expect(onlyConn(srv).UnconnectedReads()).To(Equal(1), "one read carries the whole array")
		})

		// Pins the packed BOOL array: CIP carries 32 bits to a word, so the
		// request reads one UDINT word per 32 elements, as gologix's
		// connected read does, and a length that is not a multiple of 32 is
		// refused before anything is sent.
		It("reads a BOOL array one word per 32 elements and refuses other lengths", func() {
			srv := faulteip.New(GinkgoT())
			words := slices.Concat(
				binary.LittleEndian.AppendUint32(nil, 1),
				binary.LittleEndian.AppendUint32(nil, 1<<31),
			)
			srv.PutTag(tagPathBytes("boolarr"), 0xC8, words)
			client := connectedClient(srv)

			arr := make([]bool, 64)
			Expect(client.Read("boolarr", arr)).To(Succeed(), "Read boolarr")
			Expect(arr[0]).To(BeTrue(), "Read boolarr got word 0 wrong, want only bit 0")
			Expect(arr[1]).To(BeFalse(), "Read boolarr got word 0 wrong, want only bit 0")
			Expect(arr[32]).To(BeFalse(), "Read boolarr got word 1 wrong, want only bit 31 of the word")
			Expect(arr[63]).To(BeTrue(), "Read boolarr got word 1 wrong, want only bit 31 of the word")

			odd := make([]bool, 3)
			Expect(client.Read("boolarr", odd)).NotTo(Succeed(),
				"a []bool of 3 elements was accepted, want the multiple-of-32 error")
			Expect(onlyConn(srv).UnconnectedReads()).To(Equal(1), "the refused length sent nothing")
		})

		// Pins the string array shape the parser copies from gologix's
		// Read_single: each element pads to the fixed 82 bytes the
		// structure gives every element of an array, whatever its own
		// length says.
		It("reads a STRING array of 82-byte elements", func() {
			srv := faulteip.New(GinkgoT())
			element := func(s string) []byte {
				padded := make([]byte, 82)
				copy(padded, s)

				return slices.Concat(make([]byte, 2), binary.LittleEndian.AppendUint32(nil, uint32(len(s))), padded)
			}
			srv.PutTag(tagPathBytes("strs"), 0x0FA0, slices.Concat(element("one"), element("two")))
			client := connectedClient(srv)

			arr := make([]string, 2)
			Expect(client.Read("strs", arr)).To(Succeed(), "Read strs")
			Expect(arr).To(Equal([]string{"one", "two"}))
		})

		// Pins the array shape a controller sends: one structure handle,
		// then each element as LEN, its 82 bytes of data and the 2 pad
		// bytes the structure aligns with, so the last element's padding
		// ends the reply.
		It("reads a STRING array the controller sends whole", func() {
			srv := faulteip.New(GinkgoT())
			element := func(s string) []byte {
				padded := make([]byte, 82)
				copy(padded, s)

				return slices.Concat(
					binary.LittleEndian.AppendUint32(nil, uint32(len(s))),
					padded,
					[]byte{0, 0},
				)
			}
			srv.PutTag(tagPathBytes("strs"), 0x0FA0,
				slices.Concat(
					binary.LittleEndian.AppendUint16(nil, 0x0FCE),
					element("one"),
					element("two"),
				))
			client := connectedClient(srv)

			arr := make([]string, 2)
			Expect(client.Read("strs", arr)).To(Succeed(), "Read strs")
			Expect(arr).To(Equal([]string{"one", "two"}))
		})

		// Pins the struct read a *any receives: the reply's structure header
		// consumed, the structure's bytes handed over, the way gologix's
		// Read fills a *any with the bytes.
		It("hands a struct's bytes to a *any", func() {
			srv := faulteip.New(GinkgoT())
			srv.PutTag(tagPathBytes("udt"), 0x0FA0,
				slices.Concat([]byte{0xCE, 0x0F}, binary.LittleEndian.AppendUint32(nil, 42)))
			client := connectedClient(srv)

			var value any
			Expect(client.Read("udt", &value)).To(Succeed(), "Read udt")
			Expect(value).To(Equal(binary.LittleEndian.AppendUint32(nil, 42)),
				"Read udt did not get the structure's bytes 2A 00 00 00")
		})

		// Pins the tag-name grammar this package copies from gologix's
		// ioi.go: the program prefix and the tag each ride as their own
		// symbolic segment, the index as an element segment, and the name
		// is lowercased. The requested path the target answers is built
		// here by hand, so the grammar cannot be verified against itself.
		It("reads a program-scoped tag with an array index", func() {
			srv := faulteip.New(GinkgoT())
			// "program:prog" and "mytag[3]": 0x91 0C "program:prog", 0x91 05
			// "mytag" 00, 0x28 03
			path := slices.Concat(tagPathBytes("program:prog"), tagPathBytes("mytag"), []byte{0x28, 0x03})
			srv.PutTag(path, 0xC4, binary.LittleEndian.AppendUint32(nil, 77))
			client := connectedClient(srv)

			var v int32
			Expect(client.Read("Program:Prog.MyTag[3]", &v)).To(Succeed(), "Read Program:Prog.MyTag[3]")
			Expect(v).To(Equal(int32(77)))
		})

		// Pins the no-default-route contract: a controller configured with
		// no path is asked with a zero-length route path, and never routed
		// through a backplane guess. The target serves whatever route
		// arrives.
		It("reads with an empty route path", func() {
			srv := faulteip.New(GinkgoT())
			putDint(srv, "dint", 7)
			client := newTestClientPath(srv, "")
			Expect(client.Connect()).To(Succeed(), "could not set the test up: Connect with an empty route")
			DeferCleanup(func() { _ = client.Disconnect() })

			var v int32
			Expect(client.Read("dint", &v)).To(Succeed(), "Read with an empty route")
			Expect(v).To(Equal(int32(7)))
		})
	})

	Describe("GetAttrSingle", func() {
		// Pins the attribute read: no type word in the reply, the
		// attribute's bytes in the item, readable with the CIPItem's own
		// methods.
		It("reads the attribute's bytes into the item", func() {
			srv := faulteip.New(GinkgoT())
			srv.PutTag(attrPathBytes(1, 1, 6), 0xC4, binary.LittleEndian.AppendUint32(nil, 0xDEADBEEF))
			client := connectedClient(srv)

			item, err := client.GetAttrSingle(gologix.CIPClass(1), gologix.CIPInstance(1), gologix.CIPAttribute(6))
			Expect(err).NotTo(HaveOccurred())
			serial, err := item.Uint32()
			Expect(err).NotTo(HaveOccurred(), "reading the attribute out of the item")
			Expect(serial).To(Equal(uint32(0xDEADBEEF)))
			Expect(onlyConn(srv).UnconnectedReads()).To(Equal(1))
		})
	})

	Describe("refusals", func() {
		// Pins the status surfacing: a read the target refuses comes back
		// as an error whose status is a statusError — the general status
		// and every additional word in wire order — with the tag named,
		// and the session survives the refusal, because the target
		// answered.
		It("surface a refused read's status and keep the session", func() {
			srv := faulteip.New(GinkgoT())
			dint := putDint(srv, "dint", 1)
			putDint(srv, "other", 2)
			refuse := srv.RefuseTagRead(dint, 0x01, 0x0311, 0x0312)
			client := connectedClient(srv)

			var v int32
			err := client.Read("dint", &v)
			Expect(err).To(HaveOccurred(), "the refused read succeeded")
			Expect(refuse.Count()).To(Equal(1), "the target never refused the read, so this spec proved nothing")
			Expect(v).To(BeZero(), "the refused read wrote into the destination, want it untouched")
			Expect(err.Error()).To(ContainSubstring("dint"), "the error does not name the tag")

			status, ok := statusOf(err)
			Expect(ok).To(BeTrue(), "statusOf found no status in %q", err)
			Expect(IsStatusReply(err)).To(BeTrue(), "IsStatusReply did not see the controller's status in %q", err)
			Expect(IsStatusReply(fmt.Errorf("polling: %w", err))).To(BeTrue(), "IsStatusReply lost the status behind a %%w wrap")
			Expect(status.general).To(Equal(byte(0x01)))
			Expect(status.additional).To(Equal([]uint16{0x0311, 0x0312}), "want 0311 0312 in wire order")
			Expect(status.data).To(BeEmpty(), "a refused read attached data, want none")
			Expect(err.Error()).To(And(ContainSubstring("0x0311"), ContainSubstring("0x0312")),
				"the error does not show the additional status words")

			// the refusal is per-tag and per-request: the session is up,
			// another tag still reads, and the refused one is refused again
			Expect(client.Connected()).To(BeTrue(), "a refused read dropped the session")
			Expect(client.Read("other", &v)).To(Succeed(), "a read after a refusal")
			Expect(v).To(Equal(int32(2)), "the other tag read the wrong value")
			Expect(client.Read("dint", &v)).NotTo(Succeed(), "the refused tag read on the second attempt")
			Expect(refuse.Count()).To(Equal(2), "Count after two refused reads")
		})

		// Pins the read of a tag the target does not have: answered with a
		// CIP status, never by dropping the connection, so the status
		// reaches the skip path instead of a transport error.
		It("surface an unknown tag's status", func() {
			srv := faulteip.New(GinkgoT())
			putDint(srv, "dint", 1)
			client := connectedClient(srv)

			var v int32
			err := client.Read("missing", &v)
			Expect(err).To(HaveOccurred(), "the read of an unknown tag succeeded")
			status, ok := statusOf(err)
			Expect(ok).To(BeTrue(), "statusOf found no status in %q", err)
			Expect(status.general).To(Equal(byte(0x05)), "want 0x05 (path destination unknown)")
			Expect(err.Error()).To(ContainSubstring("check that it exists on the controller"),
				"the error does not say what to check")
			Expect(client.Connected()).To(BeTrue(), "an unknown tag dropped the session")
		})

		// Pins that the attribute read's refusals surface as the same
		// statusError: the arm method refuses both read services of a tag.
		It("surface a refused attribute's status", func() {
			srv := faulteip.New(GinkgoT())
			attr := srv.PutTag(attrPathBytes(1, 1, 1), 0xC4, binary.LittleEndian.AppendUint32(nil, 1))
			refuse := srv.RefuseTagRead(attr, 0x08)
			client := connectedClient(srv)

			_, err := client.GetAttrSingle(gologix.CIPClass(1), gologix.CIPInstance(1), gologix.CIPAttribute(1))
			Expect(err).To(HaveOccurred(), "the refused attribute read succeeded")
			Expect(refuse.Count()).To(Equal(1), "the target never refused the read, so this spec proved nothing")
			status, ok := statusOf(err)
			Expect(ok).To(BeTrue(), "statusOf found no status in %q", err)
			Expect(status.general).To(Equal(byte(0x08)))
			Expect(err.Error()).To(ContainSubstring("the device does not support this read"),
				"the error does not say what the status means")
			Expect(client.Connected()).To(BeTrue(), "a refused attribute read dropped the session")
		})
	})

	Describe("concurrent reads", func() {
		// Pins that a Client is safe to call concurrently: each exchange
		// holds the client, so every read gets its own tag's value and the
		// session stays up.
		It("each get their own reply", func() {
			srv := faulteip.New(GinkgoT())
			putDint(srv, "a", 1)
			putDint(srv, "b", 2)
			client := connectedClient(srv)

			var wg sync.WaitGroup
			errs := make(chan error, 8*20)
			for g := range 8 {
				tag, want := "a", int32(1)
				if g%2 == 1 {
					tag, want = "b", 2
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range 20 {
						var v int32
						if err := client.Read(tag, &v); err != nil {
							errs <- err
							return
						}
						if v != want {
							errs <- fmt.Errorf("tag %s read %d, want %d", tag, v, want)
							return
						}
					}
				}()
			}
			wg.Wait()
			close(errs)

			var failures []error
			for err := range errs {
				failures = append(failures, err)
			}
			Expect(failures).To(BeEmpty())
			Expect(client.Connected()).To(BeTrue(), "concurrent reads dropped the session")
		})
	})
})
