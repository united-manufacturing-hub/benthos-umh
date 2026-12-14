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
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gcustom"
	"github.com/onsi/gomega/types"
)

// These specs pin the bytes the client builds and parses, at the functions
// that build and parse them. The wire format is Volume 1 Tables 2-4.1 and
// 3-5.22 and Volume 2's common packet format; the tick values carry their
// arithmetic in the comment on the constants, and the specs pin the bytes
// so the arithmetic cannot silently go wrong.

// equalBytes matches a []byte with the same bytes as want, as slices.Equal
// compares them: a nil and an empty slice are equal.
func equalBytes(want []byte) types.GomegaMatcher {
	return gcustom.MakeMatcher(func(got []byte) (bool, error) {
		return slices.Equal(got, want), nil
	}).WithMessage(fmt.Sprintf("equal % X", want))
}

// statusOf returns the CIP status err carries, through any number of %w
// wraps, and whether it carries one.
func statusOf(err error) (*statusError, bool) {
	var status *statusError

	return status, errors.As(err, &status)
}

var _ = Describe("the wire format", func() {
	// Pins the Unconnected Send frame, field for field: the service, the
	// request path to the Connection Manager, the tick fields — 0x03 0xFA,
	// whose 2^3 ms × 250 = 2000 ms budget the constant's comment works out
	// — the embedded size, the embedded request, the pad of an odd one, the
	// route path size, the Reserved byte behind it and the route path
	// behind them.
	Describe("buildUnconnectedSend frames Table 3-5.22", func() {
		route := []byte{0x01, 0x00}
		// a synthetic odd request, no real service's: a Get Attribute
		// Single of 1.1.1 with one stray byte behind it
		odd := []byte{0x0E, 0x03, 0x20, 0x01, 0x24, 0x01, 0x30, 0x01, 0xAA}
		embeddedSize := []byte{0x09, 0x00}

		It("frames an even embedded request field for field", func() {
			// a Read Tag of one element of "dint": the three-word path
			embedded := []byte{0x4C, 0x03, 0x91, 0x04, 'd', 'i', 'n', 't', 0x01, 0x00}

			want := []byte{
				0x52,                   // the Unconnected Send service
				0x02,                   // request path size, in words
				0x20, 0x06, 0x24, 0x01, // the Connection Manager, instance 1
				0x03, 0xFA, // the tick fields: 8 ms per tick, 250 ticks
				0x0A, 0x00, // the embedded size
			}
			want = append(want, embedded...)
			want = append(want,
				0x01, 0x00, // route path size, in words, and the Reserved byte
				0x01, 0x00, // the route path: port 1, link 0
			)

			Expect(buildUnconnectedSend(embedded, route)).To(equalBytes(want))
		})

		// an odd embedded request is padded, so the route path size is not
		// read one byte late
		It("pads an odd embedded request", func() {
			padded := slices.Concat(
				[]byte{0x52, 0x02, 0x20, 0x06, 0x24, 0x01, 0x03, 0xFA},
				embeddedSize, odd, []byte{0x00, 0x01, 0x00, 0x01, 0x00},
			)
			Expect(buildUnconnectedSend(odd, route)).To(equalBytes(padded))
		})

		// an empty route path is carried as zero words, not substituted
		It("carries an empty route path as zero words", func() {
			emptyRoute := slices.Concat(
				[]byte{0x52, 0x02, 0x20, 0x06, 0x24, 0x01, 0x03, 0xFA},
				embeddedSize, odd, []byte{0x00, 0x00, 0x00}, // pad, route size 0, Reserved
			)
			Expect(buildUnconnectedSend(odd, nil)).To(equalBytes(emptyRoute))
		})
	})

	// Pins the Padded EPATH of the route path (Volume 1 Table 3-5.22,
	// §C-1.4.1): gologix's ParsePath writes an IP address port segment
	// without its pad, and paddedRoute inserts the pad after that segment,
	// wherever it sits, so the route is whole words. A route that carries
	// the pad already keeps it, and gets no second one.
	Describe("paddedRoute", func() {
		DescribeTable("pads every extended port segment",
			func(path string, want []byte) {
				parsed, err := gologix.ParsePath(path)
				Expect(err).NotTo(HaveOccurred(), "could not set the test up")
				got, err := paddedRoute(parsed.Bytes())
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(equalBytes(want))

				// the Route_Path_Size the frame announces counts every byte
				frame := buildUnconnectedSend([]byte{0x4C, 0x00}, got)
				size := frame[12]
				Expect(int(size)*2).To(Equal(len(got)), "the frame announces the wrong word count for the route")
				Expect(frame[14:]).To(equalBytes(got))
			},
			Entry("an empty path", "", []byte{}),
			Entry("1,0", "1,0", []byte{0x01, 0x00}),
			// port 2 with the 9-byte link address "10.0.0.12": 11 bytes,
			// padded to 12
			Entry("2,10.0.0.12", "2,10.0.0.12",
				slices.Concat([]byte{0x12, 0x09}, []byte("10.0.0.12"), []byte{0x00})),
			// the 11-byte "192.168.2.1" is padded in the middle of the
			// route, before the segments behind it
			Entry("1,0,2,192.168.2.1,1,0", "1,0,2,192.168.2.1,1,0",
				slices.Concat(
					[]byte{0x01, 0x00},
					[]byte{0x12, 0x0B}, []byte("192.168.2.1"), []byte{0x00},
					[]byte{0x01, 0x00},
				)),
			// an even link address carries no pad
			Entry("2,10.0.0.1", "2,10.0.0.1",
				slices.Concat([]byte{0x12, 0x08}, []byte("10.0.0.1"))),
		)

		// The eip input's buildCIPPath turns each decimal element of the
		// path into one byte, so a user routing through an IP address types
		// the segment as the spec writes it (Table C-1.2), pad included.
		// buildCIPPath is unexported in the eip_plugin package, so each
		// entry spells out the bytes it writes.
		DescribeTable("keeps the pad of a route that carries it",
			func(route []byte, want []byte) {
				got, err := paddedRoute(route)
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(equalBytes(want))

				frame := buildUnconnectedSend([]byte{0x4C, 0x00}, got)
				Expect(int(frame[12])*2).To(Equal(len(want)), "the frame announces the wrong word count for the route")
			},
			Entry(`the bytes buildCIPPath writes for "18,13,49,57,50,46,49,54,56,46,49,46,49,48,48,0,1,0"`,
				slices.Concat([]byte{0x12, 0x0D}, []byte("192.168.1.100"), []byte{0x00, 0x01, 0x00}),
				slices.Concat([]byte{0x12, 0x0D}, []byte("192.168.1.100"), []byte{0x00, 0x01, 0x00})),
			Entry(`the bytes buildCIPPath writes for "18,13,49,57,50,46,49,54,56,46,49,46,49,48,48,0"`,
				slices.Concat([]byte{0x12, 0x0D}, []byte("192.168.1.100"), []byte{0x00}),
				slices.Concat([]byte{0x12, 0x0D}, []byte("192.168.1.100"), []byte{0x00})),
			Entry(`the bytes buildCIPPath writes for "1,0,18,11,…,0,1,0", a padded segment in the middle`,
				slices.Concat([]byte{0x01, 0x00, 0x12, 0x0B}, []byte("192.168.2.1"), []byte{0x00, 0x01, 0x00}),
				slices.Concat([]byte{0x01, 0x00, 0x12, 0x0B}, []byte("192.168.2.1"), []byte{0x00, 0x01, 0x00})),
			// Table C-1.2's own example: port 5, a 15-byte IP address, the pad
			Entry("Table C-1.2's padded TCP port 5 segment",
				slices.Concat([]byte{0x15, 0x0F}, []byte("130.151.137.105"), []byte{0x00}),
				slices.Concat([]byte{0x15, 0x0F}, []byte("130.151.137.105"), []byte{0x00})),
			// the same segment without its pad, followed by 1,0
			Entry("Table C-1.2's TCP port 5 segment without its pad",
				slices.Concat([]byte{0x15, 0x0F}, []byte("130.151.137.105"), []byte{0x01, 0x00}),
				slices.Concat([]byte{0x15, 0x0F}, []byte("130.151.137.105"), []byte{0x00, 0x01, 0x00})),
		)

		// a last segment cut short goes out unchanged, as the connected
		// transport sends it: the "1,0,1" allowOddLengthPath lets through,
		// behind a Route_Path_Size of its whole words
		DescribeTable("passes a last segment cut short through unchanged",
			func(route []byte, wantWords byte) {
				got, err := paddedRoute(route)
				Expect(err).NotTo(HaveOccurred())
				Expect(got).To(equalBytes(route))

				frame := buildUnconnectedSend([]byte{0x4C, 0x00}, got)
				Expect(frame[12]).To(Equal(wantWords), "the frame announces the wrong word count for the route")
				Expect(frame[14:]).To(equalBytes(route))
			},
			Entry("1,0,1", []byte{0x01, 0x00, 0x01}, byte(1)),
			Entry("an extended segment with no size byte", []byte{0x01, 0x00, 0x12}, byte(1)),
			Entry("an extended segment shorter than its size", []byte{0x12, 0x09, '1'}, byte(1)),
			Entry("a port segment with no link address", []byte{0x01}, byte(0)),
			Entry("an extended port identifier with no link address", []byte{0x0F, 0x12, 0x00}, byte(1)),
		)

		// a route that cannot be sent is refused, not sent with a
		// truncated word count
		DescribeTable("refuses a route it cannot send",
			func(route []byte, want string) {
				got, err := paddedRoute(route)
				Expect(err).To(MatchError(ContainSubstring(want)), "paddedRoute(% X) = % X, want an error", route, got)
			},
			Entry("a logical segment", []byte{0x20, 0x06}, "does not start a port segment"),
			Entry("a logical segment in the middle", []byte{0x01, 0x00, 0x20, 0x06, 0x01, 0x00}, "byte 2 (0x20)"),
			// §C-1.4.1: "Port Number 0 shall be reserved."
			Entry("port 0", []byte{0x00, 0x00}, "port 0"),
			Entry("port 0 with an extended link address", []byte{0x01, 0x00, 0x10, 0x02, 0x00, 0x00}, "port 0"),
			// Table 3-5.22: Route_Path_Size is a USINT
			Entry("256 words", bytes.Repeat([]byte{0x01, 0x00}, 256), "256 words"),
		)
	})

	// Pins Volume 1 Tables 3-5.24 and 3-5.25: the byte behind the
	// additional status is the Remaining Path Size only for a routing
	// status, never partial data; any other status keeps its data, with a
	// Read Tag's type word left out.
	DescribeTable("newStatusError classifies routing errors by status",
		func(reply cipReply, typeWord bool, wantRouting bool, wantRemaining byte, wantData []byte) {
			e := newStatusError(reply, typeWord)
			Expect(e.routing).To(Equal(wantRouting), "routing")
			Expect(e.remainingPath).To(Equal(wantRemaining), "remaining path words")
			Expect(e.data).To(equalBytes(wantData))
		},
		Entry("0x01 0x0204, a timeout at a router", cipReply{general: 0x01, additional: []uint16{0x0204}, data: []byte{0x03}}, true, true, byte(3), nil),
		Entry("0x01 0x0312, an invalid node address", cipReply{general: 0x01, additional: []uint16{0x0312}, data: []byte{0x01}}, false, true, byte(1), nil),
		Entry("0x01 0x0315, an invalid segment type", cipReply{general: 0x01, additional: []uint16{0x0315}, data: []byte{0x00}}, true, true, byte(0), nil),
		// Volume 1 §3-5.6.1: a device may send more extended status words
		// than the first, which decides
		Entry("0x01 0x0311 and a debug word, an invalid port", cipReply{general: 0x01, additional: []uint16{0x0311, 0x1234}, data: []byte{0x01}}, true, true, byte(1), nil),
		Entry("0x02, a router out of resources", cipReply{general: 0x02, data: []byte{0x04}}, true, true, byte(4), nil),
		Entry("0x04, a router's parse error", cipReply{general: 0x04, data: []byte{0x02}}, true, true, byte(2), nil),
		Entry("0x04 with additional status is the target's", cipReply{general: 0x04, additional: []uint16{0x0000}}, true, false, byte(0), nil),
		Entry("0x01 0x0100 is no routing error", cipReply{general: 0x01, additional: []uint16{0x0100}, data: []byte{0x02}}, false, false, byte(0), []byte{0x02}),
		Entry("a partial transfer keeps its data", cipReply{general: 0x06, data: []byte{0xC4, 0x00, 0x39, 0x30}}, true, false, byte(0), []byte{0x39, 0x30}),
	)

	// Pins the advice a refused request's error gives, by the general
	// status's meaning in Volume 1 Table B-1.1. A status with no advice
	// still names itself.
	DescribeTable("statusError advises by general status",
		func(e *statusError, want string) {
			Expect(e.Error()).To(ContainSubstring(want))
			Expect(e.Error()).To(ContainSubstring(fmt.Sprintf("general status 0x%02X", e.general)))
		},
		Entry("0x01 0x0100, a connection failure", &statusError{general: 0x01, additional: []uint16{0x0100}}, "check the path setting"),
		Entry("0x04, a path segment error at the target", &statusError{general: 0x04, additional: []uint16{0x0000}}, "check the tag name or the attribute"),
		Entry("0x05, a path destination unknown", &statusError{general: 0x05}, "check that it exists on the controller"),
		Entry("0x08, a service not supported", &statusError{general: 0x08}, "the device does not support this read"),
		Entry("0x0F, with no advice", &statusError{general: 0x0F}, "the controller refused the request ["),
		Entry("a routing error", &statusError{general: 0x01, routing: true, remainingPath: 2}, "2 words of the route path still to go; check the path setting"),
		Entry("a partial transfer", &statusError{general: 0x06}, "lower its length setting"),
	)

	// Pins the SendRRData wrapper: the interface handle, the timeout of 0
	// — the deadline that bounds the exchange is the client's own socket
	// timeout — two items, the null address item and the unconnected data
	// item.
	It("buildSendRRData frames the common packet format", func() {
		want := []byte{
			0x00, 0x00, 0x00, 0x00, // interface handle
			0x00, 0x00, // timeout
			0x02, 0x00, // item count
			0x00, 0x00, 0x00, 0x00, // the null address item, empty
			0xB2, 0x00, 0x02, 0x00, // the unconnected data item, two bytes
			0x52, 0x02,
		}
		Expect(buildSendRRData([]byte{0x52, 0x02})).To(equalBytes(want))
	})

	// Pins the reply item parse: the null address item and the unconnected
	// data item, or an error naming what was wrong, never a best-effort
	// read past a short reply. The three length cases — the item header,
	// the unconnected data item, the item's announced size — each carry
	// exactly one byte less than their guard requires, so a guard relaxed
	// by one byte reads past the reply and takes the spec down instead of
	// refusing with the same message.
	Describe("unconnectedReplyItem", func() {
		It("returns the CIP part of a shaped reply", func() {
			cip, err := unconnectedReplyItem(buildSendRRData([]byte{0xCC, 0x00}))
			Expect(err).NotTo(HaveOccurred(), "unconnectedReplyItem of a shaped reply")
			Expect(cip).To(equalBytes([]byte{0xCC, 0x00}))
		})

		// the shaped head of every case below: interface handle, timeout,
		// item count 2, then the two item headers, four bytes each
		shaped := func(item1, item2, tail []byte) []byte {
			return slices.Concat(make([]byte, 4), []byte{0x00, 0x00}, []byte{0x02, 0x00}, item1, item2, tail)
		}
		nullItem := []byte{0x00, 0x00, 0x00, 0x00}

		DescribeTable("rejects what it cannot parse",
			func(body []byte, want string) {
				_, err := unconnectedReplyItem(body)
				Expect(err).To(MatchError(ContainSubstring(want)))
			},
			Entry("no item header", nil, "no item header"),
			Entry("an item count of one", slices.Concat(
				make([]byte, 4), []byte{0x00, 0x00}, []byte{0x01, 0x00}, make([]byte, 4)), "item count"),
			Entry("a first item that is not null", shaped(
				[]byte{0xA1, 0x00, 0x00, 0x00}, nullItem, nil), "null address item"),
			Entry("a null item that carries data", shaped(
				[]byte{0x00, 0x00, 0x02, 0x00}, nullItem, nil), "null address item"),
			Entry("a body one byte short of the item header", slices.Concat(
				make([]byte, 4), []byte{0x00, 0x00}, []byte{0x02, 0x00}, []byte{0x00, 0x00, 0x00}), "no item header"),
			Entry("no unconnected data item", shaped(nullItem, nil, nil), "no unconnected data item"),
			Entry("a body one byte short of the unconnected data item", shaped(
				nullItem, []byte{0xB2, 0x00, 0x04}, nil), "no unconnected data item"),
			Entry("a second item that is not unconnected data", shaped(
				nullItem, []byte{0xB1, 0x00, 0x00, 0x00}, nil), "unconnected data item"),
			Entry("an unconnected item that announces more than it carries", shaped(
				nullItem, []byte{0xB2, 0x00, 0x04, 0x00}, []byte{0xCC}), "announces"),
			Entry("an unconnected item that announces one more than it carries", shaped(
				nullItem, []byte{0xB2, 0x00, 0x02, 0x00}, []byte{0xCC}), "announces"),
		)
	})

	// Pins the reply parse: both legal reply service codes, the additional
	// status words in wire order, and the data after them — and every
	// other shape an error, because a reply with any other service byte is
	// not an answer to this request. The two length cases each carry
	// exactly one byte less than their guard requires, so a guard relaxed
	// by one byte reads past the reply and takes the spec down instead of
	// refusing with the same message.
	Describe("parseCIPReply", func() {
		// the embedded reply: the request's service with the reply bit
		It("accepts the embedded service with the reply bit", func() {
			reply, err := parseCIPReply([]byte{0xCC, 0x00, 0x01, 0x02, 0x11, 0x03, 0x12, 0x03}, 0x4C)
			Expect(err).NotTo(HaveOccurred(), "parsing an embedded reply")
			Expect(reply.service).To(Equal(byte(0xCC)))
			Expect(reply.general).To(Equal(byte(0x01)))
			Expect(reply.additional).To(Equal([]uint16{0x0311, 0x0312}), "want 0311 0312 in wire order")
			Expect(reply.data).To(BeEmpty())
		})

		// the Unconnected Send's own reply service, which Volume 1
		// §3-5.5.4 allows for any status
		It("accepts the Unconnected Send's own reply service 0xD2", func() {
			reply, err := parseCIPReply([]byte{0xD2, 0x00, 0x01, 0x00}, 0x4C)
			Expect(err).NotTo(HaveOccurred(), "parsing a 0xD2 reply")
			Expect(reply.service).To(Equal(byte(0xD2)))
			Expect(reply.general).To(Equal(byte(0x01)))
		})

		// the data a partial reply carries stays with the reply, for the
		// status to attach
		It("keeps the data a partial reply carries", func() {
			reply, err := parseCIPReply([]byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00, 0x39}, 0x4C)
			Expect(err).NotTo(HaveOccurred(), "parsing a partial reply")
			Expect(reply.data).To(equalBytes([]byte{0xC4, 0x00, 0x39}), "want the bytes after the status")
		})

		DescribeTable("rejects the rest",
			func(cip []byte, want string) {
				_, err := parseCIPReply(cip, 0x4C)
				Expect(err).To(MatchError(ContainSubstring(want)))
			},
			Entry("an illegal service", []byte{0x99, 0x00, 0x00, 0x00}, "neither"),
			Entry("a reply one byte short of the header", []byte{0xCC, 0x00, 0x00}, "no reply header"),
			Entry("additional words that stop one byte short", []byte{0xCC, 0x00, 0x00, 0x01, 0x11}, "additional status words"),
			Entry("the request service without the reply bit", []byte{0x4C, 0x00, 0x00, 0x00}, "neither"),
		)
	})

	// Pins the tag-name grammar, with the expected paths written out by
	// hand: one symbolic segment per part, the pad of an odd one, one
	// element segment per array index by the index's size, and a bit
	// access that sends nothing.
	Describe("parseTagPath", func() {
		DescribeTable("builds the gologix grammar",
			func(tag string, wantPath []byte, wantBit bool, wantBitPos int) {
				got, err := parseTagPath(tag)
				Expect(err).NotTo(HaveOccurred())
				Expect(got.path).To(equalBytes(wantPath))
				Expect(got.bitAccess).To(Equal(wantBit), "bit access")
				Expect(got.bitPosition).To(Equal(wantBitPos), "bit position")
			},
			Entry("a flat name of even length", "dint",
				[]byte{0x91, 0x04, 'd', 'i', 'n', 't'}, false, 0),
			Entry("an odd name is padded", "mytag",
				[]byte{0x91, 0x05, 'm', 'y', 't', 'a', 'g', 0x00}, false, 0),
			Entry("the name is lowercased", "MyTag",
				[]byte{0x91, 0x05, 'm', 'y', 't', 'a', 'g', 0x00}, false, 0),
			Entry("a program prefix is its own segment", "Program:Prog.MyTag",
				slices.Concat(
					[]byte{0x91, 0x0C}, []byte("program:prog"),
					[]byte{0x91, 0x05, 'm', 'y', 't', 'a', 'g', 0x00},
				), false, 0),
			Entry("an array index rides as an 8-bit element segment", "arr[3]",
				slices.Concat(
					[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
					[]byte{0x28, 0x03},
				), false, 0),
			Entry("a multi-dimensional index rides one segment per index", "arr[1,2]",
				slices.Concat(
					[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
					[]byte{0x28, 0x01, 0x28, 0x02},
				), false, 0),
			Entry("a 16-bit index rides as a 0x29 segment", "arr[258]",
				slices.Concat(
					[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
					[]byte{0x29, 0x00, 0x02, 0x01},
				), false, 0),
			Entry("a 32-bit index rides as a 0x2A segment", "arr[70000]",
				slices.Concat(
					[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
					[]byte{0x2A, 0x00, 0x70, 0x11, 0x01, 0x00},
				), false, 0),
			Entry("a bit access sends nothing and is remembered", "dint.5",
				[]byte{0x91, 0x04, 'd', 'i', 'n', 't'}, true, 5),
			Entry("a 32-bit index at the top of its range", "arr[4294967295]",
				slices.Concat(
					[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
					[]byte{0x2A, 0x00, 0xFF, 0xFF, 0xFF, 0xFF},
				), false, 0),
			Entry("a numeric part above 31 is a segment, like gologix's", "tag.32",
				slices.Concat([]byte{0x91, 0x03, 't', 'a', 'g', 0x00}, []byte{0x91, 0x02, '3', '2'}), false, 0),
			Entry("a numeric segment can still be followed by a bit selector", "tag.32.5",
				slices.Concat([]byte{0x91, 0x03, 't', 'a', 'g', 0x00}, []byte{0x91, 0x02, '3', '2'}), true, 5),
			Entry("a numeric member with an index rides both its segments", "dint.5[2]",
				slices.Concat(
					[]byte{0x91, 0x04, 'd', 'i', 'n', 't'},
					[]byte{0x91, 0x01, '5', 0x00},
					[]byte{0x28, 0x02},
				), false, 0),
		)

		DescribeTable("refuses a name it cannot build",
			func(tag string, want string) {
				_, err := parseTagPath(tag)
				Expect(err).To(MatchError(ContainSubstring(want)))
			},
			Entry("a name part longer than 255 bytes", strings.Repeat("a", 256), "at most 255"),
			Entry("an index that is not a number", "arr[x]", "not an array index"),
			Entry("a negative index", "arr[-1]", "not an array index"),
			Entry("an index that overflows 32 bits", "arr[4294967296]", "not an array index"),
			Entry("an index at the top of int that overflows 32 bits", "arr[9223372036854775807]", "not an array index"),
			Entry("an index with an explicit sign", "arr[+5]", "not an array index"),
			Entry("a second bit selector after a first", "dint.5.1", "follows the bit selector"),
			Entry("a member after a bit selector", "dint.5.member", "follows the bit selector"),
			Entry("a numeric segment after a bit selector", "dint.5.32", "follows the bit selector"),
			Entry("a leading bit selector followed by another", "5.1", "follows the bit selector"),
			Entry("a bracket that never opened", "arr]", "never opened"),
			Entry("a doubled dot", "a..b", "empty part"),
			Entry("a trailing dot", "a.", "empty part"),
			Entry("a leading dot", ".a", "empty part"),
			Entry("a bracket with no name before it", "[3]", "empty part"),
			Entry("an empty name", "", "empty part"),
		)
	})
})
