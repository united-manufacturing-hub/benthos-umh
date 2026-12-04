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
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/danomagnum/gologix"
)

// These tests pin the bytes the client builds and parses, at the functions
// that build and parse them. The wire format is Volume 1 Tables 2-4.1 and
// 3-5.22 and Volume 2's common packet format; the tick values carry their
// arithmetic in the comment on the constants, and the tests pin the bytes
// so the arithmetic cannot silently go wrong.

// TestBuildUnconnectedSendFramesTable3_5_22 pins the Unconnected Send
// frame, field for field: the service, the request path to the Connection
// Manager, the tick fields — 0x03 0xFA, whose 2^3 ms × 250 = 2000 ms budget
// the constant's comment works out — the embedded size, the embedded
// request, the pad of an odd one, the route path size, the Reserved byte
// behind it and the route path behind them.
func TestBuildUnconnectedSendFramesTable3_5_22(t *testing.T) {
	embedded := []byte{0x4C, 0x01, 0x91, 0x04, 'd', 'i', 'n', 't', 0x01, 0x00}
	route := []byte{0x01, 0x00}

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

	if got := buildUnconnectedSend(embedded, route); !slices.Equal(got, want) {
		t.Fatalf("buildUnconnectedSend built % X, want % X", got, want)
	}

	// an odd embedded request is padded, so the route path size is not
	// read one byte late
	odd := []byte{0x4C, 0x01, 0x91, 0x04, 'd', 'i', 'n', 't', 0x01}
	embeddedSize := []byte{0x09, 0x00}
	padded := slices.Concat(
		[]byte{0x52, 0x02, 0x20, 0x06, 0x24, 0x01, 0x03, 0xFA},
		embeddedSize, odd, []byte{0x00, 0x01, 0x00, 0x01, 0x00},
	)
	if got := buildUnconnectedSend(odd, route); !slices.Equal(got, padded) {
		t.Fatalf("buildUnconnectedSend built % X for an odd embedded request, want % X", got, padded)
	}

	// an empty route path is carried as zero words, not substituted
	emptyRoute := slices.Concat(
		[]byte{0x52, 0x02, 0x20, 0x06, 0x24, 0x01, 0x03, 0xFA},
		embeddedSize, odd, []byte{0x00, 0x00, 0x00}, // pad, route size 0, Reserved
	)
	if got := buildUnconnectedSend(odd, nil); !slices.Equal(got, emptyRoute) {
		t.Fatalf("buildUnconnectedSend built % X for an empty route, want % X", got, emptyRoute)
	}
}

// TestPaddedRoutePadsEveryExtendedPortSegment pins the Padded EPATH of the
// route path (Volume 1 Table 3-5.22, §C-1.4.1): gologix's ParsePath writes
// an IP address port segment without its pad, and paddedRoute inserts the
// pad after that segment, wherever it sits, so the route is whole words.
func TestPaddedRoutePadsEveryExtendedPortSegment(t *testing.T) {
	for _, tt := range []struct {
		path string
		want []byte
	}{
		{"", []byte{}},
		{"1,0", []byte{0x01, 0x00}},
		{
			// port 2 with the 9-byte link address "10.0.0.12": 11 bytes,
			// padded to 12
			"2,10.0.0.12",
			slices.Concat([]byte{0x12, 0x09}, []byte("10.0.0.12"), []byte{0x00}),
		},
		{
			// the 11-byte "192.168.2.1" is padded in the middle of the
			// route, before the segments behind it
			"1,0,2,192.168.2.1,1,0",
			slices.Concat(
				[]byte{0x01, 0x00},
				[]byte{0x12, 0x0B}, []byte("192.168.2.1"), []byte{0x00},
				[]byte{0x01, 0x00},
			),
		},
		{
			// an even link address carries no pad
			"2,10.0.0.1",
			slices.Concat([]byte{0x12, 0x08}, []byte("10.0.0.1")),
		},
	} {
		t.Run(tt.path, func(t *testing.T) {
			parsed, err := gologix.ParsePath(tt.path)
			if err != nil {
				t.Fatalf("could not set the test up: %v", err)
			}
			got, err := paddedRoute(parsed.Bytes())
			if err != nil {
				t.Fatalf("paddedRoute: %v", err)
			}
			if !slices.Equal(got, tt.want) {
				t.Fatalf("paddedRoute built % X, want % X", got, tt.want)
			}

			// the Route_Path_Size the frame announces counts every byte
			frame := buildUnconnectedSend([]byte{0x4C, 0x00}, got)
			size := frame[12]
			if int(size)*2 != len(got) || !slices.Equal(frame[14:], got) {
				t.Fatalf("the frame announces %d words for a %d-byte route", size, len(got))
			}
		})
	}

	// a route that is not port segments is refused, not sent with a
	// truncated word count
	for _, route := range [][]byte{
		{0x20, 0x06},       // a logical segment
		{0x12},             // an extended segment with no size byte
		{0x12, 0x09, '1'},  // an extended segment shorter than its size
		{0x01},             // a port segment with no link address
		{0x0F, 0x12, 0x00}, // an extended port identifier with no link address
	} {
		if got, err := paddedRoute(route); err == nil {
			t.Errorf("paddedRoute(% X) = % X, want an error", route, got)
		}
	}
}

// TestNewStatusErrorClassifiesRoutingErrorsByStatus pins Volume 1 Tables
// 3-5.24 and 3-5.25: the byte behind the additional status is the
// Remaining Path Size only for a routing status, never partial data; any
// other status keeps its data, with a Read Tag's type word left out.
func TestNewStatusErrorClassifiesRoutingErrorsByStatus(t *testing.T) {
	for _, tt := range []struct {
		name          string
		reply         cipReply
		typeWord      bool
		wantRouting   bool
		wantRemaining byte
		wantData      []byte
	}{
		{"0x01 0x0204, a timeout at a router", cipReply{general: 0x01, additional: []uint16{0x0204}, data: []byte{0x03}}, true, true, 3, nil},
		{"0x01 0x0312, an invalid node address", cipReply{general: 0x01, additional: []uint16{0x0312}, data: []byte{0x01}}, false, true, 1, nil},
		{"0x01 0x0315, an invalid segment type", cipReply{general: 0x01, additional: []uint16{0x0315}, data: []byte{0x00}}, true, true, 0, nil},
		{"0x02, a router out of resources", cipReply{general: 0x02, data: []byte{0x04}}, true, true, 4, nil},
		{"0x04, a router's parse error", cipReply{general: 0x04, data: []byte{0x02}}, true, true, 2, nil},
		{"0x04 with additional status is the target's", cipReply{general: 0x04, additional: []uint16{0x0000}}, true, false, 0, nil},
		{"0x01 0x0100 is no routing error", cipReply{general: 0x01, additional: []uint16{0x0100}, data: []byte{0x02}}, false, false, 0, []byte{0x02}},
		{"a partial transfer keeps its data", cipReply{general: 0x06, data: []byte{0xC4, 0x00, 0x39, 0x30}}, true, false, 0, []byte{0x39, 0x30}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newStatusError(tt.reply, tt.typeWord)
			if e.routing != tt.wantRouting || e.remainingPath != tt.wantRemaining {
				t.Errorf("routing %v with %d words, want %v with %d", e.routing, e.remainingPath, tt.wantRouting, tt.wantRemaining)
			}
			if !slices.Equal(e.data, tt.wantData) {
				t.Errorf("data % X, want % X", e.data, tt.wantData)
			}
		})
	}
}

// TestBuildSendRRDataFramesTheCommonPacketFormat pins the SendRRData
// wrapper: the interface handle, the timeout of 0 — the deadline that
// bounds the exchange is the client's own socket timeout — two items, the
// null address item and the unconnected data item.
func TestBuildSendRRDataFramesTheCommonPacketFormat(t *testing.T) {
	want := []byte{
		0x00, 0x00, 0x00, 0x00, // interface handle
		0x00, 0x00, // timeout
		0x02, 0x00, // item count
		0x00, 0x00, 0x00, 0x00, // the null address item, empty
		0xB2, 0x00, 0x02, 0x00, // the unconnected data item, two bytes
		0x52, 0x02,
	}
	if got := buildSendRRData([]byte{0x52, 0x02}); !slices.Equal(got, want) {
		t.Fatalf("buildSendRRData built % X, want % X", got, want)
	}
}

// TestUnconnectedReplyItemRejectsWhatItCannotParse pins the reply item
// parse: the null address item and the unconnected data item, or an error
// naming what was wrong, never a best-effort read past a short reply. The
// three length cases — the item header, the unconnected data item, the
// item's announced size — each carry exactly one byte less than their
// guard requires, so a guard relaxed by one byte reads past the reply and
// takes the test down instead of refusing with the same message.
func TestUnconnectedReplyItemRejectsWhatItCannotParse(t *testing.T) {
	rr := func(cip []byte) []byte { return buildSendRRData(cip) }

	if cip, err := unconnectedReplyItem(rr([]byte{0xCC, 0x00})); err != nil || !slices.Equal(cip, []byte{0xCC, 0x00}) {
		t.Fatalf("unconnectedReplyItem of a shaped reply: % X, %v", cip, err)
	}

	// the shaped head of every case below: interface handle, timeout,
	// item count 2, then the two item headers, four bytes each
	shaped := func(item1, item2, tail []byte) []byte {
		return slices.Concat(make([]byte, 4), []byte{0x00, 0x00}, []byte{0x02, 0x00}, item1, item2, tail)
	}
	nullItem := []byte{0x00, 0x00, 0x00, 0x00}

	for _, tt := range []struct {
		name string
		body []byte
		want string
	}{
		{"no item header", nil, "no item header"},
		{"an item count of one", slices.Concat(
			make([]byte, 4), []byte{0x00, 0x00}, []byte{0x01, 0x00}, make([]byte, 4)), "item count"},
		{"a first item that is not null", shaped(
			[]byte{0xA1, 0x00, 0x00, 0x00}, nullItem, nil), "null address item"},
		{"a null item that carries data", shaped(
			[]byte{0x00, 0x00, 0x02, 0x00}, nullItem, nil), "null address item"},
		{"a body one byte short of the item header", slices.Concat(
			make([]byte, 4), []byte{0x00, 0x00}, []byte{0x02, 0x00}, []byte{0x00, 0x00, 0x00}), "no item header"},
		{"no unconnected data item", shaped(nullItem, nil, nil), "no unconnected data item"},
		{"a body one byte short of the unconnected data item", shaped(
			nullItem, []byte{0xB2, 0x00, 0x04}, nil), "no unconnected data item"},
		{"a second item that is not unconnected data", shaped(
			nullItem, []byte{0xB1, 0x00, 0x00, 0x00}, nil), "unconnected data item"},
		{"an unconnected item that announces more than it carries", shaped(
			nullItem, []byte{0xB2, 0x00, 0x04, 0x00}, []byte{0xCC}), "announces"},
		{"an unconnected item that announces one more than it carries", shaped(
			nullItem, []byte{0xB2, 0x00, 0x02, 0x00}, []byte{0xCC}), "announces"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := unconnectedReplyItem(tt.body); err == nil || !contains(err.Error(), tt.want) {
				t.Fatalf("unconnectedReplyItem returned %v, want an error naming %q", err, tt.want)
			}
		})
	}
}

// TestParseCIPReplyAcceptsBothLegalServiceCodesAndRejectsTheRest pins the
// reply parse: both legal reply service codes, the additional status words
// in wire order, and the data after them — and every other shape an error,
// because a reply with any other service byte is not an answer to this
// request. The two length cases each carry exactly
// one byte less than their guard requires, so a guard relaxed by one byte
// reads past the reply and takes the test down instead of refusing with
// the same message.
func TestParseCIPReplyAcceptsBothLegalServiceCodesAndRejectsTheRest(t *testing.T) {
	// the embedded reply: the request's service with the reply bit
	reply, err := parseCIPReply([]byte{0xCC, 0x00, 0x04, 0x02, 0x11, 0x03, 0x12, 0x03}, 0x4C)
	if err != nil {
		t.Fatalf("parsing an embedded reply: %v", err)
	}
	if reply.service != 0xCC || reply.general != 0x04 {
		t.Fatalf("service 0x%02X, general 0x%02X, want CC and 04", reply.service, reply.general)
	}
	if !slices.Equal(reply.additional, []uint16{0x0311, 0x0312}) {
		t.Errorf("additional %04X, want 0311 0312 in wire order", reply.additional)
	}
	if len(reply.data) != 0 {
		t.Errorf("data % X, want none", reply.data)
	}

	// the Unconnected Send's own reply service, which Volume 1 §3-5.5.4
	// allows for any status
	reply, err = parseCIPReply([]byte{0xD2, 0x00, 0x01, 0x00}, 0x4C)
	if err != nil {
		t.Fatalf("parsing a 0xD2 reply: %v", err)
	}
	if reply.service != 0xD2 || reply.general != 0x01 {
		t.Fatalf("service 0x%02X, general 0x%02X, want D2 and 01", reply.service, reply.general)
	}

	// the data a partial reply carries stays with the reply, for the status
	// to attach
	reply, err = parseCIPReply([]byte{0xCC, 0x00, 0x06, 0x00, 0xC4, 0x00, 0x39}, 0x4C)
	if err != nil {
		t.Fatalf("parsing a partial reply: %v", err)
	}
	if !slices.Equal(reply.data, []byte{0xC4, 0x00, 0x39}) {
		t.Errorf("data % X, want the bytes after the status", reply.data)
	}

	for _, tt := range []struct {
		name string
		cip  []byte
		want string
	}{
		{"an illegal service", []byte{0x99, 0x00, 0x00, 0x00}, "neither"},
		{"a reply one byte short of the header", []byte{0xCC, 0x00, 0x00}, "no reply header"},
		{"additional words that stop one byte short", []byte{0xCC, 0x00, 0x00, 0x01, 0x11}, "additional status words"},
		{"the request service without the reply bit", []byte{0x4C, 0x00, 0x00, 0x00}, "neither"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseCIPReply(tt.cip, 0x4C); err == nil || !contains(err.Error(), tt.want) {
				t.Fatalf("parseCIPReply returned %v, want an error naming %q", err, tt.want)
			}
		})
	}
}

// TestParseTagPathBuildsTheGologixGrammar pins the tag-name grammar, with
// the expected paths written out by hand: one symbolic segment per part,
// the pad of an odd one, one element segment per array index by the
// index's size, and a bit access that sends nothing.
func TestParseTagPathBuildsTheGologixGrammar(t *testing.T) {
	for _, tt := range []struct {
		name       string
		tag        string
		wantPath   []byte
		wantBit    bool
		wantBitPos int
	}{
		{
			name:     "a flat name of even length",
			tag:      "dint",
			wantPath: []byte{0x91, 0x04, 'd', 'i', 'n', 't'},
		},
		{
			name:     "an odd name is padded",
			tag:      "mytag",
			wantPath: []byte{0x91, 0x05, 'm', 'y', 't', 'a', 'g', 0x00},
		},
		{
			name:     "the name is lowercased",
			tag:      "MyTag",
			wantPath: []byte{0x91, 0x05, 'm', 'y', 't', 'a', 'g', 0x00},
		},
		{
			name: "a program prefix is its own segment",
			tag:  "Program:Prog.MyTag",
			wantPath: slices.Concat(
				[]byte{0x91, 0x0C}, []byte("program:prog"),
				[]byte{0x91, 0x05, 'm', 'y', 't', 'a', 'g', 0x00},
			),
		},
		{
			name: "an array index rides as an 8-bit element segment",
			tag:  "arr[3]",
			wantPath: slices.Concat(
				[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
				[]byte{0x28, 0x03},
			),
		},
		{
			name: "a multi-dimensional index rides one segment per index",
			tag:  "arr[1,2]",
			wantPath: slices.Concat(
				[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
				[]byte{0x28, 0x01, 0x28, 0x02},
			),
		},
		{
			name: "a 16-bit index rides as a 0x29 segment",
			tag:  "arr[258]",
			wantPath: slices.Concat(
				[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
				[]byte{0x29, 0x00, 0x02, 0x01},
			),
		},
		{
			name: "a 32-bit index rides as a 0x2A segment",
			tag:  "arr[70000]",
			wantPath: slices.Concat(
				[]byte{0x91, 0x03, 'a', 'r', 'r', 0x00},
				[]byte{0x2A, 0x00, 0x70, 0x11, 0x01, 0x00},
			),
		},
		{
			name:       "a bit access sends nothing and is remembered",
			tag:        "dint.5",
			wantPath:   []byte{0x91, 0x04, 'd', 'i', 'n', 't'},
			wantBit:    true,
			wantBitPos: 5,
		},
		{
			name:     "a numeric part above 31 is a segment, like gologix's",
			tag:      "tag.32",
			wantPath: slices.Concat([]byte{0x91, 0x03, 't', 'a', 'g', 0x00}, []byte{0x91, 0x02, '3', '2'}),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseTagPath(tt.tag)
			if err != nil {
				t.Fatalf("parseTagPath: %v", err)
			}
			if !slices.Equal(got.path, tt.wantPath) {
				t.Errorf("path % X, want % X", got.path, tt.wantPath)
			}
			if got.bitAccess != tt.wantBit || got.bitPosition != tt.wantBitPos {
				t.Errorf("bit access %v at %d, want %v at %d", got.bitAccess, got.bitPosition, tt.wantBit, tt.wantBitPos)
			}
		})
	}

	for _, tt := range []struct {
		name string
		tag  string
		want string
	}{
		{"a name part longer than 255 bytes", strings.Repeat("a", 256), "at most 255"},
		{"an index that is not a number", "arr[x]", "not an array index"},
		{"a negative index", "arr[-1]", "not an array index"},
		{"a bracket that never opened", "arr]", "never opened"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseTagPath(tt.tag); err == nil || !contains(err.Error(), tt.want) {
				t.Fatalf("parseTagPath returned %v, want an error naming %q", err, tt.want)
			}
		})
	}
}

func contains(s string, sub string) bool {
	return strings.Contains(s, sub)
}

// statusOf returns the CIP status err carries, through any number of %w
// wraps, and whether it carries one.
func statusOf(err error) (*statusError, bool) {
	var status *statusError

	return status, errors.As(err, &status)
}
