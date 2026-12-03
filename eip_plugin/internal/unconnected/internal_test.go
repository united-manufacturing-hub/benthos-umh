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
	"slices"
	"strings"
	"testing"
)

// These tests pin the bytes the client builds and parses, at the functions
// that build and parse them. The wire format is Volume 1 Tables 2-4.1 and
// 3-5.22 and Volume 2's common packet format; the tick values carry their
// arithmetic in the comment on the constants, and the tests pin the bytes
// so the arithmetic cannot silently become wrong again.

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
// because accepting an illegal code would take a wrapper-level routing
// failure for an embedded reply. The two length cases each carry exactly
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

	// the wrapper's own reply: the Unconnected Send's service with the
	// reply bit, whatever status it carries
	reply, err = parseCIPReply([]byte{0xD2, 0x00, 0x01, 0x00}, 0x4C)
	if err != nil {
		t.Fatalf("parsing a wrapper reply: %v", err)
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
