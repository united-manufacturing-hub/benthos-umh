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
)

// The encapsulation command codes and common packet format item ids below
// are Volume 2's, Tables 2-3.2 and 2-6.3. gologix does not export its own
// copies — eipHeader, send_recv_data and the cipItem_* constants are
// unexported — which is why this package builds its own frames.
const (
	cmdRegisterSession uint16 = 0x65
	cmdSendRRData      uint16 = 0x6F

	itemNull            uint16 = 0x0000
	itemUnconnectedData uint16 = 0x00B2

	// encapStatusInvalidSession is Volume 2 Table 2-3.3's 0x0064: "An
	// originator used an invalid session handle."
	encapStatusInvalidSession uint32 = 0x0064
)

const (
	// serviceUnconnectedSend is the Unconnected Send service, Volume 1
	// Table 3-5.22. The same byte is also Read Tag Fragmented's service
	// code: a fragmented read travels embedded inside an Unconnected Send,
	// so the byte appears twice in one request, at two layers. This
	// transport sends no fragmented reads.
	serviceUnconnectedSend byte = 0x52

	// serviceUnconnectedSendReply is the Unconnected Send's own reply
	// service: the service with the reply bit. Volume 1 §3-5.5.4 allows a
	// reply to an embedded request to carry the embedded service with the
	// reply bit, or this code, which a wrapper-level failure arrives as —
	// a Connection Manager that would not route the request answers with
	// its own status, and its route-path reasons (0x0311, 0x0312, 0x0315)
	// ride in the reply's additional status words.
	serviceUnconnectedSendReply byte = 0xD2

	// connectionManager is the request path of an Unconnected Send: class
	// 0x06, the Connection Manager, instance 1 — two words, in the
	// element form gologix and every other CIP client sends.
	connectionManager = "\x20\x06\x24\x01"

	// unconnectedTimeTick and unconnectedTimeoutTicks fill the tick fields
	// of Table 3-5.22, which tell the target how long the message may take.
	// The budget is 2^time_tick × ticks, and tick 0 is 1 ms (Volume 1,
	// Edition 3.3, Tables 3-5.10 and 3-5.11), so 0x03 and 0xFA are 8 ms per
	// tick × 250 ticks = 2000 ms. The first value this transport's spike
	// tried, 0x00 0x0E, is 14 ms, not the two seconds it reads like, and a
	// controller honoring that budget answers 0x01 with additional status
	// 0x0204 ("not enough time left to continue this transaction") or
	// drops the request (ENG-8529). 2000 ms covers a busy controller's
	// read and stays under the socket timeout, so the controller's own
	// refusal reaches the client instead of the socket deadline.
	unconnectedTimeTick     byte = 0x03
	unconnectedTimeoutTicks byte = 0xFA
)

// header is the 24-byte encapsulation header of Volume 2, Table 2-3.1:
// command, length, session handle, status, sender context, options. In
// every request the status and options are zero (§2-3.5, §2-3.7).
type header struct {
	Command       uint16
	Length        uint16
	SessionHandle uint32
	Status        uint32
	Context       uint64
	Options       uint32
}

// buildUnconnectedSend frames embedded, the CIP part of an embedded
// request, the way Volume 1 Tables 2-4.1 and 3-5.22 frame an Unconnected
// Send: the service, the request path to the Connection Manager, the tick
// fields, the embedded size, the embedded request, the pad of an odd one —
// so the route path size is not read one byte late — then the route path
// size, the Reserved byte behind it ("Reserved byte. Shall be set to zero
// (0)." — the table's row, verbatim) and the route path behind them.
func buildUnconnectedSend(embedded []byte, route []byte) []byte {
	out := make([]byte, 0, 16+len(embedded)+len(route))
	out = append(out, serviceUnconnectedSend)
	out = append(out, 0x02) // request path size, in words: the Connection Manager
	out = append(out, connectionManager...)
	out = append(out, unconnectedTimeTick, unconnectedTimeoutTicks)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(embedded)))
	out = append(out, embedded...)
	if len(embedded)%2 == 1 {
		out = append(out, 0x00)
	}
	// The route path size counts words and truncates: byte(len(route)/2)
	// announces 5 words for an 11-byte route path. Route paths come from
	// gologix's ParsePath, whose extended (IP) segments are not padded, so
	// odd lengths are real; they are trusted as-is here, as gologix's own
	// connected transport carries the same odd path into Forward Open with
	// the same truncation.
	out = append(out, byte(len(route)/2), 0x00) // route path size, Reserved

	return append(out, route...)
}

// buildSendRRData wraps cip, an Unconnected Send's CIP part, in the common
// packet format of a SendRRData request: the interface handle, the
// timeout, two items — the null address item and the unconnected data item.
// The timeout field is 0, as gologix writes there too: the deadline that
// bounds the exchange is the client's own socket timeout, not the target's.
func buildSendRRData(cip []byte) []byte {
	out := binary.LittleEndian.AppendUint32(nil, 0) // interface handle
	out = binary.LittleEndian.AppendUint16(out, 0)  // timeout
	out = binary.LittleEndian.AppendUint16(out, 2)  // item count
	out = binary.LittleEndian.AppendUint16(out, itemNull)
	out = binary.LittleEndian.AppendUint16(out, 0) // the null address item's length
	out = binary.LittleEndian.AppendUint16(out, itemUnconnectedData)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(cip)))

	return append(out, cip...)
}

// unconnectedReplyItem returns the CIP part out of the unconnected data
// item of a SendRRData reply: the interface handle, the timeout, the item
// count, then the null address item and the unconnected data item. Any
// other shape is an error, not a best effort: a reply that is not shaped
// like an answer to this request leaves the stream untrustworthy, and the
// caller drops the session.
func unconnectedReplyItem(body []byte) ([]byte, error) {
	// interface handle (4), timeout (2), item count (2), one item header (4)
	const firstItem = 4 + 2 + 2 + 4
	if len(body) < firstItem {
		return nil, fmt.Errorf("parsing unconnected reply of %d bytes: no item header", len(body))
	}
	if binary.LittleEndian.Uint32(body) != 0 {
		return nil, fmt.Errorf("parsing unconnected reply: interface handle 0x%08X, want 0", binary.LittleEndian.Uint32(body))
	}
	if count := binary.LittleEndian.Uint16(body[6:]); count != 2 {
		return nil, fmt.Errorf("parsing unconnected reply: item count %d, want 2", count)
	}
	if id := binary.LittleEndian.Uint16(body[8:]); id != itemNull {
		return nil, fmt.Errorf("parsing unconnected reply: first item 0x%04X, want the null address item 0x0000", id)
	}
	nullLen := int(binary.LittleEndian.Uint16(body[10:]))
	if nullLen != 0 {
		return nil, fmt.Errorf("parsing unconnected reply: null address item carries %d bytes, want 0", nullLen)
	}

	const secondItem = firstItem + 4
	if len(body) < secondItem {
		return nil, fmt.Errorf("parsing unconnected reply of %d bytes: no unconnected data item", len(body))
	}
	if id := binary.LittleEndian.Uint16(body[12:]); id != itemUnconnectedData {
		return nil, fmt.Errorf("parsing unconnected reply: second item 0x%04X, want the unconnected data item 0x00B2", id)
	}
	dataLen := int(binary.LittleEndian.Uint16(body[14:]))
	cip := body[secondItem:]
	if len(cip) != dataLen {
		return nil, fmt.Errorf("parsing unconnected reply: unconnected data item announces %d bytes and carries %d", dataLen, len(cip))
	}

	return cip, nil
}

// cipReply is a parsed CIP reply: the reply service, the general status,
// the additional status words in wire order, and the bytes after them.
type cipReply struct {
	service    byte
	general    byte
	additional []uint16
	data       []byte
}

// parseCIPReply parses the CIP part of a reply to an embedded request of
// service: the reply service, the general status, the additional status
// words in wire order and the bytes after them. It accepts both legal reply
// service codes — Volume 1 §3-5.5.4 allows the embedded service with the
// reply bit, and 0xD2, the Unconnected Send's own reply, which a
// wrapper-level failure arrives as — and rejects any other service byte:
// accepting illegal codes would take a wrapper-level routing failure for
// an embedded one.
func parseCIPReply(cip []byte, service byte) (cipReply, error) {
	if len(cip) < 4 {
		return cipReply{}, fmt.Errorf("parsing CIP reply of %d bytes: no reply header", len(cip))
	}

	reply := cipReply{service: cip[0], general: cip[2]}
	size := int(cip[3])
	if len(cip) < 4+2*size {
		return cipReply{}, fmt.Errorf("parsing CIP reply of %d bytes: no %d additional status words", len(cip), size)
	}
	reply.additional = make([]uint16, size)
	for i := range size {
		reply.additional[i] = binary.LittleEndian.Uint16(cip[4+2*i:])
	}
	reply.data = cip[4+2*size:]

	if reply.service != service|serviceReplyBit && reply.service != serviceUnconnectedSendReply {
		return cipReply{}, fmt.Errorf(
			"reply service 0x%02X is neither the embedded service's reply 0x%02X nor the Unconnected Send's own 0xD2",
			reply.service, service|serviceReplyBit)
	}

	return reply, nil
}

// serviceReplyBit is the bit that marks a reply service, Volume 1 §3-5.5.4.
const serviceReplyBit byte = 0x80
