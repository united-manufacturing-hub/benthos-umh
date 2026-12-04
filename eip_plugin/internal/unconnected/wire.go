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
// are Volume 2's, Tables 2-3.2 and 2-6.3, and a UCMM request and reply are
// framed as its Tables 3-2.1 and 3-2.2 show. gologix does not export its own
// copies — eipHeader, send_recv_data and the cipItem_* constants are
// unexported — which is why this package builds its own frames.
const (
	cmdRegisterSession uint16 = 0x65
	cmdSendRRData      uint16 = 0x6F

	itemNull            uint16 = 0x0000
	itemUnconnectedData uint16 = 0x00B2

	// encapStatusInvalidSession is Volume 2 Table 2-3.3's 0x0064: "An
	// originator used an invalid session handle when sending an
	// encapsulation message to the target."
	encapStatusInvalidSession uint32 = 0x0064

	// ucmmMaxSize is the largest UCMM message, Volume 2 §2-3.1: "a CIP
	// UCMM message is still limited to 504 bytes even when encapsulated".
	ucmmMaxSize = 504
)

const (
	// serviceUnconnectedSend is the Connection Manager's Unconnected_Send
	// service, Volume 1 Table 3-5.7. The same byte is also Read Tag
	// Fragmented's service code; this transport sends no fragmented reads.
	serviceUnconnectedSend byte = 0x52

	// serviceUnconnectedSendReply is the Unconnected Send's own reply
	// service. Volume 1 §3-5.5.4 lets a reply carry either the embedded
	// service with the reply bit or this code, whether the message reached
	// the target or failed in the routing, so both are parsed the same way.
	serviceUnconnectedSendReply byte = 0xD2

	// connectionManager is the request path of an Unconnected Send: class
	// 0x06, the Connection Manager, instance 1.
	connectionManager = "\x20\x06\x24\x01"

	// unconnectedTimeTick and unconnectedTimeoutTicks fill the tick fields
	// of Table 3-5.22. The budget is 2^time_tick × ticks ms (Volume 1
	// Tables 3-5.10 and 3-5.11): 0x03 and 0xFA are 8 ms × 250 = 2000 ms.
	// The budget is meant to stay below the default 10 s socket timeout,
	// so a router that runs out of time answers with its own status
	// (0x01, additional status 0x0204) before the socket deadline ends the
	// exchange.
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
// request, as an Unconnected Send (Volume 1 Tables 2-4.1 and 3-5.22).
// route is a padded route path as paddedRoute returns it; its size is
// announced in whole words, so a trailing odd byte is not counted.
func buildUnconnectedSend(embedded []byte, route []byte) []byte {
	out := make([]byte, 0, 16+len(embedded)+len(route))
	out = append(out, serviceUnconnectedSend)
	out = append(out, 0x02) // request path size, in words: the Connection Manager
	out = append(out, connectionManager...)
	out = append(out, unconnectedTimeTick, unconnectedTimeoutTicks)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(embedded)))
	out = append(out, embedded...)
	if len(embedded)%2 == 1 {
		out = append(out, 0x00) // Pad: "Only present if Message_Request_Size is an odd value"
	}
	out = append(out, byte(len(route)/2), 0x00) // Route_Path_Size in words, Reserved

	return append(out, route...)
}

// paddedRoute returns route, a sequence of port segments, as the Padded
// EPATH Route_Path must be (Volume 1 Table 3-5.22): every port segment
// whose link address is longer than one byte padded to an even length
// (§C-1.4.1). A route comes in either shape: gologix's ParsePath writes an
// IP address segment without the pad, and a path typed as decimal bytes,
// like "18,13,49,…,48,0,1,0", may carry the pad already. A 0x00 right
// behind an odd-length segment is taken as its pad, not as the start of
// the next segment, because a port segment starting 0x00 names port 0,
// which §C-1.4.1 reserves.
func paddedRoute(route []byte) ([]byte, error) {
	out := make([]byte, 0, len(route)+len(route)/2)

	for i := 0; i < len(route); {
		segment := route[i]
		if segment&0xE0 != 0 {
			return nil, fmt.Errorf("byte %d (0x%02X) does not start a port segment", i, segment)
		}

		// §C-1.4.1: bit 4 announces a link address size byte; port
		// identifier 15 announces a 16-bit extended port identifier
		size, linkSize := 1, 1
		extended := segment&0x10 != 0
		if extended && i+1 < len(route) {
			linkSize = int(route[i+1])
			size++
		}
		if segment&0x0F == 0x0F {
			size += 2
		}
		size += linkSize
		if i+size > len(route) {
			// a last segment cut short, like the "1,0,1" that
			// allowOddLengthPath lets through, goes out unchanged, as the
			// connected transport sends it; the route path size counts
			// whole words, so a stray last byte is not counted
			out = append(out, route[i:]...)

			break
		}
		// §C-1.4.1: "Port Number 0 shall be reserved."
		if segment&0x0F == 0 {
			return nil, fmt.Errorf("the port segment at byte %d names port 0, which is reserved", i)
		}

		out = append(out, route[i:i+size]...)
		i += size
		if extended && size%2 == 1 {
			out = append(out, 0x00) // the pad, not counted in the link address size
			if i < len(route) && route[i] == 0x00 {
				i++ // the route carries the pad already
			}
		}
	}

	// Table 3-5.22: Route_Path_Size is a USINT count of words
	if words := len(out) / 2; words > 255 {
		return nil, fmt.Errorf("the route path is %d words, and an Unconnected Send carries at most 255", words)
	}

	return out, nil
}

// buildSendRRData wraps cip, an Unconnected Send's CIP part, in the common
// packet format of a SendRRData request (Volume 2 Table 3-2.1): the
// interface handle, the timeout, two items — the null address item and the
// unconnected data item.
func buildSendRRData(cip []byte) []byte {
	out := binary.LittleEndian.AppendUint32(nil, 0) // interface handle
	// timeout 0: the encapsulation layer has no timeout of its own and
	// relies on the encapsulated protocol's, here the Unconnected Send's
	// ticks (Volume 2 §2-4.7.2)
	out = binary.LittleEndian.AppendUint16(out, 0)
	out = binary.LittleEndian.AppendUint16(out, 2) // item count
	out = binary.LittleEndian.AppendUint16(out, itemNull)
	out = binary.LittleEndian.AppendUint16(out, 0) // the null address item's length
	out = binary.LittleEndian.AppendUint16(out, itemUnconnectedData)
	out = binary.LittleEndian.AppendUint16(out, uint16(len(cip)))

	return append(out, cip...)
}

// unconnectedReplyItem returns the CIP part out of the unconnected data
// item of a SendRRData reply (Volume 2 Table 3-2.2): the interface
// handle, the timeout, the item count, then the null address item and the
// unconnected data item. Any other shape is an error, not a best effort: a
// reply that is not shaped like an answer to this request leaves the
// stream untrustworthy, and the caller drops the session.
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
// words in wire order and the bytes after them. Both legal reply service
// codes of Volume 1 §3-5.5.4 are accepted, the embedded service with the
// reply bit and 0xD2; any other service byte is an error.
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
