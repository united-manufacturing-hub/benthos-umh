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

package faulteip_test

import (
	"encoding/binary"
	"testing"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// readTagFragmentedRequest is a Read Tag Fragmented request (service 0x52)
// for path with count elements and byte offset offset: the service, the
// request path size in words, the request path, the element count, the byte
// offset.
func readTagFragmentedRequest(path []byte, count uint16, offset uint32) []byte {
	req := []byte{0x52, byte(len(path) / 2)}
	req = append(req, path...)
	req = binary.LittleEndian.AppendUint16(req, count)

	return binary.LittleEndian.AppendUint32(req, offset)
}

// TestAReadTagFragmentedToATagIsAnsweredNotReported pins the dispatch of
// service 0x52: Unconnected Send and Read Tag Fragmented share the code, and
// only the destination tells them apart. A send addresses the Connection
// Manager (Vol. 1 Table 3-5.22); a fragmented read addresses a tag, and
// carries its element count and byte offset where the send carries its tick
// fields, embedded size and embedded request. Without the destination
// checked, the offset of a read at zero was parsed as the embedded size, and
// the request was reported as a malformed send, which closed the socket. The
// read is answered as an unsupported service instead, and the session
// survives it.
func TestAReadTagFragmentedToATagIsAnsweredNotReported(t *testing.T) {
	srv := faulteip.New(t)
	dintTag(srv, "dint")
	conn, handle := dialSession(t, srv)
	c := waitForConn(t, srv)

	for _, tt := range []struct {
		name    string
		request []byte
	}{
		{
			"one element at byte offset zero",
			readTagFragmentedRequest(tagPath("dint"), 1, 0),
		},
		{
			"one element at byte offset four, which the parse read as an embedded size",
			readTagFragmentedRequest(tagPath("dint"), 1, 4),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// the service with the reply bit, reserved, general status 0x08
			// "service not supported", no additional status. It is a
			// literal, so a reply the server builds wrong cannot match it by
			// being built the same way.
			expectUnconnectedReply(t, conn, handle, rrCIP(tt.request),
				rrCIP([]byte{0xD2, 0x00, 0x08, 0x00}))
		})
	}

	if c.UnconnectedReads() != 0 {
		t.Errorf("UnconnectedReads = %d, want 0: a Read Tag Fragmented is not a read the server serves",
			c.UnconnectedReads())
	}
	if !c.Open() {
		t.Fatal("the connection was closed by a Read Tag Fragmented")
	}
	expectProbeIsNextReply(t, conn, handle)
}
