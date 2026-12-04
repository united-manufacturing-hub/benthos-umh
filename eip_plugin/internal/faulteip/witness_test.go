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
	"bufio"
	"strings"
	"testing"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// TestClientCloseIsReported pins that a socket the client closes is reported
// as closed by the client, and by the kernel witness as no longer held.
func TestClientCloseIsReported(t *testing.T) {
	srv := faulteip.New(t)
	conn := dialRegistered(t, srv)
	c := waitForConn(t, srv)

	if c.Handle() == 0 {
		t.Fatal("the connection has no session handle after RegisterSession")
	}
	if !c.Open() {
		t.Fatal("the connection is reported closed while the socket is open")
	}
	if n := heldWithin(t, srv, 1, within); n != 1 {
		t.Fatalf("the kernel witness counts %d client sockets on an open connection, want 1", n)
	}

	_ = conn.Close()
	if !closedWithin(c.ClosedByClient(), within) {
		t.Fatal("the client closed its socket and the server did not report it")
	}
	if c.Open() {
		t.Error("Open is true after the client closed the socket")
	}
	if n := heldWithin(t, srv, 0, within); n != 0 {
		t.Errorf("the kernel witness counts %d client sockets after the client closed, want 0", n)
	}
}

// TestCountHeldReadsTheKernelTable pins the kernel witness's parser on a
// fixed table, so it is checked on every OS. Only a row whose remote port is
// the server's, whose local port is an accepted client port, and whose state
// its owner has not closed counts.
func TestCountHeldReadsTheKernelTable(t *testing.T) {
	const table = `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:C350 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1 1 0
   1: 0100007F:A000 0100007F:C350 01 00000000:00000000 00:00000000 00000000  1000        0 2 1 0
   2: 0100007F:A001 0100007F:C350 08 00000000:00000000 00:00000000 00000000  1000        0 3 1 0
   3: 0100007F:A002 0100007F:C350 06 00000000:00000000 00:00000000 00000000  1000        0 4 1 0
   4: 0100007F:C350 0100007F:A000 01 00000000:00000000 00:00000000 00000000  1000        0 5 1 0
   5: 0100007F:A003 0100007F:C351 01 00000000:00000000 00:00000000 00000000  1000        0 6 1 0
   6: 0100007F:A004 0100007F:C350 08 00000000:00000000 00:00000000 00000000  1000        0 7 1 0
`
	// 0xC350 is 50000: the listener (row 0), an established client socket
	// (1), a CLOSE_WAIT one (2), a TIME_WAIT one (3), the server's end of
	// row 1 (4), a socket to another port (5), and a CLOSE_WAIT socket this
	// server never accepted, left by another test on a reused port (6)
	accepted := map[uint]bool{0xA000: true, 0xA001: true, 0xA002: true, 0xA003: true}
	n, err := faulteip.CountHeld(bufio.NewScanner(strings.NewReader(table)), 50000, accepted)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("CountHeld = %d, want 2: the ESTABLISHED and the CLOSE_WAIT client socket", n)
	}
}
