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
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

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

// TestReleasedAsksBothWitnesses pins Released: it fails while the client has
// not connected, while a connection is open on the server's side, and, on
// Linux, while the server dropped a connection whose socket the client still
// holds. It passes once the client closed everything.
func TestReleasedAsksBothWitnesses(t *testing.T) {
	srv := faulteip.New(t)
	if err := srv.Released(); err == nil {
		t.Fatal("Released passed before the client connected")
	}

	first := dialRegistered(t, srv)
	_ = waitForConn(t, srv)
	second, handle := dialSession(t, srv)
	if n := len(srv.Conns()); n != 2 {
		t.Fatalf("could not set the test up: %d connections, want 2", n)
	}

	_ = first.Close()
	err := releasedWithin(srv, within)
	if err == nil || !strings.Contains(err.Error(), "TCP connection 2 ") || strings.Contains(err.Error(), "TCP connection 1 ") {
		t.Fatalf("Released with only connection 2 open = %v, want an error naming connection 2 alone", err)
	}

	// the server drops connection 2, and the client still holds its end
	drop := srv.DropOnForwardOpen()
	send(t, second, request{cmd: cmdSendRRData, handle: handle, body: forwardOpen(serviceForwardOpen, 1, triad{})})
	for deadline := time.Now().Add(within); !srv.Conns()[1].Dropped(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("could not set the test up: the server did not drop connection 2")
		}
	}
	if !drop.Fired() {
		t.Fatal("could not set the test up: the drop did not fire")
	}
	if runtime.GOOS == "linux" {
		err := releasedWithin(srv, openFor)
		if err == nil || !strings.Contains(err.Error(), "kernel") {
			t.Fatalf("Released while the client holds a dropped socket = %v, want the kernel's error", err)
		}
	}

	_ = second.Close()
	if err := releasedWithin(srv, within); err != nil {
		t.Fatalf("Released after the client closed everything: %v", err)
	}
}

// TestReleasedWithoutKernelWitness checks Released where the kernel witness
// is unavailable, as off Linux. The server alone can tell only that the client
// closed a connection, so a connection the server closed itself, by a drop
// fault or after UnRegisterSession, must not count as released.
func TestReleasedWithoutKernelWitness(t *testing.T) {
	t.Run("the client closed every connection", func(t *testing.T) {
		srv := faulteip.New(t)
		faulteip.WithoutKernelWitness(srv)
		conn := dialRegistered(t, srv)
		_ = waitForConn(t, srv)

		_ = conn.Close()
		if err := releasedWithin(srv, within); err != nil {
			t.Fatalf("Released after the client closed its only connection: %v", err)
		}
	})

	t.Run("a drop fault closed a connection", func(t *testing.T) {
		srv := faulteip.New(t)
		faulteip.WithoutKernelWitness(srv)
		conn, handle := dialSession(t, srv)
		drop := srv.DropOnForwardOpen()
		send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: forwardOpen(serviceForwardOpen, 1, triad{})})
		for deadline := time.Now().Add(within); !onlyConn(t, srv).Dropped(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("could not set the test up: the server did not drop the connection")
			}
		}
		if !drop.Fired() {
			t.Fatal("could not set the test up: the drop did not fire")
		}

		// the client closing its end does not help: the server cannot see it
		_ = conn.Close()
		if err := srv.Released(); !errors.Is(err, faulteip.ErrNoKernelWitness) {
			t.Fatalf("Released after a drop, without the kernel witness = %v, want ErrNoKernelWitness", err)
		}
	})

	t.Run("the server closed a connection after UnRegisterSession", func(t *testing.T) {
		srv := faulteip.New(t)
		faulteip.WithoutKernelWitness(srv)
		conn, handle := dialSession(t, srv)
		send(t, conn, request{cmd: cmdUnRegister, handle: handle})
		for deadline := time.Now().Add(within); !onlyConn(t, srv).UnRegistered(); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("could not set the test up: the server did not see UnRegisterSession")
			}
		}

		if err := srv.Released(); !errors.Is(err, faulteip.ErrNoKernelWitness) {
			t.Fatalf("Released after UnRegisterSession, without the kernel witness = %v, want ErrNoKernelWitness", err)
		}
		_ = conn.Close()
	})
}

// releasedWithin polls Released until it passes or d passes, and returns its
// last result.
func releasedWithin(srv *faulteip.Server, d time.Duration) error {
	deadline := time.Now().Add(d)
	for {
		err := srv.Released()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Millisecond)
	}
}

// TestForwardOpenPathIsRecorded pins the witness a client's test of its
// connection path rests on: LastForwardOpenPath reports the connection path
// bytes of the last Forward Open the client sent, whichever variant, answered
// honestly or by a fault. A controller echoes the request's connection triad
// in its reply but not its path, so the route the client asked to connect
// along has no other witness. The path's slot differs per variant, so a parse
// reading the wrong offset reports the other variant's path.
func TestForwardOpenPathIsRecorded(t *testing.T) {
	for _, service := range []byte{serviceLargeFwdOpen, serviceForwardOpen} {
		t.Run(fmt.Sprintf("service 0x%02X", service), func(t *testing.T) {
			srv := faulteip.New(t)
			conn, handle := dialSession(t, srv)

			// a route through backplane port 1 to slot 1 (the Large variant)
			// or slot 2 (the standard one), then to the Message Router at
			// instance 1: the bytes gologix serializes for the path "1,1"
			slot := byte(1)
			if service == serviceForwardOpen {
				slot = 2
			}
			path := []byte{0x01, slot, 0x20, 0x02, 0x24, 0x01}
			send(t, conn, request{
				cmd: cmdSendRRData, handle: handle,
				body: forwardOpenWithPath(service, 0x0BEEF000, testTriad(service), path),
			})

			reply, body, ok := readReply(conn, within)
			if !ok || reply.status != 0 {
				t.Fatal("no accepted reply to the Forward Open, so this test proved nothing")
			}
			const cip = 16 // the CIP reply starts after the two item headers
			if len(body) < cip+4 || body[cip+2] != 0 {
				t.Fatalf("the Forward Open was not accepted, so this test proved nothing: reply body % X", body)
			}

			if got := onlyConn(t, srv).LastForwardOpenPath(); !bytes.Equal(got, path) {
				t.Errorf("LastForwardOpenPath = % X, want the request's % X", got, path)
			}
		})
	}
}

// TestAForwardOpenWithNoPathIsRecordedAsNone pins the other side of the
// witness: a Forward Open too short to carry a connection path reports none,
// instead of reading past the request's end, and a later request without one
// clears the path an earlier one carried, because the witness reports the
// last request, not the first.
func TestAForwardOpenWithNoPathIsRecordedAsNone(t *testing.T) {
	srv := faulteip.New(t)
	conn, handle := dialSession(t, srv)

	send(t, conn, request{
		cmd: cmdSendRRData, handle: handle,
		body: forwardOpenWithPath(serviceLargeFwdOpen, 0x0BEEF000, triad{}, []byte{0x01, 0x00, 0x20, 0x02, 0x24, 0x01}),
	})
	if _, _, ok := readReply(conn, within); !ok {
		t.Fatal("no reply to the Forward Open with a path, so this test proved nothing")
	}

	// forwardOpen's request carries no path: its CIP part ends at +36, short
	// of the fixed fields
	send(t, conn, request{
		cmd: cmdSendRRData, handle: handle,
		body: forwardOpen(serviceForwardOpen, 0x0BEEF000, triad{}),
	})
	if _, _, ok := readReply(conn, within); !ok {
		t.Fatal("no reply to the Forward Open without a path, so this test proved nothing")
	}

	if got := onlyConn(t, srv).LastForwardOpenPath(); got != nil {
		t.Errorf("LastForwardOpenPath = % X, want none: the last request carried no path", got)
	}
}

// TestAForwardOpenWhosePathSizeLiesIsReported pins the length guard of the
// path parse, which the fault lookup never hides: a Forward Open whose
// declared path size does not end with its bytes is reported through Err
// even when a refusal is armed to answer every request, instead of being
// counted as answered, or read past its end.
func TestAForwardOpenWhosePathSizeLiesIsReported(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
	conn, handle := dialSession(t, srv)

	// a path of two words behind a declared size of three
	body := forwardOpenWithPath(serviceLargeFwdOpen, 0x0BEEF000, triad{}, []byte{0x01, 0x00, 0x20, 0x02})
	const cip = 16 // the CIP part starts after the two item headers
	body[cip+45] = 3
	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: body})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("a Forward Open whose path size lies was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(srv.Err().Error(), "does not end with") {
		t.Fatalf("Err = %v, want the path size error", srv.Err())
	}
	if refuse.Fired() {
		t.Error("a request that lied about its path size was counted as answered by the refusal")
	}

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), "does not end with") {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

// TestAForwardOpenWhosePathCannotBeReadClearsTheOneBeforeIt pins the path
// witness against a stale route: a Forward Open whose triad parses but whose
// declared connection path does not end with its bytes is reported through
// Err and closes the socket. The path an earlier request carried is not left
// behind for it: both witnesses then describe the same request, the triad it
// carried and no path.
func TestAForwardOpenWhosePathCannotBeReadClearsTheOneBeforeIt(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	// the test checks tb.errors itself, so it cannot use newFakeTB, but a
	// t.Fatal below would otherwise leave the listener and its accept
	// goroutine running; runCleanups clears its list, so the explicit call
	// at the end stays a no-op
	t.Cleanup(tb.runCleanups)
	conn, handle := dialSession(t, srv)

	// an accepted Forward Open first, whose path a stale witness would keep
	// attributing to the request after it
	first := []byte{0x01, 0x00, 0x20, 0x02, 0x24, 0x01}
	send(t, conn, request{
		cmd: cmdSendRRData, handle: handle,
		body: forwardOpenWithPath(serviceLargeFwdOpen, 0x0BEEF000, triad{}, first),
	})
	if _, _, ok := readReply(conn, within); !ok {
		t.Fatal("no reply to the Forward Open with a path, so this test proved nothing")
	}

	// a Forward Open whose declared path size does not end with its bytes:
	// its triad parses, its path does not
	second := testTriad(serviceLargeFwdOpen)
	body := forwardOpenWithPath(serviceLargeFwdOpen, 0x0BEEF000, second, []byte{0x01, 0x00, 0x20, 0x02})
	const cip = 16   // the CIP part starts after the two item headers
	body[cip+45] = 3 // a path of two words behind a declared size of three
	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: body})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("the Forward Open whose path size lies was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}

	// the parse failure closed the socket, but the connection's witnesses
	// stay readable, so a stale path would be taken for the latest request's
	c := onlyConn(t, srv)
	if got := lastTriad(c); got != second {
		t.Errorf("LastForwardOpenTriad = %+v, want the request's %+v: its bytes did parse", got, second)
	}
	if got := c.LastForwardOpenPath(); got != nil {
		t.Errorf("LastForwardOpenPath = % X, want none: the last request's path could not be read, not the earlier one's % X", got, first)
	}

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), "does not end with") {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

// TestTheConnectionPathIsReadAfterARequestPathLongerThanGologixs pins the
// other side of the request path's declared size: the connection path sits
// behind the request path, so a Forward Open that sends more than gologix's
// 2 words to the Connection Manager moves it, and the path parse must find
// it where the request laid it, like the triad parse before it
// (TestAForwardOpenIsReadAfterItsRequestPath), not where gologix's shorter
// path would put it.
func TestTheConnectionPathIsReadAfterARequestPathLongerThanGologixs(t *testing.T) {
	for _, service := range []byte{serviceLargeFwdOpen, serviceForwardOpen} {
		t.Run(fmt.Sprintf("service 0x%02X", service), func(t *testing.T) {
			srv := faulteip.New(t)
			conn, handle := dialSession(t, srv)

			// a route through backplane port 1 to slot 2, then to the
			// Message Router at instance 1, behind a 3-word request path
			path := []byte{0x01, 0x02, 0x20, 0x02, 0x24, 0x01}
			want := testTriad(service)
			cip := forwardOpenWithRequestPath(service, 0x0BEEF000, want, threeWordPath, path)
			send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: cip})

			reply, body, ok := readReply(conn, within)
			if !ok || reply.status != 0 {
				t.Fatalf("no accepted reply to the Forward Open of CIP part % X, so this test proved nothing", cip[16:])
			}
			const cipReply = 16 // the CIP reply starts after the two item headers
			if len(body) < cipReply+4 || body[cipReply] != service|0x80 || body[cipReply+2] != 0 {
				t.Fatalf("the Forward Open was not accepted, so this test proved nothing: reply body % X", body)
			}

			c := onlyConn(t, srv)
			if got := lastTriad(c); got != want {
				t.Errorf("LastForwardOpenTriad = %+v, want the request's %+v", got, want)
			}
			if got := c.LastForwardOpenPath(); !bytes.Equal(got, path) {
				t.Errorf("LastForwardOpenPath = % X, want the request's % X", got, path)
			}
		})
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
