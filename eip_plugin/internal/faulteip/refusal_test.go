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
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The refusal a controller sends is the one thing no test above this package
// could see. gologix reads the additional status words into a local slice and
// drops them, its logger receives only the general status, and the connection
// triad and the remaining path size never reach the client at all, so every
// test in this file reads the reply bytes on a raw socket.

// refusedReply is the CIP reply to a refused Forward Open: the reply service,
// the general status with its additional words, the request's connection
// triad, and the remaining path size.
type refusedReply struct {
	service       byte
	generalStatus byte
	additional    []uint16
	triad         triad
	remainingPath byte
}

// sendForwardOpen sends one Forward Open of the given variant and parses its
// reply as a refusal. It fails the test on a reply it cannot parse down to
// the last byte, so a reply with a field in the wrong place does not pass as
// one with the right bytes somewhere in it.
func sendForwardOpen(t *testing.T, conn net.Conn, handle uint32, service byte, tr triad) refusedReply {
	t.Helper()

	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: forwardOpen(service, 0x0BEEF000, tr)})
	_, body, ok := readReply(conn, within)
	const cip = 16 // the CIP reply starts after the two item headers
	if !ok {
		t.Fatal("no reply to the Forward Open")
	}
	if len(body) < cip+4 {
		t.Fatalf("reply body % X has no CIP reply", body)
	}

	words := int(body[cip+3])
	// service, reserved, general status, additional size, the additional
	// words, the triad, the remaining path size and its reserved byte
	if len(body) != cip+4+2*words+10 {
		t.Fatalf("reply body % X: %d additional words leave %d bytes after the status, want %d",
			body, words, len(body)-cip-4, 2*words+10)
	}

	r := refusedReply{
		service:       body[cip],
		generalStatus: body[cip+2],
		triad: triad{
			serial:     binary.LittleEndian.Uint16(body[cip+4+2*words:]),
			vendor:     binary.LittleEndian.Uint16(body[cip+4+2*words+2:]),
			originator: binary.LittleEndian.Uint32(body[cip+4+2*words+4:]),
		},
		remainingPath: body[cip+4+2*words+8],
	}
	for i := range words {
		r.additional = append(r.additional, binary.LittleEndian.Uint16(body[cip+4+2*i:]))
	}
	if body[cip+4+2*words+9] != 0 {
		t.Errorf("the reserved byte after the remaining path size is 0x%02X, want 0", body[cip+4+2*words+9])
	}
	if r.service != service|0x80 {
		t.Errorf("reply service 0x%02X, want the request's 0x%02X with the reply bit", r.service, service)
	}

	return r
}

// testTriad is the connection triad a test puts in a Forward Open, distinct
// per variant so a parser that reads the wrong offsets echoes the other
// variant's triad.
func testTriad(service byte) triad {
	return triad{
		serial:     0x4000 + uint16(service),
		vendor:     0x9999,
		originator: 0x0ADD0000 + uint32(service),
	}
}

// TestRefuseForwardOpenSendsTheStatusItWasArmedWith pins that the refusal
// carries exactly the status the test armed it with: the general status, the
// additional status words in wire order, the remaining path size, and the
// request's connection triad echoed back, as a controller does. The witness
// reads the same triad after the refusal, as its doc promises. The rows are
// the answers the bridge above this package has to tell apart: the
// customer's controller answers 0x01 / 0x031C with a remaining path size of
// 3, a connection-size refusal is 0x0109, and "service not supported" is the
// bare general status 0x08. Both Forward Open variants carry the triad at
// the same offsets, so each row is checked on both.
func TestRefuseForwardOpenSendsTheStatusItWasArmedWith(t *testing.T) {
	cases := []struct {
		name       string
		status     byte
		remaining  byte
		additional []uint16
	}{
		{"the customer's controller's answer 0x01 / 0x031C / 3", 0x01, 3, []uint16{0x031C}},
		{"two additional words in wire order", 0x01, 0, []uint16{0x0311, 0x0312}},
		{"no additional words", 0x08, 0, nil},
		{"a connection-size refusal", 0x01, 2, []uint16{0x0109}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, service := range []byte{serviceLargeFwdOpen, serviceForwardOpen} {
				srv := faulteip.New(t)
				fault := srv.RefuseForwardOpen(tc.status, tc.remaining, tc.additional...)

				conn, handle := dialSession(t, srv)
				want := testTriad(service)
				r := sendForwardOpen(t, conn, handle, service, want)

				if r.generalStatus != tc.status {
					t.Errorf("general status 0x%02X, want the armed 0x%02X", r.generalStatus, tc.status)
				}
				if !slices.Equal(r.additional, tc.additional) {
					t.Errorf("additional status % X, want the armed % X", wordsAsBytes(r.additional), wordsAsBytes(tc.additional))
				}
				if r.remainingPath != tc.remaining {
					t.Errorf("remaining path size 0x%02X, want the armed 0x%02X", r.remainingPath, tc.remaining)
				}
				if r.triad != want {
					t.Errorf("echoed triad %+v, want the request's %+v", r.triad, want)
				}
				if fault.Count() != 1 {
					t.Errorf("Count = %d, want 1", fault.Count())
				}

				// the witness must read the triad of a request the fault
				// answered, not only of one the server did
				c := onlyConn(t, srv)
				if got := (triad{
					serial:     c.LastForwardOpenConnectionSerial(),
					vendor:     c.LastForwardOpenVendorID(),
					originator: c.LastForwardOpenOriginatorSerial(),
				}); got != want {
					t.Errorf("the witness reported %+v after the refusal, want the request's %+v", got, want)
				}
			}
		})
	}
}

// wordsAsBytes renders additional status words the way a failing byte
// comparison shows them.
func wordsAsBytes(words []uint16) []byte {
	out := make([]byte, 0, 2*len(words))
	for _, w := range words {
		out = binary.LittleEndian.AppendUint16(out, w)
	}

	return out
}

// TestLargeAndStandardForwardOpenRefuseIndependently pins that the two
// Forward Open variants can be refused with different statuses in one test:
// RefuseLargeForwardOpen answers the Large one, RefuseForwardOpen the
// standard one, and arming the second beside the first is allowed. Rung 6's
// 0x08 row and rung 11's "Large refused with 0x0109, standard refused with
// something else" both need two refusals at once; one fault per request would
// leave them with a demonstration instead of a test.
func TestLargeAndStandardForwardOpenRefuseIndependently(t *testing.T) {
	srv := faulteip.New(t)
	// armed first: alone it would answer both variants
	standard := srv.RefuseForwardOpen(0x01, 1, 0x031C)
	large := srv.RefuseLargeForwardOpen(0x01, 2, 0x0109)

	conn, handle := dialSession(t, srv)

	largeTriad := triad{serial: 0x5B5B, vendor: 0x1111, originator: 0x5B5B5B5B}
	if r := sendForwardOpen(t, conn, handle, serviceLargeFwdOpen, largeTriad); r.generalStatus != 0x01 ||
		!slices.Equal(r.additional, []uint16{0x0109}) || r.remainingPath != 2 || r.triad != largeTriad {
		t.Fatalf("the Large Forward Open was not refused by RefuseLargeForwardOpen; reply %+v", r)
	}

	standardTriad := triad{serial: 0x5454, vendor: 0x2222, originator: 0x54545454}
	if r := sendForwardOpen(t, conn, handle, serviceForwardOpen, standardTriad); r.generalStatus != 0x01 ||
		!slices.Equal(r.additional, []uint16{0x031C}) || r.remainingPath != 1 || r.triad != standardTriad {
		t.Fatalf("the standard Forward Open was not refused by RefuseForwardOpen; reply %+v", r)
	}

	if large.Count() != 1 || standard.Count() != 1 {
		t.Fatalf("Count: Large %d, standard %d, want 1 each", large.Count(), standard.Count())
	}

	// both variants refused is a failed connect for a real client too
	client := newClient(t, srv)
	if err := client.Connect(); err == nil || !strings.Contains(err.Error(), "bad status on response") {
		t.Fatalf("Connect error = %v, want the refusal", err)
	}
	client.DebugCloseConn()
	if large.Count() != 2 || standard.Count() != 2 {
		t.Fatalf("Count after the client: Large %d, standard %d, want 2 each: each fault must answer every variant it names",
			large.Count(), standard.Count())
	}
}

// TestForwardOpenAcceptEchoesTheRequestTriad pins the success reply: a
// controller echoes the request's connection serial, vendor id and
// originator serial, which gologix reads after the connection ids that come
// first on the wire. Both variants carry the triad at the same offsets, and the
// only wire difference between them, the network connection parameters,
// sits after it.
func TestForwardOpenAcceptEchoesTheRequestTriad(t *testing.T) {
	srv := faulteip.New(t)
	conn, handle := dialSession(t, srv)

	for _, service := range []byte{serviceLargeFwdOpen, serviceForwardOpen} {
		want := testTriad(service)
		send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: forwardOpen(service, 0x0C0FFEE0, want)})

		_, body, ok := readReply(conn, within)
		// service, reserved, status, additional size, both connection ids,
		// the triad, both packet intervals and the application reply size
		const cip = 16
		if !ok || len(body) != cip+30 {
			t.Fatalf("Forward Open 0x%02X: reply ok = %v, body % X; want %d bytes of CIP reply",
				service, ok, body, 30)
		}
		if body[cip] != service|0x80 || body[cip+2] != 0 {
			t.Fatalf("Forward Open 0x%02X: reply service 0x%02X status 0x%02X, want an accepted Forward Open",
				service, body[cip], body[cip+2])
		}
		got := triad{
			serial:     binary.LittleEndian.Uint16(body[cip+12:]),
			vendor:     binary.LittleEndian.Uint16(body[cip+14:]),
			originator: binary.LittleEndian.Uint32(body[cip+16:]),
		}
		if got != want {
			t.Errorf("Forward Open 0x%02X: echoed triad %+v, want the request's %+v", service, got, want)
		}
	}
}

// TestTheWitnessReportsTheClientsTriad pins the witness for the one triad a
// test cannot know in advance: the one gologix generates itself. The triad
// sits at the same offsets in both Forward Open variants, so the witness
// reports the client's triad for a Large connect and for a standard one,
// pinning those offsets against a genuine gologix client for both variants.
func TestTheWitnessReportsTheClientsTriad(t *testing.T) {
	for _, tc := range []struct {
		name            string
		size            uint16
		large, standard int
	}{
		{"the Large Forward Open", 4000, 1, 0},
		{"the standard Forward Open", 511, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := faulteip.New(t)
			client := newClient(t, srv)
			client.ConnectionSize = tc.size

			if err := client.Connect(); err != nil {
				t.Fatalf("could not set the test up: Connect: %v", err)
			}
			t.Cleanup(func() { _ = client.Disconnect() })

			c := onlyConn(t, srv)
			if c.LargeForwardOpens() != tc.large || c.ForwardOpens() != tc.standard {
				t.Fatalf("could not set the test up: LargeForwardOpens = %d, ForwardOpens = %d, want %d and %d",
					c.LargeForwardOpens(), c.ForwardOpens(), tc.large, tc.standard)
			}
			if got := c.LastForwardOpenConnectionSerial(); got != client.ConnectionSerialNumber {
				t.Errorf("LastForwardOpenConnectionSerial = 0x%04X, want the client's 0x%04X", got, client.ConnectionSerialNumber)
			}
			if got := c.LastForwardOpenVendorID(); got != client.VendorId {
				t.Errorf("LastForwardOpenVendorID = 0x%04X, want the client's 0x%04X", got, client.VendorId)
			}
			if got := c.LastForwardOpenOriginatorSerial(); got != client.SerialNumber {
				t.Errorf("LastForwardOpenOriginatorSerial = 0x%08X, want the client's 0x%08X", got, client.SerialNumber)
			}
		})
	}
}

// TestASuccessStatusCannotBeArmed pins the arm-time guard doc.go's "Adding
// a fault" explains: a success status fails the test, and the slot stays
// free for an honest server.
func TestASuccessStatusCannotBeArmed(t *testing.T) {
	for _, arm := range []struct {
		name string
		arm  func(*faulteip.Server, byte, byte, ...uint16) *faulteip.Fault
	}{
		{"RefuseForwardOpen", (*faulteip.Server).RefuseForwardOpen},
		{"RefuseLargeForwardOpen", (*faulteip.Server).RefuseLargeForwardOpen},
	} {
		t.Run(arm.name, func(t *testing.T) {
			tb := &fakeTB{}
			srv := faulteip.New(tb)
			t.Cleanup(tb.runCleanups)

			fault := arm.arm(srv, 0x00, 0)
			if fault.Fired() {
				t.Error("a fault that could not be armed fired")
			}
			if !strings.Contains(tb.fatal.String(), "0x00") || !strings.Contains(tb.fatal.String(), "success") {
				t.Fatalf("arming a refusal with a success status did not fail the test; Fatalf got %q", tb.fatal.String())
			}

			// the slot is still free and the server honest: a real client
			// still connects
			client := newClient(t, srv)
			if err := client.Connect(); err != nil {
				t.Fatalf("Connect after the refused arming: %v", err)
			}
			t.Cleanup(func() { _ = client.Disconnect() })
		})
	}
}

// TestTwoFaultsAnsweringTheSameVariantCannotBeArmed pins the other half of
// the arming guard: two faults may share the Forward Open request only when
// they answer different variants. Two RefuseLargeForwardOpen would both
// answer the Large one, and the second must not arm, as two faults answering
// every request did not arm before.
func TestTwoFaultsAnsweringTheSameVariantCannotBeArmed(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	t.Cleanup(tb.runCleanups)

	first := srv.RefuseLargeForwardOpen(0x01, 0, 0x0100)
	_ = srv.RefuseLargeForwardOpen(0x08, 0)
	if !strings.Contains(tb.fatal.String(), "already armed") {
		t.Fatalf("arming two faults on the Large Forward Open did not fail the test; Fatalf got %q", tb.fatal.String())
	}

	// the first fault is still the armed one
	conn, handle := dialSession(t, srv)
	want := triad{serial: 0x0777, vendor: 0x9999, originator: 0x0D00D000}
	if r := sendForwardOpen(t, conn, handle, serviceLargeFwdOpen, want); r.generalStatus != 0x01 ||
		!slices.Equal(r.additional, []uint16{0x0100}) || r.triad != want {
		t.Fatalf("the Large Forward Open was not refused by the first fault; reply %+v", r)
	}
	if first.Count() != 1 {
		t.Errorf("Count = %d, want 1", first.Count())
	}
}

// TestTooManyAdditionalWordsCannotBeArmed pins the other arm-time guard: the
// reply announces the additional status words in a one-byte size, so 256 of
// them would wrap it to zero and a client parsing by it would read the first
// word as part of the triad. Arming them fails the test and leaves the slot
// free.
func TestTooManyAdditionalWordsCannotBeArmed(t *testing.T) {
	for _, arm := range []struct {
		name string
		arm  func(*faulteip.Server, byte, byte, ...uint16) *faulteip.Fault
	}{
		{"RefuseForwardOpen", (*faulteip.Server).RefuseForwardOpen},
		{"RefuseLargeForwardOpen", (*faulteip.Server).RefuseLargeForwardOpen},
	} {
		t.Run(arm.name, func(t *testing.T) {
			tb := &fakeTB{}
			srv := faulteip.New(tb)
			t.Cleanup(tb.runCleanups)

			words := make([]uint16, 256)
			fault := arm.arm(srv, 0x01, 0, words...)
			if fault.Fired() {
				t.Error("a fault that could not be armed fired")
			}
			if !strings.Contains(tb.fatal.String(), "256") {
				t.Fatalf("arming 256 additional status words did not fail the test; Fatalf got %q", tb.fatal.String())
			}

			// the slot is still free and the server honest: a real client
			// still connects
			client := newClient(t, srv)
			if err := client.Connect(); err != nil {
				t.Fatalf("Connect after the refused arming: %v", err)
			}
			t.Cleanup(func() { _ = client.Disconnect() })
		})
	}
}

// TestTheFullAdditionalStatusWordCountCanBeArmed pins the other side of the
// size-byte guard: 255 words are the most the reply's one-byte count can
// announce, so they arm and reach the wire in order. TestTooManyAdditional
// WordsCannotBeArmed pins 256; without this one, a guard that refuses 255
// too would pass its tests.
func TestTheFullAdditionalStatusWordCountCanBeArmed(t *testing.T) {
	for _, arm := range []struct {
		name    string
		arm     func(*faulteip.Server, byte, byte, ...uint16) *faulteip.Fault
		service byte
	}{
		{"RefuseForwardOpen", (*faulteip.Server).RefuseForwardOpen, serviceForwardOpen},
		{"RefuseLargeForwardOpen", (*faulteip.Server).RefuseLargeForwardOpen, serviceLargeFwdOpen},
	} {
		t.Run(arm.name, func(t *testing.T) {
			srv := faulteip.New(t)
			words := make([]uint16, 255)
			for i := range words {
				words[i] = 0x0300 + uint16(i)
			}
			fault := arm.arm(srv, 0x01, 0, words...)

			conn, handle := dialSession(t, srv)
			want := testTriad(arm.service)
			r := sendForwardOpen(t, conn, handle, arm.service, want)
			if r.generalStatus != 0x01 {
				t.Errorf("general status 0x%02X, want the armed 0x01", r.generalStatus)
			}
			if !slices.Equal(r.additional, words) {
				t.Errorf("additional status %d words, want the armed 255 in wire order", len(r.additional))
			}
			if r.triad != want {
				t.Errorf("echoed triad %+v, want the request's %+v", r.triad, want)
			}
			if fault.Count() != 1 {
				t.Errorf("Count = %d, want 1", fault.Count())
			}
		})
	}
}

// TestATruncatedForwardOpenIsReported pins the length guard of the triad
// parse, which the fault lookup never hides: the triad is parsed before the
// fault is looked for, so a Forward Open too short to carry one is reported
// through Err even when a refusal is armed to answer every request, instead
// of being counted as answered, or read past its end.
func TestATruncatedForwardOpenIsReported(t *testing.T) {
	tb := &fakeTB{}
	srv := faulteip.New(tb)
	refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
	conn, handle := dialSession(t, srv)

	// a Forward Open whose CIP part, starting at the service byte, is 10
	// bytes: the triad ends at +24
	body := make([]byte, 26)
	body[16] = serviceForwardOpen
	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: body})

	deadline := time.Now().Add(within)
	for srv.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("a truncated Forward Open was not reported by Err")
		}
		time.Sleep(time.Millisecond)
	}
	if !strings.Contains(srv.Err().Error(), "no connection triad") {
		t.Fatalf("Err = %v, want the truncated Forward Open", srv.Err())
	}
	if refuse.Fired() {
		t.Error("a request too short to parse was counted as answered by the refusal")
	}

	tb.runCleanups()
	if !strings.Contains(tb.errors.String(), "no connection triad") {
		t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
	}
}

// TestTheForwardOpenTriadLengthBoundaryIsExact pins both sides of the triad
// parse's length guard, which is the only thing between a short request and
// a read past its end: a Forward Open whose CIP part is one byte short of the
// triad's end is reported through Err, and one that carries the triad's last
// byte is answered. TestATruncatedForwardOpenIsReported pins a far shorter
// request; this one pins the boundary itself.
func TestTheForwardOpenTriadLengthBoundaryIsExact(t *testing.T) {
	t.Run("a CIP part of 23 bytes has no triad", func(t *testing.T) {
		tb := &fakeTB{}
		srv := faulteip.New(tb)
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		conn, handle := dialSession(t, srv)

		// the triad ends at +24: serial at +16, vendor at +18, originator at
		// +20 through +23
		body := forwardOpenOfLength(serviceForwardOpen, 0x0BEEF000, testTriad(serviceForwardOpen), 23)
		send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: body})

		deadline := time.Now().Add(within)
		for srv.Err() == nil {
			if time.Now().After(deadline) {
				t.Fatal("a Forward Open one byte short of the triad was not reported by Err")
			}
			time.Sleep(time.Millisecond)
		}
		if !strings.Contains(srv.Err().Error(), "no connection triad") {
			t.Fatalf("Err = %v, want the triad error", srv.Err())
		}
		if refuse.Fired() {
			t.Error("a request too short to parse was counted as answered by the refusal")
		}

		tb.runCleanups()
		if !strings.Contains(tb.errors.String(), "no connection triad") {
			t.Fatalf("the cleanup did not fail the test with the server's error; Errorf got %q", tb.errors.String())
		}
	})

	t.Run("a CIP part of 24 bytes is answered", func(t *testing.T) {
		srv := faulteip.New(t)
		conn, handle := dialSession(t, srv)

		want := testTriad(serviceForwardOpen)
		send(t, conn, request{
			cmd:    cmdSendRRData,
			handle: handle,
			body:   forwardOpenOfLength(serviceForwardOpen, 0x0C0FFEE0, want, 24),
		})

		_, body, ok := readReply(conn, within)
		const cip = 16
		if !ok || len(body) != cip+30 || body[cip] != serviceForwardOpen|0x80 || body[cip+2] != 0 {
			t.Fatalf("Forward Open of 24 CIP bytes: reply ok = %v, body % X; want an accepted Forward Open",
				ok, body)
		}
		got := triad{
			serial:     binary.LittleEndian.Uint16(body[cip+12:]),
			vendor:     binary.LittleEndian.Uint16(body[cip+14:]),
			originator: binary.LittleEndian.Uint32(body[cip+16:]),
		}
		if got != want {
			t.Errorf("echoed triad %+v, want the request's %+v", got, want)
		}
	})
}
