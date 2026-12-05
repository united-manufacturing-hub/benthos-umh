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
	"net"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// TestTheControl_AnHonestServerOpensAndClosesTheConnection pins the honest
// server every fault is measured against: gologix connects with a Large
// Forward Open, and its Disconnect closes the CIP connection and the socket.
// gologix sends no UnRegisterSession, which is recorded here, not required.
func TestTheControl_AnHonestServerOpensAndClosesTheConnection(t *testing.T) {
	srv := faulteip.New(t)
	client := newClient(t, srv)

	if err := client.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	c := onlyConn(t, srv)
	if c.LargeForwardOpens() != 1 || c.ForwardOpens() != 0 {
		t.Errorf("LargeForwardOpens = %d, ForwardOpens = %d, want 1 and 0", c.LargeForwardOpens(), c.ForwardOpens())
	}
	if c.CIPConnections() != 1 {
		t.Errorf("CIPConnections = %d while connected, want 1", c.CIPConnections())
	}

	if err := client.Disconnect(); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if c.ForwardCloses() != 1 || c.CIPConnections() != 0 {
		t.Errorf("ForwardCloses = %d, CIPConnections = %d after Disconnect, want 1 and 0",
			c.ForwardCloses(), c.CIPConnections())
	}
	if !closedWithin(c.ClosedByClient(), within) {
		t.Fatal("Disconnect did not close the socket")
	}
	if c.UnRegistered() {
		t.Log("gologix now sends UnRegisterSession on Disconnect; update this test's doc comment")
	}
}

// forwardOpenFault is a fault that makes gologix's whole Connect fail, and
// what gologix reports for it.
type forwardOpenFault struct {
	name string
	arm  func(*faulteip.Server) *faulteip.Fault
	err  string
	// dropped marks the fault that closes the socket instead of answering
	dropped bool
}

var forwardOpenFaults = []forwardOpenFault{
	{
		"RefuseForwardOpen", func(s *faulteip.Server) *faulteip.Fault {
			return s.RefuseForwardOpen(statusConnectionFailure, noRemainingPath, extConnectionInUse)
		},
		"bad status on response status: Connection failure", false,
	},
	{
		"FailForwardOpenEncapsulation", (*faulteip.Server).FailForwardOpenEncapsulation,
		"forward open failed. status: 3", false,
	},
	{
		"TruncateForwardOpenReply", (*faulteip.Server).TruncateForwardOpenReply,
		"error deserializing forward open response content", false,
	},
	{
		"NeverAnswerForwardOpen", (*faulteip.Server).NeverAnswerForwardOpen,
		"i/o timeout", false,
	},
	{
		"DropOnForwardOpen", (*faulteip.Server).DropOnForwardOpen,
		"EOF", true,
	},
}

// TestForwardOpenFaultsReachGologix pins that each Forward Open fault reaches
// gologix as the error it is meant to be, not as a reply gologix cannot
// parse, that it answers the one Forward Open a failed connect sends — none
// of these refusals is about the connection size, so the client sends no
// second one at the standard size — and that the server leaves the socket
// open or drops it, as documented. Where the server keeps it open, it also
// checks that gologix's Connect closes its socket after the failure.
func TestForwardOpenFaultsReachGologix(t *testing.T) {
	for _, tc := range forwardOpenFaults {
		t.Run(tc.name, func(t *testing.T) {
			srv := faulteip.New(t)
			fault := tc.arm(srv)
			client := newClient(t, srv)

			err := client.Connect()
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("Connect error = %v, want one containing %q", err, tc.err)
			}

			c := onlyConn(t, srv)
			if c.Handle() == 0 {
				t.Fatal("the session was never registered, so the fault ran on the wrong layer")
			}
			if c.LargeForwardOpens() != 1 || c.ForwardOpens() != 0 {
				t.Errorf("LargeForwardOpens = %d, ForwardOpens = %d, want 1 and 0: a failure that is not a size refusal ends the connect",
					c.LargeForwardOpens(), c.ForwardOpens())
			}
			if fault.Count() != 1 {
				t.Errorf("Count = %d, want 1: the fault must answer the one Forward Open the client sends", fault.Count())
			}
			if c.CIPConnections() != 0 {
				t.Errorf("CIPConnections = %d, want 0", c.CIPConnections())
			}

			if tc.dropped {
				if !c.Dropped() || c.Open() {
					t.Fatalf("Dropped = %v, Open = %v, want true and false", c.Dropped(), c.Open())
				}
				return
			}

			// the fault must not close the socket; gologix's Connect closes
			// it itself after the failure, so the close seen here is the
			// client's own
			if c.Dropped() || c.UnRegistered() {
				t.Fatal("the server closed the connection: the fault must keep it open")
			}

			if !closedWithin(c.ClosedByClient(), within) {
				t.Fatal("gologix's Connect did not close the connection after the failed connect")
			}
			if n := heldWithin(t, srv, 0, within); n != 0 {
				t.Errorf("the kernel witness counts %d client sockets after the close, want 0", n)
			}
		})
	}
}

// TestAnArmedFaultAnswersEveryConnection pins the package doc's "An armed
// fault is server-wide": a fault answers a connection opened before it was
// armed and one opened after, as a client's reconnects rely on.
func TestAnArmedFaultAnswersEveryConnection(t *testing.T) {
	srv := faulteip.New(t)
	oldConn, oldHandle := dialSession(t, srv)
	fault := srv.RefuseForwardOpen(statusConnectionFailure, noRemainingPath, extConnectionInUse)
	newConn, newHandle := dialSession(t, srv)

	expectRefused(t, oldConn, oldHandle)
	expectRefused(t, newConn, newHandle)
	if fault.Count() != 2 {
		t.Fatalf("Count = %d, want 2", fault.Count())
	}
}

// expectRefused sends a Forward Open and fails the test unless the reply
// refuses it with statusConnectionFailure.
func expectRefused(t *testing.T, conn net.Conn, handle uint32) {
	t.Helper()

	send(t, conn, request{cmd: cmdSendRRData, handle: handle, body: forwardOpen(serviceForwardOpen, 1, triad{})})
	reply, body, ok := readReply(conn, within)
	// the CIP reply starts after the two item headers: service, reserved,
	// then the general status
	const cip = 16
	if !ok || reply.status != 0 || len(body) < cip+3 || body[cip] != serviceForwardOpen|0x80 || body[cip+2] != statusConnectionFailure {
		t.Fatalf("Forward Open reply ok = %v, status 0x%04X, body % X; want CIP general status 0x%02X",
			ok, reply.status, body, statusConnectionFailure)
	}
}

// TestRefuseLargeForwardOpenOpensTheStandardOne pins that a PLC rejecting
// only the Large Forward Open with a size refusal still gets gologix
// connected through its fallback, so that fault alone does not make a
// connect fail. A refusal with any other status ends the connect instead,
// which TestRefuseLargeForwardOpenWithAnotherStatusEndsTheConnect below pins.
func TestRefuseLargeForwardOpenOpensTheStandardOne(t *testing.T) {
	for _, tc := range []struct {
		name string
		arm  func(*faulteip.Server) *faulteip.Fault
	}{
		{
			// maxConnectionSize is the word a real controller sends after
			// extInvalidConnectionSize: the largest size it supports
			"extended status 0x0109, invalid connection size",
			func(s *faulteip.Server) *faulteip.Fault {
				return s.RefuseLargeForwardOpen(statusConnectionFailure, noRemainingPath, extInvalidConnectionSize, maxConnectionSize)
			},
		},
		{
			"general status 0x08, service not supported",
			func(s *faulteip.Server) *faulteip.Fault {
				return s.RefuseLargeForwardOpen(statusServiceNotSupported, noRemainingPath)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := faulteip.New(t)
			fault := tc.arm(srv)
			client := newClient(t, srv)

			if err := client.Connect(); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			t.Cleanup(func() { _ = client.Disconnect() })

			c := onlyConn(t, srv)
			if c.LargeForwardOpens() != 1 || c.ForwardOpens() != 1 || fault.Count() != 1 {
				t.Errorf("LargeForwardOpens = %d, ForwardOpens = %d, Count = %d, want 1 each",
					c.LargeForwardOpens(), c.ForwardOpens(), fault.Count())
			}
			if c.CIPConnections() != 1 {
				t.Errorf("CIPConnections = %d, want 1", c.CIPConnections())
			}
		})
	}
}

// TestRefuseLargeForwardOpenWithAnotherStatusEndsTheConnect pins the other
// half of RefuseLargeForwardOpen's contract: armed with a status that is not
// about the connection size, it fails the connect on the Large Forward Open,
// and the standard one it would open is never sent. The second row puts
// extInvalidConnectionSize in the second additional status word, where it is
// a parameter, not the extended status, so it must not count as a size
// refusal either.
func TestRefuseLargeForwardOpenWithAnotherStatusEndsTheConnect(t *testing.T) {
	for _, tc := range []struct {
		name       string
		additional []uint16
	}{
		{"extended status 0x0100, connection in use", []uint16{extConnectionInUse}},
		{"extended status 0x0100 with a parameter word of 0x0109", []uint16{extConnectionInUse, extInvalidConnectionSize}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := faulteip.New(t)
			fault := srv.RefuseLargeForwardOpen(statusConnectionFailure, noRemainingPath, tc.additional...)
			client := newClient(t, srv)

			const want = "bad status on response status: Connection failure"
			err := client.Connect()
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("Connect error = %v, want one containing %q", err, want)
			}

			c := onlyConn(t, srv)
			if c.LargeForwardOpens() != 1 || c.ForwardOpens() != 0 || fault.Count() != 1 {
				t.Errorf("LargeForwardOpens = %d, ForwardOpens = %d, Count = %d, want 1, 0 and 1: "+
					"a refusal that is not about the size ends the connect",
					c.LargeForwardOpens(), c.ForwardOpens(), fault.Count())
			}
			if c.CIPConnections() != 0 {
				t.Errorf("CIPConnections = %d, want 0", c.CIPConnections())
			}
		})
	}
}

// TestFaultIsCountedBeforeTheClientSeesIt pins that a client that has read the
// fault's answer always finds it counted. Counting after the write passes most
// runs and fails some, so each case repeats. Under -race, as make test-eip
// runs it, an ordering bug fails within a few dozen runs. Each case makes the
// fault's answer the last thing the client reads: a refusal of a standard-only
// client, which sends no second Forward Open the server would read first, and
// a drop.
func TestFaultIsCountedBeforeTheClientSeesIt(t *testing.T) {
	const runs = 200
	// the race needs the server and the client on separate threads; on a
	// one-core runner GOMAXPROCS would be 1 and the test could not fail
	prev := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })

	t.Run("refusal", func(t *testing.T) {
		for i := range runs {
			srv := faulteip.New(t)
			refuse := srv.RefuseForwardOpen(statusConnectionFailure, noRemainingPath, extConnectionInUse)
			client := newClient(t, srv)
			// standard Forward Open only, so the refusal is the last reply
			client.ConnectionSize = 511

			if err := client.Connect(); err == nil {
				t.Fatalf("run %d: Connect succeeded against a refusal", i)
			}
			if refuse.Count() != 1 {
				t.Fatalf("run %d: the client read the refusal before it was counted", i)
			}

			client.DebugCloseConn()
			_ = srv.Close()
		}
	})

	t.Run("drop", func(t *testing.T) {
		for i := range runs {
			srv := faulteip.New(t)
			drop := srv.DropOnGetAttribute()
			client := newClient(t, srv)

			if err := client.Connect(); err != nil {
				t.Fatalf("run %d: Connect: %v", i, err)
			}
			if _, err := client.GetAttrSingle(1, 1, 1); err == nil {
				t.Fatalf("run %d: GetAttrSingle succeeded on a dropped connection", i)
			}
			if drop.Count() != 1 {
				t.Fatalf("run %d: the client saw the drop before it was counted", i)
			}

			_ = srv.Close()
		}
	})
}

// TestDisarmLeavesAnHonestServer pins that Disarm restores the honest server,
// keeps the count, and frees the slot.
func TestDisarmLeavesAnHonestServer(t *testing.T) {
	srv := faulteip.New(t)
	fault := srv.RefuseForwardOpen(statusConnectionFailure, noRemainingPath, extConnectionInUse)
	fault.Disarm()

	client := newClient(t, srv)
	if err := client.Connect(); err != nil {
		t.Fatalf("Connect after Disarm: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })

	if fault.Fired() {
		t.Error("a disarmed fault fired")
	}

	// the slot is free again
	again := srv.FailForwardOpenEncapsulation()
	again.Disarm()
}

// TestDisarmRemovesOnlyTheDisarmedFault pins Disarm's multi-fault path: a
// slot can hold two faults that answer different variants, and Disarm
// removes the fault it is called on, not whichever sits first in the slot.
// Every other Disarm test disarms a slot's only fault, which cannot tell
// the two apart.
func TestDisarmRemovesOnlyTheDisarmedFault(t *testing.T) {
	srv := faulteip.New(t)
	// the remaining path sizes differ, so the reply shows which fault answered
	const standardRemaining, largeRemaining byte = 1, 2
	standard := srv.RefuseForwardOpen(statusConnectionFailure, standardRemaining, extMiscellaneous)
	large := srv.RefuseLargeForwardOpen(statusConnectionFailure, largeRemaining, extInvalidConnectionSize, maxConnectionSize)

	large.Disarm()

	// the Large Forward Open falls through to the fault that answers every
	// variant, and carries that fault's words, not the disarmed one's
	conn, handle := dialSession(t, srv)
	want := triad{serial: 0x5B5B, vendor: 0x1111, originator: 0x5B5B5B5B}
	r := sendForwardOpen(t, conn, handle, serviceLargeFwdOpen, want)
	if r.generalStatus != statusConnectionFailure || !slices.Equal(r.additional, []uint16{extMiscellaneous}) ||
		r.remainingPath != standardRemaining || r.triad != want {
		t.Fatalf("after Disarm the Large Forward Open was answered with %+v; want the standard fault's refusal", r)
	}
	if large.Count() != 0 {
		t.Errorf("the disarmed fault answered: Count = %d, want 0", large.Count())
	}
	if standard.Count() != 1 {
		t.Errorf("the surviving fault's Count = %d, want 1", standard.Count())
	}

	// the surviving fault is disarmed by its own call, and the slot is then
	// free for an honest server
	standard.Disarm()
	client := newClient(t, srv)
	if err := client.Connect(); err != nil {
		t.Fatalf("Connect after both faults were disarmed: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect() })
}

// TestFaultsInDifferentSlotsArmTogether pins that the arming conflict scan
// looks only at the slot the fault answers: a RegisterSession fault and a
// Forward Open one answer different requests, so both arm on one server and
// each answers its own request. A scan that cannot tell the slots apart
// refuses the second arm, because both kinds answer every request in their
// slot, so the conflict rule calls them a clash.
func TestFaultsInDifferentSlotsArmTogether(t *testing.T) {
	tb := newFakeTB(t)
	srv := faulteip.New(tb)

	register := srv.RefuseRegisterSession()
	forward := srv.RefuseForwardOpen(statusConnectionFailure, customerRemainingPath, extMiscellaneous)
	if tb.fatal.Len() > 0 {
		t.Fatalf("arming faults in different slots failed the test; Fatalf got %q", tb.fatal.String())
	}

	// the RegisterSession fault answers in its own slot
	conn, err := dialRaw(srv)
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	send(t, conn, request{cmd: cmdRegister, body: []byte{1, 0, 0, 0}})
	reply, _, ok := readReply(conn, within)
	if !ok || reply.status != 0x69 {
		t.Fatalf("RegisterSession: ok = %v, status 0x%02X, want the armed 0x69", ok, reply.status)
	}
	if register.Count() != 1 {
		t.Errorf("the RegisterSession fault's Count = %d, want 1", register.Count())
	}

	// the Forward Open fault answers in its own slot. The RegisterSession
	// fault must be disarmed first, or no session can be registered at all;
	// disarming it must not touch the fault in the other slot.
	register.Disarm()
	foConn, handle := dialSession(t, srv)
	want := testTriad(serviceForwardOpen)
	r := sendForwardOpen(t, foConn, handle, serviceForwardOpen, want)
	if r.generalStatus != statusConnectionFailure || !slices.Equal(r.additional, []uint16{extMiscellaneous}) ||
		r.remainingPath != customerRemainingPath || r.triad != want {
		t.Fatalf("the Forward Open was not refused by the fault armed beside the RegisterSession one; reply %+v", r)
	}
	if forward.Count() != 1 {
		t.Errorf("the Forward Open fault's Count = %d, want 1", forward.Count())
	}
}

// TestDropIsNotAClientClose pins that a socket a drop fault closed is reported
// as dropped, never as closed by the client.
func TestDropIsNotAClientClose(t *testing.T) {
	srv := faulteip.New(t)
	drop := srv.DropOnGetAttribute()
	client := newClient(t, srv)

	if err := client.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if _, err := client.GetAttrSingle(1, 1, 1); err == nil {
		t.Fatal("GetAttrSingle succeeded on a dropped connection")
	}

	c := onlyConn(t, srv)
	if !c.Dropped() || drop.Count() != 1 {
		t.Fatalf("Dropped = %v, Count = %d, want true and 1", c.Dropped(), drop.Count())
	}
	if closedWithin(c.ClosedByClient(), openFor) {
		t.Fatal("the server's own drop was reported as a client close")
	}
	if len(srv.OpenConns()) != 0 {
		t.Errorf("OpenConns lists %d connections after the drop, want 0", len(srv.OpenConns()))
	}
}

// TestArmingAnArmedRequestFails pins that two faults with the same precedence
// cannot share a request.
func TestArmingAnArmedRequestFails(t *testing.T) {
	tb := newFakeTB(t)
	srv := faulteip.New(tb)

	first := srv.RefuseForwardOpen(statusConnectionFailure, noRemainingPath, extConnectionInUse)
	_ = srv.FailForwardOpenEncapsulation()
	if !strings.Contains(tb.fatal.String(), "already armed") {
		t.Fatalf("arming a second Forward Open fault did not fail the test; Fatalf got %q", tb.fatal.String())
	}

	// the first fault is still the armed one
	client := newClient(t, srv)
	err := client.Connect()
	if err == nil || !strings.Contains(err.Error(), "bad status on response") {
		t.Fatalf("Connect error = %v, want the first fault's rejection", err)
	}
	if first.Count() == 0 {
		t.Fatal("the first fault no longer fires")
	}
	client.DebugCloseConn()
}

// TestNeverAnswerRegisterSessionTimesOutBeforeASession pins the fault on the
// session layer: gologix times out on RegisterSession, so no session is
// registered and no Forward Open is sent, and the server does not close the
// socket.
func TestNeverAnswerRegisterSessionTimesOutBeforeASession(t *testing.T) {
	srv := faulteip.New(t)
	fault := srv.NeverAnswerRegisterSession()
	client := newClient(t, srv)

	err := client.Connect()
	if err == nil || !strings.Contains(err.Error(), "cannot get connect response") ||
		!strings.Contains(err.Error(), "i/o timeout") {
		t.Fatalf("Connect error = %v, want gologix's RegisterSession timeout", err)
	}

	c := onlyConn(t, srv)
	if fault.Count() != 1 {
		t.Errorf("Count = %d, want 1", fault.Count())
	}
	if c.Handle() != 0 || c.LargeForwardOpens() != 0 || c.ForwardOpens() != 0 {
		t.Errorf("Handle = %d, LargeForwardOpens = %d, ForwardOpens = %d, want 0 each",
			c.Handle(), c.LargeForwardOpens(), c.ForwardOpens())
	}
	if c.Dropped() || c.UnRegistered() {
		t.Fatal("the server closed the connection: the fault must keep it open")
	}

	client.DebugCloseConn()
	if !closedWithin(c.ClosedByClient(), within) {
		t.Fatal("the connection did not close when the client closed it")
	}
}

// TestEveryFaultHasARow pins step 4 of the package doc's "Adding a fault": a
// fault kind not listed with its self-test fails here.
func TestEveryFaultHasARow(t *testing.T) {
	covered := map[string]string{
		"RefuseLargeForwardOpen":     "TestRefuseLargeForwardOpenOpensTheStandardOne",
		"NeverAnswerRegisterSession": "TestNeverAnswerRegisterSessionTimesOutBeforeASession",
		"RefuseRegisterSession":      "TestRefuseRegisterSessionLeavesNoSession",
		"DropOnGetAttribute":         "TestDropIsNotAClientClose",
		"RefuseTagRead":              "TestRefuseTagReadSendsTheStatusItWasArmedWith",
		"PartialTagRead":             "TestPartialTagReadSendsTheStatusAndTheBytesThatFit",
		"RouteRefuseTagRead":         "TestRouteRefuseTagReadSendsTheUnconnectedSendReply",
	}
	for _, f := range forwardOpenFaults {
		covered[f.name] = "TestForwardOpenFaultsReachGologix/" + f.name
	}

	for _, name := range faulteip.FaultNames() {
		if covered[name] == "" {
			t.Errorf("fault %s has no self-test row", name)
		}
	}
	if len(covered) != len(faulteip.FaultNames()) {
		t.Errorf("%d rows for %d faults: a row names a fault that does not exist", len(covered), len(faulteip.FaultNames()))
	}
}

// TestRefuseRegisterSessionLeavesNoSession pins the fault on the session
// layer: the reply carries status 0x69 and no session handle, and a request
// the client sends after it, which by Vol. 2 §2-4.4.3 has no valid session
// handle to carry, is answered with 0x0064.
func TestRefuseRegisterSessionLeavesNoSession(t *testing.T) {
	srv := faulteip.New(t)
	fault := srv.RefuseRegisterSession()
	conn, err := dialRaw(srv)
	if err != nil {
		t.Fatalf("could not set the test up: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	send(t, conn, request{cmd: cmdRegister, body: []byte{1, 0, 0, 0}})
	reply, _, ok := readReply(conn, within)
	if !ok || reply.status != 0x69 || reply.handle != 0 {
		t.Fatalf("reply ok = %v, status 0x%02X, handle %d; want 0x69 and no handle", ok, reply.status, reply.handle)
	}
	if fault.Count() != 1 {
		t.Errorf("Count = %d, want 1", fault.Count())
	}

	send(t, conn, request{cmd: cmdSendRRData, handle: 0, body: make([]byte, 20)})
	reply, _, ok = readReply(conn, within)
	if !ok || reply.status != 0x0064 {
		t.Fatalf("request after the refusal: ok = %v, status 0x%04X, want 0x0064", ok, reply.status)
	}
}
