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

// Package faulteip runs a minimal EtherNet/IP target on a real loopback TCP
// socket that can be told to misbehave, so a test can watch what a client does
// with its socket when the PLC does the wrong thing.
//
// It injects the faults gologix's own server cannot: that server answers
// every request a working PLC would, cannot be made to refuse a Forward Open
// or drop a connection, and answers a request for a tag it does not have by
// dropping the TCP connection instead of returning a CIP status, so the
// refusal path cannot be exercised against it at all. This server serves
// unconnected Read Tag and Get Attribute Single from a tag table — a read
// of a path the table does not hold is answered with a CIP status, never by
// dropping the connection — and [Server.RefuseTagRead] refuses a single tag
// with the status the test armed, while [Server.PartialTagRead] answers a
// Read Tag with status 0x06 and the bytes of the tag's value that fit, as a
// controller does when the value does not fit into the reply.
//
// A test builds a server with [New], arms one fault, runs its client against
// [Server.Host] and [Server.Port], and asserts what the client did and that
// the fault fired. A fault that failed to inject looks exactly like a fault
// the client handled, so the second assertion is required. [Fault.Count]
// counts a firing before the client can see it, so a test may check it as
// soon as the client call returns.
//
// # Connections, sessions and CIP connections
//
// EtherNet/IP layers an encapsulation session on a TCP connection, and CIP
// connections on the session. A leak on one layer is not a leak on another,
// so a [Conn], one TCP connection the client opened, reports each on its own:
// whether the socket is open, which session handle was registered on it, and
// how many CIP connections Forward Open opened and Forward Close closed.
//
// The server closes a socket only in [Server.Close], on UnRegisterSession and
// in a drop fault, which [Conn.Dropped] reports. So a connection whose
// [Conn.ClosedByClient] channel is closed was closed by the client. The
// cleanup [New] registers fails the test if [Server.Err] is not nil.
//
// [Server.ClientSockets] is a second witness, independent of the server: the
// kernel's count of client sockets connected to the server. It also sees the
// client's end of a socket the server dropped, as long as the kernel lists it.
//
// # One goroutine per connection
//
// The server accepts every connection and serves each on its own goroutine.
// An armed fault is server-wide: it answers its request on every connection,
// old and new, until it is disarmed. A request the server cannot parse gets
// no answer at all, armed fault or not; it is reported through [Server.Err].
// Two faults may answer one request type when they
// never answer the same request: a fault that names its variants,
// such as RefuseLargeForwardOpen, answers them before a fault that answers
// every request in the slot, so the two can be armed together and each
// answers its own variants. A tag fault, such as RefuseTagRead, answers only
// the tag it was armed on, so one can be armed on every tag of the table at
// once. A fault that never answers holds up only the connection it swallowed
// a request on.
//
// # Adding a fault
//
//  1. Add a faultKind and its row in kinds (fault.go): its name, the request
//     slot it answers, and for a Forward Open fault the variants it answers.
//     A request type no fault answers yet needs a new slot, and its handler
//     in wire.go must look the slot up.
//  2. Add the arm method beside the others, documenting what the client sees
//     and what becomes of the socket. The method takes its parameters
//     positionally, never in a struct, and guards at arm time any parameter
//     the reply could not carry: a refusal armed with general status 0x00
//     accepts the request while the package's own evidence counts it as
//     fired, and one armed with more than 255 additional status words
//     overflows the reply's one-byte count of them, so a client reading that
//     count misparses the reply.
//  3. Add the fault's case to the handler. The firing is counted with
//     tookEffect before anything is written or the socket closed: once
//     before the switch in answerForwardOpen for a Forward Open fault, in
//     the handler for a fault in another slot.
//  4. Add a self-test row (fault_test.go) that proves the fault reaches a real
//     gologix client as the error it is meant to be and leaves the socket the
//     way its doc says, and check that the row goes red when the case answers
//     honestly instead. A fault no client can send — a read over an
//     Unconnected Send, which the gologix client has no send path for — is
//     proven on a raw socket instead, as unconnected_test.go proves
//     RefuseTagRead.
//     TestEveryFaultHasARow fails until the fault is listed there.
//
// # Example
//
// A PLC that refuses every connection. The client's Connect fails, and the
// connection it opened must not stay open on the PLC. A bare gologix client
// fails this test, because its Connect leaves the socket open:
//
//	func TestRefusedConnectClosesTheSocket(t *testing.T) {
//		srv := faulteip.New(t) // registers Close and the Err check with t.Cleanup
//		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
//
//		path, err := gologix.ParsePath("1,0")
//		if err != nil {
//			t.Fatalf("could not set the test up: %v", err)
//		}
//		client := gologix.NewClient(srv.Host())
//		client.Controller = gologix.Controller{IpAddress: srv.Host(), Port: srv.Port(), Path: path}
//
//		if err := client.Connect(); err == nil {
//			t.Fatal("Connect succeeded against a PLC that refuses every connection")
//		}
//		if !refuse.Fired() {
//			t.Fatal("the refusal never reached the client")
//		}
//		select {
//		case <-srv.Conns()[0].ClosedByClient():
//		case <-time.After(2 * time.Second):
//			t.Fatal("the client left its connection open on the PLC")
//		}
//	}
//
// # Conformance units
//
// The specification is The CIP Networks Library. The encapsulation units
// below are Volume 2: EtherNet/IP Adaptation of CIP, Edition 1.4 (2007); the
// unconnected ones are Volume 1 (CIP Common), Edition 3.3, Tables 2-4.1 and
// 3-5.22. Each unit below is one clause, quoted, with the test that checks
// it, in the manner of OPC UA's conformance units. Units marked T bind the
// target and are checked on this server by conformance_test.go and
// unconnected_test.go.
// This package checks only the target's side of each clause. Passing them
// does not certify anything; that is ODVA's conformance test. The rest of
// Volume 1, which defines Forward Open, Forward Close and the CIP status
// codes, was not read; the shapes this server sends there are the ones
// gologix v0.35.1-beta sends and checks.
//
//   - EIP-SES-01, T, §2-3.4 and §2-5.2: "The Session Handle shall be
//     generated by the target"; "The target shall assign a new (unique)
//     Session ID". TestSpec_2_5_2_SessionHandlesAreUnique.
//   - EIP-SES-04, T, §2-3.4 and §2-4.8: a request without the session handle
//     is not served. Table 2-3.3 defines "0x0064 An originator used an
//     invalid session handle" but no clause makes a target send it; the
//     server answers a SendRRData with it, and a SendUnitData, of which
//     §2-4.8 says "A reply shall not be returned", not at all.
//     TestSpec_2_3_4_RequestWithoutTheSessionHandleIsRefused.
//   - EIP-SES-05, T, §2-4.4.3: "The Protocol Version field shall equal the
//     requested version if the originator was successfully registered. If
//     the target does not support the requested version of the protocol,
//     the session shall not be created; the Status field shall be set to
//     unsupported encapsulation protocol 0x69"; of the reply's options,
//     "This value shall be zero". TestSpec_2_4_4_3_RegisterSessionReply,
//     TestSpec_2_4_4_3_RegisterSessionReplyOptionsAreZero.
//   - EIP-END-02, T, §2-4.5: "The receiver shall initiate a close of the
//     underlying TCP/IP connection when it receives this command. [...] There
//     shall be no reply to this command." TestSpec_2_4_5_UnRegisterSessionClosesTheConnection.
//   - EIP-CNX-01, T, §3-3.3: "Targets and originators shall close any CIP
//     transport class 2 or 3 connections when the corresponding originating
//     TCP connection is closed." TestSpec_3_3_3_TCPCloseClosesClass3Connections;
//     [Conn.CIPConnections] follows it. The server does not check that a
//     connected request's id belongs to the TCP connection it arrives on.
//   - EIP-CNX-02, T, Table 3-3.2 and §3-3.7.1.1: in a point-to-point
//     connection the originator chooses the T->O network connection id and
//     the target the O->T id; "The Network Connection ID shall not be reused
//     until the connection has been closed or has timed out." The server
//     echoes the T->O id, addresses connected replies with it, and never
//     reuses an O->T id. TestSpec_3_3_7_1_1_ConnectionIDs.
//   - EIP-HDR-01, T, §2-3.2: "A device shall accept commands that it does
//     not support without breaking the session or underlying TCP
//     connection." TestSpec_2_3_2_UnsupportedCommandGetsStatus0x0001.
//   - EIP-HDR-02, T, §2-3.5: "If the receiver receives a request with a
//     non-zero Status field, the request shall be ignored and no reply shall
//     be generated." TestSpec_2_3_5_RequestWithNonZeroStatusIsIgnored.
//   - EIP-HDR-03, T, §2-3.7: "The receiver shall discard encapsulated packets
//     with a non-zero option field." TestSpec_2_3_7_RequestWithNonZeroOptionsIsDiscarded.
//   - EIP-HDR-04, T, §2-3.6: "The receiver shall return this value without
//     modification in its reply." TestSpec_2_3_6_SenderContextIsReturned.
//   - EIP-HDR-06, T, §2-4.1: "Either an originator or a target may send a
//     NOP command. No reply shall be generated by this command."
//     TestSpec_2_4_1_NOPIsNotAnswered.
//   - CIP-REQ-01, T, Vol. 1 Table 2-4.1: a CIP request carries its service,
//     its request path size in words, its request path and its service data;
//     the test frames its request path to the Connection Manager, which the
//     parse consumes without checking whom it addresses, and the embedded
//     read is framed the same way around its path to the tag.
//     TestSpec_1_2_4_1_AnUnconnectedReadIsServed.
//   - CIP-UCS-01, T, Vol. 1 Table 3-5.22: an Unconnected Send carries the
//     tick fields, the embedded size, the embedded request, the pad of an odd
//     one — so the route path size is not read one byte late — then the route
//     path size, the Reserved byte that follows it — the table's row, verbatim:
//     "Reserved byte. Shall be set to zero (0)." — and the route path behind
//     them; every field is checked against the length it announces.
//     TestSpec_1_3_5_22_AnOddEmbeddedRequestIsPadded,
//     TestSpec_1_3_5_22_TheReservedByteIsCarriedAndConsumed,
//     TestATruncatedUnconnectedSendIsReported,
//     TestEveryUnconnectedSendFieldIsCheckedAgainstTheLengthItAnnounces.
//
// A leaked session costs the PLC a TCP connection. Volume 2 defines no
// inactivity timeout (§3-2.3 NOTE: "This standard defines no requirements
// for management of the TCP connection, such as inactivity timeouts") and
// requires a target to "accept at least 2 TCP connections" (§2-2), so a
// target built to that minimum has no connection left after two leaked
// sessions.
//
// The public ODVA publication PUB00213 (Quick Start for Vendors) describes
// the same layering: a TCP connection, then an encapsulation session, then
// the CIP connection. PUB00095 v9 (Interoperability Test Procedures) checks
// an explicit message client (section 11) for steady messaging only.
//
// # What it is not
//
// It implements what the faults need. Its encapsulation layer follows the
// target units above, except that it answers ListServices and ListIdentity,
// which Table 2-3.2 does not mark optional, as unsupported commands: no
// client under test sends them. Its unconnected reads follow Volume 1 Tables
// 2-4.1 and 3-5.22, and the Read Tag reply is pinned byte for byte to the
// shape those tables give, CC 00 00 00 C4 00 39 30 00 00 for a DINT 12345,
// and not to what any client of ours parses. Those ten bytes are not a
// measurement of a controller: they were read off an exchange with gologix's
// own test server, so they are a cross-check against a second implementation
// of the same table and nothing stronger; that reply's authority is Volume 1.
// Until the input has read a DINT from the controller at the site, no byte
// string in this package has been seen on a real wire.
//
// Its other CIP replies — the Forward Open and Forward Close payloads and
// the CIP status values — are shaped from gologix's source, because the
// rest of Volume 1 was not read, so a test that passes here says nothing
// about CIP conformance. The originator's T->O connection
// id is read from the Forward Open request in the layout gologix sends.
// Without a fault, the server opens every CIP connection and answers every
// connected request with CIP status 0x08 ("service not supported"), so the
// client gets an answer instead of waiting out its socket timeout. It serves
// only the tags a test put in, of only the two read services the shipping
// transport sends, and is not a PLC simulator.
package faulteip
