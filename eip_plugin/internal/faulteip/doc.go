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
// Its control is gologix's own server, which answers every request a working
// PLC would and cannot be made to refuse a Forward Open or drop a connection.
// A test that fails here and passes against the control points at our client;
// one that fails against both points at this package. The control comes from
// the same project as the gologix client, so a protocol misreading the two
// share passes both. ENG-8441 tracks a control built on another stack.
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
// old and new, until it is disarmed. A fault that never answers holds up only
// the connection it swallowed a request on.
//
// # Adding a fault
//
//  1. Add a faultKind and its row in kinds (fault.go): its name, the request
//     slot it answers, and for a Forward Open fault the variants it answers.
//     A request type no fault answers yet needs a new slot, and its handler
//     in wire.go must look the slot up.
//  2. Add the arm method beside the others, documenting what the client sees
//     and what becomes of the socket.
//  3. Add the fault's case to the handler. The firing is counted with
//     tookEffect before anything is written or the socket closed: once
//     before the switch in answerForwardOpen for a Forward Open fault, in
//     the handler for a fault in another slot.
//  4. Add a self-test row (fault_test.go) that proves the fault reaches a real
//     gologix client as the error it is meant to be and leaves the socket the
//     way its doc says, and check that the row goes red when the case answers
//     honestly instead. TestEveryFaultHasARow fails until the fault is
//     listed there.
//
// # Example
//
// A PLC that refuses every connection. The client's Connect fails, and the
// connection it opened must not stay open on the PLC:
//
//	srv := faulteip.New(GinkgoT()) // Close and the Err check are registered with Cleanup
//	refuse := srv.RefuseForwardOpen()
//
//	client := newClient(srv.Host(), srv.Port())
//	Expect(client.Connect()).To(MatchError(ContainSubstring("bad status on response")))
//
//	conn := srv.Conns()[0]
//	Expect(refuse.Fired()).To(BeTrue(), "the refusal never reached the client")
//	Eventually(conn.ClosedByClient()).Should(BeClosed())
//
// # Conformance units
//
// The specification is The CIP Networks Library, Volume 2: EtherNet/IP
// Adaptation of CIP, Edition 1.4 (2007). Each unit below is one clause,
// quoted, with the test that checks it, in the manner of OPC UA's
// conformance units. Units marked T bind the target and are checked on this
// server by conformance_test.go. Units marked O bind the originator and are
// checked on the ethernetip input by eip_plugin/connect_cleanup_test.go.
// Units marked T+O bind both ends; each says what checks the originator's
// side, or why nothing does. Passing them does not certify anything; that is
// ODVA's conformance test. Volume 1 (CIP Common), which defines Forward Open,
// Forward Close and the CIP status codes, was not read.
//
//   - EIP-SES-01, T, §2-3.4 and §2-5.2: "The Session Handle shall be
//     generated by the target"; "The target shall assign a new (unique)
//     Session ID". TestSpec_2_5_2_SessionHandlesAreUnique.
//   - EIP-SES-02, O, Table 2-4.7: a RegisterSession request's Session handle
//     is 0. "registers every session with session handle 0, on a reconnect
//     too". gologix keeps the old handle; gologixClient clears it.
//   - EIP-SES-03, O, §2-3.4: "The originator shall insert it in all
//     subsequent encapsulated packets". "sends Status 0, Options 0 and its
//     session handle in every request".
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
//   - EIP-SES-06, O, §2-4.4.3: the reply's Session Handle "shall be valid
//     only if the Status field is zero (0)". The clause describes the field,
//     and we read this as binding the originator not to use the handle
//     otherwise. gologix does, since it ignores the status; the known-bug row
//     "closes the connection when the PLC refuses the session" pins it and
//     the cleanup that still follows.
//   - EIP-SES-07, O, Table 2-4.7: "Requested protocol version shall be set to
//     1. Session options shall be set to 0". Checked by the originator spec
//     "sends Status 0, Options 0 and its session handle in every request",
//     on [Conn.RegisterOptionFlags].
//   - EIP-END-01, O, §2-5.3: "Sessions shall be terminated in either of two
//     ways: The originator or target shall close the underlying TCP
//     connection. [...]" NOTE: "The second method [UnRegisterSession] is
//     preferred". The input takes the first way; every refused-connect row
//     in which the PLC keeps the socket checks that close before teardown.
//   - EIP-END-02, T, §2-4.5: "The receiver shall initiate a close of the
//     underlying TCP/IP connection when it receives this command. [...] There
//     shall be no reply to this command." TestSpec_2_4_5_UnRegisterSessionClosesTheConnection.
//   - EIP-END-03, O, §2-5.3: "The corresponding target or originator shall
//     detect the loss of the TCP connection, and shall close its side of the
//     connection". The kernel witness, expectClientSockets, after the drop
//     rows: the "socket dropped on Forward Open" table row and "fails that
//     connect and connects on the next attempt without the queries".
//   - EIP-CNX-01, T+O, §3-3.3: "Targets and originators shall close any CIP
//     transport class 2 or 3 connections when the corresponding originating
//     TCP connection is closed." TestSpec_3_3_3_TCPCloseClosesClass3Connections;
//     [Conn.CIPConnections] follows it. On the originator, the
//     device-properties drop spec opens a new CIP connection on reconnect.
//     The server does not check that a connected request's id belongs to the
//     TCP connection it arrives on.
//   - EIP-CNX-02, T, Table 3-3.2 and §3-3.7.1.1: in a point-to-point
//     connection the originator chooses the T->O network connection id and
//     the target the O->T id; "The Network Connection ID shall not be reused
//     until the connection has been closed or has timed out." The server
//     echoes the T->O id, addresses connected replies with it, and never
//     reuses an O->T id. TestSpec_3_3_7_1_1_ConnectionIDs.
//   - EIP-HDR-01, T+O, §2-3.2: "A device shall accept commands that it does
//     not support without breaking the session or underlying TCP
//     connection." TestSpec_2_3_2_UnsupportedCommandGetsStatus0x0001; not
//     checked on the originator, see the gologix gaps below.
//   - EIP-HDR-02, T, §2-3.5: "If the receiver receives a request with a
//     non-zero Status field, the request shall be ignored and no reply shall
//     be generated." TestSpec_2_3_5_RequestWithNonZeroStatusIsIgnored.
//   - EIP-HDR-03, T, §2-3.7: "The receiver shall discard encapsulated packets
//     with a non-zero option field." TestSpec_2_3_7_RequestWithNonZeroOptionsIsDiscarded.
//   - EIP-HDR-04, T, §2-3.6: "The receiver shall return this value without
//     modification in its reply." TestSpec_2_3_6_SenderContextIsReturned.
//   - EIP-HDR-05, O, §2-3.5 and §2-3.7: "In all requests issued by the
//     sender, the Status field shall contain zero"; "The sender of an
//     encapsulated packet shall set the options field to zero." "sends
//     Status 0, Options 0 and its session handle in every request".
//   - EIP-HDR-06, T+O, §2-4.1: "Either an originator or a target may send a
//     NOP command. No reply shall be generated by this command."
//     TestSpec_2_4_1_NOPIsNotAnswered; not checked on the originator, see the
//     gologix gaps below.
//
// Known gaps in gologix, not worked around and not pinned by a row: it does
// not use the sender context for "unconnected request/reply matching"
// (§2-6.3.1), does not check the Options field of a reply (§2-3.7), and
// ignores the encapsulation status of a SendUnitData reply. It takes the next
// frame as the reply, so a NOP or other unrequested frame from the target
// puts every later reply one request behind. ENG-8436 and ENG-8438 track
// these gaps.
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
// client under test sends them. Its CIP replies, the Forward Open and
// Forward Close payloads and the CIP status values, are shaped from gologix's
// source, because Volume 1 was not read, so a test that passes here says
// nothing about CIP conformance. The originator's T->O connection id is read
// from the Forward Open request in the layout gologix sends. Without a fault,
// the server opens every CIP connection and answers every connected request
// with CIP status 0x08 ("service not supported"), so the client gets an
// answer instead of waiting out its socket timeout. It has no tags and is not
// a PLC simulator.
package faulteip
