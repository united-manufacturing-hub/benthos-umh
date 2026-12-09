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

package eip_plugin_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs check that the ethernetip input leaves nothing open on a PLC
// that refuses its connection, on each layer faulteip reports: the TCP
// connection, the session on it, and the CIP connections Forward Open opens.
//
// They assert the TCP close. Volume 2, Edition 1.4, §2-5.3, p. 2-20, makes it
// a valid end of the session: "Sessions shall be terminated in either of two
// ways: The originator or target shall close the underlying TCP connection.
// [...]"; and of its class 3 connections, §3-3.3, p. 3-6: "Targets and originators
// shall close any CIP transport class 2 or 3 connections when the
// corresponding originating TCP connection is closed." gologix never sends
// the UnRegisterSession the NOTE prefers. Closing a failed connect before the
// next attempt is our contract, not a clause.
//
// # Conformance units
//
// The specification is The CIP Networks Library, Volume 2: EtherNet/IP
// Adaptation of CIP, Edition 1.4 (2007). Each unit below is one clause,
// quoted, with the spec in this file that checks it. Units marked O bind the
// originator. Units marked T+O bind both ends; below is their originator's
// side, or why nothing checks it. The units marked T, and the target's side
// of the T+O units (marked T there), are in faulteip's package doc.
//
//   - EIP-SES-02, O, Table 2-4.7: a RegisterSession request's Session handle
//     is 0. "registers every session with session handle 0, on a reconnect
//     too". gologix keeps the old handle; gologixClient clears it.
//   - EIP-SES-03, O, §2-3.4: "The originator shall insert it in all
//     subsequent encapsulated packets". "sends Status 0, Options 0 and its
//     session handle in every request".
//   - EIP-SES-06, O, §2-4.4.3: the reply's Session Handle "shall be valid
//     only if the Status field is zero (0)". The clause describes the field,
//     and we read this as binding the originator not to use the handle
//     otherwise. gologix does, since it ignores the status; the known-bug row
//     "closes the connection when the PLC refuses the session" pins it and
//     the cleanup that still follows.
//   - EIP-SES-07, O, Table 2-4.7: "Requested protocol version shall be set to
//     1. Session options shall be set to 0". Checked by the originator spec
//     "sends Status 0, Options 0 and its session handle in every request",
//     on [faulteip.Conn.RegisterOptionFlags].
//   - EIP-END-01, O, §2-5.3: "Sessions shall be terminated in either of two
//     ways: The originator or target shall close the underlying TCP
//     connection. [...]" NOTE: "The second method [UnRegisterSession] is
//     preferred". The input takes the first way; every refused-connect row
//     in which the PLC keeps the socket checks that close before teardown.
//   - EIP-END-03, O, §2-5.3: "The corresponding target or originator shall
//     detect the loss of the TCP connection, and shall close its side of the
//     connection". The kernel witness, through expectReleased, after the
//     drop rows: the "socket dropped on Forward Open" table row and "fails that
//     connect and connects on the next attempt without the queries".
//   - EIP-CNX-01, T+O, §3-3.3: "Targets and originators shall close any CIP
//     transport class 2 or 3 connections when the corresponding originating
//     TCP connection is closed." On the originator, the device-properties
//     drop spec opens a new CIP connection on reconnect. The server does not
//     check that a connected request's id belongs to the TCP connection it
//     arrives on.
//   - EIP-HDR-01, T+O, §2-3.2: "A device shall accept commands that it does
//     not support without breaking the session or underlying TCP
//     connection." Not checked on the originator, see the gologix gaps
//     below.
//   - EIP-HDR-05, O, §2-3.5 and §2-3.7: "In all requests issued by the
//     sender, the Status field shall contain zero"; "The sender of an
//     encapsulated packet shall set the options field to zero." "sends
//     Status 0, Options 0 and its session handle in every request".
//   - EIP-HDR-06, T+O, §2-4.1: "Either an originator or a target may send a
//     NOP command. No reply shall be generated by this command." Not checked
//     on the originator, see the gologix gaps below.
//
// Known gaps in gologix, not worked around and not pinned by a row: it does
// not use the sender context for "unconnected request/reply matching"
// (§2-6.3.1), does not check the Options field of a reply (§2-3.7), and
// ignores the encapsulation status of a SendUnitData reply. It takes the next
// frame as the reply, so a NOP or other unrequested frame from the target
// puts every later reply one request behind. ENG-8436 and ENG-8438 track
// these gaps.
//
// The fault server and the kernel's socket table witness each close, both
// asked at once by faulteip's Released. A failure message ending in "so this spec proved nothing" means the
// fault was not injected.

// closeWithin bounds how long the server may take to see a close the client
// already made. A loopback FIN arrives in microseconds; the rest is slack for
// a loaded CI runner under -race.
const closeWithin = 2 * time.Second

// stayOpenFor is how long a socket that should stay open is watched. It is an
// absence window, so it proves nothing on its own; the specs that use it close
// the socket afterwards and see that close, which proves it was open.
const stayOpenFor = 300 * time.Millisecond

// socketTimeout is the input's socket timeout in these specs, short so a PLC
// that never answers costs little.
const socketTimeout = 200 * time.Millisecond

// attempts is how many refused connects each row makes before the PLC
// accepts. More than one, because gologix overwrites its socket reference on
// each attempt: a check of the last socket alone would miss the earlier ones.
const attempts = 3

// refusal is one way a PLC refuses a connection, and the error gologix reports
// for it. The error is asserted, so a connect that failed for another reason,
// such as a reply gologix could not parse, does not count.
type refusal struct {
	arm func(*faulteip.Server) *faulteip.Fault
	err string
	// dropped is set when the PLC closes the socket itself, so the server
	// cannot witness the client's close and sees no standard Forward Open
	// after the Large one
	dropped bool
	// beforeSession is set when the connect fails on RegisterSession, so
	// no session is registered and no Forward Open sent
	beforeSession bool
}

var (
	cipRefusal = refusal{
		// general status 0x01 "connection failure", extended status 0x0100
		// "connection in use or duplicate Forward Open" (CIP Vol. 1 Table 3-5.29)
		arm: func(s *faulteip.Server) *faulteip.Fault { return s.RefuseForwardOpen(0x01, 0, 0x0100) },
		err: "bad status on response status: Connection failure",
	}
	encapsulationError = refusal{
		arm: (*faulteip.Server).FailForwardOpenEncapsulation,
		err: "forward open failed. status: 3",
	}
	truncatedReply = refusal{
		arm: (*faulteip.Server).TruncateForwardOpenReply,
		err: "error deserializing forward open response content",
	}
	noReply = refusal{
		arm: (*faulteip.Server).NeverAnswerForwardOpen,
		err: "i/o timeout",
	}
	droppedOnForwardOpen = refusal{
		arm: (*faulteip.Server).DropOnForwardOpen,
		// gologix wraps both EOF and, on macOS sometimes, a connection
		// reset in this text
		err:     "problem reading header from socket",
		dropped: true,
	}
	noSession = refusal{
		arm:           (*faulteip.Server).NeverAnswerRegisterSession,
		err:           "cannot get connect response",
		beforeSession: true,
	}
)

// forwardOpens returns how many Large and standard Forward Opens a refused connect
// sends. gologix tries a Large Forward Open first and falls back to a standard
// one on the same socket, and the fallback lowers the client's connection
// size for good, so later attempts on the same client send only the standard
// one. A socket the PLC dropped carries no standard one after the Large one.
func (r refusal) forwardOpens(attempt int) (int, int) {
	if r.beforeSession {
		return 0, 0
	}
	if attempt > 1 {
		return 0, 1
	}
	if r.dropped {
		return 1, 0
	}

	return 1, 1
}

// fires is how many times the refusal's fault fires in one attempt: once per
// Forward Open, or once on RegisterSession.
func (r refusal) fires(attempt int) int {
	if r.beforeSession {
		return 1
	}
	large, standard := r.forwardOpens(attempt)

	return large + standard
}

func controllerAt(host string, port uint) *gologix.Controller {
	path, err := gologix.ParsePath("1,0")
	Expect(err).NotTo(HaveOccurred())

	return &gologix.Controller{IpAddress: host, Port: port, Path: path}
}

func inputFor(controller *gologix.Controller) *EIPInput {
	input := &EIPInput{
		Controller: controller,
		PollRate:   time.Second,
		Log:        service.MockResources().Logger(),
	}
	input.SetSocketTimeout(socketTimeout)

	return input
}

func inputAt(srv *faulteip.Server) *EIPInput {
	return inputFor(controllerAt(srv.Host(), srv.Port()))
}

// lastConn is the connection the latest connect opened, after checking that
// every connect so far opened exactly one connection.
func lastConn(srv *faulteip.Server, connects int) *faulteip.Conn {
	GinkgoHelper()

	conns := srv.Conns()
	Expect(conns).To(HaveLen(connects), "each connect should open exactly one TCP connection")

	return conns[connects-1]
}

// newestConn is lastConn, after also checking that the server registered a
// session on it.
func newestConn(srv *faulteip.Server, connects int) *faulteip.Conn {
	GinkgoHelper()

	c := lastConn(srv, connects)
	Expect(c.Handle()).NotTo(BeZero(), "the server never registered the session, so this spec proved nothing")

	return c
}

// expectClientSockets asserts the kernel's count of client sockets still
// pointing at srv. Off Linux the kernel witness is unavailable; the spec
// records that in its report and relies on the server's own witness.
func expectClientSockets(srv *faulteip.Server, want int, why string) {
	GinkgoHelper()

	_, err := srv.ClientSockets()
	if errors.Is(err, faulteip.ErrNoKernelWitness) {
		AddReportEntry("kernel witness", "unavailable: "+err.Error()+"; only the server witnessed: "+why)
		return
	}
	Expect(err).NotTo(HaveOccurred(), "could not set the test up: the kernel witness failed")

	Eventually(func() (int, error) { return srv.ClientSockets() }).WithTimeout(closeWithin).
		Should(Equal(want), "the kernel: %s", why)
}

// connTimes is when sampleConns first saw a connection and its drop.
type connTimes struct {
	opened, dropped time.Time
}

// sampleConns watches srv's connections for d and returns, oldest first,
// when it first saw each one and its drop. The times are late by up to the
// sampling interval of 5 ms.
func sampleConns(srv *faulteip.Server, d time.Duration) []connTimes {
	var seen []connTimes
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		now := time.Now()
		for i, c := range srv.Conns() {
			if i == len(seen) {
				seen = append(seen, connTimes{opened: now})
			}
			if c.Dropped() && seen[i].dropped.IsZero() {
				seen[i].dropped = now
			}
		}
	}

	return seen
}

// runStream runs stream until the returned stop is called, which stops it
// and waits for Run to return. A spec calls stop before its last assertions;
// the cleanup calls it too, for a spec that failed earlier. Canceling Run's
// context alone returns from Run but leaves the stream, and so the input,
// running.
func runStream(ctx context.Context, stream *service.Stream) func() {
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- stream.Run(runCtx) }()

	stop := sync.OnceFunc(func() {
		Expect(stream.StopWithin(5 * time.Second)).To(Succeed())
		cancel()
		Eventually(done).WithTimeout(5*time.Second).Should(Receive(), "the stream did not stop")
	})
	DeferCleanup(stop)

	return stop
}

// expectReleased asserts that the input closed every connection it opened to
// srv, as the server and, on Linux, the kernel see it. Off Linux, Released
// cannot confirm a connection the server closed itself; as in
// expectClientSockets, the spec records that in its report and relies on the
// server's witness that no connection is open.
func expectReleased(srv *faulteip.Server, why string) {
	GinkgoHelper()

	Eventually(func() error {
		// Released returns ErrNoKernelWitness only once no connection is open
		err := srv.Released()
		if errors.Is(err, faulteip.ErrNoKernelWitness) {
			return nil
		}
		return err
	}).WithTimeout(closeWithin).Should(Succeed(), why)

	err := srv.Released()
	if errors.Is(err, faulteip.ErrNoKernelWitness) {
		AddReportEntry("kernel witness", "unavailable: "+err.Error()+"; only the server witnessed: "+why)
	}
}

var _ = Describe("ethernetip input against a PLC that refuses every connection", func() {
	// Each refused attempt is checked on every layer, by both witnesses,
	// before the next one. Then the PLC accepts, and the input must connect
	// normally.
	DescribeTable("leaves nothing open after each refused connect, and connects once the PLC accepts",
		func(ctx SpecContext, r refusal) {
			srv := faulteip.New(GinkgoT())
			fault := r.arm(srv)
			input := inputAt(srv)

			fired := 0
			for attempt := 1; attempt <= attempts; attempt++ {
				Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(r.err)), "attempt %d", attempt)

				c := lastConn(srv, attempt)
				if r.beforeSession {
					Expect(c.Handle()).To(BeZero(), "attempt %d: a session was registered", attempt)
				} else {
					Expect(c.Handle()).NotTo(BeZero(),
						"attempt %d: the server never registered the session, so this spec proved nothing", attempt)
				}
				large, standard := r.forwardOpens(attempt)
				Expect(c.LargeForwardOpens()).To(Equal(large), "attempt %d: Large Forward Opens", attempt)
				Expect(c.ForwardOpens()).To(Equal(standard), "attempt %d: standard Forward Opens", attempt)
				fired += r.fires(attempt)
				Expect(fault.Count()).To(Equal(fired),
					"attempt %d: the fault did not answer every request it should, so this spec proved nothing", attempt)
				Expect(c.CIPConnections()).To(BeZero(), "attempt %d: a refused connect opened a CIP connection", attempt)

				if r.dropped {
					Expect(c.Dropped()).To(BeTrue(), "attempt %d: the PLC never dropped the socket, so this spec proved nothing", attempt)
				} else {
					Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed(),
						"attempt %d left its session open on the PLC", attempt)
				}
				expectReleased(srv, fmt.Sprintf("attempt %d left its connection open on the PLC", attempt))
			}

			fault.Disarm()
			Expect(input.Connect(ctx)).To(Succeed(), "the input did not connect once the PLC accepted")
			Expect(input.CIP.Connected()).To(BeTrue())
			c := newestConn(srv, attempts+1)
			Expect(c.CIPConnections()).To(Equal(1))
			Consistently(c.ClosedByClient()).WithTimeout(stayOpenFor).ShouldNot(BeClosed(),
				"the cleanup closed a connection that worked")
			expectClientSockets(srv, 1, "the working connection is not the only socket")

			Expect(input.Close(ctx)).To(Succeed())
			Expect(c.ForwardCloses()).To(Equal(1), "Close sent no Forward Close")
			Expect(c.CIPConnections()).To(BeZero())
			Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
			expectReleased(srv, "Close left a socket open")
			// the input holds the socket; an unreachable socket would be closed
			// by its finalizer when the GC runs, and pass these checks by luck
			runtime.KeepAlive(input)
		},
		Entry("CIP status 0x01 on Forward Open", cipRefusal),
		Entry("encapsulation error on Forward Open", encapsulationError),
		Entry("Forward Open reply cut short", truncatedReply),
		Entry("no answer to Forward Open", noReply),
		// The PLC closes the socket, so the server cannot see the client's
		// close and its CIPConnections is zero by the drop alone; the kernel
		// witness checks the client's end. The row guards the cleanup on a
		// dead socket and the reconnect after it.
		Entry("socket dropped on Forward Open", droppedOnForwardOpen),
		Entry("no answer to RegisterSession", noSession),
	)

	// Close after a failed connect must leave nothing behind either. This
	// differs from the rows above in that no later Connect runs, so cleanup
	// that waited for the next attempt would fail here.
	It("leaves nothing open when the input is closed after a failed connect", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		fault := cipRefusal.arm(srv)
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(cipRefusal.err)))
		Expect(input.Close(ctx)).To(Succeed())

		c := newestConn(srv, 1)
		Expect(fault.Count()).To(Equal(2), "the fault did not answer both Forward Opens, so this spec proved nothing")
		Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed(),
			"Close after a failed connect left the session open on the PLC")
		expectReleased(srv, "Close after a failed connect left a socket open")
		runtime.KeepAlive(input)
	})

	// A failed dial leaves gologix without a socket, and the cleanup must not
	// panic on it. Code without the cleanup passes this row trivially; it
	// guards the cleanup, not the leak.
	It("returns the dial error without panicking when nothing listens on the port", func(ctx SpecContext) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		Expect(err).NotTo(HaveOccurred())
		addr := ln.Addr().(*net.TCPAddr)
		Expect(ln.Close()).To(Succeed())

		input := inputFor(controllerAt(addr.IP.String(), uint(addr.Port)))

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot connect to controller")))
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot connect to controller")))
		Expect(input.Close(ctx)).To(Succeed())
	})

	// Known upstream bug, ENG-8436: gologix v0.35.1-beta (go.mod) keeps the
	// socket of a failed Connect, and its Disconnect refuses while not
	// connected, so DebugCloseConn is the only public way to release it.
	// gologixClient in cip_reader.go works around it.
	//
	// This row is a tripwire: it passes while the bug exists and fails once
	// gologix fixes it. It is keyed on presences, the refused Disconnect and
	// the socket the kernel still lists, not on an absence. When it fails
	// after a gologix bump, delete the socket close in gologixClient.Connect
	// and this row in the same commit. Keep the session handle reset until
	// "registers every session with session handle 0" passes without it.
	It("gologix keeps the socket of a refused connect and will not disconnect it (known upstream bug)",
		Label("known-bug"), func() {
			srv := faulteip.New(GinkgoT())
			fault := cipRefusal.arm(srv)
			client := gologix.NewClient(srv.Host())
			client.Controller = *controllerAt(srv.Host(), srv.Port())
			client.Logger = slog.New(slog.DiscardHandler)

			Expect(client.Connect()).To(MatchError(ContainSubstring(cipRefusal.err)))
			Expect(fault.Count()).To(Equal(2), "the fault did not answer both Forward Opens, so this spec proved nothing")
			c := newestConn(srv, 1)

			Expect(client.Disconnect()).To(MatchError("client is already disconnected"),
				"gologix now disconnects after a refused connect: delete the socket close in gologixClient.Connect and this row")
			Expect(c.Open()).To(BeTrue(),
				"gologix now closes the socket of a refused connect: delete the socket close in gologixClient.Connect and this row")
			expectClientSockets(srv, 1,
				"gologix now closes the socket of a refused connect: delete the socket close in gologixClient.Connect and this row")

			client.DebugCloseConn()
			Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed(),
				"DebugCloseConn did not close the socket, which the workaround relies on")
			expectReleased(srv, "DebugCloseConn did not close the socket, which the workaround relies on")
		})
})

var _ = Describe("ethernetip input whose PLC drops the session while it reads device properties", func() {
	// Connect reads the device properties after the connection is open. If
	// the PLC drops the session there, Connect must say so instead of
	// handing ReadBatch a closed session, and a PLC that drops it on every
	// such query must still get connected: the next Connect skips them.
	It("fails that connect and connects on the next attempt without the queries", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		drop := srv.DropOnGetAttribute()
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("lost connection while reading device properties")))
		Expect(drop.Count()).To(Equal(1), "the server never dropped the session, so this spec proved nothing")
		Expect(newestConn(srv, 1).Dropped()).To(BeTrue())
		// before the next Connect replaces gologix's socket, so a leaked
		// socket cannot be closed by its finalizer first
		expectReleased(srv, "the failed connect left its socket open")

		Expect(input.Connect(ctx)).To(Succeed())
		Expect(input.CIP.Connected()).To(BeTrue())
		second := newestConn(srv, 2)
		Expect(drop.Count()).To(Equal(1), "the second connect read the device properties again")
		Expect(second.CIPConnections()).To(Equal(1))
		Consistently(second.ClosedByClient()).WithTimeout(stayOpenFor).ShouldNot(BeClosed())
		expectClientSockets(srv, 1, "the working connection is not the only socket")

		Expect(input.Close(ctx)).To(Succeed())
		Eventually(second.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
		expectReleased(srv, "Close left a socket open")
	})
})

// logRecords is a slog.Handler that keeps every record, so a spec can read
// what the input logged.
type logRecords struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *logRecords) Enabled(context.Context, slog.Level) bool { return true }

func (h *logRecords) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())

	return nil
}

func (h *logRecords) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logRecords) WithGroup(string) slog.Handler      { return h }

// messages returns the messages logged at level or above, without those
// cipLogger forwards from gologix.
func (h *logRecords) messages(level slog.Level) []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	var msgs []string
	for _, r := range h.records {
		if r.Level >= level && !strings.HasPrefix(r.Message, "gologix: ") {
			msgs = append(msgs, r.Message)
		}
	}

	return msgs
}

var _ = Describe("ethernetip input's log when a connect fails", func() {
	// Benthos logs the error Connect returns, once per attempt, so a line of
	// the input's own would print every failed attempt twice.
	DescribeTable("logs no warning or error of its own for the error it returns",
		func(ctx SpecContext, arm func(*faulteip.Server) *faulteip.Fault, wantErr string) {
			srv := faulteip.New(GinkgoT())
			fault := arm(srv)
			logs := &logRecords{}
			input := inputAt(srv)
			input.Log = service.NewLoggerFromSlog(slog.New(logs))

			Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(wantErr)))
			Expect(fault.Fired()).To(BeTrue(), "the fault never fired, so this spec proved nothing")
			Expect(logs.messages(slog.LevelWarn)).To(BeEmpty(), "the input logged the error it returned")

			fault.Disarm()
			Expect(input.Connect(ctx)).To(Succeed())
			// the line this row pins is the connected transport's, the mode this
			// input runs (messagingMode unset): the unconnected transport logs
			// "EIP unconnected session established" instead, pinned in
			// messaging_mode_test.go, because it opens a session and never a CIP
			// connection
			Expect(logs.messages(slog.LevelInfo)).To(ContainElement(ContainSubstring("EIP connection established")),
				"the input's log was not captured, so this spec proved nothing")
			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("PLC refuses the connection", cipRefusal.arm, cipRefusal.err),
		Entry("PLC drops the session while the input reads device properties",
			(*faulteip.Server).DropOnGetAttribute, "lost connection while reading device properties"),
	)
})

var _ = Describe("ethernetip input whose session is gone when it reads", func() {
	// gologix disconnects on a transport error. A read that then started on
	// the disconnected client must not reconnect inside gologix, which would
	// skip gologixClient's cleanup and leak the session of a refused
	// reconnect. ReadBatch reports ErrNotConnected instead, and Benthos's
	// connect loop reconnects through the input's Connect.
	It("asks for a reconnect without opening a connection itself", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		input := inputAt(srv)
		input.Items = []*CIPReadItem{{TagName: "Counter", CIPDatatype: gologix.CIPTypeDINT}}

		Expect(input.Connect(ctx)).To(Succeed())
		// the state gologix leaves after a transport error
		Expect(input.CIP.Disconnect()).To(Succeed())
		refuse := cipRefusal.arm(srv)

		_, _, err := input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		Expect(srv.Conns()).To(HaveLen(1), "ReadBatch opened a connection of its own")
		Expect(refuse.Fired()).To(BeFalse(), "ReadBatch tried to connect")
		expectReleased(srv, "ReadBatch left a socket open")
	})
})

var _ = Describe("ethernetip input in a running stream against a PLC that refuses every connection", func() {
	// As in production, Benthos's own retry loop drives Connect, with a
	// backoff that grows from 100 ms to about a second. Unlike the rows
	// above, the earlier sockets are unreachable here once gologix overwrites its reference, and the GC
	// would close them through their finalizers and hide a leak, so the GC is
	// off for this row. An explicit runtime.GC() would still run; nothing on
	// this path calls one.
	It("closes the session of every failed attempt while it retries", func(ctx SpecContext) {
		DeferCleanup(debug.SetGCPercent, debug.SetGCPercent(-1))
		DeferCleanup(debug.SetMemoryLimit, debug.SetMemoryLimit(math.MaxInt64))

		srv := faulteip.New(GinkgoT())
		fault := cipRefusal.arm(srv)

		builder := service.NewStreamBuilder()
		Expect(builder.SetLoggerYAML("level: none")).To(Succeed())
		Expect(builder.AddInputYAML(fmt.Sprintf(`
ethernetip:
  endpoint: "%s"
  tags:
    - name: Counter
      type: int32
`, net.JoinHostPort(srv.Host(), strconv.Itoa(int(srv.Port())))))).To(Succeed())
		Expect(builder.AddOutputYAML("drop: {}")).To(Succeed())

		stream, err := builder.Build()
		Expect(err).NotTo(HaveOccurred())

		stop := runStream(ctx, stream)

		const retries = 4
		Eventually(func() int { return len(srv.Conns()) }).
			WithTimeout(15 * time.Second).Should(BeNumerically(">=", retries))

		// the newest connection may still be mid-connect; every earlier one
		// has finished its attempt
		fired := 0
		for i, c := range srv.Conns()[:retries-1] {
			large, standard := cipRefusal.forwardOpens(i + 1)
			fired += large + standard
			Expect(c.Handle()).NotTo(BeZero(), "connection %d was never registered", i+1)
			Expect(c.LargeForwardOpens()).To(Equal(large), "connection %d: Large Forward Opens", i+1)
			Expect(c.ForwardOpens()).To(Equal(standard), "connection %d: standard Forward Opens", i+1)
			Expect(c.CIPConnections()).To(BeZero(), "connection %d", i+1)
			Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed(),
				"connection %d is still open on the PLC while the input retries", i+1)
		}
		// the attempt in flight may have been answered too
		Expect(fault.Count()).To(BeNumerically(">=", fired),
			"the fault did not answer every Forward Open, so this spec proved nothing")

		// the kernel's view: at most the attempt in flight holds a socket
		_, err = srv.ClientSockets()
		if !errors.Is(err, faulteip.ErrNoKernelWitness) {
			Expect(err).NotTo(HaveOccurred(), "could not set the test up: the kernel witness failed")
			Expect(srv.ClientSockets()).To(BeNumerically("<=", 1), "the kernel lists sockets of earlier attempts")
		}

		stop()
		expectReleased(srv, "the stopped stream left a session open on the PLC")
	})
})

var _ = Describe("ethernetip input in a running stream against a PLC that drops every read", func() {
	// A read that loses the connection makes the input reconnect. Connect
	// then succeeds, so Benthos waits only its fixed 100 ms, not its connect
	// backoff, and without a pause the input would open a new session as
	// fast as the PLC drops it. The input waits one poll interval before it
	// asks to reconnect.
	//
	// DropOnGetAttribute drops every read, not only the device-property
	// queries of the first Connect. In connected mode gologix asks for the
	// controller's firmware revision, a Get Attribute Single, before it
	// reads a tag, and caches only an answer. In unconnected mode the item
	// is an attribute, read with an unconnected Get Attribute Single: a tag
	// the table does not hold would be answered with a status, which keeps
	// the session. So each session drops on its first read.
	DescribeTable("reconnects at most once per poll interval", func(ctx SpecContext, modeYAML string, itemsYAML string) {
		srv := faulteip.New(GinkgoT())
		drop := srv.DropOnGetAttribute()

		// without the pause a reconnect takes Benthos's 100 ms and a round
		// trip, so a poll interval several times that tells the two apart
		const pollRate = 400 * time.Millisecond
		builder := service.NewStreamBuilder()
		Expect(builder.SetLoggerYAML("level: none")).To(Succeed())
		Expect(builder.AddInputYAML(fmt.Sprintf(`
ethernetip:
  endpoint: "%s"
  pollRate: %d
%s%s`, net.JoinHostPort(srv.Host(), strconv.Itoa(int(srv.Port()))), pollRate.Milliseconds(), modeYAML, itemsYAML))).To(Succeed())
		Expect(builder.AddOutputYAML("drop: {}")).To(Succeed())

		stream, err := builder.Build()
		Expect(err).NotTo(HaveOccurred())

		stop := runStream(ctx, stream)

		const window = 5 * pollRate
		seen := sampleConns(srv, window)
		// at most one connection per poll interval, plus the first one and
		// slack for a loaded runner
		Expect(len(srv.Conns())).To(BeNumerically("<=", int(window/pollRate)+2),
			"the input reconnected faster than its poll interval")
		Expect(drop.Count()).To(BeNumerically(">=", 2), "the PLC dropped too few reads, so this spec proved nothing")

		// The window allows a few fast reconnects among slow ones, so check
		// each gap too. The first connection drops in Connect's device
		// queries, and Benthos's connect backoff, not the pause, times the
		// next one, so the gaps start at the second connection. The slack
		// covers the sampling interval.
		gaps := 0
		for i := 1; i+1 < len(seen) && !seen[i].dropped.IsZero(); i++ {
			gap := seen[i+1].opened.Sub(seen[i].dropped)
			Expect(gap).To(BeNumerically(">=", pollRate-50*time.Millisecond),
				"connection %d opened %v after connection %d dropped, less than the poll interval", i+2, gap, i+1)
			gaps++
		}
		Expect(gaps).To(BeNumerically(">=", 1), "no reconnect after a dropped read was seen, so this spec proved nothing")
		Expect(len(srv.OpenConns())).To(BeNumerically("<=", 1), "earlier sessions are still open on the PLC")

		stop()
		expectReleased(srv, "the stopped stream left a session open on the PLC")
	},
		Entry("connected", "", `
  tags:
    - name: Counter
      type: int32
`),
		Entry("unconnected", "  messagingMode: unconnected\n", `
  attributes:
    - path: "1-1-1"
      type: int16
`),
	)
})

var _ = Describe("ethernetip input whose session delivered a read and then dropped", func() {
	// A PLC, firewall or NAT that closes idle sessions drops the first read
	// of every poll when pollRate outlasts its timeout. Pausing a pollRate
	// before that reconnect would deliver on every other poll only. faulteip
	// has no tags, so the mock stands in for a session that read and then
	// lost its transport.
	It("asks to reconnect at once, and pauses again once the new session drops before it delivers", func(ctx SpecContext) {
		mock := &MockCIPReader{Tags: map[string]any{"Counter": int32(42)}}
		input := inputFor(controllerAt("127.0.0.1", 0))
		input.PollRate = 0
		input.Items = []*CIPReadItem{{TagName: "Counter", CIPDatatype: gologix.CIPTypeDINT}}
		input.CIP = mock

		Expect(input.Connect(ctx)).To(Succeed())
		batch, _, err := input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1), "the session delivered nothing, so this spec proved nothing")

		const longPoll = 5 * time.Second
		input.PollRate = longPoll
		mock.ReadErr = fmt.Errorf("problem reading header from socket: %w", os.ErrDeadlineExceeded)

		start := time.Now()
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		Expect(mock.Connected()).To(BeFalse(), "the read did not drop the session, so this spec proved nothing")
		Expect(input.Connect(ctx)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically("<", longPoll/5),
			"the input paused a poll interval after a session that delivered")

		// the new session never delivers, so this is the storm the pause guards
		const shortPoll = 300 * time.Millisecond
		input.PollRate = shortPoll
		start = time.Now()
		_, _, err = input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))
		// Benthos reports the lost connection only once ReadBatch returns
		Expect(time.Since(start)).To(BeNumerically("<", shortPoll),
			"ReadBatch held a lost connection for the pause")
		start = time.Now()
		Expect(input.Connect(ctx)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically(">=", shortPoll),
			"the input reconnected without a pause after a session that never delivered")
	})
})

var _ = Describe("ethernetip input whose every read fails with an error that is not a controller reply", func() {
	// Only a CIP status the controller answered with keeps the session when
	// no item could be read. A plain error, such as a reply that would not
	// decode, says nothing about the session, so the input asks Benthos to
	// reconnect and pauses a poll interval before it does.
	It("asks to reconnect and pauses before the next Connect", func(ctx SpecContext) {
		// the mock holds neither tag, so each Read fails with a plain error
		// and leaves the client connected: not a transport error
		mock := &MockCIPReader{Tags: map[string]any{}}
		input := inputFor(controllerAt("127.0.0.1", 0))
		input.PollRate = 0
		input.Items = []*CIPReadItem{
			{TagName: "first", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "second", CIPDatatype: gologix.CIPTypeDINT},
		}
		input.CIP = mock

		Expect(input.Connect(ctx)).To(Succeed())
		_, _, err := input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected),
			"a poll whose every read failed with an unclassified error kept the session")
		Expect(mock.Connected()).To(BeFalse(), "the input asked to reconnect without dropping the session")
		Expect(input.PauseBeforeConnect()).To(BeTrue(), "the reconnect would not wait a poll interval")
	})
})

var _ = Describe("ethernetip input that shuts down during a pause", func() {
	// a pause lasts a pollRate, which can be a minute; a shutdown must not
	// wait for it
	const longPoll = 5 * time.Second

	mockInput := func(mock *MockCIPReader) *EIPInput {
		input := inputFor(controllerAt("127.0.0.1", 0))
		input.PollRate = longPoll
		input.Items = []*CIPReadItem{{TagName: "Counter", CIPDatatype: gologix.CIPTypeDINT}}
		input.CIP = mock

		return input
	}

	It("ends the pause before a reconnect", func(ctx SpecContext) {
		input := mockInput(&MockCIPReader{ReadErr: io.EOF})
		Expect(input.Connect(ctx)).To(Succeed())
		_, _, err := input.ReadBatch(ctx)
		Expect(err).To(MatchError(service.ErrNotConnected))

		connectCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		Expect(input.Connect(connectCtx)).To(MatchError(context.DeadlineExceeded))
		Expect(time.Since(start)).To(BeNumerically("<", longPoll/5), "the pause ignored the shutdown")
	})

	It("ends the pause between polls", func(ctx SpecContext) {
		input := mockInput(&MockCIPReader{Tags: map[string]any{"Counter": int32(42)}})
		Expect(input.Connect(ctx)).To(Succeed())

		readCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, _, err := input.ReadBatch(readCtx)
		Expect(err).To(MatchError(context.DeadlineExceeded))
		Expect(time.Since(start)).To(BeNumerically("<", longPoll/5), "the pause ignored the shutdown")
	})
})

// The originator's side of the encapsulation protocol. Clauses are from The
// CIP Networks Library, Volume 2: EtherNet/IP Adaptation of CIP, Edition 1.4
// (2007); faulteip's conformance_test.go pins the target's side.
var _ = Describe("ethernetip input against the originator clauses of Volume 2", func() {
	// Table 2-4.7, p. 2-12, gives the Session handle of a RegisterSession
	// request as 0, and §2-3.4, p. 2-6: "The Session Handle shall be
	// generated by the target and returned to the originator in response to
	// a RegisterSession request." gologix keeps the previous session's
	// handle on the client, and the input reuses its client on every
	// reconnect.
	It("registers every session with session handle 0, on a reconnect too", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(Succeed())
		Expect(input.Close(ctx)).To(Succeed())
		refuse := cipRefusal.arm(srv)
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(cipRefusal.err)))
		refuse.Disarm()
		Expect(input.Connect(ctx)).To(Succeed())
		Expect(input.Close(ctx)).To(Succeed())

		conns := srv.Conns()
		Expect(conns).To(HaveLen(3))
		for i, c := range conns {
			Expect(c.Handle()).NotTo(BeZero(), "connection %d was never registered, so this spec proved nothing", i+1)
			Expect(c.RegisterRequestHandle()).To(BeZero(),
				"connection %d: RegisterSession carried session handle %d", i+1, c.RegisterRequestHandle())
		}
	})

	// §2-3.5, p. 2-6: "In all requests issued by the sender, the Status
	// field shall contain zero." §2-3.7, p. 2-7: "The sender of an
	// encapsulated packet shall set the options field to zero." §2-3.4: the
	// originator inserts the session handle "in all subsequent encapsulated
	// packets". Table 2-4.7, p. 2-12, of the RegisterSession request:
	// "Requested protocol version shall be set to 1. Session options shall
	// be set to 0", and its Session handle is 0.
	It("sends Status 0, Options 0 and its session handle in every request", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(Succeed())
		Expect(input.Close(ctx)).To(Succeed())

		c := newestConn(srv, 1)
		Expect(c.LargeForwardOpens()+c.ForwardCloses()).To(BeNumerically(">=", 2),
			"the input sent too few requests, so this spec proved nothing")
		Expect(c.IgnoredRequests()).To(BeZero(), "a request carried a non-zero Status or Options")
		Expect(c.StaleHandleRequests()).To(BeZero(), "a request did not carry the session handle")
		Expect(c.RegisterOptionFlags()).To(BeZero(), "RegisterSession carried non-zero session options")
		Expect(c.RegisterRequestHandle()).To(BeZero(), "RegisterSession carried a session handle")
	})

	// §2-5.3, p. 2-20: "Sessions shall be terminated in either of two ways:
	// The originator or target shall close the underlying TCP connection.
	// [...]" The input takes the first way after a failed connect; the
	// refused-connect table above checks that close on every path.
	//
	// Known upstream bug, ENG-8436: §2-4.4.3, p. 2-13, says of the reply's
	// Session Handle: "This field shall be valid only if the Status field is
	// zero (0)." gologix v0.35.1-beta ignores the Status of the
	// RegisterSession reply and goes on to Forward Open without a session.
	// The connect still fails, on the target's 0x0064, and the input still
	// closes the socket. This row is a tripwire keyed on the presence of
	// those sessionless requests. When it fails after a gologix bump, gologix
	// checks the status: replace the first expectation with the error
	// gologix reports.
	It("closes the connection when the PLC refuses the session (known upstream bug)",
		Label("known-bug"), func(ctx SpecContext) {
			srv := faulteip.New(GinkgoT())
			fault := srv.RefuseRegisterSession()
			input := inputAt(srv)

			Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("forward open failed. status: 100")),
				"gologix now checks the RegisterSession status: update this row")
			Expect(fault.Count()).To(Equal(1), "the PLC never refused the session, so this spec proved nothing")

			c := lastConn(srv, 1)
			Expect(c.Handle()).To(BeZero())
			Expect(c.StaleHandleRequests()).To(BeNumerically(">=", 1),
				"gologix now checks the RegisterSession status: update this row")
			Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed(),
				"the refused session's connection stayed open on the PLC")
			expectReleased(srv, "the refused session's connection stayed open")
			runtime.KeepAlive(input)
		})
})

var _ = Describe("ethernetip input against a PLC that opens the connection", func() {
	// The cleanup must not touch a connection that worked. faulteip with no
	// fault armed is used here because it can witness the socket; the
	// independent control is gologix's server below.
	It("keeps the session open while connected, and Close sends a Forward Close and closes it", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(Succeed())
		Expect(input.CIP.Connected()).To(BeTrue())

		c := newestConn(srv, 1)
		Expect(c.LargeForwardOpens()).To(Equal(1))
		Expect(c.CIPConnections()).To(Equal(1))
		Consistently(c.ClosedByClient()).WithTimeout(stayOpenFor).ShouldNot(BeClosed(),
			"a successful connect must keep its session")
		expectClientSockets(srv, 1, "a successful connect must hold exactly its socket")

		Expect(input.Close(ctx)).To(Succeed())
		Expect(c.ForwardCloses()).To(Equal(1))
		Expect(c.CIPConnections()).To(BeZero())
		Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
		expectReleased(srv, "Close left a socket open")
	})

	// A PLC that refuses only the Large Forward Open is not refusing the
	// connection, because gologix falls back to the standard one on the same
	// socket. The cleanup must not fire on the refused first try.
	It("connects through the standard Forward Open when the PLC refuses only the Large one", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		// cipRefusal's status, on the Large Forward Open only
		fault := srv.RefuseLargeForwardOpen(0x01, 0, 0x0100)
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(Succeed())
		Expect(fault.Count()).To(Equal(1), "the Large Forward Open was not refused, so this spec proved nothing")

		c := newestConn(srv, 1)
		Expect(c.LargeForwardOpens()).To(Equal(1))
		Expect(c.ForwardOpens()).To(Equal(1))
		Expect(c.CIPConnections()).To(Equal(1))
		Consistently(c.ClosedByClient()).WithTimeout(stayOpenFor).ShouldNot(BeClosed(),
			"the cleanup closed a connection that worked")

		Expect(input.Close(ctx)).To(Succeed())
		Eventually(c.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
	})

	It("opens a new session on a Connect after Close", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		input := inputAt(srv)

		Expect(input.Connect(ctx)).To(Succeed())
		Expect(input.Close(ctx)).To(Succeed())
		Expect(input.Connect(ctx)).To(Succeed())

		first := srv.Conns()[0]
		Eventually(first.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
		second := newestConn(srv, 2)
		Consistently(second.ClosedByClient()).WithTimeout(stayOpenFor).ShouldNot(BeClosed())
		expectClientSockets(srv, 1, "only the second connection may hold a socket")

		Expect(input.Close(ctx)).To(Succeed())
		Eventually(second.ClosedByClient()).WithTimeout(closeWithin).Should(BeClosed())
		expectReleased(srv, "Close left a socket open")
	})
})

// controlPort is the TCP port gologix's ListenAndServe binds, the EtherNet/IP
// default. It also binds UDP port 2222.
const controlPort = 44818

// controlReservation holds controlPort from the start of the suite until the
// control binds it. The port lies in Linux's ephemeral range (32768-60999),
// and the control is Serial, so it runs last: by then every faulteip
// listener and client socket of the process has drawn a port from that
// range, and one of them may hold 44818. The kernel hands out no ephemeral
// port that a listener holds, so the reservation keeps it free.
// controlReservationErr is why the reservation failed, for example a
// simulator on the port; the control reports it instead of the suite.
var (
	controlReservation    net.Listener
	controlReservationErr error
)

// Serial specs run on process 1 only, so only process 1 reserves the port.
var _ = BeforeSuite(func() {
	if GinkgoParallelProcess() != 1 {
		return
	}
	controlReservation, controlReservationErr = net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(controlPort)))
	DeferCleanup(func() {
		if controlReservation != nil {
			_ = controlReservation.Close()
		}
	})
})

var startControl = sync.OnceValue(func() error {
	// a simulator or a stale process on the port would answer in the
	// control's place, so the port must be free before the server binds it;
	// the reservation proves it was, and is released for the server
	if controlReservationErr != nil {
		return fmt.Errorf("could not set the test up: port %d is taken: %w", controlPort, controlReservationErr)
	}
	if controlReservation == nil {
		return fmt.Errorf("could not set the test up: port %d was not reserved on parallel process %d", controlPort, GinkgoParallelProcess())
	}
	err := controlReservation.Close()
	controlReservation = nil
	if err != nil {
		return fmt.Errorf("could not set the test up: %w", err)
	}

	r := gologix.PathRouter{}
	tags := gologix.MapTagProvider{}
	path, err := gologix.ParsePath("1,0")
	if err != nil {
		return err
	}
	r.Handle(path.Bytes(), &tags)
	tags.TagWrite("Counter", int32(42))

	srv := gologix.NewServer(&r)
	srv.Logger = slog.New(slog.DiscardHandler)
	// The test never closes the server's listeners, so the server runs until
	// the test process ends. ListenAndServe returns early only when it could
	// not start, for example when its UDP port 2222 is taken.
	served := make(chan error, 1)
	go func() { served <- srv.ListenAndServe() }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case err := <-served:
			return fmt.Errorf("could not set the test up: gologix server stopped: %w", err)
		default:
		}

		conn, err := net.Dial("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(controlPort)))
		if err == nil {
			return conn.Close()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("could not set the test up: gologix server did not listen on %d: %w", controlPort, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
})

// The control is gologix's own server, which answers every request a working
// PLC would and cannot be made to refuse a Forward Open or drop a connection.
// A test that fails against faulteip and passes against the control points at
// our client; one that fails against both points at faulteip. The control
// comes from the same project as the gologix client, so a protocol misreading
// the two share passes both. ENG-8441 tracks a control built on another stack.
//
// It is Serial because the control is started with ListenAndServe, which binds
// the fixed EtherNet/IP ports 44818 and 2222, so only one may run per machine.
var _ = Describe("ethernetip input against gologix's server (control)", Serial, Label("control"), func() {
	It("connects, reads a tag, and connects again after Close", func(ctx SpecContext) {
		Expect(startControl()).To(Succeed())

		input := inputFor(controllerAt("127.0.0.1", controlPort))
		input.PollRate = 10 * time.Millisecond
		input.Items = []*CIPReadItem{{TagName: "Counter", CIPDatatype: gologix.CIPTypeDINT}}

		for range 2 {
			Expect(input.Connect(ctx)).To(Succeed())

			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1))
			value, err := batch[0].AsBytes()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(value)).To(Equal("42"))

			Expect(input.Close(ctx)).To(Succeed())
		}
	})
})
