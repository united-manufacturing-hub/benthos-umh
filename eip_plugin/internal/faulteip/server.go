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

package faulteip

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
)

// TB is the part of a test the server reports to. *testing.T and Ginkgo's
// GinkgoT() both satisfy it.
//
// The server calls Fatalf on the caller's goroutine when it cannot be built or
// a fault cannot be armed, and expects Fatalf not to return. It never calls the
// test from its own goroutines; an error there is kept for [Server.Err], and
// the cleanup New registers reports it with Errorf, so a test that forgets to
// check Err still fails.
type TB interface {
	Helper()
	Cleanup(func())
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// Server is a running EtherNet/IP target with a programmable set of faults.
type Server struct {
	t  TB
	ln net.Listener

	// closing is set first thing in Close, so a connection that ends while
	// the server closes is not reported as closed by the client.
	closing atomic.Bool
	// noKernelWitness makes ClientSockets act as it does off Linux, so the
	// tests check that path on Linux too.
	noKernelWitness atomic.Bool
	handles         atomic.Uint32
	wg              sync.WaitGroup

	// closeMu serializes Close, so every return means the server is closed.
	closeMu sync.Mutex
	closed  bool

	// mu guards the fields below.
	mu     sync.Mutex
	faults map[slot][]*Fault
	conns  []*Conn
	errs   []error
	// tags is the tag table: the request path of every unconnected read
	// the server answers, keyed by the path's bytes.
	tags map[string]*Tag
	// cipCount counts the CIP connections opened on any TCP connection,
	// and toIDs maps each one's O->T network connection id to its T->O id.
	cipCount uint32
	toIDs    map[uint32]uint32
	// serveExit, if set, runs as each serve goroutine ends, so a test can
	// hold one open across Close.
	serveExit func()
}

// New starts a server with no faults armed on a free loopback port. New fails
// the test if it cannot listen. It registers a cleanup with t that closes the
// server and then fails the test with Errorf if [Server.Err] is not nil.
func New(t TB) *Server {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("faulteip: listen: %v", err)
		return nil
	}

	s := &Server{t: t, ln: ln, faults: map[slot][]*Fault{}, tags: map[string]*Tag{}, toIDs: map[uint32]uint32{}}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(func() {
		_ = s.Close()
		err := s.Err()
		if err != nil {
			t.Errorf("faulteip: the server failed, so this test proved nothing: %v", err)
		}
	})

	return s
}

// Host returns the IP address a client dials.
func (s *Server) Host() string {
	return s.ln.Addr().(*net.TCPAddr).IP.String()
}

// Port returns the TCP port a client dials.
func (s *Server) Port() uint {
	return uint(s.ln.Addr().(*net.TCPAddr).Port)
}

// Conns returns every TCP connection accepted so far, oldest first.
func (s *Server) Conns() []*Conn {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]*Conn(nil), s.conns...)
}

// OpenConns returns the connections that neither the client closed nor a drop
// fault closed, oldest first. After Close it still lists the connections that
// were open when Close ran.
func (s *Server) OpenConns() []*Conn {
	var open []*Conn
	for _, c := range s.Conns() {
		if c.Open() {
			open = append(open, c)
		}
	}

	return open
}

// Released returns nil once the client has closed every TCP connection it
// opened to the server and, on Linux, the kernel holds none of its sockets
// ([Server.ClientSockets]). Otherwise it returns an error naming what is still
// open. A client that never connected has released nothing, so Released
// returns an error then too: a leak check that passes without a connection
// proves nothing.
//
// Where the kernel witness is unavailable, Released passes only if the client
// closed every connection itself. If the server closed one, by a drop fault or
// after UnRegisterSession, Released returns an error wrapping
// [ErrNoKernelWitness], since only the kernel can tell whether the client
// still holds its end.
//
// Released does not wait; a test polls it, as with Gomega's
// Eventually(srv.Released).Should(Succeed()).
func (s *Server) Released() error {
	conns := s.Conns()
	if len(conns) == 0 {
		return errors.New("faulteip: the client never connected")
	}

	var open []string
	serverClosed := 0
	for i, c := range conns {
		if c.Open() {
			open = append(open, fmt.Sprintf("%d (session handle %d)", i+1, c.Handle()))
			continue
		}
		// not open and not closed by the client: the server closed it
		// itself, by a drop fault or after UnRegisterSession
		select {
		case <-c.closedByClient:
		default:
			serverClosed++
		}
	}
	if len(open) > 0 {
		return fmt.Errorf("faulteip: the client has not closed TCP connection %s of %d",
			strings.Join(open, ", "), len(conns))
	}

	held, err := s.ClientSockets()
	if errors.Is(err, ErrNoKernelWitness) {
		// the server saw the client close only the connections it did not
		// close itself; for the rest, only the kernel can tell
		if serverClosed > 0 {
			return fmt.Errorf("faulteip: the server closed %d of %d TCP connection(s) itself, "+
				"so it cannot tell whether the client closed its end: %w", serverClosed, len(conns), err)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if held > 0 {
		return fmt.Errorf("faulteip: the kernel still lists %d client socket(s) to the server", held)
	}

	return nil
}

// Err returns the first error the server ran into while serving, such as a
// request it could not parse, or nil. The cleanup New registers fails the
// test if Err is not nil; a test may check it earlier.
func (s *Server) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.errs) == 0 {
		return nil
	}

	return s.errs[0]
}

// Close stops the listener, closes every connection still open and waits for
// the server's goroutines. Connections it closes are not reported as closed
// by the client. Close is safe to call more than once.
func (s *Server) Close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	s.closing.Store(true)

	err := s.ln.Close()
	for _, c := range s.Conns() {
		_ = c.conn.Close()
	}
	s.wg.Wait()

	return err
}

func (s *Server) fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.errs = append(s.errs, err)
}

func (s *Server) accept() {
	defer s.wg.Done()

	for {
		conn, err := s.ln.Accept()
		if err != nil {
			if !s.closing.Load() {
				s.fail(err)
			}
			return
		}

		c := &Conn{conn: conn, closedByClient: make(chan struct{})}
		s.mu.Lock()
		s.conns = append(s.conns, c)
		s.mu.Unlock()

		// a Close racing this Accept must still close the new socket: either
		// Close's snapshot of the connections holds it, or closing is already
		// set
		if s.closing.Load() {
			_ = conn.Close()
		}

		s.wg.Add(1)
		go s.serve(c)
	}
}

func (s *Server) serve(c *Conn) {
	defer s.wg.Done()
	// runs after ended has recorded who closed the connection, and releases
	// a socket the client closed or the server could not parse
	defer func() { _ = c.conn.Close() }()
	defer func() {
		s.mu.Lock()
		exit := s.serveExit
		s.mu.Unlock()
		if exit != nil {
			exit()
		}
	}()

	for {
		var hdr header
		err := binary.Read(c.conn, binary.LittleEndian, &hdr)
		if err != nil {
			s.ended(c, err)
			return
		}

		body := make([]byte, hdr.Length)
		_, err = io.ReadFull(c.conn, body)
		if err != nil {
			s.ended(c, err)
			return
		}

		err = s.answer(c, hdr, body)
		if err != nil {
			s.ended(c, err)
			return
		}
	}
}

// ended records why a connection's loop stopped. The server closes a socket
// only in Close, on UnRegisterSession and in a drop fault, so outside those an
// EOF or a reset is the client's doing. Anything else is the server's own error.
func (s *Server) ended(c *Conn, err error) {
	// the server closed the socket itself
	if s.closing.Load() || c.Dropped() || c.UnRegistered() {
		return
	}

	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		close(c.closedByClient)
		return
	}

	s.fail(err)
}

// Conn is one TCP connection the client opened to the server. EtherNet/IP
// layers three things on it, and Conn reports each on its own, so a test can
// say which one leaked:
//
//   - the TCP connection: [Conn.ClosedByClient], [Conn.Dropped], [Conn.Open];
//   - the encapsulation session registered on it: [Conn.Handle],
//     [Conn.UnRegistered];
//   - the CIP connections opened through it: [Conn.LargeForwardOpens],
//     [Conn.ForwardOpens], [Conn.CIPConnections], [Conn.ForwardCloses].
//
// Each counter counts a request before the server answers it, so a client
// that has its answer finds it counted.
type Conn struct {
	conn net.Conn

	handle            atomic.Uint32
	registerHandle    atomic.Uint32
	registerOptions   atomic.Uint32
	unregistered      atomic.Bool
	ignored           atomic.Int32
	staleHandles      atomic.Int32
	unsupported       atomic.Int32
	unconnectedReads  atomic.Int32
	connectedRequests atomic.Int32

	largeForwardOpens atomic.Int32
	forwardOpens      atomic.Int32
	cipOpened         atomic.Int32
	forwardCloses     atomic.Int32

	// the triad of the last Forward Open request, whichever variant,
	// answered honestly or by a fault; one pointer, so a reader never sees
	// fields of two requests
	lastTriad atomic.Pointer[forwardOpenTriad]

	// the connection path bytes of the last Forward Open request, whichever
	// variant, answered honestly or by a fault, behind a mutex because no
	// atomic type carries a slice
	pathMu   sync.Mutex
	lastPath []byte

	dropped        atomic.Bool
	closedByClient chan struct{}
}

// setForwardOpenPath records the connection path bytes of the last Forward
// Open request, copying them off the request's buffer.
func (c *Conn) setForwardOpenPath(path []byte) {
	c.pathMu.Lock()
	defer c.pathMu.Unlock()

	c.lastPath = append([]byte(nil), path...)
}

// Handle returns the session handle the server gave the client, or 0 when
// the client never registered a session.
func (c *Conn) Handle() uint32 {
	return c.handle.Load()
}

// UnRegistered reports whether the client sent UnRegisterSession, after
// which the server closed the socket, as Vol. 2 §2-4.5 has the receiver do.
func (c *Conn) UnRegistered() bool {
	return c.unregistered.Load()
}

// RegisterRequestHandle returns the Session Handle the client put in its last
// RegisterSession request on this connection. Vol. 2 Table 2-4.7 gives it as
// 0: a session handle is "generated by the target" (§2-3.4).
func (c *Conn) RegisterRequestHandle() uint32 {
	return c.registerHandle.Load()
}

// RegisterOptionFlags returns the Options flags field of the client's last
// RegisterSession request on this connection. Vol. 2 Table 2-4.7: "Session
// options shall be set to 0".
func (c *Conn) RegisterOptionFlags() uint16 {
	return uint16(c.registerOptions.Load())
}

// IgnoredRequests counts the requests the server ignored because their
// Status or Options field was not zero. Vol. 2 §2-3.5: "In all requests
// issued by the sender, the Status field shall contain zero." §2-3.7: "The
// sender of an encapsulated packet shall set the options field to zero."
func (c *Conn) IgnoredRequests() int {
	return int(c.ignored.Load())
}

// StaleHandleRequests counts the requests that did not carry this
// connection's session handle. A SendRRData among them is answered with
// encapsulation status 0x0064 ("invalid session handle", Vol. 2 Table
// 2-3.3); a SendUnitData or UnRegisterSession, which take no reply, is
// ignored.
func (c *Conn) StaleHandleRequests() int {
	return int(c.staleHandles.Load())
}

// UnsupportedCommands counts the requests with an encapsulation command the
// server does not implement, answered with status 0x0001 as Vol. 2 §2-3.2
// requires.
func (c *Conn) UnsupportedCommands() int {
	return int(c.unsupported.Load())
}

// UnconnectedReads counts the unconnected Read Tag and Get Attribute Single
// requests this connection carried, however the server answered them. A
// request the server could not parse is not counted.
func (c *Conn) UnconnectedReads() int {
	return int(c.unconnectedReads.Load())
}

// ConnectedRequests counts the requests this connection carried on its CIP
// connections (SendUnitData, Vol. 2 §2-4.8), answered honestly or by a
// fault. The Forward Open that opens a CIP connection is not one of them.
func (c *Conn) ConnectedRequests() int {
	return int(c.connectedRequests.Load())
}

// LargeForwardOpens counts the Large Forward Open requests (service 0x5B) the
// client sent, answered honestly or by a fault.
func (c *Conn) LargeForwardOpens() int {
	return int(c.largeForwardOpens.Load())
}

// ForwardOpens counts the standard Forward Open requests (service 0x54) the
// client sent, answered honestly or by a fault.
func (c *Conn) ForwardOpens() int {
	return int(c.forwardOpens.Load())
}

// CIPConnections returns the number of CIP connections the server opened on
// this connection that the client has not closed with a Forward Close.
//
// A closed TCP connection has none: Vol. 2 §3-3.3, "Targets and originators
// shall close any CIP transport class 2 or 3 connections when the
// corresponding originating TCP connection is closed." Whether the client
// sent a Forward Close first is [Conn.ForwardCloses].
func (c *Conn) CIPConnections() int {
	if !c.Open() {
		return 0
	}

	// a client that sends more Forward Closes than it opened has none left.
	// The server does not match a Forward Close to the connection it names,
	// so two closes of one connection count as two.
	return max(0, int(c.cipOpened.Load()-c.forwardCloses.Load()))
}

// ForwardCloses counts the Forward Close requests the server answered.
func (c *Conn) ForwardCloses() int {
	return int(c.forwardCloses.Load())
}

// LastForwardOpenTriad returns the connection triad of the last Forward Open
// request this connection carried, whichever variant, answered honestly or by
// a fault: its connection serial number, originator vendor id and originator
// serial number, or zeros when it carried none. A controller echoes the triad
// in its reply, and gologix generates it, so this is the witness a test of the
// echo reads when the client, not the test, chose the triad. The three values
// always come from the same request.
func (c *Conn) LastForwardOpenTriad() (uint16, uint16, uint32) {
	t := c.lastTriad.Load()
	if t == nil {
		return 0, 0, 0
	}

	return t.serial, t.vendor, t.originator
}

// LastForwardOpenPath returns the connection path bytes of the last Forward
// Open request this connection carried, whichever variant, answered honestly
// or by a fault. It returns nil when that request carried no path, and nil
// when its path could not be read, which [Server.Err] reports: the witness
// never reports an earlier request's route. A controller echoes the request's
// connection triad in its reply but not its path, so the route the client
// asked to connect along is witnessed only here.
func (c *Conn) LastForwardOpenPath() []byte {
	c.pathMu.Lock()
	defer c.pathMu.Unlock()

	return append([]byte(nil), c.lastPath...)
}

// Dropped reports whether a drop fault closed this connection's socket.
func (c *Conn) Dropped() bool {
	return c.dropped.Load()
}

// Open reports whether the socket is open: neither the client, a drop fault
// nor an UnRegisterSession has closed it. A connection that [Server.Close]
// closed still reports Open.
func (c *Conn) Open() bool {
	select {
	case <-c.closedByClient:
		return false
	default:
		return !c.Dropped() && !c.UnRegistered()
	}
}

// ClosedByClient is closed once the client closes its end of the socket.
func (c *Conn) ClosedByClient() <-chan struct{} {
	return c.closedByClient
}
