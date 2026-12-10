// Copyright 2025 UMH Systems GmbH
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

package faultopcua

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/gopcua/opcua/server"
	"github.com/gopcua/opcua/ua"
	"github.com/gopcua/opcua/uasc"
)

// TB is the part of a test the server reports to. *testing.T and Ginkgo's
// GinkgoT() both satisfy it.
//
// The server calls Fatalf on the caller's goroutine when it cannot be built
// or a node cannot be given a Behavior, and expects Fatalf not to return. It
// calls Errorf from its own goroutines when a hook panicked or cut nothing.
type TB interface {
	Helper()
	Cleanup(func())
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// Server is a running OPC UA server whose nodes answer through hooks.
type Server struct {
	t     TB
	srv   *server.Server
	ns    *faultNamespace
	proxy *proxy
	host  string
	port  int // where the OPC UA server listens, behind the proxy

	// mu serializes Start and Close and guards the fields below. In gopcua
	// v0.9.1, Start publishes its listener without a lock and Close reads
	// it, so a Close during Start could leave the listener open. Still
	// there in v0.9.4; ENG-8555.
	mu sync.Mutex

	// cancel ends the context gopcua's accept and service loops run under.
	// gopcua v0.9.1's Close does not end the service loop, so Close calls
	// cancel. Still there in v0.9.4; ENG-8552.
	cancel context.CancelFunc

	// stopOnDone unregisters the Close that Start arranges for when its
	// context ends.
	stopOnDone func() bool

	// started is set once Start succeeds; a running server does not start
	// again.
	started bool

	// closed is set by Close; a closed server does not start again.
	closed bool

	// publishAtOnce has servePublish answer every Publish request at once
	// with a keep-alive, see publish.go. Off, the server parks each request
	// until the subscription has something to send, the way an honest one
	// does.
	publishAtOnce atomic.Bool

	// publishes counts the Publish requests the server has received,
	// before servePublish decides how to answer them. It is what
	// PublishRequests reports, and it counts on the honest server too.
	publishes atomic.Int64
}

// New builds a server whose nodes all answer honestly, which is the control a
// misbehavior test runs beside. New fails the test if the server cannot be
// built, and registers Close with t.Cleanup.
//
// The server's port is chosen here rather than on Start, so several servers
// can run at once. The proxy in front of the server listens from New on, so
// Endpoint is valid before Start.
func New(t TB) *Server {
	t.Helper()
	port, err := freePort()
	if err != nil {
		t.Fatalf("faultopcua: no free port: %v", err)
		return nil
	}
	s := &Server{t: t, host: "127.0.0.1", port: port}
	s.srv = server.New(
		server.EndPoint(s.host, s.port),
		server.EnableSecurity("None", ua.MessageSecurityModeNone),
		server.EnableAuthMode(ua.UserTokenTypeAnonymous),
	)
	s.ns = &faultNamespace{
		NodeNameSpace: server.NewNodeNameSpace(s.srv, innerNamespaceName),
		t:             t,
		behaviors:     map[string]Behavior{},
		vars:          map[string]*Variable{},
		closed:        make(chan struct{}),
	}

	// The server must dispatch to the wrapper, not to the NodeNameSpace
	// inside it, which gopcua's constructor registered at index 1. The
	// wrapper takes index 2, and because it embeds the inner namespace,
	// every node is added as ns=2. The wrapper reports its own name, so its
	// URI resolves to index 2.
	_ = s.srv.AddNamespace(s.ns)

	// Handlers registered before Start are kept: gopcua does not overwrite
	// an existing one. Read and write carry the caller's connection to the
	// namespace. Publish counts every request and answers through the arm
	// in publish.go, parking them the way an honest server does until
	// AnswerPublishesAtOnce is called. Discovery names the proxy, so a
	// client that follows it does not go around the proxy.
	s.srv.RegisterHandler(idReadRequest, s.serveRead)
	s.srv.RegisterHandler(idWriteRequest, s.serveWrite)
	s.srv.RegisterHandler(idPublishRequest, s.servePublish)
	s.srv.RegisterHandler(idGetEndpointsRequest, s.getEndpoints)
	s.srv.RegisterHandler(idFindServersRequest, s.findServers)

	// Every client connects through the proxy, so a Cut is a real socket
	// close.
	px, err := newProxy(net.JoinHostPort(s.host, strconv.Itoa(s.port)))
	if err != nil {
		t.Fatalf("faultopcua: proxy: %v", err)
		return nil
	}
	s.proxy = px
	s.ns.onDrop = px.cutPort
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// AddVariable gives the server a readable and writable node holding value, and
// returns the handle a Behavior is given against.
//
// A name is used once. gopcua replaces the map entry for a repeated node ID
// and leaves the first node in its list, carrying its own
// todo(fs): this is wrong (server/namespace_node.go, v0.9.1 and v0.9.4), so
// two handles would alias
// one node and the first handle's counter would stay at zero while its Value
// still answered. The second call fails the test and answers with the first
// handle.
//
// value must be a type OPC UA has a variant for, and this is the one place
// in the package where getting that wrong is fatal rather than reported.
// gopcua stores the value as a closure it calls on the first read
// (server/node.go:125-127, the same in v0.9.1 and v0.9.4), so the panic
// arrives on the service loop or on a
// monitored-item goroutine, where nothing recovers it and it takes the test
// binary with it. The same mistake inside a hook, through [Reading], is caught
// and fails the spec by name.
func (s *Server) AddVariable(name string, value any) *Variable {
	s.t.Helper()
	// The key is the node's StringID at both ends, the way behaviors is
	// keyed. gopcua builds the node's ID from name, so the key has to be
	// built the same way rather than from name directly.
	key := ua.NewStringNodeID(s.ns.ID(), name).StringID()
	s.ns.mu.Lock()
	if first, dup := s.ns.vars[key]; dup {
		s.ns.mu.Unlock()
		s.t.Fatalf("faultopcua: AddVariable: %q is already a node on this server; "+
			"a second node of that name would alias the first, whose handle would then count nothing", name)
		return first
	}
	n := s.ns.AddNewVariableStringNode(name, value)
	v := &Variable{ns: s.ns, id: n.ID(), name: name}
	s.ns.vars[n.ID().StringID()] = v
	s.ns.mu.Unlock()
	return v
}

// Behave makes v answer through b, replacing whatever it answered through
// before. Behavior{} is an honest node, so it is also how a node is put back.
//
// A Variable from another server fails the test: its node is in the other
// server's namespace, and the behavior would sit here answering nothing.
func (s *Server) Behave(v *Variable, b Behavior) {
	s.t.Helper()
	if v == nil {
		s.t.Fatalf("faultopcua: Behave: nil Variable")
		return
	}
	if v.ns != s.ns {
		s.t.Fatalf("faultopcua: Behave: the Variable was not added by this Server, so its node is not here to misbehave")
		return
	}
	s.ns.mu.Lock()
	defer s.ns.mu.Unlock()
	s.ns.behaviors[v.id.StringID()] = b
}

// Done is closed when the server closes. A hook that blocks selects on it as
// well, so Close can let go of the request it is holding. Being let go is not
// permission to store: a write released this way is answered BadServerHalted
// and its value does not land.
func (s *Server) Done() <-chan struct{} { return s.ns.closed }

// Endpoint is the URL a client connects to: the proxy's address, not the
// server's. It is valid as soon as New has returned.
func (s *Server) Endpoint() string {
	return "opc.tcp://" + net.JoinHostPort(s.host, strconv.Itoa(s.proxy.port()))
}

// Dials reports how many connections clients have opened, which is how a test
// sees a client reconnect.
func (s *Server) Dials() int { return s.proxy.dialCount() }

// Cuts reports how many connections [Conn.Cut] actually closed. It is the
// witness beside the hook's own record: the hook says it cut, Cuts says a
// socket closed. Closing the server does not change it.
func (s *Server) Cuts() int { return s.proxy.cutCount() }

// Start listens and serves until Close is called or ctx ends, which closes the
// server as Close does. A server starts once: Start on a running or closed
// server returns an error. A Start that failed can be retried.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("faultopcua: Start: the server is closed")
	}
	// gopcua v0.9.1's Start on a bound port replaces its listener with
	// nil, and its Close would then leave the first listener open. Still
	// there in v0.9.4; ENG-8555.
	if s.started {
		return errors.New("faultopcua: Start: the server is already running")
	}
	// gopcua's loops get a context that only Close ends, so they stop in
	// the order Close stops them.
	loops, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if err := s.srv.Start(loops); err != nil {
		cancel()
		return fmt.Errorf("faultopcua: Start: %w", err)
	}
	s.started = true
	s.cancel = cancel
	s.stopOnDone = context.AfterFunc(ctx, func() { _ = s.Close() })
	return nil
}

// Close stops the server and releases any request a hook is holding. New
// registers it with t.Cleanup; calling it again, or before Start, is safe.
// The four steps below have to run in the order they are written, and each
// says why.
func (s *Server) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.stopOnDone != nil {
		s.stopOnDone()
	}
	// First: closing Done lets the service loop out of any request a hook
	// is holding, and the handlers serve and store nothing more.
	s.ns.release()
	// Then the proxy, whose own connections are not counted as cuts,
	// because closing the server is not a session drop.
	s.proxy.shutdown()
	// Then gopcua's Close, which closes the listener and the secure
	// channels and waits for the goroutines reading them. In v0.9.1 those
	// hand their requests to the service loop over an unbuffered channel
	// with no escape, so the loop must still be running until they are
	// gone. Still there in v0.9.4; ENG-8552.
	err := s.srv.Close()
	// Only now: cancel ends the service loop gopcua's Close left running,
	// the other half of ENG-8552.
	if s.cancel != nil {
		s.cancel()
	}
	return err
}

// getEndpoints answers with every endpoint the server has, each naming the
// proxy. gopcua's handler answers only endpoints whose URL equals the one the
// client asked about (server/discovery_service.go, v0.9.1 and v0.9.4), and its
// endpoints name the listener, so a
// client asking about Endpoint() would get none. Answering all of them is a
// deviation from what a real server does; ENG-8568.
func (s *Server) getEndpoints(_ *uasc.SecureChannel, r ua.Request, _ uint32) (ua.Response, error) {
	req, ok := r.(*ua.GetEndpointsRequest)
	if !ok {
		return nil, ua.StatusBadRequestTypeInvalid
	}
	return &ua.GetEndpointsResponse{
		ResponseHeader: responseHeader(req.RequestHeader.RequestHandle, ua.StatusOK),
		Endpoints:      s.advertised(),
	}, nil
}

// findServers answers with the server's description, whose discovery URL
// names the proxy.
func (s *Server) findServers(_ *uasc.SecureChannel, r ua.Request, _ uint32) (ua.Response, error) {
	req, ok := r.(*ua.FindServersRequest)
	if !ok {
		return nil, ua.StatusBadRequestTypeInvalid
	}
	var servers []*ua.ApplicationDescription
	if eps := s.advertised(); len(eps) > 0 {
		servers = []*ua.ApplicationDescription{eps[0].Server}
	}
	return &ua.FindServersResponse{
		ResponseHeader: responseHeader(req.RequestHeader.RequestHandle, ua.StatusOK),
		Servers:        servers,
	}, nil
}

// advertised is copies of gopcua's endpoints with the proxy's address in
// place of the listener's.
//
// Only discovery is rewritten. CreateSession is gopcua's, and its
// ServerEndpoints lists only endpoints whose URL is the one the client asked
// for, which through the proxy is none. gopcua's client accepts that; a
// client that checks the list against discovery would not. ENG-8568.
func (s *Server) advertised() []*ua.EndpointDescription {
	url := s.Endpoint()
	eps := s.srv.Endpoints()
	for i, ep := range eps {
		c := *ep
		c.EndpointURL = url
		if ep.Server != nil {
			app := *ep.Server
			app.DiscoveryURLs = []string{url}
			c.Server = &app
		}
		eps[i] = &c
	}
	return eps
}

// A Variable is one node on the server, and the handle a Behavior is given
// against. A handle rather than a name means there is no name to mistype.
type Variable struct {
	ns   *faultNamespace
	id   *ua.NodeID
	name string

	writes atomic.Int64
}

// ID is the node's full identifier, the form a client config carries, e.g.
// ns=2;s=Setpoint.
func (v *Variable) ID() string {
	return fmt.Sprintf("ns=%d;s=%s", v.id.Namespace(), v.name)
}

// Value is what the machine currently holds: after a Write hook that accepted
// a write without storing it, the client believes the write landed and Value
// still answers the old value. It reads the node directly rather than through
// the Read service, so it answers even while a hook is holding the service
// loop, and no Read hook rewrites what it sees.
func (v *Variable) Value() any {
	dv := v.ns.attribute(v.id, ua.AttributeIDValue)
	if dv == nil || dv.Value == nil {
		return nil
	}
	return dv.Value.Value()
}

// Writes reports how many writes of the node's value reached the server,
// including those a hook then refused, stalled or dropped.
func (v *Variable) Writes() int { return int(v.writes.Load()) }

// sawWrite is called for each value write that reaches the node, before any
// hook acts on it.
func (v *Variable) sawWrite() { v.writes.Add(1) }

// innerNamespaceName and namespaceName are the URIs of the namespace gopcua
// registers on its own and of the wrapper the server dispatches to.
const (
	innerNamespaceName = "faultopcua-inner"
	namespaceName      = "faultopcua"
)

// Name is the wrapper's namespace URI.
func (ns *faultNamespace) Name() string { return namespaceName }

// freePort asks the operating system for a port and gives it straight back.
// Another process can take it in between, and Start then fails rather than
// retrying.
func freePort() (int, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
