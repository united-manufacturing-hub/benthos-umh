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
	"sync"

	"github.com/gopcua/opcua/server"
	"github.com/gopcua/opcua/ua"
	"github.com/gopcua/opcua/uasc"
)

// TB is the part of a test the server reports to. *testing.T satisfies it, and
// so does Ginkgo's GinkgoT(), so the server works in a plain Go test and in a
// Ginkgo spec alike.
//
// The server calls Fatalf on the caller's goroutine when it cannot be built or a
// fault cannot be armed, and expects it not to return, as both of the above do.
// It calls Errorf from its own goroutines when a fault catches itself reporting
// a firing it did not perform.
type TB interface {
	Helper()
	Cleanup(func())
	Errorf(format string, args ...any)
	Fatalf(format string, args ...any)
}

// Server is a running OPC UA server with a programmable set of faults.
type Server struct {
	t     TB
	srv   *server.Server
	ns    *faultNamespace
	proxy *proxy
	host  string
	port  int // where the OPC UA server listens, behind the proxy

	// mu serializes Start and Close, and guards cancel and closed. gopcua's
	// Start publishes its listener without a lock and its Close reads it, so
	// a Close that ran during Start could miss the listener and leave it open.
	mu sync.Mutex

	// cancel ends the context gopcua's accept and service loops run under,
	// and only Close calls it.
	// gopcua's own Close closes the listener and the secure channels but
	// leaves the service loop waiting on that context, so without the
	// cancel every server would leave its goroutines behind.
	cancel context.CancelFunc

	// stopOnDone unregisters the Close that Start arranges for when its ctx
	// ends.
	stopOnDone func() bool

	// closed is set by Close; a closed server does not start again.
	closed bool
}

// New builds a server with no faults armed: an honest machine, which is the
// control every fault test needs beside it. Clients can use it once Start has
// returned. New fails the test rather than returning an error, because a fixture
// that could not be built is not a condition a test handles, and it registers
// Close with t.Cleanup so a forgotten teardown cannot leak the listeners or the
// server's goroutines into the next test.
//
// The server's port is taken from the operating system here rather than on Start,
// so several servers can run at once without a test picking a number. The proxy
// in front of the server listens from New on, so Endpoint is valid before Start.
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
		NodeNameSpace:  server.NewNodeNameSpace(s.srv, innerNamespaceName),
		t:              t,
		faults:         map[string]*Fault{},
		vars:           map[string]*Variable{},
		writingThrough: map[string]int{},
		closed:         make(chan struct{}),
	}

	// The namespace the server dispatches to must be the wrapper, whose
	// Attribute and SetAttribute are where the faults live, and not the
	// NodeNameSpace inside it. gopcua's constructor registers that one on
	// its own, at index 1. The wrapper takes index 2, and because the
	// wrapper embeds the inner namespace, that also renumbers the inner
	// one: every node is added as ns=2, and index 1 is left holding no
	// variables. The wrapper reports its own name, so a namespace URI
	// resolves to index 2 and not to the empty index before it.
	_ = s.srv.AddNamespace(s.ns)

	// The read and write services are ours rather than gopcua's, registered
	// before Start so the server keeps them: gopcua's own registration will
	// not overwrite a handler that is already there. Everything they do is
	// what gopcua's do, plus one thing gopcua cannot offer any other way --
	// telling the namespace which connection is touching a node, which is
	// how a session drop cuts the client that touched the node rather than
	// every client there is.
	s.srv.RegisterHandler(idReadRequest, s.read)
	s.srv.RegisterHandler(idWriteRequest, s.write)

	// Discovery is ours too, so it names the proxy: gopcua's would name the
	// address it listens on, which a client that follows discovery would
	// then reach around the proxy.
	s.srv.RegisterHandler(idGetEndpointsRequest, s.getEndpoints)
	s.srv.RegisterHandler(idFindServersRequest, s.findServers)

	// Every client reaches the server through the proxy, so a session drop
	// is a real socket close rather than a polite error, and there is one
	// code path whether or not a drop is armed.
	px, err := newProxy(fmt.Sprintf("%s:%d", s.host, s.port))
	if err != nil {
		t.Fatalf("faultopcua: proxy: %v", err)
		return nil
	}
	s.proxy = px
	s.ns.onDrop = func(port int) int { return px.cutPort(port) }
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// AddVariable gives the server a readable and writable node holding value, and
// returns the handle every fault is armed against.
func (s *Server) AddVariable(name string, value any) *Variable {
	n := s.ns.AddNewVariableStringNode(name, value)
	v := &Variable{ns: s.ns, id: n.ID(), name: name}
	s.ns.mu.Lock()
	s.ns.vars[n.ID().StringID()] = v
	s.ns.mu.Unlock()
	return v
}

// Endpoint is the URL a client connects to: the proxy's address, not the server's.
// Valid as soon as New has returned. It is the string an operator would paste into
// the plugin's config, so a test exercises the real address path.
func (s *Server) Endpoint() string {
	return fmt.Sprintf("opc.tcp://%s:%d", s.host, s.proxy.port())
}

// Dials reports how many connections clients have opened. It is evidence about the
// client, not about a fault: a reconnect is invisible from inside a client that
// hides it, and visible here.
func (s *Server) Dials() int { return s.proxy.dialCount() }

// Cuts reports how many connections a DropSession fault actually closed. It is the
// independent witness beside Fault.Count: Count says the fault's branch ran, Cuts
// says a socket died. Shutting the server down does not change it.
func (s *Server) Cuts() int { return s.proxy.cutCount() }

// Start listens and serves until Close is called or ctx ends, which closes the
// server as Close does. A server that has been closed does not start again.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errors.New("faultopcua: start: the server is closed")
	}
	// gopcua's loops get a context only Close ends, so they stop in the
	// order Close stops them, whichever way the server is closed.
	loops, cancel := context.WithCancel(context.WithoutCancel(ctx))
	if err := s.srv.Start(loops); err != nil {
		cancel()
		return fmt.Errorf("faultopcua: start: %w", err)
	}
	s.cancel = cancel
	s.stopOnDone = context.AfterFunc(ctx, func() { _ = s.Close() })
	return nil
}

// Close stops the server and releases any request a fault is holding. New
// registers it with t.Cleanup; calling it by hand as well is safe.
//
// The order matters. Releasing the faults first lets the service loop out of
// any request they hold, and the read and write handlers serve nothing more
// once the server is closing. gopcua's Close then closes the listener and the
// secure channels and waits for the goroutines that read them. Each of those
// hands its requests to the service loop over a channel with no way out, so
// the loop must keep running until they are gone. Only then is the context
// canceled, which ends the service loop; the accept loop ends with its
// listener.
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
	s.ns.release()
	// Not cutPort. The proxy's connections are torn down here without being
	// counted, because a shutdown is not a session drop and must not read as
	// one: Cuts is evidence about a fault, and closing the server is not a
	// fault.
	s.proxy.shutdown()
	err := s.srv.Close()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	return err
}

// getEndpoints answers discovery with every endpoint the server has, each
// naming the proxy's address. gopcua's own answers only the endpoints whose
// URL equals the one the client asked about, and its endpoints carry the
// address it listens on, so a client asking about Endpoint() would be told
// there are none.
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

// advertised is gopcua's endpoints with the proxy's address in place of the
// listener's. They are copies: gopcua's own stay as they are.
//
// Only discovery is rewritten. CreateSession is gopcua's, and its
// ServerEndpoints holds only the endpoints whose URL is the one the client
// asked for, which through the proxy is none. gopcua's client accepts that;
// a client that checks the list against discovery would not.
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

// innerNamespaceName and namespaceName are the URIs of the namespace gopcua
// registers on its own and of the wrapper the server dispatches to.
const (
	innerNamespaceName = "faultopcua-inner"
	namespaceName      = "faultopcua"
)

// Name is the wrapper's namespace URI.
func (ns *faultNamespace) Name() string { return namespaceName }

// freePort asks the operating system for a port and gives it straight back.
// Another process can take it in between; a test that cannot bind should say
// so rather than retry forever, so the window is left visible here.
func freePort() (int, error) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
