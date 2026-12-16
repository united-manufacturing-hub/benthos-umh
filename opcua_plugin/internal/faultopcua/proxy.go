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
	"io"
	"net"
	"sync"
)

// proxy forwards bytes between each client and the OPC UA server and can cut
// a connection underneath them. A session drop happens below the services,
// so the namespace cannot produce it alone; through the proxy it is a real
// TCP close.
type proxy struct {
	ln      net.Listener
	backend string

	mu    sync.Mutex
	pairs map[int]*connPair // keyed by the backend connection's local port
	dials int
	done  bool

	// cutMu is held for the whole of a cut and by cutCount. A client sees
	// EOF as soon as its socket closes, and a test that then asks for the
	// count must find the close already counted.
	cutMu sync.Mutex
	cuts  int
}

// connPair is one client's hop through the proxy. It is keyed by the port the
// proxy dialed the server from, because that is the remote address the
// server's secure channel reports.
type connPair struct {
	client  net.Conn // the socket underneath the client
	backend net.Conn // the proxy's end of the hop to the server
}

func newProxy(backend string) (*proxy, error) {
	// 127.0.0.1 and not "localhost": the name resolves to both ::1 and
	// 127.0.0.1, and a listener on one and a client dialing the other fail
	// with "connection refused".
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &proxy{ln: ln, backend: backend, pairs: map[int]*connPair{}}
	go p.accept()
	return p, nil
}

func (p *proxy) port() int { return p.ln.Addr().(*net.TCPAddr).Port }

// dialCount is how many connections the proxy has accepted.
func (p *proxy) dialCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dials
}

func (p *proxy) accept() {
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return // the listener is closed
		}
		backend, err := net.Dial("tcp", p.backend)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.dials++
		p.mu.Unlock()
		p.track(client, backend)
		go pipe(client, backend)
		go pipe(backend, client)
	}
}

func (p *proxy) track(client net.Conn, backend net.Conn) {
	port := 0
	if tcp, ok := backend.LocalAddr().(*net.TCPAddr); ok {
		port = tcp.Port
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		_ = client.Close()
		_ = backend.Close()
		return
	}
	p.pairs[port] = &connPair{client: client, backend: backend}
}

// cutPort closes the connection that arrived on port and reports how many
// client sockets it closed. It counts closes that succeeded, not connections
// it meant to close, so the count is evidence that a socket closed.
func (p *proxy) cutPort(port int) int {
	p.cutMu.Lock()
	defer p.cutMu.Unlock()
	p.mu.Lock()
	pair := p.pairs[port]
	delete(p.pairs, port)
	p.mu.Unlock()
	if pair == nil {
		return 0
	}
	closed := 0
	if err := pair.client.Close(); err == nil {
		closed++
	}
	_ = pair.backend.Close()
	p.cuts += closed
	return closed
}

// cutCount is how many connections every cut so far has closed. It waits for
// a cut in progress.
func (p *proxy) cutCount() int {
	p.cutMu.Lock()
	defer p.cutMu.Unlock()
	return p.cuts
}

// shutdown stops the proxy and closes its connections without counting them
// as cuts, because a server closing is not a session drop.
func (p *proxy) shutdown() {
	p.mu.Lock()
	p.done = true
	pairs := p.pairs
	p.pairs = map[int]*connPair{}
	p.mu.Unlock()
	if p.ln != nil {
		_ = p.ln.Close()
	}
	for _, pair := range pairs {
		_ = pair.client.Close()
		_ = pair.backend.Close()
	}
}

// pipe copies src to dst. When the copy ends, it closes both connections,
// which also ends the other direction, so no half-open socket is left behind.
func pipe(dst net.Conn, src net.Conn) {
	_, _ = io.Copy(dst, src)
	_ = dst.Close()
	_ = src.Close()
}
