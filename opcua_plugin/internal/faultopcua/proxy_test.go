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
	"net"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// blockingConn stands still inside its own Close, which is where the race
// lives: the socket is dying, the client already knows, and the server has
// not yet written down that it did it.
type blockingConn struct {
	net.Conn
	started chan struct{}
	release chan struct{}
}

func (c *blockingConn) Close() error {
	close(c.started)
	<-c.release
	return nil
}

type fakeConn struct {
	net.Conn
	closeErr error
}

func (c *fakeConn) Close() error { return c.closeErr }

// blockedIn reports whether a goroutine is waiting on a lock inside fn.
func blockedIn(fn string) bool {
	for _, g := range Goroutines() {
		if strings.Contains(g, fn) && strings.Contains(g, "sync.(*Mutex).Lock") {
			return true
		}
	}
	return false
}

var _ = Describe("the proxy's cut count", func() {
	// A spec learns that a cut happened from the client, whose write fails
	// the instant the socket closes, and then asks the server for its
	// evidence. Those two facts travel by different routes, so the count
	// has to be settled before the close is observable -- otherwise the
	// spec reads zero and reports that nothing was closed, which is a lie
	// about a connection that WAS closed. The window is microseconds wide,
	// so this spec holds a Close open and asks for the count inside it.
	It("is settled before a close is observable", func() {
		p := &proxy{pairs: map[int]*connPair{}}
		c := &blockingConn{started: make(chan struct{}), release: make(chan struct{})}
		p.pairs[2048] = &connPair{client: c, backend: &fakeConn{}}

		cutDone := make(chan int, 1)
		go func() {
			defer GinkgoRecover()
			cutDone <- p.cutPort(2048)
		}()
		Eventually(c.started, "5s").Should(BeClosed()) // a client would see EOF about now

		read := make(chan int, 1)
		go func() {
			defer GinkgoRecover()
			read <- p.cutCount()
		}()

		// Correct is the reader waiting on the cut. It is seen waiting
		// rather than inferred from how long it has taken to answer, so a
		// slow scheduler cannot pass a reader that never asked.
		Eventually(func() bool {
			Expect(read).NotTo(Receive(), "cutCount answered while the close it must count was still in flight")
			return blockedIn("faultopcua.(*proxy).cutCount")
		}, "5s", time.Millisecond).Should(BeTrue(), "the reader never reached cutCount, so this spec proved nothing")

		close(c.release)
		Eventually(cutDone, "5s").Should(Receive(Equal(1)))
		Eventually(read, "5s").Should(Receive(Equal(1)))
	})

	// The count accumulates across cuts, counts only the socket underneath
	// the client, and survives a connection whose Close fails, which is
	// what makes it evidence rather than an intention: a cut that closed
	// nothing must report nothing.
	It("records closes that succeeded", func() {
		p := &proxy{pairs: map[int]*connPair{}}
		Expect(p.cutCount()).To(BeZero())

		// A client socket that will not close is not evidence.
		p.pairs[1] = &connPair{client: &fakeConn{closeErr: net.ErrClosed}, backend: &fakeConn{}}
		Expect(p.cutPort(1)).To(BeZero(), "the failing close was counted as evidence")
		Expect(p.cutCount()).To(BeZero())

		// A healthy pair counts once, and the count accumulates.
		p.pairs[2] = &connPair{client: &fakeConn{}, backend: &fakeConn{}}
		Expect(p.cutPort(2)).To(Equal(1))
		Expect(p.cutCount()).To(Equal(1))

		// Cutting a port nobody arrived on closes nothing.
		Expect(p.cutPort(3)).To(BeZero())
		Expect(p.cutCount()).To(Equal(1))
	})

	// Shutting the proxy down tears its connections away but counts
	// nothing, because a server closing is not a session drop: Cuts is
	// evidence about a misbehaving node, and closing the server is not one.
	It("counts nothing for a shutdown", func() {
		p := &proxy{pairs: map[int]*connPair{}}
		p.pairs[1] = &connPair{client: &fakeConn{}, backend: &fakeConn{}}

		p.shutdown()

		Expect(p.cutCount()).To(BeZero())
		// And the connection really was torn down, so nothing leaks past
		// the shutdown and the proxy stops tracking it.
		p.mu.Lock()
		remaining := len(p.pairs)
		done := p.done
		p.mu.Unlock()
		Expect(remaining).To(BeZero())
		Expect(done).To(BeTrue(), "shutdown left the proxy accepting connections")
	})
})
