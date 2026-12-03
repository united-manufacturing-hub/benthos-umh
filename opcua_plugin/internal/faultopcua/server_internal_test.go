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
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gopcua/opcua/server"
	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// recordingTB keeps what the server reports instead of failing, so a spec can
// assert that the server reported nothing.
type recordingTB struct {
	TB

	mu     sync.Mutex
	errors []string
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
}

func (r *recordingTB) reported() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.errors...)
}

// holdRead and holdWrite are hooks that hold the service loop until the
// server closes, which is the release contract every blocking hook has to
// keep: a hook that does not select on Done cannot be let go, and the server
// never closes. One copy per side, because a copy that drifts makes its spec
// test the wrong thing silently.
//
// entered receives once a request has reached the hook. released is closed
// only after Done has let the hook go.
//
// holdWrite answers (BadServerHalted, false): released, not handled, so the
// value still has to be refused by the store rather than by the hook.
func holdRead(srv *Server) (hook func(*Conn) *ua.DataValue, entered <-chan struct{}, released <-chan struct{}) {
	in, out, once := make(chan struct{}, 1), make(chan struct{}), &sync.Once{}
	return func(_ *Conn) *ua.DataValue {
		enter(in)
		<-srv.Done()
		once.Do(func() { close(out) })
		return Status(ua.StatusBadServerHalted)
	}, in, out
}

func holdWrite(srv *Server) (hook func(*Conn, *ua.DataValue) (ua.StatusCode, bool), entered <-chan struct{}, released <-chan struct{}) {
	in, out, once := make(chan struct{}, 1), make(chan struct{}), &sync.Once{}
	return func(_ *Conn, _ *ua.DataValue) (ua.StatusCode, bool) {
		enter(in)
		<-srv.Done()
		once.Do(func() { close(out) })
		return ua.StatusBadServerHalted, false
	}, in, out
}

// enter records that a request reached a hook, without blocking a second one.
func enter(in chan<- struct{}) {
	select {
	case in <- struct{}{}:
	default:
	}
}

var _ = Describe("the server as it closes", func() {
	// Done unblocks a hook; it does not license a write. The closing check
	// and the store are one critical section, and release closes under the
	// same lock, so a write the hook was holding either landed before Close
	// began or does not land at all.
	It("stores nothing a write was held for", func() {
		srv := New(GinkgoT())
		v := srv.AddVariable("Setpoint", int32(1))
		hook, entered, _ := holdWrite(srv)
		srv.Behave(v, Behavior{Write: hook})
		Expect(srv.Start(context.Background())).To(Succeed())

		answered := make(chan ua.StatusCode, 1)
		go func() {
			defer GinkgoRecover()
			answered <- srv.ns.write(&Conn{ns: srv.ns, port: noConnection}, v.id, ua.AttributeIDValue,
				server.DataValueFromValue(int32(2)))
		}()
		Eventually(entered, "5s").Should(Receive(), "the write never reached the hook, so nothing was held")

		Expect(srv.Close()).To(Succeed())
		var code ua.StatusCode
		Eventually(answered, "5s").Should(Receive(&code))
		Expect(code).To(Equal(ua.StatusBadServerHalted), "the held write was answered as if it had landed")
		Expect(v.Value()).To(Equal(int32(1)), "the value landed after Close released the hook that was holding it")
	})

	// A batch a hook was holding when Close began stops there. The rest of
	// the batch would meet its hooks on a server whose proxy is gone, and a
	// cut among them would find no connection to close and report a failure
	// no client could cause.
	It("serves nothing more of a batch it releases", func() {
		rec := &recordingTB{TB: GinkgoT()}
		srv := New(rec)
		slow := srv.AddVariable("Slow", int32(1))
		doomed := srv.AddVariable("Doomed", int32(2))
		hook, entered, _ := holdRead(srv)
		var doomedReads atomic.Int64
		srv.Behave(slow, Behavior{Read: hook})
		srv.Behave(doomed, Behavior{
			Read: func(c *Conn) *ua.DataValue {
				doomedReads.Add(1)
				c.Cut()
				return Status(ua.StatusBadConnectionClosed)
			},
		})

		answered := make(chan *ua.ReadResponse, 1)
		go func() {
			defer GinkgoRecover()
			resp, _ := srv.serveRead(nil, &ua.ReadRequest{
				RequestHeader: &ua.RequestHeader{},
				NodesToRead: []*ua.ReadValueID{
					{NodeID: slow.id, AttributeID: ua.AttributeIDValue},
					{NodeID: doomed.id, AttributeID: ua.AttributeIDValue},
				},
			}, 0)
			answered <- resp.(*ua.ReadResponse)
		}()
		Eventually(entered, "5s").Should(Receive(), "the batch never reached its first node, so nothing was held")

		Expect(srv.Close()).To(Succeed())
		var resp *ua.ReadResponse
		Eventually(answered, "5s").Should(Receive(&resp))

		Expect(doomedReads.Load()).To(BeZero(), "the node after the held one was served after Close began")
		Expect(resp.Results[1].Status).To(Equal(ua.StatusBadServerHalted))
		Expect(rec.reported()).To(BeEmpty(), "closing the server is not a misbehaviour")
	})

	// The after-a-cut half of the same rule, where the status is
	// observable. A real client cannot see it, because the cut takes down
	// the socket the response would have travelled on; the external suite
	// covers that half through a real client and watches the second
	// node's hook instead. Here onDrop stands in for the proxy, so the cut
	// succeeds and the handler answers the rest of the batch itself.
	It("answers the rest of a batch a hook has cut with BadConnectionClosed", func() {
		rec := &recordingTB{TB: GinkgoT()}
		srv := New(rec)
		srv.ns.onDrop = func(int) int { return 1 } // a cut that closed a socket
		first := srv.AddVariable("First", int32(1))
		second := srv.AddVariable("Second", int32(2))
		var cutBy, secondHits atomic.Int64
		srv.Behave(first, Behavior{
			Read: func(c *Conn) *ua.DataValue {
				cutBy.Add(int64(c.Cut()))
				return Status(ua.StatusBadConnectionClosed)
			},
		})
		srv.Behave(second, Behavior{
			Read: func(_ *Conn) *ua.DataValue {
				secondHits.Add(1)
				return Status(ua.StatusBadInternalError)
			},
		})

		resp, err := srv.serveRead(nil, &ua.ReadRequest{
			RequestHeader: &ua.RequestHeader{},
			NodesToRead: []*ua.ReadValueID{
				{NodeID: first.id, AttributeID: ua.AttributeIDValue},
				{NodeID: second.id, AttributeID: ua.AttributeIDValue},
			},
		}, 0)

		Expect(err).NotTo(HaveOccurred())
		results := resp.(*ua.ReadResponse).Results
		Expect(cutBy.Load()).To(Equal(int64(1)), "the first node's hook cut nothing, so this spec proved nothing")
		Expect(results[0].Status).To(Equal(ua.StatusBadConnectionClosed))
		Expect(results[1].Status).To(Equal(ua.StatusBadConnectionClosed),
			"the node after the cut one was answered as if its connection were still there")
		Expect(secondHits.Load()).To(BeZero(), "the node after the cut one was served")
		Expect(rec.reported()).To(BeEmpty())
	})

	// gopcua's Start publishes its listener without a lock, and its Close
	// skips a listener it cannot see yet, so a Close that ran in between
	// would leave the port bound for the rest of the binary.
	It("leaves nothing listening when it races Start", func() {
		for i := range 3 {
			srv := New(GinkgoT())
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				_ = srv.Start(context.Background())
			}()
			Expect(srv.Close()).To(Succeed())
			wg.Wait()
			c, err := net.DialTimeout("tcp", net.JoinHostPort(srv.host, strconv.Itoa(srv.port)), time.Second)
			if err == nil {
				_ = c.Close()
			}
			Expect(err).To(HaveOccurred(), "round %d: the server still listens on %d after Close", i, srv.port)
		}
	})
})

var _ = Describe("Start", func() {
	// A Start after Close would open a listener nothing closes.
	It("refuses a closed server", func() {
		srv := New(GinkgoT())
		Expect(srv.Close()).To(Succeed())
		Expect(srv.Start(context.Background())).NotTo(Succeed())
	})

	// gopcua's Start replaces its listener with nil when the port is taken,
	// which it is by the first Start, and Close then cannot close the
	// listener the first Start opened.
	It("refuses a second Start and leaves the first one's listener alone", func() {
		srv := New(GinkgoT())
		Expect(srv.Start(context.Background())).To(Succeed())
		Expect(srv.Start(context.Background())).NotTo(Succeed())

		Expect(srv.Close()).To(Succeed())
		l, err := net.Listen("tcp", net.JoinHostPort(srv.host, strconv.Itoa(srv.port)))
		Expect(err).NotTo(HaveOccurred(), "the port is still bound after Close")
		Expect(l.Close()).To(Succeed())
	})

	// A Start that failed does not count as started, so the spec can try
	// again.
	It("can be retried after it fails", func() {
		srv := New(GinkgoT())
		taken, err := net.Listen("tcp", net.JoinHostPort(srv.host, strconv.Itoa(srv.port)))
		Expect(err).NotTo(HaveOccurred())
		Expect(srv.Start(context.Background())).NotTo(Succeed())
		Expect(taken.Close()).To(Succeed())
		Expect(srv.Start(context.Background())).To(Succeed())
	})

	// Ending Start's context closes the server the way Close does, so the
	// listener goes with it and a later Close has nothing left to wait for.
	It("closes the server when its context ends", func() {
		srv := New(GinkgoT())
		ctx, cancel := context.WithCancel(context.Background())
		Expect(srv.Start(ctx)).To(Succeed())
		cancel()

		addr := net.JoinHostPort(srv.host, strconv.Itoa(srv.port))
		Eventually(func() error {
			c, err := net.DialTimeout("tcp", addr, time.Second)
			if err == nil {
				_ = c.Close()
			}
			return err
		}, "10s", 10*time.Millisecond).Should(HaveOccurred(), "the server still listens after its context ended")
		Expect(srv.ns.isClosed()).To(BeTrue(),
			"the listener is gone but the server is not closed: a hook could still hold a request")
	})
})

var _ = Describe("a monitored item's read", func() {
	// gopcua answers a monitored item from its own goroutine, with no
	// client request behind it, so there is no connection for a hook to
	// cut and no caller whose deadline a hook could run out. That read
	// goes to the node directly: a scenario about a subscribing client
	// changes the stored value, it does not set a Read hook.
	It("is answered honestly however the node's Read hook answers", func() {
		rec := &recordingTB{TB: GinkgoT()}
		srv := New(rec)
		v := srv.AddVariable("Flag", true)
		var hit atomic.Int64
		srv.Behave(v, Behavior{
			Read: func(c *Conn) *ua.DataValue {
				hit.Add(1)
				c.Cut()
				return Status(ua.StatusBadInternalError)
			},
		})

		dv := srv.ns.Attribute(v.id, ua.AttributeIDValue)

		Expect(dv.Status).To(Equal(ua.StatusOK))
		Expect(dv.Value.Value()).To(BeTrue())
		Expect(hit.Load()).To(BeZero(), "the hook answered a read no client made")
		Expect(rec.reported()).To(BeEmpty())
	})
})

var _ = Describe("the node store", func() {
	// gopcua rewrites the stored NodeClass from uint32 to int32 on the
	// first read, so that read writes the node. A client read and a
	// monitored-item read can arrive together.
	It("does not race on concurrent NodeClass reads", func() {
		srv := New(GinkgoT())
		for i := range 20 {
			v := srv.AddVariable("Fresh"+strconv.Itoa(i), int32(1))
			var wg sync.WaitGroup
			for range 2 {
				wg.Add(1)
				go func() {
					defer GinkgoRecover()
					defer wg.Done()
					_ = srv.ns.Attribute(v.id, ua.AttributeIDNodeClass)
				}()
			}
			wg.Wait()
		}
	})
})
