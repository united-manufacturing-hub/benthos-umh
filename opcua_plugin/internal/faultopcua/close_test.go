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

package faultopcua_test

import (
	"context"
	"strings"
	"time"

	"github.com/gopcua/opcua"
	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// gopcuaLoops are the goroutines gopcua's server starts in Start and stops
// only when the context it was started with ends. Naming gopcua's private
// functions is the only way to see them: a goroutine that outlives its server
// has no behaviour to observe from here. These assertions fail loud when
// gopcua renames them, and they retire when the upstream fix lands.
var gopcuaLoops = []string{
	"opcua/server.(*Server).monitorConnections",
	"opcua/server.(*Server).acceptAndRegister",
}

// countGopcuaLoops counts the goroutines running one of gopcuaLoops.
func countGopcuaLoops() int {
	count := 0
	for _, g := range faultopcua.Goroutines() {
		for _, fn := range gopcuaLoops {
			if strings.Contains(g, fn) {
				count++
				break
			}
		}
	}
	return count
}

// goroutineIn reports whether a goroutine running fn is in state, as the
// header of its stack names it.
func goroutineIn(fn string, state string) bool {
	for _, g := range faultopcua.Goroutines() {
		header, _, _ := strings.Cut(g, "\n")
		if strings.Contains(g, fn) && strings.Contains(header, state) {
			return true
		}
	}
	return false
}

var _ = Describe("Close", func() {
	// gopcua's server runs its accept and service loops until the context
	// handed to Start ends, and its own Close does not end it, so a server
	// that did not cancel that context would leave both loops behind for
	// the rest of the test binary, one pair per spec.
	It("stops the server's goroutines", func() {
		// The servers of earlier specs have been closed but may still be
		// on their way out. The loops carry nothing that says whose they
		// are, so this server's can only be told apart once none of theirs
		// are left.
		Eventually(countGopcuaLoops, "10s", 10*time.Millisecond).Should(BeZero(),
			"gopcua's server loops from earlier specs are still running, and this spec cannot tell its own from those")

		// A client is connected, so the service loop has served requests
		// and the shutdown has a live channel to tear down.
		srv, client, v := startServer("Flag", true)
		Expect(readValue(client, nodeID(v))).To(BeTrue())
		Expect(countGopcuaLoops()).To(BeNumerically(">=", len(gopcuaLoops)),
			"this spec cannot see gopcua's loops after Start, so it proves nothing")

		Expect(srv.Close()).To(Succeed())

		Eventually(countGopcuaLoops, "10s", 10*time.Millisecond).Should(BeZero(),
			"gopcua's server loops are still running after Close: the server's context was never cancelled")
	})

	// gopcua hands every request to its service loop over a channel with no
	// way out, so a Close that stopped the loop first would leave the
	// queued request's sender blocked, and gopcua's own Close would wait
	// for it until its 10s timeout.
	It("returns while a request is queued behind a held one", func() {
		srv, held, v := startServer("Flag", true)
		queued := connectClient(srv)
		entered := make(chan struct{}, 1)
		srv.Behave(v, faultopcua.Behavior{
			Read: func(_ *faultopcua.Conn) *ua.DataValue {
				select {
				case entered <- struct{}{}:
				default:
				}
				<-srv.Done()
				return faultopcua.Status(ua.StatusBadServerHalted)
			},
		})
		id := nodeID(v)

		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		go func() {
			defer GinkgoRecover()
			_, _ = readWithContext(ctx, held, id)
		}()
		Eventually(entered, "10s").Should(Receive(), "the first read never reached the hook, so nothing was held")

		go func() {
			defer GinkgoRecover()
			_, _ = readWithContext(ctx, queued, id)
		}()
		// The second read is queued once gopcua's goroutine for its
		// connection is waiting to hand it to the service loop, which the
		// held read keeps busy.
		Eventually(func() bool {
			return goroutineIn("opcua/server.(*channelBroker).RegisterConn", "[chan send")
		}, "10s", time.Millisecond).Should(BeTrue(),
			"the second read never queued behind the held one, so Close had nothing to wait on")

		start := time.Now()
		Expect(srv.Close()).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically("<", 5*time.Second),
			"Close waited on a sender the service loop no longer reads")
	})
})

var _ = Describe("discovery", func() {
	// A client that asks for the endpoints before it connects, as the
	// OPC UA input does, connects to the URL it is given, and a URL naming
	// the server's own listener would take it around the proxy, where no
	// cut can reach it.
	It("names the proxy, not the backend", func() {
		srv := faultopcua.New(GinkgoT())
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		Expect(srv.Start(ctx)).To(Succeed())

		eps, err := opcua.GetEndpoints(ctx, srv.Endpoint())
		Expect(err).NotTo(HaveOccurred())
		Expect(eps).NotTo(BeEmpty(),
			"a client that discovers before it connects is told of no endpoint at all")
		for _, ep := range eps {
			Expect(ep.EndpointURL).To(Equal(srv.Endpoint()))
			Expect(ep.Server).NotTo(BeNil())
			Expect(ep.Server.DiscoveryURLs).To(Equal([]string{srv.Endpoint()}))
		}

		servers, err := opcua.FindServers(ctx, srv.Endpoint())
		Expect(err).NotTo(HaveOccurred())
		Expect(servers).To(HaveLen(1))
		Expect(servers[0].DiscoveryURLs).To(Equal([]string{srv.Endpoint()}))
	})
})
