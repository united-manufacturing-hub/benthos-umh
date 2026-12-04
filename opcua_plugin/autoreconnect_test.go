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

package opcua_plugin

import (
	"context"
	"time"

	"github.com/gopcua/opcua/ua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/opcua_plugin/internal/faultopcua"
)

// A config that never names autoReconnect reconnects; only an explicit false
// turns it off. Parsing decides the default, so these specs go through
// ParseYAML rather than build an OPCUAConnection directly.
var _ = Describe("a config that does not mention autoReconnect", func() {
	It("defaults to reconnecting", func() {
		conf, err := OPCUAConnectionConfigSpec.ParseYAML(`
endpoint: "opc.tcp://127.0.0.1:50000"
nodeIDs: []
`, nil)
		Expect(err).NotTo(HaveOccurred())

		conn, err := ParseConnectionConfig(conf, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
		Expect(conn.AutoReconnect).To(BeTrue(),
			"a config without autoReconnect does not reconnect")
	})

	It("stops reconnecting only when the config says so", func() {
		conf, err := OPCUAConnectionConfigSpec.ParseYAML(`
endpoint: "opc.tcp://127.0.0.1:50000"
nodeIDs: []
autoReconnect: false
`, nil)
		Expect(err).NotTo(HaveOccurred())

		conn, err := ParseConnectionConfig(conf, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
		Expect(conn.AutoReconnect).To(BeFalse(), "an explicit opt-out was ignored")
	})
})

// A reconnect rebuilds the session without logging anything, so the only
// evidence of one is a new dial on the server.
var _ = Describe("autoReconnect: false", func() {
	It("does not redial after the server drops the session", func(ctx SpecContext) {
		// New registers its own Close with the spec's cleanup.
		srv := faultopcua.New(GinkgoT())
		flag := srv.AddVariable("Flag", true)
		Expect(srv.Start(ctx)).To(Succeed())

		conn := &OPCUAConnection{
			Endpoint:      srv.Endpoint(),
			Insecure:      true,
			DirectConnect: true,
			AutoReconnect: false,
			Log:           service.MockResources().Logger(),
		}
		Expect(conn.connect(ctx)).To(Succeed())
		DeferCleanup(func() { _ = conn.Close(context.Background()) })

		dialsAfterConnect := srv.Dials()
		Expect(dialsAfterConnect).To(BeNumerically(">", 0), "the server saw no dial")

		hook, hits, cutDone := cutHook()
		srv.Behave(flag, hook)
		id, err := ua.ParseNodeID(flag.ID())
		Expect(err).NotTo(HaveOccurred())
		readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = conn.Client.Read(readCtx, &ua.ReadRequest{
			NodesToRead: []*ua.ReadValueID{{NodeID: id, AttributeID: ua.AttributeIDValue}},
		})
		cancel()
		Expect(hits.Load()).To(BeNumerically(">", 0), "the session-dropping hook never ran")
		// The read returns while the hook is still running; see cutHook.
		Eventually(cutDone, "5s").Should(Receive(), "the session-dropping hook never finished")
		Expect(srv.Cuts()).To(BeNumerically(">", 0), "the server dropped no connection")

		// gopcua's first redial after a drop is immediate.
		Consistently(srv.Dials, 1500*time.Millisecond, 100*time.Millisecond).
			Should(Equal(dialsAfterConnect), "the client redialled")
	})
})
