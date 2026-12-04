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

// A reconnect rebuilds the session without logging anything, so the only
// evidence of one is a new dial on the server.
// autoReconnect is this change's compatibility flag, so a config that does
// not mention it has to keep the behaviour every bridge has today. The
// handbook's rule is that a missing flag always means the old behaviour, and
// the old behaviour is reconnecting: until this pull request the option was
// only passed when the field was true, so gopcua's own default reconnected
// whatever the config said. Parsing is what decides that, so the pin is here
// rather than on a live connection.
var _ = Describe("a config that does not mention autoReconnect", func() {
	It("reconnects, because a missing compatibility flag keeps the old behaviour", func() {
		conf, err := OPCUAConnectionConfigSpec.ParseYAML(`
endpoint: "opc.tcp://127.0.0.1:50000"
nodeIDs: []
`, nil)
		Expect(err).NotTo(HaveOccurred())

		conn, err := ParseConnectionConfig(conf, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
		Expect(conn.AutoReconnect).To(BeTrue(),
			"a config that never names autoReconnect stopped reconnecting, which is the behaviour change this flag exists to prevent")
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
		// Cut releases the client from inside the hook, so the read above
		// returns while the hook is still running. hits is written before the
		// cut and cutDone after it, so waiting on cutDone is what makes
		// anything the hook recorded after the cut safe to read.
		//
		// Neither assertion below needs that today: hits is written before
		// the cut, and Cuts is interlocked by the proxy's own lock. The wait
		// is here so that an assertion added after the cut is safe by
		// construction rather than by whoever adds it noticing.
		Expect(hits.Load()).To(BeNumerically(">", 0), "the session-dropping hook never ran")
		Eventually(cutDone, "5s").Should(Receive(), "the session-dropping hook never finished")
		Expect(srv.Cuts()).To(BeNumerically(">", 0), "the server dropped no connection")

		// gopcua's first redial after a drop is immediate.
		Consistently(srv.Dials, 1500*time.Millisecond, 100*time.Millisecond).
			Should(Equal(dialsAfterConnect), "the client redialled")
	})
})
