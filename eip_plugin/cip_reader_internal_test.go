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

package eip_plugin

import (
	"log/slog"
	"time"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs pin gologixClient's session-handle reset: a Connect on a
// connected client must not clear the live session's handle, which every
// later request on that session carries. EIPInput never reaches that case,
// because its Connect returns early on a connected client, so the spec
// calls gologixClient directly.
var _ = Describe("gologixClient", func() {
	It("keeps the live session's handle when Connect is refused because the client is already connected", func() {
		srv := faulteip.New(GinkgoT())
		path, err := gologix.ParsePath("1,0")
		Expect(err).NotTo(HaveOccurred())
		client := gologixClient{gologix.NewClient(srv.Host())}
		client.Controller = gologix.Controller{IpAddress: srv.Host(), Port: srv.Port(), Path: path}
		client.Logger = slog.New(slog.DiscardHandler)

		Expect(client.Connect()).To(Succeed())
		Expect(client.Connect()).To(MatchError("already connected"))

		c := srv.Conns()[0]
		Consistently(c.ClosedByClient()).WithTimeout(300*time.Millisecond).ShouldNot(BeClosed(),
			"a refused second Connect closed the working socket")
		Expect(client.Connected()).To(BeTrue())
		Expect(c.Handle()).NotTo(BeZero(), "the server never registered the session, so this spec proved nothing")
		Expect(client.SessionHandle).To(Equal(c.Handle()), "a refused second Connect cleared the live session's handle")

		Expect(client.Disconnect()).To(Succeed())
		Expect(c.ForwardCloses()).To(Equal(1), "the Forward Close on the live session was not answered")
		Expect(c.StaleHandleRequests()).To(BeZero(), "a request did not carry the live session's handle")
		Eventually(c.ClosedByClient()).WithTimeout(2 * time.Second).Should(BeClosed())
	})
})
