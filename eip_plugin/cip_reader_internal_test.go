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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs pin the two cases in which gologixClient must not close the
// socket: a Connect on a connected client, and a failed dial. EIPInput never
// reaches the first, because its Connect returns early on a connected
// client, so the spec calls gologixClient directly.
var _ = Describe("gologixClient", func() {
	It("keeps the live socket when Connect is refused because the client is already connected", func() {
		srv := faulteip.New(GinkgoT())
		path, err := gologix.ParsePath("1,0")
		Expect(err).NotTo(HaveOccurred())
		client := gologixClient{gologix.NewClient(srv.Host())}
		client.Controller = gologix.Controller{IpAddress: srv.Host(), Port: srv.Port(), Path: path}
		client.Logger = slog.New(slog.DiscardHandler)

		Expect(client.Connect()).To(Succeed())
		Expect(client.Connect()).To(MatchError("already connected"))

		c := srv.TCPConnections()[0]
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

	// The first entry builds gologix's dial error by hand. The spec "returns
	// the dial error without panicking when nothing listens on the port"
	// checks the error gologix really returns, and panics if dialFailed
	// stops matching it.
	DescribeTable("dialFailed tells a failed dial from other errors",
		func(err error, want bool) {
			Expect(dialFailed(err)).To(Equal(want))
		},
		Entry("gologix's wrapped dial error", fmt.Errorf("cannot connect to controller: %w",
			&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}), true),
		Entry("a read error on an open socket", fmt.Errorf("problem reading header from socket: %w",
			&net.OpError{Op: "read", Net: "tcp", Err: errors.New("i/o timeout")}), false),
		Entry("a CIP status", errors.New("bad status on response status: Connection failure"), false),
	)
})
