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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/gopcua/opcua/ua"
)

// The arm's own shape, witnessed where the external suite cannot reach: the
// handler itself. The guard spec in publish_test.go scores the client's
// request rate, and a ceiling alone cannot tell a paced client on an armed
// server from any client on an honest one -- an arm that silently stopped
// working would turn this package's guard green for no reason, which is the
// failure doc.go's second assertion exists to prevent. This spec is that
// assertion: it hands the armed handler a Publish request directly and asserts
// the answer is the misbehavior itself, Good and empty at once, and that the
// counter counted the request before the arm decided how to answer it.
var _ = Describe("the arm that answers every Publish at once", func() {
	It("answers a Publish request immediately with a keep-alive", func() {
		srv := New(GinkgoT())
		srv.AnswerPublishesAtOnce()

		// No client, no Start: the armed path needs neither, which is the
		// point -- the answer goes out in the handler's own return, not
		// from a subscription goroutine after a publishing interval.
		req := &ua.PublishRequest{
			RequestHeader: &ua.RequestHeader{RequestHandle: 42},
		}
		resp, err := srv.servePublish(nil, req, 7)
		Expect(err).NotTo(HaveOccurred())
		pub, ok := resp.(*ua.PublishResponse)
		Expect(ok).To(BeTrue(), "the armed server answered a Publish with %T", resp)

		// The keep-alive the spin feeds on: Good, and a NotificationMessage
		// with no NotificationData, the answer a client can learn nothing
		// from and must not treat as data. The handle comes back, the way
		// an honest server's keep-alive echoes it.
		Expect(pub.ResponseHeader.ServiceResult).To(Equal(ua.StatusOK))
		Expect(pub.ResponseHeader.RequestHandle).To(Equal(uint32(42)))
		Expect(pub.NotificationMessage).NotTo(BeNil())
		Expect(pub.NotificationMessage.NotificationData).To(BeEmpty(),
			"the armed server's answer carried data, so it is not the keep-alive stream the guard scores")
		// No subscription exists on this server, so the answer names none.
		Expect(pub.SubscriptionID).To(BeZero())

		// The witness counted the request before the arm decided how to
		// answer it, so it counts what reached the server rather than what
		// the server did with it.
		Expect(srv.PublishRequests()).To(Equal(1),
			"the counter did not count the Publish request the handler just answered")

		// And it counts every one, armed path or not.
		_, err = srv.servePublish(nil, req, 8)
		Expect(err).NotTo(HaveOccurred())
		Expect(srv.PublishRequests()).To(Equal(2))
	})
})
