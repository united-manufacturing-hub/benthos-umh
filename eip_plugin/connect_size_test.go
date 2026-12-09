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

package eip_plugin_test

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The connection size drops only when the size is the problem. A Large
// Forward Open failure demotes the client to the standard size, 511 bytes,
// only on extended status 0x0109, invalid connection size, or general
// status 0x08, service not supported, which means the controller does not
// implement the optional Large Forward Open. Every other failure ends the
// connect with the controller's own error, so a transport error, a timeout
// or an unrelated refusal costs one Forward Open per attempt and never
// lowers the size the next attempt asks for: a customer whose network blips
// once at startup keeps the full payload size instead of running at an
// eighth of it until the process restarts, with nothing saying so.

var _ = Describe("ethernetip input against a PLC whose refusal is not about the connection size", func() {
	DescribeTable("sends one Large Forward Open per refused connect, on every reconnect, and reports the controller's own reason",
		func(ctx SpecContext, arm func(*faulteip.Server) *faulteip.Fault, shown string) {
			srv := faulteip.New(GinkgoT())
			refuse := arm(srv)
			input := inputAt(srv)
			// the retry loop paces refused passes by the poll interval,
			// doubled per pass, so a short one keeps this spec quick
			input.PollRate = pacedPollRate

			for attempt := 1; attempt <= 3; attempt++ {
				err := input.Connect(ctx)
				Expect(err).To(MatchError(ContainSubstring(shown)),
					"attempt %d: the input did not report the controller's own reason", attempt)

				c := lastConn(srv, attempt)
				Expect(c.LargeForwardOpens()).To(Equal(1),
					"attempt %d: the connect did not ask for the Large connection size", attempt)
				Expect(c.ForwardOpens()).To(BeZero(),
					"attempt %d: a refusal that is not about the size was answered with a second Forward Open at the standard size", attempt)
				Expect(refuse.Count()).To(Equal(attempt),
					"attempt %d: the refusal did not answer the one Forward Open of this attempt, so this spec proved nothing", attempt)
			}

			// a controller that stops refusing must be asked for the Large
			// connection size again: no demotion ever fired, so the size the
			// input asks for never dropped
			refuse.Disarm()
			Expect(input.Connect(ctx)).To(Succeed(), "the input did not connect once the PLC accepted")
			c := newestConn(srv, 4)
			Expect(c.LargeForwardOpens()).To(Equal(1),
				"a refusal that is not about the size left the input at the standard connection size")
			Expect(c.ForwardOpens()).To(BeZero())
			Expect(c.CIPConnections()).To(Equal(1))

			Expect(input.Close(ctx)).To(Succeed())
		},
		// The extended status is the first additional status word; the words
		// after it are its parameters (CIP Volume 1, Connection Manager
		// error codes), so a 0x0109 in the second word is a parameter value,
		// not a size refusal. The controller opens the standard Forward
		// Open, so a client that demoted on the second word would connect
		// and fail this row.
		Entry("the Large Forward Open refused with 0x0100 and a parameter word of 0x0109",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseLargeForwardOpen(0x01, 0, 0x0100, 0x0109) },
			"general status 0x01 (connection failure), additional status 0x0100 0x0109"),
		// A controller can refuse with a general status alone and no
		// additional status word. The client reads the first additional
		// word only when the reply carried one, so such a refusal is an
		// error like any other; a client that read the word regardless
		// would panic on the empty list.
		Entry("the Large Forward Open refused with general status 0x16, no additional status word",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseLargeForwardOpen(0x16, 0) },
			"general status 0x16 (object does not exist)"),
	)
})

var _ = Describe("ethernetip input against a PLC that refuses the Large Forward Open for its size", func() {
	// Extended status 0x0109, invalid connection size, and general status
	// 0x08, service not supported, are the two answers that say the large
	// size is the problem, so they are also the only two that demote: the
	// client retries at 511 bytes inside the same connect, and stays there,
	// so a controller that serves only the standard size is not asked for
	// the Large one on every reconnect for the life of the process. The
	// client does not read the size a 0x0109 offers; it always retries at
	// 511.
	DescribeTable("demotes to the standard size inside the connect and stays demoted across reconnects",
		func(ctx SpecContext, arm func(*faulteip.Server) *faulteip.Fault) {
			srv := faulteip.New(GinkgoT())
			refuse := arm(srv)
			input := inputAt(srv)

			Expect(input.Connect(ctx)).To(Succeed(),
				"a size refusal of the Large Forward Open is not a refused connection")
			first := newestConn(srv, 1)
			Expect(first.LargeForwardOpens()).To(Equal(1))
			Expect(first.ForwardOpens()).To(Equal(1),
				"a size refusal must still be retried at the standard size inside the same connect")
			Expect(first.CIPConnections()).To(Equal(1))

			Expect(input.Close(ctx)).To(Succeed())
			Expect(input.Connect(ctx)).To(Succeed())
			second := newestConn(srv, 2)
			Expect(second.LargeForwardOpens()).To(BeZero(),
				"the demotion is not sticky: a reconnect asked for the Large connection size again")
			Expect(second.ForwardOpens()).To(Equal(1))
			Expect(second.CIPConnections()).To(Equal(1))
			Expect(refuse.Count()).To(Equal(1),
				"the size refusal fired again, so the demotion did not survive the reconnect")

			Expect(input.Close(ctx)).To(Succeed())
		},
		// a Large Forward Open refused with 0x0109 carries the largest
		// connection size the controller supports in the next word (CIP
		// Volume 1, Connection Manager error codes), here 0x01FF, 511 bytes,
		// so the controller accepts the standard retry
		Entry("extended status 0x0109, invalid connection size",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseLargeForwardOpen(0x01, 0, 0x0109, 0x01FF) }),
		Entry("general status 0x08, service not supported",
			func(s *faulteip.Server) *faulteip.Fault { return s.RefuseLargeForwardOpen(0x08, 0) }),
	)
})
