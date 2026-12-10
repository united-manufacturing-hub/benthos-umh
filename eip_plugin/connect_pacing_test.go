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
	"context"
	"fmt"
	"net"
	"time"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// These specs pin the pacing of connect retries after a refused Forward
// Open. The wait happens inside Connect, so they bound the number of
// attempts in a window, not the spacing between them, which a loaded runner
// would flake on.

// pacedPollRate is short, so the doubled waits stay cheap, yet long enough
// that a paced and an unpaced loop differ by an order of magnitude.
const pacedPollRate = 200 * time.Millisecond

// slowPollRate is much longer than an unpaced connect, so a wrongly paced
// one cannot hide in the measurement slack.
const slowPollRate = 5 * time.Second

// The route-path hint and the unconnected hint follow the refused
// Forward Open's own sentence with different advice, so a spec that
// wants to catch a reworded message has to name which advice it expects.
// One constant, matching only the opener they share, cannot tell them
// apart.
const (
	// refusedOpener opens both refusal errors, so it is lowercase by Go's
	// convention for an error string.
	refusedOpener = "the controller refused to open a CIP connection"
	// refusedSentence is unconnectedHint's first sentence, appended after
	// the refused Forward Open's own text, so it is capitalised.
	refusedSentence = "If it refuses every connection, it may still be readable without one: set messagingMode: unconnected"
)

var _ = Describe("ethernetip input's retry loop against a controller that refuses", func() {
	// 0x0113 and 0x0100 clear on their own, so the input keeps asking, but
	// a bounded number of times; an unpaced loop dials as fast as the round
	// trip allows.
	DescribeTable("paces the retries after a refusal, and keeps retrying",
		func(ctx SpecContext, code uint16) {
			srv := faulteip.New(GinkgoT())
			refuse := srv.RefuseForwardOpen(0x01, 0, code)
			input := inputAt(srv)
			input.PollRate = pacedPollRate

			const window = 4 * time.Second
			deadline := time.Now().Add(window)
			first := true
			for time.Now().Before(deadline) {
				err := input.Connect(ctx)
				Expect(err).To(HaveOccurred())
				if first {
					Expect(err.Error()).To(ContainSubstring(refusedSentence),
						"the controller's refusal must stay in the error")
					Expect(err.Error()).To(ContainSubstring("messagingMode: unconnected"),
						"the error must name unconnected messaging")
					first = false
				}
			}
			Expect(refuse.Fired()).To(BeTrue(), "the refusal never fired, so this spec proved nothing")

			attempts := len(srv.Conns())
			Expect(attempts).To(BeNumerically("<=", 6),
				"the input retried a refusing controller faster than its pacing allows")
			Expect(attempts).To(BeNumerically(">=", 3),
				"the input stopped retrying a refusal that clears on its own")
		},
		Entry("0x0113, out of connections", uint16(0x0113)),
		Entry("0x0100, connection in use or duplicate Forward Open", uint16(0x0100)),
	)

	// A route-path refusal waits one minute before the next attempt, names
	// the path instead of unconnected messaging, and counts the refusals.
	DescribeTable("retries a route-path refusal once a minute and points at the path",
		func(ctx SpecContext, code uint16) {
			srv := faulteip.New(GinkgoT())
			refuse := srv.RefuseForwardOpen(0x01, 0, code)
			input := inputAt(srv)
			input.PollRate = pacedPollRate
			// only the error text reads Path; the hint quotes it
			input.Path = "1,0"

			err := input.Connect(ctx)
			Expect(err).To(HaveOccurred())
			Expect(refuse.Count()).To(Equal(1), "the refusal did not answer the Forward Open, so this spec proved nothing")
			Expect(err.Error()).To(ContainSubstring(refusedOpener))
			Expect(err.Error()).To(ContainSubstring(fmt.Sprintf("0x%04X", code)),
				"the error must show the extended status")
			Expect(err.Error()).To(ContainSubstring("It has refused 1 time in a row"),
				"the error must carry the count of refusals")
			Expect(err.Error()).To(ContainSubstring("the next attempt is in one minute"))
			Expect(err.Error()).To(ContainSubstring(`check the input's path "1,0" (port and chassis slot)`),
				"the error must point at the configured connection path")
			Expect(err.Error()).NotTo(ContainSubstring("messagingMode: unconnected"),
				"unconnected messaging sends the same path, so the error must not suggest it")

			// the next attempt sits out the minute, so a short window sees
			// no further connection, and the wait must end with the
			// context instead of holding a shutdown for the minute
			attemptCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			start := time.Now()
			Expect(input.Connect(attemptCtx)).To(MatchError(context.DeadlineExceeded))
			Expect(time.Since(start)).To(BeNumerically("<", 5*time.Second),
				"the refusal wait ignored the context")
			Expect(srv.Conns()).To(HaveLen(1),
				"the input asked the controller again within a minute of a route-path refusal")

			Expect(input.Close(ctx)).To(Succeed())
		},
		Entry("0x0311, port not available", uint16(0x0311)),
		Entry("0x0312, link address not valid", uint16(0x0312)),
		Entry("0x0315, invalid segment in connection path", uint16(0x0315)),
		Entry("0x0318, link address to self invalid", uint16(0x0318)),
	)

	// The extended status is the first additional word, and only under
	// general status 0x01; a parameter word or another general status that
	// holds 0x0311 or 0x0312 is no route-path refusal.
	DescribeTable("treats a refusal as route-path only for general status 0x01 and the first additional word",
		func(ctx SpecContext, status byte, additional []uint16, shown string, forwardOpens int) {
			srv := faulteip.New(GinkgoT())
			refuse := srv.RefuseForwardOpen(status, 0, additional...)
			input := inputAt(srv)
			input.PollRate = pacedPollRate

			err := input.Connect(ctx)
			Expect(err).To(MatchError(ContainSubstring(shown)))
			Expect(err.Error()).To(ContainSubstring("messagingMode: unconnected"))
			Expect(err.Error()).NotTo(ContainSubstring("rejects the connection path"),
				"the input took a refusal for a route-path refusal")

			// paced by two poll intervals, not a minute: the controller is
			// asked again
			Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(shown)))
			Expect(refuse.Count()).To(Equal(forwardOpens), "the second attempt did not reach the controller, so this spec proved nothing")
			Expect(srv.Conns()).To(HaveLen(2), "the input waited a minute on a refusal that is not route-path")

			Expect(input.Close(ctx)).To(Succeed())
		},
		// 0x0109 makes gologix retry at the standard size in the same
		// connect and keep that size, so the second attempt sends only the
		// standard Forward Open: three in all. Any other refusal is one
		// Forward Open per attempt.
		Entry("0x0109 whose parameter word is 0x0312", byte(0x01), []uint16{0x0109, 0x0312}, "0x0109", 3),
		Entry("general status 0x0C with first word 0x0311", byte(0x0C), []uint16{0x0311}, "0x0311", 2),
	)

	// The count resets when the controller grants the connect, so a later
	// route-path refusal reports 1 time, not 3.
	It("resets the count when the controller grants the connect", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		input := inputAt(srv)
		input.PollRate = pacedPollRate

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(refusedSentence)))
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(refusedSentence)))

		refuse.Disarm()
		Expect(input.Connect(ctx)).To(Succeed(), "the input did not connect to a controller that stopped refusing")
		Expect(input.Close(ctx)).To(Succeed())

		srv.RefuseForwardOpen(0x01, 0, 0x0311)
		err := input.Connect(ctx)
		Expect(err).To(MatchError(ContainSubstring("It has refused 1 time in a row")),
			"a granted connect must reset the count")
		Expect(err.Error()).NotTo(ContainSubstring("3 times"))

		Expect(input.Close(ctx)).To(Succeed())
	})

	// A granted connect resets the count even when the device-properties
	// read after it drops the session: the controller did not refuse.
	It("resets the count on a granted connect whose device-properties read drops", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		input := inputAt(srv)
		input.PollRate = pacedPollRate

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(refusedSentence)))
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(refusedSentence)))
		refuse.Disarm()

		drop := srv.DropOnGetAttribute()
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("lost connection while reading device properties")))
		Expect(drop.Count()).To(Equal(1), "the server never dropped the session, so this spec proved nothing")
		drop.Disarm()

		srv.RefuseForwardOpen(0x01, 0, 0x0311)
		err := input.Connect(ctx)
		Expect(err).To(MatchError(ContainSubstring("It has refused 1 time in a row")),
			"a granted connect must reset the count, even when the session drops after it")
		Expect(err.Error()).NotTo(ContainSubstring("3 times"))

		Expect(input.Close(ctx)).To(Succeed())
	})

	// A dial failure between two refusals neither resets the count nor
	// sets a wait of its own.
	It("keeps counting across a dial failure, and does not pace the dial failure", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		refuse := srv.RefuseForwardOpen(0x01, 0, 0x0100)
		input := inputAt(srv)
		input.PollRate = pacedPollRate

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring(refusedSentence)))
		Expect(input.Close(ctx)).To(Succeed())
		refuse.Disarm()
		srv.RefuseForwardOpen(0x01, 0, 0x0311)

		// the client is built once from Controller, so a fresh one dials the
		// closed port
		input.Controller = closedController()
		input.CIP = nil
		// a wait set by the dial failure would be at least this long
		input.PollRate = slowPollRate
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot connect to controller")))

		input.Controller = controllerAt(srv.Host(), srv.Port())
		input.CIP = nil
		start := time.Now()
		err := input.Connect(ctx)
		Expect(time.Since(start)).To(BeNumerically("<", input.PollRate),
			"the input paced the attempt after a dial failure")
		Expect(err).To(MatchError(ContainSubstring("It has refused 2 times in a row")),
			"a dial failure must neither reset nor add to the count")

		Expect(input.Close(ctx)).To(Succeed())
	})
})

// closedController is a controller whose every dial the kernel refuses. A
// listener holds the port on 127.0.0.1 and the controller dials it at
// 127.0.0.2, where nothing listens: the whole 127/8 is loopback, so the dial
// is refused at once, by construction. The listener stays bound until the
// spec ends — a closed one frees the port, and another listener in a
// parallel suite can take it in the gap and answer the dial.
func closedController() *gologix.Controller {
	GinkgoHelper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	GinkgoT().Cleanup(func() { Expect(ln.Close()).To(Succeed()) })
	addr := ln.Addr().(*net.TCPAddr)

	return controllerAt("127.0.0.2", uint(addr.Port))
}

var _ = Describe("ethernetip input's retry loop during a plant restart", func() {
	// When the bridge and the PLC boot together, the first connects fail
	// without a CIP status. None of these failures may pace the next
	// attempt: each row fails one connect, then times the next.
	It("does not pace a failed dial", func(ctx SpecContext) {
		input := inputFor(closedController())
		input.PollRate = slowPollRate

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot connect to controller")))
		start := time.Now()
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot connect to controller")))
		Expect(time.Since(start)).To(BeNumerically("<", input.PollRate),
			"the input paced a connect that failed without a CIP status")
	})

	It("does not pace a RegisterSession failure", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		srv.NeverAnswerRegisterSession()
		input := inputAt(srv)
		input.PollRate = slowPollRate

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot get connect response")))
		start := time.Now()
		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("cannot get connect response")))
		Expect(time.Since(start)).To(BeNumerically("<", input.PollRate),
			"the input paced a connect that failed without a CIP status")
	})

	It("does not pace a dropped device-properties read after a granted Forward Open", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		drop := srv.DropOnGetAttribute()
		input := inputAt(srv)
		input.PollRate = slowPollRate

		Expect(input.Connect(ctx)).To(MatchError(ContainSubstring("lost connection while reading device properties")))
		Expect(drop.Count()).To(Equal(1), "the server never dropped the session, so this spec proved nothing")
		start := time.Now()
		Expect(input.Connect(ctx)).To(Succeed())
		Expect(time.Since(start)).To(BeNumerically("<", input.PollRate),
			"the input paced a connect that failed without a CIP status")
	})
})
