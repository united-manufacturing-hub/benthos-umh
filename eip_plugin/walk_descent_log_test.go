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

// The fallback warning is the one line the input owes when it falls back to
// unconnected messaging: the controller's reason, the new transport, its
// ceiling and the configured tags. It is written at the switch itself,
// which no poll needs, and once per process: the input falls back at most
// once, so no later line repeats it.
var _ = Describe("the fallback warning at the switch itself", func() {
	// The bot's own path, built with faulteip: two refused Forward Opens
	// descend the walk, then the session registration the unconnected
	// transport needs is refused forever. Ten poll intervals of the
	// connect loop pass without a single poll, and the switch must have
	// left its record anyway.
	It("warns of the switch when the unconnected session cannot register and no poll ever runs", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		forward := srv.RefuseForwardOpen(0x01, 0, 0x031C)
		logs := &logRecords{}
		input := walkInputAt(srv, oneDintTagYAML, logs)

		// pass one and two refuse the Forward Open; the descent happens on
		// the second, and the pass itself still fails
		for range 2 {
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("the controller refused to open a CIP connection")))
		}
		Expect(forward.Count()).To(Equal(2),
			"the Forward Open was not refused exactly twice, so this spec proved nothing")

		// only now does the controller refuse the session registration,
		// which the connected passes already did: from here on the
		// unconnected transport cannot connect, so no poll ever runs
		register := srv.RefuseRegisterSession()
		for range 10 {
			Expect(input.Connect(ctx)).To(MatchError(
				ContainSubstring("refused the session registration")))
		}
		Expect(register.Count()).To(Equal(10),
			"the session registration was not refused on every pass after the descent, so this spec proved nothing")

		// the switch left its warning, with the controller's reason in it,
		// though no poll ever ran
		messages := fallbackWarnings(logs)
		Expect(messages).To(HaveLen(1),
			"no warning said the input switched to unconnected messaging, or it was said more than once")
		Expect(messages[0]).To(ContainSubstring("0x031C"),
			"the warning does not name the controller's status")

		Expect(input.Close(ctx)).To(Succeed())
	})

	// The warning is written once per process, not once per descent: after
	// the fallback the input never tries a CIP connection again, so there
	// is no second descent — but a session loss makes Benthos call Connect
	// again, and each reconnect is another chance to say the switch. A
	// controller that keeps its refusals up must not turn the one warning
	// into one per reconnect.
	It("warns of the fallback exactly once, naming the reason and the tags, across several reconnects", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		srv.RefuseForwardOpen(0x01, 0, 0x031C)
		logs := &logRecords{}
		input := walkInputAt(srv, oneDintTagYAML, logs)

		// two refusals descend the walk, and the warning is on record
		// before any poll ran
		for range 2 {
			Expect(input.Connect(ctx)).To(HaveOccurred())
		}
		Expect(fallbackWarnings(logs)).To(HaveLen(1),
			"the fallback warning was not written at the switch")
		Expect(input.Connect(ctx)).To(Succeed(),
			"the walk did not reach the unconnected transport on the third pass")

		// several session losses, each followed by a reconnect and a poll
		// that delivers
		for range 3 {
			Expect(input.CIP.Disconnect()).To(Succeed())
			Expect(input.Connect(ctx)).To(Succeed(),
				"a reconnect after the fallback did not go straight to the unconnected transport")
			batch, _, err := input.ReadBatch(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(batch).To(HaveLen(1), "the session read nothing, so this spec proved nothing")
		}

		// the one warning, said at the switch, is all the log carries about
		// the transport, and it names the controller's reason and the tags
		messages := fallbackWarnings(logs)
		Expect(messages).To(HaveLen(1),
			"the fallback warning was said more than once, or not at all")
		Expect(messages[0]).To(ContainSubstring("0x031C"),
			"the warning does not name the controller's reason")
		Expect(messages[0]).To(ContainSubstring("dint"),
			"the warning does not name the configured tags")

		Expect(input.Close(ctx)).To(Succeed())
	})
})
