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
	"log/slog"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

// The landing messages are owed to a poll: the first that delivers
// (landingMessage) or a whole climb interval of polls that deliver nothing
// (emptyLandingMessage). These specs pin the record of the switch itself,
// which the walk writes at the descent, because a poll is not guaranteed to
// ever run: a controller that refuses Forward Open twice has already
// descended the walk, and if it then refuses the session registration on
// the unconnected transport forever — a failure without a CIP status, so it
// neither counts as a refusal nor paces the loop — no poll completes and
// neither landing message ever fires. Without the descent's own line, the
// transport changed and nothing in the log, in the returned error or in a
// metric said so.
var _ = Describe("the walk's record of the switch itself", func() {
	// The bot's own path, built with faulteip: two refused Forward Opens
	// descend the walk, then the session registration the unconnected
	// transport needs is refused forever. Ten poll intervals of the
	// connect loop pass without a single poll, and the switch must have
	// left a record anyway — at any level, since the landing warnings are
	// owed to a poll that never comes.
	It("says the switch when the unconnected session cannot register and no poll ever runs", func(ctx SpecContext) {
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

		// the switch left a record, with the controller's reason in it,
		// though no poll ever ran; the landing warnings, which need a
		// poll, stay silent in this path
		Expect(descentRecords(logs, slog.LevelInfo)).To(HaveLen(1),
			"no log line of any level said the input switched to unconnected messaging")
		Expect(descentRecords(logs, slog.LevelInfo)[0]).To(ContainSubstring("0x031C"),
			"the record of the switch does not name the controller's status")
		Expect(landings(logs)).To(BeEmpty(),
			"a landing warning fired without a poll delivering or a climb interval passing")

		Expect(input.Close(ctx)).To(Succeed())
	})

	// The record is written at the descent, before any poll, and it is not
	// a warning: the landing warning stays the one warning per switch,
	// said on the first poll that delivers (the PR's own wording). The
	// descent's line says only that the transport changed and what the
	// next connect does.
	It("says the switch as soon as it happens, and leaves the landing warning to the first poll that delivers", func(ctx SpecContext) {
		srv := faulteip.New(GinkgoT())
		serveDint(srv)
		srv.RefuseForwardOpen(0x01, 0, 0x031C)
		logs := &logRecords{}
		input := walkInputAt(srv, oneDintTagYAML, logs)

		for range 2 {
			Expect(input.Connect(ctx)).To(HaveOccurred())
		}

		// the switch is on record before any poll runs, with the
		// controller's reason in it
		Expect(descentRecords(logs, slog.LevelInfo)).To(HaveLen(1),
			"the descent said nothing about the switch, or said it more than once")
		Expect(descentRecords(logs, slog.LevelInfo)[0]).To(ContainSubstring("0x031C"),
			"the record of the switch does not name the controller's status")

		// the landing warning is still owed, and fires on the first poll
		// that delivers, exactly once, as before
		Expect(input.Connect(ctx)).To(Succeed())
		batch, _, err := input.ReadBatch(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		Expect(landings(logs)).To(HaveLen(1),
			"the landing warning did not fire once on the first poll that delivers")
		Expect(landings(logs)[0]).To(ContainSubstring("reading over unconnected messaging"),
			"the landing warning's own wording changed")
		Expect(descentRecords(logs, slog.LevelInfo)).To(HaveLen(1),
			"a poll that delivers said the switch a second time")

		Expect(input.Close(ctx)).To(Succeed())
	})
})
