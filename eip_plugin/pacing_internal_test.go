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
	"time"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// connect_pacing_test.go bounds attempt counts, which a flatter curve also
// satisfies, so the curve itself is pinned here: two intervals after the
// first refusal, doubling per further refusal, capped at one minute.
var _ = Describe("refusalPause", func() {
	// one interval is what a dropped session waits; a refusal waits more
	It("waits two poll intervals after the first refusal, not one", func() {
		Expect(refusalPause(time.Second, 1)).To(Equal(2*time.Second),
			"the wait must start at two poll intervals")
	})

	DescribeTable("doubles the wait once per further refusal",
		func(pollRate time.Duration, refusals int, want time.Duration) {
			Expect(refusalPause(pollRate, refusals)).To(Equal(want))
		},
		Entry("the second refusal waits four intervals", time.Second, 2, 4*time.Second),
		Entry("the third waits eight", 250*time.Millisecond, 3, 2*time.Second),
		Entry("the fourth waits sixteen", 250*time.Millisecond, 4, 4*time.Second),
		Entry("a long poll rate doubles too", time.Second, 5, 32*time.Second),
	)

	It("caps the wait at one minute", func() {
		Expect(refusalPause(time.Second, 6)).To(Equal(time.Minute),
			"a wait that reached the cap must come back as the cap, not as the doubled value above it")
		Expect(refusalPause(time.Second, 25)).To(Equal(time.Minute),
			"a long run of refusals must still be retried within a minute")
		Expect(refusalPause(10*time.Second, 3)).To(Equal(time.Minute),
			"a long poll rate must reach the cap too")
	})

	It("does not cap a wait that has not reached the minute", func() {
		Expect(refusalPause(time.Second, 5)).To(Equal(32*time.Second),
			"a wait below the cap must keep doubling")
	})

	// a pollRate of zero or less disables every pause of this input
	It("waits nothing when the poll rate is zero or less", func() {
		Expect(refusalPause(0, 25)).To(BeZero())
		Expect(routePathPause(0)).To(BeZero())
		// a negative rate doubles into a positive wait at 34 refusals,
		// so it must be stopped before the doubling
		Expect(refusalPause(-time.Second, 34)).To(BeZero())
		Expect(routePathPause(-time.Second)).To(BeZero())
	})

	It("waits the cap at once after a route-path refusal", func() {
		Expect(routePathPause(time.Second)).To(Equal(refusalPauseMax))
	})

	// a refusal count far past the cap must not overflow back below it
	It("stays at the cap for a run of refusals that would overflow a doubling", func() {
		Expect(refusalPause(time.Second, 100)).To(Equal(refusalPauseMax))
	})
})

var _ = Describe("routePathRefusalError", func() {
	refused := errors.New("bad status")

	It("names the next attempt when the input waits", func() {
		err := routePathRefusalError(refused, 2, refusalPauseMax, "1,0")
		Expect(err).To(MatchError(ContainSubstring("It has refused 2 times in a row; the next attempt is in one minute.")))
		Expect(err).To(MatchError(ContainSubstring(`check the input's path "1,0" (port and chassis slot)`)))
	})

	// a pollRate of zero disables the wait, so there is no timing to state
	It("leaves the timing out when the input does not wait", func() {
		err := routePathRefusalError(refused, 1, 0, "1,0")
		Expect(err).To(MatchError(ContainSubstring("It has refused 1 time in a row. The controller rejects")))
		Expect(err.Error()).NotTo(ContainSubstring("next attempt"))
	})

	// a device such as a Micro820 is configured with an empty path
	It("words the hint for an empty path", func() {
		err := routePathRefusalError(refused, 1, refusalPauseMax, "")
		Expect(err).To(MatchError(ContainSubstring("the input's path is empty")))
		Expect(err.Error()).NotTo(ContainSubstring(`""`))
	})
})

// Which codes are route-path refusals, and under which general status, is
// pinned here; the end-to-end specs (connect_pacing_test.go) prove what the
// input does with one.
var _ = Describe("routePathRefusal", func() {
	refusal := func(general byte, words ...uint16) error {
		return fmt.Errorf("the controller refused: %w",
			&gologix.CIPError{Code: general, Extended: words})
	}

	DescribeTable("is a route-path refusal only for a route-path reason under a connection failure",
		func(err error, want bool) {
			Expect(routePathRefusal(err)).To(Equal(want))
		},
		Entry("0x01 / 0x0311, invalid port", refusal(0x01, 0x0311), true),
		Entry("0x01 / 0x0312, invalid link address", refusal(0x01, 0x0312), true),
		Entry("0x01 / 0x0315, invalid segment in the connection path", refusal(0x01, 0x0315), true),
		Entry("0x01 / 0x0318, link address to self invalid", refusal(0x01, 0x0318), true),

		// An extended status means something only under its general status:
		// the same word under another one is not a Connection Manager
		// route-path reason.
		Entry("0x0311 under general status 0x02, resource unavailable", refusal(0x02, 0x0311), false),
		Entry("0x0312 under general status 0x1F, vendor specific", refusal(0x1F, 0x0312), false),
		Entry("0x0315 under general status 0x08, service not supported", refusal(0x08, 0x0315), false),
		Entry("0x0318 under general status 0x02, resource unavailable", refusal(0x02, 0x0318), false),

		// These refuse a Forward Open parameter an unconnected read never
		// sends, so they must leave the switch to unconnected messaging open.
		Entry("0x01 / 0x0103, transport class and trigger not supported", refusal(0x01, 0x0103), false),
		Entry("0x01 / 0x0108, invalid connection type", refusal(0x01, 0x0108), false),

		Entry("0x01 / 0x0109, invalid connection size", refusal(0x01, 0x0109), false),
		Entry("0x01 / 0x0109 whose parameter word is 0x0312", refusal(0x01, 0x0109, 0x0312), false),
		Entry("0x01 / 0x0113, out of connections", refusal(0x01, 0x0113), false),
		Entry("0x01 / 0x031C, miscellaneous", refusal(0x01, 0x031C), false),
		Entry("0x01 with no extended status", refusal(0x01), false),
		Entry("an error that carries no CIP status", errors.New("i/o timeout"), false),
	)
})
