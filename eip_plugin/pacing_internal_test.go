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

// The route-path codes and the general status they need are pinned by the
// end-to-end specs: connect_pacing_test.go walks a route-path refusal of
// each code, its general-status table holds the rule that the extended
// status is the first additional word under general status 0x01, and
// walk_test.go proves the input descends on 0x0113 and 0x031C. The rows
// here cover the codes no end-to-end spec exercises.
var _ = Describe("routePathRefusal", func() {
	refusal := func(general byte, words ...uint16) error {
		return fmt.Errorf("the controller refused: %w",
			&gologix.CIPError{Code: general, Extended: words})
	}

	DescribeTable("is not a route-path refusal for the codes no end-to-end spec exercises",
		func(err error, want bool) {
			Expect(routePathRefusal(err)).To(Equal(want))
		},
		// These refuse a Forward Open parameter an unconnected read never
		// sends, so they must leave the switch to unconnected messaging open.
		Entry("0x01 / 0x0103, transport class and trigger not supported", refusal(0x01, 0x0103), false),
		Entry("0x01 / 0x0108, invalid connection type", refusal(0x01, 0x0108), false),

		// no end-to-end spec refuses a Forward Open with 0x01 alone
		Entry("0x01 with no extended status", refusal(0x01), false),
	)
})
