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

package s7comm_plugin

import (
	"bytes"
	"log/slog"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

var _ = Describe("correct_counter_timer_reads compatibility flag", func() {
	// parseInput builds the input the way the plugin does: YAML through the
	// s7comm config spec, then the constructor. It returns the transport of
	// each address and the warnings the constructor logged.
	parseInput := func(addresses, compatibilityBlock string) (map[string]int, string) {
		var logs bytes.Buffer
		logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))

		conf, err := configSpec.ParseYAML("tcpDevice: plc.local\naddresses: "+addresses+"\n"+compatibilityBlock, nil)
		ExpectWithOffset(1, err).NotTo(HaveOccurred())

		in, err := newInput(conf, service.MockResources(service.MockResourcesOptUseLogger(logger)))
		ExpectWithOffset(1, err).NotTo(HaveOccurred())

		transports := make(map[string]int, len(in.addresses))
		for _, r := range in.addresses {
			transports[r.address] = r.item.TypeCode
		}
		return transports, logs.String()
	}

	const counterAndTimer = "[C.W5, C.I5, T.W3, T.I3, DB1.W0]"

	It("keeps the Word and Int transports, which read counter 40, when the compatibility block is absent", func() {
		transports, _ := parseInput(counterAndTimer, "")

		Expect(transports).To(Equal(map[string]int{
			"C.W5": typeCodeWord, "C.I5": typeCodeInt,
			"T.W3": typeCodeWord, "T.I3": typeCodeInt,
			"DB1.W0": typeCodeWord,
		}))
	})

	It("keeps the Word and Int transports when the flag is false", func() {
		transports, _ := parseInput(counterAndTimer, "compatibility:\n  correct_counter_timer_reads: false\n")

		Expect(transports).To(Equal(map[string]int{
			"C.W5": typeCodeWord, "C.I5": typeCodeInt,
			"T.W3": typeCodeWord, "T.I3": typeCodeInt,
			"DB1.W0": typeCodeWord,
		}))
	})

	It("reads counters and timers with their own transport when the flag is true", func() {
		transports, _ := parseInput(counterAndTimer, "compatibility:\n  correct_counter_timer_reads: true\n")

		Expect(transports).To(Equal(map[string]int{
			"C.W5": typeCodeCounter, "C.I5": typeCodeCounter,
			"T.W3": typeCodeTimer, "T.I3": typeCodeTimer,
			"DB1.W0": typeCodeWord,
		}))
	})

	It("reads a unified timer address with the timer transport, with or without the flag", func() {
		absent, _ := parseInput("[T3]", "")
		enabled, _ := parseInput("[T3]", "compatibility:\n  correct_counter_timer_reads: true\n")

		Expect(absent).To(Equal(map[string]int{"T3": typeCodeTimer}))
		Expect(enabled).To(Equal(map[string]int{"T3": typeCodeTimer}))
	})

	It("warns once, naming the counter or timer each address reads, when the flag is off", func() {
		_, logs := parseInput("[C.W5, T.W3, C.W0, DB1.W0]", "")

		Expect(strings.Count(logs, "level=WARN")).To(Equal(1))
		Expect(logs).To(ContainSubstring("C.W5 reads counter 40, T.W3 reads timer 24"))
		Expect(logs).To(ContainSubstring("compatibility.correct_counter_timer_reads"))
		Expect(logs).NotTo(ContainSubstring("C.W0"))
	})

	It("does not warn about counter and timer 0, which read the right one either way", func() {
		_, logs := parseInput("[C.W0, T.W0]", "")

		Expect(logs).NotTo(ContainSubstring("level=WARN"))
	})

	It("does not warn when the flag is true", func() {
		_, logs := parseInput("[C.W5, T.W3]", "compatibility:\n  correct_counter_timer_reads: true\n")

		Expect(logs).NotTo(ContainSubstring("level=WARN"))
	})

	It("warns about a counter or timer read as another type, which the flag does not correct, with the flag on or off", func() {
		for _, block := range []string{"", "compatibility:\n  correct_counter_timer_reads: true\n"} {
			transports, logs := parseInput("[C.DW5, T.DI3, C.B0, C.W5]", block)

			Expect(transports["C.DW5"]).To(Equal(typeCodeDWord))
			Expect(logs).To(ContainSubstring("does not change that: C.DW5 reads counter 40, T.DI3 reads timer 24."))
			Expect(logs).NotTo(ContainSubstring("C.B0 reads"))
		}
	})
})

var _ = Describe("compatibility field in the published s7comm schema", func() {
	// configSpec calls compatibilityFlags.Field(), whose description lists
	// the flags declared so far. Nothing in Go orders correctCounterTimerReads
	// before configSpec except their place in input.go, so this walks the
	// registered inputs the way cmd/schema-export does.
	It("exports correct_counter_timer_reads in the s7comm input's schema", func() {
		found := false
		service.GlobalEnvironment().WalkInputs(func(name string, view *service.ConfigView) {
			if name != "s7comm" {
				return
			}
			found = true

			js, err := view.FormatJSON()
			ExpectWithOffset(1, err).NotTo(HaveOccurred())
			ExpectWithOffset(1, string(js)).To(ContainSubstring("correct_counter_timer_reads"))
		})
		Expect(found).To(BeTrue(), "the s7comm input was not found among the registered inputs")
	})
})
