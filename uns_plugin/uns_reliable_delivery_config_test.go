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

package uns_plugin

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/types"
	"github.com/redpanda-data/benthos/v4/public/service"
)

var _ = Describe("uns compatibility routing and config validation", Label("reliable_delivery"), func() {
	// parseAndConstruct goes through the public uns config, which is the only
	// way a user reaches either implementation now that the reliable-delivery
	// engine has no registration of its own.
	parseAndConstruct := func(body string) (service.BatchInput, error) {
		parsed, err := RegisterConfigSpec().ParseYAML(body, nil)
		if err != nil {
			return nil, err
		}
		return newUnsInput(parsed, service.MockResources())
	}

	// reliable prefixes a config with the compatibility flag that selects the
	// new engine.
	reliable := func(body string) string {
		return "compatibility:\n  reliable_delivery: true\n" + body
	}

	DescribeTable("the new engine rejects invalid config",
		func(body string, wantErr types.GomegaMatcher) {
			_, err := parseAndConstruct(reliable(body))
			Expect(err).To(MatchError(wantErr))
		},
		Entry("empty consumer_group is rejected",
			"consumer_group: \"\"\numh_topics: [\".*\"]\n",
			Equal("consumer_group must not be empty: set a name unique to this consumer, for example analytics_reader")),
		Entry("empty broker_address is rejected",
			"broker_address: \" , \"\nconsumer_group: \"g\"\numh_topics: [\".*\"]\n",
			Equal("broker_address must not be empty: set host:port, for example localhost:9092")),
		Entry("kafka_topic '.' is rejected",
			"consumer_group: \"g\"\numh_topics: [\".*\"]\nkafka_topic: \".\"\n",
			Equal(`kafka_topic "." is not a legal Kafka topic name: use 1-249 letters, digits, '.', '_' or '-'`)),
		Entry("kafka_topic '..' is rejected",
			"consumer_group: \"g\"\numh_topics: [\".*\"]\nkafka_topic: \"..\"\n",
			Equal(`kafka_topic ".." is not a legal Kafka topic name: use 1-249 letters, digits, '.', '_' or '-'`)),
		Entry("illegal kafka_topic (contains colon) is rejected",
			"consumer_group: \"g\"\numh_topics: [\".*\"]\nkafka_topic: \"a:b\"\n",
			Equal(`kafka_topic "a:b" is not a legal Kafka topic name: use 1-249 letters, digits, '.', '_' or '-'`)),
		Entry("empty umh_topics element is rejected (an empty pattern wraps to (?:) matching every key)",
			"consumer_group: \"g\"\numh_topics: [\".*\", \"\"]\n",
			ContainSubstring("umh_topics pattern at index 1 must not be empty or whitespace-only")),
		Entry("whitespace-only umh_topics element is rejected (it would compile and match no UNS topic)",
			"consumer_group: \"g\"\numh_topics: [\" \"]\n",
			Equal("umh_topics pattern at index 0 must not be empty or whitespace-only (an empty pattern matches every key)")),
		Entry("invalid umh_topics regex is rejected",
			"consumer_group: \"g\"\numh_topics: [\"[\"]\n",
			ContainSubstring("invalid umh_topics pattern at index 0:")),
	)

	It("builds the new engine when the flag is true", func() {
		in, err := parseAndConstruct(reliable("consumer_group: \"g\"\numh_topics: [\".*\"]\n"))
		Expect(err).NotTo(HaveOccurred())
		Expect(in).To(BeAssignableToTypeOf(&reliableDeliveryInput{}))
	})

	DescribeTable("the legacy implementation is selected unless the flag is explicitly true",
		func(body string) {
			in, err := parseAndConstruct(body)
			Expect(err).NotTo(HaveOccurred())
			Expect(in).To(BeAssignableToTypeOf(&UnsInput{}),
				"a config without an explicit reliable_delivery: true must keep the previous behavior")
		},
		Entry("no compatibility block", "consumer_group: \"g\"\numh_topics: [\".*\"]\n"),
		Entry("empty compatibility block", "compatibility: {}\nconsumer_group: \"g\"\numh_topics: [\".*\"]\n"),
		Entry("flag explicitly false", "compatibility:\n  reliable_delivery: false\nconsumer_group: \"g\"\numh_topics: [\".*\"]\n"),
		Entry("only an unknown key", "compatibility:\n  some_retired_flag: true\nconsumer_group: \"g\"\numh_topics: [\".*\"]\n"),
	)

	It("rejects a non-boolean value for the flag", func() {
		_, err := parseAndConstruct("compatibility:\n  reliable_delivery: \"yes\"\nconsumer_group: \"g\"\n")
		Expect(err).To(MatchError(ContainSubstring("reliable_delivery")))
	})

	// The uns defaults - consumer_group: uns_plugin from the schema, the
	// umh_topics: ".*" fallback from ParseFromBenthos - mean configs the
	// preview plugin rejected are now accepted. Preserving them is what
	// ENG-8183 requires, so each entry also asserts the effective values
	// the engine is built from, not just the engine type.
	DescribeTable("uns defaults survive routing to the new engine",
		func(body string, wantConsumerGroup string, wantUmhTopics []string) {
			in, err := parseAndConstruct(reliable(body))
			Expect(err).NotTo(HaveOccurred())
			Expect(in).To(BeAssignableToTypeOf(&reliableDeliveryInput{}))

			// Parse the config the way newUnsInput does and check the
			// defaults the engine is built from.
			parsed, err := RegisterConfigSpec().ParseYAML(reliable(body), nil)
			Expect(err).NotTo(HaveOccurred())
			cfg, err := ParseFromBenthos(parsed, service.MockResources().Logger())
			Expect(err).NotTo(HaveOccurred())
			Expect(cfg.consumerGroup).To(Equal(wantConsumerGroup))
			Expect(cfg.umhTopics).To(Equal(wantUmhTopics))
		},
		Entry("no umh_topics falls back to the uns default of .*",
			"consumer_group: \"g\"\n", "g", []string{".*"}),
		Entry("an empty umh_topics list falls back to the same default",
			"consumer_group: \"g\"\numh_topics: []\n", "g", []string{".*"}),
		Entry("no consumer_group falls back to the uns default",
			"umh_topics: [\".*\"]\n", "uns_plugin", []string{".*"}),
	)
})
