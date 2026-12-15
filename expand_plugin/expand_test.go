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

package expand_plugin

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0            = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	checkweigher1 = "umh.v1.acme.cologne.packaging.checkweigher-1"
	checkweigher2 = "umh.v1.acme.cologne.packaging.checkweigher-2"
	batchTag      = "._raw.batch"
	readingTag    = "._expanded.reading"
)

var batchReadings = ExpandConfig{Events: "_raw.batch", Field: "readings", Output: "_expanded.reading"}

// batch builds a relational payload whose readings are the JSON in readings.
func batch(ms int64, readings string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"readings":%s}`, ms, readings))
}

// payloads returns the payloads of the messages of res, after checking that
// every message goes to topic.
func payloads(res unsstream.Result, topic string) []string {
	out := make([]string, 0, len(res.Messages))
	for _, msg := range res.Messages {
		Expect(msg.Topic).To(Equal(topic))
		out = append(out, string(msg.Payload))
	}
	return out
}

var _ = Describe("Expander", func() {
	var e *Expander

	BeforeEach(func() {
		e = NewExpander(batchReadings)
	})

	Describe("a message with an array", func() {
		It("becomes one message per element, in the order of the array, at its location", func() {
			res := e.Handle(checkweigher1+batchTag, batch(t0, `[499.1,500.4,502.0,498.7,501.3]`), true)
			Expect(res.Outcome).To(Equal(Expanded))
			Expect(res.Warning).NotTo(HaveOccurred())
			got := payloads(res, checkweigher1+readingTag)
			Expect(got).To(HaveLen(5))
			for i, reading := range []string{"499.1", "500.4", "502.0", "498.7", "501.3"} {
				Expect(got[i]).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"readings":%s,"readings_index":%d}`, t0, reading, i)))
			}

			res = e.Handle(checkweigher2+batchTag, batch(t0, `[1]`), true)
			Expect(payloads(res, checkweigher2+readingTag)).To(HaveLen(1))
		})

		It("keeps the other fields of the payload, such as the batch ID", func() {
			payload := fmt.Sprintf(`{"timestamp_ms":%d,"batch_id":"B-17","product":"cola","readings":[1,2]}`, t0)
			res := e.Handle(checkweigher1+batchTag, []byte(payload), true)
			Expect(payloads(res, checkweigher1+readingTag)).To(HaveExactElements(
				MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"batch_id":"B-17","product":"cola","readings":1,"readings_index":0}`, t0)),
				MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"batch_id":"B-17","product":"cola","readings":2,"readings_index":1}`, t0)),
			))
		})

		It("writes each element as it is: a string, null, an object or an array too", func() {
			res := e.Handle(checkweigher1+batchTag, batch(t0, `["ok",null,{"weight":1.2,"ok":true},[1,2]]`), true)
			Expect(res.Outcome).To(Equal(Expanded))
			got := payloads(res, checkweigher1+readingTag)
			for i, element := range []string{`"ok"`, `null`, `{"weight":1.2,"ok":true}`, `[1,2]`} {
				Expect(got[i]).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"readings":%s,"readings_index":%d}`, t0, element, i)))
			}
		})

		It("may be time-series: its value is expanded into relational messages", func() {
			e = NewExpander(ExpandConfig{Events: "_raw.weights", Field: "value", Output: "_expanded.weight"})
			res := e.Handle(checkweigher1+"._raw.weights", []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":[7,8]}`, t0)), true)
			Expect(payloads(res, checkweigher1+"._expanded.weight")).To(HaveExactElements(
				MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"value":7,"value_index":0}`, t0)),
				MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"value":8,"value_index":1}`, t0)),
			))
		})
	})

	Describe("the messages of one array", func() {
		It("keep its timestamp_ms, are relational, and differ by their position even when elements are equal", func() {
			res := e.Handle(checkweigher1+batchTag, batch(t0, `[5,5,5]`), true)
			got := payloads(res, checkweigher1+readingTag)
			Expect(got).To(HaveLen(3))
			for _, payload := range got {
				fields, ms, ok := unsstream.ParsePayload([]byte(payload))
				Expect(ok).To(BeTrue())
				Expect(ms).To(Equal(t0))
				Expect(unsstream.IsTimeSeries(fields)).To(BeFalse())
			}
			Expect(got[0]).NotTo(Equal(got[1]))
			Expect(got[1]).NotTo(Equal(got[2]))
			Expect(got[0]).NotTo(Equal(got[2]))
		})

		It("are the same bytes when the message is sent again, whatever came before it", func() {
			key, payload := checkweigher1+batchTag, []byte(fmt.Sprintf(`{"timestamp_ms":%d,"readings":[3,1,2],"batch_id":"B-1"}`, t0))
			first := e.Handle(key, payload, true)
			Expect(first.Messages[0].Payload).To(Equal([]byte(fmt.Sprintf(`{"batch_id":"B-1","readings":3,"readings_index":0,"timestamp_ms":%d}`, t0))))

			e.Handle(checkweigher1+batchTag, batch(t0+5_000, `[9,9]`), true)
			e.Handle(checkweigher1+"._raw.temperature", []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":21.5}`, t0)), true)
			Expect(e.Handle(key, payload, true)).To(Equal(first))

			// After a restart, a new Expander emits the same, and live
			// changes nothing.
			Expect(NewExpander(batchReadings).Handle(key, payload, true)).To(Equal(first))
			Expect(NewExpander(batchReadings).Handle(key, payload, false)).To(Equal(first))
		})
	})

	It("keeps no state, so the input reads umh.messages from where it emits", func() {
		_, stateful := unsstream.Operator(e).(unsstream.Stateful)
		Expect(stateful).To(BeFalse())
	})

	It("expands a late or repeated message too, in the order of the input", func() {
		for _, ms := range []int64{t0 + 5_000, t0, t0} {
			res := e.Handle(checkweigher1+batchTag, batch(ms, `[1]`), true)
			Expect(res.Outcome).To(Equal(Expanded))
			_, at, _ := unsstream.ParsePayload(res.Messages[0].Payload)
			Expect(at).To(Equal(ms))
		}
	})

	It("emits nothing for an empty array", func() {
		res := e.Handle(checkweigher1+batchTag, batch(t0, `[]`), true)
		Expect(res.Outcome).To(Equal(Empty))
		Expect(res.Messages).To(BeEmpty())
		Expect(res.Warning).NotTo(HaveOccurred())
	})

	DescribeTable("skips and logs a message without an array in the field",
		func(payload string, says string) {
			res := e.Handle(checkweigher1+batchTag, []byte(payload), true)
			Expect(res.Outcome).To(Equal(NoArray))
			Expect(res.Messages).To(BeEmpty())
			Expect(res.Warning).To(MatchError(ContainSubstring(says)))
			Expect(classifier.Classify(res.Warning)).To(BeIdenticalTo(kindNoArray))
		},
		Entry("no such field", fmt.Sprintf(`{"timestamp_ms":%d,"weights":[1,2]}`, t0), `has no field "readings"`),
		Entry("null", string(batch(t0, `null`)), "holds null, not an array"),
		Entry("a number", string(batch(t0, `499.1`)), "holds a number, not an array"),
		Entry("a string that holds JSON", string(batch(t0, `"[1,2]"`)), "holds a string, not an array"),
		Entry("an object", string(batch(t0, `{"a":[1,2]}`)), "holds an object, not an array"),
		Entry("a boolean", string(batch(t0, `true`)), "holds a boolean, not an array"),
	)

	It("skips and logs a message that already has <field>_index", func() {
		payload := fmt.Sprintf(`{"timestamp_ms":%d,"readings":[1,2],"readings_index":4}`, t0)
		res := e.Handle(checkweigher1+batchTag, []byte(payload), true)
		Expect(res.Outcome).To(Equal(IndexTaken))
		Expect(res.Messages).To(BeEmpty())
		Expect(res.Warning).To(MatchError(ContainSubstring(`already has the field "readings_index"`)))
		Expect(classifier.Classify(res.Warning)).To(BeIdenticalTo(kindIndexTaken))
	})

	DescribeTable("skips an invalid message",
		func(payload string) {
			res := e.Handle(checkweigher1+batchTag, []byte(payload), true)
			Expect(res).To(Equal(unsstream.Result{Outcome: Invalid}))
		},
		Entry("not JSON", `[1,2`),
		Entry("a JSON array", `[1,2]`),
		Entry("without timestamp_ms", `{"readings":[1,2]}`),
		Entry("with timestamp_ms 0", `{"timestamp_ms":0,"readings":[1,2]}`),
		Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"readings":[1,2]}`),
		Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"readings":[1,2]}`),
		Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","readings":[1,2]}`),
	)

	DescribeTable("ignores a message of another tag",
		func(key string) {
			res := e.Handle(key, batch(t0, `[1,2]`), true)
			Expect(res).To(Equal(unsstream.Result{Outcome: Ignored}))
		},
		Entry("another tag", checkweigher1+"._raw.temperature"),
		Entry("the expand's own output", checkweigher1+readingTag),
		Entry("the same name under another data contract", checkweigher1+"._historian.batch"),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.batch"),
	)

	It("never expands its own messages again", func() {
		res := e.Handle(checkweigher1+batchTag, batch(t0, `[[1,2],[3]]`), true)
		Expect(res.Messages).To(HaveLen(2))
		for _, msg := range res.Messages {
			Expect(e.Handle(msg.Topic, msg.Payload, true)).To(Equal(unsstream.Result{Outcome: Ignored}))
		}
	})
})

var _ = Describe("ExpandConfig", func() {
	It("accepts the checkweigher example", func() {
		Expect(batchReadings.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg ExpandConfig, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("an events tag without data contract",
			ExpandConfig{Events: "batch", Field: "readings", Output: "_expanded.reading"}, "events:"),
		Entry("an invalid events tag path",
			ExpandConfig{Events: "_raw..batch", Field: "readings", Output: "_expanded.reading"}, "not a valid tag path"),
		Entry("no field",
			ExpandConfig{Events: "_raw.batch", Output: "_expanded.reading"}, "field: name the top-level key"),
		Entry("the field timestamp_ms",
			ExpandConfig{Events: "_raw.batch", Field: "timestamp_ms", Output: "_expanded.reading"}, "field: timestamp_ms holds the time"),
		Entry("an output without data contract",
			ExpandConfig{Events: "_raw.batch", Field: "readings", Output: "reading"}, "output:"),
		Entry("an output that is the events tag",
			ExpandConfig{Events: "_raw.batch", Field: "readings", Output: "_raw.batch"}, "output: must differ from events"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: checkweigher-readings
events: _raw.batch
field: readings
output: _expanded.reading
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(batchReadings))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	DescribeTable("refuses YAML",
		func(yaml string, message string) {
			parsed, err := configSpec().ParseYAML(yaml, nil)
			if err == nil {
				_, err = newInput(parsed, service.MockResources())
			}
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("without a consumer group", `
events: _raw.batch
field: readings
output: _expanded.reading
`, "field 'consumer_group' is required"),
		Entry("without a field", `
consumer_group: checkweigher-readings
events: _raw.batch
output: _expanded.reading
`, "field 'field' is required"),
		Entry("that reads its own output", `
consumer_group: checkweigher-readings
events: _raw.batch
field: readings
output: _raw.batch
`, "output: must differ from events"),
	)
})
