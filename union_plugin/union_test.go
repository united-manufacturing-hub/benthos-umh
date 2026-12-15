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

package union_plugin

import (
	"encoding/json"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0         = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	packaging  = "acme.cologne.packaging"
	line1      = packaging + ".line-1"
	line2      = packaging + ".line-2"
	line3      = packaging + ".line-3"
	unionTopic = "umh.v1.acme.cologne.packaging._union.hall_temperature"
)

var hallUnion = UnionConfig{
	Location: packaging,
	Events:   "_raw.hall_temperature",
	Output:   "_union.hall_temperature",
}

// hall returns the UNS topic of the hall temperature at a location.
func hall(location string) string {
	return unsstream.TopicOf(location, "_raw.hall_temperature")
}

// ts builds a time-series payload.
func ts(ms int64, value string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%s}`, ms, value))
}

// parse reads a record of the union.
func parse(msg unsstream.Message) record {
	var r record
	Expect(json.Unmarshal(msg.Payload, &r)).To(Succeed())
	return r
}

var _ = Describe("Union", func() {
	var u *Union

	BeforeEach(func() {
		u = NewUnion(hallUnion)
	})

	// combine handles a message that goes into the union and returns its
	// record.
	combine := func(umhTopic string, payload []byte) unsstream.Message {
		res := u.Handle(umhTopic, payload, true)
		Expect(res.Outcome).To(Equal(Combined))
		Expect(res.Warning).NotTo(HaveOccurred())
		Expect(res.Messages).To(HaveLen(1))
		return res.Messages[0]
	}

	It("writes a time-series message of a line to the union's topic, as a record with the line's location", func() {
		msg := combine(hall(line1), ts(t0, "21.5"))
		Expect(msg.Topic).To(Equal(unionTopic))
		Expect(string(msg.Payload)).To(Equal(fmt.Sprintf(
			`{"timestamp_ms":%d,"location":"acme.cologne.packaging.line-1","value":21.5}`, t0)))
	})

	It("writes records, never time-series, so the lines can interleave, share a timestamp_ms and go back in time", func() {
		in := []struct {
			location string
			ms       int64
			value    string
		}{
			{line1, t0 + 2_000, "21.5"},
			{line2, t0 + 2_000, "22.1"}, // the timestamp_ms of line-1
			{line3, t0, "20.9"},         // line-3 lags behind
			{line1, t0 + 4_000, "21.6"},
			{line3, t0 + 2_000, "21.0"},
		}
		var out []record
		for _, m := range in {
			msg := combine(hall(m.location), ts(m.ms, m.value))
			fields, _, ok := unsstream.ParsePayload(msg.Payload)
			Expect(ok).To(BeTrue())
			Expect(unsstream.IsTimeSeries(fields)).To(BeFalse())
			r := parse(msg)
			Expect(r).To(Equal(record{TimestampMs: m.ms, Location: m.location, Value: json.RawMessage(m.value)}))
			out = append(out, r)
		}

		// The union's topic repeats a timestamp_ms and goes back in time...
		Expect(out[1].TimestampMs).To(Equal(out[0].TimestampMs))
		Expect(out[2].TimestampMs).To(BeNumerically("<", out[1].TimestampMs))
		// ...but no two records have the same key, and the records of each
		// location keep the order in time of its topic.
		keys := map[string]bool{}
		last := map[string]int64{}
		for _, r := range out {
			key := fmt.Sprintf("%s@%d", r.Location, r.TimestampMs)
			Expect(keys).NotTo(HaveKey(key))
			keys[key] = true
			Expect(r.TimestampMs).To(BeNumerically(">", last[r.Location]))
			last[r.Location] = r.TimestampMs
		}
		Expect(last).To(HaveLen(3))
	})

	DescribeTable("passes the value on as it is",
		func(value string, want string) {
			r := parse(combine(hall(line1), ts(t0, value)))
			Expect(r.TimestampMs).To(Equal(t0))
			Expect(string(r.Value)).To(Equal(want))
		},
		Entry("a number", "21.5", "21.5"),
		Entry("a number in exponent notation", "2.15e1", "2.15e1"),
		Entry("an integer above 2^53", "9007199254740993", "9007199254740993"),
		Entry("a string", `"ORD-1"`, `"ORD-1"`),
		Entry("a boolean", "true", "true"),
		Entry("null", "null", "null"),
		Entry("an object, compacted", `{ "a" : 1 }`, `{"a":1}`),
	)

	DescribeTable("reads the union's location and every location below it",
		func(location string) {
			Expect(parse(combine(hall(location), ts(t0, "21.5"))).Location).To(Equal(location))
		},
		Entry("a line", line1),
		Entry("a station of a line", line1+".station-3"),
		Entry("the union's location itself", packaging),
	)

	DescribeTable("ignores a message outside the union",
		func(key string) {
			res := u.Handle(key, ts(t0, "21.5"), true)
			Expect(res.Outcome).To(Equal(Ignored))
			Expect(res.Messages).To(BeEmpty())
		},
		Entry("another tag", "umh.v1.acme.cologne.packaging.line-1._raw.temperature"),
		Entry("the tag under another data contract", "umh.v1.acme.cologne.packaging.line-1._historian.hall_temperature"),
		Entry("the tag name under a virtual path", "umh.v1.acme.cologne.packaging.line-1._raw.hall.hall_temperature"),
		Entry("a location above the union's", "umh.v1.acme.cologne._raw.hall_temperature"),
		Entry("a location whose name starts like the union's", "umh.v1.acme.cologne.packaging-2.line-1._raw.hall_temperature"),
		Entry("another site", "umh.v1.acme.berlin.packaging.line-1._raw.hall_temperature"),
		Entry("the union's own records", unionTopic),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.hall_temperature"),
	)

	It("never reads its own records, and no union takes them as a stream", func() {
		above := NewUnion(UnionConfig{Location: "acme.cologne", Events: "_union.hall_temperature", Output: "_union.all_hall_temperatures"})
		for _, location := range []string{line1, line2, packaging} {
			msg := combine(hall(location), ts(t0, "21.5"))
			res := u.Handle(msg.Topic, msg.Payload, true)
			Expect(res.Outcome).To(Equal(Ignored))
			Expect(res.Messages).To(BeEmpty())

			// A record is relational, so a union above, whose streams are the
			// records, skips it.
			res = above.Handle(msg.Topic, msg.Payload, true)
			Expect(res.Outcome).To(Equal(NotTimeSeries))
			Expect(res.Messages).To(BeEmpty())
		}
	})

	It("keeps no state: a message gives the same record whatever came before it, live or not", func() {
		_, stateful := any(u).(unsstream.Stateful)
		Expect(stateful).To(BeFalse(), "the input reads umh.messages from where it emits")

		first := combine(hall(line2), ts(t0, "22.1"))
		combine(hall(line1), ts(t0+1_000, "21.5"))
		u.Handle(hall(line2), []byte(`{"value":1}`), true)
		Expect(combine(hall(line2), ts(t0, "22.1"))).To(Equal(first), "a message emitted again after a crash is an exact repeat")
		Expect(u.Handle(hall(line2), ts(t0, "22.1"), false).Messages).To(ConsistOf(first))
		Expect(NewUnion(hallUnion).Handle(hall(line2), ts(t0, "22.1"), true).Messages).To(ConsistOf(first))
	})

	It("forwards a repeat and a late message of a line in input order, as the line's topic has them", func() {
		first := combine(hall(line1), ts(t0+2_000, "21.5"))
		Expect(combine(hall(line1), ts(t0+2_000, "21.5"))).To(Equal(first), "a repeat gives the same record")
		late := parse(combine(hall(line1), ts(t0+1_000, "21.4")))
		Expect(late.TimestampMs).To(Equal(t0 + 1_000))
	})

	DescribeTable("skips a relational message of a stream",
		func(payload string) {
			res := u.Handle(hall(line1), []byte(payload), true)
			Expect(res.Outcome).To(Equal(NotTimeSeries))
			Expect(res.Messages).To(BeEmpty())
		},
		Entry("a record", `{"timestamp_ms":1765800000000,"part":"P-7","result":"ok"}`),
		Entry("a value with a unit", `{"timestamp_ms":1765800000000,"value":21.5,"unit":"C"}`),
		Entry("a record of a union", `{"timestamp_ms":1765800000000,"location":"acme.cologne.packaging.line-1","value":21.5}`),
	)

	DescribeTable("skips an invalid message",
		func(payload string) {
			res := u.Handle(hall(line1), []byte(payload), true)
			Expect(res.Outcome).To(Equal(Invalid))
			Expect(res.Messages).To(BeEmpty())
		},
		Entry("not JSON", `21.5`),
		Entry("a JSON array", `[1,2]`),
		Entry("null", `null`),
		Entry("without timestamp_ms", `{"value":21.5}`),
		Entry("with timestamp_ms 0", `{"timestamp_ms":0,"value":21.5}`),
		Entry("with a negative timestamp_ms", `{"timestamp_ms":-1765800000000,"value":21.5}`),
		Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"value":21.5}`),
		Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"value":21.5}`),
		Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","value":21.5}`),
	)
})

var _ = Describe("UnionConfig", func() {
	It("accepts the hall temperature example", func() {
		Expect(hallUnion.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg UnionConfig, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("no location",
			UnionConfig{Events: hallUnion.Events, Output: hallUnion.Output}, "location:"),
		Entry("a location with a data contract",
			UnionConfig{Location: "acme._raw", Events: hallUnion.Events, Output: hallUnion.Output}, "location:"),
		Entry("an invalid location",
			UnionConfig{Location: "acme..cologne", Events: hallUnion.Events, Output: hallUnion.Output}, "location:"),
		Entry("a location given as a UNS topic",
			UnionConfig{Location: "umh.v1.acme.cologne.packaging", Events: hallUnion.Events, Output: hallUnion.Output}, "without umh.v1."),
		Entry("events without data contract",
			UnionConfig{Location: packaging, Events: "hall_temperature", Output: hallUnion.Output}, "events:"),
		Entry("an invalid tag path",
			UnionConfig{Location: packaging, Events: "_raw..hall_temperature", Output: hallUnion.Output}, "not a valid tag path"),
		Entry("output without data contract",
			UnionConfig{Location: packaging, Events: hallUnion.Events, Output: "hall_temperature"}, "output:"),
		Entry("an output that is the events tag, which the union would read back",
			UnionConfig{Location: packaging, Events: hallUnion.Events, Output: hallUnion.Events}, "output: must differ from events"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: union-hall-temperature
location: acme.cologne.packaging
events: _raw.hall_temperature
output: _union.hall_temperature
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(hallUnion))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	DescribeTable("refuses a YAML config",
		func(yaml string, message string) {
			parsed, err := configSpec().ParseYAML(yaml, nil)
			if err == nil {
				_, err = newInput(parsed, service.MockResources())
			}
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("without consumer group", `
location: acme.cologne.packaging
events: _raw.hall_temperature
output: _union.hall_temperature
`, "consumer_group"),
		Entry("without location", `
consumer_group: union-hall-temperature
events: _raw.hall_temperature
output: _union.hall_temperature
`, "location"),
		Entry("whose output is the events tag", `
consumer_group: union-hall-temperature
location: acme.cologne.packaging
events: _raw.hall_temperature
output: _raw.hall_temperature
`, "output: must differ from events"),
	)
})
