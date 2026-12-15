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

package filter_plugin

import (
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0        = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	capper1   = "umh.v1.acme.cologne.packaging.capper-1"
	capper2   = "umh.v1.acme.cologne.packaging.capper-2"
	statusTag = "._raw.status"
	errorsTag = "._errors.status"
)

// where returns the condition on field that a where config with comparison
// gives, such as where("status", "equals: error").
func where(field string, comparison string) unsstream.Where {
	yaml := fmt.Sprintf("where:\n  field: %s\n  %s\n", field, comparison)
	parsed, err := service.NewConfigSpec().Field(unsstream.WhereField()).ParseYAML(yaml, nil)
	if err != nil {
		panic(err)
	}
	w, err := unsstream.ParseWhere(parsed)
	if err != nil {
		panic(err)
	}
	return w
}

var errorFilter = FilterConfig{
	Events: "_raw.status",
	Where:  where("status", "equals: error"),
	Output: "_errors.status",
}

// status builds a relational status payload.
func status(ms int64, s string, code int) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"status":%q,"code":%d}`, ms, s, code))
}

// ts builds a time-series payload.
func ts(ms int64, value string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%s}`, ms, value))
}

// msg is a message of umh.messages.
type msg struct {
	topic   string
	payload []byte
}

// run hands the messages to f in order and returns what it forwards.
func run(f *Filter, in []msg) []unsstream.Message {
	var out []unsstream.Message
	for _, m := range in {
		out = append(out, f.Handle(m.topic, m.payload, true).Messages...)
	}
	return out
}

var _ = Describe("Filter", func() {
	var f *Filter

	BeforeEach(func() {
		f = NewFilter(errorFilter)
	})

	It("forwards an event that meets the condition, unchanged, to output at its location", func() {
		payload := status(t0, "error", 503)
		res := f.Handle(capper1+statusTag, payload, true)
		Expect(res.Outcome).To(Equal(string(Kept)))
		Expect(res.Messages).To(Equal([]unsstream.Message{{Topic: capper1 + errorsTag, Payload: payload}}))
		Expect(res.Warning).NotTo(HaveOccurred())
	})

	It("drops an event that does not meet the condition, without a warning", func() {
		res := f.Handle(capper1+statusTag, status(t0, "ok", 0), true)
		Expect(res.Outcome).To(Equal(string(Dropped)))
		Expect(res.Messages).To(BeEmpty())
		Expect(res.Warning).NotTo(HaveOccurred())
	})

	It("keeps the payload byte for byte, so a time-series event stays time-series", func() {
		f = NewFilter(FilterConfig{Events: "_raw.temperature", Where: where("value", "greater_than: 25"), Output: "_alarm.temperature"})
		payload := []byte(`{ "timestamp_ms": 1765800000000, "value": 25.5 }`)
		res := f.Handle(capper1+"._raw.temperature", payload, true)
		Expect(res.Outcome).To(Equal(string(Kept)))
		Expect(res.Messages).To(Equal([]unsstream.Message{{Topic: capper1 + "._alarm.temperature", Payload: payload}}))
		fields, _, ok := unsstream.ParsePayload(res.Messages[0].Payload)
		Expect(ok).To(BeTrue())
		Expect(unsstream.IsTimeSeries(fields)).To(BeTrue())
	})

	It("writes each event to the output at its own location, in input order, with its own timestamp_ms", func() {
		in := []msg{
			{capper1 + statusTag, status(t0, "ok", 0)},
			{capper2 + statusTag, status(t0+1_000, "error", 503)},
			{capper1 + statusTag, status(t0+2_000, "error", 503)},
			{capper2 + statusTag, status(t0+3_000, "warning", 101)},
			{capper1 + statusTag, status(t0+4_000, "error", 504)},
		}
		Expect(run(f, in)).To(Equal([]unsstream.Message{
			{Topic: capper2 + errorsTag, Payload: in[1].payload},
			{Topic: capper1 + errorsTag, Payload: in[2].payload},
			{Topic: capper1 + errorsTag, Payload: in[4].payload},
		}))
	})

	It("forwards time-series events as their topic has them: it creates no disorder and hides none", func() {
		f = NewFilter(FilterConfig{Events: "_raw.temperature", Where: where("value", "greater_than: 25"), Output: "_alarm.temperature"})
		var in []msg
		for _, p := range [][]byte{
			ts(t0, "25.5"),
			ts(t0+1_000, "24.0"),
			ts(t0+2_000, "26.0"),
			ts(t0+1_500, "27.0"), // late in its input topic
			ts(t0+2_000, "26.0"), // a repeat in its input topic
		} {
			in = append(in, msg{capper1 + "._raw.temperature", p})
		}
		var got []int64
		for _, m := range run(f, in) {
			_, at, _ := unsstream.ParsePayload(m.Payload)
			got = append(got, at)
		}
		Expect(got).To(Equal([]int64{t0, t0 + 2_000, t0 + 1_500, t0 + 2_000}))
	})

	It("gives the same output for the same messages, as after a crash", func() {
		in := []msg{
			{capper1 + statusTag, status(t0, "error", 503)},
			{capper1 + statusTag, status(t0+2_000, "ok", 0)},
			{capper1 + statusTag, status(t0+4_000, "error", 503)},
		}
		first := run(f, in)
		Expect(first).To(HaveLen(2))
		Expect(run(f, in)).To(Equal(first))
		Expect(run(NewFilter(errorFilter), in)).To(Equal(first))
	})

	It("keeps no state, so the unsstream input does not read umh.messages from the start", func() {
		var op unsstream.Operator = f
		_, stateful := op.(unsstream.Stateful)
		Expect(stateful).To(BeFalse())
	})

	It("never reads its own output", func() {
		out := f.Handle(capper1+statusTag, status(t0, "error", 503), true).Messages[0]
		res := f.Handle(out.Topic, out.Payload, true)
		Expect(res.Outcome).To(Equal(string(Ignored)))
		Expect(res.Messages).To(BeEmpty())
	})

	DescribeTable("counts what the condition finds in an event",
		func(status string, want Outcome) {
			payload := fmt.Sprintf(`{"timestamp_ms":%d,"code":1}`, t0)
			if status != "" {
				payload = fmt.Sprintf(`{"timestamp_ms":%d,"code":1,"status":%s}`, t0, status)
			}
			res := f.Handle(capper1+statusTag, []byte(payload), true)
			Expect(res.Outcome).To(Equal(string(want)))
			if want == Kept {
				Expect(res.Messages).To(HaveLen(1))
			} else {
				Expect(res.Messages).To(BeEmpty())
			}
		},
		Entry("met: kept", `"error"`, Kept),
		Entry("not met: dropped", `"ok"`, Dropped),
		Entry("no field: no_value", ``, NoValue),
		Entry("null: no_value", `null`, NoValue),
		Entry("a number: wrong_type", `503`, WrongType),
		Entry("an object: wrong_type", `{"text":"error"}`, WrongType),
	)

	DescribeTable("drops an invalid event",
		func(payload string) {
			res := f.Handle(capper1+statusTag, []byte(payload), true)
			Expect(res.Outcome).To(Equal(string(Invalid)))
			Expect(res.Messages).To(BeEmpty())
		},
		Entry("not JSON", `error`),
		Entry("a JSON array", `["error"]`),
		Entry("without timestamp_ms", `{"status":"error"}`),
		Entry("with timestamp_ms 0", `{"timestamp_ms":0,"status":"error"}`),
		Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"status":"error"}`),
		Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"status":"error"}`),
		Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","status":"error"}`),
	)

	Describe("warnings", func() {
		noStatus := []byte(fmt.Sprintf(`{"timestamp_ms":%d,"code":503}`, t0))
		nullStatus := []byte(fmt.Sprintf(`{"timestamp_ms":%d,"status":null}`, t0))
		numberStatus := []byte(fmt.Sprintf(`{"timestamp_ms":%d,"status":503}`, t0))
		inSeconds := []byte(`{"timestamp_ms":1765800000,"status":"error"}`)

		It("warns once per topic about events without a value", func() {
			res := f.Handle(capper1+statusTag, noStatus, true)
			Expect(res.Outcome).To(Equal(string(NoValue)))
			Expect(res.Warning).To(MatchError(ContainSubstring(`where status equals "error": the field is missing or null`)))
			Expect(classifier.Classify(res.Warning)).To(Equal(kindNoValue))

			Expect(f.Handle(capper1+statusTag, noStatus, true).Warning).NotTo(HaveOccurred())
			Expect(f.Handle(capper1+statusTag, nullStatus, true).Warning).NotTo(HaveOccurred())
			Expect(f.Handle(capper2+statusTag, noStatus, true).Warning).To(HaveOccurred())
		})

		It("warns once per topic about events with a value of the wrong type", func() {
			res := f.Handle(capper1+statusTag, numberStatus, true)
			Expect(res.Outcome).To(Equal(string(WrongType)))
			Expect(res.Warning).To(MatchError(ContainSubstring(`where status equals "error": the field holds a value of a type the condition cannot compare`)))
			Expect(classifier.Classify(res.Warning)).To(Equal(kindWrongType))

			Expect(f.Handle(capper1+statusTag, numberStatus, true).Warning).NotTo(HaveOccurred())
			Expect(f.Handle(capper1+statusTag, noStatus, true).Warning).To(HaveOccurred())
			Expect(f.Handle(capper2+statusTag, numberStatus, true).Warning).To(HaveOccurred())
		})

		It("warns once per topic about invalid events", func() {
			res := f.Handle(capper1+statusTag, inSeconds, true)
			Expect(res.Outcome).To(Equal(string(Invalid)))
			Expect(res.Warning).To(MatchError(ContainSubstring("no JSON object with timestamp_ms in milliseconds")))
			Expect(classifier.Classify(res.Warning)).To(Equal(kindInvalid))

			Expect(f.Handle(capper1+statusTag, inSeconds, true).Warning).NotTo(HaveOccurred())
			Expect(f.Handle(capper1+statusTag, noStatus, true).Warning).To(HaveOccurred())
		})
	})

	DescribeTable("ignores a message outside its events",
		func(key string) {
			res := f.Handle(key, status(t0, "error", 503), true)
			Expect(res.Outcome).To(Equal(string(Ignored)))
			Expect(res.Messages).To(BeEmpty())
			Expect(res.Warning).NotTo(HaveOccurred())
		},
		Entry("another tag", capper1+"._raw.temperature"),
		Entry("the filter's own output", capper1+errorsTag),
		Entry("the same name under another data contract", capper1+"._historian.status"),
		Entry("a virtual path below the events tag", capper1+"._raw.status.detail"),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.status"),
	)
})

var _ = Describe("FilterConfig", func() {
	It("accepts the status example", func() {
		Expect(errorFilter.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg FilterConfig, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("an events tag without data contract",
			FilterConfig{Events: "status", Where: errorFilter.Where, Output: "_errors.status"}, "events:"),
		Entry("an invalid output tag",
			FilterConfig{Events: "_raw.status", Where: errorFilter.Where, Output: "_errors..status"}, "output:"),
		Entry("an output that is the events tag",
			FilterConfig{Events: "_raw.status", Where: errorFilter.Where, Output: "_raw.status"}, "output: must differ from events"),
	)

	// yamlWith returns the example config with the given lines in where.
	yamlWith := func(lines ...string) string {
		return `
consumer_group: capper-errors
events: _raw.status
where:
  field: status
  ` + strings.Join(lines, "\n  ") + `
output: _errors.status
`
	}

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(yamlWith("equals: error"), nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(errorFilter))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	DescribeTable("refuses in YAML",
		func(config string, message string) {
			parsed, err := configSpec().ParseYAML(config, nil)
			if err == nil {
				_, err = parseConfig(parsed)
			}
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("a condition that unsstream.ParseWhere refuses", yamlWith("equals: error", "not_equals: ok"), "where: set exactly one of"),
		Entry("no where", "consumer_group: g\nevents: _raw.status\noutput: _errors.status\n", "field 'where.field' is required"),
		Entry("an output that is the events tag", strings.Replace(yamlWith("equals: error"), "_errors.status", "_raw.status", 1), "output: must differ from events"),
	)

	It("needs a consumer group", func() {
		parsed, err := configSpec().ParseYAML(strings.Replace(yamlWith("equals: error"), "consumer_group: capper-errors", "", 1), nil)
		if err == nil {
			_, err = newInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("consumer_group")))
	})
})
