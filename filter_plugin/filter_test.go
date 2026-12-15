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
	"math"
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

var errorFilter = FilterConfig{
	Events: "_raw.status",
	Where:  Where{Field: "status", Equals: "error"},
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
		f = NewFilter(FilterConfig{Events: "_raw.temperature", Where: Where{Field: "value", GreaterThan: 25}, Output: "_alarm.temperature"})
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
		f = NewFilter(FilterConfig{Events: "_raw.temperature", Where: Where{Field: "value", GreaterThan: 25}, Output: "_alarm.temperature"})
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

	DescribeTable("compares the field as a JSON value of the condition's type",
		func(where Where, value string, want Outcome) {
			where.Field = "status"
			f = NewFilter(FilterConfig{Events: "_raw.status", Where: where, Output: "_errors.status"})
			payload := fmt.Sprintf(`{"timestamp_ms":%d,"code":1}`, t0)
			if value != "" {
				payload = fmt.Sprintf(`{"timestamp_ms":%d,"code":1,"status":%s}`, t0, value)
			}
			res := f.Handle(capper1+statusTag, []byte(payload), true)
			Expect(res.Outcome).To(Equal(string(want)))
			if want == Kept {
				Expect(res.Messages).To(HaveLen(1))
			} else {
				Expect(res.Messages).To(BeEmpty())
			}
		},
		Entry("equals error: error", Where{Equals: "error"}, `"error"`, Kept),
		Entry("equals error: error with an escape", Where{Equals: "error"}, `"error"`, Kept),
		Entry("equals error: ok", Where{Equals: "error"}, `"ok"`, Dropped),
		Entry("equals error: no field", Where{Equals: "error"}, ``, NoField),
		Entry("equals error: null", Where{Equals: "error"}, `null`, NoField),
		Entry("equals error: a number", Where{Equals: "error"}, `503`, NoField),
		Entry("equals error: an object", Where{Equals: "error"}, `{"text":"error"}`, NoField),
		Entry("equals error: a list", Where{Equals: "error"}, `["error"]`, NoField),
		Entry("equals 2: 2", Where{Equals: 2}, `2`, Kept),
		Entry("equals 2: 2.0", Where{Equals: 2}, `2.0`, Kept),
		Entry("equals 2: 2e0", Where{Equals: 2}, `2e0`, Kept),
		Entry("equals 2: 3", Where{Equals: 2}, `3`, Dropped),
		Entry(`equals 2: "2"`, Where{Equals: 2}, `"2"`, NoField),
		Entry("equals 9007199254740993: 9007199254740992", Where{Equals: 9007199254740993}, `9007199254740992`, Dropped),
		Entry("equals true: true", Where{Equals: true}, `true`, Kept),
		Entry("equals true: false", Where{Equals: true}, `false`, Dropped),
		Entry(`equals true: "true"`, Where{Equals: true}, `"true"`, NoField),
		Entry("not_equals ok: error", Where{NotEquals: "ok"}, `"error"`, Kept),
		Entry("not_equals ok: ok", Where{NotEquals: "ok"}, `"ok"`, Dropped),
		Entry("not_equals ok: no field", Where{NotEquals: "ok"}, ``, NoField),
		Entry("not_equals ok: null", Where{NotEquals: "ok"}, `null`, NoField),
		Entry("not_equals ok: a number", Where{NotEquals: "ok"}, `0`, NoField),
		Entry("one_of warning, error: warning", Where{OneOf: []any{"warning", "error"}}, `"warning"`, Kept),
		Entry("one_of warning, error: error", Where{OneOf: []any{"warning", "error"}}, `"error"`, Kept),
		Entry("one_of warning, error: ok", Where{OneOf: []any{"warning", "error"}}, `"ok"`, Dropped),
		Entry("one_of warning, error: a number", Where{OneOf: []any{"warning", "error"}}, `1`, NoField),
		Entry("one_of 1, one: 1", Where{OneOf: []any{1, "one"}}, `1`, Kept),
		Entry("one_of 1, one: one", Where{OneOf: []any{1, "one"}}, `"one"`, Kept),
		Entry("one_of 1, one: 2", Where{OneOf: []any{1, "one"}}, `2`, Dropped),
		Entry("one_of 1, one: true", Where{OneOf: []any{1, "one"}}, `true`, NoField),
		Entry("greater_than 100: 101", Where{GreaterThan: 100}, `101`, Kept),
		Entry("greater_than 100: 100.000001", Where{GreaterThan: 100}, `100.000001`, Kept),
		Entry("greater_than 100: 100", Where{GreaterThan: 100}, `100`, Dropped),
		Entry("greater_than 100: -1e3", Where{GreaterThan: 100}, `-1e3`, Dropped),
		Entry("greater_than 100: 1e999999999, too large for float64", Where{GreaterThan: 100}, `1e999999999`, Kept),
		Entry(`greater_than 100: "101"`, Where{GreaterThan: 100}, `"101"`, NoField),
		Entry("less_than 0.1: 0.09", Where{LessThan: 0.1}, `0.09`, Kept),
		Entry("less_than 0.1: -1", Where{LessThan: 0.1}, `-1`, Kept),
		Entry("less_than 0.1: 0.1", Where{LessThan: 0.1}, `0.1`, Dropped),
		Entry("less_than 0.1: 0.10", Where{LessThan: 0.1}, `0.10`, Dropped),
		Entry("less_than 0.1: null", Where{LessThan: 0.1}, `null`, NoField),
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
		inSeconds := []byte(`{"timestamp_ms":1765800000,"status":"error"}`)

		It("warns once per topic about events without a value to compare", func() {
			res := f.Handle(capper1+statusTag, noStatus, true)
			Expect(res.Outcome).To(Equal(string(NoField)))
			Expect(res.Warning).To(MatchError(ContainSubstring(`field "status" is missing, null or of a type that equals cannot compare`)))
			Expect(classifier.Classify(res.Warning)).To(Equal(kindNoField))

			Expect(f.Handle(capper1+statusTag, noStatus, true).Warning).NotTo(HaveOccurred())
			Expect(f.Handle(capper2+statusTag, noStatus, true).Warning).To(HaveOccurred())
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
		Entry("a condition without field",
			FilterConfig{Events: "_raw.status", Where: Where{Equals: "error"}, Output: "_errors.status"}, "where.field:"),
		Entry("a condition without comparison",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "status"}, Output: "_errors.status"}, "where: set exactly one of"),
		Entry("two comparisons",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "status", Equals: "error", NotEquals: "ok"}, Output: "_errors.status"}, "where: set exactly one of"),
		Entry("an empty one_of",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "status", OneOf: []any{}}, Output: "_errors.status"}, "where.one_of: name at least one value"),
		Entry("a list to compare with",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "status", Equals: []any{"error"}}, Output: "_errors.status"}, "where.equals: [error] is not a string, a number or true/false"),
		Entry("an object to compare with",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "status", NotEquals: map[string]any{"a": 1}}, Output: "_errors.status"}, "where.not_equals: map[a:1] is not a string"),
		Entry("null in one_of",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "status", OneOf: []any{"error", nil}}, Output: "_errors.status"}, "where.one_of: <nil> is not a string"),
		Entry("a string for greater_than",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "code", GreaterThan: "100"}, Output: "_errors.status"}, "where.greater_than: 100 is not a number"),
		Entry("an infinity for less_than",
			FilterConfig{Events: "_raw.status", Where: Where{Field: "code", LessThan: math.Inf(1)}, Output: "_errors.status"}, "where.less_than: +Inf is not a number"),
	)

	It("never forwards for a value that validate refuses", func() {
		f := NewFilter(FilterConfig{Events: "_raw.status", Where: Where{Field: "code", GreaterThan: "100"}, Output: "_errors.status"})
		res := f.Handle(capper1+statusTag, []byte(fmt.Sprintf(`{"timestamp_ms":%d,"code":"101"}`, t0)), true)
		Expect(res.Outcome).To(Equal(string(NoField)))
		Expect(res.Messages).To(BeEmpty())
	})

	// yamlWith returns the example config with the given lines in where.
	yamlWith := func(where ...string) string {
		return `
consumer_group: capper-errors
events: _raw.status
where:
  field: status
  ` + strings.Join(where, "\n  ") + `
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

	DescribeTable("keeps the type YAML gives a value",
		func(comparison string, value string, want Outcome) {
			parsed, err := configSpec().ParseYAML(yamlWith(comparison), nil)
			Expect(err).NotTo(HaveOccurred())
			cfg, err := parseConfig(parsed)
			Expect(err).NotTo(HaveOccurred())
			payload := fmt.Sprintf(`{"timestamp_ms":%d,"status":%s}`, t0, value)
			Expect(NewFilter(cfg).Handle(capper1+statusTag, []byte(payload), true).Outcome).To(Equal(string(want)))
		},
		Entry("equals: 2 matches the number 2", "equals: 2", `2`, Kept),
		Entry(`equals: 2 cannot compare the string "2"`, "equals: 2", `"2"`, NoField),
		Entry(`equals: "2" matches the string "2"`, `equals: "2"`, `"2"`, Kept),
		Entry("equals: true matches true", "equals: true", `true`, Kept),
		Entry("equals: 2.5 matches 2.50", "equals: 2.5", `2.50`, Kept),
		Entry("equals: a large integer exactly", "equals: 9007199254740993", `9007199254740992`, Dropped),
		Entry("not_equals: ok forwards error", "not_equals: ok", `"error"`, Kept),
		Entry("one_of: a list", "one_of: [warning, error]", `"warning"`, Kept),
		Entry("one_of: a list in block style", "one_of:\n    - warning\n    - error", `"error"`, Kept),
		Entry("greater_than: an integer", "greater_than: 100", `101`, Kept),
		Entry("less_than: a decimal", "less_than: 0.1", `0.1`, Dropped),
	)

	DescribeTable("refuses in YAML",
		func(config string, message string) {
			parsed, err := configSpec().ParseYAML(config, nil)
			if err == nil {
				_, err = parseConfig(parsed)
			}
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("two comparisons", yamlWith("equals: error", "not_equals: ok"), "where: set exactly one of"),
		Entry("no comparison", yamlWith(), "where: set exactly one of"),
		Entry("null", yamlWith("equals: null"), "where.equals: set a value"),
		Entry("an empty value", yamlWith("equals:"), "where.equals: set a value"),
		Entry("an empty one_of", yamlWith("one_of: []"), "where: set exactly one of"),
		Entry("one_of without a list", yamlWith("one_of: error"), "expected array value, got !!str"),
		Entry("a list for equals", yamlWith("equals: [error]"), "where.equals: [error] is not a string"),
		Entry("a string for greater_than", yamlWith(`greater_than: "100"`), "field 'greater_than': yaml: unmarshal errors"),
		Entry("no field", strings.Replace(yamlWith("equals: error"), "field: status", "", 1), "field 'field' is required"),
		Entry("an empty field", strings.Replace(yamlWith("equals: error"), "field: status", `field: ""`, 1), "where.field: name a top-level key"),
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
