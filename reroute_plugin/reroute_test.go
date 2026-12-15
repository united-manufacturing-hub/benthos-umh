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

package reroute_plugin

import (
	"fmt"
	"math"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0      = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	mes     = "umh.v1.acme.cologne.mes"
	line1   = "umh.v1.acme.cologne.packaging.line-1"
	line2   = "umh.v1.acme.cologne.packaging.line-2"
	partTag = "._raw.part_event"
)

// byLine sends the part events of the MES to their line.
var byLine = Config{
	From:   "acme.cologne.mes",
	Events: "_raw.part_event",
	Routes: []Route{
		{Where: Where{Field: "line", Op: Equals, Value: 1}, To: "acme.cologne.packaging.line-1"},
		{Where: Where{Field: "line", Op: Equals, Value: 2}, To: "acme.cologne.packaging.line-2"},
	},
}

const byLineYAML = `
from: acme.cologne.mes
events: _raw.part_event
routes:
  - where:
      field: line
      equals: 1
    to: acme.cologne.packaging.line-1
  - where:
      field: line
      equals: 2
    to: acme.cologne.packaging.line-2
consumer_group: reroute-part-events
`

// part builds the part event of a line.
func part(ms int64, line int, n int) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"line":%d,"part":"P-%d"}`, ms, line, n))
}

// event builds a payload with timestamp_ms t0 and the given fields, such as
// `"line":2`.
func event(fields string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,%s}`, t0, fields))
}

// oneRoute returns the config of one route from the MES to line 2.
func oneRoute(where Where) Config {
	return Config{From: byLine.From, Events: byLine.Events, Routes: []Route{{Where: where, To: "acme.cologne.packaging.line-2"}}}
}

// rerouter returns the Rerouter of a valid config.
func rerouter(cfg Config) *Rerouter {
	r, err := NewRerouter(cfg)
	Expect(err).NotTo(HaveOccurred())
	return r
}

var _ = Describe("Rerouter", func() {
	var r *Rerouter

	BeforeEach(func() {
		r = rerouter(byLine)
	})

	It("writes an event, unchanged, to the location of the route it meets", func() {
		for line, location := range map[int]string{1: line1, 2: line2} {
			payload := part(t0, line, 7)
			res := r.Handle(mes+partTag, payload, true)
			Expect(res.Outcome).To(Equal(Rerouted))
			Expect(res.Messages).To(Equal([]unsstream.Message{{Topic: location + partTag, Payload: payload}}))
			Expect(res.Warning).NotTo(HaveOccurred())
		}
	})

	It("writes nothing for an event that meets no route", func() {
		res := r.Handle(mes+partTag, part(t0, 3, 7), true)
		Expect(res.Messages).To(BeEmpty())
		Expect(res.Outcome).To(Equal(Unmatched))
	})

	It("writes an event only to the first route it meets", func() {
		r = rerouter(Config{From: byLine.From, Events: byLine.Events, Routes: []Route{
			{Where: Where{Field: "line", Op: GreaterThan, Value: 1}, To: "acme.cologne.packaging.new-lines"},
			{Where: Where{Field: "line", Op: Equals, Value: 2}, To: "acme.cologne.packaging.line-2"},
		}})
		res := r.Handle(mes+partTag, part(t0, 2, 7), true)
		Expect(res.Messages).To(HaveLen(1))
		Expect(res.Messages[0].Topic).To(Equal("umh.v1.acme.cologne.packaging.new-lines._raw.part_event"))
	})

	DescribeTable("a condition",
		func(where Where, fields string, want string) {
			res := rerouter(oneRoute(where)).Handle(mes+partTag, event(fields), true)
			Expect(res.Outcome).To(Equal(want))
			if want == Rerouted {
				Expect(res.Messages).To(HaveLen(1))
			} else {
				Expect(res.Messages).To(BeEmpty())
			}
		},
		Entry("equals a number", Where{Field: "line", Op: Equals, Value: 2}, `"line":2`, Rerouted),
		Entry("equals the same number written otherwise", Where{Field: "line", Op: Equals, Value: 2}, `"line":2.0`, Rerouted),
		Entry("equals: another number", Where{Field: "line", Op: Equals, Value: 2}, `"line":3`, Unmatched),
		Entry("equals: a string is no number", Where{Field: "line", Op: Equals, Value: 2}, `"line":"2"`, WrongType),
		Entry("equals: null is no number", Where{Field: "line", Op: Equals, Value: 2}, `"line":null`, WrongType),
		Entry("equals a string", Where{Field: "status", Op: Equals, Value: "error"}, `"status":"error"`, Rerouted),
		Entry("equals: strings are case-sensitive", Where{Field: "status", Op: Equals, Value: "error"}, `"status":"Error"`, Unmatched),
		Entry("equals a boolean", Where{Field: "scrap", Op: Equals, Value: true}, `"scrap":true`, Rerouted),
		Entry("equals an object, by its fields",
			Where{Field: "order", Op: Equals, Value: map[string]any{"id": "ORD-1", "qty": 5}}, `"order":{"qty":5.0,"id":"ORD-1"}`, Rerouted),
		Entry("equals: integers compare exactly",
			Where{Field: "serial", Op: Equals, Value: int64(9_007_199_254_740_993)}, `"serial":9007199254740992`, Unmatched),
		Entry("not_equals another value", Where{Field: "line", Op: NotEquals, Value: 2}, `"line":1`, Rerouted),
		Entry("not_equals: the value", Where{Field: "line", Op: NotEquals, Value: 2}, `"line":2`, Unmatched),
		Entry("not_equals: a string is no number", Where{Field: "line", Op: NotEquals, Value: 2}, `"line":"1"`, WrongType),
		Entry("one_of a listed value", Where{Field: "line", Op: OneOf, Value: []any{1, 2}}, `"line":2`, Rerouted),
		Entry("one_of: a value not listed", Where{Field: "line", Op: OneOf, Value: []any{1, 2}}, `"line":3`, Unmatched),
		Entry("one_of: a type not listed", Where{Field: "line", Op: OneOf, Value: []any{1, 2}}, `"line":"2"`, WrongType),
		Entry("one_of values of several types", Where{Field: "line", Op: OneOf, Value: []any{2, "2"}}, `"line":"2"`, Rerouted),
		Entry("greater_than", Where{Field: "value", Op: GreaterThan, Value: 100.0}, `"value":100.5`, Rerouted),
		Entry("greater_than: the same number", Where{Field: "value", Op: GreaterThan, Value: 100.0}, `"value":100`, Unmatched),
		Entry("greater_than: a string is no number", Where{Field: "value", Op: GreaterThan, Value: 100.0}, `"value":"101"`, WrongType),
		Entry("greater_than: a number no float holds", Where{Field: "value", Op: GreaterThan, Value: 100.0}, `"value":1e400`, WrongType),
		Entry("less_than", Where{Field: "value", Op: LessThan, Value: 0.0}, `"value":-0.5`, Rerouted),
		Entry("less_than: a greater number", Where{Field: "value", Op: LessThan, Value: 0.0}, `"value":0.5`, Unmatched),
		Entry("a field the payload lacks", Where{Field: "line", Op: Equals, Value: 2}, `"part":"P-7"`, FieldMissing),
		Entry("a nested key, which is no top-level field",
			Where{Field: "order.id", Op: Equals, Value: "ORD-1"}, `"order":{"id":"ORD-1"}`, FieldMissing),
	)

	It("counts an event that meets no route by the first route that cannot compare it", func() {
		r = rerouter(Config{From: byLine.From, Events: byLine.Events, Routes: []Route{
			{Where: Where{Field: "line", Op: Equals, Value: 1}, To: "acme.cologne.packaging.line-1"},
			{Where: Where{Field: "station", Op: Equals, Value: "S-1"}, To: "acme.cologne.packaging.station-1"},
		}})
		Expect(r.Handle(mes+partTag, event(`"line":3,"station":"S-2"`), true).Outcome).To(Equal(Unmatched))
		Expect(r.Handle(mes+partTag, event(`"line":3`), true).Outcome).To(Equal(FieldMissing))
		Expect(r.Handle(mes+partTag, event(`"line":"1","station":"S-2"`), true).Outcome).To(Equal(WrongType))
		Expect(r.Handle(mes+partTag, event(`"line":"1"`), true).Outcome).To(Equal(WrongType))
		// A route the event meets counts, whatever the routes before it
		// could not compare.
		Expect(r.Handle(mes+partTag, event(`"station":"S-1"`), true).Outcome).To(Equal(Rerouted))
	})

	DescribeTable("skips an event as invalid",
		func(payload string) {
			res := r.Handle(mes+partTag, []byte(payload), true)
			Expect(res.Messages).To(BeEmpty())
			Expect(res.Outcome).To(Equal(Invalid))
		},
		Entry("not JSON", `P-7`),
		Entry("a JSON array", `[1,2]`),
		Entry("without timestamp_ms", `{"line":2,"part":"P-7"}`),
		Entry("with timestamp_ms 0", `{"timestamp_ms":0,"line":2,"part":"P-7"}`),
		Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"line":2,"part":"P-7"}`),
		Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"line":2,"part":"P-7"}`),
		Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","line":2,"part":"P-7"}`),
	)

	DescribeTable("ignores a message that is no event",
		func(key string) {
			res := r.Handle(key, part(t0, 2, 7), true)
			Expect(res.Messages).To(BeEmpty())
			Expect(res.Outcome).To(Equal(Ignored))
		},
		Entry("another tag at from", mes+"._raw.order_number"),
		Entry("the tag at another location", "umh.v1.acme.cologne.packaging.filler-1"+partTag),
		Entry("the reroute's own output", line2+partTag),
		Entry("a location below from", mes+".archive"+partTag),
		Entry("a virtual path below the tag", mes+partTag+".detail"),
		Entry("the same name under another data contract", mes+"._historian.part_event"),
		Entry("a key outside the UNS", "some-other-key"),
	)

	It("never reads what it writes", func() {
		// umh.messages hands the reroute every message, its own output
		// included. Each output event still meets its route, so append it
		// to what the reroute reads next, as the uns output would.
		var queue []unsstream.Message
		for n := range 10 {
			queue = append(queue, unsstream.Message{Topic: mes + partTag, Payload: part(t0+int64(n)*2_000, 1+n%2, n)})
		}
		written := 0
		for step := 0; len(queue) > 0 && step < 1_000; step++ {
			res := r.Handle(queue[0].Topic, queue[0].Payload, true)
			queue = append(queue[1:], res.Messages...)
			written += len(res.Messages)
		}
		Expect(queue).To(BeEmpty())
		Expect(written).To(Equal(10))
	})

	It("writes each event once, with its timestamp_ms, in the order of the topic it reads", func() {
		// A time-series topic split by value: each topic the reroute writes
		// holds part of the topic it reads, in its order, so timestamp_ms
		// only grows there and never repeats.
		r = rerouter(Config{From: byLine.From, Events: "_raw.temperature", Routes: []Route{
			{Where: Where{Field: "value", Op: GreaterThan, Value: 80}, To: "acme.cologne.packaging.hot"},
			{Where: Where{Field: "value", Op: LessThan, Value: 20}, To: "acme.cologne.packaging.cold"},
		}})
		last := map[string]int64{}
		written := 0
		for n := range 100 {
			ms := t0 + int64(n)*1_000
			res := r.Handle(mes+"._raw.temperature", []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%d}`, ms, n*37%100)), true)
			Expect(res.Messages).To(Or(BeEmpty(), HaveLen(1)))
			for _, msg := range res.Messages {
				fields, at, ok := unsstream.ParsePayload(msg.Payload)
				Expect(ok).To(BeTrue())
				Expect(unsstream.IsTimeSeries(fields)).To(BeTrue())
				Expect(at).To(Equal(ms))
				Expect(at).To(BeNumerically(">", last[msg.Topic]))
				last[msg.Topic] = at
				written++
			}
		}
		Expect(last).To(HaveKey("umh.v1.acme.cologne.packaging.hot._raw.temperature"))
		Expect(last).To(HaveKey("umh.v1.acme.cologne.packaging.cold._raw.temperature"))
		Expect(written).To(Equal(39)) // 19 values above 80, 20 below 20
	})

	It("keeps no state: an event gives the same output whatever came before, live or not", func() {
		_, stateful := any(r).(unsstream.Stateful)
		Expect(stateful).To(BeFalse())

		payload := part(t0, 2, 7)
		first := r.Handle(mes+partTag, payload, true)
		r.Handle(mes+partTag, part(t0+2_000, 1, 8), true)
		r.Handle(mes+"._raw.order_number", event(`"value":"ORD-1"`), true)
		Expect(r.Handle(mes+partTag, payload, true)).To(Equal(first))
		Expect(r.Handle(mes+partTag, payload, false)).To(Equal(first))
	})

	It("passes a repeat or a late event on as the topic it reads has it", func() {
		// Without state, the reroute cannot tell a late event. A reader of
		// the topic it writes skips the event there, as it would where the
		// reroute read it.
		for _, ms := range []int64{t0 + 2_000, t0 + 2_000, t0} {
			res := r.Handle(mes+partTag, part(ms, 2, 7), true)
			Expect(res.Outcome).To(Equal(Rerouted))
			Expect(res.Messages).To(Equal([]unsstream.Message{{Topic: line2 + partTag, Payload: part(ms, 2, 7)}}))
		}
	})
})

var _ = Describe("Config", func() {
	It("accepts the example", func() {
		Expect(byLine.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg Config, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
			_, err := NewRerouter(cfg)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("no from", Config{Events: byLine.Events, Routes: byLine.Routes}, "from:"),
		Entry("a from with a data contract", Config{From: "acme._raw", Events: byLine.Events, Routes: byLine.Routes}, "from:"),
		Entry("events without data contract", Config{From: byLine.From, Events: "part_event", Routes: byLine.Routes}, "events:"),
		Entry("no routes", Config{From: byLine.From, Events: byLine.Events}, "routes: give at least one route"),
		Entry("a route to an invalid location", Config{From: byLine.From, Events: byLine.Events, Routes: []Route{
			{Where: byLine.Routes[0].Where, To: "acme..line-1"},
		}}, "route 1: to:"),
		Entry("a route to from, where the reroute would read its own output", Config{From: byLine.From, Events: byLine.Events, Routes: []Route{
			byLine.Routes[0],
			{Where: byLine.Routes[1].Where, To: byLine.From},
		}}, "route 2: to: must differ from from"),
		Entry("a condition without field", oneRoute(Where{Op: Equals, Value: 2}), "route 1: where: field:"),
		Entry("a condition without comparison", oneRoute(Where{Field: "line"}), "route 1: where: give one of equals, not_equals"),
		Entry("an unknown comparison", oneRoute(Where{Field: "line", Op: "contains", Value: "2"}), "where: give one of"),
		Entry("equals without value", oneRoute(Where{Field: "line", Op: Equals}), "where: equals: give a value"),
		Entry("not_equals null", oneRoute(Where{Field: "line", Op: NotEquals, Value: nil}), "where: not_equals: give a value"),
		Entry("one_of without a list", oneRoute(Where{Field: "line", Op: OneOf, Value: 2}), "where: one_of: give a list"),
		Entry("one_of with an empty list", oneRoute(Where{Field: "line", Op: OneOf, Value: []any{}}), "where: one_of: give a list"),
		Entry("one_of with null", oneRoute(Where{Field: "line", Op: OneOf, Value: []any{1, nil}}), "where: one_of: give a value"),
		Entry("greater_than a string", oneRoute(Where{Field: "value", Op: GreaterThan, Value: "100"}), "where: greater_than: give a number"),
		Entry("a value JSON cannot hold", oneRoute(Where{Field: "value", Op: LessThan, Value: math.Inf(1)}), "where: less_than:"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(byLineYAML, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(byLine))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	DescribeTable("compares a YAML value as a JSON value",
		func(comparison string, fields string, want string) {
			parsed, err := configSpec().ParseYAML(`
consumer_group: reroute-test
from: acme.cologne.mes
events: _raw.part_event
routes:
  - where:
      field: line
      `+comparison+`
    to: acme.cologne.packaging.line-2
`, nil)
			Expect(err).NotTo(HaveOccurred())
			cfg, err := parseConfig(parsed)
			Expect(err).NotTo(HaveOccurred())
			Expect(rerouter(cfg).Handle(mes+partTag, event(fields), true).Outcome).To(Equal(want))
		},
		Entry("a number", "equals: 2", `"line":2`, Rerouted),
		Entry("a number, which is no string", "equals: 2", `"line":"2"`, WrongType),
		Entry("a quoted number, which is a string", `equals: "2"`, `"line":"2"`, Rerouted),
		Entry("a word, which is a string", "equals: L2", `"line":"L2"`, Rerouted),
		Entry("a list", "one_of: [1, 2]", `"line":2`, Rerouted),
		Entry("a list of words", "one_of: [L1, L2]", `"line":"L2"`, Rerouted),
		Entry("a limit", "greater_than: 1.5", `"line":2`, Rerouted),
	)

	DescribeTable("refuses YAML",
		func(routes string, message string) {
			parsed, err := configSpec().ParseYAML(`
consumer_group: reroute-test
from: acme.cologne.mes
events: _raw.part_event
`+routes, nil)
			if err == nil {
				_, err = newInput(parsed, service.MockResources())
			}
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("no route", "routes: []", "routes: give at least one route"),
		Entry("two comparisons in one condition", `
routes:
  - where:
      field: line
      equals: 2
      one_of: [2, 3]
    to: acme.cologne.packaging.line-2
`, "route 1: where: give only one of"),
		Entry("a condition without comparison", `
routes:
  - where:
      field: line
    to: acme.cologne.packaging.line-2
`, "route 1: where: give one of"),
		Entry("equals without value", `
routes:
  - where:
      field: line
      equals:
    to: acme.cologne.packaging.line-2
`, "route 1: where: equals: give a value"),
		Entry("greater_than a word", `
routes:
  - where:
      field: line
      greater_than: high
    to: acme.cologne.packaging.line-2
`, "greater_than"),
		Entry("a route without where", `
routes:
  - to: acme.cologne.packaging.line-2
`, "where.field"),
		Entry("a route without to", `
routes:
  - where:
      field: line
      equals: 2
`, "'to' is required"),
		Entry("a route to from", `
routes:
  - where:
      field: line
      equals: 2
    to: acme.cologne.mes
`, "route 1: to: must differ from from"),
	)

	It("needs a consumer group", func() {
		parsed, err := configSpec().ParseYAML(`
from: acme.cologne.mes
events: _raw.part_event
routes:
  - where:
      field: line
      equals: 2
    to: acme.cologne.packaging.line-2
`, nil)
		if err == nil {
			_, err = newInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("consumer_group")))
	})
})
