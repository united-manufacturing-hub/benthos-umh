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

package join_plugin

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

const (
	t0       = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	filler1  = "umh.v1.acme.cologne.packaging.filler-1"
	filler2  = "umh.v1.acme.cologne.packaging.filler-2"
	tempTag  = "._raw.temperature"
	orderTag = "._raw.order_number"
)

var orderJoin = JoinConfig{
	Events: "_raw.temperature",
	With:   map[string]string{"order_number": "_raw.order_number"},
	Output: "_with_order.temperature",
}

// ts builds a time-series payload.
func ts(ms int64, value string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%s}`, ms, value))
}

var _ = Describe("Joiner", func() {
	var j *Joiner

	BeforeEach(func() {
		j = NewJoiner(orderJoin)
	})

	// order applies an order number message and returns its outcome.
	order := func(location string, ms int64, number string) Outcome {
		msg, outcome := j.Handle(location+orderTag, ts(ms, `"`+number+`"`), true)
		Expect(msg).To(BeNil())
		return outcome
	}

	Describe("an event", func() {
		It("gets the order that was valid at its timestamp_ms, at its location", func() {
			Expect(order(filler1, t0, "ORD-1")).To(Equal(Changed))
			Expect(order(filler1, t0+10_000, "ORD-2")).To(Equal(Changed))

			// The temperature source lags behind the order source: the event
			// arrives after ORD-2 but happened while ORD-1 ran.
			msg, outcome := j.Handle(filler1+tempTag, ts(t0+5_000, "21.5"), true)
			Expect(outcome).To(Equal(Joined))
			Expect(msg.Topic).To(Equal(filler1 + "._with_order.temperature"))
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"value":21.5,"order_number":"ORD-1","order_number_timestamp_ms":%d}`, t0+5_000, t0)))

			msg, _ = j.Handle(filler1+tempTag, ts(t0+10_000, "22.5"), true)
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"value":22.5,"order_number":"ORD-2","order_number_timestamp_ms":%d}`, t0+10_000, t0+10_000)))
		})

		It("gets null before the first order of its location", func() {
			order(filler1, t0+1_000, "ORD-1")
			msg, outcome := j.Handle(filler1+tempTag, ts(t0, "21.5"), true)
			Expect(outcome).To(Equal(Unmatched))
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"value":21.5,"order_number":null,"order_number_timestamp_ms":null}`, t0)))
		})

		It("never gets the order of another location", func() {
			order(filler1, t0, "ORD-1")
			msg, outcome := j.Handle(filler2+tempTag, ts(t0+1_000, "21.5"), true)
			Expect(outcome).To(Equal(Unmatched))
			Expect(msg.Topic).To(Equal(filler2 + "._with_order.temperature"))
		})

		It("keeps the fields of a relational payload and is never skipped as late", func() {
			order(filler1, t0, "ORD-1")
			event := fmt.Sprintf(`{"timestamp_ms":%d,"part":"P-7","result":"ok"}`, t0+2_000)
			for range 2 {
				msg, outcome := j.Handle(filler1+tempTag, []byte(event), true)
				Expect(outcome).To(Equal(Joined))
				Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
					`{"timestamp_ms":%d,"part":"P-7","result":"ok","order_number":"ORD-1","order_number_timestamp_ms":%d}`, t0+2_000, t0)))
			}
		})

		It("skips a time-series event that repeats or goes back in time on its topic", func() {
			_, outcome := j.Handle(filler1+tempTag, ts(t0+2_000, "21.5"), true)
			Expect(outcome).To(Equal(Unmatched))

			msg, outcome := j.Handle(filler1+tempTag, ts(t0+2_000, "21.5"), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Repeat))

			msg, outcome = j.Handle(filler1+tempTag, ts(t0+1_000, "20.0"), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Late))

			// Another topic has its own order in time.
			_, outcome = j.Handle(filler2+tempTag, ts(t0+1_000, "20.0"), true)
			Expect(outcome).To(Equal(Unmatched))
		})

		DescribeTable("is skipped as invalid",
			func(payload string) {
				msg, outcome := j.Handle(filler1+tempTag, []byte(payload), true)
				Expect(msg).To(BeNil())
				Expect(outcome).To(Equal(Invalid))
			},
			Entry("not JSON", `21.5`),
			Entry("a JSON array", `[1,2]`),
			Entry("without timestamp_ms", `{"value":21.5}`),
			Entry("with timestamp_ms 0", `{"timestamp_ms":0,"value":21.5}`),
			Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"value":21.5}`),
			Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"value":21.5}`),
			Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","value":21.5}`),
		)
	})

	Describe("before the resume point", func() {
		It("updates the state but emits nothing", func() {
			order(filler1, t0, "ORD-1")
			msg, outcome := j.Handle(filler1+tempTag, ts(t0+1_000, "21.5"), false)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Replayed))

			// The replayed event counts for the order in time of its topic.
			_, outcome = j.Handle(filler1+tempTag, ts(t0+1_000, "21.5"), true)
			Expect(outcome).To(Equal(Repeat))
			_, outcome = j.Handle(filler1+tempTag, ts(t0+2_000, "21.7"), true)
			Expect(outcome).To(Equal(Joined))
		})
	})

	Describe("the history of a joined tag", func() {
		It("keeps only changes, so an event gets the time the value started", func() {
			Expect(order(filler1, t0, "ORD-1")).To(Equal(Changed))
			Expect(order(filler1, t0+1_000, "ORD-1")).To(Equal(Unchanged))
			Expect(order(filler1, t0+2_000, "ORD-1")).To(Equal(Unchanged))
			msg, _ := j.Handle(filler1+tempTag, ts(t0+3_000, "21.5"), true)
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"value":21.5,"order_number":"ORD-1","order_number_timestamp_ms":%d}`, t0+3_000, t0)))
			locations, changes := j.Stats()
			Expect(locations).To(Equal(1))
			Expect(changes).To(Equal(1))
		})

		It("puts a late change in its place by timestamp_ms", func() {
			order(filler1, t0, "ORD-1")
			order(filler1, t0+20_000, "ORD-3")
			// ORD-2 started at +10 s, but its message arrives last. No event
			// was joined yet, so no event got the wrong order.
			Expect(order(filler1, t0+10_000, "ORD-2")).To(Equal(Changed))

			for at, want := range map[int64]string{t0 + 5_000: "ORD-1", t0 + 15_000: "ORD-2", t0 + 25_000: "ORD-3"} {
				c, ok := j.history["acme.cologne.packaging.filler-1"]["order_number"].at(at)
				Expect(ok).To(BeTrue())
				Expect(string(c.value)).To(Equal(`"` + want + `"`))
			}
		})

		It("flags a change that arrives after an event it applies to", func() {
			order(filler1, t0, "ORD-1")
			msg, _ := j.Handle(filler1+tempTag, ts(t0+12_000, "21.5"), true)
			Expect(msg.Payload).To(ContainSubstring(`"ORD-1"`))

			// The order source lags behind: ORD-2 started at +11 s, before the
			// event at +12 s, but reaches the UNS after it.
			Expect(order(filler1, t0+11_000, "ORD-2")).To(Equal(ChangedLate))
			msg, _ = j.Handle(filler1+tempTag, ts(t0+13_000, "21.6"), true)
			Expect(msg.Payload).To(ContainSubstring(`"ORD-2"`))

			// Repeating the value changes nothing, so nothing is late.
			Expect(order(filler1, t0+11_000, "ORD-2")).To(Equal(Unchanged))
			// At another location, no event was joined yet.
			Expect(order(filler2, t0+11_000, "ORD-2")).To(Equal(Changed))
		})

		It("drops a later entry that a late change makes redundant", func() {
			order(filler1, t0, "ORD-1")
			order(filler1, t0+20_000, "ORD-2")
			Expect(order(filler1, t0+10_000, "ORD-2")).To(Equal(Changed))
			h := j.history["acme.cologne.packaging.filler-1"]["order_number"]
			Expect(h.changes).To(HaveLen(2))
			Expect(h.changes[1].ts).To(Equal(t0 + 10_000))
		})

		It("keeps the first of two messages with the same timestamp_ms", func() {
			order(filler1, t0, "ORD-1")
			Expect(order(filler1, t0, "ORD-9")).To(Equal(Unchanged))
			c, _ := j.history["acme.cologne.packaging.filler-1"]["order_number"].at(t0)
			Expect(string(c.value)).To(Equal(`"ORD-1"`))
		})

		It("adds a relational payload without its timestamp_ms", func() {
			payload := fmt.Sprintf(`{"timestamp_ms":%d,"order_id":"ORD-1","product":"cola"}`, t0)
			_, outcome := j.Handle(filler1+orderTag, []byte(payload), true)
			Expect(outcome).To(Equal(Changed))
			msg, _ := j.Handle(filler1+tempTag, ts(t0+1_000, "21.5"), true)
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"value":21.5,"order_number":{"order_id":"ORD-1","product":"cola"},"order_number_timestamp_ms":%d}`, t0+1_000, t0)))
		})

		It("ignores an invalid message", func() {
			_, outcome := j.Handle(filler1+orderTag, []byte(`{"value":"ORD-1"}`), true)
			Expect(outcome).To(Equal(Invalid))
			locations, changes := j.Stats()
			Expect(locations).To(BeZero())
			Expect(changes).To(BeZero())
		})
	})

	It("adds every tag in with, and null for the ones without a value", func() {
		j = NewJoiner(JoinConfig{
			Events: "_raw.temperature",
			With:   map[string]string{"order_number": "_raw.order_number", "shift": "_raw.shift"},
			Output: "_with_order.temperature",
		})
		order(filler1, t0, "ORD-1")
		msg, outcome := j.Handle(filler1+tempTag, ts(t0+1_000, "21.5"), true)
		Expect(outcome).To(Equal(Unmatched))
		Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
			`{"timestamp_ms":%d,"value":21.5,"order_number":"ORD-1","order_number_timestamp_ms":%d,"shift":null,"shift_timestamp_ms":null}`, t0+1_000, t0)))
	})

	DescribeTable("ignores a message outside the join",
		func(key string) {
			msg, outcome := j.Handle(key, ts(t0, "1"), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Ignored))
		},
		Entry("another tag", filler1+"._raw.pressure"),
		Entry("the join's own output", filler1+"._with_order.temperature"),
		Entry("the same name under another data contract", filler1+"._historian.temperature"),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.temperature"),
	)
})

var _ = Describe("JoinConfig", func() {
	It("accepts the order example", func() {
		Expect(orderJoin.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg JoinConfig, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("an event tag without data contract",
			JoinConfig{Events: "temperature", With: orderJoin.With, Output: orderJoin.Output}, "events:"),
		Entry("an output that is the event tag",
			JoinConfig{Events: "_raw.temperature", With: orderJoin.With, Output: "_raw.temperature"}, "output: must differ"),
		Entry("no tags to join",
			JoinConfig{Events: "_raw.temperature", Output: orderJoin.Output}, "with: name at least one tag"),
		Entry("the field value",
			JoinConfig{Events: "_raw.temperature", With: map[string]string{"value": "_raw.order_number"}, Output: orderJoin.Output}, "cannot be an output field"),
		Entry("a field ending in _timestamp_ms",
			JoinConfig{Events: "_raw.temperature", With: map[string]string{"order_timestamp_ms": "_raw.order_number"}, Output: orderJoin.Output}, "cannot be an output field"),
		Entry("a joined tag that is the event tag",
			JoinConfig{Events: "_raw.temperature", With: map[string]string{"order_number": "_raw.temperature"}, Output: orderJoin.Output}, "already used by events"),
		Entry("an invalid tag path",
			JoinConfig{Events: "_raw.temperature", With: map[string]string{"order_number": "_raw..order"}, Output: orderJoin.Output}, "not a valid tag path"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: temperature-with-order
events: _raw.temperature
with:
  order_number: _raw.order_number
output: _with_order.temperature
`, nil)
		Expect(err).NotTo(HaveOccurred())
		in, err := newJoinInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
		Expect(in.cfg).To(Equal(orderJoin))
		Expect(in.group).To(Equal("temperature-with-order"))
		Expect(in.broker).To(Equal("localhost:9092"))
	})

	It("needs a consumer group", func() {
		parsed, err := configSpec().ParseYAML(`
events: _raw.temperature
with:
  order_number: _raw.order_number
output: _with_order.temperature
`, nil)
		if err == nil {
			_, err = newJoinInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("consumer_group")))
	})
})

var _ = Describe("offsetTracker", func() {
	It("commits nothing before the resume point", func() {
		t := newOffsetTracker(map[int32]int64{0: 100}, map[int32]int64{0: 0})
		t.read(0, 50)
		Expect(t.toCommit()).To(BeEmpty())
		t.read(0, 99)
		Expect(t.toCommit()).To(BeEmpty())
		t.read(0, 100)
		Expect(t.toCommit()).To(Equal(map[int32]int64{0: 101}))
	})

	It("commits up to the first event the output has not acknowledged", func() {
		t := newOffsetTracker(map[int32]int64{0: 10}, nil)
		first := t.emit(0, 10)
		t.read(0, 10)
		second := t.emit(0, 12)
		t.read(0, 12)
		t.read(0, 13)
		Expect(t.toCommit()).To(BeEmpty())

		// Acknowledged out of order: the first event still holds the commit.
		t.ack([]*emitted{second})
		Expect(t.toCommit()).To(BeEmpty())

		t.ack([]*emitted{first})
		Expect(t.toCommit()).To(Equal(map[int32]int64{0: 14}))
		t.markCommitted(map[int32]int64{0: 14})
		Expect(t.toCommit()).To(BeEmpty())
	})

	It("keeps the partitions apart", func() {
		t := newOffsetTracker(map[int32]int64{0: 0, 1: 0}, nil)
		t.emit(0, 0)
		t.read(0, 0)
		t.read(1, 0)
		Expect(t.toCommit()).To(Equal(map[int32]int64{1: 1}))
	})

	It("counts messages deleted by the retention as handled", func() {
		t := newOffsetTracker(map[int32]int64{0: 5}, map[int32]int64{0: 40})
		Expect(t.toCommit()).To(Equal(map[int32]int64{0: 40}))
		Expect(t.reached(map[int32]int64{0: 40})).To(BeTrue())
		Expect(t.reached(map[int32]int64{0: 41})).To(BeFalse())
	})
})
