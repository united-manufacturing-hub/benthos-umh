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

package send_on_trigger_plugin

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0          = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	press1      = "umh.v1.acme.cologne.packaging.press-1"
	press2      = "umh.v1.acme.cologne.packaging.press-2"
	pressure    = "._raw.pressure"
	temperature = "._raw.temperature"
	order       = "._raw.order"
	finished    = "._raw.part_finished"
	cycleDone   = "._raw.cycle_done"
	snapshotTag = "._snapshot.part_finished"
)

// partSnapshot sends every _raw value of a press when a part finishes.
var partSnapshot = Config{
	Trigger: "_raw.part_finished",
	Values:  []string{"_raw"},
	Output:  "_snapshot.part_finished",
}

// cycleSnapshot has a time-series trigger.
var cycleSnapshot = Config{
	Trigger: "_raw.cycle_done",
	Values:  []string{"_raw"},
	Output:  "_snapshot.cycle_done",
}

// ts builds a time-series payload.
func ts(ms int64, value string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%s}`, ms, value))
}

// part builds a relational trigger: the part that finished at ms.
func part(ms int64, id string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"part_id":%q}`, ms, id))
}

// orderRecord builds a relational value: the order that started at ms.
func orderRecord(ms int64, id string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"order_id":%q,"product":"cola"}`, ms, id))
}

var _ = Describe("Snapshotter", func() {
	var s *Snapshotter

	BeforeEach(func() {
		s = NewSnapshotter(partSnapshot)
	})

	// handle applies a live message.
	handle := func(key string, payload []byte) unsstream.Result {
		return s.Handle(key, payload, true)
	}

	// send applies a live trigger and returns the payload of its snapshot.
	send := func(key string, payload []byte) []byte {
		res := handle(key, payload)
		Expect(res.Messages).To(HaveLen(1))
		return res.Messages[0].Payload
	}

	Describe("a trigger", func() {
		It("gets the value every tag had at its timestamp_ms, and the time that value started", func() {
			Expect(handle(press1+pressure, ts(t0, "4.2")).Outcome).To(Equal(Changed))
			Expect(handle(press1+pressure, ts(t0+1_000, "4.2")).Outcome).To(Equal(Unchanged))
			Expect(handle(press1+temperature, ts(t0+1_500, "21.5")).Outcome).To(Equal(Changed))
			// The trigger lags behind the values: these changed after the
			// part finished.
			handle(press1+pressure, ts(t0+3_000, "4.9"))
			handle(press1+temperature, ts(t0+3_000, "22.0"))

			res := handle(press1+finished, part(t0+2_000, "P-7"))
			Expect(res.Outcome).To(Equal(Sent))
			Expect(res.Warning).NotTo(HaveOccurred())
			Expect(res.Messages).To(HaveLen(1))
			Expect(res.Messages[0].Topic).To(Equal(press1 + snapshotTag))
			Expect(res.Messages[0].Payload).To(MatchJSON(fmt.Sprintf(`{
				"timestamp_ms": %d,
				"trigger": {"part_id": "P-7"},
				"values": {
					"_raw.pressure": {"timestamp_ms": %d, "value": 4.2},
					"_raw.temperature": {"timestamp_ms": %d, "value": 21.5}
				}}`, t0+2_000, t0, t0+1_500)))
		})

		It("writes a relational snapshot with the trigger's timestamp_ms", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			fields, at, ok := unsstream.ParsePayload(send(press1+finished, part(t0+1_000, "P-1")))
			Expect(ok).To(BeTrue())
			Expect(at).To(Equal(t0 + 1_000))
			Expect(unsstream.IsTimeSeries(fields)).To(BeFalse())
		})

		It("takes every tag below an entry of values, by its tag path", func() {
			s = NewSnapshotter(Config{Trigger: "_raw.part_finished", Values: []string{"_raw.axis"}, Output: "_snapshot.part_finished"})
			handle(press1+"._raw.axis.x.position", ts(t0, "12.5"))
			handle(press1+"._raw.axis.y.position", ts(t0, "3.25"))
			handle(press1+"._raw.axis", ts(t0, `"homed"`))
			Expect(handle(press1+pressure, ts(t0, "4.2")).Outcome).To(Equal(Ignored))
			Expect(handle(press1+"._raw.axis_load", ts(t0, "0.7")).Outcome).To(Equal(Ignored))

			Expect(send(press1+finished, part(t0+1_000, "P-1"))).To(MatchJSON(fmt.Sprintf(`{
				"timestamp_ms": %d,
				"trigger": {"part_id": "P-1"},
				"values": {
					"_raw.axis": {"timestamp_ms": %d, "value": "homed"},
					"_raw.axis.x.position": {"timestamp_ms": %d, "value": 12.5},
					"_raw.axis.y.position": {"timestamp_ms": %d, "value": 3.25}
				}}`, t0+1_000, t0, t0, t0)))
		})

		It("gets null for an entry of values without a value at its time", func() {
			s = NewSnapshotter(Config{
				Trigger: "_raw.part_finished",
				Values:  []string{"_raw.pressure", "_raw.temperature"},
				Output:  "_snapshot.part_finished",
			})
			handle(press1+pressure, ts(t0, "4.2"))
			handle(press1+temperature, ts(t0+2_000, "21.5")) // after the trigger

			res := handle(press1+finished, part(t0+1_000, "P-1"))
			Expect(res.Outcome).To(Equal(Unmatched))
			Expect(res.Messages[0].Payload).To(MatchJSON(fmt.Sprintf(`{
				"timestamp_ms": %d,
				"trigger": {"part_id": "P-1"},
				"values": {"_raw.pressure": {"timestamp_ms": %d, "value": 4.2}, "_raw.temperature": null}
				}`, t0+1_000, t0)))
		})

		It("never gets a value of another location", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			res := handle(press2+finished, part(t0+1_000, "P-1"))
			Expect(res.Outcome).To(Equal(Unmatched))
			Expect(res.Messages[0].Topic).To(Equal(press2 + snapshotTag))
			Expect(res.Messages[0].Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms": %d, "trigger": {"part_id": "P-1"}, "values": {"_raw": null}}`, t0+1_000)))
		})

		It("never takes the trigger, its own snapshots or a tag outside values", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			Expect(handle(press1+"._historian.pressure", ts(t0, "9.9")).Outcome).To(Equal(Ignored))
			first := handle(press1+finished, part(t0+1_000, "P-1"))
			Expect(first.Messages).To(HaveLen(1))

			// The input reads its own snapshot back from umh.messages.
			Expect(handle(first.Messages[0].Topic, first.Messages[0].Payload).Outcome).To(Equal(Ignored))
			Expect(send(press1+finished, part(t0+2_000, "P-2"))).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms": %d, "trigger": {"part_id": "P-2"}, "values": {"_raw.pressure": {"timestamp_ms": %d, "value": 4.2}}}`, t0+2_000, t0)))
			Expect(s.Stats()).To(Equal("1 changes of 1 tags at 1 locations"))
		})

		It("is sent when relational, even late, and gives the same snapshot when repeated", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			handle(press1+pressure, ts(t0+10_000, "4.9"))
			Expect(handle(press1+finished, part(t0+12_000, "P-2")).Outcome).To(Equal(Sent))

			// P-1 finished before P-2, but its message reaches the UNS after it.
			late := handle(press1+finished, part(t0+5_000, "P-1"))
			Expect(late.Outcome).To(Equal(Sent))
			Expect(late.Messages[0].Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms": %d, "trigger": {"part_id": "P-1"}, "values": {"_raw.pressure": {"timestamp_ms": %d, "value": 4.2}}}`, t0+5_000, t0)))

			// The source sends P-1 again: the same snapshot, so a consumer
			// recognizes the repeat by the part id.
			Expect(handle(press1+finished, part(t0+5_000, "P-1"))).To(Equal(late))
		})

		DescribeTable("is skipped as invalid",
			func(payload string) {
				Expect(handle(press1+finished, []byte(payload))).To(Equal(unsstream.Result{Outcome: Invalid}))
			},
			Entry("not JSON", `P-1`),
			Entry("a JSON array", `[1,2]`),
			Entry("without timestamp_ms", `{"part_id":"P-1"}`),
			Entry("with timestamp_ms 0", `{"timestamp_ms":0,"part_id":"P-1"}`),
			Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"part_id":"P-1"}`),
			Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"part_id":"P-1"}`),
			Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","part_id":"P-1"}`),
		)
	})

	Describe("a time-series trigger", func() {
		BeforeEach(func() {
			s = NewSnapshotter(cycleSnapshot)
		})

		It("is sent with its value", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			res := handle(press1+cycleDone, ts(t0+1_000, "true"))
			Expect(res.Outcome).To(Equal(Sent))
			Expect(res.Messages[0].Topic).To(Equal(press1 + "._snapshot.cycle_done"))
			Expect(res.Messages[0].Payload).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms": %d, "trigger": true, "values": {"_raw.pressure": {"timestamp_ms": %d, "value": 4.2}}}`, t0+1_000, t0)))
		})

		It("is skipped if it repeats or goes back in time at its location", func() {
			Expect(handle(press1+cycleDone, ts(t0+2_000, "true")).Outcome).To(Equal(Unmatched))
			Expect(handle(press1+cycleDone, ts(t0+2_000, "true"))).To(Equal(unsstream.Result{Outcome: Repeat}))
			Expect(handle(press1+cycleDone, ts(t0+1_000, "true"))).To(Equal(unsstream.Result{Outcome: Late}))
			// Another location has its own order in time.
			Expect(handle(press2+cycleDone, ts(t0+1_000, "true")).Outcome).To(Equal(Unmatched))
		})

		It("never gives a snapshot that repeats or goes back in time on its topic", func() {
			var written []int64
			for _, ms := range []int64{t0 + 1_000, t0 + 1_000, t0 + 3_000, t0 + 2_000, t0 + 3_000, t0 + 4_000} {
				for _, msg := range handle(press1+cycleDone, ts(ms, "true")).Messages {
					_, at, ok := unsstream.ParsePayload(msg.Payload)
					Expect(ok).To(BeTrue())
					written = append(written, at)
				}
			}
			Expect(written).To(Equal([]int64{t0 + 1_000, t0 + 3_000, t0 + 4_000}))
		})
	})

	Describe("a value", func() {
		It("is skipped if it is time-series and repeats or goes back in time on its topic", func() {
			Expect(handle(press1+pressure, ts(t0+2_000, "4.2")).Outcome).To(Equal(Changed))
			Expect(handle(press1+pressure, ts(t0+2_000, "4.3")).Outcome).To(Equal(Repeat))
			Expect(handle(press1+pressure, ts(t0+1_000, "4.0")).Outcome).To(Equal(Late))
			Expect(handle(press1+pressure, ts(t0+3_000, "4.2")).Outcome).To(Equal(Unchanged))
			// Another topic has its own order in time.
			Expect(handle(press1+temperature, ts(t0+1_000, "21.5")).Outcome).To(Equal(Changed))

			// The late pressure is not in the history.
			Expect(send(press1+finished, part(t0+1_500, "P-1"))).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms": %d, "trigger": {"part_id": "P-1"}, "values": {"_raw.temperature": {"timestamp_ms": %d, "value": 21.5}}}`, t0+1_500, t0+1_000)))
		})

		It("goes in its place by timestamp_ms if it is relational", func() {
			Expect(handle(press1+order, orderRecord(t0+10_000, "ORD-2")).Outcome).To(Equal(Changed))
			// ORD-1 started first, but its message reaches the UNS last.
			Expect(handle(press1+order, orderRecord(t0, "ORD-1")).Outcome).To(Equal(Changed))
			Expect(send(press1+finished, part(t0+5_000, "P-1"))).To(MatchJSON(fmt.Sprintf(`{
				"timestamp_ms": %d,
				"trigger": {"part_id": "P-1"},
				"values": {"_raw.order": {"timestamp_ms": %d, "value": {"order_id": "ORD-1", "product": "cola"}}}
				}`, t0+5_000, t0)))
		})

		It("is flagged if it changes the history after a trigger it applies to", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			Expect(send(press1+finished, part(t0+10_000, "P-1"))).To(ContainSubstring(`"value":4.2`))

			// The pressure source lags behind: 4.9 was measured at +9 s, before
			// the part finished, but reaches the UNS after its trigger.
			res := handle(press1+pressure, ts(t0+9_000, "4.9"))
			Expect(res.Outcome).To(Equal(ChangedLate))
			Expect(res.Messages).To(BeEmpty())
			Expect(classifier.Classify(res.Warning)).To(BeIdenticalTo(kindLateChange))
			Expect(send(press1+finished, part(t0+11_000, "P-2"))).To(ContainSubstring(`"value":4.9`))

			// Repeating the value changes nothing, so nothing is late.
			Expect(handle(press1+pressure, ts(t0+10_500, "4.9")).Outcome).To(Equal(Unchanged))
			// At another location, no trigger was handled yet.
			Expect(handle(press2+pressure, ts(t0+9_000, "4.9")).Outcome).To(Equal(Changed))
		})

		DescribeTable("is skipped as invalid",
			func(payload string) {
				Expect(handle(press1+pressure, []byte(payload))).To(Equal(unsstream.Result{Outcome: Invalid}))
				Expect(s.Stats()).To(Equal("0 changes of 0 tags at 0 locations"))
			},
			Entry("not JSON", `4.2`),
			Entry("without timestamp_ms", `{"value":4.2}`),
			Entry("with timestamp_ms 0", `{"timestamp_ms":0,"value":4.2}`),
			Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"value":4.2}`),
		)
	})

	Describe("before the resume point", func() {
		It("updates the state with a trigger but sends nothing", func() {
			handle(press1+pressure, ts(t0, "4.2"))
			Expect(s.Handle(press1+finished, part(t0+1_000, "P-1"), false)).To(Equal(unsstream.Result{Outcome: Replayed}))
			// The replayed trigger was sent before the restart, with the value
			// before this change.
			Expect(handle(press1+pressure, ts(t0+500, "4.3")).Outcome).To(Equal(ChangedLate))
		})

		It("counts a time-series trigger for the order in time of its topic", func() {
			s = NewSnapshotter(cycleSnapshot)
			Expect(s.Handle(press1+cycleDone, ts(t0+1_000, "true"), false).Outcome).To(Equal(Replayed))
			Expect(handle(press1+cycleDone, ts(t0+1_000, "true")).Outcome).To(Equal(Repeat))
			Expect(handle(press1+cycleDone, ts(t0+2_000, "true")).Outcome).To(Equal(Unmatched))
		})
	})

	DescribeTable("ignores a message outside the snapshot",
		func(key string) {
			Expect(handle(key, ts(t0, "1"))).To(Equal(unsstream.Result{Outcome: Ignored}))
		},
		Entry("a tag of another data contract", press1+"._historian.pressure"),
		Entry("its own output", press1+snapshotTag),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.pressure"),
	)
})

// uns is a stretch of umh.messages at two presses: values and triggers, a
// late and a repeated message, an invalid trigger, a snapshot read back and a
// tag outside values.
var uns = []unsstream.Message{
	{Topic: press1 + pressure, Payload: ts(t0, "4.2")},
	{Topic: press1 + temperature, Payload: ts(t0+500, "21.5")},
	{Topic: press2 + pressure, Payload: ts(t0+700, "5.1")},
	{Topic: press1 + finished, Payload: part(t0+1_000, "P-1")},
	{Topic: press1 + snapshotTag, Payload: []byte(fmt.Sprintf(`{"timestamp_ms":%d,"trigger":{"part_id":"P-1"},"values":{"_raw.pressure":{"timestamp_ms":%d,"value":4.2}}}`, t0+1_000, t0))},
	{Topic: press1 + pressure, Payload: ts(t0+800, "4.4")},         // changed late
	{Topic: press1 + pressure, Payload: ts(t0+600, "4.0")},         // late on its topic
	{Topic: press1 + pressure, Payload: ts(t0+2_000, "4.4")},       // unchanged
	{Topic: press1 + order, Payload: orderRecord(t0+300, "ORD-1")}, // relational, changed late
	{Topic: press2 + finished, Payload: part(t0+2_500, "P-9")},
	{Topic: press1 + finished, Payload: part(t0+3_000, "P-2")},
	{Topic: press1 + finished, Payload: part(t0+3_000, "P-2")},                                 // repeated
	{Topic: press1 + finished, Payload: []byte(`{"timestamp_ms":1765800003,"part_id":"P-3"}`)}, // in seconds: invalid
	{Topic: press1 + temperature, Payload: ts(t0+3_500, "22.0")},
	{Topic: press1 + "._historian.pressure", Payload: ts(t0+3_600, "1")},
	{Topic: press1 + finished, Payload: part(t0+4_000, "P-3")},
}

var _ = Describe("Snapshotter after a restart", func() {
	It("rebuilds from replayed messages the state it had live", func() {
		live, replayed := NewSnapshotter(partSnapshot), NewSnapshotter(partSnapshot)
		for _, msg := range uns {
			live.Handle(msg.Topic, msg.Payload, true)
			Expect(replayed.Handle(msg.Topic, msg.Payload, false).Messages).To(BeEmpty())
		}
		Expect(replayed).To(Equal(live))
		Expect(replayed.Stats()).To(Equal("6 changes of 4 tags at 2 locations"))
	})

	It("sends again exactly what it sent for the messages from the resume point on", func() {
		for resume := range len(uns) + 1 {
			before := NewSnapshotter(partSnapshot)
			var sent []unsstream.Message
			for i, msg := range uns {
				res := before.Handle(msg.Topic, msg.Payload, true)
				if i >= resume {
					sent = append(sent, res.Messages...)
				}
			}
			after := NewSnapshotter(partSnapshot)
			var again []unsstream.Message
			for i, msg := range uns {
				again = append(again, after.Handle(msg.Topic, msg.Payload, i >= resume).Messages...)
			}
			Expect(again).To(Equal(sent), "resume point %d", resume)
		}
	})
})

var _ = Describe("Config", func() {
	// modified returns partSnapshot changed by change.
	modified := func(change func(*Config)) Config {
		cfg := partSnapshot
		change(&cfg)
		return cfg
	}

	It("accepts the part example, with the trigger inside values", func() {
		Expect(partSnapshot.validate()).To(Succeed())
	})

	It("accepts tag paths, virtual paths and data contracts", func() {
		Expect(modified(func(c *Config) { c.Values = []string{"_raw.pressure", "_raw.axis", "_pump_v1"} }).validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg Config, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("a trigger without data contract",
			modified(func(c *Config) { c.Trigger = "part_finished" }), "trigger:"),
		Entry("an output that is no tag path",
			modified(func(c *Config) { c.Output = "_snapshot..part_finished" }), "output:"),
		Entry("an output that is the trigger",
			modified(func(c *Config) { c.Output = "_raw.part_finished" }), "output: must differ from trigger"),
		Entry("no values",
			modified(func(c *Config) { c.Values = nil }), "values: name at least one"),
		Entry("a value without data contract",
			modified(func(c *Config) { c.Values = []string{"raw"} }), "is not a tag path or a data contract"),
		Entry("a value with a wildcard",
			modified(func(c *Config) { c.Values = []string{"_raw.*"} }), "is not a tag path or a data contract"),
		Entry("a value that ends with a dot",
			modified(func(c *Config) { c.Values = []string{"_raw."} }), "is not a tag path or a data contract"),
		Entry("a value that is the trigger",
			modified(func(c *Config) { c.Values = []string{"_raw.part_finished"} }), "is the trigger"),
		Entry("values that hold the output",
			modified(func(c *Config) { c.Output = "_raw.snapshot" }), "holds the output"),
		Entry("a value that is the output",
			modified(func(c *Config) { c.Values = []string{"_raw.pressure", "_snapshot.part_finished"} }), "holds the output"),
		Entry("values that overlap",
			modified(func(c *Config) { c.Values = []string{"_raw.axis", "_raw"} }), "overlap"),
		Entry("a value named twice",
			modified(func(c *Config) { c.Values = []string{"_raw.pressure", "_raw.pressure"} }), "overlap"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: press-1-snapshot
trigger: _raw.part_finished
values: [_raw]
output: _snapshot.part_finished
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(partSnapshot))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	It("refuses in YAML a config that reads its own snapshots", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: press-1-snapshot
trigger: _raw.part_finished
values: [_raw]
output: _raw.snapshot
`, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = newInput(parsed, service.MockResources())
		Expect(err).To(MatchError(ContainSubstring("holds the output")))
	})

	It("needs a consumer group", func() {
		parsed, err := configSpec().ParseYAML(`
trigger: _raw.part_finished
values: [_raw]
output: _snapshot.part_finished
`, nil)
		if err == nil {
			_, err = newInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("consumer_group")))
	})
})
