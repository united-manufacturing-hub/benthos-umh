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

package derive_plugin

import (
	"encoding/json"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0          = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	palletizer1 = "umh.v1.acme.cologne.packaging.palletizer-1"
	palletizer2 = "umh.v1.acme.cologne.packaging.palletizer-2"

	stateMapping = `root = if this.fault == true { "fault" } else if this.value == true && this.speed.or(0) > 0 { "producing" } else { "idle" }`
)

var (
	partCount = DeriveConfig{
		Events:    "_raw.counter",
		Calculate: Increase,
		Output:    "_derived.part_count",
	}
	machineState = DeriveConfig{
		Events:  "_raw.running",
		With:    map[string]string{"speed": "_raw.speed", "fault": "_raw.fault"},
		Mapping: stateMapping,
		Output:  "_derived.state",
	}
)

// ts builds a time-series payload.
func ts(ms int64, value string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%s}`, ms, value))
}

// mustDerive returns a Deriver for a valid config.
func mustDerive(cfg DeriveConfig) *Deriver {
	d, err := NewDeriver(cfg)
	Expect(err).NotTo(HaveOccurred())
	return d
}

// withMapping returns a config that derives _derived.x from _raw.x with a
// mapping.
func withMapping(m string) DeriveConfig {
	return DeriveConfig{Events: "_raw.x", Mapping: m, Output: "_derived.x"}
}

// message is a message of umh.messages.
type message struct {
	topic   string
	payload []byte
}

var _ = Describe("Deriver", func() {
	var d *Deriver

	// handle applies a live message.
	handle := func(topic string, payload []byte) (*Message, Outcome) {
		msg, outcome, _ := d.Handle(topic, payload, true)
		return msg, outcome
	}

	// value applies a live event and returns the payload of its derived
	// message.
	value := func(topic string, payload []byte) string {
		msg, outcome := handle(topic, payload)
		Expect(outcome).To(Equal(Derived))
		return string(msg.Payload)
	}

	Describe("calculate: increase", func() {
		BeforeEach(func() {
			d = mustDerive(partCount)
		})

		counter := func(ms int64, v string) []byte { return ts(ms, v) }

		It("writes how much the counter went up since its previous message", func() {
			msg, outcome := handle(palletizer1+"._raw.counter", counter(t0, "10"))
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(NoResult), "the first message has nothing to compare with")

			msg, outcome = handle(palletizer1+"._raw.counter", counter(t0+1_000, "12"))
			Expect(outcome).To(Equal(Derived))
			Expect(msg.Topic).To(Equal(palletizer1 + "._derived.part_count"))
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"value":2}`, t0+1_000)))

			Expect(value(palletizer1+"._raw.counter", counter(t0+2_000, "12"))).To(MatchJSON(ts(t0+2_000, "0")))
			Expect(value(palletizer1+"._raw.counter", counter(t0+3_000, "15"))).To(MatchJSON(ts(t0+3_000, "3")))
		})

		DescribeTable("never gives a negative part count",
			func(before string, now string, want string) {
				handle(palletizer1+"._raw.counter", counter(t0, before))
				Expect(value(palletizer1+"._raw.counter", counter(t0+1_000, now))).To(MatchJSON(ts(t0+1_000, want)))
			},
			Entry("a counter that goes up", "5", "7", "2"),
			Entry("a counter that stays", "5", "5", "0"),
			Entry("a reset to 0", "1000", "0", "0"),
			Entry("a machine restart that counted 3 since", "1000", "3", "3"),
			Entry("a negative value", "5", "-2", "0"),
			Entry("a counter with decimals", "1.5", "2.75", "1.25"),
		)

		It("counts every location on its own", func() {
			handle(palletizer1+"._raw.counter", counter(t0, "100"))
			handle(palletizer2+"._raw.counter", counter(t0, "7"))
			Expect(value(palletizer2+"._raw.counter", counter(t0+1_000, "8"))).To(MatchJSON(ts(t0+1_000, "1")))
			Expect(value(palletizer1+"._raw.counter", counter(t0+1_000, "101"))).To(MatchJSON(ts(t0+1_000, "1")))
		})

		It("fails for a value that is no number, and the next one has nothing to compare with", func() {
			handle(palletizer1+"._raw.counter", counter(t0, "5"))
			msg, outcome, err := d.Handle(palletizer1+"._raw.counter", counter(t0+1_000, `"five"`), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Failed))
			Expect(err).To(MatchError(ContainSubstring("not a number")))

			_, outcome = handle(palletizer1+"._raw.counter", counter(t0+2_000, "7"))
			Expect(outcome).To(Equal(NoResult))
			Expect(value(palletizer1+"._raw.counter", counter(t0+3_000, "9"))).To(MatchJSON(ts(t0+3_000, "2")))
		})

		It("does not count the whole counter after a restart: the replay rebuilds the previous value", func() {
			for i, v := range []string{"100", "101", "103"} {
				msg, outcome, _ := d.Handle(palletizer1+"._raw.counter", counter(t0+int64(i)*1_000, v), false)
				Expect(msg).To(BeNil())
				Expect(outcome).To(Equal(Replayed))
			}
			Expect(value(palletizer1+"._raw.counter", counter(t0+3_000, "105"))).To(MatchJSON(ts(t0+3_000, "2")))

			// Without the replay, the first message after the restart has no
			// previous value, and gives nothing rather than 105 parts.
			d = mustDerive(partCount)
			_, outcome := handle(palletizer1+"._raw.counter", counter(t0+3_000, "105"))
			Expect(outcome).To(Equal(NoResult))
		})
	})

	Describe("a mapping", func() {
		BeforeEach(func() {
			d = mustDerive(machineState)
		})

		set := func(tag string, ms int64, v string) Outcome {
			msg, outcome := handle(palletizer1+"._raw."+tag, ts(ms, v))
			Expect(msg).To(BeNil())
			return outcome
		}
		state := func(ms int64, running string) string {
			return value(palletizer1+"._raw.running", ts(ms, running))
		}

		It("calculates the machine state from the values the with tags had at the event's time", func() {
			Expect(set("speed", t0, "100")).To(Equal(Changed))
			Expect(set("fault", t0, "false")).To(Equal(Changed))
			Expect(state(t0+1_000, "true")).To(MatchJSON(ts(t0+1_000, `"producing"`)))

			Expect(set("fault", t0+2_000, "true")).To(Equal(Changed))
			Expect(state(t0+3_000, "true")).To(MatchJSON(ts(t0+3_000, `"fault"`)))

			set("fault", t0+4_000, "false")
			set("speed", t0+4_000, "0")
			Expect(state(t0+5_000, "true")).To(MatchJSON(ts(t0+5_000, `"idle"`)))
			Expect(state(t0+6_000, "false")).To(MatchJSON(ts(t0+6_000, `"idle"`)))
		})

		It("takes the value valid at the event's time, not the newest one", func() {
			set("speed", t0, "100")
			// The speed source is ahead: speed 0 from +10 s on arrives before
			// the event at +5 s.
			set("speed", t0+10_000, "0")
			Expect(state(t0+5_000, "true")).To(MatchJSON(ts(t0+5_000, `"producing"`)))
			Expect(state(t0+10_000, "true")).To(MatchJSON(ts(t0+10_000, `"idle"`)))
		})

		It("sees null for a with tag without a value, and never the value of another location", func() {
			msg, outcome := handle(palletizer2+"._raw.speed", ts(t0, "100"))
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Changed))
			Expect(state(t0+1_000, "true")).To(MatchJSON(ts(t0+1_000, `"idle"`)))
		})

		It("flags a change of a with tag that arrives after an event it applies to", func() {
			set("speed", t0, "100")
			state(t0+12_000, "true")
			// The speed source lags behind: speed 0 from +11 s on reaches the
			// UNS after the event at +12 s, which kept speed 100.
			Expect(set("speed", t0+11_000, "0")).To(Equal(ChangedLate))
			Expect(state(t0+13_000, "true")).To(MatchJSON(ts(t0+13_000, `"idle"`)))
			Expect(set("speed", t0+11_000, "0")).To(Equal(Unchanged))
			// At another location, no event was calculated yet.
			_, outcome := handle(palletizer2+"._raw.speed", ts(t0+11_000, "0"))
			Expect(outcome).To(Equal(Changed))
		})

		It("sees the event and the previous event of its tag at its location", func() {
			d = mustDerive(withMapping(`root = {"now": this.value, "at": this.timestamp_ms, "previous": this.previous}`))
			Expect(value(palletizer1+"._raw.x", ts(t0, "1"))).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"now":1,"at":%d,"previous":null}`, t0, t0)))
			Expect(value(palletizer1+"._raw.x", ts(t0+1_000, "2"))).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"now":2,"at":%d,"previous":{"timestamp_ms":%d,"value":1}}`, t0+1_000, t0+1_000, t0)))
			Expect(value(palletizer2+"._raw.x", ts(t0+2_000, "3"))).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"now":3,"at":%d,"previous":null}`, t0+2_000, t0+2_000)))
		})

		It("sees a relational event as an object without its timestamp_ms", func() {
			d = mustDerive(withMapping(`root = this.value.weight_g > 250`))
			Expect(value(palletizer1+"._raw.x", []byte(fmt.Sprintf(`{"timestamp_ms":%d,"part":"P-7","weight_g":251}`, t0)))).
				To(MatchJSON(ts(t0, "true")))
		})

		It("writes an object as a relational payload, always with the event's timestamp_ms", func() {
			d = mustDerive(withMapping(`root = {"state": "fault", "code": this.value, "timestamp_ms": 1}`))
			Expect(value(palletizer1+"._raw.x", ts(t0, "17"))).To(MatchJSON(fmt.Sprintf(
				`{"timestamp_ms":%d,"state":"fault","code":17}`, t0)))
		})

		DescribeTable("gives no result",
			func(m string) {
				d = mustDerive(withMapping(m))
				msg, outcome := handle(palletizer1+"._raw.x", ts(t0, "1"))
				Expect(msg).To(BeNil())
				Expect(outcome).To(Equal(NoResult))
			},
			Entry("for deleted()", `root = deleted()`),
			Entry("for null", `root = null`),
			Entry("for an if without a match", `root = if this.value > 100 { "big" }`),
			Entry("for a field that is missing", `root = this.speed`),
		)

		DescribeTable("fails",
			func(m string, reason string) {
				d = mustDerive(withMapping(m))
				msg, outcome, err := d.Handle(palletizer1+"._raw.x", ts(t0, "1"), true)
				Expect(msg).To(BeNil())
				Expect(outcome).To(Equal(Failed))
				Expect(err).To(MatchError(ContainSubstring(reason)))
			},
			Entry("on an error", `root = this.value - this.previous.value`, "cannot subtract"),
			Entry("on throw", `root = throw("no speed")`, "no speed"),
			Entry("on an array", `root = [1, 2]`, "the result is an array"),
			Entry("on a time-series value that is an object", `root = {"value": {"a": 1}}`, "the result is an object"),
			Entry("on a number that is no JSON", `root = (0 - this.value).log()`, "the result is no JSON"),
		)

		It("never mixes time-series and relational payloads in its output", func() {
			d = mustDerive(withMapping(`root = if this.value > 5 { {"big": this.value} } else { this.value }`))
			Expect(value(palletizer1+"._raw.x", ts(t0, "1"))).To(MatchJSON(ts(t0, "1")))
			msg, outcome, err := d.Handle(palletizer1+"._raw.x", ts(t0+1_000, "10"), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(FormatChanged))
			Expect(err).To(MatchError(ContainSubstring("the output holds time-series payloads")))
			Expect(value(palletizer1+"._raw.x", ts(t0+2_000, "2"))).To(MatchJSON(ts(t0+2_000, "2")))

			// The first result of a location decides.
			Expect(value(palletizer2+"._raw.x", ts(t0, "10"))).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"big":10}`, t0)))
			_, outcome = handle(palletizer2+"._raw.x", ts(t0+1_000, "1"))
			Expect(outcome).To(Equal(FormatChanged))
		})

		It("gives the same messages for the same events", func() {
			events := []message{
				{palletizer1 + "._raw.speed", ts(t0, "100")},
				{palletizer1 + "._raw.running", ts(t0+1_000, "true")},
				{palletizer1 + "._raw.fault", ts(t0+1_500, "true")},
				{palletizer1 + "._raw.running", ts(t0+2_000, "true")},
				{palletizer2 + "._raw.running", ts(t0+2_000, "false")},
			}
			run := func() []Message {
				d = mustDerive(machineState)
				var out []Message
				for _, m := range events {
					if msg, _ := handle(m.topic, m.payload); msg != nil {
						out = append(out, *msg)
					}
				}
				return out
			}
			first := run()
			Expect(first).To(HaveLen(3))
			Expect(run()).To(Equal(first))
		})
	})

	Describe("an event", func() {
		BeforeEach(func() {
			d = mustDerive(withMapping(`root = this.value`))
		})

		It("is skipped when it repeats or goes back in time on its topic, a relational one too", func() {
			value(palletizer1+"._raw.x", ts(t0+2_000, "21.5"))

			msg, outcome := handle(palletizer1+"._raw.x", ts(t0+2_000, "21.5"))
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Repeat))

			msg, outcome = handle(palletizer1+"._raw.x", ts(t0+1_000, "20.0"))
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Late))

			// Another topic has its own order in time.
			value(palletizer2+"._raw.x", ts(t0+1_000, "20.0"))

			d = mustDerive(withMapping(`root = this.value.part`))
			relational := func(ms int64) []byte { return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"part":"P-%d"}`, ms, ms)) }
			value(palletizer1+"._raw.x", relational(t0+2_000))
			_, outcome = handle(palletizer1+"._raw.x", relational(t0+1_000))
			Expect(outcome).To(Equal(Late))
		})

		It("gives messages at its own timestamp_ms, so the output never goes back in time", func() {
			d = mustDerive(partCount)
			sent := map[string][]int64{}
			for _, m := range []message{
				{palletizer1 + "._raw.counter", ts(t0+1_000, "1")},
				{palletizer1 + "._raw.counter", ts(t0+3_000, "4")},
				{palletizer1 + "._raw.counter", ts(t0+2_000, "3")}, // late
				{palletizer2 + "._raw.counter", ts(t0+2_000, "9")},
				{palletizer1 + "._raw.counter", ts(t0+3_000, "4")}, // repeat
				{palletizer1 + "._raw.counter", ts(t0+4_000, "0")}, // reset
				{palletizer2 + "._raw.counter", ts(t0+5_000, "11")},
				{palletizer1 + "._raw.counter", ts(t0+5_000, "2")},
			} {
				msg, _ := handle(m.topic, m.payload)
				if msg == nil {
					continue
				}
				_, at, ok := unsstream.ParsePayload(msg.Payload)
				Expect(ok).To(BeTrue())
				_, eventAt, _ := unsstream.ParsePayload(m.payload)
				Expect(at).To(Equal(eventAt), "a derived message has the event's timestamp_ms")
				sent[msg.Topic] = append(sent[msg.Topic], at)
			}
			Expect(sent).To(Equal(map[string][]int64{
				palletizer1 + "._derived.part_count": {t0 + 3_000, t0 + 4_000, t0 + 5_000},
				palletizer2 + "._derived.part_count": {t0 + 5_000},
			}))
		})

		DescribeTable("is skipped as invalid",
			func(payload string) {
				msg, outcome := handle(palletizer1+"._raw.x", []byte(payload))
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

		It("that is invalid does not become the previous event", func() {
			d = mustDerive(partCount)
			handle(palletizer1+"._raw.counter", ts(t0+1_000, "5"))
			handle(palletizer1+"._raw.counter", []byte(`{"timestamp_ms":0,"value":99}`))
			Expect(value(palletizer1+"._raw.counter", ts(t0+2_000, "6"))).To(MatchJSON(ts(t0+2_000, "1")))
		})
	})

	DescribeTable("ignores a message outside the derive",
		func(key string) {
			d = mustDerive(machineState)
			msg, outcome := handle(key, ts(t0, "1"))
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Ignored))
		},
		Entry("another tag", palletizer1+"._raw.temperature"),
		Entry("the derive's own output", palletizer1+"._derived.state"),
		Entry("the same name under another data contract", palletizer1+"._historian.running"),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.running"),
	)

	It("is not changed by reading its own output", func() {
		d = mustDerive(partCount)
		handle(palletizer1+"._raw.counter", ts(t0, "1"))
		msg, _ := handle(palletizer1+"._raw.counter", ts(t0+1_000, "3"))
		_, outcome := handle(msg.Topic, msg.Payload)
		Expect(outcome).To(Equal(Ignored))
		Expect(value(palletizer1+"._raw.counter", ts(t0+2_000, "4"))).To(MatchJSON(ts(t0+2_000, "1")))
	})

	Describe("the replay", func() {
		history := []message{
			{palletizer1 + "._raw.speed", ts(t0, "100")},
			{palletizer1 + "._raw.fault", ts(t0, "false")},
			{palletizer1 + "._raw.running", ts(t0+1_000, "true")},
			{palletizer1 + "._raw.running", ts(t0+1_000, "true")},     // repeat
			{palletizer1 + "._raw.running", ts(t0+500, "true")},       // late
			{palletizer1 + "._raw.speed", ts(t0+500, "0")},            // late change
			{palletizer1 + "._raw.running", []byte(`{"value":true}`)}, // invalid
			{palletizer2 + "._raw.running", ts(t0+2_000, "false")},
			{palletizer1 + "._derived.state", ts(t0+1_000, `"producing"`)}, // own output
			{palletizer1 + "._raw.fault", ts(t0+3_000, "true")},
			{palletizer1 + "._raw.running", ts(t0+4_000, "true")},
		}
		next := []message{
			{palletizer1 + "._raw.fault", ts(t0+5_000, "false")},
			{palletizer1 + "._raw.running", ts(t0+4_000, "true")}, // repeat of a replayed event
			{palletizer1 + "._raw.running", ts(t0+6_000, "true")},
			{palletizer2 + "._raw.running", ts(t0+6_000, "true")},
		}

		run := func(live bool) (*Deriver, []Message) {
			deriver := mustDerive(machineState)
			for _, m := range history {
				msg, outcome, _ := deriver.Handle(m.topic, m.payload, live)
				if !live {
					Expect(msg).To(BeNil())
					if _, tag, _ := unsstream.SplitTopic(m.topic); tag == "_raw.running" {
						Expect(outcome).To(Equal(Replayed))
					}
				}
			}
			var out []Message
			for _, m := range next {
				if msg, _, _ := deriver.Handle(m.topic, m.payload, true); msg != nil {
					out = append(out, *msg)
				}
			}
			return deriver, out
		}

		It("rebuilds the state that handling the messages live gives", func() {
			live, liveOut := run(true)
			replayed, replayedOut := run(false)
			Expect(replayed.last).To(Equal(live.last))
			Expect(replayed.history).To(Equal(live.history))
			Expect(replayed.timeSeries).To(Equal(live.timeSeries))
			Expect(replayedOut).To(Equal(liveOut))
			Expect(liveOut).To(HaveLen(2))
			Expect(liveOut[0].Payload).To(MatchJSON(ts(t0+6_000, `"idle"`)), "speed 0 from +0.5 s on")
		})

		It("rebuilds which payloads the output holds", func() {
			d = mustDerive(withMapping(`root = if this.value > 5 { {"big": this.value} } else { this.value }`))
			d.Handle(palletizer1+"._raw.x", ts(t0, "1"), false)
			_, outcome := handle(palletizer1+"._raw.x", ts(t0+1_000, "10"))
			Expect(outcome).To(Equal(FormatChanged))
		})
	})

	It("reports its state", func() {
		d = mustDerive(machineState)
		handle(palletizer1+"._raw.speed", ts(t0, "100"))
		handle(palletizer1+"._raw.speed", ts(t0+1_000, "90"))
		handle(palletizer2+"._raw.fault", ts(t0, "false"))
		handle(palletizer1+"._raw.running", ts(t0+2_000, "true"))
		locations, changes := d.Stats()
		Expect(locations).To(Equal(1))
		Expect(changes).To(Equal(3))
	})
})

var _ = Describe("operator", func() {
	It("emits the derived message and warns about a failed calculation", func() {
		o := &operator{deriver: mustDerive(withMapping(`root = this.value.number()`))}
		res := o.Handle(palletizer1+"._raw.x", ts(t0, "7"), true)
		Expect(res.Outcome).To(Equal("derived"))
		Expect(res.Messages).To(HaveLen(1))
		Expect(res.Warning).NotTo(HaveOccurred())

		res = o.Handle(palletizer1+"._raw.x", ts(t0+1_000, `"seven"`), true)
		Expect(res.Outcome).To(Equal("failed"))
		Expect(res.Messages).To(BeEmpty())
		Expect(classifier.Classify(res.Warning)).To(Equal(kindCalculationFailed))
		Expect(res.Warning).To(MatchError(ContainSubstring(palletizer1 + "._raw.x")))

		Expect(o.Stats()).To(Equal("previous events at 1 locations, 0 changes of the with tags"))
	})

	It("warns about a with tag that changed after an event it applies to", func() {
		o := &operator{deriver: mustDerive(machineState)}
		o.Handle(palletizer1+"._raw.running", ts(t0+1_000, "true"), true)
		res := o.Handle(palletizer1+"._raw.speed", ts(t0, "100"), true)
		Expect(res.Outcome).To(Equal("changed_late"))
		Expect(classifier.Classify(res.Warning)).To(Equal(kindLateChange))
	})
})

var _ = Describe("DeriveConfig", func() {
	It("accepts the part count and the machine state", func() {
		Expect(partCount.validate()).To(Succeed())
		Expect(machineState.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg DeriveConfig, message string) {
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
			_, err := NewDeriver(cfg)
			Expect(err).To(HaveOccurred())
		},
		Entry("an event tag without data contract",
			DeriveConfig{Events: "counter", Calculate: Increase, Output: "_derived.part_count"}, "events:"),
		Entry("an invalid output",
			DeriveConfig{Events: "_raw.counter", Calculate: Increase, Output: "_derived..part_count"}, "output:"),
		Entry("an output that is the event tag, which the derive would read back",
			DeriveConfig{Events: "_raw.counter", Calculate: Increase, Output: "_raw.counter"}, "output: must differ from events"),
		Entry("an output that is a with tag, which the derive would read back",
			DeriveConfig{Events: "_raw.running", With: map[string]string{"state": "_derived.state"}, Mapping: stateMapping, Output: "_derived.state"}, "already used by output"),
		Entry("a with tag that is the event tag",
			DeriveConfig{Events: "_raw.running", With: map[string]string{"running": "_raw.running"}, Mapping: stateMapping, Output: "_derived.state"}, "already used by events"),
		Entry("a with field named value",
			DeriveConfig{Events: "_raw.running", With: map[string]string{"value": "_raw.speed"}, Mapping: stateMapping, Output: "_derived.state"}, "cannot be a field"),
		Entry("a with field named previous",
			DeriveConfig{Events: "_raw.running", With: map[string]string{"previous": "_raw.speed"}, Mapping: stateMapping, Output: "_derived.state"}, "cannot be a field"),
		Entry("an invalid with tag",
			DeriveConfig{Events: "_raw.running", With: map[string]string{"speed": "_raw..speed"}, Mapping: stateMapping, Output: "_derived.state"}, "with.speed:"),
		Entry("no calculation",
			DeriveConfig{Events: "_raw.counter", Output: "_derived.part_count"}, "give the calculation"),
		Entry("both calculate and mapping",
			DeriveConfig{Events: "_raw.counter", Calculate: Increase, Mapping: "root = 1", Output: "_derived.part_count"}, "not both"),
		Entry("an unknown built-in",
			DeriveConfig{Events: "_raw.counter", Calculate: "delta", Output: "_derived.part_count"}, "no built-in calculation"),
		Entry("with tags for increase",
			DeriveConfig{Events: "_raw.counter", With: map[string]string{"speed": "_raw.speed"}, Calculate: Increase, Output: "_derived.part_count"}, "only a mapping sees the with tags"),
		Entry("a mapping that does not parse", withMapping("root = this."), "mapping:"),
		Entry("a mapping that reads the clock", withMapping("root = now()"), "function 'now'"),
		Entry("a mapping that reads the time of day", withMapping("root = timestamp_unix_milli()"), "function 'timestamp_unix_milli'"),
		Entry("a mapping with random numbers", withMapping("root = random_int()"), "function 'random_int'"),
		Entry("a mapping with a uuid", withMapping("root = uuid_v4()"), "function 'uuid_v4'"),
		Entry("a mapping with a counter", withMapping("root = counter()"), "function 'counter'"),
		Entry("a mapping that reads the message", withMapping("root = content()"), "function 'content'"),
		Entry("a mapping that runs a mapping with every function", withMapping(`root = "root = now()".bloblang(this)`), "method 'bloblang'"),
		Entry("a mapping with a result in random order", withMapping("root = this.values()"), "method 'values'"),
		Entry("a mapping with an import", withMapping(`import "./states.blobl"`), "imports are disabled"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: palletizer-part-count
events: _raw.counter
calculate: increase
output: _derived.part_count
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(DeriveConfig{Events: "_raw.counter", With: map[string]string{}, Calculate: Increase, Output: "_derived.part_count"}))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())

		parsed, err = configSpec().ParseYAML(`
consumer_group: palletizer-state
events: _raw.running
with:
  speed: _raw.speed
  fault: _raw.fault
mapping: |
  root = if this.fault == true { "fault" } else if this.value == true && this.speed.or(0) > 0 { "producing" } else { "idle" }
output: _derived.state
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err = parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.With).To(Equal(machineState.With))
		Expect(cfg.Mapping).To(Equal(stateMapping + "\n"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	It("rejects a mapping that reads the clock in YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: palletizer-state
events: _raw.running
mapping: root = now()
output: _derived.state
`, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = newInput(parsed, service.MockResources())
		Expect(err).To(MatchError(ContainSubstring("function 'now'")))
	})

	It("needs a consumer group", func() {
		parsed, err := configSpec().ParseYAML(`
events: _raw.counter
calculate: increase
output: _derived.part_count
`, nil)
		if err == nil {
			_, err = newInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("consumer_group")))
	})
})

// The derived payloads are JSON objects with an integer timestamp_ms.
var _ = It("writes payloads the UNS reads back", func() {
	d := mustDerive(withMapping(`root = {"a": this.value}`))
	msg, _, _ := d.Handle(palletizer1+"._raw.x", ts(t0, "1"), true)
	fields, at, ok := unsstream.ParsePayload(msg.Payload)
	Expect(ok).To(BeTrue())
	Expect(at).To(Equal(t0))
	Expect(unsstream.IsTimeSeries(fields)).To(BeFalse())
	Expect(fields["a"]).To(Equal(json.RawMessage("1")))
})
