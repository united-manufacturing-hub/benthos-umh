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

package aggregate_plugin

import (
	"cmp"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0     = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	second = int64(1_000)
	minute = 60 * second
	line1  = "umh.v1.acme.cologne.machining.line-1"
	mill1  = line1 + ".mill-1"
	mill2  = line1 + ".mill-2"
	mill3  = "umh.v1.acme.cologne.machining.line-2.mill-3"
	tag    = "._raw.spindle_temperature"
	out    = "._agg.spindle_temperature_avg_1m"
)

// level returns a group_by_level.
func level(n int) *int { return &n }

var (
	perMachine = AggregateConfig{
		Events:   "_raw.spindle_temperature",
		Function: Avg,
		Window:   time.Minute,
		Output:   "_agg.spindle_temperature_avg_1m",
	}
	perLine = AggregateConfig{
		Events:       "_raw.spindle_temperature",
		Function:     Avg,
		Window:       time.Minute,
		GroupByLevel: level(3),
		Output:       "_agg.spindle_temperature_avg_1m",
	}
)

// with returns cfg with another function.
func with(cfg AggregateConfig, function string) AggregateConfig {
	cfg.Function = function
	return cfg
}

// ts builds a time-series payload.
func ts(ms int64, value string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"value":%s}`, ms, value))
}

// emitted returns the messages of a result as "<topic> <payload>".
func emitted(res unsstream.Result) []string {
	lines := make([]string, 0, len(res.Messages))
	for _, m := range res.Messages {
		lines = append(lines, m.Topic+" "+string(m.Payload))
	}
	return lines
}

// result is the result of a window that ends at end, as emitted returns it.
func result(location string, end int64, value string) string {
	return fmt.Sprintf(`%s%s {"timestamp_ms":%d,"value":%s}`, location, out, end, value)
}

var _ = Describe("Aggregator", func() {
	var a *Aggregator

	// send hands a spindle temperature of a location to the aggregate, live.
	send := func(location string, ms int64, value string) unsstream.Result {
		return a.Handle(location+tag, ts(ms, value), true)
	}

	Describe("per location", func() {
		BeforeEach(func() {
			a = NewAggregator(perMachine)
		})

		It("emits the result of a window at its end, when the first event after it arrives", func() {
			Expect(send(mill1, t0, "20").Outcome).To(Equal(Added))
			Expect(send(mill1, t0+20*second, "22").Outcome).To(Equal(Added))
			Expect(send(mill1, t0+59*second, "24").Outcome).To(Equal(Added))

			// An event at the window's end belongs to the next window.
			res := send(mill1, t0+minute, "30")
			Expect(res.Outcome).To(Equal(Closed))
			Expect(emitted(res)).To(Equal([]string{result(mill1, t0+minute, "22")}))

			Expect(send(mill1, t0+90*second, "32").Outcome).To(Equal(Added))
			res = send(mill1, t0+2*minute+500, "40")
			Expect(emitted(res)).To(Equal([]string{result(mill1, t0+2*minute, "31")}))
		})

		DescribeTable("calculates the function over the values of a window",
			func(function string, want string) {
				a = NewAggregator(with(perMachine, function))
				for i, v := range []string{"4", "1.5", "-3", "2"} {
					Expect(send(mill1, t0+int64(i)*second, v).Outcome).To(Equal(Added))
				}
				Expect(emitted(send(mill1, t0+minute, "100"))).To(Equal([]string{result(mill1, t0+minute, want)}))
			},
			Entry("avg", Avg, "1.125"),
			Entry("sum", Sum, "4.5"),
			Entry("min", Min, "-3"),
			Entry("max", Max, "4"),
			Entry("count", Count, "4"),
		)

		It("starts the windows at multiples of their length since 1970", func() {
			cfg := perMachine
			cfg.Window = time.Hour
			a = NewAggregator(cfg)
			send(mill1, t0+30*minute, "1")
			send(mill1, t0+59*minute, "3")
			// The window runs from 12:00 to 13:00, not from 12:30 to 13:30.
			Expect(send(mill1, t0+60*minute-1, "5").Outcome).To(Equal(Added))
			res := send(mill1, t0+61*minute, "7")
			Expect(emitted(res)).To(Equal([]string{result(mill1, t0+60*minute, "3")}))
		})

		It("emits nothing for a window without events", func() {
			send(mill1, t0+10*second, "1")
			res := send(mill1, t0+3*minute+10*second, "2")
			Expect(emitted(res)).To(Equal([]string{result(mill1, t0+minute, "1")}))
			res = send(mill1, t0+4*minute, "3")
			Expect(emitted(res)).To(Equal([]string{result(mill1, t0+4*minute, "2")}))
		})

		It("keeps the windows of every location apart", func() {
			send(mill1, t0, "10")
			send(mill2, t0+500, "20")
			Expect(emitted(send(mill1, t0+minute, "11"))).To(Equal([]string{result(mill1, t0+minute, "10")}))
			Expect(emitted(send(mill2, t0+minute+500, "21"))).To(Equal([]string{result(mill2, t0+minute, "20")}))
		})

		It("skips a repeat and an event that goes back in time on its topic", func() {
			send(mill1, t0+10*second, "10")
			Expect(send(mill1, t0+10*second, "10").Outcome).To(Equal(Repeat))
			Expect(send(mill1, t0+5*second, "90").Outcome).To(Equal(Late))
			Expect(send(mill2, t0+5*second, "30").Outcome).To(Equal(Added), "another topic has its own order in time")
			Expect(emitted(send(mill1, t0+minute, "11"))).To(Equal([]string{result(mill1, t0+minute, "10")}))
		})

		DescribeTable("skips an invalid message",
			func(payload string) {
				res := a.Handle(mill1+tag, []byte(payload), true)
				Expect(res.Outcome).To(Equal(Invalid))
				Expect(res.Messages).To(BeEmpty())
				Expect(a.groups).To(BeEmpty())
			},
			Entry("not JSON", `21.5`),
			Entry("a JSON array", `[1,2]`),
			Entry("without timestamp_ms", `{"value":21.5}`),
			Entry("with timestamp_ms 0", `{"timestamp_ms":0,"value":21.5}`),
			Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"value":21.5}`),
			Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"value":21.5}`),
			Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","value":21.5}`),
		)

		DescribeTable("skips a value that is not a number",
			func(payload string) {
				res := a.Handle(mill1+tag, []byte(payload), true)
				Expect(res.Outcome).To(Equal(NotANumber))
				Expect(a.groups).To(BeEmpty())
			},
			Entry("a string", `{"timestamp_ms":1765800000000,"value":"21.5"}`),
			Entry("a boolean", `{"timestamp_ms":1765800000000,"value":true}`),
			Entry("null", `{"timestamp_ms":1765800000000,"value":null}`),
			Entry("an object", `{"timestamp_ms":1765800000000,"value":{"celsius":21.5}}`),
			Entry("a list", `{"timestamp_ms":1765800000000,"value":[21.5]}`),
			Entry("a number too large for a float", `{"timestamp_ms":1765800000000,"value":1e400}`),
			Entry("a relational payload", `{"timestamp_ms":1765800000000,"temperature":21.5,"unit":"C"}`),
		)

		It("lets a skipped message change nothing", func() {
			send(mill1, t0, "1")
			Expect(send(mill1, t0+minute, `"n/a"`).Outcome).To(Equal(NotANumber))
			// It neither closed the window nor moved the time of its topic.
			Expect(send(mill1, t0+30*second, "3").Outcome).To(Equal(Added))
			Expect(emitted(send(mill1, t0+minute, "5"))).To(Equal([]string{result(mill1, t0+minute, "2")}))
		})

		It("skips a number that would make the sum of its window overflow", func() {
			a = NewAggregator(with(perMachine, Sum))
			Expect(send(mill1, t0, "1e308").Outcome).To(Equal(Added))
			Expect(send(mill1, t0+second, "1e308").Outcome).To(Equal(OutOfRange))
			Expect(send(mill1, t0+second, "-1e308").Outcome).To(Equal(Added))
			Expect(emitted(send(mill1, t0+minute, "1"))).To(Equal([]string{result(mill1, t0+minute, "0")}))

			// The highest value needs no sum.
			a = NewAggregator(with(perMachine, Max))
			Expect(send(mill1, t0, "1e308").Outcome).To(Equal(Added))
			Expect(send(mill1, t0+second, "1e308").Outcome).To(Equal(Added))
		})

		It("ignores its own results", func() {
			send(mill1, t0, "10")
			res := send(mill1, t0+minute, "11")
			Expect(res.Messages).To(HaveLen(1))
			own := res.Messages[0]
			Expect(a.Handle(own.Topic, own.Payload, true).Outcome).To(Equal(Ignored))
		})
	})

	Describe("with group_by_level", func() {
		BeforeEach(func() {
			a = NewAggregator(perLine)
		})

		It("calculates one result for the machines of a line, at the line", func() {
			send(mill1, t0, "10")
			send(mill2, t0+500, "20")
			// mill-1 has passed the window's end, mill-2 has not yet.
			Expect(send(mill1, t0+minute, "11").Outcome).To(Equal(Added))
			Expect(send(mill2, t0+59*second, "30").Outcome).To(Equal(Added))
			res := send(mill2, t0+minute+500, "21")
			Expect(res.Outcome).To(Equal(Closed))
			Expect(emitted(res)).To(Equal([]string{result(line1, t0+minute, "20")}))
		})

		It("waits at most one window length for a machine that lags or has stopped", func() {
			send(mill1, t0, "10")
			send(mill2, t0, "20")
			// mill-2 stops. The line waits for it while it is at most one
			// window length behind the newest event of the line.
			Expect(send(mill1, t0+minute, "11").Outcome).To(Equal(Added))
			res := send(mill1, t0+minute+1, "12")
			Expect(emitted(res)).To(Equal([]string{result(line1, t0+minute, "15")}))

			// mill-2 sends again, its backlog first. The window of its first
			// event has closed.
			Expect(send(mill2, t0+30*second, "90").Outcome).To(Equal(WindowClosed))
			Expect(send(mill2, t0+30*second, "90").Outcome).To(Equal(Repeat))
			Expect(send(mill2, t0+90*second, "13").Outcome).To(Equal(Added))
			// It is back within one window length, so the line waits for it again.
			Expect(send(mill1, t0+2*minute, "14").Outcome).To(Equal(Added))
			res = send(mill2, t0+2*minute, "15")
			Expect(emitted(res)).To(Equal([]string{result(line1, t0+2*minute, "12")}))
		})

		It("keeps the windows of every line apart", func() {
			send(mill1, t0, "10")
			send(mill3, t0, "30")
			Expect(emitted(send(mill1, t0+minute, "11"))).To(Equal([]string{result(line1, t0+minute, "10")}))
		})

		It("skips an event at a location without the level", func() {
			res := a.Handle("umh.v1.acme.cologne.machining"+tag, ts(t0, "1"), true)
			Expect(res.Outcome).To(Equal(NoGroup))
			Expect(a.groups).To(BeEmpty())
		})

		It("ignores its own results", func() {
			send(mill1, t0, "10")
			res := send(mill1, t0+minute, "11")
			Expect(emitted(res)).To(Equal([]string{result(line1, t0+minute, "10")}))
			own := res.Messages[0]
			Expect(a.Handle(own.Topic, own.Payload, true).Outcome).To(Equal(Ignored))
		})
	})

	DescribeTable("groups a location by its levels up to group_by_level",
		func(groupBy *int, location string, want string, ok bool) {
			cfg := perMachine
			cfg.GroupByLevel = groupBy
			group, found := NewAggregator(cfg).groupOf(location)
			Expect(group).To(Equal(want))
			Expect(found).To(Equal(ok))
		},
		Entry("without group_by_level, the location itself", nil, "acme.cologne.machining.line-1.mill-1", "acme.cologne.machining.line-1.mill-1", true),
		Entry("level 3, the line", level(3), "acme.cologne.machining.line-1.mill-1", "acme.cologne.machining.line-1", true),
		Entry("level 3, from deeper down", level(3), "acme.cologne.machining.line-1.mill-1.spindle", "acme.cologne.machining.line-1", true),
		Entry("level 3, the line itself", level(3), "acme.cologne.machining.line-1", "acme.cologne.machining.line-1", true),
		Entry("level 0, the enterprise", level(0), "acme.cologne", "acme", true),
		Entry("level 3, a location above it", level(3), "acme.cologne.machining", "", false),
	)

	DescribeTable("ignores a message outside the aggregate",
		func(key string) {
			a = NewAggregator(perMachine)
			Expect(a.Handle(key, ts(t0, "1"), true).Outcome).To(Equal(Ignored))
			Expect(a.groups).To(BeEmpty())
		},
		Entry("another tag", mill1+"._raw.spindle_speed"),
		Entry("its own output", mill1+out),
		Entry("the same name under another data contract", mill1+"._historian.spindle_temperature"),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.spindle_temperature"),
	)

	It("describes its open windows", func() {
		a = NewAggregator(perLine)
		send(mill1, t0, "1")
		send(mill2, t0, "2")
		send(mill3, t0+minute, "3")
		Expect(a.Stats()).To(Equal("2 open windows in 2 groups of 3 locations"))
	})
})

var _ = Describe("a restart", func() {
	It("emits a window that closes after the resume point, with the values before it", func() {
		a := NewAggregator(perMachine)
		Expect(a.Handle(mill1+tag, ts(t0, "10"), false).Outcome).To(Equal(Replayed))
		a.Handle(mill1+tag, ts(t0+30*second, "20"), false)
		res := a.Handle(mill1+tag, ts(t0+minute, "30"), true)
		Expect(emitted(res)).To(Equal([]string{result(mill1, t0+minute, "15")}))
	})

	It("does not emit a window again that closed before the resume point", func() {
		a := NewAggregator(perMachine)
		a.Handle(mill1+tag, ts(t0, "10"), false)
		res := a.Handle(mill1+tag, ts(t0+minute, "30"), false)
		Expect(res.Outcome).To(Equal(Replayed))
		Expect(res.Messages).To(BeEmpty(), "its result was emitted before the restart")

		Expect(a.Handle(mill1+tag, ts(t0+minute, "30"), true).Outcome).To(Equal(Repeat))
		a.Handle(mill1+tag, ts(t0+90*second, "40"), true)
		res = a.Handle(mill1+tag, ts(t0+2*minute, "1"), true)
		Expect(emitted(res)).To(Equal([]string{result(mill1, t0+2*minute, "35")}))
	})

	DescribeTable("rebuilds the state it had and emits every result once, wherever it resumes",
		func(cfg AggregateConfig) {
			msgs := stream(7, 1_500)
			live := NewAggregator(cfg)
			want := make([][]string, len(msgs))
			for i, m := range msgs {
				want[i] = emitted(live.Handle(m.topic, m.payload, true))
			}

			for resume := 0; resume <= len(msgs); resume += 61 {
				replayed, reference := NewAggregator(cfg), NewAggregator(cfg)
				for _, m := range msgs[:resume] {
					Expect(replayed.Handle(m.topic, m.payload, false).Messages).To(BeEmpty())
					reference.Handle(m.topic, m.payload, true)
				}
				Expect(replayed).To(Equal(reference), "the state after %d messages", resume)
				for i, m := range msgs[resume:] {
					Expect(emitted(replayed.Handle(m.topic, m.payload, true))).To(Equal(want[resume+i]))
				}
				Expect(replayed).To(Equal(live))
			}
		},
		Entry("per machine", perMachine),
		Entry("per line", perLine),
	)
})

var _ = Describe("the results", func() {
	DescribeTable("hold every value once, at the end of its window, and never go back in time on their topic",
		func(cfg AggregateConfig) {
			outcomes := map[string]int{}
			for seed := range uint64(10) {
				for outcome, n := range checkResults(cfg, stream(seed, 3_000)) {
					outcomes[outcome] += n
				}
			}
			for _, outcome := range []string{Added, Closed, Repeat, Late, NotANumber, Invalid, Ignored} {
				Expect(outcomes).To(HaveKey(outcome))
			}
			if cfg.GroupByLevel == nil {
				Expect(outcomes).NotTo(HaveKey(WindowClosed), "a location closes only its own windows")
			} else {
				Expect(outcomes).To(HaveKey(WindowClosed), "mill-2 lags more than a window behind mill-1 at times")
			}
		},
		Entry("avg per machine", perMachine),
		Entry("avg per line", perLine),
		Entry("sum per line", with(perLine, Sum)),
		Entry("min per line", with(perLine, Min)),
		Entry("max per machine", with(perMachine, Max)),
		Entry("count per line", with(perLine, Count)),
	)
})

// message is one message of umh.messages.
type message struct {
	topic   string
	payload []byte
}

// stream returns the messages that three machines in two lines write in
// about n/3 seconds each, in the order they reach the UNS. Each machine
// sends a value about every second and pauses now and then. mill-2 falls up
// to 90 s behind the others and catches up again. Some messages repeat, go
// back in time, carry no number or are invalid, and other tags come between.
func stream(seed uint64, n int) []message {
	r := rand.New(rand.NewPCG(seed, seed))
	type arrival struct {
		at  int64 // when the message reaches the UNS
		msg message
	}
	var all []arrival
	for _, location := range []string{mill1, mill2, mill3} {
		clock, at := t0, t0
		for range n / 3 {
			clock += 500 + r.Int64N(1_000)
			if r.IntN(200) == 0 {
				clock += r.Int64N(3 * minute) // a pause
			}
			lag := int64(0)
			if location == mill2 {
				// Up to 90 s, rising and falling every 10 minutes.
				phase := (clock - t0) % (10 * minute)
				lag = 90 * second * min(phase, 10*minute-phase) / (5 * minute)
			}
			at = max(at, clock+lag)
			payload := ts(clock, strconv.Itoa(r.IntN(1_000)))
			switch r.IntN(40) {
			case 0:
				all = append(all, arrival{at, message{location + tag, payload}}) // sent twice
			case 1:
				payload = ts(clock-r.Int64N(10*second), "999") // back in time
			case 2:
				payload = ts(clock, `"n/a"`)
			case 3:
				payload = []byte(`{"value":1}`)
			case 4:
				all = append(all, arrival{at, message{location + "._raw.spindle_speed", ts(clock, "1200")}})
			}
			all = append(all, arrival{at, message{location + tag, payload}})
		}
	}
	slices.SortStableFunc(all, func(x arrival, y arrival) int { return cmp.Compare(x.at, y.at) })
	msgs := make([]message, len(all))
	for i, m := range all {
		msgs[i] = m.msg
	}
	return msgs
}

// checkResults runs the aggregate over msgs, live, and checks every result:
// it is time-series, at the end of a window, after the last result of its
// topic, and the function of the values the aggregate added to that window.
// Every added value is in one result or in an open window. A window closes
// once every location of its group that is at most one window length behind
// the newest one has passed its end, and not later. Every result goes back to
// the aggregate, as it would through the UNS, which ignores it. It returns
// how often each outcome occurred.
func checkResults(cfg AggregateConfig, msgs []message) map[string]int {
	a := NewAggregator(cfg)
	length := cfg.Window.Milliseconds()
	outcomes := map[string]int{}
	added := map[string]map[int64][]float64{} // group -> window start -> values, in the order added
	last := map[string]int64{}                // result topic -> timestamp_ms of its last result
	results := 0
	for _, m := range msgs {
		res := a.Handle(m.topic, m.payload, true)
		outcomes[res.Outcome]++
		if res.Outcome == Added || res.Outcome == Closed {
			location, _, _ := unsstream.SplitTopic(m.topic)
			group, _ := a.groupOf(location)
			fields, at, _ := unsstream.ParsePayload(m.payload)
			v, _ := number(fields)
			if added[group] == nil {
				added[group] = map[int64][]float64{}
			}
			added[group][at-at%length] = append(added[group][at-at%length], v)
		}
		for _, r := range res.Messages {
			group, output, _ := unsstream.SplitTopic(r.Topic)
			Expect(output).To(Equal(cfg.Output))
			fields, end, ok := unsstream.ParsePayload(r.Payload)
			Expect(ok).To(BeTrue())
			Expect(unsstream.IsTimeSeries(fields)).To(BeTrue())
			Expect(end % length).To(BeZero())
			if prev, seen := last[r.Topic]; seen {
				Expect(end).To(BeNumerically(">", prev))
			}
			last[r.Topic] = end
			values := added[group][end-length]
			Expect(values).NotTo(BeEmpty(), "a result without values, or a second one")
			Expect(string(fields["value"])).To(Equal(calculate(cfg.Function, values)))
			delete(added[group], end-length)
			results++

			g := a.groups[group]
			for _, at := range g.last {
				if newestOf(g)-at <= length {
					Expect(at).To(BeNumerically(">=", end), "a window closed before a location of its group passed its end")
				}
			}
			Expect(a.Handle(r.Topic, r.Payload, true).Outcome).To(Equal(Ignored))
		}
		for _, g := range a.groups {
			Expect(len(g.open)).To(BeNumerically("<=", 2))
			for _, w := range g.open {
				Expect(newestOf(g)-(w.start+length)).To(BeNumerically("<", length), "a window open one window length after its end")
			}
		}
	}
	Expect(results).To(BeNumerically(">=", 20))
	for group, windows := range added {
		open := map[int64]int64{}
		for _, w := range a.groups[group].open {
			open[w.start] = w.count
		}
		for start, values := range windows {
			Expect(open).To(HaveKeyWithValue(start, int64(len(values))), "a value in no result and no open window")
		}
	}
	return outcomes
}

// newestOf returns the timestamp_ms of the newest event of a group.
func newestOf(g *group) int64 {
	newest := int64(0)
	for _, at := range g.last {
		newest = max(newest, at)
	}
	return newest
}

// calculate returns the function of the values, formatted as in a result.
func calculate(function string, values []float64) string {
	var value float64
	switch function {
	case Count:
		return strconv.Itoa(len(values))
	case Min:
		value = slices.Min(values)
	case Max:
		value = slices.Max(values)
	default:
		for _, v := range values {
			value += v
		}
		if function == Avg {
			value /= float64(len(values))
		}
	}
	return strconv.FormatFloat(value, 'f', -1, 64)
}

var _ = Describe("AggregateConfig", func() {
	It("accepts the examples", func() {
		Expect(perMachine.validate()).To(Succeed())
		Expect(perLine.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(change func(*AggregateConfig), message string) {
			cfg := perMachine
			change(&cfg)
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("an event tag without data contract", func(c *AggregateConfig) { c.Events = "spindle_temperature" }, "events:"),
		Entry("an invalid output", func(c *AggregateConfig) { c.Output = "_agg..spindle_temperature" }, "output:"),
		Entry("an output that is the event tag", func(c *AggregateConfig) { c.Output = c.Events }, "output: must differ"),
		Entry("an unknown function", func(c *AggregateConfig) { c.Function = "mean" }, "function:"),
		Entry("no window", func(c *AggregateConfig) { c.Window = 0 }, "window:"),
		Entry("a window that does not divide a day", func(c *AggregateConfig) { c.Window = 7 * time.Minute }, "window:"),
		Entry("a window longer than a day", func(c *AggregateConfig) { c.Window = 48 * time.Hour }, "window:"),
		Entry("a window in fractions of a millisecond", func(c *AggregateConfig) { c.Window = 1500 * time.Microsecond }, "window:"),
		Entry("a negative level", func(c *AggregateConfig) { c.GroupByLevel = level(-1) }, "group_by_level:"),
	)

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: spindle-temperature-avg-1m
events: _raw.spindle_temperature
function: avg
window: 1m
output: _agg.spindle_temperature_avg_1m
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg).To(Equal(perMachine))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	It("reads group_by_level from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: spindle-temperature-line-avg-1m
events: _raw.spindle_temperature
function: avg
window: 1m
group_by_level: 3
output: _agg.spindle_temperature_avg_1m
`, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(parseConfig(parsed)).To(Equal(perLine))
	})

	DescribeTable("refuses YAML",
		func(yaml string, message string) {
			parsed, err := configSpec().ParseYAML(yaml, nil)
			if err == nil {
				_, err = newInput(parsed, service.MockResources())
			}
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("without consumer group", `
events: _raw.spindle_temperature
function: avg
window: 1m
output: _agg.spindle_temperature_avg_1m
`, "consumer_group"),
		Entry("with an unknown function", `
consumer_group: spindle-temperature-avg-1m
events: _raw.spindle_temperature
function: mean
window: 1m
output: _agg.spindle_temperature_avg_1m
`, "function"),
		Entry("with a window without unit", `
consumer_group: spindle-temperature-avg-1m
events: _raw.spindle_temperature
function: avg
window: 60
output: _agg.spindle_temperature_avg_1m
`, "window"),
		Entry("with an output that is the event tag", `
consumer_group: spindle-temperature-avg-1m
events: _raw.spindle_temperature
function: avg
window: 1m
output: _raw.spindle_temperature
`, "output: must differ"),
	)
})
