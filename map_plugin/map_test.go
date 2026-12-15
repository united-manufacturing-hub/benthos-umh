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

package map_plugin

import (
	"encoding/json"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const (
	t0       = int64(1_765_800_000_000) // 2025-12-15T12:00:00Z
	labeler1 = "umh.v1.acme.cologne.packaging.labeler-1"
	labeler2 = "umh.v1.acme.cologne.packaging.labeler-2"
	climate  = "._raw.climate"
)

// climateMap cleans the climate records of the labelers, as in the umh-core
// run.
var climateMap = MapConfig{
	Events:       "_raw.climate",
	Output:       "_clean.climate",
	OutputFormat: Relational,
	Rename:       map[string]string{"temp": "temperature_c"},
	Cast:         map[string]string{"temperature_c": "float", "humidity": "int"},
	Add:          map[string]json.RawMessage{"unit": json.RawMessage(`"C"`)},
}

// temperatureMap turns the climate records into time-series data.
var temperatureMap = MapConfig{
	Events:       "_raw.climate",
	Output:       "_climate.temperature",
	OutputFormat: TimeSeries,
	Remove:       []string{"humidity"},
	Rename:       map[string]string{"temp": "value"},
	Cast:         map[string]string{"value": "float"},
}

var unit = map[string]json.RawMessage{"unit": json.RawMessage(`"C"`)}

// record builds a climate record from the JSON values of temp and humidity.
func record(ms int64, temp string, humidity string) []byte {
	return []byte(fmt.Sprintf(`{"timestamp_ms":%d,"temp":%s,"humidity":%s}`, ms, temp, humidity))
}

var _ = Describe("Mapper", func() {
	It("cleans a climate record", func() {
		msg, outcome, err := NewMapper(climateMap).Handle(labeler1+climate, record(t0, `"21.5"`, `"40"`), true)
		Expect(err).NotTo(HaveOccurred())
		Expect(outcome).To(Equal(Mapped))
		Expect(msg.Topic).To(Equal(labeler1 + "._clean.climate"))
		Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
			`{"timestamp_ms":%d,"temperature_c":21.5,"humidity":40,"unit":"C"}`, t0)))
	})

	It("writes at the location of the message and keeps the fields no step names", func() {
		payload := fmt.Sprintf(`{"timestamp_ms":%d,"temp":"21.5","humidity":"40","status":{"door":"closed"}}`, t0)
		msg, outcome, err := NewMapper(climateMap).Handle(labeler2+climate, []byte(payload), true)
		Expect(err).NotTo(HaveOccurred())
		Expect(outcome).To(Equal(Mapped))
		Expect(msg.Topic).To(Equal(labeler2 + "._clean.climate"))
		Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(
			`{"timestamp_ms":%d,"temperature_c":21.5,"humidity":40,"unit":"C","status":{"door":"closed"}}`, t0)))
	})

	It("writes the same bytes for the same message", func() {
		m := NewMapper(climateMap)
		first, _, _ := m.Handle(labeler1+climate, record(t0, `"21.5"`, `"40"`), true)
		again, _, _ := m.Handle(labeler1+climate, record(t0, `"21.5"`, `"40"`), true)
		Expect(again.Payload).To(Equal(first.Payload))
		Expect(string(first.Payload)).To(Equal(fmt.Sprintf(
			`{"humidity":40,"temperature_c":21.5,"timestamp_ms":%d,"unit":"C"}`, t0)))
	})

	It("ignores its own output, so it never reads back what it wrote", func() {
		m := NewMapper(climateMap)
		msg, _, _ := m.Handle(labeler1+climate, record(t0, `"21.5"`, `"40"`), true)
		again, outcome, err := m.Handle(msg.Topic, msg.Payload, true)
		Expect(again).To(BeNil())
		Expect(outcome).To(Equal(Ignored))
		Expect(err).NotTo(HaveOccurred())
	})

	Describe("the steps", func() {
		mapWith := func(cfg MapConfig, payload string) string {
			cfg.Events, cfg.Output = "_raw.counter", "_clean.counter"
			Expect(cfg.validate()).To(Succeed())
			msg, outcome, err := NewMapper(cfg).Handle(labeler1+"._raw.counter", []byte(payload), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(outcome).To(Equal(Mapped))
			return string(msg.Payload)
		}

		It("remove before rename, so a field can take the name of a removed one", func() {
			out := mapWith(MapConfig{
				OutputFormat: TimeSeries,
				Remove:       []string{"value"},
				Rename:       map[string]string{"scaled": "value"},
			}, fmt.Sprintf(`{"timestamp_ms":%d,"value":4711,"scaled":47.11}`, t0))
			Expect(out).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"value":47.11}`, t0)))
		})

		It("rename every field at once, so two fields can swap names", func() {
			out := mapWith(MapConfig{
				OutputFormat: Relational,
				Rename:       map[string]string{"good": "bad", "bad": "good"},
			}, fmt.Sprintf(`{"timestamp_ms":%d,"good":3,"bad":97}`, t0))
			Expect(out).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"good":97,"bad":3}`, t0)))
		})

		It("remove a field the payload does not have without error", func() {
			out := mapWith(MapConfig{
				OutputFormat: Relational,
				Remove:       []string{"debug"},
			}, fmt.Sprintf(`{"timestamp_ms":%d,"good":3,"bad":97}`, t0))
			Expect(out).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"good":3,"bad":97}`, t0)))
		})

		It("replace a field with add once remove takes it out", func() {
			out := mapWith(MapConfig{
				OutputFormat: Relational,
				Remove:       []string{"source"},
				Add:          map[string]json.RawMessage{"source": json.RawMessage(`"labeler"`)},
			}, fmt.Sprintf(`{"timestamp_ms":%d,"good":3,"source":"plc-7"}`, t0))
			Expect(out).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"good":3,"source":"labeler"}`, t0)))
		})
	})

	DescribeTable("skips a message that does not fit the config, and writes nothing of it",
		func(payload string, outcome Outcome, reason string) {
			msg, got, err := NewMapper(climateMap).Handle(labeler1+climate, []byte(payload), true)
			Expect(msg).To(BeNil())
			Expect(got).To(Equal(outcome))
			Expect(err).To(MatchError(ContainSubstring(reason)))
		},
		Entry("without a field to rename",
			`{"timestamp_ms":1765800000000,"humidity":"40"}`,
			MissingField, "rename: the payload has no field temp"),
		Entry("without a field to cast",
			`{"timestamp_ms":1765800000000,"temp":"21.5"}`,
			MissingField, "cast: the payload has no field humidity"),
		Entry("with a value that cannot be cast, after humidity was cast",
			`{"timestamp_ms":1765800000000,"temp":"n/a","humidity":"40"}`,
			CastFailed, `cast temperature_c to float: "n/a" is not a number`),
		Entry("with a field that has the new name already",
			`{"timestamp_ms":1765800000000,"temp":"21.5","humidity":"40","temperature_c":21.4}`,
			Conflict, "rename: temp would replace the field temperature_c the payload has"),
		Entry("with a field to add already",
			`{"timestamp_ms":1765800000000,"temp":"21.5","humidity":"40","unit":"F"}`,
			Conflict, "add: the payload has the field unit already"),
	)

	It("skips a message whose result is not of the output format", func() {
		// The record has a status, so without humidity it is still relational.
		payload := fmt.Sprintf(`{"timestamp_ms":%d,"temp":"21.5","humidity":"40","status":"ok"}`, t0)
		msg, outcome, err := NewMapper(temperatureMap).Handle(labeler1+climate, []byte(payload), true)
		Expect(msg).To(BeNil())
		Expect(outcome).To(Equal(WrongFormat))
		Expect(err).To(MatchError(ContainSubstring(
			"the result has the fields status, timestamp_ms, value, which is not time-series data")))

		relational := MapConfig{
			Events:       "_raw.climate",
			Output:       "_clean.climate",
			OutputFormat: Relational,
			Remove:       []string{"humidity"},
			Rename:       map[string]string{"temp": "value"},
		}
		msg, outcome, err = NewMapper(relational).Handle(labeler1+climate, record(t0, `21.5`, `40`), true)
		Expect(msg).To(BeNil())
		Expect(outcome).To(Equal(WrongFormat))
		Expect(err).To(MatchError(ContainSubstring("which is not relational data")))
	})

	DescribeTable("is skipped as invalid",
		func(payload string) {
			msg, outcome, err := NewMapper(climateMap).Handle(labeler1+climate, []byte(payload), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Invalid))
			Expect(err).NotTo(HaveOccurred())
		},
		Entry("not JSON", `21.5`),
		Entry("a JSON array", `[1,2]`),
		Entry("without timestamp_ms", `{"temp":"21.5","humidity":"40"}`),
		Entry("with timestamp_ms 0", `{"timestamp_ms":0,"temp":"21.5","humidity":"40"}`),
		Entry("with timestamp_ms in seconds", `{"timestamp_ms":1765800000,"temp":"21.5","humidity":"40"}`),
		Entry("with a fractional timestamp_ms", `{"timestamp_ms":1765800000000.5,"temp":"21.5","humidity":"40"}`),
		Entry("with timestamp_ms as a string", `{"timestamp_ms":"1765800000000","temp":"21.5","humidity":"40"}`),
	)

	DescribeTable("ignores a message outside the map",
		func(key string) {
			msg, outcome, err := NewMapper(climateMap).Handle(key, record(t0, `"21.5"`, `"40"`), true)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Ignored))
			Expect(err).NotTo(HaveOccurred())
		},
		Entry("another tag", labeler1+"._raw.temperature"),
		Entry("the map's own output", labeler1+"._clean.climate"),
		Entry("the same name under another data contract", labeler1+"._historian.climate"),
		Entry("a tag below the events tag", labeler1+"._raw.climate.inside"),
		Entry("a key outside the UNS", "some-other-key"),
		Entry("a UNS topic without location", "umh.v1._raw.climate"),
	)

	It("forwards relational records in input order, late ones and repeats included", func() {
		m := NewMapper(climateMap)
		for _, ms := range []int64{t0 + 2_000, t0 + 1_000, t0 + 1_000} {
			msg, outcome, err := m.Handle(labeler1+climate, record(ms, `"21.5"`, `"40"`), true)
			Expect(err).NotTo(HaveOccurred())
			Expect(outcome).To(Equal(Mapped))
			Expect(string(msg.Payload)).To(ContainSubstring(fmt.Sprintf(`"timestamp_ms":%d`, ms)))
		}
	})

	Describe("a time-series output", func() {
		var m *Mapper

		BeforeEach(func() {
			m = NewMapper(temperatureMap)
		})

		// temperature maps a climate record and returns its outcome.
		temperature := func(location string, ms int64, temp string) (*Message, Outcome) {
			msg, outcome, _ := m.Handle(location+climate, record(ms, temp, `"40"`), true)
			return msg, outcome
		}

		It("gets time-series data from a relational record", func() {
			msg, outcome := temperature(labeler1, t0, `"21.5"`)
			Expect(outcome).To(Equal(Mapped))
			Expect(msg.Topic).To(Equal(labeler1 + "._climate.temperature"))
			Expect(msg.Payload).To(MatchJSON(fmt.Sprintf(`{"timestamp_ms":%d,"value":21.5}`, t0)))
		})

		It("never goes back in time on an output topic", func() {
			_, outcome := temperature(labeler1, t0+2_000, `"21.5"`)
			Expect(outcome).To(Equal(Mapped))

			msg, outcome := temperature(labeler1, t0+2_000, `"21.5"`)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Repeat))

			// A record that arrives late, as relational data may.
			msg, outcome = temperature(labeler1, t0+1_000, `"21.4"`)
			Expect(msg).To(BeNil())
			Expect(outcome).To(Equal(Late))

			// Another location has its own output topic.
			_, outcome = temperature(labeler2, t0+1_000, `"21.4"`)
			Expect(outcome).To(Equal(Mapped))
			Expect(m.Locations()).To(Equal(2))
		})

		It("compares with the last message it wrote, not with one it skipped", func() {
			_, outcome := temperature(labeler1, t0, `"21.5"`)
			Expect(outcome).To(Equal(Mapped))
			_, outcome = temperature(labeler1, t0+2_000, `"n/a"`)
			Expect(outcome).To(Equal(CastFailed))
			_, outcome = temperature(labeler1, t0+1_000, `"21.6"`)
			Expect(outcome).To(Equal(Mapped))
		})

		It("rebuilds the same state from the messages before the resume point", func() {
			before := [][]byte{
				record(t0, `"21.5"`, `"40"`),
				record(t0+3_000, `"n/a"`, `"40"`), // cast failed: not written
				record(t0+2_000, `"21.6"`, `"40"`),
				record(t0+1_000, `"21.7"`, `"40"`), // late
			}
			live, replayed := NewMapper(temperatureMap), NewMapper(temperatureMap)
			for _, payload := range before {
				live.Handle(labeler1+climate, payload, true)
				msg, outcome, err := replayed.Handle(labeler1+climate, payload, false)
				Expect(msg).To(BeNil())
				Expect(outcome).To(Equal(Replayed))
				Expect(err).NotTo(HaveOccurred())
			}
			Expect(replayed.last).To(Equal(live.last))

			// After the resume point, both map alike.
			for _, payload := range [][]byte{
				record(t0+2_000, `"21.6"`, `"40"`),
				record(t0+2_500, `"21.8"`, `"40"`),
			} {
				want, wantOutcome, _ := live.Handle(labeler1+climate, payload, true)
				got, gotOutcome, _ := replayed.Handle(labeler1+climate, payload, true)
				Expect(gotOutcome).To(Equal(wantOutcome))
				Expect(got).To(Equal(want))
			}
		})
	})
})

var _ = DescribeTable("cast converts",
	func(to string, value string, want string) {
		out, err := convert(json.RawMessage(value), to)
		Expect(err).NotTo(HaveOccurred())
		Expect(string(out)).To(Equal(want))
	},
	EntryDescription("%[2]s to %[1]s gives %[3]s"),
	Entry(nil, "string", `"21.5"`, `"21.5"`),
	Entry(nil, "string", `21.50`, `"21.50"`),
	Entry(nil, "string", `true`, `"true"`),
	Entry(nil, "string", `null`, `null`),
	Entry(nil, "int", `"40"`, `40`),
	Entry(nil, "int", `" 40 "`, `40`),
	Entry(nil, "int", `40.0`, `40`),
	Entry(nil, "int", `"4e1"`, `40`),
	Entry(nil, "int", `-3`, `-3`),
	Entry(nil, "int", `"9007199254740993"`, `9007199254740993`),
	Entry(nil, "int", `true`, `1`),
	Entry(nil, "int", `"FALSE"`, `0`),
	Entry(nil, "int", `null`, `null`),
	Entry(nil, "float", `"21.5"`, `21.5`),
	Entry(nil, "float", `" 21.5 "`, `21.5`),
	Entry(nil, "float", `21.50`, `21.5`),
	Entry(nil, "float", `40`, `40`),
	Entry(nil, "float", `"1e3"`, `1000`),
	Entry(nil, "float", `false`, `0`),
	Entry(nil, "float", `null`, `null`),
	Entry(nil, "bool", `true`, `true`),
	Entry(nil, "bool", `" False "`, `false`),
	Entry(nil, "bool", `1`, `true`),
	Entry(nil, "bool", `0.0`, `false`),
	Entry(nil, "bool", `"1"`, `true`),
	Entry(nil, "bool", `null`, `null`),
)

var _ = DescribeTable("cast refuses",
	func(to string, value string, reason string) {
		_, err := convert(json.RawMessage(value), to)
		Expect(err).To(MatchError(reason))
	},
	EntryDescription("%[2]s to %[1]s"),
	Entry(nil, "string", `{"a":1}`, `{"a":1} is an object or a list`),
	Entry(nil, "int", `21.5`, `21.5 is not a whole number in the range of int`),
	Entry(nil, "int", `"21.5"`, `"21.5" is not a whole number in the range of int`),
	Entry(nil, "int", `1e300`, `1e300 is not a whole number in the range of int`),
	Entry(nil, "int", `"abc"`, `"abc" is not a number`),
	Entry(nil, "int", `""`, `"" is not a number`),
	Entry(nil, "float", `"n/a"`, `"n/a" is not a number`),
	Entry(nil, "float", `"21,5"`, `"21,5" is not a number`),
	Entry(nil, "float", `"NaN"`, `"NaN" is not a number`),
	Entry(nil, "float", `"Inf"`, `"Inf" is not a number`),
	Entry(nil, "float", `[21.5]`, `[21.5] is an object or a list`),
	Entry(nil, "bool", `2`, `2 is not true, false, 1 or 0`),
	Entry(nil, "bool", `"yes"`, `"yes" is not true, false, 1 or 0`),
)

var _ = Describe("MapConfig", func() {
	It("accepts the examples", func() {
		Expect(climateMap.validate()).To(Succeed())
		Expect(temperatureMap.validate()).To(Succeed())
	})

	DescribeTable("rejects",
		func(cfg MapConfig, message string) {
			if cfg.Events == "" {
				cfg.Events = "_raw.climate"
			}
			if cfg.Output == "" {
				cfg.Output = "_clean.climate"
			}
			if cfg.OutputFormat == "" {
				cfg.OutputFormat = Relational
			}
			Expect(cfg.validate()).To(MatchError(ContainSubstring(message)))
		},
		Entry("an events tag without data contract",
			MapConfig{Events: "climate", Add: unit}, "events:"),
		Entry("an invalid output tag",
			MapConfig{Output: "_clean..climate", Add: unit}, "output:"),
		Entry("an output that is the events tag",
			MapConfig{Output: "_raw.climate", Add: unit}, "output: must differ from events"),
		Entry("an unknown output format",
			MapConfig{OutputFormat: "timeseries", Add: unit}, `output_format: "timeseries" must be time-series or relational`),
		Entry("no step",
			MapConfig{}, "name at least one field"),
		Entry("removing timestamp_ms",
			MapConfig{Remove: []string{"timestamp_ms"}}, "remove: timestamp_ms is the event time"),
		Entry("renaming timestamp_ms",
			MapConfig{Rename: map[string]string{"timestamp_ms": "time"}}, "rename: timestamp_ms is the event time"),
		Entry("renaming a field to timestamp_ms",
			MapConfig{Rename: map[string]string{"time": "timestamp_ms"}}, "rename.time: timestamp_ms is the event time"),
		Entry("casting timestamp_ms",
			MapConfig{Cast: map[string]string{"timestamp_ms": "string"}}, "cast: timestamp_ms is the event time"),
		Entry("adding timestamp_ms",
			MapConfig{Add: map[string]json.RawMessage{"timestamp_ms": json.RawMessage(`0`)}}, "add: timestamp_ms is the event time"),
		Entry("an empty field name",
			MapConfig{Remove: []string{""}}, "remove: a field name must not be empty"),
		Entry("a rename to the same name",
			MapConfig{Rename: map[string]string{"temp": "temp"}}, "rename.temp: the new name is the old one"),
		Entry("renaming a removed field",
			MapConfig{Remove: []string{"temp"}, Rename: map[string]string{"temp": "temperature_c"}}, "rename.temp: remove takes temp out before rename"),
		Entry("two fields renamed to one name",
			MapConfig{Rename: map[string]string{"temp": "t", "temperature": "t"}}, "rename.temperature: temp gets the name t already"),
		Entry("an unknown cast type",
			MapConfig{Cast: map[string]string{"temp": "number"}}, `cast.temp: "number" is not one of string, int, float, bool`),
		Entry("casting a field by its old name",
			MapConfig{Rename: map[string]string{"temp": "temperature_c"}, Cast: map[string]string{"temp": "float"}}, "cast a renamed field by its new name"),
		Entry("casting a removed field",
			MapConfig{Remove: []string{"temp"}, Cast: map[string]string{"temp": "float"}}, "cast.temp: remove or rename takes temp out before cast"),
		Entry("adding a field that rename names",
			MapConfig{Rename: map[string]string{"temp": "unit"}, Add: unit}, "add.unit: rename gives temp this name already"),
		Entry("adding a field that cast names",
			MapConfig{Cast: map[string]string{"unit": "string"}, Add: unit}, "add.unit: cast names unit too"),
		Entry("a time-series output with another field added",
			MapConfig{OutputFormat: TimeSeries, Rename: map[string]string{"temp": "value"}, Add: unit},
			"add: writes the field unit, but a time-series payload holds only timestamp_ms and value"),
		Entry("a time-series output with a field renamed to another name than value",
			MapConfig{OutputFormat: TimeSeries, Rename: map[string]string{"temp": "temperature_c"}},
			"rename: writes the field temperature_c"),
		Entry("a time-series output with another field cast",
			MapConfig{OutputFormat: TimeSeries, Cast: map[string]string{"humidity": "int"}},
			"cast: writes the field humidity"),
		Entry("a time-series output without value",
			MapConfig{OutputFormat: TimeSeries, Remove: []string{"value"}},
			"output_format: a time-series payload needs value, but remove or rename takes it out"),
	)

	It("accepts replacing a field and swapping two names", func() {
		replace := MapConfig{
			Events: "_raw.counter", Output: "_clean.counter", OutputFormat: TimeSeries,
			Remove: []string{"value"}, Rename: map[string]string{"scaled": "value"}, Cast: map[string]string{"value": "float"},
		}
		Expect(replace.validate()).To(Succeed())
		addBack := MapConfig{
			Events: "_raw.counter", Output: "_clean.counter", OutputFormat: TimeSeries,
			Remove: []string{"value"}, Add: map[string]json.RawMessage{"value": json.RawMessage(`1`)},
		}
		Expect(addBack.validate()).To(Succeed())
		swap := MapConfig{
			Events: "_raw.counter", Output: "_clean.counter", OutputFormat: Relational,
			Rename: map[string]string{"good": "bad", "bad": "good"}, Cast: map[string]string{"good": "int"},
		}
		Expect(swap.validate()).To(Succeed())
	})

	It("is read from YAML", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: climate-clean
events: _raw.climate
output: _clean.climate
output_format: relational
remove: [debug]
rename:
  temp: temperature_c
cast:
  temperature_c: float
  humidity: int
add:
  unit: C
  line: 3
  calibrated: true
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Events).To(Equal("_raw.climate"))
		Expect(cfg.Output).To(Equal("_clean.climate"))
		Expect(cfg.OutputFormat).To(Equal(Relational))
		Expect(cfg.Remove).To(Equal([]string{"debug"}))
		Expect(cfg.Rename).To(Equal(climateMap.Rename))
		Expect(cfg.Cast).To(Equal(climateMap.Cast))
		Expect(cfg.Add).To(HaveLen(3))
		Expect(string(cfg.Add["unit"])).To(Equal(`"C"`))
		Expect(string(cfg.Add["line"])).To(Equal(`3`))
		Expect(string(cfg.Add["calibrated"])).To(Equal(`true`))
		Expect(parsed.FieldString("broker_address")).To(Equal("localhost:9092"))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	It("reads a config with only some of the steps", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: climate-temperature
events: _raw.climate
output: _climate.temperature
output_format: time-series
remove: [humidity]
rename: {temp: value}
cast: {value: float}
`, nil)
		Expect(err).NotTo(HaveOccurred())
		cfg, err := parseConfig(parsed)
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Add).To(BeEmpty())
		cfg.Add = nil
		Expect(cfg).To(Equal(temperatureMap))
		_, err = newInput(parsed, service.MockResources())
		Expect(err).NotTo(HaveOccurred())
	})

	It("needs output_format", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: climate-clean
events: _raw.climate
output: _clean.climate
add: {unit: C}
`, nil)
		if err == nil {
			_, err = newInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("output_format")))
	})

	It("needs a consumer group", func() {
		parsed, err := configSpec().ParseYAML(`
events: _raw.climate
output: _clean.climate
output_format: relational
add: {unit: C}
`, nil)
		if err == nil {
			_, err = newInput(parsed, service.MockResources())
		}
		Expect(err).To(MatchError(ContainSubstring("consumer_group")))
	})

	It("refuses an invalid config", func() {
		parsed, err := configSpec().ParseYAML(`
consumer_group: climate-clean
events: _raw.climate
output: _clean.climate
output_format: relational
remove: [timestamp_ms]
`, nil)
		Expect(err).NotTo(HaveOccurred())
		_, err = newInput(parsed, service.MockResources())
		Expect(err).To(MatchError(ContainSubstring("timestamp_ms is the event time")))
	})
})

var _ = Describe("the operator", func() {
	It("keeps state only for a time-series output", func() {
		_, stateful := newOperator(temperatureMap).(unsstream.Stateful)
		Expect(stateful).To(BeTrue())
		_, stateful = newOperator(climateMap).(unsstream.Stateful)
		Expect(stateful).To(BeFalse())
	})

	It("emits one message for a mapped message", func() {
		res := newOperator(climateMap).Handle(labeler1+climate, record(t0, `"21.5"`, `"40"`), true)
		Expect(res.Outcome).To(Equal("mapped"))
		Expect(res.Messages).To(HaveLen(1))
		Expect(res.Messages[0].Topic).To(Equal(labeler1 + "._clean.climate"))
		Expect(res.Warning).NotTo(HaveOccurred())
	})

	It("warns, with the kind of the reason, for a message it skips", func() {
		res := newOperator(climateMap).Handle(labeler1+climate, record(t0, `"n/a"`, `"40"`), true)
		Expect(res.Messages).To(BeEmpty())
		Expect(res.Outcome).To(Equal("cast_failed"))
		Expect(classifier.Classify(res.Warning)).To(Equal(kindCastFailed))
		Expect(res.Warning).To(MatchError(ContainSubstring("skipped a message of " + labeler1 + climate + ": cast temperature_c to float")))

		res = newOperator(climateMap).Handle(labeler1+climate, []byte(`{"timestamp_ms":1765800000000}`), true)
		Expect(res.Outcome).To(Equal("missing_field"))
		Expect(classifier.Classify(res.Warning)).To(Equal(kindMissingField))
	})

	It("does not warn for an invalid message or one of another tag", func() {
		op := newOperator(climateMap)
		Expect(op.Handle(labeler1+climate, []byte(`{"temp":"21.5"}`), true).Warning).NotTo(HaveOccurred())
		Expect(op.Handle(labeler1+"._raw.temperature", record(t0, `1`, `2`), true).Warning).NotTo(HaveOccurred())
	})

	It("describes its state", func() {
		op, ok := newOperator(temperatureMap).(unsstream.Stateful)
		Expect(ok).To(BeTrue())
		res := op.Handle(labeler1+climate, record(t0, `"21.5"`, `"40"`), false)
		Expect(res.Outcome).To(Equal("replayed"))
		Expect(res.Messages).To(BeEmpty())
		Expect(op.Stats()).To(Equal("the timestamp_ms of the last message written at 1 locations"))
	})
})
