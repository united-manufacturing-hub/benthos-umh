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
	"fmt"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("derive", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Calculates a value for every message of one UNS tag, from the message, the previous message of the tag and the values of other tags, at the same location.").
		Description(`
The derive reads umh.messages. For every message of the tag in `+"`events`"+`, it calculates a value and emits one
message to the tag in `+"`output`"+` at the same location, with the event's timestamp_ms. A number, a string or a boolean
gives a time-series payload, `+"`{\"timestamp_ms\": ..., \"value\": ...}`"+`. An object gives a relational payload: its
fields and timestamp_ms. Every location is calculated on its own. Send the messages to the `+"`uns`"+` output.

Give the calculation as `+"`calculate: increase`"+`, for a counter, or as a Bloblang `+"`mapping`"+`. An event whose
calculation fails or returns nothing gives no message.

The derive reads the events of a topic in time order: it skips an event that is not newer than the previous one there.

The derive keeps no state of its own. On every start, it reads umh.messages from the beginning and rebuilds the previous
event of every location and the history of the tags in `+"`with`"+`, so the retention of the UNS decides how far back it
knows them. It emits from the offset its consumer group committed on. A new consumer group emits for the events that
arrive after the start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path of the events, the part of the UNS topic after the location path. Each of its messages gives at most one derived message.").
				Example("_raw.counter"),
			service.NewStringMapField("with").
				Description("Other tags whose value the mapping sees, by field: the value each tag had at the event's timestamp_ms, at the event's location, or null before its first value there.").
				Example(map[string]any{"speed": "_raw.speed", "fault": "_raw.fault"}).
				Default(map[string]any{}),
			service.NewStringEnumField("calculate", Increase).
				Description("A built-in calculation, instead of a mapping. `increase`: how much the counter in `events` went up since its previous message. A counter that drops was reset to 0, so its new value is what it counted since then: the result is never negative. The first message of a counter gives nothing.").
				Example(Increase).
				Optional(),
			service.NewBloblangField("mapping").
				Description("Your own calculation, in Bloblang. It sees as `this`: `timestamp_ms` and `value` of the event (for a relational event, `value` is its object without timestamp_ms); `previous`, the previous event of the same tag at the same location, as `{\"timestamp_ms\": ..., \"value\": ...}`, or null; and one field per tag in `with`. Set `root` to the result. `deleted()`, null or no `root` give nothing. Functions that read the clock, random numbers, a counter, the message or the environment are not available: the same messages always give the same result.").
				Example(`root = if this.fault == true { "fault" } else if this.value == true && this.speed.or(0) > 0 { "producing" } else { "idle" }`).
				Optional(),
			service.NewStringField("output").
				Description("The tag path of the derived messages, at the event's location.").
				Example("_derived.part_count"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the derive input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	calculate, err := cfg.calculation()
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "derive", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return &operator{deriver: newDeriver(cfg, calculate)}
	})
}

// parseConfig reads and checks the fields of the derive.
func parseConfig(conf *service.ParsedConfig) (DeriveConfig, error) {
	var cfg DeriveConfig
	var err error
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.With, err = conf.FieldStringMap("with"); err != nil {
		return cfg, err
	}
	if conf.Contains("calculate") {
		if cfg.Calculate, err = conf.FieldString("calculate"); err != nil {
			return cfg, err
		}
	}
	if conf.Contains("mapping") {
		if cfg.Mapping, err = conf.FieldString("mapping"); err != nil {
			return cfg, err
		}
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}

// operator runs a Deriver in the unsstream input.
type operator struct {
	deriver *Deriver
}

// Handle derives one message of umh.messages.
func (o *operator) Handle(umhTopic string, payload []byte, live bool) unsstream.Result {
	msg, outcome, err := o.deriver.Handle(umhTopic, payload, live)
	res := unsstream.Result{Outcome: string(outcome)}
	if msg != nil {
		res.Messages = []unsstream.Message{*msg}
	}
	switch outcome {
	case Failed:
		res.Warning = kindCalculationFailed.Errorf("calculating %s for the event on %s: %w", o.deriver.cfg.Output, umhTopic, err)
	case FormatChanged:
		res.Warning = kindFormatChanged.Errorf("skipped the result for the event on %s: %w", umhTopic, err)
	case ChangedLate:
		res.Warning = kindLateChange.Errorf("a change on %s reached the UNS after events it applies to, and those events kept the value before it", umhTopic)
	default:
		// The other outcomes are counted, not logged.
	}
	return res
}

// Stats describes the previous events and the history of the with tags.
func (o *operator) Stats() string {
	locations, changes := o.deriver.Stats()
	return fmt.Sprintf("previous events at %d locations, %d changes of the with tags", locations, changes)
}
