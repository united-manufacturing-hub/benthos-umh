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

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("map", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Removes, renames, casts and adds fields of every message of one UNS tag, and writes the result to another tag at the same location.").
		Description(`
The map reads umh.messages. For every message of the tag in `+"`events`"+`, at any location, it writes one message
to the tag in `+"`output`"+` at the same location, with the same timestamp_ms. It changes the payload in four steps,
in this order: `+"`remove`"+` takes fields out, `+"`rename`"+` gives fields a new name, `+"`cast`"+` changes the data
type of fields, named by their name after the rename, and `+"`add`"+` adds fields with a constant value. A field is
a top-level key of the payload. timestamp_ms stays as it is. Send the messages to the `+"`uns`"+` output.

Every message the map writes is of `+"`output_format`"+`: time-series, exactly timestamp_ms and value, or
relational, any other JSON object. The map never writes a message that is only partly mapped. It skips a message,
and counts it in the metric map_messages, when a field that `+"`rename`"+` or `+"`cast`"+` names is missing, when a
value cannot be cast, when `+"`rename`"+` or `+"`add`"+` would replace a field the payload has, or when the result is
not of `+"`output_format`"+`.

A map that writes relational data keeps no state. It emits from the offset its consumer group committed on. A map
that writes time-series data keeps, per location, the timestamp_ms of the last message it wrote, and skips a
message that is not newer, so its output never goes back in time. On every start, it reads umh.messages from the
beginning to rebuild that, and emits from the offset its consumer group committed on. A new consumer group emits
the messages that arrive after the start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path the map reads, the part of the UNS topic after the location path. The map reads it at every location.").
				Example("_raw.climate"),
			service.NewStringField("output").
				Description("The tag path the map writes, at the location of the message it read. It must differ from events.").
				Example("_clean.climate"),
			service.NewStringEnumField("output_format", string(TimeSeries), string(Relational)).
				Description("The payload format of every message the map writes: time-series, exactly timestamp_ms and value, or relational, any other JSON object. A message whose result has the other format is skipped.").
				Examples(string(Relational), string(TimeSeries)),
			service.NewStringListField("remove").
				Description("The fields to take out of the payload. A field the payload does not have is no error. To replace a field, remove it and rename another field to its name, or add it.").
				Default([]string{}).
				Examples([]string{"debug"}, []string{"debug", "raw_status"}),
			service.NewStringMapField("rename").
				Description("The fields to give a new name, as old name: new name. A message without one of these fields, or with a field that has the new name already, is skipped.").
				Default(map[string]any{}).
				Example(map[string]any{"temp": "temperature_c"}),
			service.NewStringMapField("cast").
				Description("The fields to change to a data type, by their name after the rename: string, int, float or bool. null stays null, a bool is 1 or 0 as a number, and a text is read as the value it holds. A message with a value that cannot be cast without changing it, such as \"n/a\" to float, 21.5 to int or 2 to bool, is skipped.").
				Default(map[string]any{}).
				Example(map[string]any{"temperature_c": "float", "humidity": "int"}),
			service.NewAnyMapField("add").
				Description("The fields to add, with a constant value. A message that has one of these fields already is skipped: to replace a field, also list it in remove.").
				Default(map[string]any{}).
				Example(map[string]any{"unit": "C"}),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the map input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "map", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return newOperator(cfg)
	})
}

// parseConfig reads and checks the fields of the map.
func parseConfig(conf *service.ParsedConfig) (MapConfig, error) {
	var cfg MapConfig
	var err error
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	var format string
	if format, err = conf.FieldString("output_format"); err != nil {
		return cfg, err
	}
	cfg.OutputFormat = Format(format)
	if cfg.Remove, err = conf.FieldStringList("remove"); err != nil {
		return cfg, err
	}
	if cfg.Rename, err = conf.FieldStringMap("rename"); err != nil {
		return cfg, err
	}
	if cfg.Cast, err = conf.FieldStringMap("cast"); err != nil {
		return cfg, err
	}
	var add map[string]*service.ParsedConfig
	if add, err = conf.FieldAnyMap("add"); err != nil {
		return cfg, err
	}
	cfg.Add = make(map[string]json.RawMessage, len(add))
	for field, value := range add {
		var v any
		if v, err = value.FieldAny(); err != nil {
			return cfg, fmt.Errorf("add.%s: %w", field, err)
		}
		if cfg.Add[field], err = json.Marshal(v); err != nil {
			return cfg, fmt.Errorf("add.%s: %w", field, err)
		}
	}
	return cfg, cfg.validate()
}

// newOperator returns the operator for a valid config. A map that writes
// time-series data keeps state, so the input reads umh.messages from the
// beginning to rebuild it. A map that writes relational data keeps none.
func newOperator(cfg MapConfig) unsstream.Operator {
	op := operator{mapper: NewMapper(cfg)}
	if cfg.OutputFormat == TimeSeries {
		return &timeSeriesOperator{op}
	}
	return &op
}

// operator runs a Mapper in the unsstream input.
type operator struct {
	mapper *Mapper
}

// Handle maps one message of umh.messages.
func (o *operator) Handle(umhTopic string, payload []byte, live bool) unsstream.Result {
	msg, outcome, reason := o.mapper.Handle(umhTopic, payload, live)
	res := unsstream.Result{Outcome: string(outcome)}
	if msg != nil {
		res.Messages = []unsstream.Message{*msg}
	}
	if reason != nil {
		res.Warning = fmt.Errorf("skipped a message of %s: %w", umhTopic, reason)
	}
	return res
}

// timeSeriesOperator runs a Mapper that writes time-series data.
type timeSeriesOperator struct {
	operator
}

// Stats describes the state of the map.
func (o *timeSeriesOperator) Stats() string {
	return fmt.Sprintf("the timestamp_ms of the last message written at %d locations", o.mapper.Locations())
}
