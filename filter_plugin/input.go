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

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("filter", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Forwards the messages of one UNS tag whose payload meets a condition, unchanged, to another tag at the same location.").
		Description(`
The filter reads umh.messages. For every message of the tag in `+"`events`"+`, at any location, it checks the
condition in `+"`where`"+` on one field of the payload. It forwards a message that meets it, unchanged, to the
tag in `+"`output`"+` at the same location, so a time-series payload stays time-series and a relational one
relational. It drops the others. A message without the field, with null in it, or with a value of another type
than the condition's, such as the string "2" for `+"`equals: 2`"+`, never meets the condition. Send the messages
to the `+"`uns`"+` output.

The filter keeps no state: whether it forwards a message depends on that message alone. It forwards in the
order of umh.messages, from the offset its consumer group committed on, so after a restart it forwards the
messages that arrived while it was stopped. A new consumer group starts with the messages that arrive after
its start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path of the messages to filter, the part of the UNS topic after the location path. The filter reads it at every location.").
				Example("_raw.status"),
			service.NewObjectField("where",
				service.NewStringField("field").
					Description("A top-level key of the payload. For a time-series payload, `value`.").
					Example("status"),
				service.NewAnyField("equals").
					Description("Forwards a message whose field has this value: a string, a number or true/false. `2` is the number 2, not the string \"2\".").
					Example("error").
					Optional(),
				service.NewAnyField("not_equals").
					Description("Forwards a message whose field has another value of the same type: `not_equals: ok` forwards every status that is a string other than ok.").
					Example("ok").
					Optional(),
				service.NewAnyListField("one_of").
					Description("Forwards a message whose field has one of these values.").
					Example([]any{"warning", "error"}).
					Optional(),
				service.NewFloatField("greater_than").
					Description("Forwards a message whose field is a number greater than this one.").
					Example(100).
					Optional(),
				service.NewFloatField("less_than").
					Description("Forwards a message whose field is a number less than this one.").
					Example(0).
					Optional(),
			).
				Description("The condition a message must meet to be forwarded: `field` and exactly one of `equals`, `not_equals`, `one_of`, `greater_than` and `less_than`.").
				Example(map[string]any{"field": "status", "equals": "error"}),
			service.NewStringField("output").
				Description("The tag path the messages are forwarded to, at their location. It must differ from `events`.").
				Example("_errors.status"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the filter input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "filter", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return NewFilter(cfg)
	})
}

// parseConfig reads and checks the fields of the filter.
func parseConfig(conf *service.ParsedConfig) (FilterConfig, error) {
	var cfg FilterConfig
	var err error
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.Where, err = parseWhere(conf.Namespace("where")); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}

// parseWhere reads the condition. Each value keeps the type YAML gives it, so
// that equals: 2 is a number and equals: "2" a string. A comparison the config
// does not set stays nil.
func parseWhere(conf *service.ParsedConfig) (Where, error) {
	var w Where
	var err error
	if w.Field, err = conf.FieldString("field"); err != nil {
		return w, err
	}
	for name, v := range map[string]*any{
		"equals":       &w.Equals,
		"not_equals":   &w.NotEquals,
		"greater_than": &w.GreaterThan,
		"less_than":    &w.LessThan,
	} {
		if !conf.Contains(name) {
			continue
		}
		if *v, err = conf.FieldAny(name); err != nil {
			return w, err
		}
		if *v == nil {
			return w, fmt.Errorf("where.%s: set a value; null never matches, as a field with null has no value", name)
		}
	}
	// Benthos refuses a one_of that is no list, and gives a missing one the
	// default []. An empty or missing one_of counts as not set.
	list, _ := conf.FieldAny("one_of")
	if values, _ := list.([]any); len(values) > 0 {
		w.OneOf = values
	}
	return w, nil
}
