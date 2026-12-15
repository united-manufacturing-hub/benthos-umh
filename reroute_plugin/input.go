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
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("reroute", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Writes each event of one UNS topic to another location, chosen by a field of its payload.").
		Description(`
The reroute reads umh.messages. Its events are the messages of one UNS topic: the tag path in `+"`events`"+`
at the location path in `+"`from`"+`. It writes each event, unchanged, to the same tag path at the location
of the first route in `+"`routes`"+` whose `+"`where`"+` condition the event meets. An event that meets no
route stays where it is, and the reroute writes nothing for it. Send the messages to the `+"`uns`"+` output.

A condition compares one top-level field of the payload, `+"`value`"+` for time-series, with a value of the
same JSON type: `+"`equals: 2`"+` matches the number 2, not the string "2". An event without the field, or
with a field of another type, does not meet the condition.

The reroute reads one topic and writes each event at most once, unchanged, in the order it reads them. A
topic it writes thus holds events of that one topic only, in their order: an event is late or a repeat
there only if it already was in the topic the reroute reads. No route can write to `+"`from`"+`, so the
reroute never reads what it writes.

The reroute keeps no state. It reads umh.messages from the offset its consumer group committed on, and
after a crash it writes the events after that offset again, as the same messages. A new consumer group
starts with the events that arrive after the start.`).
		Fields(
			service.NewStringField("from").
				Description("The location path of the events. The reroute reads no other location, and no route can write to it.").
				Example("acme.cologne.mes"),
			service.NewStringField("events").
				Description("The tag path of the events, the part of the UNS topic after the location path. A rerouted event keeps it.").
				Example("_raw.part_event"),
			service.NewObjectListField("routes",
				service.NewObjectField("where",
					service.NewStringField("field").
						Description("A top-level key of the payload; `value` for time-series.").
						Example("line"),
					service.NewAnyField("equals").
						Description("The field holds this value.").
						Optional().
						Example(2),
					service.NewAnyField("not_equals").
						Description("The field holds another value of the same JSON type.").
						Optional().
						Example(2),
					service.NewAnyListField("one_of").
						Description("The field holds one of these values.").
						Optional().
						Example([]any{1, 2}),
					service.NewFloatField("greater_than").
						Description("The field holds a number greater than this one.").
						Optional().
						Example(100),
					service.NewFloatField("less_than").
						Description("The field holds a number less than this one.").
						Optional().
						Example(0),
				).Description("The condition an event meets to take the route: a field and exactly one of equals, not_equals, one_of, greater_than and less_than. An event without the field, or with a field of another JSON type than the value, does not meet it."),
				service.NewStringField("to").
					Description("The location path the event is written to, under its tag path. It must differ from `from`.").
					Example("acme.cologne.packaging.line-2"),
			).
				Description("The routes, in order. An event goes to the first route whose condition it meets.").
				Example([]any{
					map[string]any{"where": map[string]any{"field": "line", "equals": 1}, "to": "acme.cologne.packaging.line-1"},
					map[string]any{"where": map[string]any{"field": "line", "equals": 2}, "to": "acme.cologne.packaging.line-2"},
				}),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the reroute input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	r, err := NewRerouter(cfg)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "reroute", Classifier: classifier, Kinds: inputKinds}
	// The reroute keeps no state, so every connect can use the same one.
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator { return r })
}

// parseConfig reads and checks the fields of the reroute.
func parseConfig(conf *service.ParsedConfig) (Config, error) {
	var cfg Config
	var err error
	if cfg.From, err = conf.FieldString("from"); err != nil {
		return cfg, err
	}
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	routes, err := conf.FieldObjectList("routes")
	if err != nil {
		return cfg, err
	}
	for i, routeConf := range routes {
		var r Route
		if r, err = parseRoute(routeConf); err != nil {
			return cfg, fmt.Errorf("route %d: %w", i+1, err)
		}
		cfg.Routes = append(cfg.Routes, r)
	}
	return cfg, cfg.validate()
}

// parseRoute reads one route. Benthos gives a one_of that is not in the
// config as an empty list, so an empty one_of counts as not given.
func parseRoute(conf *service.ParsedConfig) (Route, error) {
	var r Route
	var err error
	if r.To, err = conf.FieldString("to"); err != nil {
		return r, err
	}
	if r.Where.Field, err = conf.FieldString("where", "field"); err != nil {
		return r, err
	}
	for _, op := range ops {
		if !conf.Contains("where", op) {
			continue
		}
		var value any
		if value, err = conf.FieldAny("where", op); err != nil {
			return r, err
		}
		if list, isList := value.([]any); isList && op == OneOf && len(list) == 0 {
			continue
		}
		if r.Where.Op != "" {
			return r, fmt.Errorf("where: give only one of %s", strings.Join(ops, ", "))
		}
		r.Where.Op, r.Where.Value = op, value
	}
	return r, nil
}
