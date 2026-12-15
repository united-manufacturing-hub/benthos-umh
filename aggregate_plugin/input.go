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
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("aggregate", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Calculates the average, sum, minimum, maximum or count of one UNS tag over windows of event time, per location or per group of locations.").
		Description(`
The aggregate reads umh.messages. It puts every message of the tag in `+"`events`"+` into the window that holds
its timestamp_ms, and calculates `+"`function`"+` over the values of each window. Only numbers count. The windows
are `+"`window`"+` long and follow each other from midnight UTC on: 5m windows run from 12:00 to 12:05, from
12:05 to 12:10, and so on.

Every location has its own windows, and their results go to the tag in `+"`output`"+` at that location. With
`+"`group_by_level`"+`, the locations within one location at that level share their windows, and the results go
to that location.

A result is time-series: the end of its window as timestamp_ms, and the result as value. Send it to the
`+"`uns`"+` output. A window closes when an event of its location at or after the window's end arrives, never
by the clock, so the result of a window comes with the first event after it. With `+"`group_by_level`"+`, a window
closes once every location of its group has an event at or after its end, but it does not wait for a location
more than one window length behind the newest event of the group. An event for a window that has closed is
skipped and counted. A window without events has no result.

The aggregate keeps no state of its own. On every start, it reads umh.messages from the beginning and
rebuilds its open windows, so the retention of the UNS decides how far back they reach. It emits the results
from the offset its consumer group committed on. A new consumer group emits the results of the windows that
close after the start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path of the values, the part of the UNS topic after the location path. The aggregate reads it at every location.").
				Example("_raw.spindle_temperature"),
			service.NewStringEnumField("function", functions...).
				Description("What the aggregate calculates over the values of each window: avg (the average), sum, min (the lowest value), max (the highest value) or count (the number of values).").
				Examples(Avg, Sum, Min, Max, Count),
			service.NewDurationField("window").
				Description("The length of the windows. It divides 24h evenly, such as 1m, 5m, 15m, 1h or 24h.").
				Example("5m"),
			service.NewIntField("group_by_level").
				Description("Calculates one result for all locations within one location at this level, and writes it there. Levels count from 0, as in the instance location: in acme.cologne.machining.line-1.mill-1, level 3 is line-1, so 3 gives one result per line. Leave it out for one result per location.").
				Optional().
				Example(3),
			service.NewStringField("output").
				Description("The tag path of the results, at the event's location, or with group_by_level at the location of the group. It differs from events.").
				Example("_agg.spindle_temperature_avg_5m"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the aggregate input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "aggregate", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return NewAggregator(cfg)
	})
}

// parseConfig reads and checks the fields of the aggregate.
func parseConfig(conf *service.ParsedConfig) (AggregateConfig, error) {
	var cfg AggregateConfig
	var err error
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.Function, err = conf.FieldString("function"); err != nil {
		return cfg, err
	}
	if cfg.Window, err = conf.FieldDuration("window"); err != nil {
		return cfg, err
	}
	if conf.Contains("group_by_level") {
		var level int
		if level, err = conf.FieldInt("group_by_level"); err != nil {
			return cfg, err
		}
		cfg.GroupByLevel = &level
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}
