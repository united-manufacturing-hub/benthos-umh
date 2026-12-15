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
relational. It drops the others. A message without the field or with null in it has no value, and one with a
value of another type than the condition's, such as the string "2" for `+"`equals: 2`"+`, has the wrong type.
The filter drops both, counts them as no_value and wrong_type, and warns once per topic. Send the messages to
the `+"`uns`"+` output.

The filter keeps no state: whether it forwards a message depends on that message alone. It forwards in the
order of umh.messages, from the offset its consumer group committed on, so after a restart it forwards the
messages that arrived while it was stopped. A new consumer group starts with the messages that arrive after
its start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path of the messages to filter, the part of the UNS topic after the location path. The filter reads it at every location.").
				Example("_raw.status"),
			unsstream.WhereField(),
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
	if cfg.Where, err = unsstream.ParseWhere(conf); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}
