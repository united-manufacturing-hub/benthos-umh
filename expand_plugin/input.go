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

package expand_plugin

import (
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("expand", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Writes every element of an array in a UNS message as a message of its own, to another tag at the same location.").
		Description(`
The expand reads umh.messages. For every message of the tag in `+"`events`"+`, it takes the array in
`+"`field`"+` and emits one message per element to the tag in `+"`output`"+` at the same location, in the
order of the array. Each message is the payload with one element in place of the array, plus
`+"`<field>_index`"+`, the position of the element: 0 for the first. All of them keep the timestamp_ms of
the payload. They are relational data, which may share a timestamp_ms: `+"`<field>_index`"+` tells them
apart. Send them to the `+"`uns`"+` output.

For an empty array, the expand emits nothing. It skips a message without a valid timestamp_ms, a message
whose `+"`field`"+` holds no array and a message that already has `+"`<field>_index`"+`, and logs the last two.

The expand keeps no state: what it emits for a message depends on that message alone. It emits from the
offset its consumer group committed on, so after a crash it emits again, with the same payloads, what it
emitted after the last commit. A new consumer group emits for the messages that arrive after the start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path of the messages that hold the array, the part of the UNS topic after the location path. The expand reads it at every location.").
				Example("_raw.batch"),
			service.NewStringField("field").
				Description("The top-level key of the payload that holds the array. For a time-series payload, `value`.").
				Examples("readings", "value"),
			service.NewStringField("output").
				Description("The tag path of the elements, at the location of the message they come from. Their payloads are relational, so give it its own data contract. It must differ from `events`.").
				Example("_expanded.reading"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the expand input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "expand", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return NewExpander(cfg)
	})
}

// parseConfig reads and checks the fields of the expand.
func parseConfig(conf *service.ParsedConfig) (ExpandConfig, error) {
	var cfg ExpandConfig
	var err error
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.Field, err = conf.FieldString("field"); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}
