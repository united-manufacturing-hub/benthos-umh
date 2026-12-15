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

package union_plugin

import (
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("union", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Combines the time-series messages of one UNS tag, at a location and every location below it, into one topic at that location.").
		Description(`
The union reads umh.messages. For every time-series message of the tag in `+"`events`"+`, at the location
in `+"`location`"+` or at any location below it, it emits one message to the tag in `+"`output`"+` at
`+"`location`"+`: a relational record with the message's timestamp_ms, its location path in `+"`location`"+`
and its value in `+"`value`"+`. Send the messages to the `+"`uns`"+` output.

The streams must be time-series data. The union skips a relational message of the tag, and a message
without a valid timestamp_ms, and counts both in the metric `+"`union_messages`"+`.

Time-series data from several locations cannot share one topic: their messages interleave, can have the
same timestamp_ms and go back in time. Relational records can: the key of a record is its location and
its timestamp_ms, and the records of one location keep the order of their topic.

The union keeps no state. It emits from the offset its consumer group committed on, so after a crash it
emits the same records again for the messages after that offset. A new consumer group emits the messages
that arrive after the start.`).
		Fields(
			service.NewStringField("location").
				Description("The location path of the union. It reads the tag in `events` at this location and at every location below it, and writes its records to the tag in `output` at this location.").
				Example("acme.cologne.packaging"),
			service.NewStringField("events").
				Description("The tag path of the streams, the part of the UNS topic after the location path. Its time-series messages go into the union.").
				Example("_raw.hall_temperature"),
			service.NewStringField("output").
				Description("The tag path of the records, at `location`. The records are relational, so give them their own data contract. It must differ from `events`.").
				Example("_union.hall_temperature"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the union input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "union", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return NewUnion(cfg)
	})
}

// parseConfig reads and checks the fields of the union.
func parseConfig(conf *service.ParsedConfig) (UnionConfig, error) {
	var cfg UnionConfig
	var err error
	if cfg.Location, err = conf.FieldString("location"); err != nil {
		return cfg, err
	}
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}
