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

package join_plugin

import (
	"fmt"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("join", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("Adds to every message of one UNS tag the value that other tags had at its timestamp_ms, at the same location.").
		Description(`
The join reads umh.messages. For every location path, it keeps the history of the tags in `+"`with`"+`.
For every message of the tag in `+"`events`"+`, it emits one message to the tag in `+"`output`"+` at the same
location: the event's payload, plus for each field in `+"`with`"+` the value that was valid at the event's
timestamp_ms, and `+"`<field>_timestamp_ms`"+`, the timestamp of that value. A field is null while its tag
has no value at that time. Send the messages to the `+"`uns`"+` output.

The join keeps no state of its own. On every start, it reads umh.messages from the beginning and rebuilds
the history, so the retention of the UNS decides how far back it knows the values. It emits the events from
the offset its consumer group committed on. A new consumer group emits the events that arrive after the start.`).
		Fields(
			service.NewStringField("events").
				Description("The tag path of the events, the part of the UNS topic after the location path. Each of its messages produces one joined message.").
				Example("_raw.temperature"),
			service.NewStringMapField("with").
				Description("The tags whose value is added to each event, by output field. The join takes the value valid at the event's timestamp_ms, at the event's location.").
				Example(map[string]any{"order_number": "_raw.order_number"}),
			service.NewStringField("output").
				Description("The tag path of the joined messages, at the event's location. The joined payload is relational, so give it its own data contract.").
				Example("_with_order.temperature"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the join input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "join", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return &operator{joiner: NewJoiner(cfg)}
	})
}

// parseConfig reads and checks the fields of the join.
func parseConfig(conf *service.ParsedConfig) (JoinConfig, error) {
	var cfg JoinConfig
	var err error
	if cfg.Events, err = conf.FieldString("events"); err != nil {
		return cfg, err
	}
	if cfg.With, err = conf.FieldStringMap("with"); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}

// operator runs a Joiner in the unsstream input.
type operator struct {
	joiner *Joiner
}

// Handle joins one message of umh.messages.
func (o *operator) Handle(umhTopic string, payload []byte, live bool) unsstream.Result {
	msg, outcome := o.joiner.Handle(umhTopic, payload, live)
	res := unsstream.Result{Outcome: string(outcome)}
	if msg != nil {
		res.Messages = []unsstream.Message{*msg}
	}
	if outcome == ChangedLate {
		res.Warning = kindLateChange.Errorf("a change on %s reached the UNS after events it applies to, and those events kept the value before it", umhTopic)
	}
	return res
}

// Stats describes the history of the joined tags.
func (o *operator) Stats() string {
	locations, changes := o.joiner.Stats()
	return fmt.Sprintf("%d changes of the joined tags at %d locations", changes, locations)
}
