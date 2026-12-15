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

package send_on_trigger_plugin

import (
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

func init() {
	if err := service.RegisterBatchInput("send_on_trigger", configSpec(), newInput); err != nil {
		panic(err)
	}
}

func configSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Beta().
		Categories("Services").
		Summary("For every message of one UNS tag, the trigger, sends a snapshot of the values that other tags had at its timestamp_ms, at the same location.").
		Description(`
The input reads umh.messages. For every location path, it keeps the history of the tags in `+"`values`"+`. For
every message of the tag in `+"`trigger`"+`, it emits one snapshot to the tag in `+"`output`"+` at the same
location:
`+"`"+`{"timestamp_ms": ..., "trigger": ..., "values": {"<tag path>": {"timestamp_ms": ..., "value": ...}}}`+"`"+`.

`+"`timestamp_ms`"+` is the trigger's. `+"`trigger`"+` is the trigger's value: the value of a time-series payload,
or the fields of a relational payload without timestamp_ms. `+"`values`"+` holds, by tag path, the value each tag
had at the trigger's timestamp_ms and the timestamp_ms at which that value started. A tag without a value at that
time is left out, and an entry of `+"`values`"+` without any tag with a value is null. The trigger is never part of
the snapshot. Send the snapshots to the `+"`uns`"+` output.

The input keeps no state of its own. On every start, it reads umh.messages from the beginning and rebuilds the
history, so the retention of the UNS decides how far back it knows the values. It emits the snapshots from the
offset its consumer group committed on. A new consumer group emits the snapshots of the triggers that arrive after
the start.`).
		Fields(
			service.NewStringField("trigger").
				Description("The tag path of the trigger, the part of the UNS topic after the location path. Each of its messages produces one snapshot.").
				Example("_raw.part_finished"),
			service.NewStringListField("values").
				Description("The tags in the snapshot, at the trigger's location. An entry takes the tag with that path and every tag below it, so a data contract such as `_raw` or a virtual path such as `_raw.axis` takes every tag in it.").
				Example([]string{"_raw"}).
				Example([]string{"_raw.pressure", "_raw.temperature"}),
			service.NewStringField("output").
				Description("The tag path of the snapshots, at the trigger's location. A snapshot is relational, so give it its own data contract, outside `values`.").
				Example("_snapshot.part_finished"),
		).
		Fields(unsstream.Fields()...)
}

// newInput returns the send_on_trigger input for a parsed config.
func newInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	cfg, err := parseConfig(conf)
	if err != nil {
		return nil, err
	}
	opts := unsstream.Options{Name: "send_on_trigger", Classifier: classifier, Kinds: inputKinds}
	return unsstream.NewInput(conf, mgr, opts, func() unsstream.Operator {
		return NewSnapshotter(cfg)
	})
}

// parseConfig reads and checks the fields of the input.
func parseConfig(conf *service.ParsedConfig) (Config, error) {
	var cfg Config
	var err error
	if cfg.Trigger, err = conf.FieldString("trigger"); err != nil {
		return cfg, err
	}
	if cfg.Values, err = conf.FieldStringList("values"); err != nil {
		return cfg, err
	}
	if cfg.Output, err = conf.FieldString("output"); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}
