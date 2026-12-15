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

// Package filter_plugin provides the filter input. It forwards the messages
// of one UNS tag whose payload meets a condition on one field, unchanged, to
// another tag at the same location, and drops the others.
//
// The filter keeps no state: whether it forwards a message depends on that
// message alone. It runs in the unsstream input, which hands it the messages
// of umh.messages from the offset its consumer group committed on.
package filter_plugin

import (
	"errors"
	"fmt"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// FilterConfig names the tag the filter reads, the condition, and the tag it
// writes. A tag is given by its tag path, the part of the UNS topic after the
// location path, such as "_raw.status".
type FilterConfig struct {
	Events string          // tag path of the messages to filter, at every location
	Where  unsstream.Where // the condition a message must meet to be forwarded
	Output string          // tag path the messages are forwarded to, at their location
}

// Outcome says what the filter did with a message.
type Outcome string

const (
	Ignored   Outcome = "ignored"    // the message is not of the events tag
	Kept      Outcome = "kept"       // event meets the condition, forwarded to output
	Dropped   Outcome = "dropped"    // event does not meet the condition
	NoValue   Outcome = "no_value"   // event without the field or with null in it, dropped
	WrongType Outcome = "wrong_type" // event with a value of a type the condition cannot compare, dropped
	Invalid   Outcome = "invalid"    // no JSON object with timestamp_ms in milliseconds, dropped
)

var _ unsstream.Operator = (*Filter)(nil)

// Filter forwards the events that meet a condition. It is not safe for
// concurrent use.
type Filter struct {
	cfg    FilterConfig
	warned map[string]bool // outcome and topic of each warning logged: for the log only, never for the output
}

// NewFilter returns a Filter for a config that validate accepted.
func NewFilter(cfg FilterConfig) *Filter {
	return &Filter{cfg: cfg, warned: map[string]bool{}}
}

// Handle checks one message of umh.messages: umhTopic is its Kafka key. It
// forwards an event that meets the condition to the output tag at the event's
// location. Handle ignores live: the filter keeps no state, so the unsstream
// input hands it only messages to emit for.
func (f *Filter) Handle(umhTopic string, payload []byte, _ bool) unsstream.Result {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok || tag != f.cfg.Events {
		return unsstream.Result{Outcome: string(Ignored)}
	}
	fields, _, ok := unsstream.ParsePayload(payload)
	if !ok {
		return f.drop(umhTopic, Invalid)
	}
	switch f.cfg.Where.Check(fields) {
	case unsstream.Met:
		// The payload goes on unchanged, so a time-series event stays
		// time-series, and each output topic gets a part of one input topic,
		// in its order.
		return unsstream.Result{
			Messages: []unsstream.Message{{Topic: unsstream.TopicOf(location, f.cfg.Output), Payload: payload}},
			Outcome:  string(Kept),
		}
	case unsstream.NotMet:
		return unsstream.Result{Outcome: string(Dropped)}
	case unsstream.NoValue:
		return f.drop(umhTopic, NoValue)
	default: // unsstream.WrongType
		return f.drop(umhTopic, WrongType)
	}
}

// drop returns the result of an event the filter cannot check: an invalid
// one, or one without a value the condition compares. It comes with a
// warning the first time its topic has an event with that outcome: when
// every event goes that way, the source or the field name is wrong, and only
// the warning says so.
func (f *Filter) drop(umhTopic string, outcome Outcome) unsstream.Result {
	res := unsstream.Result{Outcome: string(outcome)}
	key := string(outcome) + " " + umhTopic
	if f.warned[key] {
		return res
	}
	f.warned[key] = true
	switch outcome {
	case Invalid:
		res.Warning = kindInvalid.Errorf("%s: the payload is no JSON object with timestamp_ms in milliseconds, so the filter drops it; it counts such messages as invalid and warns once per topic", umhTopic)
	case NoValue:
		res.Warning = kindNoValue.Errorf("%s: where %s: the field is missing or null, so the filter drops the message; it counts such messages as no_value and warns once per topic", umhTopic, f.cfg.Where)
	default: // WrongType
		res.Warning = kindWrongType.Errorf("%s: where %s: the field holds a value of a type the condition cannot compare, so the filter drops the message; it counts such messages as wrong_type and warns once per topic", umhTopic, f.cfg.Where)
	}
	return res
}

// validate checks the tag paths: unsstream.ParseWhere checks the condition.
func (c FilterConfig) validate() error {
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the filter reads its own messages")
	}
	return nil
}
