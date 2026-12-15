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

// Package expand_plugin provides the expand input. It writes every element
// of an array in a UNS message as a message of its own, to another tag at
// the same location: a batch with readings [1, 2, 3] becomes three messages.
//
// The expand keeps no state: what it writes for a message depends on that
// message alone. It runs in the unsstream input, which reads umh.messages
// from the offset its consumer group committed on.
package expand_plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// ExpandConfig names the tag the expand reads, the field that holds the
// array, and the tag it writes to. A tag is given by its tag path, the part
// of the UNS topic after the location path, such as "_raw.batch".
type ExpandConfig struct {
	Events string // tag path of the messages that hold the array
	Field  string // top-level key of the payload that holds the array, "value" for a time-series payload
	Output string // tag path of the elements, at the event's location
}

// The outcomes the expand counts in the metric expand_messages.
const (
	Ignored    = "ignored"     // the message is not of the events tag
	Expanded   = "expanded"    // one message emitted per element of the array
	Empty      = "empty"       // the array has no element, nothing emitted
	NoArray    = "no_array"    // the field is missing or holds no array, skipped
	IndexTaken = "index_taken" // the payload already has the field <field>_index, skipped
	Invalid    = "invalid"     // no JSON object with timestamp_ms in milliseconds, skipped
)

// Expander writes the elements of an array as messages of their own. It
// keeps no state, so it does not implement unsstream.Stateful: the input
// reads umh.messages from where it emits.
type Expander struct {
	cfg   ExpandConfig
	index string // the output field that holds the position of the element: <field>_index
}

// NewExpander returns an Expander.
func NewExpander(cfg ExpandConfig) *Expander {
	return &Expander{cfg: cfg, index: cfg.Field + "_index"}
}

// Handle expands one message of umh.messages: umhTopic is its Kafka key. For
// a message of the events tag, it returns one message per element of the
// array in the field, in the order of the array. Each one is the payload with
// the element in place of the array and the position of the element in
// <field>_index, so it is relational. live changes nothing: the input drops
// what Handle returns for a message before the resume point.
func (e *Expander) Handle(umhTopic string, payload []byte, _ bool) unsstream.Result {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok || tag != e.cfg.Events {
		return unsstream.Result{Outcome: Ignored}
	}
	fields, _, ok := unsstream.ParsePayload(payload)
	if !ok {
		return unsstream.Result{Outcome: Invalid}
	}
	raw, found := fields[e.cfg.Field]
	if !found {
		return unsstream.Result{Outcome: NoArray, Warning: kindNoArray.Errorf(
			"a message on %s has no field %q, so the expand skips it", umhTopic, e.cfg.Field)}
	}
	var elements []json.RawMessage
	if err := json.Unmarshal(raw, &elements); err != nil || elements == nil {
		return unsstream.Result{Outcome: NoArray, Warning: kindNoArray.Errorf(
			"the field %q of a message on %s holds %s, not an array, so the expand skips it", e.cfg.Field, umhTopic, jsonType(raw))}
	}
	if len(elements) == 0 {
		return unsstream.Result{Outcome: Empty}
	}
	if _, taken := fields[e.index]; taken {
		return unsstream.Result{Outcome: IndexTaken, Warning: kindIndexTaken.Errorf(
			"a message on %s already has the field %q, where the expand writes the position of each element, so the expand skips it", umhTopic, e.index)}
	}

	// Every message keeps the timestamp_ms and the other fields of the
	// payload, such as a batch ID that identifies it. <field>_index tells
	// apart the messages of one array, even when two elements are equal.
	outTopic := unsstream.TopicOf(location, e.cfg.Output)
	msgs := make([]unsstream.Message, 0, len(elements))
	for i, element := range elements {
		fields[e.cfg.Field] = element
		fields[e.index] = json.RawMessage(strconv.Itoa(i))
		out, err := json.Marshal(fields) // sorts the keys, so a message sent again gives the same bytes
		if err != nil {
			return unsstream.Result{Outcome: Invalid}
		}
		msgs = append(msgs, unsstream.Message{Topic: outTopic, Payload: out})
	}
	return unsstream.Result{Messages: msgs, Outcome: Expanded}
}

// jsonType names the type of a JSON value, for a warning.
func jsonType(value json.RawMessage) string {
	if len(value) == 0 {
		return "nothing"
	}
	switch value[0] {
	case '{':
		return "an object"
	case '"':
		return "a string"
	case 't', 'f':
		return "a boolean"
	case 'n':
		return "null"
	default:
		return "a number"
	}
}

// validate checks the tag paths and the field.
func (c ExpandConfig) validate() error {
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if c.Field == "" {
		return errors.New("field: name the top-level key of the payload that holds the array, such as readings, or value for a time-series payload")
	}
	if c.Field == "timestamp_ms" {
		return errors.New("field: timestamp_ms holds the time of the message, not an array")
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the expand reads its own messages")
	}
	return nil
}
