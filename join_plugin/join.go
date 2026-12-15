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

// Package join_plugin provides the join input. It adds to every message of
// one UNS tag the value that other tags had at the message's timestamp_ms,
// at the same location, and writes the result back to the UNS.
//
// The join keeps no state of its own. It runs in the unsstream input, which
// reads umh.messages from the start on every start, so the join rebuilds the
// history of the other tags from it: the UNS retention (7 days in umh-core)
// is its cache.
package join_plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// JoinConfig names the tags the join combines. A tag is given by its tag
// path, the part of the UNS topic after the location path, such as
// "_raw.temperature". The location path is the join key.
type JoinConfig struct {
	Events string            // tag path of the events: each message produces one joined message
	With   map[string]string // output field -> tag path of the tag whose value is added
	Output string            // tag path of the joined messages, at the event's location
}

// Outcome says what the join did with a message.
type Outcome string

const (
	Ignored     Outcome = "ignored"      // the message is not part of the join
	Joined      Outcome = "joined"       // event joined, every field had a value at its time
	Unmatched   Outcome = "unmatched"    // event joined, at least one field had no value at its time
	Replayed    Outcome = "replayed"     // event before the resume point, handled before the restart
	Late        Outcome = "late"         // time-series message older than the last one of its topic, skipped
	Repeat      Outcome = "repeat"       // time-series message with the timestamp of the last one of its topic, skipped
	Invalid     Outcome = "invalid"      // no JSON object with timestamp_ms in milliseconds, skipped
	Changed     Outcome = "changed"      // a value of a joined tag changed the history
	ChangedLate Outcome = "changed_late" // like Changed, but at or before an event the join already handled there
	Unchanged   Outcome = "unchanged"    // a value of a joined tag that the history already had
)

// Message is a joined message for the UNS.
type Message = unsstream.Message

// Joiner applies the messages of umh.messages one by one, in the order of
// the topic. It is not safe for concurrent use.
type Joiner struct {
	cfg       JoinConfig
	fields    map[string]string                        // tag path -> output field
	history   map[string]map[string]*unsstream.History // location -> output field -> history
	lastEvent map[string]int64                         // location -> timestamp_ms of its newest event
	lastValue map[string]int64                         // UNS topic of a joined tag -> timestamp_ms of its newest time-series value
}

// NewJoiner returns a Joiner with an empty history.
func NewJoiner(cfg JoinConfig) *Joiner {
	fields := make(map[string]string, len(cfg.With))
	for field, tag := range cfg.With {
		fields[tag] = field
	}
	return &Joiner{
		cfg:       cfg,
		fields:    fields,
		history:   map[string]map[string]*unsstream.History{},
		lastEvent: map[string]int64{},
		lastValue: map[string]int64{},
	}
}

// Handle applies one message of umh.messages: umhTopic is its Kafka key.
// live is false for messages before the resume point. Their events were
// joined before a restart, so Handle only updates the state with them.
// Handle returns a message only for a live event.
func (j *Joiner) Handle(umhTopic string, payload []byte, live bool) (*Message, Outcome) {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok {
		return nil, Ignored
	}
	if field, joined := j.fields[tag]; joined {
		return nil, j.applyValue(umhTopic, location, field, payload)
	}
	if tag != j.cfg.Events {
		return nil, Ignored
	}

	// Time-series data never goes back in time within a topic. A message
	// that does is a repeat or late, and the join skips it.
	fields, ts, ok := unsstream.ParsePayload(payload)
	last, seen := j.lastEvent[location]
	var skip Outcome
	switch {
	case !ok:
		skip = Invalid
	case unsstream.IsTimeSeries(fields) && seen && ts == last:
		skip = Repeat
	case unsstream.IsTimeSeries(fields) && seen && ts < last:
		skip = Late
	default:
		j.lastEvent[location] = max(last, ts)
	}
	if !live {
		return nil, Replayed
	}
	if skip != "" {
		return nil, skip
	}
	return j.join(location, fields, ts)
}

// Stats returns the number of locations with a value of a joined tag, and
// the number of changes the history holds.
func (j *Joiner) Stats() (int, int) {
	changes := 0
	for _, byField := range j.history {
		for _, h := range byField {
			changes += h.Len()
		}
	}
	return len(j.history), changes
}

// join adds to the event, for every field, the value that was valid at the
// event's time at its location, and the timestamp_ms of that value, which
// says which version of the value the event got.
func (j *Joiner) join(location string, fields map[string]json.RawMessage, ts int64) (*Message, Outcome) {
	outcome := Joined
	for field := range j.cfg.With {
		value, valueTs := json.RawMessage("null"), json.RawMessage("null")
		if v, at, ok := j.history[location][field].At(ts); ok {
			value, valueTs = v, strconv.AppendInt(nil, at, 10)
		} else {
			outcome = Unmatched
		}
		fields[field] = value
		fields[field+"_timestamp_ms"] = valueTs
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return nil, Invalid
	}
	return &Message{Topic: "umh.v1." + location + "." + j.cfg.Output, Payload: payload}, outcome
}

// applyValue adds a message of a joined tag to the history of its location.
func (j *Joiner) applyValue(umhTopic string, location string, field string, payload []byte) Outcome {
	fields, ts, ok := unsstream.ParsePayload(payload)
	if !ok {
		return Invalid
	}
	timeSeries := unsstream.IsTimeSeries(fields) // before Value, which changes fields
	value, err := unsstream.Value(fields)
	if err != nil {
		return Invalid
	}
	// Time-series data never goes back in time within a topic. A value that
	// does is a repeat or late, and the join skips it. A timestamp_ms is
	// never 0, so the first value of a topic is never skipped. A relational
	// value that arrives late is a correction, and goes in its place by
	// timestamp_ms.
	if timeSeries {
		last := j.lastValue[umhTopic]
		switch {
		case ts == last:
			return Repeat
		case ts < last:
			return Late
		}
		j.lastValue[umhTopic] = ts
	}
	byField := j.history[location]
	if byField == nil {
		byField = map[string]*unsstream.History{}
		j.history[location] = byField
	}
	h := byField[field]
	if h == nil {
		h = &unsstream.History{}
		byField[field] = h
	}
	if !h.Add(ts, value) {
		return Unchanged
	}
	// An event at or after ts that the join already handled got the value
	// before this change.
	if last, seen := j.lastEvent[location]; seen && ts <= last {
		return ChangedLate
	}
	return Changed
}

// validate checks the tag paths and the output fields.
func (c JoinConfig) validate() error {
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the join reads its own messages")
	}
	if len(c.With) == 0 {
		return errors.New("with: name at least one tag, such as order_number: _raw.order_number")
	}
	used := map[string]string{c.Events: "events", c.Output: "output"}
	for field, tag := range c.With {
		if field == "" || field == "timestamp_ms" || field == "value" || strings.HasSuffix(field, "_timestamp_ms") {
			return fmt.Errorf("with: %q cannot be an output field: timestamp_ms, value and *_timestamp_ms are taken", field)
		}
		if err := unsstream.ValidateTag(tag); err != nil {
			return fmt.Errorf("with.%s: %w", field, err)
		}
		if other, ok := used[tag]; ok {
			return fmt.Errorf("with.%s: %s is already used by %s", field, tag, other)
		}
		used[tag] = "with." + field
	}
	return nil
}
