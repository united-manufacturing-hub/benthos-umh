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
// The join keeps no state of its own. It reads umh.messages from the start
// on every start and rebuilds the history of the other tags from it, so the
// UNS retention (7 days in umh-core) is its cache.
package join_plugin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/topic"
)

// minTimestampMs is the smallest timestamp_ms the join accepts (1973-03-03).
// A smaller value is 0 or a time in seconds.
const minTimestampMs = 100_000_000_000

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
	Late        Outcome = "late"         // time-series event older than the last one of its topic, skipped
	Repeat      Outcome = "repeat"       // time-series event with the timestamp of the last one, skipped
	Invalid     Outcome = "invalid"      // no JSON object with timestamp_ms in milliseconds, skipped
	Changed     Outcome = "changed"      // a value of a joined tag changed the history
	ChangedLate Outcome = "changed_late" // like Changed, but at or before an event the join already handled there
	Unchanged   Outcome = "unchanged"    // a value of a joined tag that the history already had
)

// Message is a joined message for the UNS.
type Message struct {
	Topic   string
	Payload []byte
}

// Joiner applies the messages of umh.messages one by one, in the order of
// the topic. It is not safe for concurrent use.
type Joiner struct {
	cfg       JoinConfig
	fields    map[string]string                 // tag path -> output field
	history   map[string]map[string]*tagHistory // location -> output field -> history
	lastEvent map[string]int64                  // location -> timestamp_ms of its newest event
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
		history:   map[string]map[string]*tagHistory{},
		lastEvent: map[string]int64{},
	}
}

// Handle applies one message of umh.messages: umhTopic is its Kafka key.
// live is false for messages before the resume point. Their events were
// joined before a restart, so Handle only updates the state with them.
// Handle returns a message only for a live event.
func (j *Joiner) Handle(umhTopic string, payload []byte, live bool) (*Message, Outcome) {
	location, tag, ok := splitTopic(umhTopic)
	if !ok {
		return nil, Ignored
	}
	if field, joined := j.fields[tag]; joined {
		return nil, j.applyValue(location, field, payload)
	}
	if tag != j.cfg.Events {
		return nil, Ignored
	}

	// Time-series data never goes back in time within a topic. A message
	// that does is a repeat or late, and the join skips it.
	fields, ts, ok := parsePayload(payload)
	last, seen := j.lastEvent[location]
	var skip Outcome
	switch {
	case !ok:
		skip = Invalid
	case isTimeSeries(fields) && seen && ts == last:
		skip = Repeat
	case isTimeSeries(fields) && seen && ts < last:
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
			changes += len(h.changes)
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
		if c, ok := j.history[location][field].at(ts); ok {
			value, valueTs = c.value, strconv.AppendInt(nil, c.ts, 10)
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
func (j *Joiner) applyValue(location string, field string, payload []byte) Outcome {
	fields, ts, ok := parsePayload(payload)
	if !ok {
		return Invalid
	}
	value, err := lookupValue(fields)
	if err != nil {
		return Invalid
	}
	byField := j.history[location]
	if byField == nil {
		byField = map[string]*tagHistory{}
		j.history[location] = byField
	}
	h := byField[field]
	if h == nil {
		h = &tagHistory{}
		byField[field] = h
	}
	if !h.add(ts, value) {
		return Unchanged
	}
	// An event at or after ts that the join already handled got the value
	// before this change.
	if last, seen := j.lastEvent[location]; seen && ts <= last {
		return ChangedLate
	}
	return Changed
}

// tagHistory holds the values of one tag at one location, sorted by
// timestamp_ms. A value holds from its timestamp until the next change.
type tagHistory struct {
	changes []change
}

type change struct {
	ts    int64
	value json.RawMessage
}

// at returns the value that was valid at ts: the last change at or before ts.
func (h *tagHistory) at(ts int64) (change, bool) {
	if h == nil {
		return change{}, false
	}
	i := sort.Search(len(h.changes), func(i int) bool { return h.changes[i].ts > ts })
	if i == 0 {
		return change{}, false
	}
	return h.changes[i-1], true
}

// add records that the tag has value from ts on, and reports whether that
// changed the history. A message that arrives late is put in its place by
// timestamp_ms. The history keeps only changes: a message that repeats the
// value valid at its time adds nothing. Of two messages with the same
// timestamp_ms, the first one counts.
func (h *tagHistory) add(ts int64, value json.RawMessage) bool {
	i := sort.Search(len(h.changes), func(i int) bool { return h.changes[i].ts > ts })
	if i > 0 && (h.changes[i-1].ts == ts || bytes.Equal(h.changes[i-1].value, value)) {
		return false
	}
	h.changes = slices.Insert(h.changes, i, change{ts: ts, value: value})
	if i+1 < len(h.changes) && bytes.Equal(h.changes[i+1].value, value) {
		h.changes = slices.Delete(h.changes, i+1, i+2)
	}
	return true
}

// splitTopic splits a UNS topic into its location path and its tag path,
// which starts at the first level that starts with "_" (the data contract):
// umh.v1.acme.cologne.filler-1._raw.temperature is acme.cologne.filler-1
// and _raw.temperature. It reports false for a key that is no UNS topic.
func splitTopic(umhTopic string) (string, string, bool) {
	rest, ok := strings.CutPrefix(umhTopic, "umh.v1.")
	if !ok {
		return "", "", false
	}
	i := strings.Index(rest, "._")
	if i <= 0 {
		return "", "", false
	}
	return rest[:i], rest[i+1:], true
}

// parsePayload reads a UNS payload: a JSON object with timestamp_ms, the
// event time as an integer in milliseconds since 1970.
func parsePayload(payload []byte) (map[string]json.RawMessage, int64, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return nil, 0, false
	}
	ts, err := strconv.ParseInt(string(fields["timestamp_ms"]), 10, 64)
	if err != nil || ts < minTimestampMs {
		return nil, 0, false
	}
	return fields, ts, true
}

// isTimeSeries reports whether a parsed payload is time-series data: only
// timestamp_ms and value. Anything else is relational data.
func isTimeSeries(fields map[string]json.RawMessage) bool {
	_, ok := fields["value"]
	return ok && len(fields) == 2
}

// lookupValue returns what a message of a joined tag adds to an event: the
// value of a time-series payload, or a relational payload without its
// timestamp_ms.
func lookupValue(fields map[string]json.RawMessage) (json.RawMessage, error) {
	if isTimeSeries(fields) {
		var buf bytes.Buffer
		if err := json.Compact(&buf, fields["value"]); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	delete(fields, "timestamp_ms")
	return json.Marshal(fields)
}

// validate checks the tag paths and the output fields.
func (c JoinConfig) validate() error {
	if err := validateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := validateTag(c.Output); err != nil {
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
		if err := validateTag(tag); err != nil {
			return fmt.Errorf("with.%s: %w", field, err)
		}
		if other, ok := used[tag]; ok {
			return fmt.Errorf("with.%s: %s is already used by %s", field, tag, other)
		}
		used[tag] = "with." + field
	}
	return nil
}

// validateTag checks a tag path, such as _raw.temperature.
func validateTag(tag string) error {
	if !strings.HasPrefix(tag, "_") {
		return fmt.Errorf("%q must start with a data contract, such as _raw.temperature", tag)
	}
	if _, err := topic.NewUnsTopic("umh.v1.location." + tag); err != nil {
		return fmt.Errorf("%q is not a valid tag path: %w", tag, err)
	}
	return nil
}
