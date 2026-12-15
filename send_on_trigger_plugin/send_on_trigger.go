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

// Package send_on_trigger_plugin provides the send_on_trigger input. For
// every message of one UNS tag, the trigger, it writes a snapshot back to the
// UNS: the value that each tag in a list of tag paths had at the trigger's
// timestamp_ms, at the same location.
//
// The input keeps no state of its own. It runs in the unsstream input, which
// reads umh.messages from the start on every start, so the snapshotter
// rebuilds the history of the tags from it: the UNS retention (7 days in
// umh-core) is its cache.
package send_on_trigger_plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// Config names the tags of the snapshots. A tag is given by its tag path, the
// part of the UNS topic after the location path, such as "_raw.pressure". The
// location path is the key: a trigger gets the values of its own location.
type Config struct {
	Trigger string   // tag path of the triggers: each message produces one snapshot
	Values  []string // the tags in a snapshot: each entry takes the tag with that path and every tag below it
	Output  string   // tag path of the snapshots, at the trigger's location
}

// The outcomes of a message: the label of the metric send_on_trigger_messages.
const (
	Ignored     = "ignored"      // the message is neither a trigger nor a tag in values
	Sent        = "sent"         // trigger sent, every entry of values had a value at its time
	Unmatched   = "unmatched"    // trigger sent, at least one entry of values had no value at its time
	Replayed    = "replayed"     // trigger before the resume point, sent before the restart
	Late        = "late"         // time-series message older than the last one of its topic, skipped
	Repeat      = "repeat"       // time-series message with the timestamp_ms of the last one of its topic, skipped
	Invalid     = "invalid"      // no JSON object with timestamp_ms in milliseconds, skipped
	Changed     = "changed"      // a value changed the history of its tag
	ChangedLate = "changed_late" // like changed, but at or before a trigger already handled at its location
	Unchanged   = "unchanged"    // a value that the history of its tag already had
)

// Snapshotter applies the messages of umh.messages one by one, in the order
// of the topic, and sends a snapshot for every trigger. It is not safe for
// concurrent use.
type Snapshotter struct {
	cfg         Config
	tags        map[string]map[string]*tagHistory // location -> tag path -> its values
	lastTrigger map[string]int64                  // location -> timestamp_ms of its newest trigger
}

var _ unsstream.Stateful = (*Snapshotter)(nil)

// tagHistory holds the values of one tag at one location.
type tagHistory struct {
	history unsstream.History
	last    int64 // timestamp_ms of the newest message, for the order in time of a time-series tag
}

// snapshot is the payload the Snapshotter writes for a trigger.
type snapshot struct {
	TimestampMs int64               `json:"timestamp_ms"` // the trigger's
	Trigger     json.RawMessage     `json:"trigger"`      // the trigger's value
	Values      map[string]*version `json:"values"`       // tag path -> its version; an entry of values without one -> null
}

// version is the value a tag had at a trigger's timestamp_ms, and the
// timestamp_ms at which that value started.
type version struct {
	TimestampMs int64           `json:"timestamp_ms"`
	Value       json.RawMessage `json:"value"`
}

// NewSnapshotter returns a Snapshotter with an empty history.
func NewSnapshotter(cfg Config) *Snapshotter {
	return &Snapshotter{
		cfg:         cfg,
		tags:        map[string]map[string]*tagHistory{},
		lastTrigger: map[string]int64{},
	}
}

// Handle applies one message of umh.messages: umhTopic is its Kafka key.
// live is false for messages before the resume point. Their triggers were
// sent before a restart, so Handle only updates the state with them.
func (s *Snapshotter) Handle(umhTopic string, payload []byte, live bool) unsstream.Result {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	switch {
	case !ok:
		return result(Ignored)
	case tag == s.cfg.Trigger:
		// The trigger is never a value, even below an entry of values.
		return s.trigger(location, payload, live)
	case s.entryOf(tag) != "":
		return s.value(umhTopic, location, tag, payload)
	}
	return result(Ignored)
}

// Stats describes the history of the tags in values.
func (s *Snapshotter) Stats() string {
	tags, changes := 0, 0
	for _, byTag := range s.tags {
		tags += len(byTag)
		for _, t := range byTag {
			changes += t.history.Len()
		}
	}
	return fmt.Sprintf("%d changes of %d tags at %d locations", changes, tags, len(s.tags))
}

// trigger sends the snapshot of a trigger at its location.
func (s *Snapshotter) trigger(location string, payload []byte, live bool) unsstream.Result {
	// Time-series data never goes back in time within a topic. A trigger
	// that does is a repeat or late, and gets no snapshot. A timestamp_ms is
	// never 0, so a location without a trigger yet skips nothing.
	fields, ts, ok := unsstream.ParsePayload(payload)
	last := s.lastTrigger[location]
	skip := ""
	switch {
	case !ok:
		skip = Invalid
	case unsstream.IsTimeSeries(fields) && ts == last:
		skip = Repeat
	case unsstream.IsTimeSeries(fields) && ts < last:
		skip = Late
	default:
		s.lastTrigger[location] = max(last, ts)
	}
	if !live {
		return result(Replayed)
	}
	if skip != "" {
		return result(skip)
	}
	return s.send(location, fields, ts)
}

// send returns the snapshot of a trigger at ts: for every tag in values, the
// value it had at ts at the location and the timestamp_ms at which that value
// started, by tag path. An entry of values that takes no tag with a value at
// ts is null, so a tag that is missing shows in every snapshot.
func (s *Snapshotter) send(location string, fields map[string]json.RawMessage, ts int64) unsstream.Result {
	trigger, err := unsstream.Value(fields)
	if err != nil {
		return result(Invalid)
	}
	values := map[string]*version{}
	found := map[string]bool{}
	for tag, t := range s.tags[location] {
		if value, from, ok := t.history.At(ts); ok {
			values[tag] = &version{TimestampMs: from, Value: value}
			found[s.entryOf(tag)] = true
		}
	}
	outcome := Sent
	for _, entry := range s.cfg.Values {
		if !found[entry] {
			values[entry] = nil
			outcome = Unmatched
		}
	}
	payload, err := json.Marshal(snapshot{TimestampMs: ts, Trigger: trigger, Values: values})
	if err != nil {
		return result(Invalid)
	}
	msg := unsstream.Message{Topic: unsstream.TopicOf(location, s.cfg.Output), Payload: payload}
	return unsstream.Result{Messages: []unsstream.Message{msg}, Outcome: outcome}
}

// value adds a message of a tag in values to the history of its location.
func (s *Snapshotter) value(umhTopic string, location string, tag string, payload []byte) unsstream.Result {
	fields, ts, ok := unsstream.ParsePayload(payload)
	if !ok {
		return result(Invalid)
	}
	timeSeries := unsstream.IsTimeSeries(fields)
	value, err := unsstream.Value(fields)
	if err != nil {
		return result(Invalid)
	}
	t := s.tagAt(location, tag)
	// A time-series value that goes back in time on its topic is a repeat or
	// late and is skipped. A relational value goes in its place by
	// timestamp_ms.
	if timeSeries {
		switch {
		case ts == t.last:
			return result(Repeat)
		case ts < t.last:
			return result(Late)
		}
		t.last = ts
	}
	if !t.history.Add(ts, value) {
		return result(Unchanged)
	}
	// A trigger at or after ts that was handled already got the value before
	// this change.
	if last := s.lastTrigger[location]; ts <= last {
		return unsstream.Result{
			Outcome: ChangedLate,
			Warning: kindLateChange.Errorf("a change on %s at timestamp_ms %d reached the UNS after triggers it applies to (the newest at timestamp_ms %d), and their snapshots kept the value before it",
				umhTopic, ts, last),
		}
	}
	return result(Changed)
}

// tagAt returns the history of a tag at a location, a new one for a tag
// without values yet.
func (s *Snapshotter) tagAt(location string, tag string) *tagHistory {
	byTag := s.tags[location]
	if byTag == nil {
		byTag = map[string]*tagHistory{}
		s.tags[location] = byTag
	}
	t := byTag[tag]
	if t == nil {
		t = &tagHistory{}
		byTag[tag] = t
	}
	return t
}

// entryOf returns the entry of values that takes a tag, or "" for a tag
// outside values. The entries do not overlap, so at most one takes a tag.
func (s *Snapshotter) entryOf(tag string) string {
	for _, entry := range s.cfg.Values {
		if under(tag, entry) {
			return entry
		}
	}
	return ""
}

// under reports whether the tag path tag is path or below it:
// _raw.axis.x.position is under _raw, _raw.axis and _raw.axis.x.position.
func under(tag string, path string) bool {
	return tag == path || strings.HasPrefix(tag, path+".")
}

func result(outcome string) unsstream.Result {
	return unsstream.Result{Outcome: outcome}
}

// validate checks the tag paths, and that the input never reads its own
// snapshots back.
func (c Config) validate() error {
	if err := unsstream.ValidateTag(c.Trigger); err != nil {
		return fmt.Errorf("trigger: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Trigger {
		return errors.New("output: must differ from trigger, or the input reads its own snapshots as triggers")
	}
	if len(c.Values) == 0 {
		return errors.New("values: name at least one tag path or data contract, such as _raw")
	}
	for i, entry := range c.Values {
		// An entry is a data contract, a virtual path or a tag path: the
		// start of a valid tag path.
		if unsstream.ValidateTag(entry+".tag") != nil {
			return fmt.Errorf("values: %q is not a tag path or a data contract, such as _raw.pressure or _raw", entry)
		}
		if entry == c.Trigger {
			return fmt.Errorf("values: %s is the trigger, which is never part of a snapshot", entry)
		}
		if under(c.Output, entry) {
			return fmt.Errorf("values: %s holds the output %s, so every snapshot would hold the one before it", entry, c.Output)
		}
		for _, other := range c.Values[:i] {
			if under(entry, other) || under(other, entry) {
				return fmt.Errorf("values: %s and %s overlap: name each tag once", other, entry)
			}
		}
	}
	return nil
}
