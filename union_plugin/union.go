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

// Package union_plugin provides the union input. It writes the time-series
// messages of one UNS tag, at a location and at every location below it, to
// one topic at that location. Each message becomes a relational record that
// names the location it came from.
//
// The union keeps no state. It runs in the unsstream input, which reads
// umh.messages from the offset its consumer group committed on.
package union_plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// UnionConfig names the streams the union combines and the tag it writes. A
// tag is given by its tag path, the part of the UNS topic after the location
// path, such as "_raw.temperature".
type UnionConfig struct {
	Location string // location path: the union reads Events here and at every location below, and writes Output here
	Events   string // tag path of the streams
	Output   string // tag path of the records, at Location
}

// The outcomes of the metric union_messages: what the union did with a
// message.
const (
	Ignored       = "ignored"        // not one of the union's streams
	Combined      = "combined"       // a time-series message, written to the output as a record with its location
	NotTimeSeries = "not_timeseries" // a relational message on one of the streams, skipped
	Invalid       = "invalid"        // no JSON object with timestamp_ms in milliseconds, skipped
)

// Union writes the time-series messages of its streams to one topic. It
// keeps no state: a message gives the same record whatever came before it.
type Union struct {
	cfg    UnionConfig
	prefix string // the location path of the union, followed by "."
	topic  string // the UNS topic of the records
}

var _ unsstream.Operator = (*Union)(nil)

// NewUnion returns the union of a valid config.
func NewUnion(cfg UnionConfig) *Union {
	return &Union{cfg: cfg, prefix: cfg.Location + ".", topic: unsstream.TopicOf(cfg.Location, cfg.Output)}
}

// record is the payload of the union: relational, so that the messages of
// several locations can share a topic. Its key is its location and its
// timestamp_ms. The fields keep this order.
type record struct {
	TimestampMs int64           `json:"timestamp_ms"`
	Location    string          `json:"location"`
	Value       json.RawMessage `json:"value"`
}

// Handle turns one message of umh.messages into a record for the union's
// topic, if it is a time-series message of one of the streams. It ignores
// the third argument, live: the union keeps no state to rebuild, and the
// input reads umh.messages only from where it emits.
func (u *Union) Handle(umhTopic string, payload []byte, _ bool) unsstream.Result {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok || tag != u.cfg.Events || !u.covers(location) {
		return unsstream.Result{Outcome: Ignored}
	}
	fields, ts, ok := unsstream.ParsePayload(payload)
	if !ok {
		return unsstream.Result{Outcome: Invalid}
	}
	// The streams share the time-series schema. A relational message does not
	// fit it.
	if !unsstream.IsTimeSeries(fields) {
		return unsstream.Result{Outcome: NotTimeSeries}
	}
	out, err := json.Marshal(record{TimestampMs: ts, Location: location, Value: fields["value"]})
	if err != nil {
		return unsstream.Result{Outcome: Invalid}
	}
	return unsstream.Result{Messages: []unsstream.Message{{Topic: u.topic, Payload: out}}, Outcome: Combined}
}

// covers reports whether a location path is the union's location or below
// it.
func (u *Union) covers(location string) bool {
	return location == u.cfg.Location || strings.HasPrefix(location, u.prefix)
}

// validate checks the location path and the tag paths.
func (c UnionConfig) validate() error {
	if strings.HasPrefix(c.Location, "umh.v1.") {
		return fmt.Errorf("location: %q starts like a UNS topic, give the location path without umh.v1., such as acme.cologne.packaging", c.Location)
	}
	if err := unsstream.ValidateLocation(c.Location); err != nil {
		return fmt.Errorf("location: %w", err)
	}
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the union reads its own records")
	}
	return nil
}
