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

package unsstream

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/topic"
)

// MinTimestampMs is the smallest timestamp_ms an operator accepts:
// 1973-03-03 in milliseconds. A smaller value is 0 or a time in seconds.
const MinTimestampMs = 100_000_000_000

// Message is a message for the UNS.
type Message struct {
	Topic   string // its UNS topic, such as umh.v1.acme.cologne._raw.temperature
	Payload []byte
}

// SplitTopic splits a UNS topic into its location path and its tag path,
// which starts at the first level that starts with "_" (the data contract):
// umh.v1.acme.cologne.filler-1._raw.temperature is acme.cologne.filler-1
// and _raw.temperature. It reports false for a key that is no UNS topic.
func SplitTopic(umhTopic string) (string, string, bool) {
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

// TopicOf returns the UNS topic of a tag path at a location path.
func TopicOf(location string, tag string) string {
	return "umh.v1." + location + "." + tag
}

// ParsePayload reads a UNS payload: a JSON object with timestamp_ms, the
// event time as an integer in milliseconds since 1970. It reports false for
// anything else, a timestamp_ms of 0 or in seconds included.
func ParsePayload(payload []byte) (map[string]json.RawMessage, int64, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return nil, 0, false
	}
	ts, err := strconv.ParseInt(string(fields["timestamp_ms"]), 10, 64)
	if err != nil || ts < MinTimestampMs {
		return nil, 0, false
	}
	return fields, ts, true
}

// IsTimeSeries reports whether a parsed payload is time-series data: only
// timestamp_ms and value. Anything else is relational data. A time-series
// payload and a relational payload never share a topic.
func IsTimeSeries(fields map[string]json.RawMessage) bool {
	_, ok := fields["value"]
	return ok && len(fields) == 2
}

// Value returns the value a parsed payload holds: the value of a
// time-series payload, or a relational payload without its timestamp_ms, as
// one JSON object. It changes fields.
func Value(fields map[string]json.RawMessage) (json.RawMessage, error) {
	if IsTimeSeries(fields) {
		var buf bytes.Buffer
		if err := json.Compact(&buf, fields["value"]); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}
	delete(fields, "timestamp_ms")
	return json.Marshal(fields)
}

// ValidateTag checks a tag path, the part of a UNS topic after the location
// path, such as _raw.temperature. It starts with the data contract.
func ValidateTag(tag string) error {
	if !strings.HasPrefix(tag, "_") {
		return fmt.Errorf("%q must start with a data contract, such as _raw.temperature", tag)
	}
	if _, err := topic.NewUnsTopic("umh.v1.location." + tag); err != nil {
		return fmt.Errorf("%q is not a valid tag path: %w", tag, err)
	}
	return nil
}

// ValidateLocation checks a location path, such as acme.cologne.filler-1.
func ValidateLocation(location string) error {
	if location == "" || strings.HasPrefix(location, "_") || strings.Contains(location, "._") {
		return fmt.Errorf("%q is not a location path, such as acme.cologne.filler-1", location)
	}
	if _, err := topic.NewUnsTopic("umh.v1." + location + "._raw.tag"); err != nil {
		return fmt.Errorf("%q is not a valid location path: %w", location, err)
	}
	return nil
}
