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

// Package map_plugin provides the map input. It reads every message of one
// UNS tag, removes, renames, casts and adds fields of its payload, and writes
// the result to another tag at the same location, with the same timestamp_ms.
//
// A map that writes relational data keeps no state. A map that writes
// time-series data keeps, per location, the timestamp_ms of the last message
// it wrote, so that its output never goes back in time. It runs in the
// unsstream input, which then reads umh.messages from the start on every
// start, so the map rebuilds that state from it.
package map_plugin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// Format is the payload format of the messages a map writes.
type Format string

const (
	TimeSeries Format = "time-series" // exactly timestamp_ms and value
	Relational Format = "relational"  // any other JSON object with timestamp_ms
)

// castTypes are the data types cast converts to.
var castTypes = []string{"string", "int", "float", "bool"}

// MapConfig says which tag a map reads, which tag it writes and how it
// changes each payload. A field is a top-level key of the payload. The steps
// run in this order: Remove, Rename, Cast, Add. Each step sees the payload as
// the steps before left it.
type MapConfig struct {
	Events       string                     // tag path read, at every location
	Output       string                     // tag path written, at the location of the message read
	OutputFormat Format                     // payload format of every message written
	Remove       []string                   // fields taken out
	Rename       map[string]string          // field -> its new name
	Cast         map[string]string          // field, by its name after Rename -> string, int, float or bool
	Add          map[string]json.RawMessage // field -> its constant value
}

// Outcome says what the map did with a message.
type Outcome string

const (
	Ignored      Outcome = "ignored"       // not a message of the events tag
	Mapped       Outcome = "mapped"        // mapped and written to the output tag
	Replayed     Outcome = "replayed"      // before the resume point, handled before the restart
	Invalid      Outcome = "invalid"       // no JSON object with timestamp_ms in milliseconds, skipped
	MissingField Outcome = "missing_field" // a field that rename or cast names is missing, skipped
	CastFailed   Outcome = "cast_failed"   // a value that cast cannot convert without changing it, skipped
	Conflict     Outcome = "conflict"      // rename or add would replace a field the payload has, skipped
	WrongFormat  Outcome = "wrong_format"  // the result is not of the output format, skipped
	Late         Outcome = "late"          // time-series output: older than the last message written there, skipped
	Repeat       Outcome = "repeat"        // time-series output: the timestamp_ms of the last message written there, skipped
)

// Message is a mapped message for the UNS.
type Message = unsstream.Message

// Mapper maps the messages of umh.messages one by one, in the order of the
// topic. It is not safe for concurrent use.
type Mapper struct {
	cfg     MapConfig
	removed map[string]bool
	// The fields of Rename, Cast and Add, sorted: a message with several
	// problems always gets the same outcome.
	renames, casts, adds []string
	// last holds, for a time-series output, the timestamp_ms of the last
	// message written per location. It is nil for a relational output.
	last map[string]int64
}

// NewMapper returns a Mapper for a valid config.
func NewMapper(cfg MapConfig) *Mapper {
	m := &Mapper{
		cfg:     cfg,
		removed: map[string]bool{},
		renames: slices.Sorted(maps.Keys(cfg.Rename)),
		casts:   slices.Sorted(maps.Keys(cfg.Cast)),
		adds:    slices.Sorted(maps.Keys(cfg.Add)),
	}
	for _, field := range cfg.Remove {
		m.removed[field] = true
	}
	if cfg.OutputFormat == TimeSeries {
		m.last = map[string]int64{}
	}
	return m
}

// Handle maps one message of umh.messages: umhTopic is its Kafka key. live
// is false for messages before the resume point, which the map handled
// before a restart: Handle then only updates the state. For a message that
// it skips because it does not fit the config, Handle also returns why.
func (m *Mapper) Handle(umhTopic string, payload []byte, live bool) (*Message, Outcome, error) {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok || tag != m.cfg.Events {
		return nil, Ignored, nil
	}
	msg, outcome, reason := m.mapMessage(location, payload)
	if !live {
		return nil, Replayed, nil
	}
	return msg, outcome, reason
}

// Locations returns the number of locations a time-series output has
// written to.
func (m *Mapper) Locations() int {
	return len(m.last)
}

// mapMessage maps a message of the events tag at location.
func (m *Mapper) mapMessage(location string, payload []byte) (*Message, Outcome, error) {
	fields, ts, ok := unsstream.ParsePayload(payload)
	if !ok {
		return nil, Invalid, nil
	}
	// Time-series data never goes back in time within a topic. An output
	// topic gets the messages of one input topic in their order, but a
	// relational input may hold records that arrive late. m.last is nil for a
	// relational output, which may go back in time.
	if last, seen := m.last[location]; seen && ts <= last {
		if ts == last {
			return nil, Repeat, nil
		}
		return nil, Late, nil
	}
	out, outcome, err := m.apply(fields)
	if err != nil {
		return nil, outcome, err
	}
	if unsstream.IsTimeSeries(out) != (m.cfg.OutputFormat == TimeSeries) {
		names := strings.Join(slices.Sorted(maps.Keys(out)), ", ")
		return nil, WrongFormat, kindWrongFormat.Errorf("the result has the fields %s, which is not %s data", shown(names), m.cfg.OutputFormat)
	}
	mapped, err := json.Marshal(out)
	if err != nil {
		return nil, Invalid, nil // cannot happen: every value is valid JSON
	}
	if m.last != nil {
		m.last[location] = ts
	}
	return &Message{Topic: unsstream.TopicOf(location, m.cfg.Output), Payload: mapped}, Mapped, nil
}

// apply runs the steps on the fields of a payload. It returns the fields of
// the result, or the outcome of a message it skips and why.
func (m *Mapper) apply(fields map[string]json.RawMessage) (map[string]json.RawMessage, Outcome, error) {
	out := make(map[string]json.RawMessage, len(fields)+len(m.adds))
	for field, value := range fields {
		if _, renamed := m.cfg.Rename[field]; !renamed && !m.removed[field] {
			out[field] = value
		}
	}
	// Every field gets its new name at once, so two fields can swap names.
	for _, from := range m.renames {
		to := m.cfg.Rename[from]
		value, ok := fields[from]
		if !ok {
			return nil, MissingField, kindMissingField.Errorf("rename: the payload has no field %s", from)
		}
		if _, taken := out[to]; taken {
			return nil, Conflict, kindConflict.Errorf("rename: %s would replace the field %s the payload has; list %s in remove to replace it", from, to, to)
		}
		out[to] = value
	}
	for _, field := range m.casts {
		value, ok := out[field]
		if !ok {
			return nil, MissingField, kindMissingField.Errorf("cast: the payload has no field %s", field)
		}
		cast, err := convert(value, m.cfg.Cast[field])
		if err != nil {
			return nil, CastFailed, kindCastFailed.Errorf("cast %s to %s: %w", field, m.cfg.Cast[field], err)
		}
		out[field] = cast
	}
	for _, field := range m.adds {
		if _, taken := out[field]; taken {
			return nil, Conflict, kindConflict.Errorf("add: the payload has the field %s already; list it in remove to replace it", field)
		}
		out[field] = m.cfg.Add[field]
	}
	return out, Mapped, nil
}

// convert returns a JSON value as the data type to. null stays null. A bool
// is 1 or 0 as a number. A text is read as the value it holds, without the
// spaces around it. convert fails for a value it cannot convert without
// changing it, such as "n/a" to float, 21.5 to int or 2 to bool, and for an
// object or a list.
func convert(raw json.RawMessage, to string) (json.RawMessage, error) {
	var v any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	switch v := v.(type) {
	case nil:
		return raw, nil
	case bool:
		return boolAs(v, to), nil
	case json.Number:
		if to == "string" {
			return json.Marshal(v.String())
		}
		return numberAs(v.String(), raw, to)
	case string:
		if to == "string" {
			return raw, nil
		}
		if b, ok := parseBool(v); ok {
			return boolAs(b, to), nil
		}
		return numberAs(strings.TrimSpace(v), raw, to)
	}
	return nil, fmt.Errorf("%s is an object or a list", shown(string(raw)))
}

// numberAs returns the number that text holds as int, float or bool. raw is
// the value text comes from, for the error.
func numberAs(text string, raw json.RawMessage, to string) (json.RawMessage, error) {
	f, err := strconv.ParseFloat(text, 64)
	isNumber := err == nil && !math.IsInf(f, 0) && !math.IsNaN(f)
	switch {
	case to == "bool" && isNumber && (f == 0 || f == 1):
		return boolAs(f == 1, to), nil
	case to == "bool":
		return nil, fmt.Errorf("%s is not true, false, 1 or 0", shown(string(raw)))
	case !isNumber:
		return nil, fmt.Errorf("%s is not a number", shown(string(raw)))
	case to == "float":
		return json.Marshal(f)
	}
	if i, intErr := strconv.ParseInt(text, 10, 64); intErr == nil {
		return json.RawMessage(strconv.FormatInt(i, 10)), nil
	}
	// Every whole number below 2^53 has an exact float64.
	if f != math.Trunc(f) || math.Abs(f) >= 1<<53 {
		return nil, fmt.Errorf("%s is not a whole number in the range of int", shown(string(raw)))
	}
	return json.RawMessage(strconv.FormatInt(int64(f), 10)), nil
}

// boolAs returns a bool as the data type to.
func boolAs(b bool, to string) json.RawMessage {
	switch {
	case to == "string":
		return json.RawMessage(`"` + strconv.FormatBool(b) + `"`)
	case to == "bool":
		return json.RawMessage(strconv.FormatBool(b))
	case b:
		return json.RawMessage("1")
	}
	return json.RawMessage("0")
}

// parseBool reads true or false, in any case and with spaces around it.
func parseBool(s string) (bool, bool) {
	s = strings.TrimSpace(s)
	if strings.EqualFold(s, "true") {
		return true, true
	}
	return false, strings.EqualFold(s, "false")
}

// shown returns a value for a warning, cut to 64 bytes.
func shown(s string) string {
	if len(s) > 64 {
		return s[:61] + "..."
	}
	return s
}

// validate checks the tag paths, and that the steps fit together and with
// the output format.
func (c MapConfig) validate() error {
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the map reads its own messages")
	}
	if c.OutputFormat != TimeSeries && c.OutputFormat != Relational {
		return fmt.Errorf("output_format: %q must be time-series or relational", c.OutputFormat)
	}
	if len(c.Remove)+len(c.Rename)+len(c.Cast)+len(c.Add) == 0 {
		return errors.New("remove, rename, cast, add: name at least one field")
	}

	removed := map[string]bool{}
	for _, field := range c.Remove {
		if err := checkField("remove", field); err != nil {
			return err
		}
		removed[field] = true
	}
	renamedTo := map[string]string{} // new name -> field
	for _, from := range slices.Sorted(maps.Keys(c.Rename)) {
		to := c.Rename[from]
		if err := checkField("rename", from); err != nil {
			return err
		}
		if err := checkField("rename."+from, to); err != nil {
			return err
		}
		other, taken := renamedTo[to]
		switch {
		case from == to:
			return fmt.Errorf("rename.%s: the new name is the old one", from)
		case removed[from]:
			return fmt.Errorf("rename.%s: remove takes %s out before rename", from, from)
		case taken:
			return fmt.Errorf("rename.%s: %s gets the name %s already", from, other, to)
		}
		renamedTo[to] = from
	}
	// gone reports whether remove or rename takes a field out of the payload
	// for good.
	gone := func(field string) bool {
		_, renamed := c.Rename[field]
		_, created := renamedTo[field]
		return (removed[field] || renamed) && !created
	}

	for _, field := range slices.Sorted(maps.Keys(c.Cast)) {
		if err := checkField("cast", field); err != nil {
			return err
		}
		if !slices.Contains(castTypes, c.Cast[field]) {
			return fmt.Errorf("cast.%s: %q is not one of %s", field, c.Cast[field], strings.Join(castTypes, ", "))
		}
		if gone(field) {
			return fmt.Errorf("cast.%s: remove or rename takes %s out before cast; cast a renamed field by its new name", field, field)
		}
	}
	for _, field := range slices.Sorted(maps.Keys(c.Add)) {
		if err := checkField("add", field); err != nil {
			return err
		}
		if from, ok := renamedTo[field]; ok {
			return fmt.Errorf("add.%s: rename gives %s this name already", field, from)
		}
		if _, ok := c.Cast[field]; ok {
			return fmt.Errorf("add.%s: cast names %s too; write the value in the type it needs", field, field)
		}
	}

	if c.OutputFormat == TimeSeries {
		// A time-series payload holds only timestamp_ms and value.
		written := map[string][]string{
			"rename": slices.Sorted(maps.Keys(renamedTo)),
			"cast":   slices.Sorted(maps.Keys(c.Cast)),
			"add":    slices.Sorted(maps.Keys(c.Add)),
		}
		for _, step := range []string{"rename", "cast", "add"} {
			for _, field := range written[step] {
				if field != "value" {
					return fmt.Errorf("%s: writes the field %s, but a time-series payload holds only timestamp_ms and value", step, field)
				}
			}
		}
		if _, added := c.Add["value"]; gone("value") && !added {
			return errors.New("output_format: a time-series payload needs value, but remove or rename takes it out")
		}
	}
	return nil
}

// checkField checks a field name that a step names.
func checkField(step string, field string) error {
	switch field {
	case "":
		return fmt.Errorf("%s: a field name must not be empty", step)
	case "timestamp_ms":
		return fmt.Errorf("%s: timestamp_ms is the event time, which a map cannot remove, rename, cast or add", step)
	}
	return nil
}
