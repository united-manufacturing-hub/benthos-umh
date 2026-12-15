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
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// FilterConfig names the tag the filter reads, the condition, and the tag it
// writes. A tag is given by its tag path, the part of the UNS topic after the
// location path, such as "_raw.status".
type FilterConfig struct {
	Events string // tag path of the messages to filter, at every location
	Where  Where  // the condition a message must meet to be forwarded
	Output string // tag path the messages are forwarded to, at their location
}

// Where is a condition on one field of a payload. Set exactly one of Equals,
// NotEquals, OneOf, GreaterThan and LessThan. Values compare as JSON values
// of the same type: 2 is the number 2, never the string "2". A payload
// without the field, with null in it, or with a value of a type the
// comparison cannot use never meets the condition.
type Where struct {
	Field       string // a top-level key of the payload; "value" for time-series data
	Equals      any    // a string, a number or a bool
	NotEquals   any    // a string, a number or a bool
	OneOf       []any  // strings, numbers or bools
	GreaterThan any    // a number
	LessThan    any    // a number
}

// Outcome says what the filter did with a message.
type Outcome string

const (
	Ignored Outcome = "ignored"  // the message is not of the events tag
	Kept    Outcome = "kept"     // event meets the condition, forwarded to output
	Dropped Outcome = "dropped"  // event does not meet the condition
	NoField Outcome = "no_field" // event without the field, with null in it or a type the condition cannot compare, dropped
	Invalid Outcome = "invalid"  // no JSON object with timestamp_ms in milliseconds, dropped
)

var _ unsstream.Operator = (*Filter)(nil)

// Filter forwards the events that meet a condition. It is not safe for
// concurrent use.
type Filter struct {
	cfg    FilterConfig
	cond   condition
	warned map[string]bool // outcome and topic of each warning logged: for the log only, never for the output
}

// NewFilter returns a Filter for a config that validate accepted.
func NewFilter(cfg FilterConfig) *Filter {
	return &Filter{cfg: cfg, cond: newCondition(cfg.Where), warned: map[string]bool{}}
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
	if outcome := f.cond.check(fields[f.cond.field]); outcome != Kept {
		return f.drop(umhTopic, outcome)
	}
	// The payload goes on unchanged, so a time-series event stays
	// time-series, and each output topic gets a part of one input topic, in
	// its order.
	return unsstream.Result{
		Messages: []unsstream.Message{{Topic: unsstream.TopicOf(location, f.cfg.Output), Payload: payload}},
		Outcome:  string(Kept),
	}
}

// drop returns the result of an event the filter drops. An invalid event, or
// one without a value to compare, comes with a warning the first time its
// topic has one: when every event goes that way, the source or the field name
// is wrong, and only the warning says so.
func (f *Filter) drop(umhTopic string, outcome Outcome) unsstream.Result {
	res := unsstream.Result{Outcome: string(outcome)}
	key := string(outcome) + " " + umhTopic
	if outcome == Dropped || f.warned[key] {
		return res
	}
	f.warned[key] = true
	if outcome == Invalid {
		res.Warning = kindInvalid.Errorf("%s: the payload is no JSON object with timestamp_ms in milliseconds, so the filter drops it; it counts such messages as invalid and warns once per topic", umhTopic)
	} else {
		res.Warning = kindNoField.Errorf("%s: field %q is missing, null or of a type that %s cannot compare, so the filter drops the message; it counts such messages as no_field and warns once per topic", umhTopic, f.cond.field, f.cond.op)
	}
	return res
}

// validate checks the tag paths and the condition.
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
	return c.Where.validate()
}

// validate checks the field, that exactly one comparison is set, and the
// values it compares with.
func (w Where) validate() error {
	if w.Field == "" {
		return errors.New("where.field: name a top-level key of the payload, such as status, or value for time-series data")
	}
	op, values, ok := w.comparison()
	if !ok {
		return errors.New("where: set exactly one of equals, not_equals, one_of, greater_than and less_than")
	}
	if len(values) == 0 {
		return errors.New("where.one_of: name at least one value")
	}
	for _, v := range values {
		if !accepts(op, scalarOf(v)) {
			if ordered(op) {
				return fmt.Errorf("where.%s: %v is not a number", op, v)
			}
			return fmt.Errorf("where.%s: %v is not a string, a number or true/false", op, v)
		}
	}
	return nil
}

// ordered reports whether a comparison orders numbers.
func ordered(op string) bool {
	return op == "greater_than" || op == "less_than"
}

// accepts reports whether a comparison takes a value to compare with:
// greater_than and less_than a number, the others a string, a number or a
// bool.
func accepts(op string, s scalar) bool {
	if ordered(op) {
		return s.typ == numberType
	}
	return s.typ != noType
}

// comparison returns the name of the one comparison a Where sets, as in the
// config, and the values it compares with. It reports false unless exactly
// one is set.
func (w Where) comparison() (string, []any, bool) {
	var set []string
	var values []any
	add := func(name string, isSet bool, v ...any) {
		if isSet {
			set = append(set, name)
			values = v
		}
	}
	add("equals", w.Equals != nil, w.Equals)
	add("not_equals", w.NotEquals != nil, w.NotEquals)
	add("one_of", w.OneOf != nil, w.OneOf...)
	add("greater_than", w.GreaterThan != nil, w.GreaterThan)
	add("less_than", w.LessThan != nil, w.LessThan)
	if len(set) != 1 {
		return "", nil, false
	}
	return set[0], values, true
}

// condition is a Where ready to check events.
type condition struct {
	field string
	op    string   // the comparison, as named in the config, such as "equals"
	want  []scalar // the value to compare with, or the values of one_of
}

// newCondition prepares a Where. It leaves out a value that validate refuses,
// so such a value never matches.
func newCondition(w Where) condition {
	op, values, _ := w.comparison()
	c := condition{field: w.Field, op: op}
	for _, v := range values {
		if s := scalarOf(v); accepts(op, s) {
			c.want = append(c.want, s)
		}
	}
	return c
}

// check compares the value of the field in an event, raw JSON or nil if the
// event has no such field, with the condition. A value of no type never has
// the type of a wanted one.
func (c condition) check(raw json.RawMessage) Outcome {
	got := readScalar(raw)
	usable, met := false, false
	for _, want := range c.want {
		if got.typ != want.typ {
			continue
		}
		usable = true
		switch c.op {
		case "greater_than":
			met = got.num.Cmp(want.num) > 0
		case "less_than":
			met = got.num.Cmp(want.num) < 0
		case "not_equals":
			met = !got.equals(want)
		default: // equals and one_of
			met = met || got.equals(want)
		}
	}
	switch {
	case !usable:
		return NoField
	case met:
		return Kept
	default:
		return Dropped
	}
}

// jsonType is the type of a JSON value that a condition compares.
type jsonType int

const (
	noType     jsonType = iota // missing, null, an object or an array: never compared
	stringType                 // a string
	numberType                 // a number
	boolType                   // true or false
)

// scalar is a JSON string, number or bool.
type scalar struct {
	typ jsonType
	str string     // a string, or "true" or "false"
	num *big.Float // a number
}

// precision is the precision in bits of the numbers a condition compares.
// Integers of up to 77 digits compare exactly, where float64 would make
// 9007199254740993 equal 9007199254740992.
const precision = 256

// readScalar reads a JSON value. A missing value (nil), null, an object and an
// array have no type.
func readScalar(raw json.RawMessage) scalar {
	if len(raw) == 0 {
		return scalar{}
	}
	switch c := raw[0]; {
	case c == '"':
		var s string
		if json.Unmarshal(raw, &s) == nil {
			return scalar{typ: stringType, str: s}
		}
	case c == 't' || c == 'f':
		return scalar{typ: boolType, str: string(raw)}
	case c == '-' || '0' <= c && c <= '9':
		if n, _, err := big.ParseFloat(string(raw), 10, precision, big.ToNearestEven); err == nil {
			return scalar{typ: numberType, num: n}
		}
	}
	return scalar{}
}

// scalarOf converts a value of the config, as YAML gives it, to a scalar.
// Anything but a string, a finite number or a bool has no type.
func scalarOf(v any) scalar {
	raw, err := json.Marshal(v)
	if err != nil {
		return scalar{} // NaN or an infinity
	}
	return readScalar(raw)
}

// equals reports whether two scalars of the same type are equal.
func (s scalar) equals(o scalar) bool {
	if s.typ == numberType {
		return s.num.Cmp(o.num) == 0
	}
	return s.str == o.str
}
