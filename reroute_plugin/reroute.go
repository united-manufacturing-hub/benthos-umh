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

// Package reroute_plugin provides the reroute input. It writes each event of
// one UNS topic, unchanged, to another location: the location of the first
// route whose condition the event meets, such as "line equals 2".
//
// The reroute keeps no state: what it writes for an event depends only on
// the event. It runs in the unsstream input, which reads umh.messages from
// the offset its consumer group committed on.
package reroute_plugin

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// Config names the events the reroute reads and the routes it writes them
// to. The events are the messages of one UNS topic: the tag path Events at
// the location path From.
type Config struct {
	From   string  // location path of the events, such as acme.cologne.mes
	Events string  // tag path of the events, such as _raw.part_event
	Routes []Route // an event goes to the first route whose condition it meets
}

// Route writes the events that meet Where to the location To, under the tag
// path they have.
type Route struct {
	Where Where
	To    string // location path, such as acme.cologne.packaging.line-2
}

// Where is a condition on one top-level field of the payload, such as "line
// equals 2".
type Where struct {
	Field string // a top-level key of the payload; "value" for time-series
	Op    string // the comparison: Equals, NotEquals, OneOf, GreaterThan or LessThan
	Value any    // what the field is compared with, as YAML gives it: a list for OneOf
}

// The comparisons of a condition. A field compares only with a value of its
// JSON type: equals 2 matches the number 2, not the string "2".
const (
	Equals      = "equals"       // the field holds the value
	NotEquals   = "not_equals"   // the field holds another value of the same type
	OneOf       = "one_of"       // the field holds one of the values of a list
	GreaterThan = "greater_than" // the field holds a greater number
	LessThan    = "less_than"    // the field holds a smaller number
)

// ops lists the comparisons in the order the config documents them.
var ops = []string{Equals, NotEquals, OneOf, GreaterThan, LessThan}

// The outcomes the reroute counts in reroute_messages.
const (
	Ignored      = "ignored"       // not an event: another topic of the UNS, the reroute's own output included
	Rerouted     = "rerouted"      // the event met a route and was written to its location
	Unmatched    = "unmatched"     // the event met no route, and every route could compare it
	FieldMissing = "field_missing" // the event met no route: it lacks the field of a route
	WrongType    = "wrong_type"    // the event met no route: a route's field holds a JSON type its comparison cannot use
	Invalid      = "invalid"       // no JSON object with timestamp_ms in milliseconds, skipped
)

// Rerouter writes each event to the location of the first route whose
// condition it meets. It implements unsstream.Operator. It keeps no state, so
// an event always gives the same output.
type Rerouter struct {
	events string // the UNS topic of the events
	routes []route
}

var _ unsstream.Operator = (*Rerouter)(nil)

// route is a Route ready to test events.
type route struct {
	topic string // the UNS topic of the events that meet the condition
	cond  condition
}

// condition is a Where with its values as JSON values: nil, bool, string,
// json.Number, []any or map[string]any.
type condition struct {
	field  string
	op     string
	values []any       // Equals, NotEquals and OneOf: the values to compare with
	limit  json.Number // GreaterThan and LessThan
}

// NewRerouter returns the Rerouter of a config, or the first problem of the
// config.
func NewRerouter(cfg Config) (*Rerouter, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	r := &Rerouter{events: unsstream.TopicOf(cfg.From, cfg.Events)}
	for _, rt := range cfg.Routes {
		cond, err := rt.Where.compile()
		if err != nil {
			return nil, err
		}
		r.routes = append(r.routes, route{topic: unsstream.TopicOf(rt.To, cfg.Events), cond: cond})
	}
	return r, nil
}

// Handle writes an event to the location of the first route it meets, with
// its payload unchanged, and ignores every other message of umh.messages.
// The reroute keeps no state, so live changes nothing: the input reads
// umh.messages from where it emits.
func (r *Rerouter) Handle(umhTopic string, payload []byte, _ bool) unsstream.Result {
	if umhTopic != r.events {
		return unsstream.Result{Outcome: Ignored}
	}
	fields, _, ok := unsstream.ParsePayload(payload)
	if !ok {
		return unsstream.Result{Outcome: Invalid}
	}
	outcome := Unmatched
	for _, rt := range r.routes {
		got := rt.cond.test(fields)
		if got == Rerouted {
			// One message per event, with the event's payload and so its
			// timestamp_ms, in the order of the one topic the reroute reads.
			msg := unsstream.Message{Topic: rt.topic, Payload: payload}
			return unsstream.Result{Messages: []unsstream.Message{msg}, Outcome: Rerouted}
		}
		// The first route that cannot compare the event says why.
		if outcome == Unmatched {
			outcome = got
		}
	}
	return unsstream.Result{Outcome: outcome}
}

// test returns Rerouted if the payload meets the condition, Unmatched if it
// does not, and FieldMissing or WrongType if the condition cannot compare
// the field.
func (c condition) test(fields map[string]json.RawMessage) string {
	raw, found := fields[c.field]
	if !found {
		return FieldMissing
	}
	got, err := decode(raw)
	if err != nil {
		return WrongType
	}
	met := false
	switch c.op {
	case GreaterThan, LessThan:
		n, isNumber := got.(json.Number)
		order, valid := compareNumbers(n, c.limit)
		if !isNumber || !valid {
			return WrongType
		}
		met = (c.op == GreaterThan && order > 0) || (c.op == LessThan && order < 0)
	default: // Equals, NotEquals and OneOf
		sameType := false
		for _, want := range c.values {
			sameType = sameType || jsonType(got) == jsonType(want)
			met = met || equal(got, want)
		}
		if !sameType {
			return WrongType
		}
		met = met != (c.op == NotEquals)
	}
	if met {
		return Rerouted
	}
	return Unmatched
}

// validate checks the locations, the tag path and the conditions. The
// reroute reads only From, and no route can write to it, so the reroute
// never reads what it writes.
func (c Config) validate() error {
	if err := unsstream.ValidateLocation(c.From); err != nil {
		return fmt.Errorf("from: %w", err)
	}
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if len(c.Routes) == 0 {
		return errors.New("routes: give at least one route, a where condition and the location to write to")
	}
	for i, r := range c.Routes {
		if err := unsstream.ValidateLocation(r.To); err != nil {
			return fmt.Errorf("route %d: to: %w", i+1, err)
		}
		if r.To == c.From {
			return fmt.Errorf("route %d: to: must differ from from, or the reroute reads what it writes", i+1)
		}
		if _, err := r.Where.compile(); err != nil {
			return fmt.Errorf("route %d: where: %w", i+1, err)
		}
	}
	return nil
}

// compile checks a condition and returns it with its values as JSON values.
func (w Where) compile() (condition, error) {
	c := condition{field: w.Field, op: w.Op}
	if w.Field == "" {
		return c, errors.New("field: name a top-level key of the payload, such as line, or value for time-series")
	}
	if !slices.Contains(ops, w.Op) {
		return c, fmt.Errorf("give one of %s", strings.Join(ops, ", "))
	}
	value, err := jsonValue(w.Value)
	if err != nil {
		return c, fmt.Errorf("%s: %w", w.Op, err)
	}
	switch w.Op {
	case GreaterThan, LessThan:
		n, isNumber := value.(json.Number)
		if !isNumber {
			return c, fmt.Errorf("%s: give a number, such as 100", w.Op)
		}
		c.limit = n
	case OneOf:
		list, isList := value.([]any)
		if !isList || len(list) == 0 {
			return c, errors.New("one_of: give a list of values, such as [1, 2]")
		}
		c.values = list
	default: // Equals and NotEquals
		c.values = []any{value}
	}
	for _, v := range c.values {
		if v == nil {
			return c, fmt.Errorf(`%s: give a value, such as 2 or "error", not null`, w.Op)
		}
	}
	return c, nil
}

// jsonValue returns a value of the config as a JSON value.
func jsonValue(v any) (any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return decode(raw)
}

// decode reads a JSON value, with its numbers as json.Number.
func decode(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var v any
	err := d.Decode(&v)
	return v, err
}

// jsonType returns the JSON type of a decoded value.
func jsonType(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case json.Number:
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	default:
		return "object"
	}
}

// equal reports whether two decoded JSON values are the same: numbers by
// value, so 2 equals 2.0, and arrays and objects by their elements.
func equal(a any, b any) bool {
	switch x := a.(type) {
	case json.Number:
		y, isNumber := b.(json.Number)
		order, valid := compareNumbers(x, y)
		return isNumber && valid && order == 0
	case []any:
		y, isArray := b.([]any)
		return isArray && slices.EqualFunc(x, y, equal)
	case map[string]any:
		y, isObject := b.(map[string]any)
		return isObject && maps.EqualFunc(x, y, equal)
	default: // nil, bool and string
		return a == b
	}
}

// compareNumbers compares two JSON numbers: integers exactly, others as
// float64. It reports false for a number a float64 cannot hold, such as
// 1e400.
func compareNumbers(a json.Number, b json.Number) (int, bool) {
	i, errA := a.Int64()
	j, errB := b.Int64()
	if errA == nil && errB == nil {
		return cmp.Compare(i, j), true
	}
	x, errA := a.Float64()
	y, errB := b.Float64()
	if errA != nil || errB != nil {
		return 0, false
	}
	return cmp.Compare(x, y), true
}
