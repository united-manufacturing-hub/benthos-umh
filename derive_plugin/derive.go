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

// Package derive_plugin provides the derive input. For every message of one
// UNS tag, it calculates a value from the message, the previous message of
// the tag at the same location, and the values that other tags had at the
// message's timestamp_ms there, and writes the result back to the UNS.
//
// The derive keeps no state of its own. It runs in the unsstream input, which
// reads umh.messages from the start on every start, so the derive rebuilds
// the previous messages and the history of the other tags from it: the UNS
// retention (7 days in umh-core) is its cache.
package derive_plugin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/redpanda-data/benthos/v4/public/bloblang"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// DeriveConfig says what the derive reads, calculates and writes. A tag is
// given by its tag path, the part of the UNS topic after the location path,
// such as "_raw.counter". The derive calculates each location on its own.
type DeriveConfig struct {
	Events    string            // tag path of the events: each message gives at most one derived message
	With      map[string]string // field -> tag path of a tag whose value the mapping sees
	Calculate string            // a built-in calculation, "increase", or "" for Mapping
	Mapping   string            // a Bloblang mapping, or "" for Calculate
	Output    string            // tag path of the derived messages, at the event's location
}

// Increase is the built-in calculation for a counter.
const Increase = "increase"

// Outcome says what the derive did with a message.
type Outcome string

const (
	Ignored       Outcome = "ignored"        // the message is not part of the derive
	Derived       Outcome = "derived"        // event calculated, one message emitted
	NoResult      Outcome = "no_result"      // event calculated, the calculation returned nothing
	Failed        Outcome = "failed"         // event calculated, the calculation failed or returned no valid payload
	FormatChanged Outcome = "format_changed" // event calculated, the result would mix time-series and relational payloads in the output
	Replayed      Outcome = "replayed"       // event before the resume point, handled before the restart
	Late          Outcome = "late"           // event older than the previous one of its topic, skipped
	Repeat        Outcome = "repeat"         // event with the timestamp of the previous one of its topic, skipped
	Invalid       Outcome = "invalid"        // no JSON object with timestamp_ms in milliseconds, skipped
	Changed       Outcome = "changed"        // a value of a with tag changed the history
	ChangedLate   Outcome = "changed_late"   // like Changed, but at or before an event the derive already calculated there
	Unchanged     Outcome = "unchanged"      // a value of a with tag that the history already had
)

// Message is a derived message for the UNS.
type Message = unsstream.Message

// event is an event the derive calculated, the previous event of the next one.
type event struct {
	ts    int64
	value json.RawMessage
}

// calculation returns the result of an event from what a mapping sees as
// this. A nil result is no result.
type calculation func(in map[string]any) (any, error)

// Deriver applies the messages of umh.messages one by one, in the order of
// the topic. It is not safe for concurrent use.
type Deriver struct {
	cfg        DeriveConfig
	calculate  calculation
	fields     map[string]string                        // tag path -> with field
	history    map[string]map[string]*unsstream.History // location -> with field -> history
	last       map[string]event                         // location -> its newest event
	timeSeries map[string]bool                          // location -> whether its output holds time-series payloads, from its first result on
}

// NewDeriver returns a Deriver with no state, or the error that makes cfg
// invalid.
func NewDeriver(cfg DeriveConfig) (*Deriver, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	calculate, err := cfg.calculation()
	if err != nil {
		return nil, err
	}
	return newDeriver(cfg, calculate), nil
}

func newDeriver(cfg DeriveConfig, calculate calculation) *Deriver {
	fields := make(map[string]string, len(cfg.With))
	for field, tag := range cfg.With {
		fields[tag] = field
	}
	return &Deriver{
		cfg:        cfg,
		calculate:  calculate,
		fields:     fields,
		history:    map[string]map[string]*unsstream.History{},
		last:       map[string]event{},
		timeSeries: map[string]bool{},
	}
}

// Handle applies one message of umh.messages: umhTopic is its Kafka key.
// live is false for messages before the resume point. Their events were
// calculated before a restart, so Handle calculates them again only to
// rebuild the state. Handle returns a message only for a live event, and an
// error that says why for Failed and FormatChanged.
func (d *Deriver) Handle(umhTopic string, payload []byte, live bool) (*Message, Outcome, error) {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok {
		return nil, Ignored, nil
	}
	if field, with := d.fields[tag]; with {
		return nil, d.applyValue(location, field, payload), nil
	}
	if tag != d.cfg.Events {
		return nil, Ignored, nil
	}

	// The derive reads the events of a topic in time order, a relational
	// event too: an event that is not newer than the previous one is a
	// repeat or late, and the derive skips it.
	fields, ts, ok := unsstream.ParsePayload(payload)
	previous, seen := d.last[location]
	var value json.RawMessage
	var skip Outcome
	switch {
	case !ok:
		skip = Invalid
	case seen && ts == previous.ts:
		skip = Repeat
	case seen && ts < previous.ts:
		skip = Late
	default:
		var err error
		if value, err = unsstream.Value(fields); err != nil {
			skip = Invalid
		}
	}
	if skip != "" {
		if !live {
			return nil, Replayed, nil
		}
		return nil, skip, nil
	}

	e := event{ts: ts, value: value}
	d.last[location] = e
	var before *event
	if seen {
		before = &previous
	}
	msg, outcome, err := d.derive(location, e, before)
	if !live {
		return nil, Replayed, nil
	}
	return msg, outcome, err
}

// Stats returns the number of locations with an event, and the number of
// changes the history of the with tags holds.
func (d *Deriver) Stats() (int, int) {
	changes := 0
	for _, byField := range d.history {
		for _, h := range byField {
			changes += h.Len()
		}
	}
	return len(d.last), changes
}

// derive calculates the result of an event at its location, and returns it
// as a message to the output at the event's timestamp_ms.
func (d *Deriver) derive(location string, e event, previous *event) (*Message, Outcome, error) {
	in, err := d.input(location, e, previous)
	if err != nil {
		return nil, Failed, err
	}
	result, err := d.calculate(in)
	if err != nil {
		return nil, Failed, err
	}
	if result == nil {
		return nil, NoResult, nil
	}
	payload, timeSeries, err := toPayload(e.ts, result)
	if err != nil {
		return nil, Failed, err
	}
	// A time-series payload and a relational payload never share a topic:
	// the first result at a location decides which its output holds.
	if was, known := d.timeSeries[location]; known && was != timeSeries {
		return nil, FormatChanged, fmt.Errorf("the result %s is %s, but the output holds %s payloads",
			payload, format(timeSeries), format(was))
	}
	d.timeSeries[location] = timeSeries
	return &Message{Topic: unsstream.TopicOf(location, d.cfg.Output), Payload: payload}, Derived, nil
}

// input returns what a calculation sees as this: the event's timestamp_ms
// and value, its previous event, and the value of each with tag at the
// event's time at its location. A value that is missing is null.
func (d *Deriver) input(location string, e event, previous *event) (map[string]any, error) {
	in := map[string]any{"timestamp_ms": e.ts, "previous": nil}
	var err error
	if in["value"], err = decode(e.value); err != nil {
		return nil, err
	}
	if previous != nil {
		before := map[string]any{"timestamp_ms": previous.ts}
		if before["value"], err = decode(previous.value); err != nil {
			return nil, err
		}
		in["previous"] = before
	}
	for field := range d.cfg.With {
		in[field] = nil
		if v, _, ok := d.history[location][field].At(e.ts); ok {
			if in[field], err = decode(v); err != nil {
				return nil, err
			}
		}
	}
	return in, nil
}

// applyValue adds a message of a with tag to the history of its location.
func (d *Deriver) applyValue(location string, field string, payload []byte) Outcome {
	fields, ts, ok := unsstream.ParsePayload(payload)
	if !ok {
		return Invalid
	}
	value, err := unsstream.Value(fields)
	if err != nil {
		return Invalid
	}
	byField := d.history[location]
	if byField == nil {
		byField = map[string]*unsstream.History{}
		d.history[location] = byField
	}
	h := byField[field]
	if h == nil {
		h = &unsstream.History{}
		byField[field] = h
	}
	if !h.Add(ts, value) {
		return Unchanged
	}
	// An event at or after ts that the derive already calculated got the
	// value before this change.
	if last, seen := d.last[location]; seen && ts <= last.ts {
		return ChangedLate
	}
	return Changed
}

// increase is the built-in calculation for a counter: how much its value
// went up since the previous event. A counter that drops was reset to 0, so
// its new value is what it counted since. The first event has no result.
func increase(in map[string]any) (any, error) {
	previous, ok := in["previous"].(map[string]any)
	if !ok {
		return nil, nil
	}
	now, ok := asNumber(in["value"])
	if !ok {
		return nil, fmt.Errorf("increase: the counter value %v is not a number", in["value"])
	}
	before, ok := asNumber(previous["value"])
	if !ok {
		return nil, nil // the previous value was no number, so the increase is unknown
	}
	if now < before {
		return max(now, 0), nil
	}
	return now - before, nil
}

func asNumber(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil
}

// mapping returns the calculation of a Bloblang mapping. deleted() and null
// are no result, as is a mapping that does not set root.
func mapping(exec *bloblang.Executor) calculation {
	return func(in map[string]any) (any, error) {
		var result any
		err := exec.Overlay(in, &result)
		if errors.Is(err, bloblang.ErrRootDeleted) {
			return nil, nil
		}
		return result, err
	}
}

// mappingFunctions are the only Bloblang functions a mapping can call. The
// others read the clock, random numbers, a counter, the message or the
// environment, and the same events must always give the same result.
var mappingFunctions = []string{"deleted", "throw", "range", "pi"}

// mappingEnvironment returns the Bloblang environment of a mapping: the
// mappingFunctions, no imports, and every method except bloblang, which runs
// a mapping with every function, and values and key_values, whose results
// are in random order.
func mappingEnvironment() *bloblang.Environment {
	env := bloblang.NewEnvironment().OnlyPure().WithDisabledImports()
	var others []string
	env.WalkFunctions(func(name string, _ *bloblang.FunctionView) {
		if !slices.Contains(mappingFunctions, name) {
			others = append(others, name)
		}
	})
	return env.WithoutFunctions(others...).WithoutMethods("bloblang", "values", "key_values")
}

// toPayload returns the payload of a result at ts, and whether it is
// time-series: a number, a string or a boolean gives {"timestamp_ms": ts,
// "value": result}, an object gives its fields with timestamp_ms, which is
// always ts.
func toPayload(ts int64, result any) ([]byte, bool, error) {
	fields := map[string]any{"value": result}
	if object, ok := result.(map[string]any); ok {
		fields = make(map[string]any, len(object)+1)
		for k, v := range object {
			fields[k] = v
		}
	}
	fields["timestamp_ms"] = ts
	_, hasValue := fields["value"]
	timeSeries := hasValue && len(fields) == 2
	if timeSeries && !isScalar(fields["value"]) {
		return nil, false, fmt.Errorf("the result is %s: return a number, a string, a boolean or an object", typeName(fields["value"]))
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return nil, false, fmt.Errorf("the result is no JSON: %w", err)
	}
	return payload, timeSeries, nil
}

func isScalar(v any) bool {
	switch v.(type) {
	case string, bool, json.Number, int, int32, int64, uint32, uint64, float32, float64:
		return true
	}
	return false
}

func typeName(v any) string {
	switch v.(type) {
	case nil:
		return "null"
	case []any:
		return "an array"
	case map[string]any:
		return "an object"
	}
	return fmt.Sprintf("a %T", v)
}

func format(timeSeries bool) string {
	if timeSeries {
		return "time-series"
	}
	return "relational"
}

// decode reads a JSON value with its numbers as json.Number, so that a
// mapping gets an integer as an integer.
func decode(raw json.RawMessage) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

// calculation returns the calculation the config names.
func (c DeriveConfig) calculation() (calculation, error) {
	if c.Calculate == Increase {
		return increase, nil
	}
	exec, err := mappingEnvironment().Parse(c.Mapping)
	if err != nil {
		return nil, fmt.Errorf("mapping: %w (a mapping can call the functions %v, and no function that reads the clock, random numbers, the message or the environment)",
			err, mappingFunctions)
	}
	return mapping(exec), nil
}

// validate checks the tag paths, the with fields and the calculation.
func (c DeriveConfig) validate() error {
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the derive reads its own messages")
	}
	switch {
	case c.Calculate != "" && c.Mapping != "":
		return errors.New("give either calculate or mapping, not both")
	case c.Calculate == "" && c.Mapping == "":
		return errors.New("give the calculation: calculate: increase for a counter, or a mapping")
	case c.Calculate != "" && c.Calculate != Increase:
		return fmt.Errorf("calculate: %q is no built-in calculation, the only one is %s", c.Calculate, Increase)
	case c.Calculate != "" && len(c.With) > 0:
		return errors.New("with: only a mapping sees the with tags, calculate: increase uses events alone")
	}
	used := map[string]string{c.Events: "events", c.Output: "output"}
	for field, tag := range c.With {
		if field == "" || field == "timestamp_ms" || field == "value" || field == "previous" {
			return fmt.Errorf("with: %q cannot be a field: timestamp_ms, value and previous are the event's", field)
		}
		if err := unsstream.ValidateTag(tag); err != nil {
			return fmt.Errorf("with.%s: %w", field, err)
		}
		if other, ok := used[tag]; ok {
			return fmt.Errorf("with.%s: %s is already used by %s", field, tag, other)
		}
		used[tag] = "with." + field
	}
	_, err := c.calculation()
	return err
}
