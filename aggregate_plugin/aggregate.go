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

// Package aggregate_plugin provides the aggregate input. It calculates the
// average, sum, minimum, maximum or count of the values of one UNS tag in
// windows of event time, per location or per group of locations, and writes
// each result back to the UNS.
//
// The aggregate keeps no state of its own. It runs in the unsstream input,
// which reads umh.messages from the start on every start, so the aggregate
// rebuilds its open windows from it: the UNS retention (7 days in umh-core)
// is its cache.
package aggregate_plugin

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// The functions the aggregate calculates over the values of a window.
const (
	Avg   = "avg"   // the average
	Sum   = "sum"   // the sum
	Min   = "min"   // the lowest value
	Max   = "max"   // the highest value
	Count = "count" // the number of values
)

var functions = []string{Avg, Sum, Min, Max, Count}

// The outcomes of a message, the label of the metric aggregate_messages.
const (
	Ignored      = "ignored"       // not a message of the events tag
	NoGroup      = "no_group"      // an event at a location without the level in group_by_level, skipped
	Invalid      = "invalid"       // no JSON object with timestamp_ms in milliseconds, skipped
	NotANumber   = "not_a_number"  // a relational payload, or a value that is not a number, skipped
	Repeat       = "repeat"        // an event with the timestamp_ms of the last one of its topic, skipped
	Late         = "late"          // an event older than the last one of its topic, skipped
	WindowClosed = "window_closed" // an event for a window of its group that has closed, skipped
	OutOfRange   = "out_of_range"  // a number that would make the sum of its window overflow, skipped
	Added        = "added"         // an event added to its window
	Closed       = "closed"        // an event added to its window that closed older windows of its group: their results were emitted
	Replayed     = "replayed"      // an event before the resume point, handled before the restart
)

// maxWindow is the longest window. Every window length divides it, so the
// windows start at the same times every day.
const maxWindow = 24 * time.Hour

// AggregateConfig says what the aggregate calculates. A tag is given by its
// tag path, the part of the UNS topic after the location path, such as
// "_raw.spindle_temperature".
type AggregateConfig struct {
	Events       string        // tag path of the values, read at every location
	Function     string        // avg, sum, min, max or count
	Window       time.Duration // length of the windows
	GroupByLevel *int          // nil: every location has its own windows; n: the locations within one location at level n share them
	Output       string        // tag path of the results, at the location of the group
}

// Aggregator puts the messages of umh.messages into windows, one by one, in
// the order of the topic. It is an unsstream.Stateful. It is not safe for
// concurrent use.
type Aggregator struct {
	cfg    AggregateConfig
	length int64             // window length in milliseconds
	groups map[string]*group // location of the group -> its windows
}

// group holds the windows of one location, or with group_by_level the
// windows of the locations within one location at that level.
type group struct {
	last        map[string]int64 // location -> timestamp_ms of its last event
	closedUntil int64            // every window that ends at or before it is closed
	open        []*window        // the open windows, oldest first
}

// window holds what the function needs of the values in one window.
type window struct {
	start int64   // timestamp_ms of its start, a multiple of the window length
	count int64   // number of values
	value float64 // the sum for sum and avg, the lowest value for min, the highest for max
}

// NewAggregator returns an Aggregator without windows.
func NewAggregator(cfg AggregateConfig) *Aggregator {
	return &Aggregator{cfg: cfg, length: cfg.Window.Milliseconds(), groups: map[string]*group{}}
}

// Handle applies one message of umh.messages: umhTopic is its Kafka key.
// live is false for messages before the resume point. The results of the
// windows they closed were emitted before the restart, so Handle only
// updates the windows with them.
func (a *Aggregator) Handle(umhTopic string, payload []byte, live bool) unsstream.Result {
	location, tag, ok := unsstream.SplitTopic(umhTopic)
	if !ok || tag != a.cfg.Events {
		return unsstream.Result{Outcome: Ignored}
	}
	results, outcome := a.apply(location, payload)
	if !live {
		return unsstream.Result{Outcome: Replayed}
	}
	return unsstream.Result{Messages: results, Outcome: outcome}
}

// Stats describes the open windows.
func (a *Aggregator) Stats() string {
	windows, locations := 0, 0
	for _, g := range a.groups {
		windows += len(g.open)
		locations += len(g.last)
	}
	return fmt.Sprintf("%d open windows in %d groups of %d locations", windows, len(a.groups), locations)
}

// apply adds an event to its window, and returns the results of the windows
// that closed.
func (a *Aggregator) apply(location string, payload []byte) ([]unsstream.Message, string) {
	key, ok := a.groupOf(location)
	if !ok {
		return nil, NoGroup
	}
	fields, ts, ok := unsstream.ParsePayload(payload)
	if !ok {
		return nil, Invalid
	}
	value, ok := number(fields)
	if !ok {
		return nil, NotANumber
	}
	g := a.groups[key]
	if g == nil {
		g = &group{last: map[string]int64{}}
		a.groups[key] = g
	}

	// Time-series data never goes back in time within a topic. An event that
	// does is a repeat or late, and the aggregate skips it. An event whose
	// window has closed is skipped too, but it tells how far its location got.
	last, seen := g.last[location]
	switch {
	case seen && ts == last:
		return nil, Repeat
	case seen && ts < last:
		return nil, Late
	case ts < g.closedUntil:
		g.last[location] = ts
		return nil, WindowClosed
	}
	if !g.window(ts-ts%a.length).add(value, a.cfg.Function) {
		return nil, OutOfRange
	}
	g.last[location] = ts

	closed := g.closeWindows(a.length)
	if len(closed) == 0 {
		return nil, Added
	}
	results := make([]unsstream.Message, 0, len(closed))
	for _, w := range closed {
		results = append(results, unsstream.Message{Topic: unsstream.TopicOf(key, a.cfg.Output), Payload: a.result(w)})
	}
	return results, Closed
}

// groupOf returns the location of an event's group: the event's location,
// or with group_by_level its levels up to that level. It reports false for a
// location without that level.
func (a *Aggregator) groupOf(location string) (string, bool) {
	if a.cfg.GroupByLevel == nil {
		return location, true
	}
	levels := strings.Split(location, ".")
	if len(levels) <= *a.cfg.GroupByLevel {
		return "", false
	}
	return strings.Join(levels[:*a.cfg.GroupByLevel+1], "."), true
}

// result returns the payload of a closed window: the result of the function,
// at the window's end.
func (a *Aggregator) result(w *window) []byte {
	var value string
	switch a.cfg.Function {
	case Count:
		value = strconv.FormatInt(w.count, 10)
	case Avg:
		value = strconv.FormatFloat(w.value/float64(w.count), 'f', -1, 64)
	default:
		value = strconv.FormatFloat(w.value, 'f', -1, 64)
	}
	return fmt.Appendf(nil, `{"timestamp_ms":%d,"value":%s}`, w.start+a.length, value)
}

// window returns the open window that starts at start, and opens it if there
// is none.
func (g *group) window(start int64) *window {
	i := 0
	for i < len(g.open) && g.open[i].start < start {
		i++
	}
	if i == len(g.open) || g.open[i].start != start {
		g.open = slices.Insert(g.open, i, &window{start: start})
	}
	return g.open[i]
}

// closeWindows closes the windows that every location of the group has
// passed, and returns them, oldest first. It does not wait for a location
// more than one window length behind the newest event of the group: that
// location has stopped or lags behind.
func (g *group) closeWindows(length int64) []*window {
	newest := int64(0)
	for _, ts := range g.last {
		newest = max(newest, ts)
	}
	passed := newest
	for _, ts := range g.last {
		if newest-ts <= length {
			passed = min(passed, ts)
		}
	}
	g.closedUntil = max(g.closedUntil, passed-passed%length)
	n := 0
	for n < len(g.open) && g.open[n].start+length <= g.closedUntil {
		n++
	}
	if n == 0 {
		return nil
	}
	closed := slices.Clone(g.open[:n])
	g.open = slices.Delete(g.open, 0, n)
	return closed
}

// add adds a value to the window. It reports false, and adds nothing, if the
// value would make the sum of a sum or avg window overflow. The first value
// of a window never does.
func (w *window) add(v float64, function string) bool {
	switch function {
	case Sum, Avg:
		if math.IsInf(w.value+v, 0) {
			return false
		}
		w.value += v
	case Min:
		if w.count == 0 || v < w.value {
			w.value = v
		}
	case Max:
		if w.count == 0 || v > w.value {
			w.value = v
		}
	}
	w.count++
	return true
}

// number returns the value of a time-series payload if it is a number.
func number(fields map[string]json.RawMessage) (float64, bool) {
	if !unsstream.IsTimeSeries(fields) {
		return 0, false
	}
	var v any
	if err := json.Unmarshal(fields["value"], &v); err != nil {
		return 0, false
	}
	f, ok := v.(float64)
	return f, ok
}

// validate checks the tag paths, the function, the window and the level.
func (c AggregateConfig) validate() error {
	if err := unsstream.ValidateTag(c.Events); err != nil {
		return fmt.Errorf("events: %w", err)
	}
	if err := unsstream.ValidateTag(c.Output); err != nil {
		return fmt.Errorf("output: %w", err)
	}
	if c.Output == c.Events {
		return errors.New("output: must differ from events, or the aggregate reads its own results")
	}
	if !slices.Contains(functions, c.Function) {
		return fmt.Errorf("function: %q is not one of %s", c.Function, strings.Join(functions, ", "))
	}
	if c.Window <= 0 || c.Window%time.Millisecond != 0 || maxWindow%c.Window != 0 {
		return fmt.Errorf("window: %s does not divide 24h evenly into whole milliseconds: use a length such as 1m, 5m, 15m, 1h or 24h", c.Window)
	}
	if c.GroupByLevel != nil && *c.GroupByLevel < 0 {
		return fmt.Errorf("group_by_level: %d is no level: level 0 is the first level of the location path", *c.GroupByLevel)
	}
	return nil
}
