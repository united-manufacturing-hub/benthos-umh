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
	"errors"
	"fmt"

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
	Where unsstream.Where // a condition on one field of the payload, such as "line equals 2"
	To    string          // location path, such as acme.cologne.packaging.line-2
}

// The outcomes the reroute counts in reroute_messages.
const (
	Ignored   = "ignored"    // not an event: another topic of the UNS, the reroute's own output included
	Rerouted  = "rerouted"   // the event met a route and was written to its location
	Unmatched = "unmatched"  // the event met no route, and every route could compare it
	NoValue   = "no_value"   // the event met no route: the first route that could not compare it found its field missing or null
	WrongType = "wrong_type" // the event met no route: the first route that could not compare it found a value of a type its condition cannot compare
	Invalid   = "invalid"    // no JSON object with timestamp_ms in milliseconds, skipped
)

// outcomeOf gives the outcome of an event that meets no route by what a
// route's condition found in it.
var outcomeOf = map[unsstream.Match]string{
	unsstream.NotMet:    Unmatched,
	unsstream.NoValue:   NoValue,
	unsstream.WrongType: WrongType,
}

// Rerouter writes each event to the location of the first route whose
// condition it meets. It implements unsstream.Operator. It keeps no state, so
// an event always gives the same output.
type Rerouter struct {
	events string // the UNS topic of the events
	routes []route
}

var _ unsstream.Operator = (*Rerouter)(nil)

// route is a Route ready to check events.
type route struct {
	topic string // the UNS topic of the events that meet the condition
	where unsstream.Where
}

// NewRerouter returns the Rerouter of a config, or the first problem of the
// config.
func NewRerouter(cfg Config) (*Rerouter, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	r := &Rerouter{events: unsstream.TopicOf(cfg.From, cfg.Events)}
	for _, rt := range cfg.Routes {
		r.routes = append(r.routes, route{topic: unsstream.TopicOf(rt.To, cfg.Events), where: rt.Where})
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
		match := rt.where.Check(fields)
		if match == unsstream.Met {
			// One message per event, with the event's payload and so its
			// timestamp_ms, in the order of the one topic the reroute reads.
			msg := unsstream.Message{Topic: rt.topic, Payload: payload}
			return unsstream.Result{Messages: []unsstream.Message{msg}, Outcome: Rerouted}
		}
		// The first route that cannot compare the event says why.
		if outcome == Unmatched {
			outcome = outcomeOf[match]
		}
	}
	return unsstream.Result{Outcome: outcome}
}

// validate checks the locations and the tag path: unsstream.ParseWhere checks
// the conditions. The reroute reads only From, and no route can write to it,
// so the reroute never reads what it writes.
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
	}
	return nil
}
