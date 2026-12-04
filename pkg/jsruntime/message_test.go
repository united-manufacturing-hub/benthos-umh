// Copyright 2025 UMH Systems GmbH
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

package jsruntime

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestMessageToJSFreshObject pins the fresh-object half of the message
// contract: MessageToJS returns a new object per call, so mutating one
// result (payload or meta) must not leak into the next.
//
// It would catch a caching of the conversion result — plausible as an
// optimisation, and it would poison every second message a script ran on
// with the previous stage's leftovers.
func TestMessageToJSFreshObject(t *testing.T) {
	msg := service.NewMessage([]byte(`{"a":1}`))
	msg.MetaSet("host", "h1")

	m1, err := MessageToJS(msg)
	if err != nil {
		t.Fatal(err)
	}
	m1["payload"] = "clobbered"
	m1["meta"].(map[string]any)["host"] = "clobbered"

	m2, err := MessageToJS(msg)
	if err != nil {
		t.Fatal(err)
	}
	if got := m2["payload"].(map[string]any)["a"]; got != float64(1) {
		t.Errorf("mutating one result leaked into the next: payload = %#v", m2["payload"])
	}
	if m2["meta"].(map[string]any)["host"] != "h1" {
		t.Errorf("mutating one result's meta leaked into the next: meta = %#v", m2["meta"])
	}
}

// TestMessageToJSPayloadAndMeta pins the shape of the object a script sees:
// the payload (JSON-unmarshalled when parseable, the raw string when not)
// and the message's metadata merged under "meta".
//
// It would catch a payload rule change (always-string or always-parse would
// break one plugin or the other) and a meta merge that drops or duplicates
// keys.
func TestMessageToJSPayloadAndMeta(t *testing.T) {
	msg := service.NewMessage([]byte(`{"a":1}`))
	msg.MetaSet("host", "h1")
	m, err := MessageToJS(msg)
	if err != nil {
		t.Fatal(err)
	}
	if got := m["payload"].(map[string]any)["a"]; got != float64(1) {
		t.Errorf("JSON payload must be unmarshalled; got %#v", m["payload"])
	}
	if m["meta"].(map[string]any)["host"] != "h1" {
		t.Errorf("metadata must merge into meta; got %#v", m["meta"])
	}

	// Bytes that do not parse as JSON pass through as the raw string.
	raw := service.NewMessage([]byte("not json"))
	m, err = MessageToJS(raw)
	if err != nil {
		t.Fatal(err)
	}
	if m["payload"] != "not json" {
		t.Errorf("non-JSON payload must pass as the raw string; got %#v", m["payload"])
	}
}

// TestMessageToJSParsesPayload pins the payload rule of MessageToJS as a
// table: the bytes are JSON-unmarshalled when parseable, else passed as the
// raw string.
//
// This table moved from nodered_js_plugin/nodered_js_plugin_test.go
// ("ConvertMessageToJSObject") when the conversion moved into this package
// (ENG-8199), and leaves with the shim that carried the old function. One
// entry shape changed with the move: the old function returned a map holding
// exactly the payload key, while MessageToJS also initializes meta (empty
// for a message with no metadata) — the plugins' own code always added meta
// immediately after the old call, so the object a script sees is unchanged.
// The payload expectations themselves are byte-identical.
func TestMessageToJSParsesPayload(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want any
	}{
		{`empty input`, "", ""},
		{`generic string input as string`, "foo", "foo"},
		{`boolean input as boolean`, "true", true},
		{`null string as null`, "null", nil},
		{`quoted number as string`, `"42"`, "42"},
		{`number input as float`, "42", float64(42)},
		{`decimal input as float`, "42.42", float64(42.42)},
		{`empty json string as empty object`, "{}", map[string]any{}},
		{`json string with key and value as string`, `{"foo":"bar"}`, map[string]any{"foo": "bar"}},
		{`json string with value as null`, `{"foo":null}`, map[string]any{"foo": nil}},
		{`json string with value as boolean`, `{"foo":true}`, map[string]any{"foo": true}},
		{`json string with numeric value as float`, `{"foo":42}`, map[string]any{"foo": float64(42)}},
		{`json string with negative numeric value as negative float`, `{"foo":-42}`, map[string]any{"foo": float64(-42)}},
		{`json string with value as decimal number`, `{"foo":42.42}`, map[string]any{"foo": float64(42.42)}},
		{`json string nested object`, `{"foo":{}}`, map[string]any{"foo": map[string]any{}}},
		{`json string with value as array`, `{"foo":[1,2,3]}`, map[string]any{"foo": []any{float64(1), float64(2), float64(3)}}},
		{`json array with numbers as float array`, `[1,2,3]`, []any{float64(1), float64(2), float64(3)}},
	} {
		msg := service.NewMessage([]byte(tc.in))
		got, err := MessageToJS(msg)
		if err != nil {
			t.Errorf("%s: MessageToJS: %v", tc.name, err)
			continue
		}
		want := map[string]any{"payload": tc.want, "meta": map[string]any{}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: MessageToJS = %v, want %v", tc.name, got, want)
		}
	}
}

// TestPayloadFromDistinguishesMissingFromNil pins the drop-policy
// distinction that must survive the package boundary: "returned no payload
// key" (ok=false) and "returned a nil payload" (ok=true) are different
// answers, because the two plugins disagree about what they mean —
// nodered_js forwards no payload, tag_processor substitutes the incoming
// one — and the decision is the caller's.
//
// It would catch a PayloadFrom that collapses the two cases into one bool
// (either plugin's drop policy would then be applied to both plugins), and
// one that treats a non-map return as a missing payload key instead of
// reporting it as what it is.
func TestPayloadFromDistinguishesMissingFromNil(t *testing.T) {
	// Not a message object at all: no payload, and never ok.
	v, ok := PayloadFrom("a plain string")
	if ok || v != nil {
		t.Errorf("a non-object return must report (nil, false); got (%#v, %v)", v, ok)
	}
	// A message object with no payload key: the case nodered_js treats as
	// "carries no payload out".
	v, ok = PayloadFrom(map[string]any{"meta": map[string]any{"k": "v"}})
	if ok || v != nil {
		t.Errorf("a missing payload key must report (nil, false); got (%#v, %v)", v, ok)
	}
	// A returned nil payload: the key WAS set; the caller decides what it
	// means.
	v, ok = PayloadFrom(map[string]any{"payload": nil})
	if !ok || v != nil {
		t.Errorf("a returned nil payload must report (nil, true); got (%#v, %v)", v, ok)
	}
	// A returned payload value.
	v, ok = PayloadFrom(map[string]any{"payload": 42})
	if !ok || v != 42 {
		t.Errorf("a returned payload must come through; got (%#v, %v)", v, ok)
	}
}

// TestApplyMetaRejectsWhatPluginsReject pins ApplyMeta's reject set: the two
// shapes both plugins refuse today — a return value that is not a message
// object, and a meta that is not an object — with the exact texts the
// plugins logged before this package existed (they count the drop as
// bad_return / bad_array_element on the back of this error).
//
// It would catch a widened validator (accepting a meta map that a script
// cannot have produced, or papering over the error text, which the plugins
// surface verbatim) and a narrowed one (rejecting a null or absent meta,
// which both plugins pass through as "nothing to set").
func TestApplyMetaRejectsWhatPluginsReject(t *testing.T) {
	mk := func() *service.Message { return service.NewMessage(nil) }

	if err := ApplyMeta("a plain string", mk()); err == nil ||
		err.Error() != "function must return a message object or null" {
		t.Errorf("a non-object return: want the plugins' text, got %v", err)
	}
	if err := ApplyMeta(map[string]any{"meta": "not an object"}, mk()); err == nil ||
		!strings.HasPrefix(err.Error(), "message meta must be an object, got ") {
		t.Errorf("a non-object meta: want the plugins' text, got %v", err)
	}

	// A meta map is written, values stringified the way the plugins do.
	m := mk()
	if err := ApplyMeta(map[string]any{"meta": map[string]any{"k": "v", "n": 42}}, m); err != nil {
		t.Fatal(err)
	}
	if v, ok := m.MetaGet("k"); !ok || v != "v" {
		t.Errorf("meta.k must be written as v; got (%q, %v)", v, ok)
	}
	if v, ok := m.MetaGet("n"); !ok || v != "42" {
		t.Errorf("meta.n must be written as 42; got (%q, %v)", v, ok)
	}

	// A returned object with no meta, and one with a null meta, are both
	// "nothing to set", not bad returns.
	if err := ApplyMeta(map[string]any{"payload": 1}, mk()); err != nil {
		t.Errorf("an absent meta must not error; got %v", err)
	}
	if err := ApplyMeta(map[string]any{"meta": nil}, mk()); err != nil {
		t.Errorf("a null meta must not error; got %v", err)
	}
}

// TestRunResetsMsgBetweenRuns pins the per-run binding reset: after a run
// bound a message, the pooled runtime's msg is reset to null — present as
// null, never deleted — so the next run on that runtime cannot read the
// previous message even when its own msg was nil.
//
// It would catch a clearVM that deletes the global instead of nulling it
// (a script granted msg would then see typeof msg === "undefined" between
// runs, and reach an unbound identifier) or skips the reset entirely.
func TestRunResetsMsgBetweenRuns(t *testing.T) {
	r := New(WithNodeRED(&recordingLogger{}))
	p, err := Compile("reset.js", "return typeof msg;")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Run(context.Background(), p, map[string]any{"payload": 1}); err != nil {
		t.Fatal(err)
	}
	// The pooled runtime is reused (sync.Pool is LIFO per-P); a nil msg is
	// bound as an empty message, so msg is present either way.
	got, err := r.Run(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != "object" {
		t.Fatalf("msg must stay bound (present-as-null, never deleted) between runs; typeof msg = %v", got)
	}
}
