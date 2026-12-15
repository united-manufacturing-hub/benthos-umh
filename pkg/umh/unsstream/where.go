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
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// WhereField returns the where field of an operator's config: a condition on
// one field of the payload, such as "status equals error". Read it with
// ParseWhere.
func WhereField() *service.ConfigField {
	return service.NewObjectField("where",
		service.NewStringField("field").
			Description("A top-level key of the payload. For a time-series payload, `value`.").
			Example("status"),
		service.NewAnyField("equals").
			Description("The field holds this value: a string, a number or true/false. `2` is the number 2, not the string \"2\".").
			Example("error").
			Optional(),
		service.NewAnyField("not_equals").
			Description("The field holds another value of the same type: `not_equals: ok` meets every status that is a string other than ok.").
			Example("ok").
			Optional(),
		service.NewAnyListField("one_of").
			Description("The field holds one of these values. The list may mix strings, numbers and true/false.").
			Example([]any{"warning", "error"}).
			Optional(),
		service.NewFloatField("greater_than").
			Description("The field holds a number greater than this one.").
			Example(100).
			Optional(),
		service.NewFloatField("less_than").
			Description("The field holds a number less than this one.").
			Example(0).
			Optional(),
	).
		Description("A condition on one field of the payload: `field` and exactly one of `equals`, `not_equals`, `one_of`, `greater_than` and `less_than`. The field compares only with values of its JSON type, and numbers by value: 2, 2.0 and 2e0 are equal. A payload without the field, or with null in it, has no value; one with a value of another type, such as an object, has the wrong type. Neither meets the condition.").
		Example(map[string]any{"field": "status", "equals": "error"})
}

// comparisons are the comparisons of a where condition, as the config names
// them.
var comparisons = []string{"equals", "not_equals", "one_of", "greater_than", "less_than"}

// Where is a condition on one field of a payload, read from a config with
// ParseWhere. A field compares only with values of its own JSON type: the
// number 2 equals 2.0 and 2e0, never the string "2". The zero Where is never
// met.
type Where struct {
	field string
	op    string   // the comparison, as the config names it, such as "equals"
	want  []scalar // the value to compare with, or the values of one_of
	text  string   // the condition as the config gives it, for messages
}

// Match is what Where.Check finds in a payload.
type Match int

const (
	Met       Match = iota + 1 // the field holds a value that meets the condition
	NotMet                     // the field holds a value the condition compares, and it does not meet it
	NoValue                    // the field is missing, or null
	WrongType                  // the field holds a value that none of the condition's values compares with, such as an object
)

// ParseWhere reads the where field of a config whose fields include
// WhereField. Each value keeps the type YAML gives it: equals: 2 is a number,
// equals: "2" a string. ParseWhere refuses an empty field, no comparison or
// more than one, and a value that is not a string, a finite number or a bool,
// such as null, a list (but for one_of) or an object. greater_than and
// less_than take only a number.
func ParseWhere(conf *service.ParsedConfig) (Where, error) {
	where := conf.Namespace("where")
	field, err := where.FieldString("field")
	if err != nil {
		return Where{}, err
	}
	if field == "" {
		return Where{}, errors.New("where.field: name a top-level key of the payload, such as status, or value for time-series data")
	}
	op, values, err := comparison(where)
	if err != nil {
		return Where{}, err
	}
	numbersOnly := op == "greater_than" || op == "less_than"
	w := Where{field: field, op: op}
	for _, v := range values {
		s, ok := scalarOf(v)
		switch {
		case numbersOnly && (!ok || s.typ != numberType):
			return Where{}, fmt.Errorf("where.%s: %v is not a number", op, v)
		case !ok:
			return Where{}, fmt.Errorf("where.%s: %v is not a string, a number or true/false", op, v)
		}
		w.want = append(w.want, s)
	}
	shown := any(values)
	if op != "one_of" {
		shown = values[0]
	}
	raw, _ := json.Marshal(shown) // strings, finite numbers and bools always marshal
	w.text = fmt.Sprintf("%s %s %s", field, op, raw)
	return w, nil
}

// comparison returns the one comparison a where config sets and the values it
// compares with. Benthos gives a one_of that the config leaves out the default
// [], so an empty one_of counts as not set.
func comparison(where *service.ParsedConfig) (string, []any, error) {
	var op string
	var values []any
	set := 0
	for _, name := range comparisons {
		if !where.Contains(name) {
			continue
		}
		v, err := where.FieldAny(name)
		if err != nil {
			return "", nil, err
		}
		list, _ := v.([]any)
		switch {
		case name == "one_of" && len(list) == 0:
			continue
		case name == "one_of":
			values = list
		case v == nil:
			return "", nil, fmt.Errorf("where.%s: set a value; null never matches, as a field with null has no value", name)
		default:
			values = []any{v}
		}
		op = name
		set++
	}
	if set != 1 {
		return "", nil, errors.New("where: set exactly one of equals, not_equals, one_of, greater_than and less_than")
	}
	return op, values, nil
}

// Check compares the field of a payload, as ParsePayload returns it, with the
// condition.
func (w Where) Check(fields map[string]json.RawMessage) Match {
	got := readScalar(fields[w.field])
	if got.typ == nullType {
		return NoValue
	}
	usable, met := false, false
	for _, want := range w.want {
		if got.typ != want.typ {
			continue
		}
		usable = true
		switch w.op {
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
		return WrongType
	case met:
		return Met
	default:
		return NotMet
	}
}

// String returns the condition as the config gives it, such as
// `status equals "error"`.
func (w Where) String() string {
	return w.text
}

// jsonType is the type of a JSON value, as a condition sees it.
type jsonType int

const (
	nullType   jsonType = iota // missing or null: no value
	stringType                 // a string
	numberType                 // a number
	boolType                   // true or false
	otherType                  // an object or an array, which no condition compares
)

// scalar is a JSON value as a condition sees it: its type, and the string,
// number or bool it holds.
type scalar struct {
	typ jsonType
	str string     // a string, or "true" or "false"
	num *big.Float // a number
}

// precision is the precision in bits of the numbers a condition compares.
// Integers of up to 77 digits compare exactly, where float64 would make
// 9007199254740993 equal 9007199254740992.
const precision = 256

// readScalar reads a JSON value. raw is empty for a missing field.
func readScalar(raw json.RawMessage) scalar {
	if len(raw) == 0 {
		return scalar{typ: nullType}
	}
	switch c := raw[0]; {
	case c == 'n':
		return scalar{typ: nullType}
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
	return scalar{typ: otherType}
}

// scalarOf converts a value of the config, as YAML gives it, to a scalar. It
// reports false for anything but a string, a finite number or a bool: null, a
// list, an object, NaN, an infinity, or a date, which YAML gives as a time.
func scalarOf(v any) (scalar, bool) {
	switch v.(type) {
	case string, bool, int, int64, uint64, float64:
		raw, err := json.Marshal(v)
		if err != nil {
			return scalar{}, false // NaN or an infinity
		}
		return readScalar(raw), true
	default:
		return scalar{}, false
	}
}

// equals reports whether two scalars of the same type are equal.
func (s scalar) equals(o scalar) bool {
	if s.typ == numberType {
		return s.num.Cmp(o.num) == 0
	}
	return s.str == o.str
}
