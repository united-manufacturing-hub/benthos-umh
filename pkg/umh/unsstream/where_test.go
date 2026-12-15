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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// parseWhere reads a where condition from the YAML lines under where:, such
// as "field: status\nequals: error".
func parseWhere(lines string) (Where, error) {
	yaml := "where:\n  " + strings.ReplaceAll(lines, "\n", "\n  ")
	parsed, err := service.NewConfigSpec().Field(WhereField()).ParseYAML(yaml, nil)
	if err != nil {
		return Where{}, err
	}
	return ParseWhere(parsed)
}

// parsePayload returns the fields of a valid payload.
func parsePayload(payload string) map[string]json.RawMessage {
	fields, _, ok := ParsePayload([]byte(payload))
	Expect(ok).To(BeTrue())
	return fields
}

// withStatus returns the fields of a payload whose status is the given raw
// JSON, or that has no status if it is empty.
func withStatus(status string) map[string]json.RawMessage {
	if status == "" {
		return parsePayload(`{"timestamp_ms":1765800000000,"code":1}`)
	}
	return parsePayload(`{"timestamp_ms":1765800000000,"code":1,"status":` + status + `}`)
}

var _ = Describe("Where", func() {
	DescribeTable("compares the field as a JSON value of the condition's type",
		func(comparison string, status string, want Match) {
			w, err := parseWhere("field: status\n" + comparison)
			Expect(err).NotTo(HaveOccurred())
			Expect(w.Check(withStatus(status))).To(Equal(want))
		},
		Entry("equals error: error", "equals: error", `"error"`, Met),
		Entry("equals error: error with an escape", "equals: error", `"error"`, Met),
		Entry("equals error: ok", "equals: error", `"ok"`, NotMet),
		Entry("equals error: Error, as strings are case-sensitive", "equals: error", `"Error"`, NotMet),
		Entry("equals error: no field", "equals: error", ``, NoValue),
		Entry("equals error: null", "equals: error", `null`, NoValue),
		Entry("equals error: a number", "equals: error", `503`, WrongType),
		Entry("equals error: an object", "equals: error", `{"text":"error"}`, WrongType),
		Entry("equals error: a list", "equals: error", `["error"]`, WrongType),
		Entry("equals 2: 2", "equals: 2", `2`, Met),
		Entry("equals 2: 2.0", "equals: 2", `2.0`, Met),
		Entry("equals 2: 2e0", "equals: 2", `2e0`, Met),
		Entry("equals 2: 3", "equals: 2", `3`, NotMet),
		Entry(`equals 2: "2"`, "equals: 2", `"2"`, WrongType),
		Entry("equals 2: null", "equals: 2", `null`, NoValue),
		Entry(`equals "2": "2"`, `equals: "2"`, `"2"`, Met),
		Entry("equals 2.5: 2.50", "equals: 2.5", `2.50`, Met),
		Entry("equals 9007199254740993: 9007199254740992", "equals: 9007199254740993", `9007199254740992`, NotMet),
		Entry("equals true: true", "equals: true", `true`, Met),
		Entry("equals true: false", "equals: true", `false`, NotMet),
		Entry(`equals true: "true"`, "equals: true", `"true"`, WrongType),
		Entry("not_equals ok: error", "not_equals: ok", `"error"`, Met),
		Entry("not_equals ok: ok", "not_equals: ok", `"ok"`, NotMet),
		Entry("not_equals ok: no field", "not_equals: ok", ``, NoValue),
		Entry("not_equals ok: null", "not_equals: ok", `null`, NoValue),
		Entry("not_equals ok: a number", "not_equals: ok", `0`, WrongType),
		Entry("not_equals 2: 1", "not_equals: 2", `1`, Met),
		Entry("not_equals 2: 2.0", "not_equals: 2", `2.0`, NotMet),
		Entry(`not_equals 2: "2"`, "not_equals: 2", `"2"`, WrongType),
		Entry("one_of warning, error: warning", "one_of: [warning, error]", `"warning"`, Met),
		Entry("one_of warning, error: error, in block style", "one_of:\n  - warning\n  - error", `"error"`, Met),
		Entry("one_of warning, error: ok", "one_of: [warning, error]", `"ok"`, NotMet),
		Entry("one_of warning, error: a number", "one_of: [warning, error]", `1`, WrongType),
		Entry(`one_of 1, 2: "2"`, "one_of: [1, 2]", `"2"`, WrongType),
		Entry("one_of 1, one: 1", "one_of: [1, one]", `1`, Met),
		Entry("one_of 1, one: one", "one_of: [1, one]", `"one"`, Met),
		Entry("one_of 1, one: 2", "one_of: [1, one]", `2`, NotMet),
		Entry("one_of 1, one: true", "one_of: [1, one]", `true`, WrongType),
		Entry("greater_than 100: 101", "greater_than: 100", `101`, Met),
		Entry("greater_than 100: 100.000001", "greater_than: 100", `100.000001`, Met),
		Entry("greater_than 100: 100", "greater_than: 100", `100`, NotMet),
		Entry("greater_than 100: -1e3", "greater_than: 100", `-1e3`, NotMet),
		Entry("greater_than 100: 1e400, too large for float64", "greater_than: 100", `1e400`, Met),
		Entry("greater_than 100: 1e999999999", "greater_than: 100", `1e999999999`, Met),
		Entry(`greater_than 100: "101"`, "greater_than: 100", `"101"`, WrongType),
		Entry("greater_than 1.5: 2", "greater_than: 1.5", `2`, Met),
		Entry("less_than 0.1: 0.09", "less_than: 0.1", `0.09`, Met),
		Entry("less_than 0.1: -1", "less_than: 0.1", `-1`, Met),
		Entry("less_than 0.1: 0.1", "less_than: 0.1", `0.1`, NotMet),
		Entry("less_than 0.1: 0.10", "less_than: 0.1", `0.10`, NotMet),
		Entry("less_than 0.1: 1", "less_than: 0.1", `1`, NotMet),
		Entry("less_than 0.1: null", "less_than: 0.1", `null`, NoValue),
	)

	It("reads a top-level key only", func() {
		w, err := parseWhere("field: order.id\nequals: ORD-1")
		Expect(err).NotTo(HaveOccurred())
		Expect(w.Check(parsePayload(`{"timestamp_ms":1765800000000,"order":{"id":"ORD-1"}}`))).To(Equal(NoValue))
	})

	It("is never met when zero", func() {
		Expect(Where{}.Check(withStatus(`"error"`))).NotTo(Equal(Met))
	})

	DescribeTable("describes itself as the config gives it",
		func(lines string, want string) {
			w, err := parseWhere(lines)
			Expect(err).NotTo(HaveOccurred())
			Expect(w.String()).To(Equal(want))
		},
		Entry("a string", "field: status\nequals: error", `status equals "error"`),
		Entry("a number", "field: value\ngreater_than: 2.5", `value greater_than 2.5`),
		Entry("a list", "field: line\none_of: [1, L2, true]", `line one_of [1,"L2",true]`),
	)

	DescribeTable("refuses",
		func(lines string, message string) {
			_, err := parseWhere(lines)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("no field", "equals: error", "field 'field' is required"),
		Entry("an empty field", "field: \"\"\nequals: error", "where.field: name a top-level key"),
		Entry("no comparison", "field: status", "where: set exactly one of equals, not_equals, one_of, greater_than and less_than"),
		Entry("an unknown comparison", "field: status\ncontains: error", "where: set exactly one of"),
		Entry("two comparisons", "field: status\nequals: error\nnot_equals: ok", "where: set exactly one of"),
		Entry("an empty one_of", "field: status\none_of: []", "where: set exactly one of"),
		Entry("null", "field: status\nequals: null", "where.equals: set a value"),
		Entry("an empty value", "field: status\nequals:", "where.equals: set a value"),
		Entry("null for not_equals", "field: status\nnot_equals: ~", "where.not_equals: set a value"),
		Entry("null in one_of", "field: status\none_of: [error, null]", "where.one_of: <nil> is not a string, a number or true/false"),
		Entry("a list for equals", "field: status\nequals: [error]", "where.equals: [error] is not a string, a number or true/false"),
		Entry("a list in one_of", "field: line\none_of: [[1, 2]]", "where.one_of: [1 2] is not a string"),
		Entry("an object for equals", "field: order\nequals: {id: ORD-1, qty: 5}", "where.equals: map[id:ORD-1 qty:5] is not a string"),
		Entry("an object for not_equals", "field: status\nnot_equals: {a: 1}", "where.not_equals: map[a:1] is not a string"),
		Entry("one_of without a list", "field: status\none_of: error", "expected array value, got !!str"),
		Entry("NaN", "field: status\nequals: .nan", "where.equals: NaN is not a string"),
		Entry("a date, which YAML reads as a time", "field: day\nequals: 2026-12-15", "where.equals: 2026-12-15 00:00:00 +0000 UTC is not a string"),
		Entry("a string for greater_than", "field: code\ngreater_than: \"100\"", "field 'greater_than': yaml: unmarshal errors"),
		Entry("an infinity for less_than", "field: code\nless_than: .inf", "where.less_than: +Inf is not a number"),
		Entry("NaN for greater_than", "field: code\ngreater_than: .nan", "where.greater_than: NaN is not a number"),
	)
})
