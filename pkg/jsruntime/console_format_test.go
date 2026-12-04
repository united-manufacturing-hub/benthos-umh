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
	"math"
	"math/big"
	"testing"
)

// What the console binding prints for each value shape, pinned. The formatter
// is unexported (the plugins reach it through WithNodeRED's console), so this
// is a white-box test.
//
// This table moved from nodered_js_plugin/nodered_js_plugin_test.go ("js
// logmessage") when the formatter moved into this package (ENG-8199). The
// entries are unchanged; it needs no TEST_* gate, it is a plain go test.
func TestFormatConsoleLogMsg(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   []any
		want string
	}{
		{`handles empty input`, []any{}, ``},
		{`escapes standard string`, []any{`hello world`}, `'hello world'`},
		{`escapes empty string`, []any{""}, `''`},
		{`escapes strings with single quote`, []any{`hello ' world`}, `'hello \' world'`},
		{`escapes strings with surrounding single quote`, []any{`'hello world'`}, `'\'hello world\''`},
		{`escapes strings with double quote`, []any{`hello " world`}, `'hello " world'`},
		{`escapes strings with backtick`, []any{"hello ` world"}, "'hello ` world'"},
		{`escapes strings with backslash`, []any{"hello\\world"}, `'hello\\world'`},
		{`escapes strings with newline`, []any{"hello\nworld"}, `'hello\nworld'`},
		{`escapes strings with carriage return`, []any{"hello\rworld"}, `'hello\rworld'`},
		{`escapes strings with horizontal tab`, []any{"hello\tworld"}, `'hello\tworld'`},
		{`escapes strings with backspace`, []any{"hello\bworld"}, `'hello\bworld'`},
		{`escapes strings with formfeed`, []any{"hello\fworld"}, `'hello\fworld'`},
		{`handles nil values`, []any{nil}, `null`},
		{`handles boolean true`, []any{true}, `true`},
		{`handles boolean false`, []any{false}, `false`},
		{`handles zero int64`, []any{int64(0)}, `0`},
		{`handles positive int64`, []any{int64(42)}, `42`},
		{`handles negative int64`, []any{int64(-42)}, `-42`},
		{`handles max int64`, []any{math.MaxInt64}, `9223372036854775807`},
		{`handles min int64`, []any{math.MinInt64}, `-9223372036854775808`},
		{`handles zero float64`, []any{float64(0)}, `0`},
		{`handles float64 values without fractional part`, []any{float64(42)}, `42`},
		{`handles float64 values with precision of 2`, []any{float64(42.42)}, `42.42`},
		{`handles float64 values with precision of 4`, []any{float64(42.4242)}, `42.4242`},
		{`handles float64 values with precision of 6`, []any{float64(42.424242)}, `42.424242`},
		{`handles float64 values with precision of 8`, []any{float64(42.42424242)}, `42.42424242`},
		{`handles float64 Infinity`, []any{math.Inf(1)}, `Infinity`},
		{`handles float64 -Infinity`, []any{math.Inf(-1)}, `-Infinity`},
		{`handles float64 NaN`, []any{math.NaN()}, `NaN`},
		{`handles negative zero float64`, []any{math.Copysign(0, -1)}, `-0`},
		{`handles BigInt values`, []any{big.NewInt(42)}, `42`},
		{`handles BigFloat values`, []any{big.NewFloat(42)}, `42`},
		{`handles empty slices`, []any{[]any{}}, `[]`},
		{`handles slice with single element`, []any{[]any{1}}, `[ 1 ]`},
		{`handles slices of numbers`, []any{[]any{1, 2, 3}}, `[ 1, 2, 3 ]`},
		{`handles mixed slices`, []any{[]any{1, "2", 3}}, `[ 1, '2', 3 ]`},
		{`handles slices within slices`, []any{[]any{[]any{}}}, `[ [] ]`},
		{`handles empty maps`, []any{map[string]any{}}, `{}`},
		{`handles maps with single value`, []any{map[string]any{"foo": "bar"}}, `{ foo: 'bar' }`},
		{`handles maps with multiple values`, []any{map[string]any{"foo": 1, "bar": 2, "baz": []any{1, 2, 3}}}, `{ bar: 2, baz: [ 1, 2, 3 ], foo: 1 }`},
		{`handles map keys with spaces`, []any{map[string]any{"foo bar": 1}}, `{ 'foo bar': 1 }`},
		{`handles map keys with single quotes`, []any{map[string]any{"foo'bar": 1}}, `{ 'foo\'bar': 1 }`},
		{`handles map keys with double quotes`, []any{map[string]any{`foo"bar`: 1}}, `{ 'foo"bar': 1 }`},
		{`handles map keys with backticks`, []any{map[string]any{"foo`bar": 1}}, "{ 'foo`bar': 1 }"},
		{`handles map keys with surrounding quotes`, []any{map[string]any{"'foo bar'": 1}}, `{ '\'foo bar\'': 1 }`},
		{`handles maps within maps`, []any{map[string]any{"foo": map[string]any{}}}, `{ foo: {} }`},
		{`handles slices within maps`, []any{map[string]any{"foo": []any{}}}, `{ foo: [] }`},
		{`handles maps within slices`, []any{[]any{map[string]any{}}}, `[ {} ]`},
		{`handles multiple arguments`, []any{1, "foo", map[string]any{"foo": "bar"}}, `1 'foo' { foo: 'bar' }`},
	} {
		if got := formatConsoleLogMsg(tc.in); got != tc.want {
			t.Errorf("%s: formatConsoleLogMsg(...) = %q, want %q", tc.name, got, tc.want)
		}
	}
}
