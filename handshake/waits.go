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

package handshake

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"time"

	"github.com/dop251/goja/ast"
	"github.com/dop251/goja/file"
	"github.com/dop251/goja/token"
)

const (
	// maxLiteralWait is what literalWaitTotal reports for a literal, or a
	// sum, that a Duration cannot hold. It is larger than any budget, so it
	// always loses the comparison it exists for.
	maxLiteralWait = time.Duration(math.MaxInt64)
	// maxLiteralMillis is the largest millisecond literal that converts to a
	// Duration without overflowing.
	maxLiteralMillis = float64(maxLiteralWait / time.Millisecond)
)

// literalWaitTotal returns the sum of the literal timeouts of every
// wait_until call site in the tree, read from the parsed block and
// ignoring control flow. compileBlocks compares it with a block's budget
// as an early, friendly error; the run-time clamp (clampWait) is what
// holds a run inside the budget. The sum errs in both directions: waits
// in branches that cannot all run are added, so a script whose worst
// case fits can be refused, and a wait in a loop, a helper called more
// than once, or a computed timeout counts once or as nothing, so a
// script that does not fit can pass.
//
// A call counts when its callee is named wait_until -- bare,
// opcua.wait_until, opcua["wait_until"], or an optional call of either
// -- matched by name alone, so a script's own wait_until method counts
// too. A timeout counts when it is a number literal, with or without a
// unary plus; anything else is computed, a person's to check. A call
// without a literal timeout counts as nothing here; a missing timeout
// is refused when the wait runs (newWait). The sum saturates at
// maxLiteralWait rather than wrapping.
func literalWaitTotal(tree *ast.Program) time.Duration {
	total := time.Duration(0)
	for _, call := range waitCalls(tree) {
		if len(call.ArgumentList) < 3 {
			continue
		}
		ms, ok := literalMillis(call.ArgumentList[2])
		if !ok {
			continue
		}
		if ms >= maxLiteralMillis {
			return maxLiteralWait
		}
		// The run-time conversion, so a fractional literal such as 1.5
		// counts as the 1.5ms the wait will take, not 1ms.
		d := millis(ms)
		if total > maxLiteralWait-d {
			return maxLiteralWait
		}
		total += d
	}
	return total
}

// waitCalls returns every call to wait_until in the tree, each once.
func waitCalls(tree *ast.Program) []*ast.CallExpression {
	var calls []*ast.CallExpression
	seen := map[*ast.CallExpression]bool{}
	walk(reflect.ValueOf(tree), map[visited]bool{}, func(call *ast.CallExpression) {
		// walk descends into each node once, so this only guards the
		// list against a call that walk might one day report twice.
		if !seen[call] && calleeName(call.Callee) == "wait_until" {
			seen[call] = true
			calls = append(calls, call)
		}
	})
	return calls
}

// walk visits every call expression under v. goja's ast package has no
// walker, and a hand-written one would have to list every node type; the
// nodes are plain structs, slices and interfaces, so reflection reaches all
// of them. The source file is skipped: it holds text, not nodes.
//
// A node can be reached more than once: a function's DeclarationList holds
// its var declarations a second time, beside its body. Each pointer is
// descended into once (seen), so a script of nested functions is walked in
// time linear in its size rather than once per path to each node.
func walk(v reflect.Value, seen map[visited]bool, visit func(*ast.CallExpression)) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			walk(v.Elem(), seen, visit)
		}
	case reflect.Pointer:
		if v.IsNil() || v.Type() == reflect.TypeFor[*file.File]() {
			return
		}
		key := visited{typ: v.Type(), addr: v.Pointer()}
		if seen[key] {
			return
		}
		seen[key] = true
		if call, ok := v.Interface().(*ast.CallExpression); ok {
			visit(call)
		}
		walk(v.Elem(), seen, visit)
	case reflect.Struct:
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				walk(v.Field(i), seen, visit)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			walk(v.Index(i), seen, visit)
		}
	default:
	}
}

// visited is one pointer walk has descended into. The type is part of the
// key because a struct and its first field share an address.
type visited struct {
	typ  reflect.Type
	addr uintptr
}

// calleeName is the name a call is made by: the property of a dot
// expression, a string literal in brackets (opcua["wait_until"]), or a bare
// identifier. An optional call or chain (opcua.wait_until?.(...),
// opcua?.wait_until(...)) is named by the callee it wraps. Anything else has
// no name to match.
func calleeName(callee ast.Expression) string {
	switch c := callee.(type) {
	case *ast.DotExpression:
		return string(c.Identifier.Name)
	case *ast.BracketExpression:
		if s, ok := c.Member.(*ast.StringLiteral); ok {
			return string(s.Value)
		}
		return ""
	case *ast.Identifier:
		return string(c.Name)
	case *ast.Optional:
		return calleeName(c.Expression)
	case *ast.OptionalChain:
		return calleeName(c.Expression)
	default:
		return ""
	}
}

// literalMillis reads a number literal, or one with a unary plus, which is
// applied to a literal rather than computed from one. Every spelling of a
// plain number (5000, 5e3, .5e4, 0x1388, 5_000) reaches the parser as the
// same value, so none of them slips past as computed.
func literalMillis(arg ast.Expression) (float64, bool) {
	if u, ok := arg.(*ast.UnaryExpression); ok && u.Operator == token.PLUS && !u.Postfix {
		arg = u.Operand
	}
	n, ok := arg.(*ast.NumberLiteral)
	if !ok {
		return 0, false
	}
	switch v := n.Value.(type) {
	case int64:
		return float64(v), v >= 0
	case float64:
		return v, v >= 0 && !math.IsNaN(v)
	default:
		return 0, false
	}
}

// checkWaitOptions refuses, at deploy time, a wait_until whose literal
// options object names an option it does not take or an onTimeout value
// other than "transient" or "persistent". It applies the same rules
// waitUntil applies at run time (waitOptions); a computed key or value is
// left to that check.
//
// onTimeout is checked by its last property in source order, because a
// later property replaces an earlier one: {onTimeout() {}, onTimeout:
// "transient"} runs with "transient". A computed key or a spread after it
// could replace it too, so then it is left to the run-time check.
func checkWaitOptions(tree *ast.Program) error {
	for _, call := range waitCalls(tree) {
		if len(call.ArgumentList) < 4 {
			continue
		}
		opts, ok := call.ArgumentList[3].(*ast.ObjectLiteral)
		if !ok {
			continue
		}
		onTimeout, known, err := lastOnTimeout(opts)
		if err != nil {
			return err
		}
		if known {
			if err := checkOnTimeoutLiteral(onTimeout); err != nil {
				return err
			}
		}
	}
	return nil
}

// lastOnTimeout refuses a property an options literal may not name and
// returns the value of its last onTimeout property. known is false when it
// names none, or when a computed key or a spread after it could replace it.
func lastOnTimeout(opts *ast.ObjectLiteral) (ast.Expression, bool, error) {
	var onTimeout ast.Expression
	named, replaced := false, false
	for _, prop := range opts.Value {
		p := readOptionProp(prop)
		switch {
		case p.computed:
			replaced = named
		case p.plain:
			if err := waitOptionKey(p.key); err != nil {
				return nil, false, err
			}
			if p.key == "onTimeout" {
				onTimeout, named, replaced = p.value, true, false
			}
		}
	}
	return onTimeout, named && !replaced, nil
}

// An optionProp is one property of a wait_until options literal, as
// Validate reads it.
type optionProp struct {
	key      string
	value    ast.Expression // nil for a getter or a setter
	plain    bool           // key is the property's run-time key
	computed bool           // a computed key or a spread, known only at run time
}

// readOptionProp reads one property of an options literal. A key that is
// neither a name, a string nor a number is neither plain nor computed, and
// names no option.
func readOptionProp(prop ast.Property) optionProp {
	switch p := prop.(type) {
	case *ast.PropertyKeyed:
		if p.Computed {
			return optionProp{computed: true}
		}
		var key string
		switch k := p.Key.(type) {
		case *ast.StringLiteral:
			key = string(k.Value)
		case *ast.NumberLiteral:
			// {1: true} has the key "1" at run time, which is no option,
			// so it is refused here too.
			key = numberKey(k)
		default:
			return optionProp{}
		}
		// A getter or setter is not the option's value: run time reads the
		// property, which is whatever the getter returns, so its value is
		// left to the run-time check. A method, onTimeout() {}, is a
		// function value.
		var value ast.Expression
		if p.Kind == ast.PropertyKindValue || p.Kind == ast.PropertyKindMethod {
			value = p.Value
		}
		return optionProp{key: key, value: value, plain: true}
	case *ast.PropertyShort:
		return optionProp{key: string(p.Name.Name), plain: true}
	default:
		// A spread, ...opts.
		return optionProp{computed: true}
	}
}

// numberKey renders a number literal used as a property key as the key it
// is at run time where that is plain, such as 0x10 as "16", and as the
// literal otherwise. Either way it names no option.
func numberKey(n *ast.NumberLiteral) string {
	if v, ok := n.Value.(int64); ok {
		return strconv.FormatInt(v, 10)
	}
	return n.Literal
}

// checkOnTimeoutLiteral refuses an onTimeout value that is a literal and
// cannot be "transient" or "persistent": a string literal with another
// text, or a literal that is no string at all, such as true or 1. null
// keeps the default, and a computed value, such as msg.mode, is left to the
// run-time check.
func checkOnTimeoutLiteral(value ast.Expression) error {
	var kind string
	switch v := value.(type) {
	case *ast.StringLiteral:
		_, err := onTimeoutValue(string(v.Value))
		return err
	case *ast.BooleanLiteral:
		kind = "a boolean"
	case *ast.NumberLiteral:
		kind = "a number"
	case *ast.ObjectLiteral:
		kind = "an object"
	case *ast.ArrayLiteral:
		kind = "an array"
	case *ast.RegExpLiteral:
		kind = "a regular expression"
	case *ast.FunctionLiteral, *ast.ArrowFunctionLiteral:
		kind = "a function"
	default:
		return nil
	}
	return fmt.Errorf(`was given onTimeout as %s: it must be "transient" or "persistent"`, kind)
}
