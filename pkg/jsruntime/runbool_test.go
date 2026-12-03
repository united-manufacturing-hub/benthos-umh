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
	"testing"
)

// TestRunBoolEngineTruthiness pins that RunBool reports truthiness as the
// JavaScript engine computes it, not as Go would.
//
// It would catch a RunBool reimplemented over Export (a Go-side truthiness
// check disagrees with the engine on the first empty array it meets: goja's
// (*Object).ToBoolean() returns true unconditionally — value.go:722-724 —
// while an empty array exports to an empty Go slice, which Go calls false),
// and any future edit that makes RunBool special-case a value instead of
// asking the engine.
//
// Every expectation below was produced by running the same expression
// through the pinned goja directly (vm.RunScript; the throwaway program is
// recorded in the PR) and asking the returned value for ToBoolean(), not
// written from memory about JS semantics. Two notes from that run that the
// table encodes: [] is TRUE in the engine — the disagreement this test
// exists for — and a bare {} as a program is an empty block statement, not
// an object literal (it exports to nil), so the object case is written
// ({}).
func TestRunBoolEngineTruthiness(t *testing.T) {
	cases := []struct {
		src  string
		want bool
	}{
		{"[]", true},         // the empty array: true in JS, false in a Go-side check
		{"[0]", true},        // any array is true in JS, whatever it holds
		{`""`, false},        // the empty string is falsy...
		{`"0"`, true},        // ...but "0" is a non-empty string: truthy
		{"0", false},         // zero is falsy
		{"null", false},      // null is falsy
		{"undefined", false}, // undefined is falsy
		{"({})", true},       // any object is truthy (parenthesised: a bare {} is a block)
	}
	r := New()
	for _, tc := range cases {
		p, err := CompileExpression("truthy.js", tc.src)
		if err != nil {
			t.Fatalf("CompileExpression(%q): %v", tc.src, err)
		}
		got, err := r.RunBool(context.Background(), p, nil)
		if err != nil {
			t.Fatalf("RunBool(%q): %v", tc.src, err)
		}
		if got != tc.want {
			t.Errorf("RunBool(%q) = %v, want %v (as the engine computes it)", tc.src, got, tc.want)
		}
	}

	// The disagreement, made visible on one program: the same expression
	// exports to an empty Go slice — the value a Go-side check would have
	// called false — while the engine says true.
	p, err := CompileExpression("truthy.js", "[]")
	if err != nil {
		t.Fatal(err)
	}
	v, err := r.Run(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	arr, ok := v.([]any)
	if !ok || len(arr) != 0 {
		t.Fatalf("[] must export to an empty Go slice, got %#v", v)
	}
	got, err := r.RunBool(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != true {
		t.Fatalf("the engine calls [] true; RunBool said %v", got)
	}
}
