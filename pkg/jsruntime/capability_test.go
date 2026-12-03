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
	"errors"
	"reflect"
	"strings"
	"testing"
)

// The design's central claim is that a capability not granted is absent, not
// stubbed. These tests pin it. A stubbed-but-throwing implementation would
// pass a careless test — "a call fails, good enough" — while breaking the
// design: shadowing a name goja does not have CREATES it, so `typeof` is the
// one probe that tells an absent global from a present stub, and both are
// asserted here.

// TestCapabilityNotGrantedIsAbsent would catch a binding that stubs an
// ungranted capability (typeof would stop reporting "undefined", the
// ReferenceError would turn into a named host error), and a runner that
// grants something by default (the typeof row for that global would say
// otherwise).
func TestCapabilityNotGrantedIsAbsent(t *testing.T) {
	r := New()

	// typeof is the probe: an absent global reports "undefined", a stub
	// (bound to a throwing function) reports "function" or "object".
	p, err := Compile("caps.js",
		"return [typeof msg, typeof console, typeof cache, typeof protobuf].join(',');")
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Run(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "undefined,undefined,undefined,undefined"; got != want {
		t.Fatalf("a runner built with no options grants nothing; typeof says %v, want %v", got, want)
	}

	// Reaching for one is an ordinary ReferenceError the caller receives
	// as an error — not a stub's named host error — and it points at the
	// line the user wrote, not one the wrap added.
	p, err = Compile("caps.js", "var a = 1;\nvar b = 2;\nvar c = 3;\nreturn cache;\n")
	if err != nil {
		t.Fatal(err)
	}
	_, err = r.Run(context.Background(), p, nil)
	if err == nil {
		t.Fatal("reaching for an ungranted global must error; it returned")
	}
	var se *ScriptError
	if !errors.As(err, &se) {
		t.Fatalf("reaching for an ungranted global must be the script's own ReferenceError, got %T: %v", err, err)
	}
	if !strings.Contains(err.Error(), "ReferenceError") {
		t.Fatalf("want a ReferenceError, got: %v", err)
	}
	if se.Line() != 4 {
		t.Fatalf("ReferenceError must point at the user's line 4, got Line()=%d", se.Line())
	}
}

// TestGrantedCacheIsReachable would catch a runner that lists "cache" in
// Granted() but never wires the binding, and a WithCache that grants the
// name but not the object (typeof must say "object", and set/get must
// actually reach the cache the option carried).
func TestGrantedCacheIsReachable(t *testing.T) {
	c := &memCache{m: map[string]any{}}
	r := New(WithCache(c))
	p, err := Compile("caps.js",
		`cache.set("k", 42); return [typeof cache, typeof cache.set, cache.get("k")].join(',');`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Run(context.Background(), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "object,function,42"; got != want {
		t.Fatalf("WithCache grants a working cache; got %v, want %v", got, want)
	}
}

// TestGranted would catch a Granted() that reports capabilities in a
// different order than they were granted, one that reports anything not
// granted (a capability granted by default is the bug this method exists to
// expose), or one that hands out the internal slice so a caller's mutation
// forges the next read.
func TestGranted(t *testing.T) {
	if g := New().Granted(); len(g) != 0 {
		t.Fatalf("a runner built with no options grants nothing; Granted() = %v", g)
	}

	l := &recordingLogger{}
	c := &memCache{m: map[string]any{}}
	r := New(WithNodeRED(l), WithCache(c), WithProtobuf())
	want := []string{"nodered", "cache", "protobuf"}
	if g := r.Granted(); !reflect.DeepEqual(g, want) {
		t.Fatalf("Granted() = %v, want %v (grant order)", g, want)
	}

	// Granted returns a copy: clobbering it must not change the next read.
	g := r.Granted()
	g[0] = "forged"
	if g = r.Granted(); !reflect.DeepEqual(g, want) {
		t.Fatalf("Granted() must return a copy; after mutating a result it reported %v", g)
	}
}

// TestNodeREDGrantWiresConsoleAndMsg would catch a WithNodeRED that grants
// the name but leaves console or msg unwired — the two halves of the grant
// must arrive together, and console output must reach the logger the
// option carried.
func TestNodeREDGrantWiresConsoleAndMsg(t *testing.T) {
	l := &recordingLogger{}
	r := New(WithNodeRED(l))
	p, err := Compile("caps.js", `console.log("hello"); return msg.payload;`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.Run(context.Background(), p, map[string]any{"payload": "carried"})
	if err != nil {
		t.Fatal(err)
	}
	if got != "carried" {
		t.Fatalf("the granted msg global must carry the message; returned %v, want %q", got, "carried")
	}
	if !l.recorded(Info, "hello") {
		t.Fatalf("console.log must reach the logger the grant carried; recorded %v", l.lines)
	}
}

// memCache is an in-memory cache.Cache for the capability tests.
type memCache struct{ m map[string]any }

func (c *memCache) Set(_ context.Context, key string, value any) error {
	c.m[key] = value
	return nil
}

func (c *memCache) Get(_ context.Context, key string) (any, bool) {
	v, ok := c.m[key]
	return v, ok
}

func (c *memCache) Delete(_ context.Context, key string) error {
	delete(c.m, key)
	return nil
}

func (c *memCache) Close() error { return nil }

// recordingLogger records what a script's console calls reached, by level.
type recordingLogger struct {
	lines []levelLine
}

type level int

const (
	Debug level = iota
	Info
	Warn
	Error
)

type levelLine struct {
	lvl  level
	line string
}

func (l *recordingLogger) record(lvl level, line string) {
	l.lines = append(l.lines, levelLine{lvl, line})
}
func (l *recordingLogger) Debug(s string) { l.record(Debug, s) }
func (l *recordingLogger) Info(s string)  { l.record(Info, s) }
func (l *recordingLogger) Warn(s string)  { l.record(Warn, s) }
func (l *recordingLogger) Error(s string) {
	l.record(Error, s)
}

func (l *recordingLogger) recorded(lvl level, substr string) bool {
	for _, ll := range l.lines {
		if ll.lvl == lvl && strings.Contains(ll.line, substr) {
			return true
		}
	}
	return false
}
