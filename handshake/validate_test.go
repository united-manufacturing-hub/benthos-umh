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
	"strings"
	"testing"
	"time"
)

// namedBinding is the fake machine under another namespace.
type namedBinding struct {
	*fakeBinding
	ns string
}

func (n namedBinding) Namespace() string { return n.ns }

// Run binds the message as msg, so a binding of that name would be replaced
// by the message and the script would find no machine.
func TestNew_RefusesABindingNamedLikeTheMessage(t *testing.T) {
	_, err := New(validConfig(), Binding[string](namedBinding{&fakeBinding{}, "msg"}))
	if err == nil {
		t.Fatal("New accepted a binding whose namespace is msg")
	}
	if !strings.Contains(err.Error(), `"msg"`) {
		t.Errorf("the refusal must name the namespace: %v", err)
	}

	// A JavaScript global would be replaced, or, for undefined, could not
	// be replaced at all.
	for _, ns := range []string{"JSON", "Math", "Object", "undefined", "globalThis"} {
		_, err := New(validConfig(), Binding[string](namedBinding{&fakeBinding{}, ns}))
		if err == nil || !strings.Contains(err.Error(), "JavaScript global") {
			t.Errorf("New accepted a binding whose namespace is the global %s: %v", ns, err)
		}
	}

	cfg := validConfig()
	cfg.Script = `return s7.success({});`
	engine, err := New(cfg, Binding[string](namedBinding{&fakeBinding{}, "s7"}))
	if err != nil {
		t.Fatalf("New refused an ordinary namespace: %v", err)
	}
	if res := engine.Run(t.Context(), map[string]any{}); res.Outcome != Delivered {
		t.Fatalf("outcome %v, want Delivered: %v", res.Outcome, res.Err)
	}
}

// An empty cleanup block needs no budget, and a negative one means
// unbounded too, so its literal waits, of which there are none, are not
// compared with it.
func TestConfig_ValidateAcceptsAnEmptyCleanupWithANegativeBudget(t *testing.T) {
	cfg := validConfig()
	cfg.MaxOnSuccessRuntime = -time.Nanosecond
	cfg.MaxOnErrorRuntime = -time.Nanosecond
	if err := cfg.Validate(); err != nil {
		t.Fatalf("an empty cleanup block with a negative budget was refused: %v", err)
	}

	// A non-empty block still needs a positive budget.
	cfg.OnError = `opcua.write({nodeId: "Apply"}, false);`
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "MaxOnErrorRuntime must be positive") {
		t.Fatalf("a non-empty onError with a negative budget was not refused for it: %v", err)
	}
}

// A getter is read at run time, so its value is the getter's return value,
// not the function that defines it.
func TestConfig_ValidateLeavesAGetterOnTimeoutToRunTime(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"ns=2;s=A": false}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.MaxScriptRuntime = 5 * time.Second
		c.Script = `opcua.wait_until({nodeId: "ns=2;s=A"}, v => v === true, 100,
			{ get onTimeout() { return "persistent"; } });
			return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !strings.Contains(res.Err.Error(), "wait_until timed out") {
		t.Fatalf("a getter returning persistent should time out persistently, got %v: %v", res.Outcome, res.Err)
	}

	// A function-valued option is still refused.
	for _, opt := range []string{
		`onTimeout: function () {}`,
		`onTimeout: () => "persistent"`,
		`onTimeout() { return "persistent"; }`,
	} {
		t.Run(opt, func(t *testing.T) {
			cfg := validConfig()
			cfg.Script = `opcua.wait_until({nodeId: "A"}, v => v, 100, {` + opt + `}); return opcua.success({});`
			if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "a function") {
				t.Fatalf("Validate did not refuse a function onTimeout: %v", err)
			}
		})
	}
}

// A numeric key is the string "1" at run time, which is no option.
func TestConfig_ValidateRefusesANumericOptionKey(t *testing.T) {
	for _, key := range []string{"1", "0x10", "1.5"} {
		t.Run(key, func(t *testing.T) {
			cfg := validConfig()
			cfg.Script = `opcua.wait_until({nodeId: "A"}, v => v, 100, {` + key + `: true}); return opcua.success({});`
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "unknown option") {
				t.Fatalf("Validate did not refuse the option key %s: %v", key, err)
			}
		})
	}

	// A computed key is still left to run time.
	cfg := validConfig()
	cfg.Script = `const k = "pollMs"; opcua.wait_until({nodeId: "A"}, v => v, 100, {[k]: 10}); return opcua.success({});`
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate refused a computed key: %v", err)
	}
}

// A fractional literal counts as the wait it is at run time, so 1.5ms does
// not fit a 1ms budget.
func TestConfig_ValidateCountsAFractionalLiteralWaitInFull(t *testing.T) {
	cfg := validConfig()
	cfg.MaxScriptRuntime = time.Millisecond
	cfg.Script = `opcua.wait_until({nodeId: "A"}, v => v, 1.5); return opcua.success({});`
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "literal wait_until timeouts") {
		t.Fatalf("a 1.5ms literal wait fit a 1ms budget: %v", err)
	}

	cfg.Script = `opcua.wait_until({nodeId: "A"}, v => v, 1); return opcua.success({});`
	if err := cfg.Validate(); err != nil {
		t.Fatalf("a 1ms literal wait did not fit a 1ms budget: %v", err)
	}
}

// onTimeout is checked by its last property, which is the one the run sees:
// a later property replaces an earlier one. A computed key or a spread after
// it could replace it too, so then the check is left to run time.
func TestConfig_ValidateChecksTheEffectiveOnTimeout(t *testing.T) {
	for _, tc := range []struct {
		opts string
		want string // "" when Validate accepts the options
	}{
		{`onTimeout() {}, onTimeout: "transient"`, ""},
		{`onTimeout: "transient", onTimeout() {}`, "a function"},
		{`onTimeout: "transient", onTimeout: "persitent"`, "persitent"},
		{`onTimeout() {}, [k]: "transient"`, ""},
		{`onTimeout() {}, ...o`, ""},
		{`[k]: "transient", onTimeout() {}`, "a function"},
		{`...o, onTimeout() {}`, "a function"},
	} {
		t.Run(tc.opts, func(t *testing.T) {
			cfg := validConfig()
			cfg.Script = `const k = "onTimeout", o = {};
				opcua.wait_until({nodeId: "A"}, v => v, 100, {` + tc.opts + `}); return opcua.success({});`
			err := cfg.Validate()
			if tc.want == "" && err != nil {
				t.Fatalf("Validate refused options the run accepts: %v", err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("Validate did not refuse the effective onTimeout with %q: %v", tc.want, err)
			}
		})
	}
}
