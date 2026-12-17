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
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"
)

// A JavaScript number holds an integer exactly only up to 2^53−1. Above it,
// goja rounds without an error: 2^53+1 reads as 2^53, and a wait_until can
// pass on a value the machine does not hold. These tests pin that a 64-bit
// integer crosses the script boundary exactly, as a BigInt, in both
// directions, or is refused.

const (
	twoTo53Plus1 = "9007199254740993" // the first integer a JavaScript number rounds
	maxUint64    = "18446744073709551615"
)

func bigInt(t *testing.T, digits string) *big.Int {
	t.Helper()
	n, ok := new(big.Int).SetString(digits, 10)
	if !ok {
		t.Fatalf("%q is not an integer", digits)
	}
	return n
}

// A binding returns a 64-bit integer type as a *big.Int, and the script sees
// the exact value as a BigInt, in a read and in a wait_until predicate.
func TestRead_A64BitIntegerCrossesExactlyAsABigInt(t *testing.T) {
	for _, digits := range []string{twoTo53Plus1, fmt.Sprint(int64(math.MaxInt64)), maxUint64, "-" + twoTo53Plus1, "5"} {
		t.Run(digits, func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Total": bigInt(t, digits)}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = fmt.Sprintf(`
					const v = opcua.read({nodeId: "Total"});
					if (typeof v !== "bigint" || v !== %[1]sn) {
						return opcua.error_persistent("read saw " + typeof v + " " + v);
					}
					const w = opcua.wait_until({nodeId: "Total"}, x => x === %[1]sn, 1000);
					if (w !== %[1]sn) { return opcua.error_persistent("wait_until returned " + w); }
					return opcua.success({});
				`, digits)
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Delivered {
				t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
			}
		})
	}
}

// An int64 or uint64 beyond ±(2^53−1) from a binding is refused, not
// rounded: the binding broke the rule that a 64-bit integer type is a
// *big.Int, and the script would otherwise see a different number than the
// machine holds. Inside the range, an int64 is a plain number.
func TestRead_AWideGoIntegerFromABindingIsRefused(t *testing.T) {
	for _, v := range []any{
		int64(1 << 53), int64(-(1 << 53)), int64(math.MaxInt64), uint64(math.MaxUint64),
		[]any{int64(1), int64(math.MaxInt64)},
		wideTag(math.MaxInt64), uintptr(1 << 53),
	} {
		t.Run(fmt.Sprintf("%T %v", v, v), func(t *testing.T) {
			b := &fakeBinding{values: map[string]any{"Total": v}}
			engine := newTestEngine(t, b, func(c *Config) {
				c.Script = `opcua.read({nodeId: "Total"}); return opcua.success({});`
			})
			res := engine.Run(t.Context(), map[string]any{})
			if res.Outcome != Persistent {
				t.Fatalf("outcome %v, err %v: a wide Go integer must be refused", res.Outcome, res.Err)
			}
			if !strings.Contains(res.Err.Error(), "a binding returns a 64-bit integer type as a *big.Int") {
				t.Fatalf("Err does not name the rule the binding broke: %v", res.Err)
			}
		})
	}

	t.Run("the refusal names the type the binding returned", func(t *testing.T) {
		b := &fakeBinding{values: map[string]any{"Total": wideTag(math.MaxInt64)}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `opcua.read({nodeId: "Total"}); return opcua.success({});`
		})
		res := engine.Run(t.Context(), map[string]any{})
		if res.Err == nil || !strings.Contains(res.Err.Error(), "as a Go handshake.wideTag") {
			t.Fatalf("Err does not name the binding's type: %v", res.Err)
		}
	})

	t.Run("the largest safe integer is a number", func(t *testing.T) {
		b := &fakeBinding{values: map[string]any{"Count": int64(maxSafeInteger)}}
		engine := newTestEngine(t, b, func(c *Config) {
			c.Script = `
				const v = opcua.read({nodeId: "Count"});
				if (typeof v !== "number" || v !== 9007199254740991) {
					return opcua.error_persistent("read saw " + typeof v + " " + v);
				}
				return opcua.success({});
			`
		})
		if res := engine.Run(t.Context(), map[string]any{}); res.Outcome != Delivered {
			t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
		}
	})
}

// wideTag is a named integer type, held to the same range as int64.
type wideTag int64

// A wide Go integer the binding returns into a wait_until is refused like a
// read's, and the predicate never sees a rounded value. Inside onError the
// refusal is the cleanup's failure, so the run is persistent.
func TestWaitUntil_AWideGoIntegerFromABindingIsRefused(t *testing.T) {
	b := &fakeBinding{values: map[string]any{"Total": int64(math.MaxInt64)}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `opcua.wait_until({nodeId: "Total"}, v => true, 1000); return opcua.success({});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !strings.Contains(res.Err.Error(), "as a *big.Int") {
		t.Fatalf("outcome %v, err %v: a wide Go integer must be refused", res.Outcome, res.Err)
	}

	cleanup := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.error_transient("busy");`
		c.OnError = `try { opcua.wait_until({nodeId: "Total"}, v => true, 1000); } catch (e) { }`
		c.MaxOnErrorRuntime = 5 * time.Second
	})
	res = cleanup.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent {
		t.Fatalf("outcome %v, cleanupErr %v: a refused value in onError leaves the machine unknown", res.Outcome, res.CleanupErr)
	}
}

// call_method's inputs and outputs follow the same rules as write and read:
// a BigInt input reaches the binding exactly, a *big.Int output reaches the
// script as a BigInt, and a wide Go integer output is refused.
func TestCallMethod_A64BitIntegerCrossesBothWaysExactly(t *testing.T) {
	c := &fakeCaller{fakeBinding: fakeBinding{values: map[string]any{}}, outputs: []any{bigInt(t, maxUint64)}}
	engine := newTestEngine(t, c, func(cfg *Config) {
		cfg.Script = fmt.Sprintf(`
			const out = opcua.call_method({nodeId: "Recipe"}, [9223372036854775807n]);
			if (out[0] !== %sn) { return opcua.error_persistent("call returned " + out[0]); }
			return opcua.success({});
		`, maxUint64)
	})
	res := engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	c.mu.Lock()
	in := c.lastCall
	c.mu.Unlock()
	if n, ok := in[0].(*big.Int); !ok || n.String() != fmt.Sprint(int64(math.MaxInt64)) {
		t.Fatalf("the method was given %#v, want the exact *big.Int", in[0])
	}

	c.outputs = []any{uint64(math.MaxUint64)}
	res = engine.Run(t.Context(), map[string]any{})
	if res.Outcome != Persistent || !strings.Contains(res.Err.Error(), "as a *big.Int") {
		t.Fatalf("outcome %v, err %v: a wide Go integer output must be refused", res.Outcome, res.Err)
	}
}

// A message carries no type, so its size decides: an integer inside
// ±(2^53−1) is a number, a larger one a BigInt, whether it arrives as a
// json.Number or as a Go integer.
func TestRun_AWideIntegerInTheMessageCrossesAsABigInt(t *testing.T) {
	msg := map[string]any{
		"plus1":   json.Number(twoTo53Plus1),
		"maxU64":  json.Number(maxUint64), // beyond int64 too
		"maxI64":  json.Number(fmt.Sprint(int64(math.MaxInt64))),
		"goInt":   int64(math.MaxInt64),
		"goUint":  uint64(math.MaxUint64),
		"safe":    json.Number("9007199254740991"),
		"float":   json.Number("1.5"),
		"exp":     json.Number("1e3"),
		"negWide": json.Number("-" + twoTo53Plus1),
		"negSafe": json.Number("-9007199254740991"),
		"goNeg":   int64(-(1 << 53)),
		"nested":  []any{map[string]any{"v": json.Number(twoTo53Plus1)}},
		"named":   wideTag(math.MaxInt64),
	}
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = fmt.Sprintf(`
			const want = {
				plus1: %[1]sn, maxU64: %[2]sn, maxI64: 9223372036854775807n,
				goInt: 9223372036854775807n, goUint: %[2]sn, negWide: -%[1]sn,
				safe: 9007199254740991, float: 1.5, exp: 1000,
				negSafe: -9007199254740991, goNeg: -9007199254740992n,
				named: 9223372036854775807n,
			};
			if (msg.nested[0].v !== %[1]sn) {
				return opcua.error_persistent("nested is " + typeof msg.nested[0].v);
			}
			for (const k of Object.keys(want)) {
				if (typeof msg[k] !== typeof want[k] || msg[k] !== want[k]) {
					return opcua.error_persistent(k + " is " + typeof msg[k] + " " + msg[k]);
				}
			}
			return opcua.success({});
		`, twoTo53Plus1, maxUint64)
	})
	res := engine.Run(t.Context(), msg)
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
}

// An integer longer than maxIntegerDigits is not parsed exactly: parsing
// costs time quadratic in its digits. It crosses as its own text, as any
// json.Number does that no Go parser reads as a finite number.
func TestRun_AnIntegerWithTooManyDigitsIsNotParsedExactly(t *testing.T) {
	long := "1" + strings.Repeat("0", 100_000)
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `
			if (typeof msg.n !== "string") { return opcua.error_persistent("n is a " + typeof msg.n); }
			return opcua.success({});
		`
	})
	start := time.Now()
	res := engine.Run(t.Context(), map[string]any{"n": json.Number(long)})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("a %d-digit number held the engine for %v", len(long), took)
	}
}

// A JavaScript number the script hands to success leaves with the Go type
// goja exports, even at ±2^53, where a message's Go integer would become a
// *big.Int: the script's value is already exact.
func TestSuccess_AJavaScriptNumberKeepsItsType(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = `return opcua.success({top: 2 ** 53, bottom: -(2 ** 53)});`
	})
	res := engine.Run(t.Context(), map[string]any{})
	data, _ := res.Data.(map[string]any)
	for _, k := range []string{"top", "bottom"} {
		if _, isBig := data[k].(*big.Int); isBig {
			t.Fatalf("%s left as %#v: a JavaScript number must not become a *big.Int", k, data[k])
		}
	}
}

// A BigInt the script writes reaches the binding as the exact *big.Int,
// including one that came from the message: the value the message carried
// is the value the machine is sent. A BigInt handed to success leaves in
// Result.Data exactly too.
func TestWrite_ABigIntReachesTheBindingExactly(t *testing.T) {
	b := &fakeBinding{values: map[string]any{}}
	engine := newTestEngine(t, b, func(c *Config) {
		c.Script = fmt.Sprintf(`
			opcua.write({nodeId: "Literal"}, %sn);
			opcua.write({nodeId: "MaxInt64"}, 9223372036854775807n);
			opcua.write({nodeId: "FromMsg"}, msg.recipe);
			return opcua.success({recipe: msg.recipe});
		`, maxUint64)
	})
	res := engine.Run(t.Context(), map[string]any{"recipe": json.Number(twoTo53Plus1)})
	if res.Outcome != Delivered {
		t.Fatalf("outcome %v, err %v", res.Outcome, res.Err)
	}
	ops := b.snapshot()
	want := []string{
		"write Literal=" + maxUint64, "write MaxInt64=9223372036854775807", "write FromMsg=" + twoTo53Plus1,
	}
	if !slices.Equal(ops, want) {
		t.Fatalf("the machine was sent %v, want %v", ops, want)
	}
	data, _ := res.Data.(map[string]any)
	if n, ok := data["recipe"].(*big.Int); !ok || n.String() != twoTo53Plus1 {
		t.Fatalf("Result.Data holds %#v, want the exact *big.Int", data["recipe"])
	}
}
