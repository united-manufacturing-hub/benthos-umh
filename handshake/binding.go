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
	"context"
	"errors"
)

// A Binding is one industrial protocol: it says what an address is and performs the
// read, write and call a script can ask for. UnifiedAddress is the slot the protocol's
// own address type fills, so one API spans OPC UA, S7 and the rest while each keeps its
// own notation. Implementations need not be safe for concurrent use.
type Binding[UnifiedAddress any] interface {
	// Namespace is the protocol's own word, as a script writes it: the prefix on read,
	// write and wait_until. A script is written against one machine in that machine's
	// vocabulary, so the engine takes the word from the binding and from nowhere else.
	Namespace() string

	// ParseAddress checks the shape of an address a script passed and returns it in this
	// binding's own form. raw is plain data, a copy of the address object the script
	// passed, as Write receives its value: never a live JavaScript object, and a value
	// in it that cannot cross is a TypeError before the binding is asked. The engine
	// parses once per read, write, call_method and wait_until, so it must be cheap and
	// deterministic: no I/O, no lock another goroutine can hold, and the same raw
	// address always gives the same result.
	ParseAddress(raw map[string]any) (UnifiedAddress, error)

	// Read, Write and Call return promptly once ctx is done, and do not send
	// a request to the machine after it is. The engine's deadline holds only
	// as far as the binding honors ctx. The error they return then should
	// wrap ctx.Err(): the engine names the operation a deadline cut off only
	// when it does.
	//
	// Inside wait_until, a read error counts as the wait running out only
	// when the wait's end has passed, the run itself still has time, and
	// the error wraps ctx.Err() (context.DeadlineExceeded) and does not wrap
	// ErrPersistent. An error that wraps ErrPersistent is a binding fault
	// however late it came. So is a transport's own deadline error that
	// does not wrap ctx.Err(), such as os.ErrDeadlineExceeded from a socket
	// deadline set from ctx: wrap ctx.Err() to have it count as the wait
	// running out.
	//
	// Read returns what the machine currently holds for one address.
	Read(ctx context.Context, address UnifiedAddress) (ReadResponse, error)

	// Write sends one value to one address, and returns nil only when the machine
	// accepted it. The value is a copy of the plain data the script passed, never a
	// live JavaScript object: nil, a bool, a string, an int64 or a float64 (a
	// JavaScript number), a *big.Int (a BigInt), a time.Time (a Date), a
	// map[string]any (a plain object) or a []any (an array), nested as deeply as
	// the script built it. A value goja exports as plain data keeps its exported
	// shape: a Symbol is its description string, a Map a []any of [key, value]
	// pairs, a Set a []any of its values, a RegExp, an Error, a WeakMap, a WeakSet,
	// a DataView or a boxed String an empty map, an invalid Date nil, and a typed
	// array a []any of its elements in the array's element Go type (uint8, the raw
	// uint16 bits of a Float16Array, the int64 of a BigInt64Array), except that a
	// Float32Array element is a float64 with the float32's shortest decimal. A
	// binding that needs a scalar refuses a map or a slice. A function, a Promise,
	// a Proxy, an ArrayBuffer, a value that contains itself or one whose copy is
	// too large or too deep is refused as a TypeError before the machine is asked.
	//
	// A JavaScript number beyond ±(2^53−1) may already be rounded, and goja
	// exports a whole number as an int64: a message's 9007199254740993.0 arrives
	// as int64(9007199254740992). A binding writing to a 64-bit integer type
	// therefore refuses an int64 or a float64 beyond that range as ErrPersistent,
	// and takes a *big.Int, which the script writes as a BigInt. A binding
	// writing to a floating-point type (REAL, LREAL) takes a float64, an int64 (a
	// whole number) or a *big.Int (a message integer beyond that range written in
	// plain digits), and applies no range refusal: a float is rounded anyway. The
	// engine cannot refuse either: only the binding knows the target type.
	Write(ctx context.Context, address UnifiedAddress, value any) error

	// Describe renders an address for an error message, in the binding's own notation.
	Describe(address UnifiedAddress) string
}

// A Caller is a binding whose protocol has callable addresses, such as OPC UA methods.
// The engine asks for it and offers call_method only when it is there, so a protocol
// without methods implements nothing rather than a method that always refuses.
type Caller[UnifiedAddress any] interface {
	// Call invokes the method at address with inputs, and returns nil only when
	// the machine ran it. Each input is a value as Write receives: a copy of
	// what the script passed, in goja's export shapes. inputs is nil when the
	// script passed none, and a refused input is a TypeError before the machine
	// is asked.
	Call(ctx context.Context, address UnifiedAddress, inputs []any) (CallResponse, error)
}

// waitKey marks the context of a read that wait_until sends.
type waitKey struct{}

// InWait reports whether ctx is that of a read wait_until sends, rather
// than one opcua.read sends. A wait passes every value it reads to the
// script's check, and confirms on the first that passes, so a binding whose
// address can ask for a value under a non-Good quality must refuse that
// address here: the check would otherwise confirm from a reading the
// machine did not stand behind.
func InWait(ctx context.Context) bool {
	inWait, _ := ctx.Value(waitKey{}).(bool)
	return inWait
}

// A ReadResponse is what one machine answered to one read. It is a struct, not a
// bare value, so a binding with more to say has somewhere to put it.
type ReadResponse struct {
	// Value is what the machine holds, in Go's own types: bool, int64, float32,
	// float64, string, *big.Int, or a slice of those for an array tag. A binding that cannot
	// produce one of those reports a persistent fault instead.
	//
	// A 64-bit integer type (LINT, ULINT, LWORD, Int64, UInt64) is a *big.Int for
	// every value, so a script compares it as v === 5n and a tag's JavaScript type
	// does not change with its value. An integer type of up to 32 bits is an int64,
	// which a JavaScript number holds exactly. The engine refuses an int64 or uint64
	// beyond ±(2^53−1), because the script would see it rounded. A REAL is a
	// float32 and an LREAL a float64. The binding does not widen a REAL itself:
	// the engine gives the script the float64 with the float32's shortest decimal,
	// so a REAL 0.1 reads as 0.1, which a widened 0.10000000149011612 could no
	// longer be told apart from as an LREAL.
	Value any
}

// A CallResponse is what one machine answered to one method call.
type CallResponse struct {
	// Outputs are the method's output arguments, in the order the machine declares
	// them, each one a value in the same sense as ReadResponse.Value.
	Outputs []any
}

// ErrPersistent marks a fault that repeating cannot fix; an error without it is
// treated as transient.
var ErrPersistent = errors.New("fault will not resolve by repeating")

// ErrNoReading marks a read the machine answered without a reading in it: it
// replied, and what it replied holds no value the script may use. An OPC UA
// status outside Good is one; a protocol with no per-value status concept
// never returns it.
//
// It says what the read was, not what to do about it. Inside wait_until it is
// a poll that did not pass, so the wait pauses and reads again; everywhere
// else it changes nothing and the read fails like any other. A binding that
// also marks it ErrPersistent says the condition holds, and then the wait
// ends at once rather than spending its timeout on a reading that will not
// come.
var ErrNoReading = errors.New("the machine answered with no reading")
