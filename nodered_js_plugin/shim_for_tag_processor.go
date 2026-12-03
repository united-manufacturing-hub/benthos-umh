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

// Everything in this file is a temporary shim that exists for exactly one
// reason: tag_processor_plugin still compiles against nodered_js_plugin's
// old binding surface, and it keeps doing so until 5b — the second PR of
// ENG-8199 — moves it onto pkg/jsruntime and deletes this file whole.
//
// nodered_js itself no longer calls anything here: it runs on a
// jsruntime.Runner built in newRunner. Where a shim could delegate into
// pkg/jsruntime it does (SetMetaFromJS); where it cannot, the comment on it
// says why the old code stays. Nothing in this file may gain a caller other
// than tag_processor_plugin or this package's own tests.
package nodered_js_plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/dop251/goja"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/protobuf"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// ConvertMessageToJSObject converts a Benthos message to a
// JavaScript-compatible object with the payload being in the payload field.
//
// Temporary shim for tag_processor (ENG-8199); 5b deletes it together with
// the call sites. It cannot delegate to jsruntime.MessageToJS, which is the
// function nodered_js itself uses now: MessageToJS also merges the message's
// metadata into a "meta" key and can fail on that walk, while this function
// returns the payload alone and never reads metadata. That contract is
// pinned by this package's own tests (Describe "ConvertMessageToJSObject"
// asserts the returned map holds exactly the payload key), and tag_processor
// adds meta itself in its setupMessageForVM. So the old body stays.
func ConvertMessageToJSObject(msg *service.Message) (map[string]any, error) {
	msgBytes, err := msg.AsBytes()
	if err != nil {
		return nil, fmt.Errorf("failed to convert message to bytes: %w", err)
	}

	var jsondata any
	err = json.Unmarshal(msgBytes, &jsondata)
	if err == nil {
		return map[string]any{
			"payload": jsondata,
		}, nil
	}

	return map[string]any{
		"payload": string(msgBytes),
	}, nil
}

// SetupJSEnvironment sets up the JavaScript VM environment: msg, console,
// cache and protobuf on a runtime the caller owns.
//
// Temporary shim for tag_processor (ENG-8199); 5b replaces the call with a
// jsruntime.Runner and deletes this. It cannot delegate: the equivalent
// binding lives in pkg/jsruntime as (*Runner).bind, which is unexported and
// runs only inside Runner.Run on the runner's own pool, while this must bind
// onto a *goja.Runtime from tag_processor's own pool — and the spec for
// ENG-8199 freezes jsruntime's exported surface, so the package cannot grow
// a Bind for the one PR this survives. The old code stays, once, here.
func (u *NodeREDJSProcessor) SetupJSEnvironment(ctx context.Context, vm *goja.Runtime, jsMsg map[string]any) error {
	err := vm.Set("msg", jsMsg)
	if err != nil {
		return fmt.Errorf("failed to set message in JS environment: %w", err)
	}

	err = u.setupConsole(vm)
	if err != nil {
		return fmt.Errorf("failed to set console in JS environment: %w", err)
	}

	err = u.setupCache(ctx, vm)
	if err != nil {
		return fmt.Errorf("failed to set cache in JS environment: %w", err)
	}

	err = u.setupProtobuf(vm)
	if err != nil {
		return fmt.Errorf("failed to set protobuf in JS environment: %w", err)
	}

	return nil
}

// setupConsole, setupCache and setupProtobuf are the halves of the
// SetupJSEnvironment shim above and go when it goes (5b, ENG-8199). They are
// byte-for-byte the bindings pkg/jsruntime now owns; they stay only because
// that package's bind is unexported (see SetupJSEnvironment).

func (u *NodeREDJSProcessor) setupConsole(vm *goja.Runtime) error {
	console := map[string]any{
		"debug": func(data ...any) { u.logger.Debug(FormatConsoleLogMsg(data)) },
		"log":   func(data ...any) { u.logger.Info(FormatConsoleLogMsg(data)) },
		"info":  func(data ...any) { u.logger.Info(FormatConsoleLogMsg(data)) },
		"warn":  func(data ...any) { u.logger.Warn(FormatConsoleLogMsg(data)) },
		"error": func(data ...any) { u.logger.Error(FormatConsoleLogMsg(data)) },
	}
	return vm.Set("console", console)
}

func (u *NodeREDJSProcessor) setupCache(ctx context.Context, vm *goja.Runtime) error {
	cacheObj := map[string]any{
		"set": func(key string, value any) {
			err := u.cache.Set(ctx, key, value)
			if err != nil {
				u.logger.Errorf("cache.set failed: %v", err)
			}
		},
		"get": func(key string) any {
			v, ok := u.cache.Get(ctx, key)
			if !ok {
				u.logger.Errorf("cache.get: key %q not found. Use cache.exists(key) to check before reading.", key)
				return goja.Undefined()
			}
			return v
		},
		"exists": func(key string) bool {
			_, exists := u.cache.Get(ctx, key)
			return exists
		},
		"delete": func(key string) {
			err := u.cache.Delete(ctx, key)
			if err != nil {
				u.logger.Errorf("cache.delete failed: %v", err)
			}
		},
	}
	return vm.Set("cache", cacheObj)
}

// setupProtobuf exposes protobuf.decode/encode to the JS runtime. The functions
// decode/encode against an inline base64 FileDescriptorSet and throw on error
// (goja converts the Go (T, error) return into a throwing JS function). The
// tag_processor shares this environment, so it gets `protobuf` too (ENG-5243).
func (u *NodeREDJSProcessor) setupProtobuf(vm *goja.Runtime) error {
	// Recover any panic into an error: the descriptor set and data are untrusted, and
	// goja does not recover Go panics from native functions, so a panic here would crash
	// the whole process rather than throw a catchable JS error.
	protobufObj := map[string]any{
		"decode": func(dataB64 string, descriptorSetB64 string, msgName string) (_ map[string]any, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("protobuf.decode panicked: %v", r)
				}
			}()
			return protobuf.Decode(dataB64, descriptorSetB64, msgName)
		},
		"encode": func(obj any, descriptorSetB64 string, msgName string) (_ string, err error) {
			defer func() {
				if r := recover(); r != nil {
					err = fmt.Errorf("protobuf.encode panicked: %v", r)
				}
			}()
			return protobuf.Encode(obj, descriptorSetB64, msgName)
		},
	}
	return vm.Set("protobuf", protobufObj)
}

// SetMetaFromJS copies JS meta values onto a service.Message, skipping nil
// top-level values. Maps/slices are JSON-marshaled; other values use fmt %v.
// Kept exported for tag_processor reuse.
//
// Temporary shim for tag_processor (ENG-8199); 5b replaces the call with
// jsruntime.ApplyMeta directly and deletes this. Unlike the rest of this
// file it does delegate — the loop already lives in pkg/jsruntime as
// setMetaFromJS, reached through ApplyMeta — so no second copy of the
// serialization rules survives here. The map wrapper hands ApplyMeta the
// shape it validates (a returned message object with a meta key); on this
// input ApplyMeta cannot error — the outer value is a map by construction
// and meta is a map[string]any by the same construction, the two shapes
// ApplyMeta rejects — so the error is discarded. tag_processor has already
// validated meta before calling, exactly as ApplyMeta would.
func SetMetaFromJS(newMsg *service.Message, meta map[string]any) {
	_ = jsruntime.ApplyMeta(map[string]any{"meta": meta}, newMsg)
}

// FormatConsoleLogMsg joins console arguments the way the plugins always
// have, so log output is byte-identical.
//
// Temporary shim (ENG-8199); 5b deletes it. Its only remaining callers are
// this package's own tests and the setupConsole shim above. It cannot
// delegate: the same function lives in pkg/jsruntime as
// formatConsoleLogMsg, unexported, and that package's exported surface is
// frozen by its spec — so the old copy stays, with the stringify helpers
// below it, for as long as the shim does.
func FormatConsoleLogMsg(data []any) string {
	buf := make([]string, 0, len(data))
	for _, d := range data {
		serialized, err := stringify(d, 0)
		if err != nil {
			// if conversion for the whole object fails fall back to golangs debug print
			// this may happen if the recursion depth limit is reached
			serialized = fmt.Sprintf("%#v", d)
		}
		buf = append(buf, serialized)
	}
	return strings.Join(buf, " ")
}

// isEscapedString, escapeKey, escapeString and stringify serve only
// FormatConsoleLogMsg above and go with it in 5b (ENG-8199). pkg/jsruntime
// owns the copy that runs in production now.

func isEscapedString(data string) bool {
	return !strings.ContainsAny(data, " '\"`\\\n\r\t\b\f")
}

// Return either an escaped version of k if it contains
// any special character or just return plain k
func escapeKey(k string) string {
	if !isEscapedString(k) {
		return escapeString(k)
	}
	return k
}

// escapeString escapes a string for log output, using single quotes for JSON embeddability.
func escapeString(data string) string {
	var builder strings.Builder
	builder.Grow(len(data) + 2 + len(data)/5) // string length + 2 slots for quotes + 20% headroom for escaped characters to avoid additional allocation
	builder.WriteByte('\'')
	for _, r := range data {
		switch r {
		case '\'':
			builder.WriteString(`\'`)
		case '\\':
			builder.WriteString(`\\`)
		case '\n':
			builder.WriteString(`\n`)
		case '\r':
			builder.WriteString(`\r`)
		case '\t':
			builder.WriteString(`\t`)
		case '\b':
			builder.WriteString(`\b`)
		case '\f':
			builder.WriteString(`\f`)
		default:
			builder.WriteRune(r)
		}
	}
	builder.WriteByte('\'')
	return builder.String()
}

// stringify formats objects like NodeJS console.log, optimized for JSON embedding.
func stringify(data any, depth uint8) (string, error) {
	depth++
	if depth == math.MaxUint8 {
		return "", fmt.Errorf("maximum depth reached")
	}
	if data == nil {
		return "null", nil
	}
	if d, ok := data.(string); ok {
		return escapeString(d), nil
	}
	if d, ok := data.(bool); ok {
		return strconv.FormatBool(d), nil
	}
	if d, ok := data.(int); ok {
		return strconv.FormatInt(int64(d), 10), nil
	}
	if d, ok := data.(int8); ok {
		return strconv.FormatInt(int64(d), 10), nil
	}
	if d, ok := data.(int16); ok {
		return strconv.FormatInt(int64(d), 10), nil
	}
	if d, ok := data.(int32); ok {
		return strconv.FormatInt(int64(d), 10), nil
	}
	if d, ok := data.(int64); ok {
		return strconv.FormatInt(d, 10), nil
	}
	if d, ok := data.(uint); ok {
		return strconv.FormatUint(uint64(d), 10), nil
	}
	if d, ok := data.(uint8); ok {
		return strconv.FormatUint(uint64(d), 10), nil
	}
	if d, ok := data.(uint16); ok {
		return strconv.FormatUint(uint64(d), 10), nil
	}
	if d, ok := data.(uint32); ok {
		return strconv.FormatUint(uint64(d), 10), nil
	}
	if d, ok := data.(uint64); ok {
		return strconv.FormatUint(d, 10), nil
	}
	if d, ok := data.(float64); ok {
		if math.IsInf(d, 1) {
			return "Infinity", nil
		}
		if math.IsInf(d, -1) {
			return "-Infinity", nil
		}
		if math.IsNaN(d) {
			return "NaN", nil
		}

		return strconv.FormatFloat(d, 'g', -1, 64), nil
	}
	if d, ok := data.(*big.Int); ok {
		return d.String(), nil // directly return the .String() output without quotes as this is a number
	}
	if d, ok := data.(*big.Float); ok {
		return d.String(), nil // directly return the .String() output without quotes as this is a number
	}
	if err, ok := data.(error); ok {
		return escapeString(err.Error()), nil // go through stringify to properly escape and display the now converted string
	}
	if d, ok := data.(fmt.Stringer); ok {
		return escapeString(d.String()), nil // go through stringify to properly escape and display the now converted string
	}
	if d, ok := data.([]any); ok {
		if len(d) == 0 {
			return "[]", nil
		}
		var buff strings.Builder
		buff.WriteString("[ ")
		for idx, value := range d {
			valueString, err := stringify(value, depth)
			if err != nil {
				return "", err
			}
			if idx > 0 {
				buff.WriteString(", ")
			}
			buff.WriteString(valueString)
		}
		buff.WriteString(" ]")
		return buff.String(), nil
	}
	if d, ok := data.(map[string]any); ok {
		keys := slices.Collect(maps.Keys(d))
		if len(keys) == 0 {
			return "{}", nil
		}
		slices.Sort(keys)
		var buff strings.Builder
		buff.WriteString("{ ")
		for idx, key := range keys {
			value := d[key]
			valueString, err := stringify(value, depth)
			if err != nil {
				return "", err
			}
			if idx > 0 {
				buff.WriteString(", ")
			}
			escapedKey := escapeKey(key)
			keyValueSeparator := ": "
			buff.Grow(len(escapedKey) + len(keyValueSeparator) + len(valueString))
			buff.WriteString(escapedKey)
			buff.WriteString(keyValueSeparator)
			buff.WriteString(valueString)
		}
		buff.WriteString(" }")
		return buff.String(), nil
	}

	// fallback to encode unknown values
	return fmt.Sprintf("%#v", data), nil
}
