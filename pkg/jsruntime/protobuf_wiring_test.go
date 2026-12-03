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

package jsruntime_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	protobufpkg "github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/protobuf"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// minimalDescriptorB64 builds a base64 FileDescriptorSet for testpb.Sample { int32 a = 1 }.
func minimalDescriptorB64(t *testing.T) string {
	t.Helper()
	fds := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{{
		Name:    proto.String("wiring.proto"),
		Package: proto.String("testpb"),
		Syntax:  proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: proto.String("Sample"),
			Field: []*descriptorpb.FieldDescriptorProto{{
				Name:   proto.String("a"),
				Number: proto.Int32(1),
				Label:  descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:   descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum(),
			}},
		}},
	}}}
	b, err := proto.Marshal(fds)
	if err != nil {
		t.Fatalf("marshal descriptor: %v", err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// Proves WithProtobuf registers the `protobuf` namespace on the runner (the
// full decode/encode behavior is covered by the protobuf package's own suite).
// Both plugins grant it, so this covers the wiring their scripts see (ENG-5243).
//
// This test moved from nodered_js_plugin/protobuf_wiring_test.go when the bind
// moved into the Runner (ENG-8199): it tests the runner's grant, not the
// plugin. It needs no TEST_* gate; it is a plain go test.
func TestWithProtobufBindsAWorkingProtobufNamespace(t *testing.T) {
	runner := jsruntime.New(jsruntime.WithProtobuf())

	run := func(t *testing.T, source string) any {
		t.Helper()
		prog, err := jsruntime.Compile("wiring.js", source)
		if err != nil {
			t.Fatalf("compile: %v", err)
		}
		got, err := runner.Run(context.Background(), prog, nil)
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		return got
	}

	t.Run("exposes protobuf.decode and protobuf.encode as functions", func(t *testing.T) {
		if got := run(t, `return typeof protobuf.decode === "function" && typeof protobuf.encode === "function";`); got != true {
			t.Errorf("protobuf namespace not bound as functions: got %v", got)
		}
	})

	t.Run("throws a catchable error from JS when decode fails", func(t *testing.T) {
		got := run(t, `try { protobuf.decode("!!not base64!!", "!!not a descriptor!!", "X"); return "no throw"; }
		catch (e) { return "threw"; }`)
		if got != "threw" {
			t.Errorf("a failing decode did not throw catchably from JS: got %v", got)
		}
	})

	t.Run("decodes a message through the JS boundary and returns a usable object", func(t *testing.T) {
		desc := minimalDescriptorB64(t)
		encoded, err := protobufpkg.Encode(map[string]any{"a": 7}, desc, "testpb.Sample")
		if err != nil {
			t.Fatalf("encode fixture: %v", err)
		}

		got := run(t, fmt.Sprintf(`return protobuf.decode(%q, %q, "testpb.Sample").a;`, encoded, desc))
		// goja exports an integral JS number as int64; the value, not the
		// type, is what the JS boundary must preserve.
		if got != int64(7) && got != float64(7) {
			t.Errorf("decode through the JS boundary lost the value: got %v (%T), want 7", got, got)
		}
	})
}
