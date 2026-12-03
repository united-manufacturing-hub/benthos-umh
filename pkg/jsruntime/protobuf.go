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
	"fmt"

	"github.com/dop251/goja"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/protobuf"
)

// WithProtobuf binds protobuf.encode/decode. It takes nothing: the binding
// reads no caller state.
func WithProtobuf() Option {
	return option(func(r *Runner) {
		r.granted = append(r.granted, "protobuf")
		r.protobuf = true
	})
}

// bindProtobuf exposes protobuf.decode/encode to the runtime. The functions
// decode/encode against an inline base64 FileDescriptorSet and throw on
// error (the engine converts the Go (T, error) return into a throwing JS
// function).
//
// The per-call recover is not the run boundary's guard: the descriptor set
// and data are untrusted, and these two bindings predate that guard, so a
// panic here is converted into an ordinary catchable JS error rather than a
// dropped message.
func bindProtobuf(vm *goja.Runtime) error {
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
