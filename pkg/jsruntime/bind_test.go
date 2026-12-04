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
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/jsruntime"
)

// What a message alone can do to the bind path, and what it cannot.
//
// Every name the runner binds is a fixed identifier and every value is one
// goja accepts, so no payload or metadata shape makes the bind fail on a
// runtime that has not yet run a user's program. That is what this test pins.
//
// It does NOT cover a pooled runtime. A script can make one of the bound
// globals read-only, the runner's reset clears only msg, and the next message
// then fails the bind for the rest of the process's life. That path is
// reachable and is pinned on the plugin side, by nodered_js_plugin's
// TestAPoisonedPooledRuntimeFailsTheBind (ENG-8380).
//
// This test moved from nodered_js_plugin/bind_failure_test.go when the
// bind moved into the Runner (ENG-8199): it tests the runner, not the plugin.
// It needs no TEST_* gate; it is a plain go test.
func TestNoMessageShapeFailsTheBindOnAFreshRuntime(t *testing.T) {
	payloads := [][]byte{
		[]byte(`{"a":1}`),
		[]byte(`[1,2,3]`),
		[]byte(`"a string"`),
		[]byte(`null`),
		[]byte(``),
		[]byte(`not json at all`),
		{0x00, 0xff, 0xfe},
		[]byte(`{"nested":{"deep":{"deeper":[{"x":null}]}}}`),
		[]byte(`{"__proto__":{"polluted":true}}`),
		[]byte(`{"constructor":1,"toString":2,"valueOf":3}`),
	}

	prog, err := jsruntime.Compile("bind-shape.js", `msg.payload = 1; return msg;`)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}

	for _, p := range payloads {
		msg := service.NewMessage(p)
		msg.MetaSetMut("plain", "value")
		msg.MetaSetMut("struct", map[string]any{"k": []any{1, nil, "s"}})
		msg.MetaSetMut("func", func() {}) // a value goja has no conversion for

		jsMsg, convErr := jsruntime.MessageToJS(msg)
		if convErr != nil {
			continue // conversion is a different path, with its own reason
		}

		// A fresh runner per payload, so every case binds on a runtime that
		// has never run a user's program.
		runner := jsruntime.New(
			jsruntime.WithNodeRED(service.MockResources().Logger()),
			jsruntime.WithCache(cache.NewMemoryStore(0)),
			jsruntime.WithProtobuf(),
		)
		if _, err := runner.Run(context.Background(), prog, jsMsg); err != nil {
			t.Errorf("a message shape alone reached the bind path, from payload %q: %v", p, err)
		}
	}
}
