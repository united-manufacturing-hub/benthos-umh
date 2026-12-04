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

package nodered_js_plugin_test

import (
	"context"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
)

// KNOWN DEFECT, pinned: ENG-8380.
//
// A script that makes one of the globals the runner binds read-only poisons the
// runtime it ran on. The runner's reset clears msg and nothing else, so the
// runtime goes back into the pool in that state and every later message fails
// the bind and is dropped. The bridge keeps running and delivers nothing.
//
// This pins the loss, not an endorsement of it. When ENG-8380 is fixed this
// test changes, which is what makes the fix visible.
func TestAPoisonedPooledRuntimeFailsTheBind(t *testing.T) {
	const script = `Object.defineProperty(globalThis, "console",
		{value: 1, writable: false, configurable: false});
	return msg;`

	res := service.MockResources()
	// Raw source: the constructor wraps (jsruntime.Compile); pre-wrapping
	// here would double-wrap and turn every return into undefined.
	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		script, res.Logger(), res.Metrics(), cache.NewMemoryStore(0),
	)
	if err != nil {
		t.Fatalf("construct: %v", err)
	}

	// sync.Pool may hand back a fresh runtime instead of the poisoned one, so
	// the loss is not on a fixed message. What is guaranteed is that once the
	// pool holds a poisoned runtime, some later message gets it and is lost.
	const runs = 10
	lost := 0
	for i := 0; i < runs; i++ {
		batches, procErr := proc.ProcessBatch(context.Background(), service.MessageBatch{
			service.NewMessage([]byte(`{"n":1}`)),
		})
		if procErr != nil {
			t.Fatalf("message %d: %v", i+1, procErr)
		}
		n := 0
		for _, b := range batches {
			n += len(b)
		}
		if n == 0 {
			lost++
		}
	}

	if lost == 0 {
		t.Fatalf("pinned defect changed: all %d messages were delivered. "+
			"If a poisoned runtime is no longer pooled, ENG-8380 is fixed and this test should be deleted.", runs)
	}
}
