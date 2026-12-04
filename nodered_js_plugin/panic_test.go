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
)

// panickingCache is a cache whose Set panics, standing in for any Go code
// bound into the runtime that can panic: the cache is the one such dependency
// a test can inject, and the runner binds four of its methods into every
// runtime.
type panickingCache struct{}

func (panickingCache) Set(context.Context, string, any) error  { panic("native binding panicked") }
func (panickingCache) Get(context.Context, string) (any, bool) { return nil, false }
func (panickingCache) Delete(context.Context, string) error    { return nil }
func (panickingCache) Close() error                            { return nil }

// A Go panic raised inside a function bound into the runtime must drop the
// message, not the process, and the message after it in the batch must still
// be processed.
//
// goja does not recover panics from native functions; the runner's guard in
// pkg/jsruntime does, and this test drives that guard through the plugin's
// real ProcessBatch. pkg/jsruntime's panic_discard_test.go checks that the
// runtime which saw the panic leaves the pool.
//
// The test's own recover is what makes the failure legible: without it the
// test binary dies and the package reports no useful failure.
func TestANativePanicDropsTheMessageNotTheProcess(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("a panic escaped ProcessBatch and would have taken the process down: %v", r)
		}
	}()

	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		`if (msg.payload.value === 1) { cache.set("k", 1); }
return msg;`,
		service.MockResources().Logger(),
		service.MockResources().Metrics(),
		panickingCache{},
	)
	if err != nil {
		t.Fatalf("construct: %v", err)
	}

	batches, err := proc.ProcessBatch(context.Background(), service.MessageBatch{
		service.NewMessage([]byte(`{"value":1}`)),
		service.NewMessage([]byte(`{"value":2}`)),
	})
	if err != nil {
		t.Fatalf("ProcessBatch returned an error rather than dropping the message: %v", err)
	}

	var survivors []string
	for _, b := range batches {
		for _, m := range b {
			raw, err := m.AsBytes()
			if err != nil {
				t.Fatalf("read survivor: %v", err)
			}
			survivors = append(survivors, string(raw))
		}
	}
	if len(survivors) != 1 || survivors[0] != `{"value":2}` {
		t.Errorf("want only the message after the panic to survive ({\"value\":2}), got %q", survivors)
	}
}
