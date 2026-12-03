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
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin/cache"
)

// Per-run message isolation under concurrency.
//
// The assertion is deliberately NARROW, and the narrowness is the point.
// A pooled runtime intentionally carries its globals into the next run — a
// script that sets globalThis.x has a later script on that same runtime see it
// — so a test asserting isolation in general would assert the opposite of the
// documented contract, and would also be non-deterministic, because which
// runtime a message lands on depends on timing. What must hold is only this:
// every concurrently running script sees its own msg and no other
// goroutine's.
//
// -race alone does not establish that. It stays green on an implementation
// that hands a shared msg binding to two goroutines in sequence and mixes
// them (see the atomic-slot break this test was verified against): nothing
// races, the messages just swap. So the assertion here is on the identity of
// the payload that comes back, and the interleaving evidence is measured, not
// assumed.
//
// This pins, in today's plugin, the behavior the shared runner inherits when
// both plugins' sync.Pools are replaced: the one claim in its spec that had no
// test behind it.
func TestConcurrentRunsEachGetTheirOwnMsgBack(t *testing.T) {
	if os.Getenv("TEST_NODERED_JS") == "" {
		t.Skip("Skipping Node-RED JS tests: TEST_NODERED_JS not set")
	}

	const (
		goroutines = 32 // messages in flight at once, before any reuse
		perG       = 4  // waves: later waves ride runtimes earlier waves pooled
	)

	// The script spins long enough that the runs overlap instead of queueing
	// by accident, then reports which message it saw. It reads only
	// msg.payload and returns a fresh object, so the returned payload is
	// exactly what the runtime's msg binding gave the script.
	//
	// globalThis.runs is the documented globals-persist contract in reverse:
	// a run that finds it set landed on a runtime a previous run used, which
	// is the pool doing its job. Counting those runs is how the test proves
	// it exercised the recycled-runtime path, where a leaked msg binding
	// would live.
	code := `
		var spin = 0;
		for (var i = 0; i < 40000; i++) { spin += i; }
		var prev = globalThis.runs;
		globalThis.runs = (prev === undefined) ? 1 : prev + 1;
		return {
			payload: {
				id: msg.payload.id,
				g: msg.payload.g,
				seq: msg.payload.seq,
				spin: spin,
				onReusedRuntime: prev !== undefined
			}
		};
	`

	res := service.MockResources()
	// Raw source: the constructor wraps (jsruntime.Compile); pre-wrapping
	// here would double-wrap, and the outer wrapper has no return, so every
	// message would come back undefined and drop as deliberate.
	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		code,
		res.Logger(),
		res.Metrics(),
		cache.NewMemoryStore(0),
	)
	if err != nil {
		t.Fatalf("construct processor: %v", err)
	}

	ctx := context.Background()

	// Interleaving evidence, measured while the runs happen.
	var inFlight, maxInFlight, reusedRuntimes atomic.Int64
	trackInFlight := func(delta int64) {
		n := inFlight.Add(delta)
		if delta <= 0 {
			return
		}
		for {
			m := maxInFlight.Load()
			if n <= m || maxInFlight.CompareAndSwap(m, n) {
				return
			}
		}
	}

	errs := make(chan error, goroutines*perG)
	var wg sync.WaitGroup

	// A start barrier, so the first wave of every goroutine is in flight
	// together rather than trickling in as earlier ones finish.
	start := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			for k := 0; k < perG; k++ {
				id := fmt.Sprintf("g%d-m%d", g, k)
				in := service.NewMessage(nil)
				in.SetStructured(map[string]any{"id": id, "g": g, "seq": k})

				trackInFlight(1)
				batches, err := proc.ProcessBatch(ctx, service.MessageBatch{in})
				trackInFlight(-1)
				if err != nil {
					errs <- fmt.Errorf("goroutine %d message %d (%s): ProcessBatch error: %w", g, k, id, err)
					continue
				}
				if len(batches) != 1 || len(batches[0]) != 1 {
					got := 0
					if len(batches) == 1 {
						got = len(batches[0])
					}
					errs <- fmt.Errorf("goroutine %d message %d (%s): got %d batch(es) of %d message(s), want exactly 1 message back",
						g, k, id, len(batches), got)
					continue
				}

				structured, err := batches[0][0].AsStructured()
				if err != nil {
					errs <- fmt.Errorf("goroutine %d message %d (%s): output not structured: %w", g, k, id, err)
					continue
				}
				payload, ok := structured.(map[string]any)
				if !ok {
					errs <- fmt.Errorf("goroutine %d message %d (%s): output payload is %T, want a message object", g, k, id, structured)
					continue
				}

				// The one assertion this test exists for: the message that
				// comes back is the one this goroutine pushed, and no other
				// goroutine's. id encodes both the goroutine and the wave, so
				// any mixing shows up here no matter which run it mixed with.
				gotID, _ := payload["id"].(string)
				if gotID != id {
					errs <- fmt.Errorf("goroutine %d message %d pushed %q but got payload %v back: this run saw another run's msg",
						g, k, id, payload)
					continue
				}
				if payload["onReusedRuntime"] == true {
					reusedRuntimes.Add(1)
				}
			}
		}(g)
	}
	close(start)
	wg.Wait()
	close(errs)

	// The test must not pass by accident of serialization: with more than one
	// proc available and millisecond runs released together, runs that never
	// overlap would mean the test proves nothing. On a single-proc machine
	// true overlap is impossible, so the check is conditional rather than a
	// lie about what was measured.
	if runtime.GOMAXPROCS(0) > 1 && maxInFlight.Load() < 2 {
		t.Errorf("the runs never interleaved: peak concurrent ProcessBatch calls was %d, so this execution tested a serial processor", maxInFlight.Load())
	}
	// And the pool must have been exercised: a run that saw a leftover
	// globalThis.runs ran on a runtime another run had already used, which is
	// where a leaked binding would have been visible. If no run reuses a
	// runtime, the recycled path went untested in this execution.
	if reusedRuntimes.Load() == 0 {
		t.Errorf("no run landed on a recycled runtime: the pool was never exercised, so a leaked msg binding would be invisible here")
	}
	t.Logf("interleaving evidence: peak concurrent runs = %d of %d goroutines, runs on a recycled runtime = %d of %d total",
		maxInFlight.Load(), goroutines, reusedRuntimes.Load(), goroutines*perG)

	for err := range errs {
		t.Error(err)
	}
}
