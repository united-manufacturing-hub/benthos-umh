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

package opcua_plugin

import (
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/gopcua/opcua"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// captureLog records the lines the watcher logs, in order.
type captureLog struct {
	mu    sync.Mutex
	lines []string
}

func (c *captureLog) Infof(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, fmt.Sprintf(format, args...))
}

func (c *captureLog) Warnf(format string, args ...any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lines = append(c.lines, fmt.Sprintf(format, args...))
}

func (c *captureLog) get() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.lines...)
}

var _ = Describe("Client State Watcher", func() {
	BeforeEach(func() {
		if os.Getenv("TEST_OPCUA_UNIT") == "" {
			Skip("Skipping OPC UA unit tests: TEST_OPCUA_UNIT not set")
		}
		opcuaClientStateChangesTotal.Reset()
	})

	It("counts every transition in the metric, even the ones it does not log", func() {
		log := &captureLog{}
		w := newClientStateWatcher(log)
		base := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
		w.now = func() time.Time { return base }

		w.transition(opcua.Connected)
		w.transition(opcua.Disconnected)
		w.transition(opcua.Reconnecting)

		Expect(testutil.ToFloat64(opcuaClientStateChangesTotal.WithLabelValues("Connected"))).
			To(Equal(float64(1)))
		Expect(testutil.ToFloat64(opcuaClientStateChangesTotal.WithLabelValues("Disconnected"))).
			To(Equal(float64(1)))
		Expect(testutil.ToFloat64(opcuaClientStateChangesTotal.WithLabelValues("Reconnecting"))).
			To(Equal(float64(1)))

		// The first change is logged, the two rate-limited ones are held
		// back, not dropped: a reconnect storm must leave a trace.
		lines := log.get()
		Expect(lines).To(HaveLen(1))
		Expect(lines[0]).To(ContainSubstring("Connected"))
	})

	It("names the held-back changes in the next log line once the interval passed", func() {
		log := &captureLog{}
		w := newClientStateWatcher(log)
		base := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
		current := base
		w.now = func() time.Time { return current }

		w.transition(opcua.Connected)

		// A reconnect storm inside the interval: nothing is logged.
		for i := 0; i < 231; i++ {
			w.transition(opcua.Reconnecting)
			w.transition(opcua.Connected)
		}
		Expect(log.get()).To(HaveLen(1))

		// Once the interval has passed, the next change is logged and the
		// storm is summarized.
		current = current.Add(2 * stateChangeLogInterval)
		w.transition(opcua.Connected)

		lines := log.get()
		Expect(lines).To(HaveLen(2))
		Expect(lines[1]).To(ContainSubstring("Connected"))
		Expect(lines[1]).To(ContainSubstring("462 earlier changes"))
		Expect(lines[1]).To(ContainSubstring("Reconnecting x231"))
		Expect(lines[1]).To(ContainSubstring("Connected x231"))
	})

	It("logs again immediately when enough time has passed", func() {
		log := &captureLog{}
		w := newClientStateWatcher(log)
		base := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
		current := base
		w.now = func() time.Time { return current }

		w.transition(opcua.Connected)
		current = current.Add(stateChangeLogInterval)
		w.transition(opcua.Disconnected)

		lines := log.get()
		Expect(lines).To(HaveLen(2))
		Expect(lines[1]).To(ContainSubstring("Disconnected"))
		// No suppressed changes, so no summary is appended.
		Expect(lines[1]).NotTo(ContainSubstring("held back"))
	})

	It("does not lose the race between two concurrent transitions", func() {
		log := &captureLog{}
		w := newClientStateWatcher(log)
		base := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
		w.now = func() time.Time { return base }

		var wg sync.WaitGroup
		for i := 0; i < 100; i++ {
			wg.Add(2)
			go func() { defer wg.Done(); w.transition(opcua.Reconnecting) }()
			go func() { defer wg.Done(); w.transition(opcua.Connected) }()
		}
		wg.Wait()

		Expect(testutil.ToFloat64(opcuaClientStateChangesTotal.WithLabelValues("Reconnecting"))).
			To(Equal(float64(100)))
		Expect(testutil.ToFloat64(opcuaClientStateChangesTotal.WithLabelValues("Connected"))).
			To(Equal(float64(100)))
	})
})
