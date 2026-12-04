// Copyright 2026 UMH Systems GmbH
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
	"bytes"
	"context"
	"log/slog"
	"sync"

	"github.com/dop251/goja"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/nodered_js_plugin"
)

// panickingCache stands in for any bound Go code that panics: the cache is
// the one dependency a test can inject, and its methods are bound into every
// runtime.
type panickingCache struct{}

func (panickingCache) Set(context.Context, string, any) error  { panic("native binding panicked") }
func (panickingCache) Get(context.Context, string) (any, bool) { return nil, false }
func (panickingCache) Delete(context.Context, string) error    { return nil }
func (panickingCache) Close() error                            { return nil }

// newProcWithMetrics builds a processor whose messages_dropped counter is readable.
func newProcWithMetrics(script string) (*nodered_js_plugin.NodeREDJSProcessor, *counterCaptureMetrics) {
	GinkgoHelper()
	env := service.NewEnvironment()
	exporter := &counterCaptureMetrics{mu: &sync.Mutex{}, counts: map[string]int64{}}
	Expect(env.RegisterMetricsExporter("testmetrics", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
			return exporter, nil
		})).To(Succeed())
	rb := env.NewResourceBuilder()
	Expect(rb.SetMetricsYAML("testmetrics: {}")).To(Succeed())
	res, closeRes, err := rb.Build()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(closeRes, context.Background())

	proc, err := nodered_js_plugin.NewNodeREDJSProcessor(
		nodered_js_plugin.WrapScript(script), res.Logger(), res.Metrics(), panickingCache{},
	)
	Expect(err).NotTo(HaveOccurred())
	return proc, exporter
}

// processPayloads fails the spec instead of crashing the suite when a panic escapes.
func processPayloads(proc *nodered_js_plugin.NodeREDJSProcessor, payloads ...string) []*service.Message {
	GinkgoHelper()
	var batch service.MessageBatch
	for _, p := range payloads {
		batch = append(batch, service.NewMessage([]byte(p)))
	}
	var out []*service.Message
	Expect(func() {
		batches, err := proc.ProcessBatch(context.Background(), batch)
		Expect(err).NotTo(HaveOccurred())
		for _, b := range batches {
			out = append(out, b...)
		}
	}).NotTo(Panic())
	return out
}

var _ = Describe("a Go panic in a bound function", func() {
	It("while the script runs drops that message as infra_failed and discards the runtime", func() {
		proc, exporter := newProcWithMetrics(`
			if (msg.payload.boom) {
				globalThis.sawPanic = true;
				cache.set("k", 1);
			}
			return msg;`)

		out := processPayloads(proc, `{"boom":true}`, `{"n":2}`)

		Expect(out).To(HaveLen(1))
		Expect(out[0].AsBytes()).To(MatchJSON(`{"n":2}`))
		Expect(exporter.labeledValue("messages_dropped", "infra_failed")).To(Equal(int64(1)))
		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(BeZero())

		// One-sided: sync.Pool may drop a runtime on its own, but it never
		// hands back one it was not given.
		vm := proc.GetVM()
		Expect(vm.Get("sawPanic")).To(BeNil())
	})

	// A script can turn a global the plugin sets per message into an accessor
	// whose setter calls a binding, so the next message's setup panics.
	It("while the next message's environment is set up drops that message as infra_failed", func() {
		proc, exporter := newProcWithMetrics(`
			Object.defineProperty(globalThis, "console", {
				configurable: true,
				get() { return undefined; },
				set(v) { cache.set("k", 1); },
			});
			return msg;`)

		// Each armed runtime goes back to the pool, so the message that gets
		// it panics in setup. sync.Pool does not promise to return it, hence
		// several messages.
		const n = 20
		payloads := make([]string, n)
		for i := range payloads {
			payloads[i] = `{"n":1}`
		}
		out := processPayloads(proc, payloads...)

		dropped := exporter.labeledValue("messages_dropped", "infra_failed")
		Expect(dropped).To(BeNumerically(">=", 1))
		Expect(int64(len(out)) + dropped).To(Equal(int64(n)))
		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(BeZero())
	})
})

// Exporting the return value runs its getters outside the script (ENG-8381).
// A throwing getter is the script's fault, so it is a js_throw like any throw.
var _ = DescribeTable("a getter on the returned value that throws drops that message as js_throw",
	func(badReturn string) {
		proc, exporter := newProcWithMetrics(`
			if (msg.payload.bad) { ` + badReturn + ` }
			return msg;`)

		out := processPayloads(proc, `{"bad":true}`, `{"n":2}`)

		Expect(out).To(HaveLen(1))
		Expect(out[0].AsBytes()).To(MatchJSON(`{"n":2}`))
		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(Equal(int64(1)))
		Expect(exporter.labeledValue("messages_dropped", "infra_failed")).To(BeZero())
	},
	Entry("on meta", `return { payload: 1, get meta() { throw new Error("getter boom"); } };`),
	Entry("on payload", `return { get payload() { throw new Error("getter boom"); } };`),
	Entry("in an array element", `return [{ get payload() { throw new Error("getter boom"); } }];`),
)

var _ = Describe("a thrown value", func() {
	It("whose toString throws drops that message as js_throw", func() {
		proc, exporter := newProcWithMetrics(`
			if (msg.payload.bad) { throw { toString() { throw new Error("toString boom"); } }; }
			return msg;`)

		out := processPayloads(proc, `{"bad":true}`, `{"n":2}`)

		Expect(out).To(HaveLen(1))
		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(Equal(int64(1)))
		Expect(exporter.labeledValue("messages_dropped", "infra_failed")).To(BeZero())
	})

	// benthos shares one processor across pipeline threads. Formatting a live
	// *goja.Exception runs the thrown value's toString on its runtime, so it
	// must happen before that runtime goes back to the pool. go test -race
	// reports the race if it does not.
	It("is formatted before its runtime is reused by another goroutine", func() {
		proc, exporter := newProcWithMetrics(`
			throw { toString() { globalThis.n = (globalThis.n || 0) + 1; return "thrown " + globalThis.n; } };`)

		const goroutines, perGoroutine = 8, 25
		var wg sync.WaitGroup
		for range goroutines {
			wg.Add(1)
			go func() {
				defer GinkgoRecover()
				defer wg.Done()
				for range perGoroutine {
					processPayloads(proc, `{"n":1}`)
				}
			}()
		}
		wg.Wait()

		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(Equal(int64(goroutines * perGoroutine)))
	})
})

var _ = Describe("WithRuntime", func() {
	var (
		logs   *bytes.Buffer
		logger *service.Logger
	)
	BeforeEach(func() {
		logs = &bytes.Buffer{}
		logger = service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(logs, nil)))
	})

	It("returns the runtime to the pool when nothing panics", func() {
		vm := goja.New()
		var put *goja.Runtime
		err := nodered_js_plugin.WithRuntime(logger,
			func() *goja.Runtime { return vm },
			func(r *goja.Runtime) { put = r },
			func(*goja.Runtime) {},
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(put).To(BeIdenticalTo(vm))
	})

	It("turns a panic in fn into an internal-bug error with the stack and discards the runtime", func() {
		vm := goja.New()
		Expect(vm.Set("boom", panickingBinding)).To(Succeed())
		putCalled := false

		err := nodered_js_plugin.WithRuntime(logger,
			func() *goja.Runtime { return vm },
			func(*goja.Runtime) { putCalled = true },
			func(r *goja.Runtime) { _, _ = r.RunString(`boom();`) },
		)

		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("internal benthos-umh bug"))
		Expect(err.Error()).To(ContainSubstring("native binding panicked"))
		Expect(err.Error()).To(ContainSubstring("panickingBinding"))
		Expect(putCalled).To(BeFalse())
	})

	It("keeps fn's result when put panics, and logs the panic with the stack", func() {
		ran := false

		err := nodered_js_plugin.WithRuntime(logger,
			goja.New,
			func(*goja.Runtime) { panickingBinding() },
			func(*goja.Runtime) { ran = true },
		)

		Expect(err).NotTo(HaveOccurred())
		Expect(ran).To(BeTrue())
		Expect(logs.String()).To(ContainSubstring("level=WARN"))
		Expect(logs.String()).To(ContainSubstring("native binding panicked"))
		Expect(logs.String()).To(ContainSubstring("panickingBinding"))
	})
})

func panickingBinding() { panic("native binding panicked") }
