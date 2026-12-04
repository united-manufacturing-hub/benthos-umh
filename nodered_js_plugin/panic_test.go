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

var _ = Describe("a Go panic in a bound function", func() {
	var exporter *counterCaptureMetrics

	// newProc builds a processor whose messages_dropped counter is readable.
	newProc := func(script string) *nodered_js_plugin.NodeREDJSProcessor {
		env := service.NewEnvironment()
		exporter = &counterCaptureMetrics{mu: &sync.Mutex{}, counts: map[string]int64{}}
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
		return proc
	}

	// process fails the spec instead of crashing the suite when a panic escapes.
	process := func(proc *nodered_js_plugin.NodeREDJSProcessor, payloads ...string) []*service.Message {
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

	It("while the script runs drops that message as infra_failed and discards the runtime", func() {
		proc := newProc(`
			if (msg.payload.boom) {
				globalThis.sawPanic = true;
				cache.set("k", 1);
			}
			return msg;`)

		out := process(proc, `{"boom":true}`, `{"n":2}`)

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
		proc := newProc(`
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
		out := process(proc, payloads...)

		dropped := exporter.labeledValue("messages_dropped", "infra_failed")
		Expect(dropped).To(BeNumerically(">=", 1))
		Expect(int64(len(out)) + dropped).To(Equal(int64(n)))
		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(BeZero())
	})
})

var _ = Describe("WithRuntime", func() {
	It("returns the runtime to the pool when nothing panics", func() {
		vm := goja.New()
		var put *goja.Runtime
		err := nodered_js_plugin.WithRuntime(
			func() *goja.Runtime { return vm },
			func(r *goja.Runtime) { put = r },
			func(*goja.Runtime) {},
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(put).To(BeIdenticalTo(vm))
	})

	It("turns a native panic into ErrNativePanic with the stack and discards the runtime", func() {
		vm := goja.New()
		Expect(vm.Set("boom", panickingBinding)).To(Succeed())
		putCalled := false

		err := nodered_js_plugin.WithRuntime(
			func() *goja.Runtime { return vm },
			func(*goja.Runtime) { putCalled = true },
			func(r *goja.Runtime) { _, _ = r.RunString(`boom();`) },
		)

		Expect(err).To(MatchError(nodered_js_plugin.ErrNativePanic))
		Expect(err.Error()).To(ContainSubstring("native binding panicked"))
		Expect(err.Error()).To(ContainSubstring("panickingBinding"))
		Expect(putCalled).To(BeFalse())
	})
})

func panickingBinding() { panic("native binding panicked") }
