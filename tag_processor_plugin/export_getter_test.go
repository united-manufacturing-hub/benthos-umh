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

package tag_processor_plugin_test

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// runDefaults runs a stream whose defaults stage sets the required meta and
// then runs script, sends the payloads 1 and 2, and waits for one delivery.
func runDefaults(script string) *counterCaptureMetrics {
	GinkgoHelper()
	env := service.NewEnvironment()
	exporter := &counterCaptureMetrics{mu: &sync.Mutex{}, counts: map[string]int64{}}
	Expect(env.RegisterMetricsExporter("testmetrics", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
			return exporter, nil
		})).To(Succeed())

	builder := env.NewStreamBuilder()
	msgHandler, err := builder.AddProducerFunc()
	Expect(err).NotTo(HaveOccurred())
	Expect(builder.SetMetricsYAML("testmetrics: {}")).To(Succeed())
	Expect(builder.AddProcessorYAML(`
tag_processor:
  defaults: |
    msg.meta.location_path = "a.b";
    msg.meta.data_contract = "_raw";
    msg.meta.tag_name = "t";
    ` + script + `
`)).To(Succeed())

	var delivered int64
	Expect(builder.AddConsumerFunc(func(context.Context, *service.Message) error {
		atomic.AddInt64(&delivered, 1)
		return nil
	})).To(Succeed())

	stream, err := builder.Build()
	Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	DeferCleanup(cancel)
	go func() { _ = stream.Run(ctx) }()

	for _, payload := range []int{1, 2} {
		m := service.NewMessage(nil)
		m.SetStructured(payload)
		Expect(msgHandler(ctx, m)).To(Succeed())
	}

	Eventually(func() int64 { return atomic.LoadInt64(&delivered) }, "5s", "50ms").Should(Equal(int64(1)))
	return exporter
}

// Exporting the return value runs its getters outside the script (ENG-8381).
// A throwing getter is the script's fault, so it is a js_throw like any throw.
var _ = DescribeTable("a script fault outside the script's own run drops that message as js_throw",
	func(script string) {
		exporter := runDefaults(script)
		Expect(exporter.labeledValue("messages_dropped", "js_throw")).To(Equal(int64(1)))
		Expect(exporter.labeledValue("messages_dropped", "infra_failed")).To(BeZero())
	},
	Entry("a getter on the returned value that throws",
		`if (msg.payload === 1) { return { payload: 1, get meta() { throw new Error("getter boom"); } }; } return msg;`),
	Entry("a thrown value whose toString throws",
		`if (msg.payload === 1) { throw { toString() { throw new Error("toString boom"); } }; } return msg;`),
)
