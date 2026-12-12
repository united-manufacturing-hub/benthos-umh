//go:build connect_patched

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

// Specs for reliable delivery's dropped_keyless and dropped_unmatched_key
// counters, and the reliableDeliveryInputYAML config helper.

package uns_plugin

import (
	"context"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	// Registers the "none" tracer that StreamBuilder.Build defaults to.
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/twmb/franz-go/pkg/kgo"
)

// reliableDeliveryInputYAML builds a reliable delivery input config with one umh_topics pattern.
func reliableDeliveryInputYAML(broker, group, umhTopic string) string {
	return fmt.Sprintf(`
uns:
  compatibility:
    reliable_delivery: true
  broker_address: %q
  consumer_group: %q
  umh_topics:
    - %q
`, broker, group, umhTopic)
}

var _ = Describe("reliable delivery counters", Label("reliable_delivery"), func() {
	// Under `.*` connect passes a keyless record to ReadBatch, which drops it
	// and counts it once in dropped_keyless.
	It("counts a keyless record once in dropped_keyless", func() {
		registerCaptureExporter()
		captureExporter.reset()

		addr := startBroker(GinkgoT())
		group := fmt.Sprintf("reliable-delivery-param-keyless-%d", time.Now().UnixNano())
		produce(GinkgoT(), addr,
			&kgo.Record{Key: nil, Value: []byte(`{"v":0}`)},
			rec("umh.v1.keep.live", `{"v":1}`))

		var mu sync.Mutex
		var delivered int
		sb := service.NewStreamBuilder()
		Expect(sb.AddInputYAML(reliableDeliveryInputYAML(addr, group, `.*`))).To(Succeed())
		Expect(sb.SetMetricsYAML(captureExporterName + ": {}")).To(Succeed())
		Expect(sb.AddBatchConsumerFunc(func(_ context.Context, b service.MessageBatch) error {
			mu.Lock()
			delivered += len(b)
			mu.Unlock()
			return nil
		})).To(Succeed())

		stream, err := sb.Build()
		Expect(err).NotTo(HaveOccurred())

		defer startStream(GinkgoT(), stream)()

		Eventually(func() int64 {
			return captureExporter.counterValue("dropped_keyless")
		}).WithTimeout(15*time.Second).WithPolling(100*time.Millisecond).
			Should(Equal(int64(1)), "reliable delivery must increment dropped_keyless for a keyless record that reaches it under a match-everything pattern")

		// A redelivered and re-dropped keyless record would push the count
		// past 1.
		Consistently(func() int64 {
			return captureExporter.counterValue("dropped_keyless")
		}).WithTimeout(2*time.Second).WithPolling(200*time.Millisecond).
			Should(Equal(int64(1)), "dropped_keyless climbed past 1, so the keyless record was redelivered")

		Expect(captureExporter.counterValue("dropped_unmatched_key")).To(Equal(int64(0)),
			"a keyless record must not count as a filtered (real-keyed) drop")
		// The keyed record can arrive in a later poll than the keyless one.
		Eventually(func() int {
			mu.Lock()
			defer mu.Unlock()
			return delivered
		}).WithTimeout(15*time.Second).WithPolling(100*time.Millisecond).
			Should(Equal(1), "the keyed matching record must be delivered")
	})

	// Connect's key_pattern pre-filter matches the real record key, but
	// reliable delivery matches the kafka_key metadata. A kafka_key header overrides
	// that metadata (ENG-5125), so only such a record reaches unmatchedCounter.
	It("counts a record whose kafka_key header fails the filter in dropped_unmatched_key", func() {
		registerCaptureExporter()
		captureExporter.reset()

		addr := startBroker(GinkgoT())
		group := fmt.Sprintf("reliable-delivery-param-filtered-%d", time.Now().UnixNano())
		produce(GinkgoT(), addr, &kgo.Record{
			Key:     []byte("umh.v1.acme.real"),
			Value:   []byte(`{"v":1}`),
			Headers: []kgo.RecordHeader{{Key: "kafka_key", Value: []byte("umh.v1.other.spoofed")}},
		})

		sb := service.NewStreamBuilder()
		Expect(sb.AddInputYAML(reliableDeliveryInputYAML(addr, group, `^umh\.v1\.acme\..+`))).To(Succeed())
		Expect(sb.SetMetricsYAML(captureExporterName + ": {}")).To(Succeed())
		Expect(sb.AddBatchConsumerFunc(func(_ context.Context, _ service.MessageBatch) error {
			return nil
		})).To(Succeed())

		stream, err := sb.Build()
		Expect(err).NotTo(HaveOccurred())

		defer startStream(GinkgoT(), stream)()

		Eventually(func() int64 {
			return captureExporter.counterValue("dropped_unmatched_key")
		}).WithTimeout(15 * time.Second).WithPolling(100 * time.Millisecond).
			Should(Equal(int64(1)))
	})
})
