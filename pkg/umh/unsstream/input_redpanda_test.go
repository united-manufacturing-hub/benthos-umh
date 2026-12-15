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

package unsstream

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

var (
	copyComponent  = errclass.NewComponent("uns_stream_copy_test")
	copyKinds      = DeclareKinds(copyComponent)
	copyClassifier = copyComponent.Classifier()

	// copyNotLive counts the messages the copy operator got with live false.
	copyNotLive atomic.Int64
)

// copyOperator is a stateless operator: it copies every message of _raw.in
// to _raw.out at the same location.
type copyOperator struct{}

func (copyOperator) Handle(umhTopic string, payload []byte, live bool) Result {
	if !live {
		copyNotLive.Add(1)
	}
	location, tag, ok := SplitTopic(umhTopic)
	if !ok || tag != "_raw.in" {
		return Result{Outcome: "ignored"}
	}
	return Result{Outcome: "copied", Messages: []Message{{Topic: TopicOf(location, "_raw.out"), Payload: payload}}}
}

// A stateless operator against a real Redpanda: it never reads the messages
// before its consumer group's offset, and emits each message after it once.
var _ = Describe("stateless input with Redpanda", Ordered, Label("redpanda"), func() {
	var (
		container *redpanda.Container
		broker    string
		client    *kgo.Client
		next      int64 = 1_765_800_000_000
	)

	BeforeAll(func(ctx SpecContext) {
		spec := service.NewConfigSpec().Fields(Fields()...)
		Expect(service.RegisterBatchInput("uns_stream_copy_test", spec, func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			return NewInput(conf, mgr, Options{Name: "uns_stream_copy_test", Classifier: copyClassifier, Kinds: copyKinds},
				func() Operator { return copyOperator{} })
		})).To(Succeed())

		var err error
		container, err = redpanda.Run(ctx, "redpandadata/redpanda:latest")
		Expect(err).NotTo(HaveOccurred())
		broker, err = container.KafkaSeedBroker(ctx)
		Expect(err).NotTo(HaveOccurred())
		client, err = kgo.NewClient(kgo.SeedBrokers(broker))
		Expect(err).NotTo(HaveOccurred())
		_, err = kadm.NewClient(client).CreateTopic(ctx, 1, 1, nil, Topic)
		Expect(err).NotTo(HaveOccurred())
	}, NodeTimeout(3*time.Minute))

	AfterAll(func(ctx SpecContext) {
		if client != nil {
			client.Close()
		}
		if container != nil {
			Expect(container.Terminate(ctx)).To(Succeed())
		}
	})

	produce := func(ctx context.Context, n int) {
		for range n {
			next += 1_000
			payload := fmt.Sprintf(`{"timestamp_ms":%d,"value":1}`, next)
			_, err := client.ProduceSync(ctx, &kgo.Record{Topic: Topic, Key: []byte("umh.v1.acme._raw.in"), Value: []byte(payload)}).First()
			Expect(err).NotTo(HaveOccurred())
		}
	}

	// run starts the input in a stream and returns the topics it emitted and
	// a function that stops the stream.
	run := func() (func() []string, func()) {
		b := service.NewStreamBuilder()
		Expect(b.SetLoggerYAML("level: warn")).To(Succeed())
		Expect(b.AddInputYAML(fmt.Sprintf("uns_stream_copy_test:\n  consumer_group: it-copy\n  broker_address: %s\n", broker))).To(Succeed())
		var mu sync.Mutex
		var out []string
		Expect(b.AddConsumerFunc(func(_ context.Context, m *service.Message) error {
			t, _ := m.MetaGetMut("umh_topic")
			mu.Lock()
			defer mu.Unlock()
			out = append(out, t.(string))
			return nil
		})).To(Succeed())
		stream, err := b.Build()
		Expect(err).NotTo(HaveOccurred())
		done := make(chan error, 1)
		go func() { done <- stream.Run(context.Background()) }()
		outputs := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), out...)
		}
		stop := func() {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			Expect(stream.Stop(ctx)).To(Succeed())
			Eventually(done).WithTimeout(20 * time.Second).Should(Receive())
		}
		return outputs, stop
	}

	It("starts a new consumer group at the end, and a restart where it stopped", func(ctx SpecContext) {
		produce(ctx, 3) // before the first start: never emitted, never read

		outputs, stop := run()
		Consistently(outputs).WithTimeout(2 * time.Second).Should(BeEmpty())
		produce(ctx, 2)
		Eventually(outputs).WithTimeout(10 * time.Second).Should(Equal([]string{"umh.v1.acme._raw.out", "umh.v1.acme._raw.out"}))
		stop()

		produce(ctx, 2) // while stopped: emitted after the restart, once
		outputs, stop = run()
		Eventually(outputs).WithTimeout(10 * time.Second).Should(HaveLen(2))
		Consistently(outputs).WithTimeout(2 * time.Second).Should(HaveLen(2))
		stop()

		Expect(copyNotLive.Load()).To(BeZero(), "a stateless input read messages before its offset")
	}, NodeTimeout(2*time.Minute))
})
