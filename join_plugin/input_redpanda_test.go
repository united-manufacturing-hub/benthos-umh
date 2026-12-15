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

package join_plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

const itGroup = "it-temperature-with-order"

// joined is one message the join emitted.
type joined struct {
	topic   string
	ts      int64
	order   *string
	orderTs *int64
}

// joinRun is the join input running in a Benthos stream. Its output records
// every message, except the one with timestamp_ms hold: there it hangs until
// the stream is stopped, and never acknowledges it.
type joinRun struct {
	stream *service.Stream
	done   chan error
	held   chan struct{}
	mu     sync.Mutex
	out    []joined
}

func (r *joinRun) outputs() []joined {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]joined(nil), r.out...)
}

// stop stops the stream. A hanging output makes it stop forcefully after
// the timeout, like a crash after the input closed.
func (r *joinRun) stop(timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = r.stream.Stop(ctx)
	Eventually(r.done).WithTimeout(timeout + 10*time.Second).Should(Receive())
}

// The join input against a real Redpanda: what it emits after a start and a
// restart, and which offset it commits.
var _ = Describe("join input with Redpanda", Ordered, Label("redpanda"), func() {
	var (
		container *redpanda.Container
		broker    string
		client    *kgo.Client
		admin     *kadm.Client
		next      = t0 // timestamp_ms of the next temperature
	)

	BeforeAll(func(ctx SpecContext) {
		var err error
		container, err = redpanda.Run(ctx, "redpandadata/redpanda:latest")
		Expect(err).NotTo(HaveOccurred())
		broker, err = container.KafkaSeedBroker(ctx)
		Expect(err).NotTo(HaveOccurred())
		client, err = kgo.NewClient(kgo.SeedBrokers(broker))
		Expect(err).NotTo(HaveOccurred())
		admin = kadm.NewClient(client)
		_, err = admin.CreateTopic(ctx, 1, 1, nil, unsstream.Topic)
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

	// produce writes a message to umh.messages and returns its offset.
	produce := func(ctx context.Context, umhTopic string, payload []byte) int64 {
		r, err := client.ProduceSync(ctx, &kgo.Record{Topic: unsstream.Topic, Key: []byte(umhTopic), Value: payload}).First()
		Expect(err).NotTo(HaveOccurred())
		return r.Offset
	}

	// temperature writes the next temperature of filler-1.
	temperature := func(ctx context.Context) (int64, int64) {
		next += 1_000
		return next, produce(ctx, filler1+tempTag, ts(next, "21.5"))
	}

	start := func(hold int64) *joinRun {
		b := service.NewStreamBuilder()
		Expect(b.SetLoggerYAML("level: info")).To(Succeed())
		Expect(b.AddInputYAML(fmt.Sprintf(`
join:
  consumer_group: %s
  events: _raw.temperature
  with:
    order_number: _raw.order_number
  output: _with_order.temperature
  broker_address: %s
`, itGroup, broker))).To(Succeed())
		r := &joinRun{done: make(chan error, 1), held: make(chan struct{})}
		var holdOnce sync.Once
		Expect(b.AddConsumerFunc(func(ctx context.Context, m *service.Message) error {
			raw, err := m.AsBytes()
			if err != nil {
				return err
			}
			var p struct {
				Ts      int64   `json:"timestamp_ms"`
				Order   *string `json:"order_number"`
				OrderTs *int64  `json:"order_number_timestamp_ms"`
			}
			if err := json.Unmarshal(raw, &p); err != nil {
				return err
			}
			if p.Ts == hold {
				holdOnce.Do(func() { close(r.held) })
				<-ctx.Done()
				return ctx.Err()
			}
			topic, _ := m.MetaGet("umh_topic")
			r.mu.Lock()
			r.out = append(r.out, joined{topic: topic, ts: p.Ts, order: p.Order, orderTs: p.OrderTs})
			r.mu.Unlock()
			return nil
		})).To(Succeed())
		stream, err := b.Build()
		Expect(err).NotTo(HaveOccurred())
		r.stream = stream
		go func() { r.done <- stream.Run(context.Background()) }()
		return r
	}

	committed := func(ctx context.Context) int64 {
		offsets, err := admin.FetchOffsets(ctx, itGroup)
		Expect(err).NotTo(HaveOccurred())
		o, ok := offsets.Lookup(unsstream.Topic, 0)
		Expect(ok).To(BeTrue())
		return o.At
	}

	It("knows the order from umh.messages and emits only the events after its first start", func(ctx SpecContext) {
		produce(ctx, filler1+orderTag, ts(t0, `"ORD-1"`))
		history, _ := temperature(ctx)
		temperature(ctx)

		r := start(0)
		// The join needs a moment to connect. Write a temperature every
		// 100 ms until the first one comes out.
		var last int64
		Eventually(func() int {
			last, _ = temperature(ctx)
			return len(r.outputs())
		}).WithPolling(100 * time.Millisecond).WithTimeout(30 * time.Second).Should(BeNumerically(">", 0))
		Eventually(func() int64 { out := r.outputs(); return out[len(out)-1].ts }).WithTimeout(10 * time.Second).Should(Equal(last))
		r.stop(10 * time.Second)

		out := r.outputs()
		for i, o := range out {
			Expect(o.ts).To(BeNumerically(">", history+1_000), "an event from before the start was emitted")
			if i > 0 {
				Expect(o.ts).To(Equal(out[i-1].ts+1_000), "an event is missing")
			}
			Expect(o.topic).To(Equal(filler1 + "._with_order.temperature"))
			Expect(*o.order).To(Equal("ORD-1"))
			Expect(*o.orderTs).To(Equal(t0))
		}
		ends, err := admin.ListEndOffsets(ctx, unsstream.Topic)
		Expect(err).NotTo(HaveOccurred())
		end, _ := ends.Lookup(unsstream.Topic, 0)
		Expect(committed(ctx)).To(Equal(end.Offset))
	}, SpecTimeout(time.Minute))

	It("emits the events written while it was stopped, with the order valid at their time", func(ctx SpecContext) {
		stoppedAt := next
		produce(ctx, filler1+orderTag, ts(stoppedAt+500, `"ORD-2"`))
		first, _ := temperature(ctx)
		second, _ := temperature(ctx)

		r := start(0)
		Eventually(func() int { return len(r.outputs()) }).WithTimeout(30 * time.Second).Should(Equal(2))
		Consistently(func() int { return len(r.outputs()) }).WithTimeout(2 * time.Second).Should(Equal(2))
		r.stop(10 * time.Second)

		out := r.outputs()
		Expect([]int64{out[0].ts, out[1].ts}).To(Equal([]int64{first, second}))
		for _, o := range out {
			Expect(*o.order).To(Equal("ORD-2"))
			Expect(*o.orderTs).To(Equal(stoppedAt + 500))
		}
	}, SpecTimeout(time.Minute))

	It("commits only up to the first event the output has not acknowledged", func(ctx SpecContext) {
		hung, hungOffset := temperature(ctx)
		after, _ := temperature(ctx)

		r := start(hung)
		Eventually(r.held).WithTimeout(30 * time.Second).Should(BeClosed())
		r.stop(2 * time.Second)
		Expect(committed(ctx)).To(Equal(hungOffset))

		r = start(0)
		Eventually(func() int { return len(r.outputs()) }).WithTimeout(30 * time.Second).Should(Equal(2))
		Consistently(func() int { return len(r.outputs()) }).WithTimeout(2 * time.Second).Should(Equal(2))
		r.stop(10 * time.Second)
		out := r.outputs()
		Expect([]int64{out[0].ts, out[1].ts}).To(Equal([]int64{hung, after}))
	}, SpecTimeout(time.Minute))
})
