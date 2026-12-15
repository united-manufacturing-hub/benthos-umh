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
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
)

var (
	copyComponent  = errclass.NewComponent("uns_stream_copy_test")
	copyKinds      = DeclareKinds(copyComponent)
	copyClassifier = copyComponent.Classifier()

	dropComponent  = errclass.NewComponent("uns_stream_drop_test")
	dropKinds      = DeclareKinds(dropComponent)
	dropClassifier = dropComponent.Classifier()

	countComponent  = errclass.NewComponent("uns_stream_count_test")
	countKinds      = DeclareKinds(countComponent)
	countClassifier = countComponent.Classifier()

	// copyNotLive counts the messages the copy operator got with live false.
	copyNotLive atomic.Int64
	// dropped counts the messages the drop operator got with live true.
	dropped atomic.Int64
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

// dropOperator is a stateless operator that emits nothing, like a filter that
// drops every message.
type dropOperator struct{}

func (dropOperator) Handle(_ string, _ []byte, live bool) Result {
	if live {
		dropped.Add(1)
	}
	return Result{Outcome: "dropped"}
}

// countOperator is a stateful operator: it counts the messages and emits
// nothing.
type countOperator struct {
	messages int
}

func (o *countOperator) Handle(string, []byte, bool) Result {
	o.messages++
	return Result{Outcome: "counted"}
}

func (o *countOperator) Stats() string {
	return fmt.Sprintf("%d messages", o.messages)
}

// Operators against a real Redpanda: for a stateless operator, the input
// never reads the messages before its consumer group's offset, emits each
// message after it once, and commits while the operator emits nothing. It
// refuses a stateful operator on a compacted umh.messages.
var _ = Describe("input with Redpanda", Ordered, Label("redpanda"), func() {
	var (
		container *redpanda.Container
		broker    string
		client    *kgo.Client
		admin     *kadm.Client
		next      int64 = 1_765_800_000_000
	)

	BeforeAll(func(ctx SpecContext) {
		spec := service.NewConfigSpec().Fields(Fields()...)
		Expect(service.RegisterBatchInput("uns_stream_copy_test", spec, func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			return NewInput(conf, mgr, Options{Name: "uns_stream_copy_test", Classifier: copyClassifier, Kinds: copyKinds},
				func() Operator { return copyOperator{} })
		})).To(Succeed())
		Expect(service.RegisterBatchInput("uns_stream_drop_test", spec, func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			return NewInput(conf, mgr, Options{Name: "uns_stream_drop_test", Classifier: dropClassifier, Kinds: dropKinds},
				func() Operator { return dropOperator{} })
		})).To(Succeed())

		var err error
		container, err = redpanda.Run(ctx, "redpandadata/redpanda:latest")
		Expect(err).NotTo(HaveOccurred())
		broker, err = container.KafkaSeedBroker(ctx)
		Expect(err).NotTo(HaveOccurred())
		client, err = kgo.NewClient(kgo.SeedBrokers(broker))
		Expect(err).NotTo(HaveOccurred())
		admin = kadm.NewClient(client)
		_, err = admin.CreateTopic(ctx, 1, 1, nil, Topic)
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

	// committed returns the offset the consumer group committed on
	// umh.messages, or -1 if it has none.
	committed := func(ctx context.Context, group string) int64 {
		offsets, err := admin.FetchOffsets(ctx, group)
		if errors.Is(err, kerr.GroupIDNotFound) {
			return -1
		}
		Expect(err).NotTo(HaveOccurred())
		o, ok := offsets.Lookup(Topic, 0)
		if !ok {
			return -1
		}
		return o.At
	}

	// end returns the offset after the last message of umh.messages.
	end := func(ctx context.Context) int64 {
		ends, err := admin.ListEndOffsets(ctx, Topic)
		Expect(err).NotTo(HaveOccurred())
		o, ok := ends.Lookup(Topic, 0)
		Expect(ok).To(BeTrue())
		return o.Offset
	}

	// run starts an input in a stream and returns the topics it emitted and
	// a function that stops the stream.
	run := func(input string, group string) (func() []string, func()) {
		b := service.NewStreamBuilder()
		Expect(b.SetLoggerYAML("level: warn")).To(Succeed())
		Expect(b.AddInputYAML(fmt.Sprintf("%s:\n  consumer_group: %s\n  broker_address: %s\n", input, group, broker))).To(Succeed())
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

		outputs, stop := run("uns_stream_copy_test", "it-copy")
		Consistently(outputs).WithTimeout(2 * time.Second).Should(BeEmpty())
		produce(ctx, 2)
		Eventually(outputs).WithTimeout(10 * time.Second).Should(Equal([]string{"umh.v1.acme._raw.out", "umh.v1.acme._raw.out"}))
		stop()

		produce(ctx, 2) // while stopped: emitted after the restart, once
		outputs, stop = run("uns_stream_copy_test", "it-copy")
		Eventually(outputs).WithTimeout(10 * time.Second).Should(HaveLen(2))
		Consistently(outputs).WithTimeout(2 * time.Second).Should(HaveLen(2))
		stop()

		Expect(copyNotLive.Load()).To(BeZero(), "a stateless input read messages before its offset")
	}, NodeTimeout(2*time.Minute))

	It("commits where a new consumer group starts before it reads, so that it resumes there", func(ctx SpecContext) {
		produce(ctx, 2) // before the first start: never read
		start := end(ctx)

		_, stop := run("uns_stream_drop_test", "it-new")
		// No message arrives after the start, so only Connect can commit.
		Eventually(func() int64 { return committed(ctx, "it-new") }).WithTimeout(30 * time.Second).Should(Equal(start))
		// The input read nothing, so Close commits nothing: as if it was
		// killed.
		stop()
		Expect(committed(ctx, "it-new")).To(Equal(start))

		before := dropped.Load()
		produce(ctx, 2) // while stopped: handled after the restart
		_, stop = run("uns_stream_drop_test", "it-new")
		Eventually(dropped.Load).WithTimeout(30 * time.Second).Should(Equal(before + 2))
		stop()
	}, NodeTimeout(2*time.Minute))

	It("commits what it read while the operator emits nothing", func(ctx SpecContext) {
		before := dropped.Load()
		_, stop := run("uns_stream_drop_test", "it-drop")
		// The input needs a moment to connect. Write a message every 100 ms
		// until the operator got one.
		Eventually(func() int64 {
			produce(ctx, 1)
			return dropped.Load()
		}).WithPolling(100 * time.Millisecond).WithTimeout(30 * time.Second).Should(BeNumerically(">", before))
		produce(ctx, 5)
		last := end(ctx)

		// The output acknowledges no batch, and the stream runs on: only
		// ReadBatch can commit.
		Eventually(func() int64 { return committed(ctx, "it-drop") }).WithTimeout(5 * time.Second).Should(Equal(last))
		stop()
	}, NodeTimeout(time.Minute))

	// policy returns the cleanup.policy of umh.messages.
	policy := func(ctx context.Context) string {
		configs, err := admin.DescribeTopicConfigs(ctx, Topic)
		Expect(err).NotTo(HaveOccurred())
		topic, err := configs.On(Topic, nil)
		Expect(err).NotTo(HaveOccurred())
		for _, c := range topic.Configs {
			if c.Key == "cleanup.policy" {
				return c.MaybeValue()
			}
		}
		return ""
	}

	// setDefaultPolicy sets the cleanup.policy of the topics without their
	// own, as umh-core does with defaultTopicCleanupPolicy.
	setDefaultPolicy := func(ctx context.Context, p string) {
		url, err := container.AdminAPIAddress(ctx)
		Expect(err).NotTo(HaveOccurred())
		body := fmt.Sprintf(`{"upsert":{"log_cleanup_policy":%q},"remove":[]}`, p)
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, url+"/v1/cluster_config", strings.NewReader(body))
		Expect(err).NotTo(HaveOccurred())
		resp, err := http.DefaultClient.Do(req)
		Expect(err).NotTo(HaveOccurred())
		Expect(resp.Body.Close()).To(Succeed())
		Expect(resp.StatusCode).To(Equal(http.StatusOK))
		Eventually(func() string { return policy(ctx) }).WithTimeout(10 * time.Second).Should(Equal(p))
	}

	// setTopicPolicy gives umh.messages a cleanup.policy of its own, as the uns
	// output does when it creates the topic.
	setTopicPolicy := func(ctx context.Context, p string) {
		resps, err := admin.AlterTopicConfigs(ctx, []kadm.AlterConfig{{Op: kadm.SetConfig, Name: "cleanup.policy", Value: &p}}, Topic)
		Expect(err).NotTo(HaveOccurred())
		for _, r := range resps {
			Expect(r.Err).NotTo(HaveOccurred())
		}
		Eventually(func() string { return policy(ctx) }).WithTimeout(10 * time.Second).Should(Equal(p))
	}

	// connect connects an input and closes it again, and returns the error of
	// Connect.
	connect := func(ctx context.Context, group string, opts Options, newOperator func() Operator) error {
		conf, err := service.NewConfigSpec().Fields(Fields()...).ParseYAML(fmt.Sprintf("consumer_group: %s\nbroker_address: %s\n", group, broker), nil)
		Expect(err).NotTo(HaveOccurred())
		in, err := NewInput(conf, service.MockResources(), opts, newOperator)
		Expect(err).NotTo(HaveOccurred())
		if err := in.Connect(ctx); err != nil {
			return err
		}
		return in.Close(ctx)
	}

	It("refuses a stateful operator on a compacted umh.messages, and says what to change", func(ctx SpecContext) {
		stateful := Options{Name: "uns_stream_count_test", Classifier: countClassifier, Kinds: countKinds}
		newCount := func() Operator { return &countOperator{} }
		stateless := Options{Name: "uns_stream_drop_test", Classifier: dropClassifier, Kinds: dropKinds}
		newDrop := func() Operator { return dropOperator{} }

		// umh-core without defaultTopicCleanupPolicy in its config.yaml.
		setDefaultPolicy(ctx, "compact")
		err := connect(ctx, "it-stateful", stateful, newCount)
		Expect(err).To(MatchError(HavePrefix("[error_kind=uns_stream_count_test::topic_compacted error_owner=user] ")))
		Expect(err).To(MatchError(ContainSubstring("Set defaultTopicCleanupPolicy: delete under internal.redpanda.redpandaServiceConfig.topic")))
		Expect(countClassifier.Classify(err)).To(Equal(countKinds.topicCompacted))
		Expect(committed(ctx, "it-stateful")).To(Equal(int64(-1)), "a refused input committed")
		// A stateless operator reads only from its committed offset.
		Expect(connect(ctx, "it-stateless", stateless, newDrop)).To(Succeed())
		setDefaultPolicy(ctx, "delete")

		// The policy that the uns output gives umh.messages when it creates it.
		setTopicPolicy(ctx, "compact,delete")
		err = connect(ctx, "it-stateful", stateful, newCount)
		Expect(err).To(MatchError(ContainSubstring("rpk topic alter-config umh.messages --set cleanup.policy=delete")))
		Expect(countClassifier.Classify(err)).To(Equal(countKinds.topicCompacted))

		setTopicPolicy(ctx, "delete")
		Expect(connect(ctx, "it-stateful", stateful, newCount)).To(Succeed())
	}, NodeTimeout(time.Minute))
})
