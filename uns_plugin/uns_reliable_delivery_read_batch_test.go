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

package uns_plugin

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeBatchInput returns the queued batches in order and records each ack.
type fakeBatchInput struct {
	batches []service.MessageBatch
	acks    []error
	ackErr  error
}

func (f *fakeBatchInput) Connect(context.Context) error { return nil }

func (f *fakeBatchInput) ReadBatch(context.Context) (service.MessageBatch, service.AckFunc, error) {
	if len(f.batches) == 0 {
		return nil, nil, service.ErrEndOfInput
	}
	batch := f.batches[0]
	f.batches = f.batches[1:]
	return batch, func(_ context.Context, err error) error {
		f.acks = append(f.acks, err)
		return f.ackErr
	}, nil
}

func (f *fakeBatchInput) Close(context.Context) error { return nil }

// keyedMessage is a message as connect's redpanda input emits it.
func keyedMessage(key string) *service.Message {
	msg := service.NewMessage([]byte("v"))
	msg.MetaSetMut("kafka_key", key)
	msg.MetaSetMut(rpcnKafkaHeadersKey, "raw")
	return msg
}

func meta(msg *service.Message, key string) string {
	v, _ := msg.MetaGet(key)
	return v
}

// Needs no broker and no connect patches, so it runs in the unpatched lane.
var _ = Describe("reliable delivery ReadBatch", func() {
	var fake *fakeBatchInput
	var input *reliableDeliveryInput

	BeforeEach(func() {
		filter, err := newUmhTopicsFilter([]string{`^umh\.v1\.acme\..+`})
		Expect(err).NotTo(HaveOccurred())
		fake = &fakeBatchInput{}
		input = &reliableDeliveryInput{inner: fake, keyFilter: filter}
	})

	It("delivers matching records with umh_topic set and connect's header slice removed", func() {
		fake.batches = []service.MessageBatch{{keyedMessage("umh.v1.acme._raw.temp")}}

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		Expect(meta(batch[0], "umh_topic")).To(Equal("umh.v1.acme._raw.temp"))
		Expect(meta(batch[0], "kafka_msg_key")).To(Equal("umh.v1.acme._raw.temp"))
		_, hasHeaders := batch[0].MetaGet(rpcnKafkaHeadersKey)
		Expect(hasHeaders).To(BeFalse())
	})

	It("delivers kafka_timestamp_ms as a decimal string, as the default engine does", func() {
		msg := keyedMessage("umh.v1.acme._raw.temp")
		msg.MetaSetMut("kafka_timestamp_ms", int64(1700000000123)) // as connect sets it
		fake.batches = []service.MessageBatch{{msg}}

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		// MetaGet stringifies, so it would hide an int64.
		v, ok := batch[0].MetaGetMut("kafka_timestamp_ms")
		Expect(ok).To(BeTrue())
		Expect(v).To(Equal("1700000000123"))
	})

	It("delivers a kafka_timestamp_ms header as a string under metadata_format: bytes", func() {
		input.metadataFormat = MetadataFormatBytes
		msg := keyedMessage("umh.v1.acme._raw.temp")
		// Connect has already let the producer header replace its int64.
		msg.MetaSetMut("kafka_timestamp_ms", "42")
		msg.MetaSetMut(rpcnKafkaHeadersKey, []kgo.RecordHeader{{Key: "kafka_timestamp_ms", Value: []byte("42")}})
		fake.batches = []service.MessageBatch{{msg}}

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		v, _ := batch[0].MetaGetMut("kafka_timestamp_ms")
		Expect(v).To(Equal("42"), "setHeadersAsBytes sets the header as []byte; the engine turns it back into the string type the default engine delivers. Unlike the default engine, the header's value replaces the record timestamp.")
	})

	It("drops messages without kafka_key, keyless and non-matching records", func() {
		fake.batches = []service.MessageBatch{{
			keyedMessage(""),
			keyedMessage("umh.v1.other._raw.temp"),
			keyedMessage("umh.v1.acme._raw.temp"),
			service.NewMessage(nil),
		}}

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		Expect(meta(batch[0], "umh_topic")).To(Equal("umh.v1.acme._raw.temp"))
		Expect(fake.acks).To(BeEmpty(), "a delivered batch is acked by the pipeline, not by reliable delivery")
	})

	It("drops a record whose kafka_key header is null, even under \".*\"", func() {
		filter, err := newUmhTopicsFilter([]string{".*"})
		Expect(err).NotTo(HaveOccurred())
		input.keyFilter = filter
		// Connect stores a header with a null value as nil metadata, and that
		// header replaces the record key. MetaGet would read it as "null".
		nullKey := service.NewMessage([]byte("v"))
		nullKey.MetaSetMut("kafka_key", nil)
		nullKey.MetaSetMut(rpcnKafkaHeadersKey, []kgo.RecordHeader{{Key: "kafka_key", Value: nil}})
		fake.batches = []service.MessageBatch{
			{nullKey},
			{keyedMessage("umh.v1.acme._raw.temp")},
		}

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		Expect(meta(batch[0], "umh_topic")).To(Equal("umh.v1.acme._raw.temp"),
			"the null-keyed record must be dropped as keyless, not delivered under the topic \"null\" that the uns output rejects forever")
		Expect(fake.acks).To(Equal([]error{nil}), "the emptied batch is acked by ReadBatch itself")
	})

	DescribeTable("reads kafka_key as the filter key",
		func(set func(*service.Message), want string) {
			msg := service.NewMessage(nil)
			set(msg)
			Expect(kafkaKey(msg)).To(Equal(want))
		},
		Entry("missing", func(*service.Message) {}, ""),
		Entry("null header", func(m *service.Message) { m.MetaSetMut("kafka_key", nil) }, ""),
		Entry("empty string", func(m *service.Message) { m.MetaSetMut("kafka_key", "") }, ""),
		Entry("string", func(m *service.Message) { m.MetaSetMut("kafka_key", "umh.v1.a") }, "umh.v1.a"),
		Entry("bytes", func(m *service.Message) { m.MetaSetMut("kafka_key", []byte("umh.v1.a")) }, "umh.v1.a"),
		Entry("other type falls back to MetaGet", func(m *service.Message) { m.MetaSetMut("kafka_key", int64(7)) }, "7"),
	)

	It("acks a fully filtered batch itself and returns the next batch", func() {
		fake.batches = []service.MessageBatch{
			{keyedMessage("umh.v1.other._raw.temp"), service.NewMessage(nil)},
			{keyedMessage("umh.v1.acme._raw.temp")},
		}

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(batch).To(HaveLen(1))
		Expect(fake.acks).To(Equal([]error{nil}))
	})

	It("returns the error when acking a fully filtered batch fails", func() {
		ackErr := errors.New("commit failed")
		fake.ackErr = ackErr
		fake.batches = []service.MessageBatch{{service.NewMessage(nil)}}

		_, _, err := input.ReadBatch(context.Background())
		Expect(err).To(MatchError(ackErr))
	})

	It("stops reading after a fully filtered batch once the context is cancelled", func() {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		fake.batches = []service.MessageBatch{{service.NewMessage(nil)}, {keyedMessage("umh.v1.acme._raw.temp")}}

		_, _, err := input.ReadBatch(ctx)
		Expect(err).To(MatchError(context.Canceled))
		Expect(fake.batches).To(HaveLen(1), "the next batch must not be read")
	})

	It("passes the inner reader's error through", func() {
		_, _, err := input.ReadBatch(context.Background())
		Expect(err).To(MatchError(service.ErrEndOfInput))
	})
})
