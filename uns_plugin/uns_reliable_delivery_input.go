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

// The reliable-delivery engine consumes one Kafka topic through connect's
// redpanda input and delivers only the records whose Kafka key matches
// umh_topics. The uns input routes to it when the compatibility flag
// reliable_delivery is true; otherwise it uses the legacy implementation in
// uns_input.go. It has no plugin registration of its own.

package uns_plugin

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/twmb/franz-go/pkg/kgo"
)

// redpandaTarget names the Kafka consumer the reliable-delivery engine builds
// from connect's redpanda input: the brokers to dial, the topic to read, the
// group to commit under, and the umh_topics filter as one alternation. Named
// fields keep a topic/consumer-group swap from compiling silently on the way
// through buildReliableDeliveryInner, redpandaConfigYAML and the unpatched
// stub.
type redpandaTarget struct {
	seedBrokers   []string
	kafkaTopic    string
	consumerGroup string
	// keyPattern is the compiled umh_topics alternation, serialized back to
	// text for the redpanda input's key_pattern.
	keyPattern string
}

// newReliableDeliveryInput validates the parsed uns config and returns the
// reliable-delivery engine: connect's redpanda reader wrapped with the
// umh_topics key filter.
func newReliableDeliveryInput(config UnsInputConfig, resources *service.Resources) (service.BatchInput, error) {
	var seedBrokers []string
	for _, broker := range strings.Split(config.brokerAddress, ",") {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			continue
		}
		seedBrokers = append(seedBrokers, broker)
	}
	if len(seedBrokers) == 0 {
		return nil, errors.New("broker_address must not be empty: set host:port, for example localhost:9092")
	}

	if config.consumerGroup == "" {
		return nil, errors.New("consumer_group must not be empty: set a name unique to this consumer, for example analytics_reader")
	}

	if !isLegalKafkaTopicName(config.inputKafkaTopic) {
		return nil, fmt.Errorf("kafka_topic %q is not a legal Kafka topic name: use 1-249 letters, digits, '.', '_' or '-'", config.inputKafkaTopic)
	}

	keyFilter, err := newUmhTopicsFilter(config.umhTopics)
	if err != nil {
		return nil, err
	}

	inner, err := buildReliableDeliveryInner(resources, redpandaTarget{
		seedBrokers:   seedBrokers,
		kafkaTopic:    config.inputKafkaTopic,
		consumerGroup: config.consumerGroup,
		keyPattern:    keyFilter.re.String(),
	})
	if err != nil {
		return nil, err
	}

	return &reliableDeliveryInput{
		inner:            inner,
		keyFilter:        keyFilter,
		metadataFormat:   config.metadataFormat,
		keylessCounter:   resources.Metrics().NewCounter("dropped_keyless"),
		unmatchedCounter: resources.Metrics().NewCounter("dropped_unmatched_key"),
	}, nil
}

// reliableDeliveryInput wraps the redpanda reader and applies the umh_topics key filter.
type reliableDeliveryInput struct {
	// inner is connect's redpanda reader.
	inner     service.BatchInput
	keyFilter *umhTopicsFilter

	// metadataFormat mirrors the uns input's metadata_format field: it decides
	// whether a Kafka header reaches the pipeline as a string or as []byte.
	// Connect's reader always sets headers as strings, so bytes mode sets them
	// again as []byte from the raw header slice it keeps alongside.
	metadataFormat MetadataFormat

	// keylessCounter counts records dropped because their key is empty.
	// TODO(ENG-5125): a producer header named "kafka_key" overrides the record
	// key in connect's metadata, so such a record can be delivered under a
	// spoofed UMH topic. Detect and drop it.
	keylessCounter *service.MetricCounter

	// unmatchedCounter counts keyed records that reach ReadBatch but match no
	// pattern. Connect's key_pattern pre-filter drops most of them first, so
	// in practice only a record whose kafka_key metadata was overridden by a
	// producer header gets here (ENG-5125).
	unmatchedCounter *service.MetricCounter
}

func (i *reliableDeliveryInput) Connect(ctx context.Context) error {
	return i.inner.Connect(ctx)
}

func (i *reliableDeliveryInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		batch, ack, err := i.inner.ReadBatch(ctx)
		if err != nil {
			return nil, nil, err
		}
		kept := i.keepMatching(batch)
		if len(kept) > 0 {
			return kept, ack, nil
		}
		// Benthos discards an empty batch without calling its AckFunc, which
		// would leave the offset uncommitted and stall the partition. Ack the
		// filtered poll ourselves and read the next one.
		if ackErr := ack(ctx, nil); ackErr != nil {
			return nil, nil, ackErr
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
}

func (i *reliableDeliveryInput) Close(ctx context.Context) error {
	return i.inner.Close(ctx)
}

// keepMatching returns the messages of batch whose Kafka key matches
// umh_topics and drops the rest, counting each drop in dropped_keyless or
// dropped_unmatched_key. Connect's key_pattern matches an empty key under ".*",
// so this filter is the one that enforces "an empty key never matches": a
// delivered keyless record would be rejected by the uns output and
// redelivered forever.
func (i *reliableDeliveryInput) keepMatching(batch service.MessageBatch) service.MessageBatch {
	kept := make(service.MessageBatch, 0, len(batch))
	for _, msg := range batch {
		// A message without kafka_key reads as an empty key: connect sets
		// kafka_key on every message it builds, so only a hand-built one
		// lacks it.
		key, _ := msg.MetaGet("kafka_key")
		if !i.keyFilter.matches(key) {
			if key == "" {
				i.keylessCounter.Incr(1)
			} else {
				i.unmatchedCounter.Incr(1)
			}
			continue
		}
		// Set the headers again first, then the reserved keys, so a producer
		// header named umh_topic or kafka_msg_key cannot overwrite the value
		// taken from the record key. The legacy processor orders it the
		// same way (uns_input_processor.go). Getting this backwards lets
		// a record that passed the umh_topics filter be written under a
		// topic the filter never saw.
		if i.metadataFormat == MetadataFormatBytes {
			setHeadersAsBytes(msg)
		}
		// The uns output reads umh_topic as the Kafka key and rejects a
		// record without it.
		msg.MetaSetMut("umh_topic", key)
		// The legacy implementation sets kafka_msg_key to the raw key, so
		// a pipeline that reads it keeps getting []byte either way.
		msg.MetaSetMut("kafka_msg_key", []byte(key))
		// The legacy implementation sets kafka_timestamp_ms as a decimal
		// string, connect as an int64, so a mapping that reads
		// @kafka_timestamp_ms would get another type after the switch. A
		// producer header of that name has already replaced connect's value
		// (a string, or []byte after setHeadersAsBytes); only its type is
		// restored here, not the record timestamp.
		if ts, ok := msg.MetaGetMut("kafka_timestamp_ms"); ok {
			switch v := ts.(type) {
			case int64:
				msg.MetaSetMut("kafka_timestamp_ms", strconv.FormatInt(v, 10))
			case []byte:
				msg.MetaSetMut("kafka_timestamp_ms", string(v))
			}
		}
		// Strip connect's internal header slice so it does not round-trip
		// into downstream Kafka headers.
		msg.MetaDelete(rpcnKafkaHeadersKey)
		kept = append(kept, msg)
	}
	return kept
}

// umhTopicsFilter is the compiled umh_topics filter: the configured patterns
// combined into one alternation, matched against each record's Kafka key.
type umhTopicsFilter struct {
	re *regexp.Regexp
}

// newUmhTopicsFilter compiles the umh_topics patterns into one alternation,
// (?:p1)|(?:p2)|..., joined by the same helper the uns input uses. An empty
// list or an empty element is rejected because it would match every key.
func newUmhTopicsFilter(patterns []string) (*umhTopicsFilter, error) {
	if len(patterns) == 0 {
		return nil, errors.New(`umh_topics must not be empty: to read the whole namespace, set umh_topics: [".*"]`)
	}
	for i, pattern := range patterns {
		if strings.TrimSpace(pattern) == "" {
			return nil, fmt.Errorf("umh_topics pattern at index %d must not be empty or whitespace-only (an empty pattern matches every key)", i)
		}
		// Compile each pattern on its own so the error names the culprit.
		if _, err := regexp.Compile(pattern); err != nil {
			return nil, fmt.Errorf("invalid umh_topics pattern at index %d: %q: %w", i, pattern, err)
		}
	}
	// RE2's size limit applies to the whole alternation, so the join can
	// still fail.
	re, err := regexp.Compile(joinTopicPatterns(patterns))
	if err != nil {
		return nil, fmt.Errorf("the umh_topics patterns together are too large for RE2: use fewer or simpler patterns: %w", err)
	}
	return &umhTopicsFilter{re: re}, nil
}

// matches reports whether a record with the given Kafka key is delivered. An
// empty key never matches, unlike in the uns input: the uns output would reject
// it and the record would be redelivered forever.
func (f *umhTopicsFilter) matches(key string) bool {
	return key != "" && f.re.MatchString(key)
}

// legalKafkaTopicName is Kafka's own topic-name character rule
// (kafka.common.Topic): 1-249 chars from [a-zA-Z0-9._-].
var legalKafkaTopicName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

// isLegalKafkaTopicName reports whether name is a legal Kafka topic name:
// 1-249 chars from [a-zA-Z0-9._-] and not one of the reserved names "." or
// "..", which match the character rule.
func isLegalKafkaTopicName(name string) bool {
	return legalKafkaTopicName.MatchString(name) && name != "." && name != ".."
}

// rpcnKafkaHeadersKey is the metadata key under which connect's redpanda input
// stores the raw kgo header slice. It is connect-internal and may change on a
// connect upgrade.
const rpcnKafkaHeadersKey = "__rpcn_kafka_headers"

// setHeadersAsBytes sets each Kafka header again as []byte, which is what the
// legacy implementation does under metadata_format: bytes. Connect stores the
// raw header list beside the per-key string values, so this reproduces the
// original bytes exactly rather than converting a string back.
func setHeadersAsBytes(msg *service.Message) {
	raw, ok := msg.MetaGetMut(rpcnKafkaHeadersKey)
	if !ok {
		return
	}
	headers, ok := raw.([]kgo.RecordHeader)
	if !ok {
		return
	}
	for _, h := range headers {
		msg.MetaSetMut(h.Key, h.Value)
	}
}
