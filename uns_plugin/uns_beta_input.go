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
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/twmb/franz-go/pkg/kgo"
)

// newReliableDeliveryInput builds the redpanda reader from an already-parsed
// uns config, so the public uns configuration (including its umh_topic/topic
// aliases and metadata_format) selects the engine rather than a second schema.
// Building it does not dial the broker, so a config error fails at startup
// instead of on every Connect retry.
func newReliableDeliveryInput(cfg UnsInputConfig, res *service.Resources) (service.BatchInput, error) {
	var seedBrokers []string
	for _, b := range strings.Split(cfg.brokerAddress, ",") {
		if b = strings.TrimSpace(b); b != "" {
			seedBrokers = append(seedBrokers, b)
		}
	}
	if len(seedBrokers) == 0 {
		return nil, errors.New("broker_address must not be empty: set host:port, for example localhost:9092")
	}

	if cfg.consumerGroup == "" {
		return nil, errors.New("consumer_group must not be empty: set a name unique to this consumer, for example analytics_reader")
	}

	if !legalKafkaTopicName.MatchString(cfg.inputKafkaTopic) || cfg.inputKafkaTopic == "." || cfg.inputKafkaTopic == ".." {
		return nil, fmt.Errorf("kafka_topic %q is not a legal Kafka topic name: use 1-249 letters, digits, '.', '_' or '-'", cfg.inputKafkaTopic)
	}

	keyFilter, err := newBetaKeyFilter(cfg.umhTopics)
	if err != nil {
		return nil, err
	}

	inner, err := buildUnsBetaInner(res, seedBrokers, cfg.inputKafkaTopic, cfg.consumerGroup, keyFilter.re.String())
	if err != nil {
		return nil, err
	}

	return &unsBetaInput{
		inner:           inner,
		keyFilter:       keyFilter,
		metadataFormat:  cfg.metadataFormat,
		keylessCounter:  res.Metrics().NewCounter("dropped_keyless"),
		filteredCounter: res.Metrics().NewCounter("filtered_records"),
	}, nil
}

// unsBetaInput wraps the redpanda reader and applies the umh_topics key filter.
type unsBetaInput struct {
	// inner is connect's redpanda reader.
	inner     service.BatchInput
	keyFilter *betaKeyFilter

	// metadataFormat mirrors the uns input's metadata_format field: it decides
	// whether a Kafka header reaches the pipeline as a string or as []byte.
	// Connect's reader always sets headers as strings, so bytes mode re-stamps
	// them from the raw header slice it keeps alongside.
	metadataFormat MetadataFormat

	// keylessCounter counts records dropped because their key is empty.
	// TODO(ENG-5125): a producer header named "kafka_key" overrides the record
	// key in connect's metadata, so such a record can be delivered under a
	// spoofed UMH topic. Detect and drop it.
	keylessCounter *service.MetricCounter

	// filteredCounter counts keyed records that reach ReadBatch but match no
	// pattern. Connect's key_pattern pre-filter drops most of them first.
	filteredCounter *service.MetricCounter
}

func (i *unsBetaInput) Connect(ctx context.Context) error {
	return i.inner.Connect(ctx)
}

func (i *unsBetaInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		batch, ack, err := i.inner.ReadBatch(ctx)
		if err != nil {
			return batch, ack, err
		}
		// Connect's key_pattern matches an empty key under ".*", so this
		// filter is the one that enforces "an empty key never matches". A
		// delivered keyless record would be rejected by the uns output and
		// redelivered forever.
		kept := make(service.MessageBatch, 0, len(batch))
		for _, msg := range batch {
			key, ok := msg.MetaGet("kafka_key")
			// Connect's key_pattern pre-filter keeps the last dropped record of
			// a fetch as an empty placeholder without metadata, so its offset
			// still commits. Drop it.
			if !ok {
				continue
			}
			if !i.keyFilter.matches(key) {
				if key == "" {
					i.keylessCounter.Incr(1)
				} else {
					i.filteredCounter.Incr(1)
				}
				continue
			}
			// Restamp first, then the reserved keys, so a producer header
			// named umh_topic or kafka_msg_key cannot overwrite the value
			// taken from the record key. The legacy processor orders it the
			// same way (uns_input_processor.go). Getting this backwards lets
			// a record that passed the umh_topics filter be written under a
			// topic the filter never saw.
			if i.metadataFormat == MetadataFormatBytes {
				restampHeadersAsBytes(msg)
			}
			// The uns output reads umh_topic as the Kafka key and rejects a
			// record without it.
			msg.MetaSetMut("umh_topic", key)
			// The legacy implementation sets kafka_msg_key to the raw key, so
			// a pipeline that reads it keeps getting []byte either way.
			msg.MetaSetMut("kafka_msg_key", []byte(key))
			// Strip connect's internal header slice so it does not round-trip
			// into downstream Kafka headers.
			msg.MetaDelete(rpcnKafkaHeadersKey)
			kept = append(kept, msg)
		}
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

func (i *unsBetaInput) Close(ctx context.Context) error {
	return i.inner.Close(ctx)
}

// betaKeyFilter is the compiled umh_topics filter: the configured patterns
// combined into one alternation, matched against each record's Kafka key.
type betaKeyFilter struct {
	re *regexp.Regexp
}

// newBetaKeyFilter compiles the umh_topics patterns into one alternation,
// (?:p1)|(?:p2)|..., the same join the uns input uses. An empty list or
// an empty element is rejected because it would match every key.
func newBetaKeyFilter(patterns []string) (*betaKeyFilter, error) {
	if len(patterns) == 0 {
		return nil, errors.New(`umh_topics must not be empty: to read the whole namespace, set umh_topics: [".*"]`)
	}
	wrapped := make([]string, len(patterns))
	for i, pattern := range patterns {
		if strings.TrimSpace(pattern) == "" {
			return nil, fmt.Errorf("umh_topics pattern at index %d must not be empty or whitespace-only (an empty pattern matches every key)", i)
		}
		// Compile each pattern on its own so the error names the culprit.
		if _, err := regexp.Compile(pattern); err != nil {
			return nil, fmt.Errorf("invalid umh_topics pattern at index %d: %s - %w", i, pattern, err)
		}
		wrapped[i] = fmt.Sprintf("(?:%s)", pattern)
	}
	// RE2's size limit applies to the whole alternation, so the join can
	// still fail.
	re, err := regexp.Compile(strings.Join(wrapped, "|"))
	if err != nil {
		return nil, fmt.Errorf("the umh_topics patterns together are too large for RE2: use fewer or simpler patterns: %w", err)
	}
	return &betaKeyFilter{re: re}, nil
}

// matches reports whether a record with the given Kafka key is delivered. An
// empty key never matches, unlike in the uns input: the uns output would reject
// it and the record would be redelivered forever.
func (f *betaKeyFilter) matches(key string) bool {
	return key != "" && f.re.MatchString(key)
}

// legalKafkaTopicName is Kafka's own topic-name rule (kafka.common.Topic):
// 1-249 chars from [a-zA-Z0-9._-]. The reserved names "." and ".." match the
// pattern and are rejected separately in newUnsBeta.
var legalKafkaTopicName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

// rpcnKafkaHeadersKey is the metadata key under which connect's redpanda input
// stores the raw kgo header slice. It is connect-internal and may change on a
// connect upgrade.
const rpcnKafkaHeadersKey = "__rpcn_kafka_headers"

// restampHeadersAsBytes re-sets each Kafka header as []byte, which is what the
// legacy implementation does under metadata_format: bytes. Connect stores the
// raw header list beside the per-key string values, so this reproduces the
// original bytes exactly rather than converting a string back.
func restampHeadersAsBytes(msg *service.Message) {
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
