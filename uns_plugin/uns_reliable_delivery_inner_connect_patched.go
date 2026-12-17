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

package uns_plugin

import (
	"fmt"
	"strconv"

	"github.com/redpanda-data/benthos/v4/public/service"
	"gopkg.in/yaml.v3"

	// Added by patches/connect-redpanda-forward.patch (make patch-connect).
	"github.com/redpanda-data/connect/v4/public/components/kafka/redpandaforward"
)

// reliableFetchMinBytes is the reliable-delivery engine's fetch minimum. The
// default engine's 1 MB minimum (defaultFetchMinBytes in uns_input_config.go)
// makes a sparse stream wait for the whole fetch_max_wait, which measured
// ~0.5 s p50 per UNS hop (ENG-5105); 1 byte is franz-go's and connect's own
// default and answers as soon as any record exists. fetch_min_bytes does not bound the
// response size, so it plays no part in the OOM tuning: fetch_max_bytes and
// fetch_max_partition_bytes do.
const reliableFetchMinBytes = 1

// reliableMaxYieldBatchBytes and reliablePartitionBufferBytes are the
// largest batch the engine hands to the pipeline and the read-ahead a
// partition holds until it is acknowledged.
const (
	reliableMaxYieldBatchBytes   = "32KB"
	reliablePartitionBufferBytes = "1MB"
)

// redpandaConfigYAML translates a redpandaTarget into a redpanda input
// config. auto_replay_nacks is pinned true for at-least-once delivery, and
// client_id, commit_period and the fetch settings are pinned so a connect
// default change cannot alter them. The commit period is kgo's 100 ms
// floor, so acked readings are committed soon after the ack. The fetch minimum
// is 1 byte - connect's own default - so a sparse stream is not delayed by
// the default engine's 1 MB minimum.
func redpandaConfigYAML(target redpandaTarget) (string, error) {
	redpandaConfigText, err := yaml.Marshal(map[string]any{
		"seed_brokers":      target.seedBrokers,
		"topics":            []string{target.kafkaTopic},
		"consumer_group":    target.consumerGroup,
		"client_id":         defaultClientID,
		"start_offset":      "earliest",
		"commit_period":     "100ms",
		"auto_replay_nacks": true,
		"key_pattern":       target.keyPattern,
		// The fetch byte fields are string fields upstream.
		"fetch_max_bytes":           strconv.FormatFloat(defaultFetchMaxBytes, 'f', -1, 64),
		"fetch_max_partition_bytes": strconv.FormatFloat(defaultFetchMaxPartitionBytes, 'f', -1, 64),
		"fetch_min_bytes":           strconv.FormatFloat(reliableFetchMinBytes, 'f', -1, 64),
		"fetch_max_wait":            defaultFetchMaxWaitTime.String(),
		"conn_idle_timeout":         defaultConnIdleTimeout.String(),
		// The batch size and read-ahead buffer docs/input/uns-input.md
		// describes; these are connect's defaults, pinned here.
		"max_yield_batch_bytes":  reliableMaxYieldBatchBytes,
		"partition_buffer_bytes": reliablePartitionBufferBytes,
	})
	if err != nil {
		return "", err
	}
	return string(redpandaConfigText), nil
}

// buildReliableDeliveryInner builds connect's redpanda input from the translated
// config. It does not dial the broker; that happens on Connect.
func buildReliableDeliveryInner(resources *service.Resources, target redpandaTarget) (service.BatchInput, error) {
	redpandaConfigText, err := redpandaConfigYAML(target)
	if err != nil {
		return nil, fmt.Errorf("uns: translating the config for the redpanda input: %w", err)
	}
	parsed, err := service.NewConfigSpec().Fields(redpandaforward.ConfigFields()...).ParseYAML(redpandaConfigText, nil)
	if err != nil {
		return nil, fmt.Errorf("uns: the redpanda input rejected the translated config: %w", err)
	}
	inner, err := redpandaforward.NewRedpandaInput(parsed, resources)
	if err != nil {
		return nil, fmt.Errorf("uns: building the redpanda input: %w", err)
	}
	return inner, nil
}
