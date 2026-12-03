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

package jsruntime

import (
	"encoding/json"
	"fmt"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// MessageToJS builds a fresh object a script sees: payload, plus the
// message's metadata merged under "meta". Fresh per call, on purpose:
// every stage of both plugins converts from the benthos message it was
// handed, so nothing a script set on the previous object can survive into
// the next conversion — state travels through the message (msg.meta), not
// through the object this function returns. A caller wanting to carry a
// previous stage's object has to say so where that decision is visible,
// not pass a map in here.
//
// The payload rule is the one both plugins shared verbatim: the bytes are
// JSON-unmarshalled when parseable, else passed as the raw string. The
// metadata walk is indiscriminate — internal keys like _initialMetadata are
// part of what a script sees, on purpose.
func MessageToJS(msg *service.Message) (map[string]any, error) {
	into := make(map[string]any)

	msgBytes, err := msg.AsBytes()
	if err != nil {
		return nil, fmt.Errorf("failed to convert message to bytes: %w", err)
	}

	var jsondata any
	err = json.Unmarshal(msgBytes, &jsondata)
	if err == nil {
		into["payload"] = jsondata
	} else {
		into["payload"] = string(msgBytes)
	}

	meta := make(map[string]any)
	into["meta"] = meta
	if err = msg.MetaWalkMut(func(key string, value any) error {
		meta[key] = value
		return nil
	}); err != nil {
		return nil, fmt.Errorf("failed to walk message metadata: %w", err)
	}

	return into, nil
}

// PayloadFrom reports the payload the script returned and whether it set one
// at all, in the shape cache.Cache.Get already uses. A caller decides what a
// missing payload means: the two plugins disagree today and that disagreement
// is a drop policy, not a parse result.
func PayloadFrom(returned any) (any, bool) {
	returnedMsg, ok := returned.(map[string]any)
	if !ok {
		return nil, false
	}
	payload, exists := returnedMsg["payload"]
	if !exists {
		return nil, false
	}
	return payload, true
}

// ApplyMeta validates the returned object's meta and writes it onto to. The
// error is what a caller counts as a bad return: a value that is not a
// message object at all, or a meta that is not an object.
//
// The error texts are the ones both plugins logged before this package
// existed, byte for byte.
func ApplyMeta(returned any, to *service.Message) error {
	returnedMsg, ok := returned.(map[string]any)
	if !ok {
		return fmt.Errorf("function must return a message object or null")
	}

	if meta, exists := returnedMsg["meta"]; exists && meta != nil {
		metaMap, ok := meta.(map[string]any)
		if !ok {
			return fmt.Errorf("message meta must be an object, got %T", meta)
		}
		setMetaFromJS(to, metaMap)
	}
	return nil
}

// setMetaFromJS copies JS meta values onto a service.Message, skipping nil
// top-level values. Maps/slices are JSON-marshaled; other values use fmt %v.
func setMetaFromJS(newMsg *service.Message, meta map[string]any) {
	for k, val := range meta {
		if val == nil {
			continue
		}
		switch val.(type) {
		case map[string]any, []any:
			b, err := json.Marshal(val)
			if err != nil {
				// json.Marshal errors on NaN/+Inf; fall back to %v to avoid an empty Kafka header.
				newMsg.MetaSet(k, fmt.Sprintf("%v", val))
				continue
			}
			newMsg.MetaSet(k, string(b))
		default:
			newMsg.MetaSet(k, fmt.Sprintf("%v", val))
		}
	}
}
