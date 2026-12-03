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
	"github.com/redpanda-data/benthos/v4/public/service"
)

// A DropReason is the operator-facing string on messages_dropped. It is a
// named type because the set has already been relabeled once. These eight
// are the whole set the two plugins use today, counted rather than guessed:
// a typed parameter that misses a call site does not compile, which is the
// point. The last two are carried here even though only tag_processor
// produces them today, and produces them as a value rather than a literal:
// constructFinalMessage returns its reason, so the eight-value set is what
// RecordDrop can be called with, and a ninth value cannot appear silently.
type DropReason string

const (
	// ReasonJSThrow is a fault in the user's script: a thrown error, or a
	// failure to bind the script's own globals.
	ReasonJSThrow DropReason = "js_throw"
	// ReasonBadReturn is a returned value that is not a message object.
	ReasonBadReturn DropReason = "bad_return"
	// ReasonBadArrayElement is one malformed element of a returned array;
	// its siblings still flow.
	ReasonBadArrayElement DropReason = "bad_array_element"
	// ReasonValidation is tag_processor's missing-required-fields drop.
	ReasonValidation DropReason = "validation_missing_fields"
	// ReasonInfraFailed is a failure in the infrastructure around the script.
	ReasonInfraFailed DropReason = "infra_failed"
	// ReasonDeliberate is a script that returned nothing on purpose.
	ReasonDeliberate DropReason = "deliberate"
	// ReasonValueConvertFailed is tag_processor's failure to convert a
	// value or copy metadata while building the final message.
	ReasonValueConvertFailed DropReason = "value_convert_failed"
	// ReasonTopicBuildFailed is tag_processor's failure to construct the
	// umh_topic for the final message.
	ReasonTopicBuildFailed DropReason = "topic_build_failed"
)

// RecordDrop counts a dropped message and logs why.
//
// Dropping (not forwarding) is intentional: errored messages lack umh_topic,
// so forwarding would nack the batch. Never errors or panics.
func RecordDrop(m *service.MetricCounter, log *service.Logger, r DropReason, plugin string, stage string, msg *service.Message, err error) {
	m.Incr(1, string(r))

	topic, exists := msg.MetaGet("umh_topic")
	if !exists || topic == "" {
		topic = "<none>"
	}

	log.Warnf("%s: dropped message (reason=%s, umh_topic=%s, stage=%s) %v", plugin, r, topic, stage, err)
}
