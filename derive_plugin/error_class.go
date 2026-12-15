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

package derive_plugin

import (
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// The Kinds of the warnings and errors the derive input logs. umh-core groups
// log lines by them.
var (
	component = errclass.NewComponent("derive")

	inputKinds            = unsstream.DeclareKinds(component)        // read_failed, commit_failed, topic_recreated, topic_compacted
	kindCalculationFailed = component.UserKind("calculation_failed") // the calculation of an event failed or returned no valid payload
	kindFormatChanged     = component.UserKind("format_changed")     // a result would mix time-series and relational payloads in one topic
	kindLateChange        = component.UserKind("late_change")        // a change of a with tag reached the UNS after events it applies to

	classifier = component.Classifier()
)
