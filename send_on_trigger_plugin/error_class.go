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

package send_on_trigger_plugin

import (
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// The Kinds of the warnings and errors the send_on_trigger input logs.
// umh-core groups log lines by them.
var (
	component = errclass.NewComponent("send_on_trigger")

	inputKinds     = unsstream.DeclareKinds(component) // read_failed, commit_failed, topic_recreated, topic_compacted
	kindLateChange = component.UserKind("late_change") // a value reached the UNS after triggers it applies to

	classifier = component.Classifier()
)
