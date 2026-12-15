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

package map_plugin

import (
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/errclass"
	"github.com/united-manufacturing-hub/benthos-umh/pkg/umh/unsstream"
)

// The Kinds of the warnings and errors the map input logs. umh-core groups
// log lines by them. The map logs a warning for every live message it skips
// because the message does not fit the config, with the Kind named like the
// outcome that counts the message in map_messages.
var (
	component = errclass.NewComponent("map")

	inputKinds       = unsstream.DeclareKinds(component)   // read_failed, commit_failed, topic_recreated, topic_compacted
	kindMissingField = component.UserKind("missing_field") // a field that rename or cast names is missing
	kindCastFailed   = component.UserKind("cast_failed")   // a value cannot be cast without changing it
	kindConflict     = component.UserKind("conflict")      // rename or add would replace a field the payload has
	kindWrongFormat  = component.UserKind("wrong_format")  // the result is not of output_format

	classifier = component.Classifier()
)
