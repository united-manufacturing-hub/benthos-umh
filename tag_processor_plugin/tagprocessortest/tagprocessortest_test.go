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

package tagprocessortest_test

import (
	. "github.com/onsi/ginkgo/v2"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/united-manufacturing-hub/benthos-umh/tag_processor_plugin/tagprocessortest"
)

var _ = Describe("ExpectTagProcessorKeepsValue", func() {
	// float32(0.1) is 0.10000000149011612 as a float64, but its text is 0.1
	It("accepts a float32 the plugin wrote with its shortest text", func() {
		tagprocessortest.ExpectTagProcessorKeepsValue(float32(0.1), service.NewMessage([]byte("0.1")))
	})
})
