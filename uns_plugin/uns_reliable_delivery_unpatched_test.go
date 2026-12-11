//go:build !connect_patched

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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// Runs in the unpatched lane (make test-uns), unlike the specs labeled reliable_delivery.
var _ = Describe("uns reliable_delivery in an unpatched build", func() {
	It("fails at construction with a message the user can act on", func() {
		parsed, err := RegisterConfigSpec().ParseYAML("compatibility:\n  reliable_delivery: true\nconsumer_group: \"g\"\numh_topics: [\".*\"]\n", nil)
		Expect(err).NotTo(HaveOccurred())

		in, err := newUnsInput(parsed, service.MockResources())
		Expect(err).To(MatchError(errReliableDeliveryUnavailable))
		Expect(in).To(BeNil())
	})
})
