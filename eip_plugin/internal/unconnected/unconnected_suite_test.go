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

package unconnected

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestUnconnected(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Unconnected Suite")
}

// statusPresent reports whether err carries a CIP status, the question
// StatusOf answers with its second return value. Specs that only ask the
// question read better for it.
func statusPresent(err error) bool {
	_, ok := StatusOf(err)

	return ok
}
