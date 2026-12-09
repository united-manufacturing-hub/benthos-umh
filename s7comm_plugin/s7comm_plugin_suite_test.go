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

package s7comm_plugin

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
)

func TestS7commPlugin(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "S7commPlugin Suite")
}

// newTestInput builds an input without a connection for addresses. With a
// pduLength above 0 it builds the batches as Connect would after it negotiated
// that size.
func newTestInput(addresses []string, pduLength int) *input {
	parsed, err := parseAddresses(addresses)
	Expect(err).NotTo(HaveOccurred())
	in := &input{addresses: parsed, log: service.MockResources().Logger(), newClient: newGos7Client}
	if pduLength > 0 {
		in.batches, err = buildReadBatches(parsed, pduLength)
		Expect(err).NotTo(HaveOccurred())
	}

	return in
}

// noClose stands in for the close function of a gos7 connection a test does not open.
func noClose() error { return nil }

// tokensOf lists the tokens of a token-to-code map.
func tokensOf[T ~string](codes map[T]int) []string {
	tokens := make([]string, 0, len(codes))
	for token := range codes {
		tokens = append(tokens, string(token))
	}

	return tokens
}
