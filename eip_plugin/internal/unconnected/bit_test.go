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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/united-manufacturing-hub/benthos-umh/eip_plugin/internal/faulteip"
)

var _ = Describe("a bit-selected read", func() {
	// A read that asks for a bit comes back as the bit or as a per-tag
	// error that leaves the session up. It never comes back as the whole
	// value, which a caller would publish as if it were the bit.
	It("hands back the bit of a DINT, both clear and set", func() {
		srv := faulteip.New(GinkgoT())
		// bits 0 and 6 set, bit 5 clear
		putDint(srv, "dint", 0x41)
		client := connectedClient(srv)

		var b bool
		Expect(client.Read("dint.5", &b)).To(Succeed())
		Expect(b).To(BeFalse(), "bit 5 of 0x41 is clear")

		putDint(srv, "dint", 1<<5)
		Expect(client.Read("dint.5", &b)).To(Succeed())
		Expect(b).To(BeTrue(), "bit 5 of 0x20 is set")
	})

	It("refuses a destination that is not a bool, instead of handing back the whole value", func() {
		srv := faulteip.New(GinkgoT())
		putDint(srv, "dint", 0x41)
		client := connectedClient(srv)

		var v int32
		err := client.Read("dint.5", &v)
		Expect(err).To(MatchError(ContainSubstring("a bit-selected tag reads one bool, not the configured 0xC4 - DINT")))
		Expect(v).To(BeZero(), "the whole DINT reached the caller")
		Expect(client.Connected()).To(BeTrue(), "the refused read dropped the session")

		Expect(client.Read("dint", &v)).To(Succeed(), "a plain read of the same tag")
		Expect(v).To(Equal(int32(0x41)))
	})

	It("refuses a slice destination by its element count", func() {
		srv := faulteip.New(GinkgoT())
		putDint(srv, "dint", 0x41)
		client := connectedClient(srv)

		arr := make([]int32, 2)
		err := client.Read("dint.5", arr)
		Expect(err).To(MatchError(ContainSubstring("a bit-selected tag reads one element, not 2")))
		Expect(arr).To(Equal([]int32{0, 0}), "values reached the caller")
		Expect(client.Connected()).To(BeTrue(), "the refused read dropped the session")
	})

	It("refuses a bit of a plain BOOL, which has no bits to take", func() {
		srv := faulteip.New(GinkgoT())
		srv.PutTag(tagPathBytes("flag"), 0xC1, []byte{0x01})
		client := connectedClient(srv)

		var b bool
		err := client.Read("flag.3", &b)
		Expect(err).To(MatchError(ContainSubstring("no bits to read")))
		Expect(b).To(BeFalse(), "the whole BOOL reached the caller")
		Expect(client.Connected()).To(BeTrue(), "the refused read dropped the session")
	})
})
