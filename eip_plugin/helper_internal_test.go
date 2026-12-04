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

package eip_plugin

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// gologix declares the connection path size of a Forward Open as path bytes
// ÷ 2 (connect.go: msg.ConnPathSize = byte(path.Len() / 2)), so a path with an
// odd number of bytes ships a request whose declared size disagrees with its
// bytes. There is no end-to-end witness for this: faulteip's Forward Open
// handler reads only the T→O connection id, so the mismatch is catchable here,
// at unit level, only. A tolerant controller reads only the declared size and
// ignores the stray byte, so such a path could connect by luck; the
// allowOddLengthPath escape hatch keeps it running.
var _ = Describe("buildCIPPath", func() {
	DescribeTable("it builds the path one byte per element",
		func(pathStr string, expected []byte) {
			path, err := buildCIPPath(pathStr, false)
			Expect(err).NotTo(HaveOccurred())
			Expect(path.Bytes()).To(Equal(expected))
		},
		Entry("backplane port 1, slot 0", "1,0", []byte{0x01, 0x00}),
		Entry("backplane port 1, slot 3", "1,3", []byte{0x01, 0x03}),
		Entry("two port/slot pairs", "1,0,2,4", []byte{0x01, 0x00, 0x02, 0x04}),
	)

	It("rejects a path of one element, naming the offending value and the escape hatch", func() {
		_, err := buildCIPPath("1", false)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"1"`), "the error must name the offending value")
		Expect(err.Error()).To(ContainSubstring("allowOddLengthPath"), "the refusal must name the escape hatch, or the user is stuck")
	})

	It("rejects a path of three elements, naming the offending value and the escape hatch", func() {
		_, err := buildCIPPath("1,0,1", false)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"1,0,1"`), "the error must name the offending value")
		Expect(err.Error()).To(ContainSubstring("allowOddLengthPath"), "the refusal must name the escape hatch, or the user is stuck")
	})

	It("rejects a non-numeric element", func() {
		_, err := buildCIPPath("1,x", false)
		Expect(err).To(HaveOccurred())
	})

	It("rejects an element that is not one byte", func() {
		_, err := buildCIPPath("1,256", false)
		Expect(err).To(HaveOccurred())
	})

	It("returns a zero-length buffer for the empty path", func() {
		path, err := buildCIPPath("", false)
		Expect(err).NotTo(HaveOccurred())
		Expect(path).NotTo(BeNil())
		Expect(path.Len()).To(BeZero())
	})

	It("lets an odd-byte path through when the escape hatch is set", func() {
		path, err := buildCIPPath("1,0,1", true)
		Expect(err).NotTo(HaveOccurred())
		Expect(path.Bytes()).To(Equal([]byte{0x01, 0x00, 0x01}))
	})
})

var _ = Describe("parseController", func() {
	It("builds the controller path from the path string", func() {
		controller, err := parseController("127.0.0.1", "1,3", false)
		Expect(err).NotTo(HaveOccurred())
		Expect(controller.Path.Bytes()).To(Equal([]byte{0x01, 0x03}))
	})

	It("passes the empty path through as a zero-length buffer, not nil", func() {
		controller, err := parseController("127.0.0.1", "", false)
		Expect(err).NotTo(HaveOccurred())
		Expect(controller.Path).NotTo(BeNil())
		Expect(controller.Path.Len()).To(BeZero())
	})

	It("rejects an odd-byte path, naming the escape hatch", func() {
		_, err := parseController("127.0.0.1", "1,0,1", false)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"1,0,1"`))
		Expect(err.Error()).To(ContainSubstring("allowOddLengthPath"), "the refusal must name the escape hatch, or the user is stuck")
	})

	It("lets an odd-byte path through when the escape hatch is set", func() {
		controller, err := parseController("127.0.0.1", "1,0,1", true)
		Expect(err).NotTo(HaveOccurred())
		Expect(controller.Path.Bytes()).To(Equal([]byte{0x01, 0x00, 0x01}))
	})
})
