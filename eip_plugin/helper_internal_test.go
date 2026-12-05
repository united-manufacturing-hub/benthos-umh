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
	"strconv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// gologix appends the Message Router path (20 02 24 01) after the route path
// and declares the connection path size as bytes ÷ 2 (connect.go). For an odd
// path like "1,0,1" the wire then reads 01 00 | 01 20 | 02 24 | 01: a
// controller that follows CIP reads the user's trailing byte as a new port
// segment and refuses or misroutes the route. There is no end-to-end witness
// for this: faulteip's Forward Open handler reads only the T→O connection id,
// so the guard is catchable here, at unit level, only.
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
		Entry("spaces around an element, as gologix's own ParsePath allows", "1, 0", []byte{0x01, 0x00}),
	)

	DescribeTable("it rejects an element that is not a number from 0 to 255, naming the path and the element",
		func(pathStr string, element string) {
			_, err := buildCIPPath(pathStr, false)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(strconv.Quote(pathStr)), "the error must name the whole path")
			Expect(err.Error()).To(ContainSubstring("element "+strconv.Quote(element)), "the error must name the offending element")
		},
		Entry("an empty element in the middle", "1,,0", ""),
		Entry("a trailing comma", "1,0,", ""),
		Entry("a whitespace-only path is not the empty path", " ", ""),
		Entry("a negative number", "-1", "-1"),
		Entry("a number above one byte", "1,256", "256"),
		Entry("a non-numeric element", "a,0", "a"),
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
	It("passes the empty path through as a zero-length buffer, not nil", func() {
		controller, err := parseController("127.0.0.1", "", false)
		Expect(err).NotTo(HaveOccurred())
		Expect(controller.Path).NotTo(BeNil())
		Expect(controller.Path.Len()).To(BeZero())
	})
})
