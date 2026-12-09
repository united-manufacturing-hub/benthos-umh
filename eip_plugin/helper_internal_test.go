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

// buildCIPPath only parses; the even-byte guard lives in NewEthernetIPInput
// and is tested through the constructor in eip_test.go. These tables pin the
// parsing: one byte per element, spaces allowed around an element the way
// gologix's own ParsePath allows them, and an element that is not a number
// from 0 to 255 named in the error. The rest of buildCIPPath's behavior is
// covered there too, because every config spec runs this function.
var _ = Describe("buildCIPPath", func() {
	DescribeTable("it builds the path one byte per element",
		func(pathStr string, expected []byte) {
			path, err := buildCIPPath(pathStr)
			Expect(err).NotTo(HaveOccurred())
			Expect(path.Bytes()).To(Equal(expected))
		},
		Entry("two port/slot pairs", "1,0,2,4", []byte{0x01, 0x00, 0x02, 0x04}),
		Entry("spaces around an element, as gologix's own ParsePath allows", "1, 0", []byte{0x01, 0x00}),
	)

	DescribeTable("it rejects an element that is not a number from 0 to 255, naming the path and the element",
		func(pathStr string, element string) {
			_, err := buildCIPPath(pathStr)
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
})
