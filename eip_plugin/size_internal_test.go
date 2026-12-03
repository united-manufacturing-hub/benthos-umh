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
	"math"
	"strings"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("the unconnected size check", func() {
	type row struct {
		item  *CIPReadItem
		want  sizeVerdict
		bytes int
	}

	DescribeTable("the verdict over one item",
		func(r row) {
			verdict, bytes := unconnectedSize(r.item, unconnectedReplyCeiling)
			Expect(verdict).To(Equal(r.want))
			Expect(bytes).To(Equal(r.bytes))
			Expect(unconnectedVerdict(r.item, unconnectedReplyCeiling)).To(Equal(r.want),
				"unconnectedVerdict and unconnectedSize disagree, and the cascade reads the former")
		},
		Entry("a single DINT", row{
			item:  &CIPReadItem{TagName: "dint", CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeFits,
			bytes: 4,
		}),
		Entry("126 DINTs are the whole ceiling", row{
			item:  &CIPReadItem{TagName: "dint", IsArray: true, ArrayLength: 126, CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeFits,
			bytes: 504,
		}),
		Entry("127 DINTs are over it", row{
			item:  &CIPReadItem{TagName: "dint", IsArray: true, ArrayLength: 127, CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeTooBig,
			bytes: 508,
		}),
		Entry("an array of LINTs", row{
			item:  &CIPReadItem{TagName: "lints", IsArray: true, ArrayLength: 63, CIPDatatype: gologix.CIPTypeLINT},
			want:  sizeFits,
			bytes: 504,
		}),
		Entry("a BOOL is a byte", row{
			item:  &CIPReadItem{TagName: "bit", CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeFits,
			bytes: 1,
		}),
		Entry("a BOOL array carries a word per 32 elements", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 32, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeFits,
			bytes: 4,
		}),
		Entry("4032 BOOLs are 126 words, the whole ceiling", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 4032, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeFits,
			bytes: 504,
		}),
		Entry("4033 BOOLs are over it", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 4033, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeTooBig,
			bytes: 508,
		}),
		Entry("a UDT's size lives in the controller", row{
			item:  &CIPReadItem{TagName: "udt", CIPDatatype: gologix.CIPTypeStruct},
			want:  sizeUnknown,
			bytes: 0,
		}),
		Entry("a string's length lives in the controller", row{
			item:  &CIPReadItem{TagName: "text", CIPDatatype: gologix.CIPTypeSTRING},
			want:  sizeUnknown,
			bytes: 0,
		}),
		Entry("an array of strings is not sized either", row{
			item:  &CIPReadItem{TagName: "texts", IsArray: true, ArrayLength: 2, CIPDatatype: gologix.CIPTypeSTRING},
			want:  sizeUnknown,
			bytes: 0,
		}),
		Entry("an attribute's size is its object's to define", row{
			item:  &CIPReadItem{IsAttribute: true, AttributeName: "1-1-1", CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeUnknown,
			bytes: 0,
		}),
		Entry("an attribute of a small type is not sized either", row{
			item:  &CIPReadItem{IsAttribute: true, AttributeName: "1-1-1", CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeUnknown,
			bytes: 0,
		}),
		Entry("a length no read could use reads nothing", row{
			item:  &CIPReadItem{TagName: "ints", IsArray: true, ArrayLength: 0, CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeFits,
			bytes: 0,
		}),
	)

	// A configured length near the int limit must not wrap into a fits: the
	// product saturates, and the verdict is the one the true product would
	// decide.
	It("saturates instead of overflowing on a huge configured length", func() {
		verdict, bytes := unconnectedSize(
			&CIPReadItem{TagName: "ints", IsArray: true, ArrayLength: math.MaxInt, CIPDatatype: gologix.CIPTypeDINT},
			unconnectedReplyCeiling)
		Expect(verdict).To(Equal(sizeTooBig))
		Expect(bytes).To(Equal(math.MaxInt32))

		verdict, bytes = unconnectedSize(
			&CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: math.MaxInt, CIPDatatype: gologix.CIPTypeBOOL},
			unconnectedReplyCeiling)
		Expect(verdict).To(Equal(sizeTooBig))
		Expect(bytes).To(BeNumerically(">", unconnectedReplyCeiling))
	})

	It("refuses the tags that cannot fit, by name and with the bytes they need", func() {
		err := refuseTagsOverUnconnectedCeiling([]*CIPReadItem{
			{TagName: "small", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "big", IsArray: true, ArrayLength: 200, CIPDatatype: gologix.CIPTypeDINT},
			{IsAttribute: true, AttributeName: "1-1-1", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "udt", CIPDatatype: gologix.CIPTypeStruct},
		}, unconnectedReplyCeiling)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"big" needs about 800 bytes`))
		Expect(err.Error()).To(ContainSubstring("504"),
			"the error must name the ceiling the mode costs")
		Expect(err.Error()).To(ContainSubstring("messagingMode"),
			"the error must name the field")
		Expect(err.Error()).NotTo(ContainSubstring("udt"),
			"an item the check cannot size starts anyway and fails per read")
		Expect(err.Error()).NotTo(ContainSubstring("1-1-1"),
			"an attribute's size is not the configuration's to know")
	})

	It("is satisfied by a list whose unknown items are the customer's own", func() {
		err := refuseTagsOverUnconnectedCeiling([]*CIPReadItem{
			{TagName: "dint", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "udt", CIPDatatype: gologix.CIPTypeStruct},
			{TagName: "text", CIPDatatype: gologix.CIPTypeSTRING},
		}, unconnectedReplyCeiling)
		Expect(err).NotTo(HaveOccurred())
	})

	It("names every tag that cannot fit", func() {
		err := refuseTagsOverUnconnectedCeiling([]*CIPReadItem{
			{TagName: "one", IsArray: true, ArrayLength: 200, CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "two", IsArray: true, ArrayLength: 100, CIPDatatype: gologix.CIPTypeLREAL},
		}, unconnectedReplyCeiling)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"one" needs about 800 bytes`))
		Expect(err.Error()).To(ContainSubstring(`"two" needs about 800 bytes`))
		Expect(strings.Count(err.Error(), "needs about")).To(Equal(2))
	})
})
