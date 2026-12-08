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
			verdict, bytes := unconnectedSize(r.item, unconnectedDataBudget)
			Expect(verdict).To(Equal(r.want))
			Expect(bytes).To(Equal(r.bytes))
			Expect(unconnectedVerdict(r.item, unconnectedDataBudget)).To(Equal(r.want),
				"unconnectedVerdict and unconnectedSize disagree, and the ENG-8531 fallback reads the former")
		},
		Entry("a single DINT", row{
			item:  &CIPReadItem{TagName: "dint", CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeFits,
			bytes: 4,
		}),
		Entry("124 DINTs fit the 498-byte budget", row{
			item:  &CIPReadItem{TagName: "dint", IsArray: true, ArrayLength: 124, CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeFits,
			bytes: 496,
		}),
		Entry("125 DINTs are over it", row{
			item:  &CIPReadItem{TagName: "dint", IsArray: true, ArrayLength: 125, CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeTooBig,
			bytes: 500,
		}),
		Entry("126 DINTs fill the whole 504-byte message, the reply header aside", row{
			item:  &CIPReadItem{TagName: "dint", IsArray: true, ArrayLength: 126, CIPDatatype: gologix.CIPTypeDINT},
			want:  sizeTooBig,
			bytes: 504,
		}),
		Entry("an array of LINTs", row{
			item:  &CIPReadItem{TagName: "lints", IsArray: true, ArrayLength: 62, CIPDatatype: gologix.CIPTypeLINT},
			want:  sizeFits,
			bytes: 496,
		}),
		Entry("498 SINTs are the whole budget", row{
			item:  &CIPReadItem{TagName: "sints", IsArray: true, ArrayLength: 498, CIPDatatype: gologix.CIPTypeSINT},
			want:  sizeFits,
			bytes: 498,
		}),
		Entry("499 SINTs are over it", row{
			item:  &CIPReadItem{TagName: "sints", IsArray: true, ArrayLength: 499, CIPDatatype: gologix.CIPTypeSINT},
			want:  sizeTooBig,
			bytes: 499,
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
		Entry("3968 BOOLs are 124 words, which fit", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 3968, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeFits,
			bytes: 496,
		}),
		Entry("3969 BOOLs are 125 words, over the budget", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 3969, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeTooBig,
			bytes: 500,
		}),
		Entry("16000 BOOLs are exactly 500 words", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 16000, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeTooBig,
			bytes: 2000,
		}),
		Entry("16001 BOOLs start a 501st word", row{
			item:  &CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: 16001, CIPDatatype: gologix.CIPTypeBOOL},
			want:  sizeTooBig,
			bytes: 2004,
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

	// The budget is the 504-byte unconnected message less the Read Tag
	// reply's 4-byte Message Router header and 2-byte type word.
	It("budgets 498 bytes of data", func() {
		Expect(unconnectedDataBudget).To(Equal(498))
	})

	// A configured length near the int limit must not wrap into a fits: the
	// product saturates, and the verdict is the one the true product would
	// decide.
	It("saturates instead of overflowing on a huge configured length", func() {
		verdict, bytes := unconnectedSize(
			&CIPReadItem{TagName: "ints", IsArray: true, ArrayLength: math.MaxInt, CIPDatatype: gologix.CIPTypeDINT},
			unconnectedDataBudget)
		Expect(verdict).To(Equal(sizeTooBig))
		Expect(bytes).To(Equal(math.MaxInt32))

		verdict, bytes = unconnectedSize(
			&CIPReadItem{TagName: "bits", IsArray: true, ArrayLength: math.MaxInt, CIPDatatype: gologix.CIPTypeBOOL},
			unconnectedDataBudget)
		Expect(verdict).To(Equal(sizeTooBig))
		Expect(bytes).To(BeNumerically(">", unconnectedDataBudget))
	})

	It("refuses the tags that cannot fit, by name and with the bytes they need", func() {
		err := refuseTagsOverUnconnectedBudget([]*CIPReadItem{
			{TagName: "small", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "big", IsArray: true, ArrayLength: 200, CIPDatatype: gologix.CIPTypeDINT},
			{IsAttribute: true, AttributeName: "1-1-1", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "udt", CIPDatatype: gologix.CIPTypeStruct},
		}, unconnectedDataBudget)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"big" needs 800 bytes`))
		Expect(err.Error()).To(ContainSubstring("about 500 bytes of data per tag"),
			"the error must name the budget the mode costs")
		Expect(err.Error()).To(ContainSubstring("Read it over a CIP connection"),
			"the error must say what to do")
		Expect(err.Error()).To(ContainSubstring("messagingMode"),
			"the error must name the field")
		Expect(err.Error()).NotTo(ContainSubstring("udt"),
			"an item the check cannot size starts anyway and fails per read")
		Expect(err.Error()).NotTo(ContainSubstring("1-1-1"),
			"an attribute's size is not the configuration's to know")
	})

	It("is satisfied by a list whose unknown items are the customer's own", func() {
		err := refuseTagsOverUnconnectedBudget([]*CIPReadItem{
			{TagName: "dint", CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "udt", CIPDatatype: gologix.CIPTypeStruct},
			{TagName: "text", CIPDatatype: gologix.CIPTypeSTRING},
		}, unconnectedDataBudget)
		Expect(err).NotTo(HaveOccurred())
	})

	It("names every tag that cannot fit", func() {
		err := refuseTagsOverUnconnectedBudget([]*CIPReadItem{
			{TagName: "one", IsArray: true, ArrayLength: 200, CIPDatatype: gologix.CIPTypeDINT},
			{TagName: "two", IsArray: true, ArrayLength: 100, CIPDatatype: gologix.CIPTypeLREAL},
		}, unconnectedDataBudget)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"one" needs 800 bytes`))
		Expect(err.Error()).To(ContainSubstring(`"two" needs 800 bytes`))
		Expect(strings.Count(err.Error(), " needs ")).To(Equal(2))
		Expect(err.Error()).To(ContainSubstring("Read them over a CIP connection"),
			"two tags take the plural")
		Expect(err.Error()).To(ContainSubstring("remove them from the tag list"))
	})
})
