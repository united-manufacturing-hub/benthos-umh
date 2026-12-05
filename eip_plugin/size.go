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
	"fmt"
	"math"
	"strings"

	"github.com/danomagnum/gologix"
)

// An unconnected message carries at most 504 bytes (EtherNet/IP Vol. 2
// §2-3). A Read Tag reply spends 4 of them on the Message Router reply
// header and 2 on the type word, so the data of one tag gets 498. This
// input sends only Read Tag, never Read Tag Fragmented, so a tag whose data
// needs more cannot be read unconnected.
const (
	unconnectedMessageLimit = 504
	readTagReplyHeader      = 4
	readTagTypeWord         = 2

	unconnectedDataBudget = unconnectedMessageLimit - readTagReplyHeader - readTagTypeWord
)

// sizeVerdict is what the size check says about one item. An item too big
// for the budget is refused at startup. An item the check cannot size
// starts anyway and, if it is too big, fails each read by name: whoever pins
// messagingMode to unconnected can see their tag list, and the input should
// read what fits.
type sizeVerdict int

const (
	// sizeFits: the item's data fits the budget.
	sizeFits sizeVerdict = iota
	// sizeTooBig: the item's data needs more than the budget.
	sizeTooBig
	// sizeUnknown: the item's size lives in the controller, not in the
	// configuration.
	sizeUnknown
)

// unconnectedVerdict says whether item's data fits into budget bytes. It
// keeps sizeUnknown apart from sizeFits because the fallback of ENG-8531
// must not choose the unconnected transport for an item it cannot size,
// while a pinned unconnected mode starts it.
func unconnectedVerdict(item *CIPReadItem, budget int) sizeVerdict {
	verdict, _ := unconnectedSize(item, budget)

	return verdict
}

// unconnectedSize is unconnectedVerdict with the number of data bytes it was
// computed over, for the error that names how much an item needs. The count
// is 0 when the verdict is sizeUnknown, and saturated when the true product
// would overflow: no count that saturates is anywhere near fitting.
//
// A user-defined type, an Add-On Instruction, a STRING and an attribute
// cannot be sized from the configuration: a UDT's and an AOI's size lives
// in the controller's template, a STRING's depends on its string type, as
// custom string types differ in length, and an attribute's is its object's
// to define. Each of them is sizeUnknown, whatever
// its configured type says: the configured type of an attribute is the
// converter the value is read through, not a wire size.
func unconnectedSize(item *CIPReadItem, budget int) (sizeVerdict, int) {
	if item.IsAttribute {
		return sizeUnknown, 0
	}
	if item.CIPDatatype == gologix.CIPTypeStruct || item.CIPDatatype == gologix.CIPTypeSTRING {
		return sizeUnknown, 0
	}

	elem, known := unconnectedElementSize(item.CIPDatatype)
	if !known {
		return sizeUnknown, 0
	}

	if !item.IsArray {
		// a single element: the sizes the fixed-size types carry on the
		// wire, one byte for a BOOL included
		if elem > budget {
			return sizeTooBig, elem
		}

		return sizeFits, elem
	}

	if item.ArrayLength <= 0 {
		// nothing is read, so nothing needs to fit; a length the reads
		// cannot use is not this check's to refuse
		return sizeFits, 0
	}

	if item.CIPDatatype == gologix.CIPTypeBOOL {
		// CIP packs BOOL arrays 32 bits to a word, and the read requests one
		// word per 32 elements, so the reply carries four bytes per 32
		// elements. The count is bounded before the word arithmetic, so a
		// configured length near the int limit cannot wrap into a fits.
		if item.ArrayLength > budget*32 {
			// more elements than even the packed form could fit: one word per
			// 32 of them, four bytes to the word, saturated past any arithmetic
			return sizeTooBig, dataBytes(item.ArrayLength/32+1, 4)
		}
		words := (item.ArrayLength + 31) / 32
		if words*4 > budget {
			return sizeTooBig, words * 4
		}

		return sizeFits, words * 4
	}

	bytes := dataBytes(item.ArrayLength, elem)
	if bytes > budget {
		return sizeTooBig, bytes
	}

	return sizeFits, bytes
}

// dataBytes is count elements of elem bytes each, saturated at math.MaxInt32
// when the true product would overflow: the only counts that saturate are
// far past any reply budget, so the verdict they decide is the one the true
// product would.
func dataBytes(count int, elem int) int {
	if count > math.MaxInt32/elem {
		return math.MaxInt32
	}

	return count * elem
}

// unconnectedElementSize is the size in bytes of one element of t on the CIP
// wire, and whether t has a fixed one.
func unconnectedElementSize(t gologix.CIPType) (int, bool) {
	switch t {
	case gologix.CIPTypeBOOL, gologix.CIPTypeBYTE,
		gologix.CIPTypeSINT, gologix.CIPTypeUSINT:
		return 1, true
	case gologix.CIPTypeWORD, gologix.CIPTypeUINT, gologix.CIPTypeINT:
		return 2, true
	case gologix.CIPTypeDWORD, gologix.CIPTypeUDINT, gologix.CIPTypeDINT,
		gologix.CIPTypeREAL:
		return 4, true
	case gologix.CIPTypeLWORD, gologix.CIPTypeULINT, gologix.CIPTypeLINT,
		gologix.CIPTypeLREAL:
		return 8, true
	default:
		return 0, false
	}
}

// refuseTagsOverUnconnectedBudget returns the startup error for the items
// whose data needs more than budget bytes, each with its name and size.
// Items the check cannot size are not refused.
func refuseTagsOverUnconnectedBudget(items []*CIPReadItem, budget int) error {
	var over []string
	for _, item := range items {
		verdict, bytes := unconnectedSize(item, budget)
		if verdict != sizeTooBig {
			continue
		}
		over = append(over, fmt.Sprintf("%q needs %d bytes", item.name(), bytes))
	}
	if over == nil {
		return nil
	}

	return fmt.Errorf(
		"messagingMode: unconnected reads about 500 bytes of data per tag, and %s. Read them over a CIP connection (set messagingMode to connected or leave it unset), or remove them from the tag list",
		strings.Join(over, ", "))
}
