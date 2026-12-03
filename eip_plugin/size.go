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

// unconnectedReplyCeiling is about how many bytes of data the reply to one
// Unconnected Send carries: an unconnected message is bounded, unlike the
// reply of a CIP connection, whose size the Forward Open negotiated. The
// bound is written "about" because the exact budget is the encapsulation
// frame minus its headers, which differ by what the controller puts in front
// of the data, and the check errs on the side of the tag: one that just fits
// is served, and one that just overflows comes back as a partial transfer,
// which the input reports per read with the bytes that fit attached (CIP
// general status 0x06).
const unconnectedReplyCeiling = 504

// sizeVerdict is what the size check over the configured items says about
// one item. The three outcomes are decided, not synonyms: an item known to
// be too big is refused at startup by name, and an item the check cannot
// size starts anyway and fails per read by name if it is too big, because
// pinning messagingMode to unconnected is an explicit decision by someone
// who can see their tag list, and it must read what fits. The cascade
// (ENG-8531) re-runs the check per transport at descent time and turns on
// the difference: it refuses to descend when an item is too big or cannot
// be sized, and the way out it points at is this rung's "read what fits".
type sizeVerdict int

const (
	// sizeFits: the item's data fits into ceiling bytes.
	sizeFits sizeVerdict = iota
	// sizeTooBig: the item's data needs more than ceiling bytes.
	sizeTooBig
	// sizeUnknown: the item's wire size lives in the controller, not in the
	// configuration.
	sizeUnknown
)

// unconnectedVerdict says whether item's data fits into ceiling bytes, the
// budget of one reply to an Unconnected Send. It is a pure function over the
// items, so the startup check and the cascade's re-run read the same
// verdicts. Rung 11 (ENG-8531) calls it per transport at descent time.
func unconnectedVerdict(item *CIPReadItem, ceiling int) sizeVerdict {
	verdict, _ := unconnectedSize(item, ceiling)

	return verdict
}

// unconnectedSize is unconnectedVerdict with the number of data bytes it was
// computed over, for the error that names how much an item needs. The count
// is 0 when the verdict is sizeUnknown, and saturated when the true product
// would overflow: no count that saturates is anywhere near fitting.
//
// An attribute, a user-defined type and a string cannot be sized from the
// configuration: an attribute's size is its object's to define, a UDT's and
// an Add-On Instruction's wire size lives in the controller's template, and
// a string's depends on its length. Each of them is sizeUnknown, whatever
// its configured type says: the configured type of an attribute is the
// converter the value is read through, not a wire size.
func unconnectedSize(item *CIPReadItem, ceiling int) (sizeVerdict, int) {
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
		if elem > ceiling {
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
		if item.ArrayLength > ceiling*32 {
			// more elements than even the packed form could fit: one word per
			// 32 of them, four bytes to the word, saturated past any arithmetic
			return sizeTooBig, dataBytes(item.ArrayLength/32+1, 4)
		}
		words := (item.ArrayLength + 31) / 32
		if words*4 > ceiling {
			return sizeTooBig, words * 4
		}

		return sizeFits, words * 4
	}

	bytes := dataBytes(item.ArrayLength, elem)
	if bytes > ceiling {
		return sizeTooBig, bytes
	}

	return sizeFits, bytes
}

// dataBytes is count elements of elem bytes each, saturated at math.MaxInt32
// when the true product would overflow: the only counts that saturate are
// far past any reply ceiling, so the verdict they decide is the one the true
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

// refuseTagsOverUnconnectedCeiling returns the startup error for the items
// that cannot be read over the unconnected transport: each one's name and
// the bytes it needs, against the ceiling the transport has. Items the
// check cannot size are not refused: they start and fail per read by name,
// which the messagingMode documentation says.
func refuseTagsOverUnconnectedCeiling(items []*CIPReadItem, ceiling int) error {
	var over []string
	for _, item := range items {
		verdict, bytes := unconnectedSize(item, ceiling)
		if verdict != sizeTooBig {
			continue
		}
		over = append(over, fmt.Sprintf("%q needs about %d bytes", item.name(), bytes))
	}
	if over == nil {
		return nil
	}

	return fmt.Errorf(
		"messagingMode: unconnected reads at most about %d bytes per tag, and %s: read them over a CIP connection instead (leave messagingMode unset or set it to connected), or take them out of the list",
		ceiling, strings.Join(over, ", "))
}
