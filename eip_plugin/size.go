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

// The budget of one unconnected reply. A note in EtherNet/IP Volume 2
// §2-3.1 (p. 2-4) says "a CIP UCMM message is still limited to 504 bytes
// even when encapsulated", and that is the whole CIP message, not the
// tag's data. A successful Read Tag reply spends six of them before
// the data: the Message Router reply header (Volume 1 Table 2-4.2: reply
// service, reserved byte, general status, additional status size, with no
// additional status words when the read succeeds) and the two-byte CIP
// data type code. Every read on this transport is the embedded request of
// an Unconnected Send (service 0x52 of the Connection Manager), whose
// successful reply is the embedded Read Tag's own reply with nothing
// wrapped around it, so these are the only bytes in front of the data. A
// structure's type field carries a two-byte structure handle as well, but
// structures are never sized here (see unconnectedSize).
//
// A tag whose data overruns the budget does not fail cleanly: the reply
// comes back with general status 0x06, partial transfer, and the bytes
// that fit, on every read. That is why the check counts the headers: a
// DINT[125] is 500 bytes of data, under 504 but over 498.
const (
	// unconnectedMessageLimit is the largest unconnected message, and so
	// the largest unconnected reply, in bytes.
	unconnectedMessageLimit = 504
	// readTagReplyHeader is the Message Router reply header in front
	// of every reply's data.
	readTagReplyHeader = 4
	// readTagTypeWord is the CIP data type code in front of a Read Tag
	// reply's data.
	readTagTypeWord = 2
	// unconnectedDataBudget is what is left for the tag's data: 498 bytes.
	unconnectedDataBudget = unconnectedMessageLimit - readTagReplyHeader - readTagTypeWord
)

// sizeVerdict is what the size check says about one configured item. The
// three outcomes are kept apart because the two callers treat an item
// that cannot be sized differently. With messagingMode pinned to
// unconnected, an item known to be too big is refused at startup by name,
// and an item that cannot be sized starts anyway and fails per read by
// name if it is too big: whoever pinned the mode can see their tag list
// and must get the tags that fit. With messagingMode unset, the switch to
// unconnected messaging (unconnectedGate) refuses both, because nobody
// chose the transport those reads would fail on.
type sizeVerdict int

const (
	// sizeFits: the item's data fits into the reply.
	sizeFits sizeVerdict = iota
	// sizeTooBig: the item's data needs more than the reply carries.
	sizeTooBig
	// sizeUnknown: the item's wire size lives in the controller, not in the
	// configuration.
	sizeUnknown
)

// unconnectedSize says whether item's data fits into one unconnected reply,
// and how many data bytes the verdict was
// computed over, for the error that names how much an item needs. The
// count is 0 when the verdict is sizeUnknown, and saturated when the true
// product would overflow: no count that saturates is anywhere near fitting.
// It is a pure function over the item, so the startup refusal and the gate
// on the switch to unconnected messaging read the same verdicts.
//
// An attribute, a user-defined type and a string cannot be sized from the
// configuration: an attribute's size is its object's to define, a UDT's and
// an Add-On Instruction's wire size lives in the controller's template, and
// a string's depends on its length. Each of them is sizeUnknown, whatever
// its configured type says: the configured type of an attribute is the
// converter the value is read through, not a wire size.
func unconnectedSize(item *CIPReadItem) (sizeVerdict, int) {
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

	ceiling := unconnectedDataBudget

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

// unconnectedGate returns the configured items that keep an input with
// messagingMode unset from switching to unconnected messaging when the
// controller refuses a CIP connection. overCeiling are the items known to
// need more data bytes than one unconnected reply carries, and unsized are
// the items whose wire size lives in the controller: a user-defined type,
// an Add-On Instruction, a string or an attribute. The gate reads an
// unsized item as "we do not know", not as "it fits": a configuration of
// small tags plus one large type must not switch and then fail the big
// read on every poll, which the operator would only see as a log line.
// An overCeiling entry is the quoted name with the bytes it needs, an
// unsized entry the quoted name alone.
func unconnectedGate(items []*CIPReadItem) ([]string, []string) {
	var overCeiling, unsized []string
	for _, item := range items {
		verdict, bytes := unconnectedSize(item)
		switch verdict {
		case sizeFits:
			// the item fits, so the gate has nothing to say about it
		case sizeTooBig:
			overCeiling = append(overCeiling, fmt.Sprintf("%q (%d bytes)", item.name(), bytes))
		case sizeUnknown:
			unsized = append(unsized, fmt.Sprintf("%q", item.name()))
		}
	}

	return overCeiling, unsized
}

// refuseTagsOverUnconnectedBudget returns the startup error for the items
// that cannot be read over the unconnected transport: each one's name and
// the data bytes it needs, against the data one unconnected reply carries.
// Items the check cannot size are not refused:
// they start and fail per read by name, which the messagingMode
// documentation says.
func refuseTagsOverUnconnectedBudget(items []*CIPReadItem) error {
	var over []string
	for _, item := range items {
		verdict, bytes := unconnectedSize(item)
		if verdict != sizeTooBig {
			continue
		}
		over = append(over, fmt.Sprintf("%q needs %d bytes", item.name(), bytes))
	}
	if over == nil {
		return nil
	}

	them := pronoun(len(over))

	return fmt.Errorf(
		"messagingMode: unconnected reads at most %d bytes of data per tag, because an unconnected reply is at most %d bytes including its headers, and %s: read %s over a CIP connection instead (leave messagingMode unset or set it to connected), or take %s out of the list",
		unconnectedDataBudget, unconnectedMessageLimit, strings.Join(over, ", "), them, them)
}

// pronoun is "it" for one tag and "them" for several.
func pronoun(tags int) string {
	if tags == 1 {
		return "it"
	}

	return "them"
}
