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
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// tagPath is the requested path of a tag read: the EPATH bytes of the
// tag's name grammar, and the bit a name like "MyDint.5" asks for, which
// CIP does not carry on the wire — the client reads the underlying value
// and extracts the bit from it.
type tagPath struct {
	path []byte
	// bitAccess is set when the name asked for a bit, and bitPosition is
	// the bit it asked for.
	bitAccess   bool
	bitPosition int
}

// parseTagPath builds the requested path for tag as gologix's ioi.go does:
// one ANSI Extended Symbol Segment per lowercased "."-separated part, an
// element segment per array index, and nothing for a bit number up to 31 —
// of which a tag asks for at most one, and only at its end.
func parseTagPath(tag string) (tagPath, error) {
	parsed := tagPath{path: make([]byte, 0, 64)}

	for _, part := range strings.Split(strings.ToLower(tag), ".") {
		// a bit selector is the end of the tag: nothing can follow it, not a
		// member, an index, nor a second selector, whose number would
		// otherwise silently win
		if parsed.bitAccess {
			return tagPath{}, fmt.Errorf("parsing tag path %q: part %q follows the bit selector %d; a tag asks for at most one bit, and only at its end", tag, part, parsed.bitPosition)
		}

		if strings.HasSuffix(part, "]") {
			start := strings.Index(part, "[")
			if start < 0 {
				return tagPath{}, fmt.Errorf("parsing tag path %q: part %q ends a bracket it never opened", tag, part)
			}

			segment, err := symbolicSegment(part[:start])
			if err != nil {
				return tagPath{}, fmt.Errorf("parsing tag path %q: %w", tag, err)
			}
			parsed.path = append(parsed.path, segment...)

			for _, index := range strings.Split(part[start+1:len(part)-1], ",") {
				// the element segments carry the index in 8, 16 or 32 bits, so
				// an index that does not fit 32 bits is refused rather than
				// sent as its truncated low half
				n, err := strconv.ParseUint(index, 10, 32)
				if err != nil {
					return tagPath{}, fmt.Errorf("parsing tag path %q: %q is not an array index", tag, index)
				}
				parsed.path = append(parsed.path, elementSegment(uint32(n))...)
			}

			continue
		}

		// a numeric part is a bit access, not a segment; nothing is sent
		// for it, and the bit is extracted from the value the read returns
		if n, err := strconv.Atoi(part); err == nil && n >= 0 && n <= 31 {
			parsed.bitAccess = true
			parsed.bitPosition = n

			continue
		}

		segment, err := symbolicSegment(part)
		if err != nil {
			return tagPath{}, fmt.Errorf("parsing tag path %q: %w", tag, err)
		}
		parsed.path = append(parsed.path, segment...)
	}

	return parsed, nil
}

// symbolicSegment builds one ANSI Extended Symbol Segment (Volume 1
// §C-1.4.5.2): 0x91, the name's length, the name's bytes, and the pad byte
// of an odd one. The length is one byte, so a name longer than 255 bytes is
// refused rather than sent with a truncated length.
func symbolicSegment(name string) ([]byte, error) {
	if name == "" {
		return nil, errors.New("the tag name has an empty part; check it for a doubled, leading or trailing dot, or a bracket with no name before it")
	}
	if len(name) > 255 {
		return nil, fmt.Errorf("tag name part %q is %d bytes, and a symbol segment carries at most 255; shorten the tag name", name, len(name))
	}

	segment := make([]byte, 0, 2+len(name)+1)
	segment = append(segment, 0x91, byte(len(name)))
	segment = append(segment, name...)
	if len(segment)%2 == 1 {
		segment = append(segment, 0x00)
	}

	return segment, nil
}

// elementSegment builds the segment of one array index, by the index's
// size: 0x28 and 0x29 are the 8-bit and 16-bit logical Member ID segments
// of Volume 1 §C-1.4.2, in a Padded EPATH. 0x2A, a 32-bit Member ID, is
// beyond the spec, which allows the 32-bit format only for Instance ID and
// Connection Point; it follows Logix practice, as gologix's ioi.go does.
// The index is a uint32 because that is the widest segment, so an index
// that does not fit is refused by the caller, not truncated here.
func elementSegment(index uint32) []byte {
	switch {
	case index < 256:
		return []byte{0x28, byte(index)}
	case index < 65536:
		return binary.LittleEndian.AppendUint16([]byte{0x29, 0x00}, uint16(index))
	default:
		return binary.LittleEndian.AppendUint32([]byte{0x2A, 0x00}, index)
	}
}
