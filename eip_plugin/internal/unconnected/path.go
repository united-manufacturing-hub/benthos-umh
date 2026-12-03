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

// parseTagPath builds the requested path for tag the way gologix's ioi.go
// does, the reference implementation for the Logix tag-name grammar: the
// name is lowercased and split on "."; each part is one ANSI symbolic
// segment (0x91, the length, the bytes, and the pad of an odd one), except
// that an array part "[…]" also carries one element segment per index —
// 8-bit, 16-bit or 32-bit by the index's size — and a numeric part of at
// most 31 is a bit access, which sends nothing. A part longer than 255
// bytes cannot ride in a 0x91 segment's one-byte length and is refused
// here, where gologix would corrupt the request with a truncated length.
//
// The element segment is not in Volume 1's text; every client that reads a
// Logix array sends it, and gologix's ioi.go is the reference
// implementation here, not a citation (see the package doc).
func parseTagPath(tag string) (tagPath, error) {
	parsed := tagPath{path: make([]byte, 0, 64)}

	for _, part := range strings.Split(strings.ToLower(tag), ".") {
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
				n, err := strconv.Atoi(index)
				if err != nil || n < 0 {
					return tagPath{}, fmt.Errorf("parsing tag path %q: %q is not an array index", tag, index)
				}
				parsed.path = append(parsed.path, elementSegment(n)...)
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

// symbolicSegment builds one ANSI symbolic segment: 0x91, the name's
// length, the name's bytes, and the pad byte of an odd one, whole words.
func symbolicSegment(name string) ([]byte, error) {
	if len(name) > 255 {
		return nil, fmt.Errorf("tag name part %q is %d bytes, and a symbolic segment announces at most 255", name, len(name))
	}

	segment := make([]byte, 0, 2+len(name)+1)
	segment = append(segment, 0x91, byte(len(name)))
	segment = append(segment, name...)
	if len(segment)%2 == 1 {
		segment = append(segment, 0x00)
	}

	return segment, nil
}

// elementSegment builds the element segment of one array index: 8-bit
// (0x28), 16-bit (0x29) or 32-bit (0x2A) by the index's size, in the
// layout gologix's ioi.go writes.
func elementSegment(index int) []byte {
	switch {
	case index < 256:
		return []byte{0x28, byte(index)}
	case index < 65536:
		return binary.LittleEndian.AppendUint16([]byte{0x29, 0x00}, uint16(index))
	default:
		return binary.LittleEndian.AppendUint32([]byte{0x2A, 0x00}, uint32(index))
	}
}
