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

package faulteip

import "slices"

// Tag is one tag in the server's tag table, as [Server.PutTag] returns it.
// [Server.RefuseTagRead] takes a Tag, and fails the test unless the table
// holds it, so a refusal is armed only on a tag it can answer.
type Tag struct {
	path     []byte
	typeWord uint16
	value    []byte
}

// maxTagValueBytes is the largest value PutTag stores. A Read Tag reply
// carries the value after the 4-byte Message Router response header (Vol. 1
// Table 2-4.2) and the 2-byte type word, inside the 16 bytes of SendRRData
// common packet format framing, all announced by the encapsulation header's
// 16-bit Length field (Vol. 2 Table 2-3.3), so 65,535 - 22 bytes is all that
// fits. A Get Attribute Single reply, with no type word, leaves two more.
const maxTagValueBytes = 65535 - 16 - 4 - 2

// PutTag puts a tag in the server's tag table and returns it. An unconnected
// Read Tag of path, a request path such as an ANSI Extended Symbol segment,
// is answered with typeWord (0x00C4 for a DINT) and value, a Get Attribute
// Single with value alone. The Read Tag element count is not read: a read
// of any count gets value as PutTag stored it, so a test that reads more
// than one element puts all of them in value. PutTag of a path the table
// holds replaces that tag, and a refusal armed on the replaced one stops
// firing. PutTag fails the test with a value a reply cannot carry, one
// above 65,513 bytes, instead of storing a tag whose reply would wrap
// the encapsulation length field and misframe the socket. It fails the
// test with a path a request cannot carry as well, one that is not whole
// words or longer than the 255 of them a request path size announces,
// instead of storing a tag no read can match, on which a refusal armed
// could never fire.
func (s *Server) PutTag(path []byte, typeWord uint16, value []byte) *Tag {
	s.t.Helper()

	tag := &Tag{path: slices.Clone(path), typeWord: typeWord, value: slices.Clone(value)}

	if len(tag.value) > maxTagValueBytes {
		// Fatalf does not return under testing or Ginkgo; the unstored Tag is
		// for a TB whose Fatalf does. A fault armed on it is refused the way
		// armFault refuses a tag the table does not hold, so it can never
		// fire on a tag no reply can answer.
		s.t.Fatalf("faulteip: PutTag: a value of %d bytes does not fit in a Read Tag reply: %d bytes is the most that fits", len(tag.value), maxTagValueBytes)
		return tag
	}

	if len(tag.path)%2 == 1 || len(tag.path) > 2*255 {
		// Request Path Size is one byte of words (Vol. 1 Table 2-4.1), so
		// no read can carry this path, and a fault armed on the tag could
		// never fire. The unstored Tag is for the same TB as the value
		// check's.
		s.t.Fatalf("faulteip: PutTag: a request path is whole words, at most 255 of them, not %d bytes", len(tag.path))
		return tag
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.tags[string(tag.path)] = tag

	return tag
}

// tagRead returns the tag the table holds for a request path, or nil, and
// the tag read refusal armed on that tag, or nil. Both are looked up under
// one lock, so a PutTag that replaces the tag cannot slip in between and let
// the replaced tag's refusal fire.
func (s *Server) tagRead(path []byte, service byte) (*Tag, *Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	tag := s.tags[string(path)]
	if tag == nil {
		return nil, nil
	}

	return tag, s.armedLocked(slotTagRead, service, tag)
}
