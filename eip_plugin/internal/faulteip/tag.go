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

// PutTag puts a tag in the server's tag table and returns it. An unconnected
// Read Tag of path, a request path such as an ANSI Extended Symbol segment,
// is answered with typeWord (0x00C4 for a DINT) and value, a Get Attribute
// Single with value alone. The Read Tag element count is not read: a read
// of any count gets value as PutTag stored it, so a test that reads more
// than one element puts all of them in value. PutTag of a path the table
// holds replaces that tag, and a refusal armed on the replaced one stops
// firing.
func (s *Server) PutTag(path []byte, typeWord uint16, value []byte) *Tag {
	tag := &Tag{path: slices.Clone(path), typeWord: typeWord, value: slices.Clone(value)}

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
