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

// Tag is a handle to one entry of the server's tag table: the tag a
// [Server.PutTag] put in for a request path. It exists only as PutTag's
// return value, and the tag faults, such as [Server.RefuseTagRead], take it
// as their parameter, so a fault cannot be armed on a tag the server does
// not have: a handle cannot name something the table does not hold. It has
// no exported fields; the facts about a tag are what PutTag was given, which
// the test knows.
type Tag struct {
	// path is the requested path the tag answers, the EPATH bytes of an
	// unconnected read.
	path []byte
	// typeWord is the type a Read Tag reply announces: its low byte is the
	// CIP type code, its high byte the reply's pad byte.
	typeWord uint16
	// value is the bytes both read services answer with.
	value []byte
}

// PutTag puts a tag in the server's tag table. Every unconnected Read Tag and
// Get Attribute Single whose requested path is path — the EPATH bytes the
// request carries, such as the symbolic segment of a tag name — is answered
// from the table: a Read Tag with the type word typeWord and the value, a Get
// Attribute Single with the value alone. typeWord's low byte is the CIP type
// code and its high byte is the pad byte of a Read Tag reply, so a DINT 12345
// is put in as 0xC4 and 39 30 00 00 and reads back as
// CC 00 00 00 C4 00 39 30 00 00.
//
// The tag is served on every connection, new and old, and PutTag on a path
// the table already holds replaces that entry: reads of the path are
// answered from the new tag, and a fault armed on the replaced one stops
// firing, as the table no longer holds it.
func (s *Server) PutTag(path []byte, typeWord uint16, value []byte) *Tag {
	tag := &Tag{path: slices.Clone(path), typeWord: typeWord, value: slices.Clone(value)}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.tags[string(tag.path)] = tag

	return tag
}

// tagFor returns the tag the table holds for a requested path, or nil when
// no read of it has ever been put in.
func (s *Server) tagFor(path []byte) *Tag {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.tags[string(path)]
}
