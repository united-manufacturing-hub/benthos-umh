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

package unsstream

import (
	"bytes"
	"encoding/json"
	"slices"
	"sort"
)

// History holds the values of one tag at one location, sorted by
// timestamp_ms. A value holds from its timestamp_ms until the next change.
// An operator that needs the value a tag had at an event's time keeps one
// History per tag and location. The zero History is empty.
type History struct {
	changes []change
}

type change struct {
	ts    int64
	value json.RawMessage
}

// At returns the value that was valid at ts and the timestamp_ms of the
// change that set it: the last change at or before ts. It reports false if
// the tag had no value at ts. A nil History has no values.
func (h *History) At(ts int64) (json.RawMessage, int64, bool) {
	if h == nil {
		return nil, 0, false
	}
	i := sort.Search(len(h.changes), func(i int) bool { return h.changes[i].ts > ts })
	if i == 0 {
		return nil, 0, false
	}
	return h.changes[i-1].value, h.changes[i-1].ts, true
}

// Add records that the tag has value from ts on, and reports whether that
// changed the history. A message that arrives late is put in its place by
// timestamp_ms. The history keeps only changes: a message that repeats the
// value valid at its time adds nothing. Of two messages with the same
// timestamp_ms, the first one counts.
func (h *History) Add(ts int64, value json.RawMessage) bool {
	i := sort.Search(len(h.changes), func(i int) bool { return h.changes[i].ts > ts })
	if i > 0 && (h.changes[i-1].ts == ts || bytes.Equal(h.changes[i-1].value, value)) {
		return false
	}
	h.changes = slices.Insert(h.changes, i, change{ts: ts, value: value})
	if i+1 < len(h.changes) && bytes.Equal(h.changes[i+1].value, value) {
		h.changes = slices.Delete(h.changes, i+1, i+2)
	}
	return true
}

// Len returns the number of changes the history holds.
func (h *History) Len() int {
	if h == nil {
		return 0
	}
	return len(h.changes)
}
