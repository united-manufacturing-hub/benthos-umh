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

package join_plugin

import "sync"

// offsetTracker knows, per partition of umh.messages, up to which offset
// every message is handled: up to the first joined event that the output
// has not acknowledged yet. The consumer group commits that offset, so a
// restart emits every event from there on again. Messages without output
// count as handled once they are read.
type offsetTracker struct {
	mu        sync.Mutex
	next      map[int32]int64      // offset after the last message read
	pending   map[int32][]*emitted // joined events the output has not acknowledged yet, in offset order
	committed map[int32]int64      // the offsets the consumer group has
}

// emitted is a joined event on its way to the output.
type emitted struct {
	partition int32
	offset    int64
	acked     bool
}

// newOffsetTracker starts from the offsets the consumer group has and the
// first offset of each partition. Messages before the first offset were
// deleted by the retention, so they count as handled.
func newOffsetTracker(committed map[int32]int64, starts map[int32]int64) *offsetTracker {
	t := &offsetTracker{next: map[int32]int64{}, pending: map[int32][]*emitted{}, committed: map[int32]int64{}}
	for p, o := range committed {
		t.committed[p] = o
	}
	for p, o := range starts {
		t.next[p] = o
	}
	return t
}

// read records that the message at offset was read and handled, apart from
// a joined event that emit registered.
func (t *offsetTracker) read(partition int32, offset int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.next[partition] = offset + 1
}

// emit registers a joined event that goes to the output.
func (t *offsetTracker) emit(partition int32, offset int64) *emitted {
	t.mu.Lock()
	defer t.mu.Unlock()
	e := &emitted{partition: partition, offset: offset}
	t.pending[partition] = append(t.pending[partition], e)
	return e
}

// ack records that the output wrote these events.
func (t *offsetTracker) ack(events []*emitted) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, e := range events {
		e.acked = true
	}
	for p, q := range t.pending {
		i := 0
		for i < len(q) && q[i].acked {
			i++
		}
		t.pending[p] = q[i:]
	}
}

// toCommit returns the offsets that are ahead of the committed ones: per
// partition, the first event not acknowledged yet, or the offset after the
// last message read.
func (t *offsetTracker) toCommit() map[int32]int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := map[int32]int64{}
	for p, next := range t.next {
		at := next
		if q := t.pending[p]; len(q) > 0 {
			at = q[0].offset
		}
		if c, ok := t.committed[p]; !ok || at > c {
			out[p] = at
		}
	}
	return out
}

// markCommitted records offsets the consumer group has committed.
func (t *offsetTracker) markCommitted(offsets map[int32]int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for p, o := range offsets {
		t.committed[p] = o
	}
}

// reached reports whether every partition was read up to its offset in
// ends.
func (t *offsetTracker) reached(ends map[int32]int64) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for p, end := range ends {
		if t.next[p] < end {
			return false
		}
	}
	return true
}
