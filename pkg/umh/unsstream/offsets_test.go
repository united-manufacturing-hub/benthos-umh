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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("offsetTracker", func() {
	It("commits nothing before the resume point", func() {
		t := newOffsetTracker(map[int32]int64{0: 100}, map[int32]int64{0: 0})
		t.read(0, 50)
		Expect(t.toCommit()).To(BeEmpty())
		t.read(0, 99)
		Expect(t.toCommit()).To(BeEmpty())
		t.read(0, 100)
		Expect(t.toCommit()).To(Equal(map[int32]int64{0: 101}))
	})

	It("commits up to the first event the output has not acknowledged", func() {
		t := newOffsetTracker(map[int32]int64{0: 10}, nil)
		first := t.emit(0, 10)
		t.read(0, 10)
		second := t.emit(0, 12)
		t.read(0, 12)
		t.read(0, 13)
		Expect(t.toCommit()).To(BeEmpty())

		// Acknowledged out of order: the first event still holds the commit.
		t.ack([]*emitted{second})
		Expect(t.toCommit()).To(BeEmpty())

		t.ack([]*emitted{first})
		Expect(t.toCommit()).To(Equal(map[int32]int64{0: 14}))
		t.markCommitted(map[int32]int64{0: 14})
		Expect(t.toCommit()).To(BeEmpty())
	})

	It("keeps the partitions apart", func() {
		t := newOffsetTracker(map[int32]int64{0: 0, 1: 0}, nil)
		t.emit(0, 0)
		t.read(0, 0)
		t.read(1, 0)
		Expect(t.toCommit()).To(Equal(map[int32]int64{1: 1}))
	})

	It("counts messages deleted by the retention as handled", func() {
		t := newOffsetTracker(map[int32]int64{0: 5}, map[int32]int64{0: 40})
		Expect(t.toCommit()).To(Equal(map[int32]int64{0: 40}))
		Expect(t.reached(map[int32]int64{0: 40})).To(BeTrue())
		Expect(t.reached(map[int32]int64{0: 41})).To(BeFalse())
	})
})
