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
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("UNS helpers", func() {
	DescribeTable("SplitTopic",
		func(umhTopic string, location string, tag string, ok bool) {
			l, t, o := SplitTopic(umhTopic)
			Expect([]any{l, t, o}).To(Equal([]any{location, tag, ok}))
		},
		Entry("a tag", "umh.v1.acme.cologne.filler-1._raw.temperature", "acme.cologne.filler-1", "_raw.temperature", true),
		Entry("a virtual path", "umh.v1.acme._raw.axis.x.position", "acme", "_raw.axis.x.position", true),
		Entry("no data contract", "umh.v1.acme.cologne.temperature", "", "", false),
		Entry("no location", "umh.v1._raw.temperature", "", "", false),
		Entry("no UNS topic", "something.else", "", "", false),
	)

	DescribeTable("ParsePayload refuses",
		func(payload string) {
			_, _, ok := ParsePayload([]byte(payload))
			Expect(ok).To(BeFalse())
		},
		Entry("no JSON", "22.5"),
		Entry("null", "null"),
		Entry("no timestamp_ms", `{"value":1}`),
		Entry("timestamp_ms 0", `{"timestamp_ms":0,"value":1}`),
		Entry("timestamp_ms in seconds", `{"timestamp_ms":1765800000,"value":1}`),
		Entry("timestamp_ms as a string", `{"timestamp_ms":"1765800000000","value":1}`),
	)

	It("tells time-series from relational payloads", func() {
		ts, at, ok := ParsePayload([]byte(`{"timestamp_ms":1765800000000,"value":"ORD-1"}`))
		Expect(ok).To(BeTrue())
		Expect(at).To(Equal(int64(1765800000000)))
		Expect(IsTimeSeries(ts)).To(BeTrue())
		Expect(Value(ts)).To(Equal(json.RawMessage(`"ORD-1"`)))

		rel, _, ok := ParsePayload([]byte(`{"timestamp_ms":1765800000000,"order":"ORD-1","qty":5}`))
		Expect(ok).To(BeTrue())
		Expect(IsTimeSeries(rel)).To(BeFalse())
		Expect(Value(rel)).To(MatchJSON(`{"order":"ORD-1","qty":5}`))
	})

	It("validates tags and locations", func() {
		Expect(ValidateTag("_raw.temperature")).To(Succeed())
		Expect(ValidateTag("temperature")).NotTo(Succeed())
		Expect(ValidateTag("_raw..temperature")).NotTo(Succeed())
		Expect(ValidateLocation("acme.cologne.filler-1")).To(Succeed())
		Expect(ValidateLocation("")).NotTo(Succeed())
		Expect(ValidateLocation("acme._raw")).NotTo(Succeed())
		Expect(TopicOf("acme.cologne", "_raw.temperature")).To(Equal("umh.v1.acme.cologne._raw.temperature"))
	})
})

var _ = Describe("History", func() {
	It("returns the value valid at a time and the time it started", func() {
		var h History
		Expect(h.Add(100, json.RawMessage(`"A"`))).To(BeTrue())
		Expect(h.Add(200, json.RawMessage(`"B"`))).To(BeTrue())
		_, _, ok := h.At(99)
		Expect(ok).To(BeFalse())
		v, at, ok := h.At(150)
		Expect([]any{string(v), at, ok}).To(Equal([]any{`"A"`, int64(100), true}))
		v, at, _ = h.At(200)
		Expect([]any{string(v), at}).To(Equal([]any{`"B"`, int64(200)}))
	})

	It("keeps only changes, the first of equal timestamps, and late changes in place", func() {
		var h History
		h.Add(100, json.RawMessage(`"A"`))
		Expect(h.Add(150, json.RawMessage(`"A"`))).To(BeFalse(), "a repeat is no change")
		Expect(h.Add(100, json.RawMessage(`"X"`))).To(BeFalse(), "the first message of a timestamp counts")
		h.Add(300, json.RawMessage(`"B"`))
		Expect(h.Add(200, json.RawMessage(`"B"`))).To(BeTrue(), "a late change goes in its place")
		Expect(h.Len()).To(Equal(2), "the change at 300 repeats the one at 200")
		_, at, _ := h.At(250)
		Expect(at).To(Equal(int64(200)))
	})

	It("is empty when nil", func() {
		var h *History
		_, _, ok := h.At(1)
		Expect(ok).To(BeFalse())
		Expect(h.Len()).To(BeZero())
	})
})
