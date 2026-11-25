// Copyright 2025 UMH Systems GmbH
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

package s7comm_plugin_test

import (
	"context"
	"fmt"
	"os"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/robinson/gos7"

	"github.com/united-manufacturing-hub/benthos-umh/s7comm_plugin"
)

// plcReply is what the PLC sends for one item of a read: its bytes, or the
// text of its refusal.
type plcReply struct {
	data    []byte
	refusal string
}

// fakeReader stands in for the gos7 session behind the adapter, and for the
// PLC. Each read takes the next entry of reads, one reply per item. For an
// accepted item the PLC sends Amount elements of the item's word length, and
// gos7 copies them into Data, cut to its length. A refused item gets the
// refusal text and keeps the bytes it had.
type fakeReader struct {
	reads [][]plcReply
}

func (f *fakeReader) GetCPUInfo() (gos7.S7CpuInfo, error) { return gos7.S7CpuInfo{}, nil }

func (f *fakeReader) AGReadMulti(items []gos7.S7DataItem, count int) error {
	Expect(f.reads).NotTo(BeEmpty(), "more reads than the test expects")
	replies := f.reads[0]
	f.reads = f.reads[1:]
	Expect(replies).To(HaveLen(count))

	for index := range items[:count] {
		item := &items[index]
		item.Error = replies[index].refusal
		if item.Error != "" {
			continue
		}
		data := replies[index].data
		if item.WordLen == 0x03 { // the PLC sends Amount characters, one byte each
			data = data[:min(len(data), item.Amount)]
		}
		copy(item.Data, data)
	}

	return nil
}

func readingInput(reader *fakeReader, addresses ...string) *s7comm_plugin.S7CommInput {
	parsed, err := s7comm_plugin.ParseAddresses(addresses)
	Expect(err).NotTo(HaveOccurred())
	batches, err := s7comm_plugin.BuildBatches(parsed, 240)
	Expect(err).NotTo(HaveOccurred())

	return &s7comm_plugin.S7CommInput{
		Client:          s7comm_plugin.NewGos7ClientForTest(reader, 240),
		Log:             service.MockResources().Logger(),
		ParsedAddresses: parsed,
		Batches:         batches,
	}
}

func valuesOf(batch service.MessageBatch) map[string]string {
	values := map[string]string{}
	for _, msg := range batch {
		address, _ := msg.MetaGet("s7_address")
		value, err := msg.AsBytes()
		Expect(err).NotTo(HaveOccurred())
		values[address] = string(value)
	}

	return values
}

var _ = Describe("S7Comm read", func() {
	BeforeEach(func() {
		testActive, ok := os.LookupEnv("TEST_S7COMM_UNITTEST")
		if !ok || strings.ToLower(testActive) == "false" {
			Skip("Skipping test: TEST_S7COMM_UNITTEST env variable is not set or is FALSE")
		}
	})

	It("reads a string that fills the length in its address", func() {
		// An S7 string is its declared length, its actual length, then the text.
		reader := &fakeReader{reads: [][]plcReply{
			{{data: append([]byte{10, 10}, "Hello UMH!"...)}},
		}}
		input := readingInput(reader, "DB1.S0.10")

		batch, _, err := input.ReadBatch(context.Background())

		Expect(err).NotTo(HaveOccurred())
		Expect(valuesOf(batch)).To(Equal(map[string]string{"DB1.S0.10": "Hello UMH!"}))
	})

	It("fails a read the PLC refused an address in, and keeps the connection", func() {
		reader := &fakeReader{reads: [][]plcReply{
			{{data: []byte{0xFD, 0xE8}}, {refusal: "CPU : Item not available"}},
		}}
		input := readingInput(reader, "DB6.W18", "DB99.W0")

		batch, _, err := input.ReadBatch(context.Background())

		Expect(err).To(MatchError(ContainSubstring("the PLC refused DB99.W0: CPU : Item not available")))
		Expect(err).NotTo(MatchError(service.ErrNotConnected))
		Expect(batch).To(BeEmpty())
	})

	It("does not repeat the last good value of an address the PLC refuses later", func() {
		reader := &fakeReader{reads: [][]plcReply{
			{{data: []byte{0xFD, 0xE8}}, {data: []byte{0x00, 0x2A}}},
			{{data: []byte{0xFD, 0xE8}}, {refusal: "CPU : Item not available"}},
		}}
		input := readingInput(reader, "DB6.W18", "DB6.W20")

		batch, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())
		Expect(valuesOf(batch)).To(Equal(map[string]string{"DB6.W18": "65000", "DB6.W20": "42"}))

		batch, _, err = input.ReadBatch(context.Background())

		Expect(err).To(MatchError(ContainSubstring("the PLC refused DB6.W20")))
		Expect(batch).To(BeEmpty())
	})

	It("stops at the request the PLC refused an address in, and names that address", func() {
		addresses := make([]string, 0, 40)
		for offset := 0; offset < 80; offset += 2 {
			addresses = append(addresses, fmt.Sprintf("DB6.W%d", offset))
		}
		reader := &fakeReader{}
		input := readingInput(reader, addresses...)
		Expect(input.Batches).To(HaveLen(3), "the test needs three requests")

		for index, request := range input.Batches {
			replies := make([]plcReply, len(request))
			for item := range replies {
				replies[item] = plcReply{data: []byte{0x00, 0x2A}}
			}
			if index == 1 {
				replies[0] = plcReply{refusal: "CPU : Item not available"}
			}
			reader.reads = append(reader.reads, replies)
		}
		refused := input.Batches[1][0].Address

		batch, _, err := input.ReadBatch(context.Background())

		Expect(err).To(MatchError(ContainSubstring("the PLC refused " + refused + ": CPU : Item not available")))
		Expect(err).NotTo(MatchError(service.ErrNotConnected))
		Expect(reader.reads).To(HaveLen(1), "the third request was sent")
		Expect(batch).To(BeEmpty())
	})
})
