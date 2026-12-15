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

package s7comm_plugin

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("Siemens addresses", func() {
	type parsedItem struct {
		area, typeCode, dbNumber, start, amount, bit, dataLength int
	}

	DescribeTable("an address becomes the item that is read",
		func(address string, want parsedItem) {
			parsed, err := parseAddresses([]string{address})
			Expect(err).NotTo(HaveOccurred())
			Expect(parsed).To(HaveLen(1))

			item := parsed[0].item
			got := parsedItem{item.AreaCode, item.TypeCode, item.DBNumber, item.ByteOffset, item.Amount, item.Bit, len(item.Data)}
			Expect(got).To(Equal(want))
			Expect(parsed[0].address).To(Equal(address))
		},
		Entry("data block bit", "DB5.DBX0.3", parsedItem{0x84, 0x01, 5, 0, 1, 3, 1}),
		Entry("data block byte", "DB5.DBB7", parsedItem{0x84, 0x02, 5, 7, 1, 0, 1}),
		Entry("data block word", "DB5.DBW2", parsedItem{0x84, 0x02, 5, 2, 2, 0, 2}),
		Entry("data block double word", "DB5.DBD4", parsedItem{0x84, 0x02, 5, 4, 4, 0, 4}),
		Entry("Int on a word", "DB5.DBW2:type=Int", parsedItem{0x84, 0x02, 5, 2, 2, 0, 2}),
		Entry("Real on a double word", "DB5.DBD4:type=Real", parsedItem{0x84, 0x02, 5, 4, 4, 0, 4}),
		Entry("the option name in another case", "DB5.DBD4:Type=Real", parsedItem{0x84, 0x02, 5, 4, 4, 0, 4}),
		Entry("explicit Bool on a bit", "DB5.DBX1.7:type=Bool", parsedItem{0x84, 0x01, 5, 1, 1, 7, 1}),
		Entry("LReal from its start byte", "DB5.DBB12:type=LReal", parsedItem{0x84, 0x02, 5, 12, 8, 0, 8}),
		Entry("String of 20 characters", "DB5.DBB20:type=String[20]", parsedItem{0x84, 0x02, 5, 20, 22, 0, 22}),
		Entry("WString of 20 characters", "DB5.DBB44:type=WString[20]", parsedItem{0x84, 0x02, 5, 44, 44, 0, 44}),
		Entry("S5Time on a word", "DB3.DBW30:type=S5Time", parsedItem{0x84, 0x02, 3, 30, 2, 0, 2}),
		Entry("Date on a word", "DB3.DBW36:type=Date", parsedItem{0x84, 0x02, 3, 36, 2, 0, 2}),
		Entry("TOD on a double word", "DB3.DBD66:type=TOD", parsedItem{0x84, 0x02, 3, 66, 4, 0, 4}),
		Entry("LTOD from its start byte", "DB10.DBB0:type=LTOD", parsedItem{0x84, 0x02, 10, 0, 8, 0, 8}),
		Entry("DT from its start byte, read as bytes", "DB10.DBB24:type=DT", parsedItem{0x84, 0x02, 10, 24, 8, 0, 8}),
		Entry("LDT from its start byte", "DB10.DBB12:type=LDT", parsedItem{0x84, 0x02, 10, 12, 8, 0, 8}),
		Entry("DTL from its start byte", "DB3.DBB160:type=DTL", parsedItem{0x84, 0x02, 3, 160, 12, 0, 12}),
		Entry("the long name of a type", "DB3.DBD66:type=Time_Of_Day", parsedItem{0x84, 0x02, 3, 66, 4, 0, 4}),
		Entry("a type name in any case", "DB5.DBD4:type=REAL", parsedItem{0x84, 0x02, 5, 4, 4, 0, 4}),
		Entry("merker bit", "M10.1", parsedItem{0x83, 0x01, 0, 10, 1, 1, 1}),
		Entry("merker word with a type", "MW12:type=Int", parsedItem{0x83, 0x02, 0, 12, 2, 0, 2}),
		Entry("input bit", "I0.1", parsedItem{0x81, 0x01, 0, 0, 1, 1, 1}),
		Entry("input byte", "IB2", parsedItem{0x81, 0x02, 0, 2, 1, 0, 1}),
		Entry("output double word", "QD4", parsedItem{0x82, 0x02, 0, 4, 4, 0, 4}),
		Entry("counter, with the counter transport so gos7 does not multiply the number by 8", "C5", parsedItem{0x1C, 0x1C, 0, 5, 1, 0, 2}),
		Entry("timer, with the timer transport", "T3", parsedItem{0x1D, 0x1D, 0, 3, 1, 0, 2}),
		Entry("timer as S5Time, with the timer transport", "T3:type=S5Time", parsedItem{0x1D, 0x1D, 0, 3, 1, 0, 2}),
	)

	DescribeTable("an address that is rejected",
		func(address, want string) {
			_, err := parseAddresses([]string{address})
			Expect(err).To(MatchError(ContainSubstring(want)))
		},
		Entry("a leading percent sign from TIA Portal", "%DB5.DBW2", "remove the %"),
		Entry("a colon with nothing after it", "DB5.DBW2:", "nothing after the colon"),
		Entry("a counter as S5Time, which only a timer can be", "C5:type=S5Time", "a counter is read as a Word"),
		Entry("a timer as a type other than Word or S5Time", "T3:type=Int", "a timer as a Word or type=S5Time"),
		Entry("lowercase area and size letters, which neither format accepts", "db1.dbw0", "areas and size letters in capitals"),
		Entry("a percent sign on a merker", "%MW12", "remove the %"),
		Entry("an unknown type", "DB5.DBW2:type=Foo", `unknown type "Foo"`),
		Entry("a type that is not supported, with the type to use instead", "DB5.DBW2:type=UInt", "use Word"),
		Entry("Time, with the type to use instead", "DB5.DBD2:type=Time", "use DInt"),
		Entry("LInt, read as two DWords and not as LReal, whose float bits would lose the value", "DB5.DBB2:type=LInt", "use two DWords,"),
		Entry("a size letter that does not fit the type", "DB5.DBW2:type=Real", "Real is 4 bytes, use DBD"),
		Entry("a type over 4 bytes on a word", "DB5.DBW2:type=LReal", "use DBB"),
		Entry("a String without a length", "DB5.DBB2:type=String", "needs a length"),
		Entry("a String longer than 254", "DB5.DBB2:type=String[255]", "1 to 254"),
		Entry("a String of length 0", "DB5.DBB2:type=String[0]", "1 to 254"),
		Entry("a length on a type without one", "DB5.DBW2:type=Int[2]", "takes no length"),
		Entry("a bit without a bit number", "DB5.DBX0", "needs a bit number"),
		Entry("a bit number above 7", "DB5.DBX0.8", "bit 0 to 7"),
		Entry("a bit number on a word", "DB5.DBW0.1", "only a bit address"),
		Entry("a type on a bit that is not Bool", "DB5.DBX0.1:type=Int", "Int is 2 bytes, use DBW"),
		Entry("a merker without size letter and without bit", "M10", "needs a bit number"),
		Entry("an unknown option", "DB5.DBW2:scale=2", `unknown option "scale"`),
		Entry("an option without a value", "DB5.DBW2:type", `option "type" needs a value`),
		Entry("the same option twice", "DB5.DBW2:type=Int:type=Word", `option "type" is given twice`),
		Entry("an option on an address in the old format", "DB5.W2:type=Int", `"DB5.W2" is not a Siemens address`),
		Entry("an option on an address no format reads", "MX0.1:type=Bool", `"MX0.1" is not a Siemens address`),
		Entry("a type on a counter", "C5:type=Int", "a counter is read as a Word"),
		Entry("a block number too large for an int", "DB99999999999999999999.DBW0", "invalid DB number"),
		Entry("an offset too large for an int", "DB5.DBW99999999999999999999", "invalid offset"),
	)

	DescribeTable("the bytes of a read become a value",
		func(address, bytesHex string, want any) {
			parsed, err := parseAddresses([]string{address})
			Expect(err).NotTo(HaveOccurred())
			Expect(parsed[0].decode(mustHex(bytesHex))).To(Equal(want))
		},
		Entry("Bool", "DB1.DBX0.0", "01", true),
		Entry("Byte without a type", "DB1.DBB0", "ab", byte(0xab)),
		Entry("Char", "DB1.DBB0:type=Char", "41", "A"),
		Entry("Word without a type", "DB1.DBW0", "1234", uint16(0x1234)),
		Entry("Int", "DB1.DBW0:type=Int", "fffe", int16(-2)),
		Entry("DWord without a type", "DB1.DBD0", "00010000", uint32(65536)),
		Entry("DInt", "DB1.DBD0:type=DInt", "fffffffe", int32(-2)),
		Entry("Real", "DB1.DBD0:type=Real", "41200000", float32(10)),
		Entry("LReal", "DB1.DBB0:type=LReal", "4029000000000000", float64(12.5)),
		Entry("String", "DB1.DBB0:type=String[10]", "0a0568656c6c6f0000000000", "hello"),
		Entry("String clipped to its actual length", "DB1.DBB0:type=String[10]", "0a0368656c6c6f0000000000", "hel"),
		Entry("WString", "DB1.DBB0:type=WString[4]", "00040002004800e4"+"00000000", "Hä"),
		Entry("WString whose actual length is longer than the buffer", "DB1.DBB0:type=WString[1]", "000100090041", "A"),
		// S5Time: the time base in bits 4 and 5 of the first byte, then three BCD digits.
		Entry("S5Time with the 10 ms base, as written on the office PLC", "DB1.DBW0:type=S5Time", "0120", int64(1200)),
		Entry("S5Time with the 100 ms base", "DB1.DBW0:type=S5Time", "1999", int64(99900)),
		Entry("S5Time with the 1 s base", "DB1.DBW0:type=S5Time", "2001", int64(1000)),
		Entry("S5Time with the 10 s base, its maximum", "DB1.DBW0:type=S5Time", "3999", int64(9990000)),
		Entry("a timer as S5Time", "T3:type=S5Time", "2001", int64(1000)),
		Entry("Date, days since 1990-01-01, as written on the office PLC", "DB1.DBW0:type=Date", "34b5", "2026-12-11"),
		Entry("Date at its first day", "DB1.DBW0:type=Date", "0000", "1990-01-01"),
		Entry("Date after 2079, where a signed day count would wrap", "DB1.DBW0:type=Date", "9c40", "2099-07-08"),
		Entry("Date at its last day", "DB1.DBW0:type=Date", "ff62", "2168-12-31"),
		Entry("TOD, milliseconds since midnight, as written on the office PLC", "DB1.DBD0:type=TOD", "02b32c95", "12:34:56.789"),
		Entry("TOD at midnight", "DB1.DBD0:type=TOD", "00000000", "00:00:00.000"),
		Entry("TOD at its last millisecond", "DB1.DBD0:type=TOD", "05265bff", "23:59:59.999"),
		Entry("LTOD, nanoseconds since midnight, as written on the office PLC", "DB1.DBB0:type=LTOD", "000029327b048f40", "12:34:56.789000000"),
		Entry("DT, as written on the office PLC", "DB1.DBB0:type=DT", "2612111234567895", "2026-12-11T12:34:56.789"),
		Entry("DT in 1990", "DB1.DBB0:type=DT", "9001010000000000", "1990-01-01T00:00:00.000"),
		Entry("LDT, nanoseconds since 1970, as written on the office PLC", "DB1.DBB0:type=LDT", "18f03327ab268f40", "2026-12-11T12:34:56.789000000"),
		Entry("DTL, as written on the office PLC", "DB1.DBB0:type=DTL", "07ea0c0b050c22382f072f40", "2026-12-11T12:34:56.789000000"),
		Entry("a merker word as Int", "MW0:type=Int", "8000", int16(-32768)),
		Entry("a counter", "C5", "0012", uint16(18)),
	)

	DescribeTable("an address in the old format gets a notice with its unified address",
		func(address, want string) {
			Expect(deprecatedAddressNotice(address)).To(ContainSubstring(want))
		},
		Entry("data block bit", "DB1.X5.2", `use "DB1.DBX5.2"`),
		Entry("data block byte", "DB1.B10", `use "DB1.DBB10"`),
		Entry("data block char", "DB1.C10", `use "DB1.DBB10:type=Char"`),
		Entry("data block word", "DB1.W20", `use "DB1.DBW20"`),
		Entry("data block int", "DB1.I20", `use "DB1.DBW20:type=Int"`),
		Entry("data block double word", "DB1.DW100", `use "DB1.DBD100"`),
		Entry("data block double int", "DB1.DI100", `use "DB1.DBD100:type=DInt"`),
		Entry("data block real", "DB1.R200", `use "DB1.DBD200:type=Real"`),
		Entry("data block string", "DB1.S30.10", `use "DB1.DBB30:type=String[10]"`),
		Entry("data block DT, whose value changes", "DB1.DT0", "sends text instead of Unix nanoseconds"),
		Entry("merker bit", "MK.X0.0", `use "M0.0"`),
		Entry("merker word", "MK.W10", `use "MW10"`),
		Entry("input bit", "PE.X0.1", `use "I0.1"`),
		Entry("input word", "PE.W0", `use "IW0"`),
		Entry("output bit", "PA.X0.1", `use "Q0.1"`),
		Entry("output real", "PA.R4", `use "QD4:type=Real"`),
		Entry("counter", "C.W0", `use "C0"`),
		Entry("timer", "T.W3", `use "T3"`),
		Entry("a block number on a non-DB area, which is ignored", "PE1.X0.1", `use "I0.1"`),
	)

	DescribeTable("an address that gets no notice",
		func(address string) {
			Expect(deprecatedAddressNotice(address)).To(BeEmpty())
		},
		Entry("a Siemens data block word", "DB1.DBW0"),
		Entry("a Siemens data block word with a type", "DB1.DBW0:type=Int"),
		Entry("a Siemens merker word", "MW6"),
		Entry("an address no format accepts", "garbage"),
	)

	It("gives a notice for an old address without suggesting a unified form the unified parser refuses", func() {
		notice := deprecatedAddressNotice("DB1.S0.300")
		Expect(notice).To(ContainSubstring("uses the old format"))
		Expect(notice).NotTo(ContainSubstring("use "))
	})

	It("reads the same bytes as two types, but not the same address twice", func() {
		_, err := parseAddresses([]string{"DB1.DBW0", "DB1.DBW0:type=Int"})
		Expect(err).NotTo(HaveOccurred())

		_, err = parseAddresses([]string{"DB1.DBW0:type=Int", "DB1.DBW0:type=int"})
		Expect(err).To(MatchError(`duplicate address "DB1.DBW0:type=Int"`))
	})

	It("reads old and Siemens addresses in one input, with the address without its options in s7_address", func() {
		recorder := &readRecorder{values: [][]byte{mustHex("0102"), mustHex("02b32c95"), mustHex("34b5")}}
		addresses := []string{"DB1.W0", "DB3.DBD66:type=TOD", "DB3.DBW36"}
		input := newCharacterizedInput(addresses, recorder)

		messages, _, err := input.ReadBatch(context.Background())
		Expect(err).NotTo(HaveOccurred())

		var gotPayloads, gotAddresses, gotUnified []string
		for _, message := range messages {
			payload, err := message.AsBytes()
			Expect(err).NotTo(HaveOccurred())
			address, _ := message.MetaGet("s7_address")
			unified, _ := message.MetaGet("s7_unified_address")
			gotPayloads = append(gotPayloads, string(payload))
			gotAddresses = append(gotAddresses, address)
			gotUnified = append(gotUnified, unified)
		}
		Expect(gotPayloads).To(Equal([]string{"258", "12:34:56.789", "13493"}))
		Expect(gotAddresses).To(Equal([]string{"DB1.W0", "DB3.DBD66", "DB3.DBW36"}))
		Expect(gotUnified).To(Equal(addresses))
	})
})
