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
	"bytes"
	"context"
	"log/slog"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"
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
		Entry("a counter, left out until its BCD coding is verified", "C5", "use the old format C.W5 with compatibility.correct_counter_timer_reads: true"),
		Entry("a timer as a type other than Word or S5Time", "T3:type=Int", "a timer is read as a Word or with type=S5Time"),
		Entry("lowercase letters in the old format, which takes capitals only", "db1.w0", "nor an address in the old format"),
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
		Entry("a bit number on a word, with a data block bit address that parses", "DB5.DBW0.1", "such as DB5.DBX0.1"),
		Entry("a bit number on a merker word, with a merker bit address that parses", "MW0.1", "such as M12.5"),
		Entry("a WString longer than 16382", "DB5.DBB2:type=WString[16383]", "1 to 16382"),
		Entry("a WString of length 0", "DB5.DBB2:type=WString[0]", "1 to 16382"),
		Entry("a String length too large for an int", "DB5.DBB2:type=String[99999999999999999999]", "1 to 254"),
		Entry("a timer number too large for an int", "T99999999999999999999", "invalid offset"),
		Entry("a type on a bit that is not Bool", "DB5.DBX0.1:type=Int", "Int is 2 bytes, use DBW"),
		Entry("a merker without size letter and without bit", "M10", "needs a bit number"),
		Entry("an unknown option", "DB5.DBW2:scale=2", `unknown option "scale"`),
		Entry("an option without a value", "DB5.DBW2:type", `option "type" needs a value`),
		Entry("the same option twice", "DB5.DBW2:type=Int:type=Word", `option "type" is given twice`),
		Entry("an option on an address in the old format, with its unified address", "DB5.W2:type=Int", `"DB5.W2" is an address in the old format and cannot take options; its unified address is "DB5.DBW2"`),
		Entry("an option on an address no format reads", "MX0.1:type=Bool", `"MX0.1" is not a Siemens address`),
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
		// Bytes that are no valid value are decoded as they are, not refused,
		// as DT does: hours past 23 stay, BCD nibbles above 9 count as numbers,
		// and the calendar carries a month past 12 into the next year.
		Entry("TOD past 23:59, kept rather than refused", "DB1.DBD0:type=TOD", "ffffffff", "1193:02:47.295"),
		Entry("LTOD at or above 2^63, kept positive", "DB1.DBB0:type=LTOD", "ffffffffffffffff", "5124095:34:33.709551615"),
		Entry("S5Time whose digits are no valid BCD", "DB1.DBW0:type=S5Time", "ffff", int64(16650000)),
		Entry("DTL with month 13, carried into January", "DB1.DBB0:type=DTL", "07ea0d0b050c22382f072f40", "2027-01-11T12:34:56.789000000"),
		Entry("DTL of zeros, before year 1", "DB1.DBB0:type=DTL", "000000000000000000000000", "-0001-11-30T00:00:00.000000000"),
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
		Entry("counter, which has no unified address yet", "C.W0", `"C.W0" uses the old format`),
		Entry("timer", "T.W3", `use "T3"`),
		Entry("timer, which reads another timer without the flag", "T.W3", `Unless compatibility.correct_counter_timer_reads is true, "T.W3" reads timer 24, so "T3" reads a different timer`),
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

	It("refuses one location read as two types, which would send two values under one s7_address", func() {
		_, err := parseAddresses([]string{"DB1.DBW0", "MW2", "DB1.DBW0:type=Int"})

		Expect(err).To(MatchError(`addresses "DB1.DBW0" and "DB1.DBW0:type=Int" read DB1.DBW0 as Word and as Int, and both would send s7_address "DB1.DBW0": keep one of them`))
	})

	It("names no other timer for timer 0, which reads the same timer either way", func() {
		Expect(deprecatedAddressNotice("T.W0")).NotTo(ContainSubstring("different timer"))
	})

	It("refuses one location read with two lengths, which would send two values under one s7_address", func() {
		_, err := parseAddresses([]string{"DB1.DBB0:type=String[1]", "DB1.DBB0:type=String[3]"})

		Expect(err).To(MatchError(`addresses "DB1.DBB0:type=String[1]" and "DB1.DBB0:type=String[3]" read DB1.DBB0 with two lengths, and both would send s7_address "DB1.DBB0": keep one of them`))
	})

	It("refuses the same address twice, in any case", func() {
		_, err := parseAddresses([]string{"DB1.DBW0:type=Int", "db1.dbw0:TYPE=int"})

		Expect(err).To(MatchError(`duplicate address "DB1.DBW0:type=Int"`))
	})

	DescribeTable("an address in the old format that a unified address replaces is dropped",
		func(addresses []string, wantKept []string, wantReplaced []replacedAddress) {
			parsed, err := parseAddresses(addresses)
			Expect(err).NotTo(HaveOccurred())

			kept, replaced := dropReplacedOldAddresses(parsed)

			var gotKept []string
			for _, r := range kept {
				gotKept = append(gotKept, r.address)
			}
			Expect(gotKept).To(Equal(wantKept))
			Expect(replaced).To(Equal(wantReplaced))
		},
		Entry("the same word", []string{"DB1.W0", "DB1.DBW0"}, []string{"DB1.DBW0"}, []replacedAddress{{old: "DB1.W0", unified: "DB1.DBW0"}}),
		Entry("the same bytes as another type", []string{"DB1.I0", "DB1.DBW0"}, []string{"DB1.DBW0"}, []replacedAddress{{old: "DB1.I0", unified: "DB1.DBW0"}}),
		Entry("the same byte, after the unified address", []string{"DB1.DBB0", "DB1.B0"}, []string{"DB1.DBB0"}, []replacedAddress{{old: "DB1.B0", unified: "DB1.DBB0"}}),
		Entry("the same bit", []string{"MK.X0.1", "M0.1"}, []string{"M0.1"}, []replacedAddress{{old: "MK.X0.1", unified: "M0.1"}}),
		Entry("the same string", []string{"DB1.S0.10", "DB1.DBB0:type=String[10]"}, []string{"DB1.DBB0:type=String[10]"}, []replacedAddress{{old: "DB1.S0.10", unified: "DB1.DBB0:type=String[10]"}}),
		Entry("a byte that only overlaps a double word, kept", []string{"DB1.DW0", "DB1.DBB0"}, []string{"DB1.DW0", "DB1.DBB0"}, nil),
		Entry("another bit of the same byte, kept", []string{"MK.X0.2", "M0.1"}, []string{"MK.X0.2", "M0.1"}, nil),
		Entry("another block, kept", []string{"DB2.W0", "DB1.DBW0"}, []string{"DB2.W0", "DB1.DBW0"}, nil),
		Entry("a timer, kept, since T.W3 reads timer 24 without the flag", []string{"T.W3", "T3"}, []string{"T.W3", "T3"}, nil),
		Entry("two old addresses alone, kept", []string{"DB1.W0", "DB1.I0"}, []string{"DB1.W0", "DB1.I0"}, nil),
	)

	It("refuses an old string longer than 254 characters instead of sizing its buffer", func() {
		_, err := parseReadItem("DB1.S0.9223372036854775807")
		Expect(err).To(MatchError(ContainSubstring("a string holds at most 254 characters")))

		item, err := parseReadItem("DB1.S0.254")
		Expect(err).NotTo(HaveOccurred())
		Expect(item.item.Data).To(HaveLen(256))
	})

	DescribeTable("addresses that read some of the same memory are named in pairs",
		func(addresses []string, correctCounterTimers bool, want []string) {
			parsed, err := parseAddresses(addresses)
			Expect(err).NotTo(HaveOccurred())
			if correctCounterTimers {
				useCounterTimerTransport(parsed)
			}

			Expect(overlappingAddresses(parsed)).To(Equal(want))
		},
		Entry("a byte inside a double word", []string{"DB1.DW0", "DB1.DBB0"}, false, []string{`"DB1.DW0" and "DB1.DBB0" overlap`}),
		Entry("the last byte of a double word", []string{"DB1.DBD0", "DB1.DBB3"}, false, []string{`"DB1.DBD0" and "DB1.DBB3" overlap`}),
		Entry("two words that share a byte", []string{"MW0", "MW1"}, false, []string{`"MW0" and "MW1" overlap`}),
		Entry("a bit inside a byte", []string{"DB1.DBB0", "DB1.DBX0.7"}, false, []string{`"DB1.DBB0" and "DB1.DBX0.7" overlap`}),
		Entry("two old addresses on the same bytes", []string{"DB1.W0", "DB1.I0"}, false, []string{`"DB1.W0" and "DB1.I0" read the same memory`}),
		Entry("the same bit, old and unified", []string{"MK.X0.1", "M0.1"}, false, []string{`"MK.X0.1" and "M0.1" read the same memory`}),
		Entry("a string and a byte inside it", []string{"DB1.DBB0:type=String[10]", "DB1.DBB11"}, false, []string{`"DB1.DBB0:type=String[10]" and "DB1.DBB11" overlap`}),
		Entry("each pair once", []string{"DB1.DBD0", "DB1.DBW0", "DB1.DBB1"}, false, []string{
			`"DB1.DBD0" and "DB1.DBW0" overlap`,
			`"DB1.DBD0" and "DB1.DBB1" overlap`,
			`"DB1.DBW0" and "DB1.DBB1" overlap`,
		}),
		Entry("T.W3 reads timer 24 without the flag", []string{"T.W3", "T24"}, false, []string{`"T.W3" and "T24" read the same memory`}),
		Entry("T.W3 reads timer 3 with the flag", []string{"T.W3", "T3"}, true, []string{`"T.W3" and "T3" read the same memory`}),
		Entry("one counter as a Word and as an Int", []string{"C.W5", "C.I5"}, false, []string{`"C.W5" and "C.I5" read the same memory`}),
		Entry("adjacent words", []string{"MW0", "MW2"}, false, nil),
		Entry("the string's last byte and the next one", []string{"DB1.DBB0:type=String[10]", "DB1.DBB12"}, false, nil),
		Entry("two bits of one byte", []string{"M0.1", "M0.2"}, false, nil),
		Entry("the same offset in two blocks", []string{"DB1.DBW0", "DB2.DBW0"}, false, nil),
		Entry("the same offset in two areas", []string{"MW0", "IW0"}, false, nil),
		Entry("T.W3 and timer 3 without the flag", []string{"T.W3", "T3"}, false, nil),
		Entry("a bit in a counter area, which cannot be placed", []string{"C.X5.1", "C.W40"}, false, nil),
	)

	DescribeTable("an address that parses",
		func(address string) {
			_, err := parseAddresses([]string{address})
			Expect(err).NotTo(HaveOccurred())
		},
		Entry("a String of its maximum length", "DB5.DBB2:type=String[254]"),
		Entry("a WString of its maximum length", "DB5.DBB2:type=WString[16382]"),
		Entry("Char", "DB5.DBB2:type=Char"),
		Entry("a timer as Word", "T3:type=Word"),
		Entry("lowercase area and size letters", "db5.dbw2"),
		Entry("a lowercase merker with a lowercase option", "mw12:TYPE=int"),
	)

	DescribeTable("a unified address gives the location in capitals, its type, and whether type= was given",
		func(address, location, typeName string, typeGiven bool, characters int) {
			parsed, err := parseAddress(address)
			Expect(err).NotTo(HaveOccurred())

			Expect(parsed.location).To(Equal(location))
			Expect(parsed.typ.name).To(Equal(typeName))
			Expect(parsed.typeGiven).To(Equal(typeGiven))
			Expect(parsed.characters).To(Equal(characters))
		},
		Entry("a merker word without type=", "MW12", "MW12", "Word", false, 0),
		Entry("a merker word with type=Word", "MW12:type=Word", "MW12", "Word", true, 0),
		Entry("lowercase, with type=", "db5.dbd4:type=real", "DB5.DBD4", "Real", true, 0),
		Entry("a String with its characters", "DB5.DBB20:type=String[20]", "DB5.DBB20", "String", true, 20),
		Entry("a timer without type=", "T3", "T3", "Word", false, 0),
		Entry("a timer as S5Time", "t3:type=S5Time", "T3", "S5Time", true, 0),
	)

	It("knows every type: it parses, and its value decodes", func() {
		for key, typ := range dataTypes {
			address := map[sizeLetter]string{sizeBit: "DB1.DBX0.0", sizeByte: "DB1.DBB0", sizeWord: "DB1.DBW0", sizeDouble: "DB1.DBD0"}[typ.letter] + ":type=" + key
			if typ.maxLength > 0 {
				address += "[4]"
			}
			parsed, err := parseAddresses([]string{address})
			Expect(err).NotTo(HaveOccurred(), "type %s", key)
			Expect(parsed[0].kind).To(Equal(typ.name), "type %s", key)
			Expect(func() { parsed[0].decode(parsed[0].item.Data) }).NotTo(Panic(), "type %s", key)
		}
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
		Expect(gotPayloads).To(Equal([]string{"258", `"12:34:56.789"`, "13493"}))
		Expect(gotAddresses).To(Equal([]string{"DB1.W0", "DB3.DBD66", "DB3.DBW36"}))
		Expect(gotUnified).To(Equal(addresses))
	})

	It("sends the location of a lowercase address in capitals, and the entry as written", func() {
		recorder := &readRecorder{values: [][]byte{mustHex("0102"), mustHex("0304")}}
		addresses := []string{"DB1.W0", "db1.dbw0:type=int"}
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
		Expect(gotPayloads).To(Equal([]string{"258", "772"}))
		Expect(gotAddresses).To(Equal([]string{"DB1.W0", "DB1.DBW0"}))
		Expect(gotUnified).To(Equal(addresses))
	})
})

var _ = Describe("an input with an old address that a unified address replaces", func() {
	It("reads the unified address only and warns once, naming both", func() {
		var logs bytes.Buffer
		logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
		conf, err := configSpec.ParseYAML("tcpDevice: plc.local\naddresses: [DB1.W0, DB1.DBW0, MW2]\n", nil)
		Expect(err).NotTo(HaveOccurred())

		in, err := newInput(conf, service.MockResources(service.MockResourcesOptUseLogger(logger)))
		Expect(err).NotTo(HaveOccurred())

		var addresses []string
		for _, r := range in.addresses {
			addresses = append(addresses, r.address)
		}
		Expect(addresses).To(Equal([]string{"DB1.DBW0", "MW2"}))
		Expect(strings.Count(logs.String(), "level=WARN")).To(Equal(1))
		Expect(logs.String()).To(ContainSubstring(`Address \"DB1.W0\" is not read: the unified address \"DB1.DBW0\" reads the same bytes`))
	})

	It("reads overlapping addresses and warns once, naming each pair", func() {
		var logs bytes.Buffer
		logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
		conf, err := configSpec.ParseYAML("tcpDevice: plc.local\naddresses: [DB1.DW0, DB1.DBB0, MW2]\n", nil)
		Expect(err).NotTo(HaveOccurred())

		in, err := newInput(conf, service.MockResources(service.MockResourcesOptUseLogger(logger)))
		Expect(err).NotTo(HaveOccurred())

		Expect(in.addresses).To(HaveLen(3))
		Expect(strings.Count(logs.String(), "level=WARN")).To(Equal(1))
		Expect(logs.String()).To(ContainSubstring(`These addresses read some of the same memory, and each publishes its own value: \"DB1.DW0\" and \"DB1.DBB0\" overlap.`))
	})
})
