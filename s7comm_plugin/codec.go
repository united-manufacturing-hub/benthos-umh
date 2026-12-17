// Copyright 2024 UMH Systems GmbH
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
	"encoding/binary"
	"fmt"
	"math"
	"time"
	"unicode/utf16"
)

// The codec: decoding the bytes of a read into a value.

// decoderFunc turns the bytes read for an address into a value.
type decoderFunc func([]byte) any

// deprecatedDecoderFor returns the decoder of a type token of the deprecated format.
func deprecatedDecoderFor(token deprecatedTypeToken) decoderFunc {
	switch token {
	case deprecatedTypeBit:
		return decodeBool
	case deprecatedTypeByte:
		return decodeByte
	case deprecatedTypeChar:
		return decodeChar
	case deprecatedTypeString:
		return decodeString
	case deprecatedTypeWord:
		return decodeWord
	case deprecatedTypeInt:
		return decodeInt
	case deprecatedTypeDWord:
		return decodeDWord
	case deprecatedTypeDInt:
		return decodeDInt
	case deprecatedTypeReal:
		return decodeReal
	case deprecatedTypeDateTime:
		// The old DT token keeps its Unix nanoseconds; type=DT gives the text.
		return func(buf []byte) any {
			return dateTimeAt(buf).UnixNano()
		}
	}

	panic(fmt.Sprintf("s7comm: no decoder for type token %q", token))
}

func decodeBool(buf []byte) any  { return buf[0] != 0 }
func decodeByte(buf []byte) any  { return buf[0] }
func decodeChar(buf []byte) any  { return string(buf[0]) }
func decodeWord(buf []byte) any  { return binary.BigEndian.Uint16(buf) }
func decodeInt(buf []byte) any   { return int16(binary.BigEndian.Uint16(buf)) }
func decodeDWord(buf []byte) any { return binary.BigEndian.Uint32(buf) }
func decodeDInt(buf []byte) any  { return int32(binary.BigEndian.Uint32(buf)) }
func decodeReal(buf []byte) any  { return math.Float32frombits(binary.BigEndian.Uint32(buf)) }
func decodeLReal(buf []byte) any { return math.Float64frombits(binary.BigEndian.Uint64(buf)) }

// decodeString decodes an S7 STRING, clipped to its actual length.
func decodeString(buf []byte) any {
	if len(buf) <= stringHeaderLength {
		return ""
	}
	length := int(buf[1])
	var result []byte
	if length < len(buf)-stringHeaderLength {
		result = buf[stringHeaderLength : stringHeaderLength+length]
	} else {
		result = buf[stringHeaderLength:]
	}

	return string(bytes.TrimRight(result, "\x00"))
}

// decodeWString decodes an S7 WSTRING, clipped to its actual length.
func decodeWString(buf []byte) any {
	if len(buf) <= wideStringHeaderLength {
		return ""
	}
	units := (len(buf) - wideStringHeaderLength) / 2
	if actual := int(binary.BigEndian.Uint16(buf[2:4])); actual < units {
		units = actual
	}
	text := make([]uint16, units)
	for index := range text {
		text[index] = binary.BigEndian.Uint16(buf[wideStringHeaderLength+2*index:])
	}

	return string(utf16.Decode(text))
}

// decodeS5Time decodes an S5TIME into milliseconds: a time base, then three BCD digits.
func decodeS5Time(buf []byte) any {
	bases := [4]int64{10, 100, 1000, 10000}
	value := int64(decodeBCD(buf[0]&0x0F))*100 + int64(decodeBCD(buf[1]))

	return value * bases[(buf[0]>>4)&0x03]
}

// decodeDate decodes a DATE, the days since 1990-01-01 as an unsigned word.
func decodeDate(buf []byte) any {
	days := int(binary.BigEndian.Uint16(buf))

	return time.Date(1990, time.January, 1+days, 0, 0, 0, 0, time.UTC).Format(time.DateOnly)
}

// decodeTimeOfDay decodes a TOD, the milliseconds since midnight.
func decodeTimeOfDay(buf []byte) any {
	return formatTimeOfDay(uint64(binary.BigEndian.Uint32(buf))*uint64(time.Millisecond), 3)
}

// decodeLongTimeOfDay decodes an LTOD, the nanoseconds since midnight.
func decodeLongTimeOfDay(buf []byte) any {
	return formatTimeOfDay(binary.BigEndian.Uint64(buf), 9)
}

// decodeDateAndTime decodes a DT to the millisecond.
func decodeDateAndTime(buf []byte) any {
	return dateTimeAt(buf).Format(millisecondLayout)
}

// decodeLongDateAndTime decodes an LDT, the nanoseconds since 1970-01-01.
func decodeLongDateAndTime(buf []byte) any {
	return time.Unix(0, int64(binary.BigEndian.Uint64(buf))).UTC().Format(nanosecondLayout)
}

// decodeDTL decodes a DTL. It ignores the weekday in byte 4.
func decodeDTL(buf []byte) any {
	year := int(binary.BigEndian.Uint16(buf))
	nanoseconds := int(binary.BigEndian.Uint32(buf[8:]))

	return time.Date(year, time.Month(buf[2]), int(buf[3]), int(buf[5]), int(buf[6]), int(buf[7]), nanoseconds, time.UTC).Format(nanosecondLayout)
}

// millisecondLayout and nanosecondLayout format a point in time to the
// millisecond and to the nanosecond, without a time zone.
const (
	millisecondLayout = "2006-01-02T15:04:05.000"
	nanosecondLayout  = "2006-01-02T15:04:05.000000000"
)

// formatTimeOfDay formats a time since midnight as hh:mm:ss with 3 or 9
// fraction digits. Hours past 23 are kept, not wrapped.
func formatTimeOfDay(nanoseconds uint64, digits int) string {
	// uint64, not time.Duration: an LTOD at or above 2^63 would turn negative.
	const (
		second = uint64(time.Second)
		minute = uint64(time.Minute)
		hour   = uint64(time.Hour)
	)
	hours := nanoseconds / hour
	minutes := nanoseconds % hour / minute
	seconds := nanoseconds % minute / second
	fraction := nanoseconds % second
	if digits == 3 {
		return fmt.Sprintf("%02d:%02d:%02d.%03d", hours, minutes, seconds, fraction/uint64(time.Millisecond))
	}

	return fmt.Sprintf("%02d:%02d:%02d.%09d", hours, minutes, seconds, fraction)
}

// dateTimeAt decodes the 8 bytes of an S7 DATE_AND_TIME: year, month, day,
// hour, minute and second in BCD, then the milliseconds as two BCD digits
// followed by one digit in the high nibble of the last byte. The year has two
// digits, 90 and above is 19xx and below is 20xx. A field that is no valid
// date is normalized by time.Date, not refused.
func dateTimeAt(buf []byte) time.Time {
	year := decodeBCD(buf[0])
	if year < 90 {
		year += 2000
	} else {
		year += 1900
	}
	milliseconds := decodeBCD(buf[6])*10 + decodeBCD(buf[7]>>4)

	return time.Date(year, time.Month(decodeBCD(buf[1])), decodeBCD(buf[2]), decodeBCD(buf[3]), decodeBCD(buf[4]), decodeBCD(buf[5]), milliseconds*int(time.Millisecond), time.UTC)
}

// decodeBCD turns a byte of two decimal digits into its number.
func decodeBCD(value byte) int {
	return int((value>>4)*10 + (value & 0x0F))
}
