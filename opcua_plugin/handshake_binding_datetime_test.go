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

package opcua_plugin

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/gopcua/opcua/ua"

	"github.com/united-manufacturing-hub/benthos-umh/handshake"
)

// The tick counts below are OPC UA DateTimes: 100 ns intervals since
// 1601-01-01T00:00:00Z. They were computed outside Go, with Python's
// datetime (seconds since 1601 times 10^7, plus the sub-second ticks), so
// they do not share gopcua's 1601-to-1970 constant.

// dateTimeVariantBytes is a scalar DateTime variant as it is on the wire:
// the encoding byte (type id 13) and the ticks as a little-endian Int64.
func dateTimeVariantBytes(ticks uint64) []byte {
	b := make([]byte, 9)
	b[0] = byte(ua.TypeIDDateTime)
	binary.LittleEndian.PutUint64(b[1:], ticks)
	return b
}

func TestDateTime_ReadDecodesTheWireTicks(t *testing.T) {
	cases := []struct {
		name  string
		ticks uint64
		want  string
	}{
		{"a recent time with sub-second ticks", 133486382451234560, "2024-01-02T03:04:05.123456Z"},
		{"a time before 1970", 31371840000000000, "1700-06-01T00:00:00Z"},
		{"the latest time int64 nanoseconds hold", 208678456368547758, "2262-04-11T23:47:16.8547758Z"},
		{"tick 0, the OPC UA minimum", 0, "0001-01-01T00:00:00Z"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var v ua.Variant
			if _, err := v.Decode(dateTimeVariantBytes(tc.ticks)); err != nil {
				t.Fatalf("decode: %v", err)
			}
			b := newTestBinding(&fakeMachine{readFn: readValue(ua.StatusOK, &v)})
			resp, err := b.Read(context.Background(), mustAddress("ns=2;s=ts", "", ""))
			if err != nil {
				t.Fatalf("Read: %v", err)
			}
			if resp.Value != tc.want {
				t.Fatalf("Read = %v, want %s", resp.Value, tc.want)
			}
		})
	}
}

func TestDateTime_WriteEncodesTheWireTicks(t *testing.T) {
	cases := []struct {
		name  string
		value string
		ticks uint64
	}{
		{"a recent time with sub-second ticks", "2024-01-02T03:04:05.123456Z", 133486382451234560},
		{"a time before 1970", "1700-06-01T00:00:00Z", 31371840000000000},
		{"a time after 2262", "2300-01-01T00:00:00Z", 220582656000000000},
		{"the latest time the encoder sends exactly", "9999-12-31T23:59:58.9999999Z", 2650467743989999999},
		{"one tick after 1970", "1970-01-01T00:00:00.0000001Z", 116444736000000001},
		{"one tick before 1970", "1969-12-31T23:59:59.9999999Z", 116444735999999999},
		{"a time before 1677", "1677-09-21T00:12:43Z", 24211015630000000},
		{"a whole second after 1601", "1601-01-01T00:00:01Z", 10000000},
		{"the earliest time the encoder sends exactly", "1601-01-01T00:00:00.0000001Z", 1},
		{"the zero time, sent as the OPC UA minimum", "0001-01-01T00:00:00Z", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			variant, err := convertValue("DateTime", tc.value)
			if err != nil {
				t.Fatalf("convertValue: %v", err)
			}
			got, err := variant.Encode()
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if want := dateTimeVariantBytes(tc.ticks); !bytes.Equal(got, want) {
				t.Fatalf("wire bytes = % x, want % x", got, want)
			}
		})
	}
}

// A date the encoder would send as some other date, including one finer
// than a 100 ns tick, which it would truncate, is refused before
// anything reaches the machine, and the refusal is persistent: the same
// value fails the same way every time.
func TestDateTime_WriteRefusesDatesTheEncoderWouldChange(t *testing.T) {
	for _, value := range []string{
		"1601-01-01T00:00:00Z",
		"1600-12-31T23:59:59Z",
		"9999-12-31T23:59:59Z",
		"9999-12-31T23:59:59.5Z",
		// Finer than one 100 ns tick: the encoder would truncate these.
		"1970-01-01T00:00:00.000000001Z",
		"1969-12-31T23:59:59.999999999Z",
		"2024-01-02T03:04:05.12345678Z",
		"2262-04-11T23:47:16.854775807Z",
	} {
		t.Run(value, func(t *testing.T) {
			fake := &fakeMachine{writeFn: writeStatus(ua.StatusOK)}
			err := newTestBinding(fake).Write(context.Background(), mustAddress("ns=2;s=ts", "DateTime", ""), value)
			if err == nil {
				t.Fatalf("Write(%q) = nil, want an error", value)
			}
			if !errors.Is(err, handshake.ErrPersistent) {
				t.Fatalf("Write(%q) = %v, want it persistent", value, err)
			}
			if fake.writes != 0 {
				t.Fatalf("Write(%q) sent %d writes, want none", value, fake.writes)
			}
		})
	}
}
