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
	"errors"
	"fmt"
	"regexp"
	"strconv"
)

// The address grammar: from the string a user types to a dataItem and its type token.

const (
	addressRegexp = `^(?P<` + groupArea + `>[A-Z]+)(?P<` + groupNumber + `>[0-9]*)\.(?P<` + groupType + `>[A-Z]+)(?P<` +
		groupStart + `>[0-9]+)(?:\.(?P<` + groupExtra + `>.*))?$`
)

var (
	regexAddr = regexp.MustCompile(addressRegexp)
	areaCodes = map[areaToken]int{
		areaProcessInput:  areaCodeProcessInput,
		areaProcessOutput: areaCodeProcessOutput,
		areaMerker:        areaCodeMerker,
		areaDataBlock:     areaCodeDataBlock,
		areaCounter:       areaCodeCounter,
		areaTimer:         areaCodeTimer,
	}
	typeCodes = map[typeToken]int{
		typeBit:      typeCodeBit,
		typeByte:     typeCodeByte,
		typeChar:     typeCodeChar,
		typeString:   typeCodeChar,
		typeWord:     typeCodeWord,
		typeInt:      typeCodeInt,
		typeDWord:    typeCodeDWord,
		typeDInt:     typeCodeDInt,
		typeReal:     typeCodeReal,
		typeDateTime: typeCodeDateTime,
	}
)

// deprecatedAddressWarning returns a warning if the address uses the old format.
// NOTE: when migrating configs the metadata address will change as well, keep that
// in mind when enforcing deprecation.
func deprecatedAddressWarning(address string) string {
	if !regexAddr.MatchString(address) {
		return ""
	}
	groups := make(map[string]string)
	for i, name := range regexAddr.SubexpNames()[1:] {
		groups[name] = regexAddr.FindStringSubmatch(address)[1:][i]
	}
	if groups[groupArea] == string(areaDataBlock) || groups[groupNumber] == "" {
		return ""
	}
	suggestion := fmt.Sprintf("%s.%s%s", groups[groupArea], groups[groupType], groups[groupStart])
	if groups[groupExtra] != "" {
		suggestion += "." + groups[groupExtra]
	}
	return fmt.Sprintf("address %q uses a deprecated format, use %q instead — block numbers are ignored for %s and will be rejected in a future version",
		address, suggestion, groups[groupArea])
}

// parseAddress parses one address into the item to request and its type token,
// which picks the codec of its value.
func parseAddress(address string) (dataItem, typeToken, error) {
	// Parse the address into the different parts
	if !regexAddr.MatchString(address) {
		return dataItem{}, "", fmt.Errorf("invalid address %q", address)
	}
	names := regexAddr.SubexpNames()[1:]
	parts := regexAddr.FindStringSubmatch(address)[1:]
	if len(names) != len(parts) {
		return dataItem{}, "", fmt.Errorf("names %v do not match parts %v", names, parts)
	}
	groups := make(map[string]string, len(names))
	for i, n := range names {
		groups[n] = parts[i]
	}

	// Check that we do have the required entries in the address
	if _, found := groups[groupArea]; !found {
		return dataItem{}, "", errors.New("area is missing from address")
	}

	if _, found := groups[groupType]; !found {
		return dataItem{}, "", errors.New("type is missing from address")
	}
	if _, found := groups[groupStart]; !found {
		return dataItem{}, "", errors.New("start address is missing from address")
	}
	token := typeToken(groups[groupType])

	// Lookup the item values from names and check the params
	area := areaToken(groups[groupArea])
	areaCode, found := areaCodes[area]
	if !found {
		return dataItem{}, "", errors.New("invalid area")
	}
	typeCode, found := typeCodes[token]
	if !found {
		return dataItem{}, "", errors.New("unknown data type")
	}
	// Only DB uses block numbers; PE, PA, MK, C, T have a single memory region.
	var (
		dbNumber int
		err      error
	)
	switch area {
	case areaDataBlock:
		if groups[groupNumber] == "" {
			return dataItem{}, "", errors.New("DB requires a block number (e.g., DB1.DW20)")
		}
		dbNumber, err = strconv.Atoi(groups[groupNumber])
		if err != nil {
			return dataItem{}, "", fmt.Errorf("invalid DB number: %w", err)
		}
	default:
	}
	start, err := strconv.Atoi(groups[groupStart])
	if err != nil {
		return dataItem{}, "", fmt.Errorf("invalid start address: %w", err)
	}

	// Check the amount parameter if any
	var extra, bit int
	switch token {
	case typeString:
		// We require an extra parameter
		x := groups[groupExtra]
		if x == "" {
			return dataItem{}, "", errors.New("extra parameter required")
		}

		extra, err = strconv.Atoi(x)
		if err != nil {
			return dataItem{}, "", fmt.Errorf("invalid extra parameter: %w", err)
		}
		if extra < 1 {
			return dataItem{}, "", fmt.Errorf("invalid extra parameter %d", extra)
		}
	case typeBit:
		// We require an extra parameter
		x := groups[groupExtra]
		if x == "" {
			return dataItem{}, "", errors.New("extra parameter required")
		}

		bit, err = strconv.Atoi(x)
		if err != nil {
			return dataItem{}, "", fmt.Errorf("invalid extra parameter: %w", err)
		}
		if bit < 0 || bit > 7 {
			// Ensure bit address is valid
			return dataItem{}, "", fmt.Errorf("invalid extra parameter: bit address %d out of range", bit)
		}
	default:
		if groups[groupExtra] != "" {
			return dataItem{}, "", errors.New("extra parameter specified but not used")
		}
	}

	// Get the required buffer size
	amount := 1
	var buflen int
	switch token {
	case typeBit, typeByte, typeChar: // 8-bit types
		buflen = 1
	case typeWord, typeInt: // 16-bit types
		buflen = 2
	case typeDWord, typeDInt, typeReal: // 32-bit types
		buflen = 4
	case typeDateTime: // 8-byte
		buflen = 8
	case typeString:
		buflen = extra + stringHeaderLength
		amount = buflen
	default:
		return dataItem{}, "", errors.New("invalid data type")
	}

	// Setup the data item
	item := dataItem{
		AreaCode:   areaCode,
		TypeCode:   typeCode,
		Bit:        bit,
		DBNumber:   dbNumber,
		ByteOffset: start,
		Amount:     amount,
		Data:       make([]byte, buflen),
	}

	return item, token, nil
}

// useCounterTimerTransport gives every counter and timer read as a Word or an
// Int the counter or timer transport, so it reads the counter or timer its
// address names. With the Word or Int transport, gos7 multiplies the start by
// 8: C.W5 reads counter 40. The input calls it only with the compatibility
// flag correct_counter_timer_reads (ENG-9022).
//
// See https://github.com/robinson/gos7/blob/df9d9b03d23d/multi.go#L164
func useCounterTimerTransport(items []readItem) {
	for i := range items {
		if transport, ok := counterTimerTransport(items[i]); ok {
			items[i].item.TypeCode = transport
		}
	}
}

// multipliedCounterTimerReads describes the addresses that read a different
// counter or timer than they name without correct_counter_timer_reads, such as
// "C.W5 reads counter 40". Number 0 reads the right one either way.
func multipliedCounterTimerReads(items []readItem) []string {
	var reads []string
	for _, r := range items {
		transport, ok := counterTimerTransport(r)
		if !ok || r.item.TypeCode == transport || r.item.ByteOffset == 0 {
			continue
		}
		name := "counter"
		if transport == typeCodeTimer {
			name = "timer"
		}
		reads = append(reads, fmt.Sprintf("%s reads %s %d", r.address, name, r.item.ByteOffset*8))
	}
	return reads
}

// uncorrectedCounterTimerReads describes the addresses that read a counter or
// timer with a type other than Word or Int, such as "C.DW5 reads counter 40".
// correct_counter_timer_reads does not change them. A bit is left out: gos7
// does not multiply the start of a bit access.
func uncorrectedCounterTimerReads(items []readItem) []string {
	var reads []string
	for _, r := range items {
		area := r.item.AreaCode
		if area != areaCodeCounter && area != areaCodeTimer {
			continue
		}
		if _, ok := counterTimerTransport(r); ok || r.item.TypeCode == typeCodeBit || r.item.ByteOffset == 0 {
			continue
		}
		name := "counter"
		if area == areaCodeTimer {
			name = "timer"
		}
		reads = append(reads, fmt.Sprintf("%s reads %s %d", r.address, name, r.item.ByteOffset*8))
	}
	return reads
}

// counterTimerTransport returns the counter or timer transport for an item
// that reads a counter or a timer as a Word or an Int.
func counterTimerTransport(r readItem) (int, bool) {
	if r.kind != string(typeWord) && r.kind != string(typeInt) {
		return 0, false
	}
	switch r.item.AreaCode {
	case areaCodeCounter:
		return typeCodeCounter, true
	case areaCodeTimer:
		return typeCodeTimer, true
	default:
		return 0, false
	}
}

// sameRead reports whether two items read the same bytes: the same area, block,
// offset, bit, type code, amount and buffer size.
func (i dataItem) sameRead(other dataItem) bool {
	return i.AreaCode == other.AreaCode &&
		i.TypeCode == other.TypeCode &&
		i.DBNumber == other.DBNumber &&
		i.ByteOffset == other.ByteOffset &&
		i.Bit == other.Bit &&
		i.Amount == other.Amount &&
		len(i.Data) == len(other.Data)
}
