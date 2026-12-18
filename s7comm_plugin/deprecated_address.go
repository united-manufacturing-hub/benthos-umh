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

// This file implements the deprecated address format, such as DB1.DW20 or MK.W6.

const (
	deprecatedAddressRegexp = `^(?P<` + groupArea + `>[A-Z]+)(?P<` + groupNumber + `>[0-9]*)\.(?P<` + groupType + `>[A-Z]+)(?P<` +
		groupStart + `>[0-9]+)(?:\.(?P<` + groupExtra + `>.*))?$`
)

var (
	deprecatedRegexAddr = regexp.MustCompile(deprecatedAddressRegexp)
	deprecatedAreaCodes = map[deprecatedAreaToken]int{
		deprecatedAreaProcessInput:  areaCodeProcessInput,
		deprecatedAreaProcessOutput: areaCodeProcessOutput,
		deprecatedAreaMerker:        areaCodeMerker,
		deprecatedAreaDataBlock:     areaCodeDataBlock,
		deprecatedAreaCounter:       areaCodeCounter,
		deprecatedAreaTimer:         areaCodeTimer,
	}
	deprecatedTypeCodes = map[deprecatedTypeToken]int{
		deprecatedTypeBit:      typeCodeBit,
		deprecatedTypeByte:     typeCodeByte,
		deprecatedTypeChar:     typeCodeChar,
		deprecatedTypeString:   typeCodeChar,
		deprecatedTypeWord:     typeCodeWord,
		deprecatedTypeInt:      typeCodeInt,
		deprecatedTypeDWord:    typeCodeDWord,
		deprecatedTypeDInt:     typeCodeDInt,
		deprecatedTypeReal:     typeCodeReal,
		deprecatedTypeDateTime: typeCodeDateTime,
	}
)

// deprecatedAddressNotice returns the notice for an address in the old
// format, with the unified address to use instead, or "" for any other address.
func deprecatedAddressNotice(address string) string {
	if isUnifiedAddress(address) || !deprecatedRegexAddr.MatchString(address) {
		return ""
	}
	groups := deprecatedGroups(address)
	area := deprecatedAreaToken(groups[groupArea])

	notice := fmt.Sprintf("address %q uses the old format", address)
	if suggestion, ok := unifiedAddressOfDeprecated(address); ok {
		notice += fmt.Sprintf(": use %q instead", suggestion)
		// Without correct_counter_timer_reads, T.W3 reads timer 24, so the
		// unified address reads another timer than the old one does.
		if start, err := strconv.Atoi(groups[groupStart]); err == nil && area == deprecatedAreaTimer && start != 0 {
			notice += fmt.Sprintf(". Unless compatibility.correct_counter_timer_reads is true, %q reads timer %d, so %q reads a different timer", address, start*8, suggestion)
		}
	}
	if area != deprecatedAreaDataBlock && groups[groupNumber] != "" {
		notice += ". The block number is ignored for " + string(area)
	}
	if deprecatedTypeToken(groups[groupType]) == deprecatedTypeDateTime {
		notice += ". The unified address sends text instead of Unix nanoseconds"
	}

	return notice
}

// deprecatedGroups returns the named groups of an address in the old format.
func deprecatedGroups(address string) map[string]string {
	groups := make(map[string]string)
	for i, name := range deprecatedRegexAddr.SubexpNames()[1:] {
		groups[name] = deprecatedRegexAddr.FindStringSubmatch(address)[1:][i]
	}
	return groups
}

// unifiedAddressOfDeprecated returns the unified address that reads what an
// address in the old format reads. A suggestion the unified parser refuses,
// such as String[300], is left out.
func unifiedAddressOfDeprecated(address string) (string, bool) {
	if !deprecatedRegexAddr.MatchString(address) {
		return "", false
	}
	groups := deprecatedGroups(address)
	suggestion, ok := unifiedAddressOf(deprecatedAreaToken(groups[groupArea]), groups[groupNumber], deprecatedTypeToken(groups[groupType]), groups[groupStart], groups[groupExtra])
	if !ok {
		return "", false
	}
	if _, err := parseAddress(suggestion); err != nil {
		return "", false
	}
	return suggestion, true
}

// siemensForms are the size letter and type= of each deprecated type token.
var siemensForms = map[deprecatedTypeToken]struct {
	letter sizeLetter
	option string
}{
	deprecatedTypeBit:      {sizeBit, ""},
	deprecatedTypeByte:     {sizeByte, ""},
	deprecatedTypeChar:     {sizeByte, ":type=Char"},
	deprecatedTypeWord:     {sizeWord, ""},
	deprecatedTypeInt:      {sizeWord, ":type=Int"},
	deprecatedTypeDWord:    {sizeDouble, ""},
	deprecatedTypeDInt:     {sizeDouble, ":type=DInt"},
	deprecatedTypeReal:     {sizeDouble, ":type=Real"},
	deprecatedTypeDateTime: {sizeByte, ":type=DT"},
	deprecatedTypeString:   {sizeByte, ":type=String[%s]"},
}

// siemensAreas are the Siemens names of the old areas outside a data block.
var siemensAreas = map[deprecatedAreaToken]areaToken{
	deprecatedAreaProcessInput:  areaInput,
	deprecatedAreaProcessOutput: areaOutput,
	deprecatedAreaMerker:        areaMerker,
}

// unifiedAddressOf returns the unified address of the parts of an old address. A
// counter or timer has one only as a Word.
func unifiedAddressOf(area deprecatedAreaToken, number string, token deprecatedTypeToken, start string, extra string) (string, bool) {
	if area == deprecatedAreaCounter || area == deprecatedAreaTimer {
		return string(area) + start, token == deprecatedTypeWord
	}
	form, known := siemensForms[token]
	if !known {
		return "", false
	}

	option := form.option
	if token == deprecatedTypeString {
		option = fmt.Sprintf(option, extra)
	}
	bit := ""
	if token == deprecatedTypeBit {
		bit = "." + extra
	}

	if area == deprecatedAreaDataBlock {
		return fmt.Sprintf("DB%s.DB%s%s%s%s", number, form.letter, start, bit, option), true
	}
	letter := string(form.letter)
	if token == deprecatedTypeBit {
		letter = "" // M0.1, not MX0.1
	}
	siemens, known := siemensAreas[area]

	return fmt.Sprintf("%s%s%s%s%s", siemens, letter, start, bit, option), known
}

// parseDeprecatedAddress parses an address in the deprecated format into the
// item to request and its type token.
func parseDeprecatedAddress(address string) (dataItem, deprecatedTypeToken, error) {
	// Parse the address into the different parts
	if !deprecatedRegexAddr.MatchString(address) {
		return dataItem{}, "", fmt.Errorf("invalid address %q", address)
	}
	names := deprecatedRegexAddr.SubexpNames()[1:]
	parts := deprecatedRegexAddr.FindStringSubmatch(address)[1:]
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
	token := deprecatedTypeToken(groups[groupType])

	// Lookup the item values from names and check the params
	area := deprecatedAreaToken(groups[groupArea])
	areaCode, found := deprecatedAreaCodes[area]
	if !found {
		return dataItem{}, "", errors.New("invalid area")
	}
	typeCode, found := deprecatedTypeCodes[token]
	if !found {
		return dataItem{}, "", errors.New("unknown data type")
	}
	// Only DB uses block numbers; PE, PA, MK, C, T have a single memory region.
	var (
		dbNumber int
		err      error
	)
	switch area {
	case deprecatedAreaDataBlock:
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
	case deprecatedTypeString:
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
	case deprecatedTypeBit:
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
	case deprecatedTypeBit, deprecatedTypeByte, deprecatedTypeChar: // 8-bit types
		buflen = 1
	case deprecatedTypeWord, deprecatedTypeInt: // 16-bit types
		buflen = 2
	case deprecatedTypeDWord, deprecatedTypeDInt, deprecatedTypeReal: // 32-bit types
		buflen = 4
	case deprecatedTypeDateTime: // 8-byte
		buflen = 8
	case deprecatedTypeString:
		// A String holds at most 254 characters; a larger length would only
		// size a huge buffer, or overflow it.
		if extra > dataTypes["string"].maxLength {
			return dataItem{}, "", fmt.Errorf("a string holds at most %d characters, not %d", dataTypes["string"].maxLength, extra)
		}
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

// useCounterTimerTransport gives every counter and timer in the old format
// read as a Word or an Int the counter or timer transport, so it reads the
// counter or timer its address names. With the Word or Int transport, gos7
// multiplies the start by 8: C.W5 reads counter 40. The input calls it only
// with the compatibility flag correct_counter_timer_reads (ENG-9022). A
// unified timer address such as T3 has the timer transport already.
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
		if r.item.TypeCode == typeCodeCounter || r.item.TypeCode == typeCodeTimer {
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

// counterTimerTransport returns the counter or timer transport for an item in
// the old format that reads a counter or a timer as a Word or an Int.
func counterTimerTransport(r readItem) (int, bool) {
	if r.kind != string(deprecatedTypeWord) && r.kind != string(deprecatedTypeInt) {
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
