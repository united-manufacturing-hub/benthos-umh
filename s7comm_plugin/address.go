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
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// This file implements the unified address: a Siemens address and its options, such as DB5.DBD4:type=Real.

var (
	dataBlockRegexp = regexp.MustCompile(`^DB([0-9]+)\.DB([XBWD])([0-9]+)(?:\.([0-9]+))?$`)
	memoryRegexp    = regexp.MustCompile(`^([MIQ])([BWD]?)([0-9]+)(?:\.([0-9]+))?$`)
	counterRegexp   = regexp.MustCompile(`^([CT])([0-9]+)$`)
	typeRegexp      = regexp.MustCompile(`^([A-Za-z0-9_]+)(?:\[([0-9]+)\])?$`)

	areaCodes = map[areaToken]int{
		areaDataBlock: areaCodeDataBlock,
		areaMerker:    areaCodeMerker,
		areaInput:     areaCodeProcessInput,
		areaOutput:    areaCodeProcessOutput,
		areaTimer:     areaCodeTimer,
	}

	// dataTypes are the types type= names, keyed by lowercase name.
	dataTypes = map[string]dataType{
		"bool":          {name: "Bool", letter: sizeBit, length: 1, decode: decodeBool},
		"byte":          {name: "Byte", letter: sizeByte, length: 1, decode: decodeByte},
		"char":          {name: "Char", letter: sizeByte, length: 1, decode: decodeChar},
		"word":          {name: "Word", letter: sizeWord, length: 2, decode: decodeWord},
		"int":           {name: "Int", letter: sizeWord, length: 2, decode: decodeInt},
		"s5time":        {name: "S5Time", letter: sizeWord, length: 2, decode: decodeS5Time},
		"date":          {name: "Date", letter: sizeWord, length: 2, decode: decodeDate},
		"dword":         {name: "DWord", letter: sizeDouble, length: 4, decode: decodeDWord},
		"dint":          {name: "DInt", letter: sizeDouble, length: 4, decode: decodeDInt},
		"real":          {name: "Real", letter: sizeDouble, length: 4, decode: decodeReal},
		"tod":           {name: "TOD", letter: sizeDouble, length: 4, decode: decodeTimeOfDay},
		"time_of_day":   {name: "TOD", letter: sizeDouble, length: 4, decode: decodeTimeOfDay},
		"lreal":         {name: "LReal", letter: sizeByte, length: 8, decode: decodeLReal},
		"ltod":          {name: "LTOD", letter: sizeByte, length: 8, decode: decodeLongTimeOfDay},
		"ltime_of_day":  {name: "LTOD", letter: sizeByte, length: 8, decode: decodeLongTimeOfDay},
		"dt":            {name: "DT", letter: sizeByte, length: 8, decode: decodeDateAndTime},
		"date_and_time": {name: "DT", letter: sizeByte, length: 8, decode: decodeDateAndTime},
		"ldt":           {name: "LDT", letter: sizeByte, length: 8, decode: decodeLongDateAndTime},
		"dtl":           {name: "DTL", letter: sizeByte, length: 12, decode: decodeDTL},
		"string":        {name: "String", letter: sizeByte, maxLength: 254, decode: decodeString},
		"wstring":       {name: "WString", letter: sizeByte, maxLength: 16382, decode: decodeWString},
	}

	// unsupportedDataTypes maps a type the input does not decode to the
	// type of the same size to read it as.
	unsupportedDataTypes = map[string]string{
		"sint":  "Byte",
		"usint": "Byte",
		"uint":  "Word",
		"wchar": "Word",
		"udint": "DWord",
		"time":  "DInt",
		"lint":  "two DWords",
		"ulint": "two DWords",
		"lword": "two DWords",
		"ltime": "two DWords",
	}
)

// dataType is a type that type= names.
type dataType struct {
	name      string
	letter    sizeLetter
	length    int // in bytes; 0 for a string type, whose length is in the address
	maxLength int
	decode    decoderFunc
}

// bytesFor returns the number of bytes to read, given the characters of a string type.
func (t dataType) bytesFor(characters int) int {
	switch t.name {
	case "String":
		return characters + stringHeaderLength
	case "WString":
		return 2*characters + wideStringHeaderLength
	default:
		return t.length
	}
}

// defaultDataTypes are the types a size letter gives without type=.
var defaultDataTypes = map[sizeLetter]string{
	sizeBit:    "bool",
	sizeByte:   "byte",
	sizeWord:   "word",
	sizeDouble: "dword",
}

// isUnifiedAddress reports whether address is a unified address rather than
// one in the old format. A colon or % counts, so that their errors name this
// format. Case does not count: db5.dbw2 is DB5.DBW2.
func isUnifiedAddress(address string) bool {
	if strings.ContainsAny(address, ":%") {
		return true
	}

	address = strings.ToUpper(address)
	return dataBlockRegexp.MatchString(address) ||
		memoryRegexp.MatchString(address) ||
		counterRegexp.MatchString(address)
}

// unifiedAddress is a parsed unified address.
type unifiedAddress struct {
	item dataItem
	// location is the Siemens address without its options, in capitals.
	location string
	// typ is the type that type= names, or the size letter's default.
	typ dataType
	// typeGiven reports whether the address has type=, which a write
	// requires and a read does not.
	typeGiven bool
	// characters is the length of a String or WString, 0 for other types.
	characters int
}

// parseAddress parses a unified address. Case does not count in the location,
// the option name or the type name.
func parseAddress(address string) (unifiedAddress, error) {
	if strings.Contains(address, "%") {
		return unifiedAddress{}, errors.New("remove the %: TIA Portal shows it, the address does not take it (DB5.DBW2, not %DB5.DBW2)")
	}

	location, rawOptions, hasOptions := strings.Cut(address, ":")
	if hasOptions && rawOptions == "" {
		return unifiedAddress{}, errors.New("nothing after the colon: remove it, or add an option such as type=Int")
	}
	options, err := parseOptions(rawOptions)
	if err != nil {
		return unifiedAddress{}, err
	}
	location = strings.ToUpper(location)
	rawType, typeGiven := options[optionType]

	if match := counterRegexp.FindStringSubmatch(location); match != nil {
		// A PLC likely sends a counter BCD-coded (Sharp7 decodes it so), which
		// is not verified on a PLC with counters, so a unified address leaves
		// counters out for now. ENG-9166 verifies the coding and adds them:
		// https://linear.app/united-manufacturing-hub/issue/ENG-9166
		if areaToken(match[1]) == areaCounter {
			return unifiedAddress{}, fmt.Errorf("counters are not read with a unified address yet: use the old format C.W%s with compatibility.correct_counter_timer_reads: true, which sends the counter's raw word", match[2])
		}
		item, typ, timerErr := timerItem(match[2], rawType)
		if timerErr != nil {
			return unifiedAddress{}, timerErr
		}
		return unifiedAddress{item: item, location: location, typ: typ, typeGiven: typeGiven}, nil
	}

	var (
		area              areaToken
		dbNumber          int
		letter            sizeLetter
		rawOffset, rawBit string
	)
	switch match := dataBlockRegexp.FindStringSubmatch(location); {
	case match != nil:
		area, letter, rawOffset, rawBit = areaDataBlock, sizeLetter(match[2]), match[3], match[4]
		dbNumber, err = strconv.Atoi(match[1])
		if err != nil {
			return unifiedAddress{}, fmt.Errorf("invalid DB number: %w", err)
		}
	default:
		memory := memoryRegexp.FindStringSubmatch(location)
		if memory == nil {
			return unifiedAddress{}, notSiemensAddressError(location)
		}
		area, letter, rawOffset, rawBit = areaToken(memory[1]), sizeLetter(memory[2]), memory[3], memory[4]
		if letter == "" {
			letter = sizeBit
		}
	}

	offset, err := strconv.Atoi(rawOffset)
	if err != nil {
		return unifiedAddress{}, fmt.Errorf("invalid offset: %w", err)
	}

	typ, characters, err := resolveDataType(rawType, letter, area)
	if err != nil {
		return unifiedAddress{}, err
	}

	parsed := unifiedAddress{
		item: dataItem{
			AreaCode:   areaCodes[area],
			DBNumber:   dbNumber,
			ByteOffset: offset,
		},
		location:   location,
		typ:        typ,
		typeGiven:  typeGiven,
		characters: characters,
	}
	if letter == sizeBit {
		bit, err := parseBit(rawBit)
		if err != nil {
			return unifiedAddress{}, err
		}
		parsed.item.TypeCode, parsed.item.Bit, parsed.item.Amount, parsed.item.Data = typeCodeBit, bit, 1, make([]byte, 1)

		return parsed, nil
	}
	if rawBit != "" {
		return unifiedAddress{}, fmt.Errorf("only a bit address takes a bit number, such as %s", bitAddressExample(area))
	}

	// Read as bytes: the S7-1200 refuses some transport sizes, such as DT's.
	length := typ.bytesFor(characters)
	parsed.item.TypeCode, parsed.item.Amount, parsed.item.Data = typeCodeByte, length, make([]byte, length)

	return parsed, nil
}

// notSiemensAddressError is the error for a location that is no Siemens
// address. An address in the old format cannot take options, so its error
// names the unified address to use.
func notSiemensAddressError(location string) error {
	if deprecatedRegexAddr.MatchString(location) {
		if suggestion, ok := unifiedAddressOfDeprecated(location); ok {
			return fmt.Errorf("%q is an address in the old format and cannot take options; its unified address is %q", location, suggestion)
		}
		return fmt.Errorf("%q is an address in the old format and cannot take options", location)
	}
	return fmt.Errorf("%q is not a Siemens address, such as DB5.DBW2 or MW12, so it cannot take options such as type=", location)
}

// bitAddressExample is a bit address in area, such as DB5.DBX0.1 or M12.5.
func bitAddressExample(area areaToken) string {
	if area == areaDataBlock {
		return "DB5.DBX0.1"
	}
	return string(area) + "12.5"
}

// resolveDataType returns the type that rawType names, or the default of
// letter, and the characters of a string type.
func resolveDataType(rawType string, letter sizeLetter, area areaToken) (dataType, int, error) {
	if rawType == "" {
		return dataTypes[defaultDataTypes[letter]], 0, nil
	}

	match := typeRegexp.FindStringSubmatch(rawType)
	if match == nil {
		return dataType{}, 0, fmt.Errorf("invalid type %q", rawType)
	}
	name := strings.ToLower(match[1])
	typ, known := dataTypes[name]
	if !known {
		if instead, unsupported := unsupportedDataTypes[name]; unsupported {
			return dataType{}, 0, fmt.Errorf("type %s is not supported, use %s, the type of the same size", match[1], instead)
		}
		return dataType{}, 0, fmt.Errorf("unknown type %q", rawType)
	}

	var characters int
	switch {
	case typ.maxLength > 0 && match[2] == "":
		return dataType{}, 0, fmt.Errorf("type %s needs a length, such as %s[20]", typ.name, typ.name)
	case typ.maxLength > 0:
		var err error
		characters, err = strconv.Atoi(match[2])
		if err != nil || characters < 1 || characters > typ.maxLength {
			return dataType{}, 0, fmt.Errorf("the length of %s must be 1 to %d", typ.name, typ.maxLength)
		}
	case match[2] != "":
		return dataType{}, 0, fmt.Errorf("type %s takes no length", typ.name)
	}

	if letter != typ.letter {
		return dataType{}, 0, fmt.Errorf("%s does not fit size letter %s: %s", typ.name, letter, typ.letterHint(area))
	}

	return typ, characters, nil
}

// letterHint says which size letter a type is addressed with.
func (t dataType) letterHint(area areaToken) string {
	sizePrefix := string(area)
	switch t.letter {
	case sizeBit:
		if area == areaDataBlock {
			return fmt.Sprintf("%s is a bit, use DBX with a bit number", t.name)
		}
		return fmt.Sprintf("%s is a bit, use %s with a bit number, such as %s0.1", t.name, area, area)
	case sizeByte:
		if t.length == 1 {
			return fmt.Sprintf("%s is 1 byte, use %sB", t.name, sizePrefix)
		}
		return fmt.Sprintf("%s is longer than 4 bytes, use %sB with its start byte", t.name, sizePrefix)
	case sizeWord:
		return fmt.Sprintf("%s is 2 bytes, use %sW", t.name, sizePrefix)
	default:
		return fmt.Sprintf("%s is 4 bytes, use %sD", t.name, sizePrefix)
	}
}

// parseOptions parses the key=value options after the first colon.
// An unknown key is an error, so that a typo is not dropped.
func parseOptions(raw string) (map[string]string, error) {
	options := map[string]string{}
	if raw == "" {
		return options, nil
	}

	for _, option := range strings.Split(raw, ":") {
		key, value, hasValue := strings.Cut(option, "=")
		// Option names ignore case like type names do, so Type=Real works.
		if !strings.EqualFold(key, optionType) {
			return nil, fmt.Errorf("unknown option %q, the only option is type", key)
		}
		key = optionType
		if !hasValue || value == "" {
			return nil, fmt.Errorf("option %q needs a value, such as type=Int", key)
		}
		if _, given := options[key]; given {
			return nil, fmt.Errorf("option %q is given twice", key)
		}
		options[key] = value
	}

	return options, nil
}

// parseBit parses the bit number of a bit address.
func parseBit(raw string) (int, error) {
	if raw == "" {
		return 0, errors.New("a bit address needs a bit number, such as DB5.DBX0.1 or M10.1")
	}
	bit, err := strconv.Atoi(raw)
	if err != nil || bit > 7 {
		return 0, fmt.Errorf("invalid bit number %q, use bit 0 to 7", raw)
	}

	return bit, nil
}

// timerItem returns the item of a timer, decoded as a Word or as S5Time. It
// needs the timer transport: gos7 multiplies any other start by 8.
//
// See https://github.com/robinson/gos7/blob/df9d9b03d23d/multi.go#L164
func timerItem(rawNumber string, rawType string) (dataItem, dataType, error) {
	typ := dataTypes["word"]
	switch {
	case rawType == "", strings.EqualFold(rawType, "Word"):
	case strings.EqualFold(rawType, "S5Time"):
		typ = dataTypes["s5time"]
	default:
		return dataItem{}, dataType{}, errors.New("a timer is read as a Word or with type=S5Time")
	}
	number, err := strconv.Atoi(rawNumber)
	if err != nil {
		return dataItem{}, dataType{}, fmt.Errorf("invalid offset: %w", err)
	}

	item := dataItem{
		AreaCode:   areaCodeTimer,
		TypeCode:   typeCodeTimer,
		ByteOffset: number,
		Amount:     1,
		Data:       make([]byte, 2),
	}

	return item, typ, nil
}
