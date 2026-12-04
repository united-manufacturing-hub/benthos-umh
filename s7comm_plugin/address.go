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

// readItem is one address to read: the string the user wrote, the item it
// parses to and the decoder of its type.
type readItem struct {
	address string
	decode  decoderFunc
	item    Item
}

// decoderFunc turns the bytes read for an address into a value.
type decoderFunc func([]byte) any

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

// parseAddresses parses the addresses of the config in order. The error names
// the first address it refuses.
func parseAddresses(addresses []string) ([]readItem, error) {
	parsedAddresses := make([]readItem, 0, len(addresses))

	for _, address := range addresses {
		item, decode, err := parseAddress(address)
		if err != nil {
			return nil, fmt.Errorf("address %q: %w", address, err)
		}

		parsedAddresses = append(parsedAddresses, readItem{
			address: address,
			decode:  decode,
			item:    *item,
		})
	}

	// check for duplicates
	for i, a := range parsedAddresses {
		for j, b := range parsedAddresses {
			if i == j {
				continue
			}
			if a.item.sameRead(b.item) {
				return nil, fmt.Errorf("duplicate address %v", a)
			}
		}
	}

	return parsedAddresses, nil
}

// parseAddress parses one address into the item to request and the decoder of
// its type.
func parseAddress(address string) (*Item, decoderFunc, error) {
	// Parse the address into the different parts
	if !regexAddr.MatchString(address) {
		return nil, nil, fmt.Errorf("invalid address %q", address)
	}
	names := regexAddr.SubexpNames()[1:]
	parts := regexAddr.FindStringSubmatch(address)[1:]
	if len(names) != len(parts) {
		return nil, nil, fmt.Errorf("names %v do not match parts %v", names, parts)
	}
	groups := make(map[string]string, len(names))
	for i, n := range names {
		groups[n] = parts[i]
	}

	// Check that we do have the required entries in the address
	if _, found := groups[groupArea]; !found {
		return nil, nil, errors.New("area is missing from address")
	}

	if _, found := groups[groupType]; !found {
		return nil, nil, errors.New("type is missing from address")
	}
	if _, found := groups[groupStart]; !found {
		return nil, nil, errors.New("start address is missing from address")
	}
	token := typeToken(groups[groupType])

	// Lookup the item values from names and check the params
	areaCode, found := areaCodes[areaToken(groups[groupArea])]
	if !found {
		return nil, nil, errors.New("invalid area")
	}
	wordlen, found := typeCodes[token]
	if !found {
		return nil, nil, errors.New("unknown data type")
	}
	// Only DB uses block numbers; PE, PA, MK, C, T have a single memory region.
	areaName := areaToken(groups[groupArea])
	var (
		areaidx int
		err     error
	)
	switch areaName {
	case areaDataBlock:
		if groups[groupNumber] == "" {
			return nil, nil, errors.New("DB requires a block number (e.g., DB1.DW20)")
		}
		areaidx, err = strconv.Atoi(groups[groupNumber])
		if err != nil {
			return nil, nil, fmt.Errorf("invalid DB number: %w", err)
		}
	default:
	}
	start, err := strconv.Atoi(groups[groupStart])
	if err != nil {
		return nil, nil, fmt.Errorf("invalid start address: %w", err)
	}

	// Check the amount parameter if any
	var extra, bit int
	switch token {
	case typeString:
		// We require an extra parameter
		x := groups[groupExtra]
		if x == "" {
			return nil, nil, errors.New("extra parameter required")
		}

		extra, err = strconv.Atoi(x)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid extra parameter: %w", err)
		}
		if extra < 1 {
			return nil, nil, fmt.Errorf("invalid extra parameter %d", extra)
		}
	case typeBit:
		// We require an extra parameter
		x := groups[groupExtra]
		if x == "" {
			return nil, nil, errors.New("extra parameter required")
		}

		bit, err = strconv.Atoi(x)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid extra parameter: %w", err)
		}
		if bit < 0 || bit > 7 {
			// Ensure bit address is valid
			return nil, nil, fmt.Errorf("invalid extra parameter: bit address %d out of range", bit)
		}
	default:
		if groups[groupExtra] != "" {
			return nil, nil, errors.New("extra parameter specified but not used")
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
		// The first byte of a string is its declared length and the second its
		// actual length, so the request asks for two bytes more than the text.
		buflen = extra + 2
		amount = buflen
	default:
		return nil, nil, errors.New("invalid data type")
	}

	// Setup the data item
	item := &Item{
		AreaCode:   areaCode,
		TypeCode:   wordlen,
		Bit:        bit,
		DBNumber:   areaidx,
		ByteOffset: start,
		Amount:     amount,
		Data:       make([]byte, buflen),
	}

	// Determine the type decode function
	f := decoderFor(token)
	return item, f, nil
}

// sameRead reports whether two items read the same bytes: the same area, block,
// offset, bit, word length, amount and buffer size.
func (i Item) sameRead(other Item) bool {
	return i.AreaCode == other.AreaCode &&
		i.TypeCode == other.TypeCode &&
		i.DBNumber == other.DBNumber &&
		i.ByteOffset == other.ByteOffset &&
		i.Bit == other.Bit &&
		i.Amount == other.Amount &&
		len(i.Data) == len(other.Data)
}
