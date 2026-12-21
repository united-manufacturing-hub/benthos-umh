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

// A token is a part of an address as the user types it, as DB and DBD in
// DB1.DBD20. A code is the number the S7 protocol uses for it in a request.
// Tokens are named once here. Code that branches on a type or an area uses
// these constants and not string literals, so that a renamed or added token is
// a compile error or an exhaustive-switch finding, and not a case that silently
// never matches.

// deprecatedTypeToken is the type token of the deprecated format, such as DW.
type deprecatedTypeToken string

const (
	deprecatedTypeBit      deprecatedTypeToken = "X"
	deprecatedTypeByte     deprecatedTypeToken = "B"
	deprecatedTypeChar     deprecatedTypeToken = "C"
	deprecatedTypeString   deprecatedTypeToken = "S"
	deprecatedTypeWord     deprecatedTypeToken = "W"
	deprecatedTypeInt      deprecatedTypeToken = "I"
	deprecatedTypeDWord    deprecatedTypeToken = "DW"
	deprecatedTypeDInt     deprecatedTypeToken = "DI"
	deprecatedTypeReal     deprecatedTypeToken = "R"
	deprecatedTypeDateTime deprecatedTypeToken = "DT"
)

// deprecatedAreaToken is the area token of the deprecated format, such as MK.
type deprecatedAreaToken string

const (
	deprecatedAreaProcessInput  deprecatedAreaToken = "PE"
	deprecatedAreaProcessOutput deprecatedAreaToken = "PA"
	deprecatedAreaMerker        deprecatedAreaToken = "MK"
	deprecatedAreaDataBlock     deprecatedAreaToken = "DB"
	deprecatedAreaCounter       deprecatedAreaToken = "C"
	deprecatedAreaTimer         deprecatedAreaToken = "T"
)

// areaToken is the area of an address, as TIA Portal names it.
type areaToken string

const (
	areaDataBlock areaToken = "DB"
	areaMerker    areaToken = "M"
	areaInput     areaToken = "I"
	areaOutput    areaToken = "Q"
	areaCounter   areaToken = "C"
	areaTimer     areaToken = "T"
)

// sizeLetter is the size letter of a Siemens address, as W in MW12.
type sizeLetter string

const (
	sizeBit    sizeLetter = "X"
	sizeByte   sizeLetter = "B"
	sizeWord   sizeLetter = "W"
	sizeDouble sizeLetter = "D"
)

// optionType is the option of a Siemens address that names its type.
const optionType = "type"

// wideStringHeaderLength is the declared and actual length in front of an S7 WSTRING.
const wideStringHeaderLength = 4

// The names of the parts of an address in deprecatedAddressRegexp.
const (
	groupArea   = "area"
	groupNumber = "no"
	groupType   = "type"
	groupStart  = "start"
	groupExtra  = "extra"
)

// The area codes of the S7 protocol, as they go into a request.
const (
	areaCodeProcessInput  = 0x81
	areaCodeProcessOutput = 0x82
	areaCodeMerker        = 0x83
	areaCodeDataBlock     = 0x84
	areaCodeCounter       = 0x1C
	areaCodeTimer         = 0x1D
)

// stringHeaderLength is the two bytes in front of the text of an S7 string:
// its declared length, then its actual length.
const stringHeaderLength = 2

// The type codes of the S7 protocol, as they go into a request. A string is
// read as a run of characters.
const (
	typeCodeBit      = 0x01
	typeCodeByte     = 0x02
	typeCodeChar     = 0x03
	typeCodeWord     = 0x04
	typeCodeInt      = 0x05
	typeCodeDWord    = 0x06
	typeCodeDInt     = 0x07
	typeCodeReal     = 0x08
	typeCodeCounter  = 0x1C
	typeCodeTimer    = 0x1D
	typeCodeDateTime = 0x0F // see https://support.industry.siemens.com/cs/document/36479/date_and_time-format-for-s7-?dti=0&lc=en-DE
)
