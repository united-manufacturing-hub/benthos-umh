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

// Value conversion between a script's values and OPC UA variants, in both
// directions, DateTime included.

package opcua_plugin

import (
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"

	"github.com/gopcua/opcua/ua"
)

// A uaType is one OPC UA built-in type a script may declare on an address.
type uaType struct {
	name string
	id   ua.TypeID
	// conv converts a script value to the Go value ua.NewVariant encodes as
	// this type, refusing what does not fit it.
	conv func(value any) (any, error)
}

// uaTypes are the types the binding converts, in TypeID order. The
// nodeMappings of the read-back path accept the same names, but convert with
// their own convertToVariant: a type added here is also accepted in
// nodeMappings, so convertToVariant must support it too.
// TestSupportedDataTypeNames_ArePinned fails until both are updated.
var uaTypes = []uaType{
	{"Boolean", ua.TypeIDBoolean, boolValue},
	{"SByte", ua.TypeIDSByte, signed[int8]},
	{"Byte", ua.TypeIDByte, unsigned[uint8]},
	{"Int16", ua.TypeIDInt16, signed[int16]},
	{"UInt16", ua.TypeIDUint16, unsigned[uint16]},
	{"Int32", ua.TypeIDInt32, signed[int32]},
	{"UInt32", ua.TypeIDUint32, unsigned[uint32]},
	{"Int64", ua.TypeIDInt64, signed[int64]},
	{"UInt64", ua.TypeIDUint64, unsigned[uint64]},
	{"Float", ua.TypeIDFloat, float32Value},
	{"Double", ua.TypeIDDouble, doubleValue},
	{"String", ua.TypeIDString, stringValue},
	{"DateTime", ua.TypeIDDateTime, dateTimeValue},
}

// lookupType returns the uaType called name.
func lookupType(name string) (uaType, bool) {
	for _, t := range uaTypes {
		if t.name == name {
			return t, true
		}
	}
	return uaType{}, false
}

// isSupportedDataType reports whether name is an OPC UA type a dataType may
// name.
func isSupportedDataType(name string) bool {
	_, ok := lookupType(name)
	return ok
}

// supportedDataTypeNames returns the names a dataType may take, in TypeID
// order.
func supportedDataTypeNames() []string {
	names := make([]string, len(uaTypes))
	for i, t := range uaTypes {
		names[i] = t.name
	}
	return names
}

// unsupportedDataTypeErr refuses a dataType the binding does not convert.
func unsupportedDataTypeErr(name string) error {
	return persistentErr("unsupported dataType %q: supported types are %s",
		name, strings.Join(supportedDataTypeNames(), ", "))
}

// dataTypeName returns the name of the built-in type with the data type
// NodeID, or "" for one the binding does not convert. The built-in types live
// in namespace 0 with a numeric id; a server's own type in another namespace
// may reuse the number, such as ns=2;i=7, and is not the built-in one.
func dataTypeName(nodeID *ua.NodeID) string {
	if nodeID == nil || nodeID.Namespace() != 0 {
		return ""
	}
	switch nodeID.Type() {
	case ua.NodeIDTypeTwoByte, ua.NodeIDTypeFourByte, ua.NodeIDTypeNumeric:
	default:
		return ""
	}
	id := nodeID.IntID()
	for _, t := range uaTypes {
		if uint32(t.id) == id {
			return t.name
		}
	}
	return ""
}

// convertValue converts one value an engine handed over into the declared
// OPC UA type. Only the Go types a script value exports as convert: bool,
// int64, float64 and string. Anything else is persistent, and nothing is
// sent.
func convertValue(dataType string, value any) (*ua.Variant, error) {
	t, ok := lookupType(dataType)
	if !ok {
		return nil, unsupportedDataTypeErr(dataType)
	}
	v, err := t.conv(value)
	if err != nil {
		return nil, err
	}
	variant, err := ua.NewVariant(v)
	if err != nil {
		// The same value would fail to encode again.
		return nil, persistentErr("%w", err)
	}
	return variant, nil
}

// typeErr refuses a value whose Go type the target type does not take; want
// names what it takes, such as "an integer".
func typeErr(value any, want string) error {
	return persistentErr("value %s of type %T is not %s", clipped(value), value, want)
}

// outOfRangeErr refuses a value the target type cannot hold.
func outOfRangeErr(value any) error {
	return persistentErr("value %s is out of range", clipped(value))
}

func boolValue(value any) (any, error) {
	v, ok := value.(bool)
	if !ok {
		return nil, typeErr(value, "a bool")
	}
	return v, nil
}

func stringValue(value any) (any, error) {
	v, ok := value.(string)
	if !ok {
		return nil, typeErr(value, "a string")
	}
	return v, nil
}

// signed converts a value to the signed integer type T, refusing one outside
// T's range: converting to T and back changes it.
func signed[T int8 | int16 | int32 | int64](value any) (any, error) {
	v, err := int64Value(value)
	if err != nil {
		return nil, err
	}
	if int64(T(v)) != v {
		return nil, outOfRangeErr(value)
	}
	return T(v), nil
}

// unsigned converts a value to the unsigned integer type T, refusing one
// outside T's range.
func unsigned[T uint8 | uint16 | uint32 | uint64](value any) (any, error) {
	v, err := uint64Value(value)
	if err != nil {
		return nil, err
	}
	if uint64(T(v)) != v {
		return nil, outOfRangeErr(value)
	}
	return T(v), nil
}

func float32Value(value any) (any, error) {
	v, err := float64Value(value)
	if err != nil {
		return nil, err
	}
	if v > math.MaxFloat32 || v < -math.MaxFloat32 {
		return nil, outOfRangeErr(value)
	}
	return float32(v), nil
}

func doubleValue(value any) (any, error) {
	return float64Value(value)
}

func dateTimeValue(value any) (any, error) {
	s, ok := value.(string)
	if !ok {
		return nil, typeErr(value, "a string")
	}
	return parseDateTime(s)
}

// maxExactInt is 2^53. From 2^53 on, the gap between neighboring float64
// values is 2 or more, so a float64 of that magnitude can stand for more than
// one integer, and a JavaScript number is a float64.
const maxExactInt = 1 << 53

// refuseAmbiguousInteger refuses a whole float64 that may not be the integer
// the message carried: 2^53 and 2^53+1 both arrive as 2^53, and writing it
// would put a number nobody asked for on the machine. The bound includes 2^53
// itself, because goja exports every integer up to 2^53 as int64; a float64
// of exactly 2^53 only arrives when arithmetic has already rounded. The value
// is printed with %g, because its exact digits are not the ones the message
// carried.
func refuseAmbiguousInteger(v float64) error {
	if v >= maxExactInt || v <= -maxExactInt {
		return persistentErr("value %g cannot be written exactly: a JavaScript number this large has lost its integer digits", v)
	}
	return nil
}

// wholeFloat refuses a float64 that is not one exact integer.
func wholeFloat(v float64) error {
	if v != math.Trunc(v) {
		return persistentErr("value %s is not an integer", clipped(v))
	}
	return refuseAmbiguousInteger(v)
}

// refuseAmbiguousInt is refuseAmbiguousInteger for an int64. goja keeps a
// number as an int64 only up to 2^53 and turns a whole float64 back into
// one, so an int64 of 2^53 is what a script holds after 2^53+1 was rounded
// to it, and is as ambiguous as the float64. A BigInt is exact: it reaches
// the binding as a *big.Int, which the integer and floating types take as
// they are (int64Value, uint64Value, float64Value).
func refuseAmbiguousInt(v int64) error {
	if v >= maxExactInt || v <= -maxExactInt {
		return persistentErr("value %d cannot be written exactly: a JavaScript number this large has lost its integer digits", v)
	}
	return nil
}

// int64Value reads a value as an int64, refusing what is not one. A
// JavaScript number is refused from 2^53 on, wholeFloat and
// refuseAmbiguousInt, because it may already be rounded; a BigInt is exact,
// so a *big.Int is taken as it is and must merely fit the type. wholeFloat
// refuses a float64 from 2^53 on, so the float-to-int conversion never sees
// one outside the int64 range, which Go leaves implementation-defined (arm64
// saturates, amd64 lands on MinInt64).
func int64Value(value any) (int64, error) {
	switch v := value.(type) {
	case int64:
		if err := refuseAmbiguousInt(v); err != nil {
			return 0, err
		}
		return v, nil
	case float64:
		if err := wholeFloat(v); err != nil {
			return 0, err
		}
		return int64(v), nil
	case *big.Int:
		// A BigInt is what the script wrote for a value beyond a number's
		// exact range, so it crosses as it is, without the number's bound.
		if !v.IsInt64() {
			return 0, outOfRangeErr(value)
		}
		return v.Int64(), nil
	default:
		return 0, typeErr(value, "an integer")
	}
}

// uint64Value reads a value as a uint64, refusing what is not one: a
// negative value, or a JavaScript number from 2^53 on, as int64Value does.
// A *big.Int is exact, so it may reach the range between MaxInt64 and
// MaxUint64 a UInt64 tag holds, which no number reaches exactly.
func uint64Value(value any) (uint64, error) {
	switch v := value.(type) {
	case int64:
		if v < 0 {
			return 0, outOfRangeErr(value)
		}
		if err := refuseAmbiguousInt(v); err != nil {
			return 0, err
		}
		return uint64(v), nil
	case float64:
		if err := wholeFloat(v); err != nil {
			return 0, err
		}
		if v < 0 {
			return 0, outOfRangeErr(value)
		}
		return uint64(v), nil
	case *big.Int:
		if !v.IsUint64() {
			return 0, outOfRangeErr(value)
		}
		return v.Uint64(), nil
	default:
		return 0, typeErr(value, "an integer")
	}
}

// float64Value reads a value as a finite float64. NaN and Infinity come from
// a script's arithmetic, such as a division by a missing field. No machine
// setpoint means them, so they are refused rather than written. A *big.Int
// converts through big.Float, with no range refusal: a floating-point type
// rounds anyway, and a value too large to convert lands on an infinity,
// which the finite check refuses.
func float64Value(value any) (float64, error) {
	var f float64
	switch v := value.(type) {
	case int64:
		return float64(v), nil
	case float64:
		f = v
	case *big.Int:
		f, _ = new(big.Float).SetInt(v).Float64()
	default:
		return 0, typeErr(value, "a number")
	}
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, persistentErr("value %v is not a finite number", f)
	}
	return f, nil
}

// dateTimeFormats are the formats a DateTime may arrive in, the same ones the
// read-back path accepts.
var dateTimeFormats = []string{
	time.RFC3339,
	time.RFC3339Nano,
	"2006-01-02T15:04:05",
	"2006-01-02 15:04:05",
	"2006-01-02",
}

// The DateTimes a script may write: every one the encoder sends exactly.
// ua.Buffer.WriteTime sends 1601-01-01T00:00:00Z and anything earlier as
// tick 0, the null DateTime, and 9999-12-31T23:59:59Z and anything later as
// the maximum Int64, which means "the latest time"; so each bound is one
// tick inside those.
var (
	minWritableDateTime = time.Date(1601, 1, 1, 0, 0, 0, dateTimeTick, time.UTC)
	maxWritableDateTime = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC).Add(-dateTimeTick)
)

// dateTimeTick is the resolution of an OPC UA DateTime: 100 ns.
const dateTimeTick = 100

// parseDateTime parses a DateTime the script passed as a string. It refuses,
// as persistent, a date outside minWritableDateTime..maxWritableDateTime and
// a time finer than one 100 ns tick, which ua.Buffer.WriteTime truncates:
// either would put a wrong, valid-looking date on the machine. The zero time
// (0001-01-01T00:00:00Z) is kept: the encoder sends it as tick 0, the OPC UA
// minimum DateTime.
func parseDateTime(s string) (time.Time, error) {
	// time.Parse keeps nine fractional digits and drops the rest, so
	// .0000001001 would arrive as a whole tick. The digits it drops are
	// checked here: any of them that is not 0 is finer than a tick.
	if frac := fractionalDigits(s); len(frac) > 9 && strings.Trim(frac[9:], "0") != "" {
		return time.Time{}, persistentErr("value %q is finer than the 100 ns an OPC UA DateTime holds, so it cannot be written exactly", clipped(s))
	}
	for _, format := range dateTimeFormats {
		if t, err := time.Parse(format, s); err == nil {
			if !t.IsZero() && (t.Before(minWritableDateTime) || t.After(maxWritableDateTime)) {
				return time.Time{}, persistentErr("value %q is outside the DateTime range the OPC UA output can send, %s to %s",
					clipped(s), formatTime(minWritableDateTime), formatTime(maxWritableDateTime))
			}
			// A whole second is a whole number of ticks, so the
			// nanoseconds within the second decide the alignment.
			if t.Nanosecond()%dateTimeTick != 0 {
				return time.Time{}, persistentErr("value %q is finer than the 100 ns an OPC UA DateTime holds, so it cannot be written exactly", clipped(s))
			}
			return t, nil
		}
	}
	return time.Time{}, persistentErr("value %q is not a recognized DateTime format", clipped(s))
}

// fractionalDigits returns the digits after the seconds' decimal point in a
// DateTime string, or "" when it has none. The seconds are the two digits
// after the second colon, so a date's own digits never count.
func fractionalDigits(s string) string {
	first := strings.IndexByte(s, ':')
	if first < 0 {
		return ""
	}
	second := strings.IndexByte(s[first+1:], ':')
	if second < 0 {
		return ""
	}
	rest := s[first+1+second+1:]
	if len(rest) < 3 || (rest[2] != '.' && rest[2] != ',') {
		return ""
	}
	end := 3
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	return rest[3:end]
}

// variantForValue converts one method input whose type is not declared to
// the variant its Go type names: bool, int64, float64 or string. A method
// whose declared input type is narrower needs the declared-type conversion in
// Call; this fallback serves the lenient server.
//
// A number gets the same checks as the declared-type conversion: an int64
// from 2^53 on may be a rounded one, and NaN or Infinity is no setpoint, so
// each is refused, as persistent, before anything is sent.
func variantForValue(value any) (*ua.Variant, error) {
	switch v := value.(type) {
	case int64:
		if err := refuseAmbiguousInt(v); err != nil {
			return nil, err
		}
		return ua.NewVariant(v)
	case float64:
		if _, err := float64Value(v); err != nil {
			return nil, err
		}
		// goja exports a whole number from 2^53 on as a float64, so this
		// is where 2^53+1 arrives, already rounded.
		if v == math.Trunc(v) {
			if err := refuseAmbiguousInteger(v); err != nil {
				return nil, err
			}
		}
		return ua.NewVariant(v)
	case bool, string:
		return ua.NewVariant(value)
	default:
		return nil, typeErr(value, "a bool, number or string")
	}
}

// variantToValue maps what the server holds into the Go types a script
// value imports as: bool, int64, float32, float64, string, *big.Int for a
// 64-bit integer type, or a slice of those for an array tag. A value that
// maps to none of them, such as a ByteString, is persistent.
func variantToValue(variant *ua.Variant) (any, error) {
	if variant == nil {
		return nil, nil
	}
	// gopcua decodes a matrix into nested slices, which have no script
	// form. Refused by name, so the error says what the node holds.
	if dims := variant.ArrayDimensions(); len(dims) > 1 {
		return nil, persistentErr("a script cannot read a %d-dimensional array: only one-dimensional arrays are read", len(dims))
	}
	switch v := variant.Value().(type) {
	case int64:
		// A 64-bit integer type is a *big.Int for every value, so the
		// script compares it as v === 5n and a node's JavaScript type
		// does not change with its value (ReadResponse.Value).
		return big.NewInt(v), nil
	case uint64:
		return new(big.Int).SetUint64(v), nil
	case []int64:
		out := make([]*big.Int, len(v))
		for i, e := range v {
			out[i] = big.NewInt(e)
		}
		return out, nil
	case []uint64:
		out := make([]*big.Int, len(v))
		for i, e := range v {
			out[i] = new(big.Int).SetUint64(e)
		}
		return out, nil
	case []uint8:
		// A ByteString. A Byte array decodes to ua.ByteArray, handled below.
		return nil, persistentErr("a script cannot read a ByteString: read it as a String, or as a Byte array if that is what the node holds")
	case ua.ByteArray:
		// gopcua decodes some types into its own defined types (ua.ByteArray,
		// ua.StatusCode, ua.XMLElement), which a type switch matches only by
		// name.
		return widen(v), nil
	case []int8:
		return widen(v), nil
	case []int16:
		return widen(v), nil
	case []int32:
		return widen(v), nil
	case []uint16:
		return widen(v), nil
	case []uint32:
		return widen(v), nil
	case []ua.StatusCode:
		return widen(v), nil
	case []float32:
		// A REAL stays a float32; the engine hands the script the float64
		// with the float32's shortest decimal, so a REAL 0.1 reads as 0.1
		// (ReadResponse.Value).
		for i, e := range v {
			if err := finiteRead(float64(e)); err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
		}
		return v, nil
	case []float64:
		for i, e := range v {
			if err := finiteRead(e); err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
		}
		return v, nil
	case []ua.XMLElement:
		out := make([]string, len(v))
		for i, e := range v {
			out[i] = string(e)
		}
		return out, nil
	case []time.Time:
		out := make([]string, len(v))
		for i, e := range v {
			out[i] = formatTime(e)
		}
		return out, nil
	case []bool, []string:
		return v, nil
	default:
		return scalarToValue(v)
	}
}

// scalarToValue converts the scalars variantToValue does not handle itself,
// and refuses a type it does not know.
func scalarToValue(v any) (any, error) {
	switch v := v.(type) {
	case float64:
		if err := finiteRead(v); err != nil {
			return nil, err
		}
		return v, nil
	case bool, string:
		return v, nil
	case int8:
		return int64(v), nil
	case int16:
		return int64(v), nil
	case int32:
		return int64(v), nil
	case uint8:
		return int64(v), nil
	case uint16:
		return int64(v), nil
	case uint32:
		return int64(v), nil
	case ua.StatusCode:
		return int64(v), nil
	case float32:
		// A REAL is a float32, not a widened float64: the engine gives the
		// script 0.1 for a REAL 0.1, which a widened 0.10000000149011612
		// could no longer be told apart from an LREAL (ReadResponse.Value).
		if err := finiteRead(float64(v)); err != nil {
			return nil, err
		}
		return v, nil
	case ua.XMLElement:
		return string(v), nil
	case time.Time:
		return formatTime(v), nil
	default:
		return nil, persistentErr("a script cannot read a value of type %T", v)
	}
}

// finiteRead refuses a NaN or infinite value the server holds. A script
// that compares it gets an answer that means nothing, NaN !== NaN among
// them, and a write refuses the same values, so a read hands out none.
func finiteRead(f float64) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return persistentErr("value %v is not a finite number, which a script cannot compare", f)
	}
	return nil
}

// formatTime renders a DateTime for a script, or for an error message, as
// RFC 3339 with up to nine fractional digits.
func formatTime(t time.Time) string { return t.Format(time.RFC3339Nano) }

// widen converts a slice of any narrower integer type into int64s.
func widen[S ~[]E, E int8 | int16 | int32 | uint8 | uint16 | uint32 | ua.StatusCode](s S) []int64 {
	out := make([]int64, len(s))
	for i, e := range s {
		out[i] = int64(e)
	}
	return out
}
