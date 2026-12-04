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

package unconnected

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"

	"github.com/danomagnum/gologix"
)

// Read reads tag into data, which takes the shapes gologix's Client.Read
// takes: a pointer to a scalar or a string, a *any for a struct's bytes, or
// a slice for an array. A []bool holds a multiple of 32 elements. A value
// too large for one reply is an error, not a partial value.
func (c *Client) Read(tag string, data any) error {
	switch data := data.(type) {
	case *bool:
		return readInto(c, tag, data)
	case *byte:
		return readInto(c, tag, data)
	case *int8: // *uint8 matches *byte above: Go spells uint8 and byte the same type, not int8
		return readInto(c, tag, data)
	case *int16:
		return readInto(c, tag, data)
	case *uint16:
		return readInto(c, tag, data)
	case *int32:
		return readInto(c, tag, data)
	case *uint32:
		return readInto(c, tag, data)
	case *int64:
		return readInto(c, tag, data)
	case *uint64:
		return readInto(c, tag, data)
	case *float32:
		return readInto(c, tag, data)
	case *float64:
		return readInto(c, tag, data)
	case *string:
		return readInto(c, tag, data)
	case *any:
		// a struct: the reply's bytes, its two-byte structure header
		// consumed, as gologix's Read hands a *any the struct's bytes
		values, err := c.readTag(tag, gologix.CIPTypeStruct, 1)
		if err != nil {
			return err
		}
		*data = values[0]
		return nil
	case []bool:
		if len(data)%32 != 0 {
			return fmt.Errorf("reading tag %q: a BOOL array is read in whole 32-bit words, so its length must be a multiple of 32, not %d", tag, len(data))
		}
		// the request reads one word per 32 elements
		words := len(data) / 32
		if words > math.MaxUint16 {
			return fmt.Errorf("reading tag %q: %d BOOL elements are %d words, and a Read Tag asks for at most %d; lower the tag's length setting", tag, len(data), words, math.MaxUint16)
		}
		values, err := c.readTag(tag, gologix.CIPTypeUDINT, uint16(words))
		if err != nil {
			return err
		}
		if len(values) != words {
			return fmt.Errorf("reading tag %q: the reply carries %d words, not the %d requested", tag, len(values), words)
		}
		for w, value := range values {
			word, ok := value.(uint32)
			if !ok {
				return fmt.Errorf("reading tag %q: the tag holds %T values, not the 32-bit words a BOOL array is read in; check the tag's type setting", tag, value)
			}
			for i := range 32 {
				data[w*32+i] = word&(1<<i) != 0
			}
		}
		return nil
	case []byte: // and []uint8, which Go spells the same type
		return readSlice(c, tag, data)
	case []int8:
		return readSlice(c, tag, data)
	case []int16:
		return readSlice(c, tag, data)
	case []uint16:
		return readSlice(c, tag, data)
	case []int32:
		return readSlice(c, tag, data)
	case []uint32:
		return readSlice(c, tag, data)
	case []int64:
		return readSlice(c, tag, data)
	case []uint64:
		return readSlice(c, tag, data)
	case []float32:
		return readSlice(c, tag, data)
	case []float64:
		return readSlice(c, tag, data)
	case []string:
		return readSlice(c, tag, data)
	default:
		return fmt.Errorf("reading tag %q: unsupported destination type %T", tag, data)
	}
}

// GetAttrSingle reads one attribute and returns its bytes as a CIPItem,
// read from the start.
func (c *Client) GetAttrSingle(class gologix.CIPClass, instance gologix.CIPInstance, attr gologix.CIPAttribute) (*gologix.CIPItem, error) {
	path := slices.Concat(class.Bytes(), instance.Bytes(), attr.Bytes())
	embedded := append([]byte{byte(gologix.CIPService_GetAttributeSingle), byte(len(path) / 2)}, path...)

	item, err := roundTrip(c, embedded, func(reply cipReply) (*gologix.CIPItem, error) {
		if reply.general != 0 {
			return nil, newStatusError(reply, false)
		}

		// a Get Attribute Single reply carries the attribute with no type
		// word: its type is the one the object defines
		return &gologix.CIPItem{Data: reply.data}, nil
	})
	if err != nil {
		return nil, fmt.Errorf("getting attribute %v.%v.%v: %w", class, instance, attr, err)
	}

	return item, nil
}

// readTag sends a Read Tag for elements of tag, requested as CIP type ct,
// and returns the reply's values. A reply with a general status comes back
// as a *statusError.
func (c *Client) readTag(tag string, ct gologix.CIPType, elements uint16) ([]any, error) {
	path, err := parseTagPath(tag)
	if err != nil {
		return nil, fmt.Errorf("reading tag %q: %w", tag, err)
	}

	request := append([]byte{byte(gologix.CIPService_Read), byte(len(path.path) / 2)}, path.path...)
	request = binary.LittleEndian.AppendUint16(request, elements)

	values, err := roundTrip(c, request, func(reply cipReply) ([]any, error) {
		if reply.general != 0 {
			return nil, newStatusError(reply, true)
		}

		return decodeReadTag(reply.data, ct, path, elements)
	})
	if err != nil {
		return nil, fmt.Errorf("reading tag %q: %w", tag, err)
	}

	return values, nil
}

// decodeReadTag decodes the data of a successful Read Tag reply: the type
// word, then the value. Its errors are about the reply's body, not its
// frame, and keep the session.
func decodeReadTag(data []byte, ct gologix.CIPType, path tagPath, elements uint16) ([]any, error) {
	if len(data) < 2 {
		return nil, misfit(fmt.Errorf("the reply of %d bytes carries no type word", len(data)))
	}

	// the type word: the type code, then a byte gologix reads as a pad
	typ := gologix.CIPType(data[0])
	data = data[2:]

	switch {
	case ct == gologix.CIPTypeSTRING:
		// a Logix STRING is a structure, which carries a two-byte
		// structure handle behind the type word
		if typ != gologix.CIPTypeStruct {
			return nil, typeMismatch(typ, ct)
		}

		return readStringValues(data, elements)

	case ct == gologix.CIPTypeStruct && typ == gologix.CIPTypeStruct:
		if len(data) < 2 {
			return nil, misfit(errors.New("the reply carries no structure header"))
		}

		return []any{data[2:]}, nil

	case ct == gologix.CIPTypeBOOL && path.bitAccess && typ != gologix.CIPTypeBOOL && elements == 1:
		// a bit of a wider value: CIP sends no bit on the wire, so the
		// value comes back whole and the bit is taken from it, as gologix's
		// Read_single does
		if _, err := readCIPValue(typ, bytes.NewReader(data)); err != nil {
			return nil, err
		}
		bit, err := bitOf(typ, data, path.bitPosition)
		if err != nil {
			return nil, err
		}

		return []any{bit}, nil

	default:
		// a struct read of an atomic tag lands here too and returns the
		// value, as gologix's Read_single does
		values := make([]any, 0, elements)
		reader := bytes.NewReader(data)
		for i := range elements {
			value, err := readCIPValue(typ, reader)
			if err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
			values = append(values, value)
		}

		return values, nil
	}
}

// typeMismatch is the error for a reply of CIP type typ to a read
// configured as ct.
func typeMismatch(typ gologix.CIPType, ct gologix.CIPType) error {
	return fmt.Errorf("the tag holds CIP type %s, not the configured %s; check the tag's type setting", typ, ct)
}

// misfit wraps err, about a reply body that does not have the shape of the
// configured type, with what to check.
func misfit(err error) error {
	return fmt.Errorf("the reply does not fit the configured type; check the tag's type and length settings: %w", err)
}

// readInto reads one value of tag into *data, whose Go type says what to
// request and what the reply must carry.
func readInto[T gologix.GoLogixTypes](c *Client, tag string, data *T) error {
	v, err := readScalar[T](c, tag)
	if err != nil {
		return err
	}
	*data = v

	return nil
}

// readScalar reads one value of tag into the Go type T.
func readScalar[T gologix.GoLogixTypes](c *Client, tag string) (T, error) {
	var zero T

	// the requested type is the Go type's, and the request asks for one
	// element; the reply's type word says what the controller sent
	ct, _ := gologix.GoVarToCIPType(zero)
	values, err := c.readTag(tag, ct, 1)
	if err != nil {
		return zero, err
	}

	value, ok := values[0].(T)
	if !ok {
		return zero, fmt.Errorf("reading tag %q: the tag holds a %T value, not the configured %T; check the tag's type setting", tag, values[0], zero)
	}

	return value, nil
}

// readSlice reads the elements of tag into data. The requested type and
// element count come from the slice itself.
func readSlice[T gologix.GoLogixTypes](c *Client, tag string, data []T) error {
	if len(data) > math.MaxUint16 {
		return fmt.Errorf("reading tag %q: a Read Tag asks for at most %d elements, not %d; lower the tag's length setting", tag, math.MaxUint16, len(data))
	}

	ct, _ := gologix.GoVarToCIPType(data)
	values, err := c.readTag(tag, ct, uint16(len(data)))
	if err != nil {
		return err
	}
	if len(values) != len(data) {
		return fmt.Errorf("reading tag %q: the reply carries %d elements, not the %d requested", tag, len(values), len(data))
	}
	for i := range data {
		value, ok := values[i].(T)
		if !ok {
			return fmt.Errorf("reading tag %q: the tag holds %T values, not the configured %T; check the tag's type setting", tag, values[i], data[i])
		}
		data[i] = value
	}

	return nil
}

// readStringValues parses the strings of a Read Tag reply, in the shape
// gologix's Read_single parses: each string is a two-byte structure handle
// and a uint32 length, followed by the bytes. A single string carries
// exactly its length; each element of an array carries the fixed 82 bytes
// of a Logix STRING's data.
func readStringValues(data []byte, elements uint16) ([]any, error) {
	values := make([]any, 0, elements)
	reader := bytes.NewReader(data)

	for i := range elements {
		var header struct {
			Handle uint16
			Length uint32
		}
		if err := binary.Read(reader, binary.LittleEndian, &header); err != nil {
			return nil, misfit(fmt.Errorf("string %d: %w", i, err))
		}

		size := int(header.Length)
		if elements > 1 {
			size = 82 // the fixed size of an array element
			if size > reader.Len() {
				return nil, misfit(fmt.Errorf("string %d needs the 82 bytes of a STRING array element and the reply carries %d", i, reader.Len()))
			}
		}
		if size > reader.Len() {
			return nil, misfit(fmt.Errorf("string %d announces %d bytes and the reply carries %d", i, size, reader.Len()))
		}
		str := make([]byte, size)
		if _, err := io.ReadFull(reader, str); err != nil {
			return nil, misfit(fmt.Errorf("string %d: %w", i, err))
		}
		if elements == 1 {
			values = append(values, string(str))

			continue
		}
		if int(header.Length) > len(str) {
			return nil, misfit(fmt.Errorf("string %d announces %d bytes in an 82-byte element", i, header.Length))
		}
		values = append(values, string(str[:header.Length]))
	}

	return values, nil
}

// readCIPValue reads one value of CIP type t, in the mapping gologix's
// readValue uses: each CIP type into the Go type the connected transport
// hands the input.
func readCIPValue(t gologix.CIPType, r *bytes.Reader) (any, error) {
	var (
		value any
		err   error
	)

	switch t {
	case gologix.CIPTypeBOOL:
		var v bool
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeBYTE:
		var v byte
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeSINT:
		var v int8
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeINT:
		var v int16
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeDINT:
		var v int32
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeLINT:
		var v int64
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeUSINT:
		var v uint8
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeUINT:
		var v uint16
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeUDINT:
		var v uint32
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeLWORD:
		var v uint64
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeREAL:
		var v float32
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeLREAL:
		var v float64
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeWORD:
		var v uint16
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	case gologix.CIPTypeDWORD:
		var v uint32
		err = binary.Read(r, binary.LittleEndian, &v)
		value = v
	default:
		return nil, fmt.Errorf("the tag holds CIP type %s, which this client does not read", t)
	}

	if err != nil {
		return nil, misfit(fmt.Errorf("the reply ends inside its %s value: %w", t, err))
	}

	return value, nil
}

// bitWidths is the width in bits of each CIP type a bit can be taken
// from, the types and widths gologix's getBit allows.
var bitWidths = map[gologix.CIPType]int{
	gologix.CIPTypeBYTE: 8, gologix.CIPTypeSINT: 8, gologix.CIPTypeUSINT: 8,
	gologix.CIPTypeINT: 16, gologix.CIPTypeUINT: 16, gologix.CIPTypeWORD: 16,
	gologix.CIPTypeDINT: 32, gologix.CIPTypeUDINT: 32, gologix.CIPTypeDWORD: 32,
	gologix.CIPTypeLINT: 64, gologix.CIPTypeLWORD: 64,
}

// bitOf returns bit n of the little-endian value of CIP type t at the start
// of data, which holds at least the value's bytes.
func bitOf(t gologix.CIPType, data []byte, n int) (bool, error) {
	width, ok := bitWidths[t]
	if !ok {
		return false, fmt.Errorf("the tag holds CIP type %s, which has no bits to read; check the tag name", t)
	}
	if n >= width {
		_, name, _ := strings.Cut(t.String(), " - ")
		return false, fmt.Errorf("bit %d is outside the %d bits of a %s; check the bit number in the tag name", n, width, name)
	}

	var value [8]byte
	copy(value[:], data[:width/8])

	return binary.LittleEndian.Uint64(value[:])&(1<<n) != 0, nil
}
