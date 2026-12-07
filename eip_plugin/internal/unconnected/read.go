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
	case *byte: // *uint8 is *byte
		return readInto(c, tag, data)
	case *int8:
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

	// a bit-selected tag asks for one bit of one element, and only a
	// BOOL read comes back as a bit: read as any other type, the value
	// comes back whole and the bit is silently dropped. Both are per-tag
	// errors, said before anything is sent. The element count is checked
	// first: a slice destination fails both checks, and its length is the
	// setting that has to change.
	if path.bitAccess && elements != 1 {
		return nil, fmt.Errorf("reading tag %q: a bit-selected tag reads one element, not %d; check the tag's length setting", tag, elements)
	}
	if path.bitAccess && ct != gologix.CIPTypeBOOL {
		return nil, fmt.Errorf("reading tag %q: a bit-selected tag reads one bool, not the configured %s; check the tag's type setting", tag, ct)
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
// word, then the value. A reply carries exactly the elements the read
// asked for and no more — nothing in the Read Tag service pads what
// follows them — so bytes the configured count leaves unconsumed are a
// misfit, not extra values to ignore. Its errors are about the reply's
// body, not its frame, and keep the session.
func decodeReadTag(data []byte, ct gologix.CIPType, path tagPath, elements uint16) ([]any, error) {
	if len(data) < 2 {
		return nil, misfit(fmt.Errorf("the reply of %d bytes carries no type word", len(data)))
	}

	// the type word: the type code, then a byte gologix reads as a pad
	typ := gologix.CIPType(data[0])
	data = data[2:]

	switch {
	case path.bitAccess && elements == 1:
		// a bit of a value: CIP sends no bit on the wire, so the value
		// comes back whole and the bit is taken from it, as gologix's
		// Read_single does. Every bit-selected read takes this path,
		// whatever the reply holds, so a reply that cannot supply the
		// bit is a per-tag error from bitOf: a type with no bits — a
		// BOOL, a REAL, a string, a struct — a bit beyond the type's
		// width, or a value the reply cut short or padded with bytes
		// that are not the read's to ignore.
		bit, err := bitOf(typ, data, path.bitPosition)
		if err != nil {
			return nil, err
		}

		return []any{bit}, nil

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
		if reader.Len() > 0 {
			return nil, misfit(fmt.Errorf("the reply carries %d bytes after its %d values", reader.Len(), elements))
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
// of a Logix STRING's data. A controller sends the structure's padding
// too — the rest of the 82-byte buffer and the 2 pad bytes behind a
// single string, the 2 pad bytes behind an array's last element, zero —
// so a reply may carry the padding or not. A structure handle names a
// structure's type on the wire, but a handle a read did not ask about
// cannot be checked — a UDT answers a misconfigured read with a struct
// too — so what the decoder holds a string to is the string shape
// itself: the strings the read asked for, and the structure's padding,
// must account for every byte of the reply, and any byte they leave
// behind belongs to a structure that is not the string it announced, a
// misfit.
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

			// the structure may follow the string: the rest of its
			// 82-byte buffer and its 2 pad bytes
			if err := readStringPadding(reader, 82+2-len(str), elements); err != nil {
				return nil, err
			}

			continue
		}
		if int(header.Length) > len(str) {
			return nil, misfit(fmt.Errorf("string %d announces %d bytes in an 82-byte element", i, header.Length))
		}
		values = append(values, string(str[:header.Length]))
	}
	// the structure's 2 pad bytes may follow the array's last element
	if err := readStringPadding(reader, 2, elements); err != nil {
		return nil, err
	}

	return values, nil
}

// readStringPadding takes the padding of the STRING structure behind the
// strings of a reply: the rest of the structure's 82-byte buffer and its
// 2 pad bytes behind a single string, the 2 pad bytes behind an array's
// last element, which a controller sends zero. A reply that carries only
// the strings' bytes carries none of it, and either is accepted;
// anything else the reply carries behind its strings belongs to a
// structure that is not the string it announced, a misfit.
func readStringPadding(reader *bytes.Reader, pad int, elements uint16) error {
	rest := reader.Len()
	if rest == 0 {
		return nil
	}
	if rest != pad {
		return misfit(fmt.Errorf("the reply carries %d bytes after its %d strings", rest, elements))
	}
	padding := make([]byte, pad)
	if _, err := io.ReadFull(reader, padding); err != nil {
		return misfit(fmt.Errorf("the strings' padding: %w", err))
	}
	if slices.ContainsFunc(padding, func(b byte) bool { return b != 0 }) {
		return misfit(fmt.Errorf("the reply carries %d bytes of the STRING structure's padding, and a controller sends that padding zero", pad))
	}

	return nil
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
// of data. It is the one place a bit-selected read is answered, so it
// refuses, as per-tag errors, every reply that cannot supply the bit: a
// type with no bits to take, a bit beyond the type's width, and a value the
// reply cut short — or padded with bytes that are not the read's to
// ignore, for no Read Tag reply pads what follows the value.
func bitOf(t gologix.CIPType, data []byte, n int) (bool, error) {
	width, ok := bitWidths[t]
	if !ok {
		return false, fmt.Errorf("the tag holds CIP type %s, which has no bits to read; check the tag name", t)
	}
	if n >= width {
		_, name, _ := strings.Cut(t.String(), " - ")
		return false, fmt.Errorf("bit %d is outside the %d bits of a %s; check the bit number in the tag name", n, width, name)
	}
	if len(data) < width/8 {
		return false, misfit(fmt.Errorf("the reply ends inside its %s value", t))
	}
	if len(data) > width/8 {
		return false, misfit(fmt.Errorf("the reply carries %d bytes after its %s value", len(data)-width/8, t))
	}

	var value [8]byte
	copy(value[:], data[:width/8])

	return binary.LittleEndian.Uint64(value[:])&(1<<n) != 0, nil
}
