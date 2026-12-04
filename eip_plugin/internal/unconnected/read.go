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
	"fmt"
	"slices"

	"github.com/danomagnum/gologix"
)

// Read reads the tag into data, over an Unconnected Send. The data
// parameter is the same shape gologix's Client.Read takes: a pointer to a
// scalar or a string, a pointer to any for a struct, or a slice for an
// array. A []bool must be a whole number of 32 elements, because CIP packs
// BOOL arrays 32 bits to a word and the request reads one word per 32
// elements, as gologix's does.
//
// A reply with general status 0x06 is a partial transfer: an over-budget
// Read Tag is never a value — the bytes that fit ride in the error's
// status for diagnosis, and a retry would return the same partial reply,
// so the request is sent once.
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
		if len(values) != 1 {
			return fmt.Errorf("reading tag %q: the reply carried %d values, want 1", tag, len(values))
		}
		*data = values[0]
		return nil
	case []bool:
		if len(data)%32 != 0 {
			return fmt.Errorf("reading tag %q: slice length must be a multiple of 32 for []bool, got %d", tag, len(data))
		}
		// the request reads one word per 32 elements
		values, err := c.readTag(tag, gologix.CIPTypeUDINT, uint16(len(data)/32))
		if err != nil {
			return err
		}
		if len(values) != len(data)/32 {
			return fmt.Errorf("reading tag %q: the reply carried %d words, want %d", tag, len(values), len(data)/32)
		}
		for w, value := range values {
			word, ok := value.(uint32)
			if !ok {
				return fmt.Errorf("reading tag %q: the reply carried %T, want a word", tag, value)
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

// GetAttrSingle reads one attribute over an Unconnected Send and returns
// it as a CIPItem whose Data holds the attribute's bytes and whose read
// position starts at zero, so a caller reads it with the item's own
// methods or with the bytes behind them. A Get Attribute Single reply
// carries no type word: the attribute's type is the one its object
// defines.
func (c *Client) GetAttrSingle(class gologix.CIPClass, instance gologix.CIPInstance, attr gologix.CIPAttribute) (*gologix.CIPItem, error) {
	path := slices.Concat(class.Bytes(), instance.Bytes(), attr.Bytes())
	embedded := append([]byte{byte(gologix.CIPService_GetAttributeSingle), byte(len(path) / 2)}, path...)

	cip, err := c.exchange(embedded)
	if err != nil {
		return nil, fmt.Errorf("getting attribute %v.%v.%v: %w", class, instance, attr, err)
	}

	reply, err := parseCIPReply(cip, byte(gologix.CIPService_GetAttributeSingle))
	if err != nil {
		// a reply that is not shaped like an answer leaves the stream
		// untrustworthy
		c.dropSession()

		return nil, fmt.Errorf("getting attribute %v.%v.%v: %w", class, instance, attr, err)
	}
	if reply.general != 0 {
		// a Get Attribute Single reply carries its value with no type
		// word, so the data after the status is the refusal's own
		return nil, fmt.Errorf("getting attribute %v.%v.%v: %w", class, instance, attr,
			newStatusError(reply.general, reply.additional, reply.data, reply.service == serviceUnconnectedSendReply))
	}
	if reply.service == serviceUnconnectedSendReply {
		// a 0xD2 with a success status carries no attribute
		c.dropSession()

		return nil, fmt.Errorf("getting attribute %v.%v.%v: the Connection Manager's reply carried no attribute", class, instance, attr)
	}

	return &gologix.CIPItem{Data: reply.data}, nil
}

// readTag sends a Read Tag for elements of tag, requested as CIP type ct,
// and returns the reply's values. A reply with a general status comes back
// as a *StatusError wrapped with the tag's name, so the per-tag skip path
// logs which tag failed and why; the bytes a partial reply carried ride in
// the status and are never handed over as a value.
func (c *Client) readTag(tag string, ct gologix.CIPType, elements uint16) ([]any, error) {
	path, err := parseTagPath(tag)
	if err != nil {
		return nil, fmt.Errorf("reading tag %q: %w", tag, err)
	}

	request := append([]byte{byte(gologix.CIPService_Read), byte(len(path.path) / 2)}, path.path...)
	request = binary.LittleEndian.AppendUint16(request, elements)

	cip, err := c.exchange(request)
	if err != nil {
		return nil, fmt.Errorf("reading tag %q: %w", tag, err)
	}

	reply, err := parseCIPReply(cip, byte(gologix.CIPService_Read))
	if err != nil {
		// a reply that is not shaped like an answer leaves the stream
		// untrustworthy
		c.dropSession()

		return nil, fmt.Errorf("reading tag %q: %w", tag, err)
	}
	if reply.general != 0 {
		// a Read Tag reply frames whatever data it carries behind a type
		// word, a partial transfer included; the word is not the data
		data := reply.data
		if reply.service != serviceUnconnectedSendReply && len(data) >= 2 {
			data = data[2:]
		}

		return nil, fmt.Errorf("reading tag %q: %w", tag,
			newStatusError(reply.general, reply.additional, data, reply.service == serviceUnconnectedSendReply))
	}
	if reply.service == serviceUnconnectedSendReply {
		// a 0xD2 with a success status carries no value
		c.dropSession()

		return nil, fmt.Errorf("reading tag %q: the Connection Manager's reply carried no value", tag)
	}
	if len(reply.data) < 2 {
		c.dropSession()

		return nil, fmt.Errorf("reading tag %q: the reply of %d bytes carries no type word", tag, len(reply.data))
	}

	// the Read Tag reply's type word: the type code, then the pad byte
	typ := gologix.CIPType(reply.data[0])
	data := reply.data[2:]

	switch {
	case ct == gologix.CIPTypeSTRING:
		return readStringValues(tag, data, elements)

	case ct == gologix.CIPTypeStruct:
		// a structure: the two-byte header gologix's cipStructHeader reads,
		// then the structure's bytes, which is what a *any receives
		if len(data) < 2 {
			// a reply too short to hold the structure header it announced
			// is unreadable, not a refusal, so the session is dropped, as
			// the type-word guard above drops it
			c.dropSession()

			return nil, fmt.Errorf("reading tag %q: the reply carries no structure header", tag)
		}
		return []any{data[2:]}, nil

	case ct == gologix.CIPTypeBOOL && path.bitAccess && typ != gologix.CIPTypeBOOL && elements == 1:
		// a bit of a wider value: CIP sends no bit on the wire; the value
		// comes back whole and the bit is taken from it, as gologix's
		// Read_single does
		value, err := readCIPValue(typ, bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("reading tag %q: %w", tag, err)
		}
		bit, err := bitOf(typ, value, path.bitPosition)
		if err != nil {
			return nil, fmt.Errorf("reading tag %q: %w", tag, err)
		}

		return []any{bit}, nil

	default:
		values := make([]any, 0, elements)
		reader := bytes.NewReader(data)
		for i := range elements {
			value, err := readCIPValue(typ, reader)
			if err != nil {
				return nil, fmt.Errorf("reading tag %q: element %d: %w", tag, i, err)
			}
			values = append(values, value)
		}

		return values, nil
	}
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
	if len(values) != 1 {
		return zero, fmt.Errorf("reading tag %q: the reply carried %d values, want 1", tag, len(values))
	}

	value, ok := values[0].(T)
	if !ok {
		return zero, fmt.Errorf("reading tag %q: the reply carried %T, want %T", tag, values[0], zero)
	}

	return value, nil
}

// readSlice reads the elements of tag into data. The requested type and
// element count come from the slice itself.
func readSlice[T gologix.GoLogixTypes](c *Client, tag string, data []T) error {
	ct, _ := gologix.GoVarToCIPType(data)
	values, err := c.readTag(tag, ct, uint16(len(data)))
	if err != nil {
		return err
	}
	if len(values) != len(data) {
		return fmt.Errorf("reading tag %q: the reply carried %d values, want %d", tag, len(values), len(data))
	}
	for i := range data {
		value, ok := values[i].(T)
		if !ok {
			return fmt.Errorf("reading tag %q: element %d carried %T, want %T", tag, i, values[i], data[i])
		}
		data[i] = value
	}

	return nil
}

// readStringValues parses the strings of a Read Tag reply, in the shape
// gologix's Read_single parses: each string is a two-word header — two
// bytes gologix reads as unknown, then the length as a uint32 — followed
// by the bytes. A single string carries exactly its length; each element
// of an array carries the fixed 82 bytes the structure pads every element
// to, which is the shape gologix reads and the reference this package
// copies (see the package doc).
func readStringValues(tag string, data []byte, elements uint16) ([]any, error) {
	values := make([]any, 0, elements)
	reader := bytes.NewReader(data)

	for i := range elements {
		var header struct {
			Unknown uint16
			Length  uint32
		}
		if err := binary.Read(reader, binary.LittleEndian, &header); err != nil {
			return nil, fmt.Errorf("reading tag %q: string %d: %w", tag, i, err)
		}

		size := int(header.Length)
		if elements > 1 {
			size = 82 // the fixed size of an array element
		}
		if size > reader.Len() {
			return nil, fmt.Errorf("reading tag %q: string %d announces %d bytes and the reply carries %d", tag, i, size, reader.Len())
		}
		str := make([]byte, size)
		if _, err := reader.Read(str); err != nil {
			return nil, fmt.Errorf("reading tag %q: string %d: %w", tag, i, err)
		}
		if elements == 1 {
			values = append(values, string(str))

			continue
		}
		if int(header.Length) > len(str) {
			return nil, fmt.Errorf("reading tag %q: string %d announces %d bytes in an 82-byte element", tag, i, header.Length)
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
		return nil, fmt.Errorf("reading a value of CIP type %s", t)
	}

	if err != nil {
		return nil, fmt.Errorf("problem reading %s: %w", t, err)
	}

	return value, nil
}

// bitOf extracts bit n of value, which the reply carried as CIP type t, in
// the widths gologix's getBit allows: bit 0 of a BOOL, 0-7 of an eight-bit
// type, 0-15 of a sixteen-bit one, and so on. A bit outside the value's
// width is an error, not a zero.
func bitOf(t gologix.CIPType, value any, n int) (bool, error) {
	switch v := value.(type) {
	case bool:
		if t != gologix.CIPTypeBOOL || n != 0 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return v, nil
	case byte: // BYTE and USINT, which Go spells the same type
		if n > 7 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return v&(1<<n) != 0, nil
	case int8:
		if n > 7 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return uint8(v)&(1<<n) != 0, nil
	case int16:
		if n > 15 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return uint16(v)&(1<<n) != 0, nil
	case uint16:
		if n > 15 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return v&(1<<n) != 0, nil
	case int32:
		if n > 31 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return uint32(v)&(1<<n) != 0, nil
	case uint32:
		if n > 31 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return v&(1<<n) != 0, nil
	case int64:
		if n > 63 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return uint64(v)&(1<<n) != 0, nil
	case uint64:
		if n > 63 {
			return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
		}
		return v&(1<<n) != 0, nil
	default:
		return false, fmt.Errorf("extracting bit %d of CIP type %s", n, t)
	}
}
