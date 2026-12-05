// Copyright 2025 UMH Systems GmbH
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

package eip_plugin

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"

	"github.com/danomagnum/gologix"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// parseController is used to parse the endpoint and the specified path
// into a *gologix.Controller struct, which is needed for connection
// - `endpoint` consists of the ip-address and if provided the port
// otherwise it will just use the default-port 44818
// - `allowOddLengthPath` is the escape hatch of the even-byte guard in
// buildCIPPath
func parseController(endpoint string, pathStr string, allowOddLengthPath bool) (*gologix.Controller, error) {
	host, portStr, err := net.SplitHostPort(endpoint)
	if err != nil {
		host = endpoint
		portStr = "44818"
	}

	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, err
	}

	path, err := buildCIPPath(pathStr, allowOddLengthPath)
	if err != nil {
		return nil, err
	}

	controller := &gologix.Controller{
		IpAddress: host,
		Port:      uint(port),
		Path:      path,
	}
	return controller, nil
}

// buildCIPPath is used to parse the CIP Path, which consists of an addressing
// like <port,slot> and is set by default to `1,0`. The empty path is a valid
// zero-length route path for devices that need no routing, such as gologix's
// own Micro820 example, so it returns an empty buffer instead of failing.
// Only the exact empty string is that path: " " is an element "" and fails.
//
// allowOddLengthPath is the escape hatch of the even-byte guard below.
func buildCIPPath(pathStr string, allowOddLengthPath bool) (*bytes.Buffer, error) {
	if pathStr == "" {
		// gologix substitutes a default backplane path when Path is nil, so a
		// device that needs no route path must reach Controller.Path as a
		// zero-length buffer, never as nil.
		return new(bytes.Buffer), nil
	}

	path := new(bytes.Buffer)
	for _, p := range strings.Split(pathStr, ",") {
		// gologix's own ParsePath strips spaces too, so "1, 0" is "1,0"
		element := strings.TrimSpace(p)
		val, err := strconv.ParseUint(element, 10, 8)
		if err != nil {
			return nil, fmt.Errorf("invalid CIP path %q: element %q is not a number from 0 to 255", pathStr, element)
		}
		path.WriteByte(byte(val))
	}

	// Connection_Path and Route_Path are Padded EPATHs (CIP Volume 1,
	// Edition 3.3, Tables 3-5.16 and 3-5.22), whose sizes are counted in
	// 16-bit words, and Appendix C-1.3 says "Each segment of a Padded Path
	// shall be 16-bit word aligned". C-1.4.1 (Port Segment) pads a
	// multi-byte link address "so that the length of the entire port
	// segment is an even number of bytes". In this syntax one element is
	// one byte, so a well-formed path never has an odd element count.
	//
	// gologix appends the Message Router path 20 02 24 01 after the route
	// path and declares the size as bytes ÷ 2. For "1,0,1" the wire reads
	// 01 00 | 01 20 | 02 24 | 01: a controller that follows CIP reads the
	// trailing 1 as a new port segment and refuses or misroutes the route.
	// Only a device that ignores the connection path ever accepted such a
	// path; allowOddLengthPath keeps that config running, and the caller
	// warns while it is in use.
	if size := path.Len(); size%2 != 0 && !allowOddLengthPath {
		sizeWord := "bytes"
		if size == 1 {
			sizeWord = "byte"
		}
		return nil, fmt.Errorf("invalid CIP path %q: %d %s, but a CIP path must be an even number of bytes (the ordinary case is a port followed by a slot, e.g. '1,0'); if this path worked before, set allowOddLengthPath: true to send it anyway", pathStr, size, sizeWord)
	}

	return path, nil
}

// parseAttributes parses the attributesConf into a list of CIPReadItems
func parseAttributes(attributesConf []*service.ParsedConfig) ([]*CIPReadItem, error) {
	var items []*CIPReadItem

	for _, attribute := range attributesConf {
		pathStr, err := attribute.FieldString("path")
		if err != nil {
			return nil, err
		}
		datatype, err := attribute.FieldString("type")
		if err != nil {
			return nil, err
		}

		// ignore error because it's optional
		alias, _ := attribute.FieldString("alias")

		// expected format: "class-instance-attribute"
		parts := strings.Split(pathStr, "-")
		if len(parts) != 3 {
			return nil, fmt.Errorf("invalid attribute path: %s (expected Class-Instance-Attribute)", pathStr)
		}

		parsedClass, err := strconv.ParseUint(parts[0], 0, 16)
		if err != nil {
			return nil, fmt.Errorf("parsing CIPClass from %s: %w", parts[0], err)
		}
		parsedInst, err := strconv.ParseUint(parts[1], 0, 32)
		if err != nil {
			return nil, fmt.Errorf("parsing CIPInstance from %s: %w", parts[1], err)
		}
		parsedAttr, err := strconv.ParseUint(parts[2], 0, 16)
		if err != nil {
			return nil, fmt.Errorf("parsing CIPAttribute from %s: %w", parts[2], err)
		}

		// convert user string "bool", "real", etc. to CIPType
		// not sure if we will need this later on
		cipDatatype, err := parseCIPTypeFromString(datatype)
		if err != nil {
			return nil, err
		}

		converterFn, err := buildConverterFunc(datatype)
		if err != nil {
			return nil, err
		}

		item := &CIPReadItem{
			IsAttribute:   true,
			CIPClass:      gologix.CIPClass(parsedClass),
			CIPInstance:   gologix.CIPInstance(parsedInst),
			CIPAttribute:  gologix.CIPAttribute(parsedAttr),
			CIPDatatype:   cipDatatype,
			Alias:         alias,
			AttributeName: pathStr,
			ConverterFunc: converterFn,
		}
		items = append(items, item)
	}
	return items, nil
}

// parseTags parses the tagsConf into a list of CIPReadItems
func parseTags(tagsConf []*service.ParsedConfig) ([]*CIPReadItem, error) {
	var items []*CIPReadItem

	for _, tag := range tagsConf {
		isArray := false
		arrayLen := 1
		name, err := tag.FieldString("name")
		if err != nil {
			return nil, err
		}
		datatype, err := tag.FieldString("type")
		if err != nil {
			return nil, err
		}
		// ignore error because it's optional
		alias, _ := tag.FieldString("alias")

		datatypeLower := strings.ToLower(datatype)
		if strings.HasPrefix(datatypeLower, "arrayof") {
			isArray = true
			arrayLen, err = tag.FieldInt("length")
			if err != nil {
				return nil, err
			}
			datatypeLower = strings.TrimPrefix(datatypeLower, "arrayof")
		}

		cipDatatype, err := parseCIPTypeFromString(datatypeLower)
		if err != nil {
			return nil, err
		}

		// NOTE: this is currently not needed for reading tags
		//	converterFn, err := buildConverterFunc(datatype)
		//	if err != nil {
		//		return nil, err
		//	}

		item := &CIPReadItem{
			IsAttribute: false,
			IsArray:     isArray,
			TagName:     name,
			ArrayLength: arrayLen,
			CIPDatatype: cipDatatype,
			Alias:       alias,
			// ConverterFunc: converterFn,
		}
		items = append(items, item)
	}
	return items, nil
}

// parseCIPTypeFromString is used to parse the datatype provided in the `input.yaml`
// into the corresponding gologix.CIPType which is later needed for reading data
func parseCIPTypeFromString(datatype string) (gologix.CIPType, error) {
	// put datatype string to lower because some will input "bool" or "BOOL"
	switch datatype {
	case "bool":
		return gologix.CIPTypeBOOL, nil
	case "byte":
		return gologix.CIPTypeBYTE, nil
	case "word":
		return gologix.CIPTypeWORD, nil
	case "dword":
		return gologix.CIPTypeDWORD, nil
	case "uint8":
		return gologix.CIPTypeUSINT, nil
	case "uint16":
		return gologix.CIPTypeUINT, nil
	case "uint32":
		return gologix.CIPTypeUDINT, nil
	case "uint64":
		return gologix.CIPTypeULINT, nil
	case "int8":
		return gologix.CIPTypeSINT, nil
	case "int16":
		return gologix.CIPTypeINT, nil
	case "int32":
		return gologix.CIPTypeDINT, nil
	case "int64":
		return gologix.CIPTypeLINT, nil
	case "real", "float", "float32":
		return gologix.CIPTypeREAL, nil
	case "float64":
		return gologix.CIPTypeLREAL, nil
	case "string":
		return gologix.CIPTypeSTRING, nil
	case "array of octed":
		return gologix.CIPTypeBYTE, nil
	case "struct":
		return gologix.CIPTypeStruct, nil
	default:
		return gologix.CIPTypeUnknown, fmt.Errorf("unsupported CIP data type: %s", datatype)
	}
}

// CIPItem.Bytes() marshals the item back out, header included, so it cannot read a payload.
func attributePayload(item *gologix.CIPItem) []byte {
	if item.Pos >= len(item.Data) {
		return nil
	}

	return item.Data[item.Pos:]
}

// controllers disagree on string framing: a 1 byte length, a 4 byte length, or none.
func decodeCIPString(payload []byte) string {
	trimmed := bytes.TrimRight(payload, "\x00")
	if len(trimmed) == 0 {
		return ""
	}

	shortLen := int(trimmed[0])
	if shortLen == len(trimmed)-1 {
		return string(trimmed[1:])
	}

	if len(trimmed) > 4 {
		longLen := int(binary.LittleEndian.Uint32(trimmed[:4]))
		if longLen == len(trimmed)-4 {
			return string(trimmed[4:])
		}
	}

	return string(trimmed)
}

// buildConverterFunc is used to build the function, which is needed to convert
// the values into the correct datatype
// only used for attributes
func buildConverterFunc(datatype string) (func(*gologix.CIPItem) (any, error), error) {
	// to handle "BOOL" as well as "bool" and "bOOl"
	lowercaseDatatype := strings.ToLower(datatype)
	switch lowercaseDatatype {
	case "bool":
		return func(item *gologix.CIPItem) (any, error) {
			bit, err := item.Byte()
			if err != nil {
				return nil, err
			}
			return bit != 0, nil
		}, nil
	case "byte", "uint8":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Byte()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "word":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Uint16()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "dword":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Uint32()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "uint16":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Uint16()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "uint32":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Uint32()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "uint64":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Uint64()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "int16":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Int16()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "int32":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Int32()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "int64":
		return func(item *gologix.CIPItem) (any, error) {
			val, err := item.Int64()
			if err != nil {
				return nil, err
			}
			return val, nil
		}, nil
	case "real", "float", "float32":
		return func(item *gologix.CIPItem) (any, error) {
			bits, err := item.Uint32()
			if err != nil {
				return nil, err
			}
			fl := math.Float32frombits(bits)
			return fl, nil
		}, nil
	case "float64":
		return func(item *gologix.CIPItem) (any, error) {
			fl, err := item.Float64()
			if err != nil {
				return nil, err
			}
			return fl, nil
		}, nil
	case "string":
		return func(item *gologix.CIPItem) (any, error) {
			return decodeCIPString(attributePayload(item)), nil
		}, nil
	case "array of octed":
		return func(item *gologix.CIPItem) (any, error) {
			return attributePayload(item), nil
		}, nil
	default:
		return nil, fmt.Errorf("Failed to build converterFunc, unsupported datatype: %s", datatype)
	}
}
