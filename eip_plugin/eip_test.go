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

package eip_plugin_test

import (
	"context"
	"log/slog"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"unsafe"

	"github.com/danomagnum/gologix"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/redpanda-data/benthos/v4/public/service"

	. "github.com/united-manufacturing-hub/benthos-umh/eip_plugin"
)

var _ = Describe("EthernetIP Unittests", func() {
	Describe("", func() {
		It("Should correctly parse the input-yaml and create a new EIPInput", func() {
			Skip("skip for now")
			confYAML := `
endpoint: 127.0.0.1
path: "1,0"
pollRate: 1000
tags:
  - name: bool
    type: bool
  - name: byte
    type: byte
  - name: int8
    type: int8
  - name: int16
    type: int16
  - name: int32
    type: int32
  - name: int64
    type: int64
  - name: uint8
    type: uint8
  - name: uint16
    type: uint16
  - name: uint32
    type: uint32
  - name: uint64
    type: uint64
  - name: float32
    type: float32
  - name: float64
    type: float64
  - name: string
    type: string
  - name: struct
    type: struct
`
			env := service.NewEnvironment()
			parsedConf, err := EthernetIPConfigSpec.ParseYAML(confYAML, env)
			Expect(err).NotTo(HaveOccurred())

			mgr := service.MockResources()

			input, err := NewEthernetIPInput(parsedConf, mgr)
			Expect(err).NotTo(HaveOccurred())

			//	eipInput, ok := input.(*EIPInput)
			//	Expect(ok).To(BeTrue())
			eipInput := GetUnderlyingEIPInputForTest(input)
			Expect(eipInput).NotTo(BeNil())

			Expect(eipInput.Items).To(HaveLen(14))
		})
	})
})

// The spec above carries the old, permanently skipped ParseYAML harness.
// Everything below is the live way to test config parsing: ParseYAML, then
// NewEthernetIPInput, then the exported test hook to reach the input.

// oneTagYAML is the smallest data block that parses: the specs around the
// path field exercise only the path, so nothing else may distract.
const oneTagYAML = `
tags:
  - name: bool
    type: bool
`

// parseEthernetIPConfig runs a config the way a user's benthos.yaml reaches
// the input: ParseYAML, then the constructor. A non-nil log lets a spec read
// what the input said at startup.
func parseEthernetIPConfig(confYAML string, log *service.Logger) (*EIPInput, error) {
	env := service.NewEnvironment()
	parsedConf, err := EthernetIPConfigSpec.ParseYAML(confYAML, env)
	if err != nil {
		return nil, err
	}

	opts := []service.MockResourcesOptFn{}
	if log != nil {
		opts = append(opts, service.MockResourcesOptUseLogger(log))
	}
	mgr := service.MockResources(opts...)
	input, err := NewEthernetIPInput(parsedConf, mgr)
	if err != nil {
		return nil, err
	}
	return GetUnderlyingEIPInputForTest(input), nil
}

var _ = Describe("EthernetIP config parsing", func() {
	type pathRow struct {
		path         string
		expectedPath []byte
		mustRefuse   bool
	}

	pathConf := func(path string) string {
		return "endpoint: 127.0.0.1\npath: " + strconv.Quote(path) + "\npollRate: 1000" + oneTagYAML
	}

	// faulteip's Forward Open handler reads only the T→O connection id, so
	// there is no end-to-end witness for the even-byte guard: it is catchable
	// at config level only.

	DescribeTable("the path field",
		func(row pathRow) {
			eipInput, err := parseEthernetIPConfig(pathConf(row.path), nil)
			if row.mustRefuse {
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(strconv.Quote(row.path)),
					"the error must name the offending value")
				Expect(err.Error()).To(ContainSubstring("allowOddLengthPath"),
					"the refusal must name the escape hatch, or the user is stuck")
				return
			}
			Expect(err).NotTo(HaveOccurred())
			Expect(eipInput).NotTo(BeNil())
			Expect(eipInput.Controller.Path).NotTo(BeNil())
			Expect(eipInput.Controller.Path.Bytes()).To(Equal(row.expectedPath))
		},
		// the ordinary '1,0' is covered by the allowOddLengthPath spec
		// "says nothing when the hatch is not set", which parses the same
		// config and asserts the same bytes
		Entry("backplane port 1, slot 3", pathRow{
			path:         "1,3",
			expectedPath: []byte{0x01, 0x03},
		}),
		Entry("empty path is a zero-length route path", pathRow{
			path:         "",
			expectedPath: []byte{},
		}),
		Entry("one element is rejected at startup", pathRow{
			path:       "1",
			mustRefuse: true,
		}),
		Entry("three elements are rejected at startup", pathRow{
			path:       "1,0,1",
			mustRefuse: true,
		}),
	)

	It("reads a null path as no route, not as the default", func() {
		// benthos hands the input the same "" for `path: ~` and for a blank
		// `path:` as for an explicit `path: ''`, so the input cannot tell a
		// null path from the documented empty one and must not read it as
		// the default: only a path left out is "1,0".
		eipInput, err := parseEthernetIPConfig("endpoint: 127.0.0.1\npath: ~\npollRate: 1000"+oneTagYAML, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(eipInput.Controller.Path.Bytes()).To(BeEmpty())
	})

	// benthos lint runs before startup, often in CI, so it must refuse what
	// startup refuses: a green lint followed by a refused start is a bridge
	// that fails only in production. The two tables below pin the two lint
	// messages; the specs after them hold the verdicts of lint and startup
	// equal over generated paths.
	DescribeTable("benthos lint refuses an odd count of numbers, naming the escape hatch",
		func(path string, allowOddLengthPath bool, mustRefuse bool) {
			confYAML := "ethernetip:\n  endpoint: 127.0.0.1\n  path: " + strconv.Quote(path) +
				"\n  allowOddLengthPath: " + strconv.FormatBool(allowOddLengthPath) +
				"\n  tags:\n    - name: bool\n      type: bool\n"
			err := service.NewStreamBuilder().AddInputYAML(confYAML)
			if mustRefuse {
				Expect(err).To(HaveOccurred())
				Expect(err.Error()).To(ContainSubstring(strconv.Quote(path)),
					"the lint error must name the offending value")
				Expect(err.Error()).To(ContainSubstring("allowOddLengthPath"),
					"the lint error must name the escape hatch")
				return
			}
			Expect(err).NotTo(HaveOccurred())
		},
		Entry("an even path passes", "1,0", false, false),
		Entry("one element is refused", "1", false, true),
		Entry("three elements pass with the escape hatch", "1,0,1", true, false),
		Entry("spaces around the commas are counted like startup counts them", " 1 , 0 , 1 ", false, true),
	)

	// startup names the bad element; lint must not send the user to
	// allowOddLengthPath for it, because the hatch does not help there
	DescribeTable("benthos lint refuses an element that is not a number from 0 to 255",
		func(path string) {
			confYAML := "ethernetip:\n  endpoint: 127.0.0.1\n  path: " + strconv.Quote(path) +
				"\n  tags:\n    - name: bool\n      type: bool\n"
			err := service.NewStreamBuilder().AddInputYAML(confYAML)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(strconv.Quote(path)),
				"the lint error must name the offending value")
			Expect(err.Error()).To(ContainSubstring("from 0 to 255"),
				"the lint error must say what an element must be")
			Expect(err.Error()).NotTo(ContainSubstring("allowOddLengthPath"),
				"the escape hatch does not help a bad element, so the lint error must not name it")
		},
		Entry("a trailing comma is refused", "1,0,"),
		Entry("a number above 255 is refused", "1,0,300"),
	)

	It("reads a path left out as the default 1,0, at lint and at startup", func() {
		// benthos applies the field default before the lint rule runs and
		// before the constructor sees the config, so both read "1,0" here;
		// this catches a broken default, which no other spec reaches.
		confYAML := "ethernetip:\n  endpoint: 127.0.0.1\n  tags:\n    - name: bool\n      type: bool\n"
		Expect(service.NewStreamBuilder().AddInputYAML(confYAML)).NotTo(HaveOccurred())

		eipInput, err := parseEthernetIPConfig("endpoint: 127.0.0.1\npollRate: 1000"+oneTagYAML, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(eipInput.Controller.Path.Bytes()).To(Equal([]byte{0x01, 0x00}))
	})

	It("refuses at lint exactly what it refuses at startup, over generated paths", func() {
		// The tables above pin the two messages; this walks the grammar a
		// path can be written in, with and without the escape hatch, and
		// holds the verdicts equal. The seed is fixed, so a failure names
		// its path.
		rng := rand.New(rand.NewSource(1))
		tokens := []string{"0", "1", "2", "255", "256", "-1", "+1", "300", "a", "", "01", "1.5", " 1", "1 ", "99999999999999999999"}
		paths := []string{"", " ", ",", "1", "1,0", "1,0,1", "1,,0", "1,0,", "1,0,300", "1,0,256", " 1 , 0 ", "+1,0", "01,0"}
		for i := 0; i < 150; i++ {
			elementCount := rng.Intn(5)
			var b strings.Builder
			for j := 0; j < elementCount; j++ {
				if j > 0 {
					b.WriteByte(',')
				}
				b.WriteString(tokens[rng.Intn(len(tokens))])
			}
			paths = append(paths, b.String())
		}

		for _, path := range paths {
			for _, allowOddLengthPath := range []bool{false, true} {
				lintYAML := "ethernetip:\n  endpoint: 127.0.0.1\n  path: " + strconv.Quote(path) +
					"\n  allowOddLengthPath: " + strconv.FormatBool(allowOddLengthPath) +
					"\n  tags:\n    - name: bool\n      type: bool\n"
				lintErr := service.NewStreamBuilder().AddInputYAML(lintYAML)

				startYAML := "endpoint: 127.0.0.1\npath: " + strconv.Quote(path) +
					"\nallowOddLengthPath: " + strconv.FormatBool(allowOddLengthPath) +
					"\npollRate: 1000" + oneTagYAML
				_, startErr := parseEthernetIPConfig(startYAML, nil)

				Expect(lintErr != nil).To(Equal(startErr != nil),
					"lint and startup must agree on path %q with allowOddLengthPath %v", path, allowOddLengthPath)
			}
		}
	})

	// An array with a negative length reaches the first poll as a make of a
	// negative slice, which panics the process (ENG-8817); the refusal
	// belongs at startup, where the error can name the tag. A length of
	// zero reads an empty array and stays allowed.
	It("refuses a negative array length at startup, by name, and keeps a length of zero", func() {
		_, err := parseEthernetIPConfig("endpoint: 127.0.0.1\npollRate: 1000\ntags:\n  - name: buf\n    type: arrayofint32\n    length: -5\n", nil)
		Expect(err).To(MatchError(ContainSubstring(`"buf"`)),
			"the refusal does not name the tag it refused")
		Expect(err).To(MatchError(ContainSubstring("-5")),
			"the refusal does not name the length it refused")
		Expect(err).To(MatchError(ContainSubstring("negative")),
			"the refusal does not say what is wrong with the length")

		input, err := parseEthernetIPConfig("endpoint: 127.0.0.1\npollRate: 1000\ntags:\n  - name: buf\n    type: arrayofint32\n    length: 0\n", nil)
		Expect(err).NotTo(HaveOccurred(),
			"a length of zero reads an empty array, so refusing it is the guard overreaching")
		Expect(input.Items).To(HaveLen(1))
	})

	// The startup refusal above, held at lint: a green lint followed by a
	// refused start is the gap the path specs above close for the path.
	DescribeTable("benthos lint refuses a negative array length exactly when startup does",
		func(tagType string, length int, mustRefuse bool) {
			tag := "- name: buf\n{indent}  type: " + tagType + "\n{indent}  length: " + strconv.Itoa(length) + "\n"
			lintErr := service.NewStreamBuilder().AddInputYAML(
				"ethernetip:\n  endpoint: 127.0.0.1\n  tags:\n    " + strings.ReplaceAll(tag, "{indent}", "    "))
			_, startErr := parseEthernetIPConfig(
				"endpoint: 127.0.0.1\npollRate: 1000\ntags:\n  "+strings.ReplaceAll(tag, "{indent}", "  "), nil)
			Expect(lintErr != nil).To(Equal(startErr != nil),
				"lint and startup must agree on a %s tag of length %d", tagType, length)
			if !mustRefuse {
				Expect(lintErr).NotTo(HaveOccurred())
				return
			}
			Expect(lintErr).To(MatchError(ContainSubstring(`"buf"`)),
				"the lint error does not name the tag it refused")
			Expect(lintErr).To(MatchError(ContainSubstring("negative")),
				"the lint error does not say what is wrong with the length")
		},
		Entry("a negative array length is refused", "arrayofint32", -5, true),
		Entry("the type is matched like startup matches it, whatever its case", "ArrayOfInt32", -1, true),
		Entry("a length of zero passes", "arrayofint32", 0, false),
		Entry("a length on a scalar is not read, so it passes", "int32", -5, false),
	)

	Describe("the allowOddLengthPath escape hatch", func() {
		// capturedLogger returns a logger the spec can read, so it can see
		// the startup warning the escape hatch owes the user.
		capturedLogger := func() (*service.Logger, *logRecords) {
			records := &logRecords{}
			return service.NewLoggerFromSlog(slog.New(records)), records
		}

		It("lets the same odd-byte config through and warns that the guard is off", func() {
			log, records := capturedLogger()
			confYAML := "endpoint: 127.0.0.1\npath: \"1,0,1\"\nallowOddLengthPath: true\npollRate: 1000" + oneTagYAML

			eipInput, err := parseEthernetIPConfig(confYAML, log)
			Expect(err).NotTo(HaveOccurred(), "the escape hatch must let the config start")
			Expect(eipInput.Controller.Path.Bytes()).To(Equal([]byte{0x01, 0x00, 0x01}))

			warnings := records.messages(slog.LevelWarn)
			Expect(warnings).NotTo(BeEmpty(), "using an escape hatch must be told, not silent")
			Expect(warnings).To(ContainElement(ContainSubstring("allowOddLengthPath")),
				"the warning must name the setting")
			Expect(warnings).To(ContainElement(ContainSubstring(`"1,0,1"`)),
				"the warning must name the odd path")
			Expect(warnings).To(ContainElement(ContainSubstring("Set allowOddLengthPath back to false to restore the check.")),
				"the warning must say how to switch the hatch back")
		})

		It("starts an even path with the hatch set and says nothing, because nothing odd is sent", func() {
			log, records := capturedLogger()
			confYAML := "endpoint: 127.0.0.1\npath: \"1,0\"\nallowOddLengthPath: true\npollRate: 1000" + oneTagYAML

			eipInput, err := parseEthernetIPConfig(confYAML, log)
			Expect(err).NotTo(HaveOccurred())
			Expect(eipInput.Controller.Path.Bytes()).To(Equal([]byte{0x01, 0x00}))
			Expect(records.messages(slog.LevelWarn)).To(BeEmpty())
		})

		It("says nothing when the hatch is not set", func() {
			log, records := capturedLogger()
			eipInput, err := parseEthernetIPConfig(pathConf("1,0"), log)
			Expect(err).NotTo(HaveOccurred())
			Expect(eipInput.Controller.Path.Bytes()).To(Equal([]byte{0x01, 0x00}))
			Expect(records.messages(slog.LevelWarn)).To(BeEmpty())
		})
	})
})

var _ = Describe("EIP plugin with mock CIP", func() {
	type testCase struct {
		name           string
		cipType        gologix.CIPType
		mockValue      any
		expectedString string
		isAttribute    bool
		isArray        bool
		arrayLength    int
	}

	DescribeTable("reading single CIP tags from mock",
		func(tc testCase) {
			item := &CIPReadItem{
				IsAttribute: tc.isAttribute,
				IsArray:     tc.isArray,
				ArrayLength: tc.arrayLength,

				TagName:     tc.name,
				CIPDatatype: tc.cipType,
			}

			input := &EIPInput{
				Items:    []*CIPReadItem{item},
				PollRate: 0,
				CIP: &MockCIPReader{
					Tags: map[string]any{
						tc.name: tc.mockValue,
					},
				},
			}

			batch, ackFn, err := input.ReadBatch(context.Background())
			Expect(err).ToNot(HaveOccurred())
			Expect(batch).To(HaveLen(1))
			Expect(ackFn).NotTo(BeNil())

			msg := batch[0]
			raw, err := msg.AsBytes()
			Expect(err).NotTo(HaveOccurred())
			Expect(string(raw)).To(Equal(tc.expectedString))
		},
		Entry("bool = true", testCase{
			name:           "bool",
			cipType:        gologix.CIPTypeBOOL,
			mockValue:      true,
			expectedString: "true",
		}),
		Entry("byte = 0x01", testCase{
			name:           "byte",
			cipType:        gologix.CIPTypeBYTE,
			mockValue:      byte(0x01),
			expectedString: "1",
		}),
		Entry("int8 = 12", testCase{
			name:           "int8",
			cipType:        gologix.CIPTypeSINT,
			mockValue:      int8(12),
			expectedString: "12",
		}),
		Entry("uint8 = 12", testCase{
			name:           "uint8",
			cipType:        gologix.CIPTypeUSINT,
			mockValue:      uint8(12),
			expectedString: "12",
		}),
		Entry("int16 = 123", testCase{
			name:           "int16",
			cipType:        gologix.CIPTypeINT,
			mockValue:      int16(123),
			expectedString: "123",
		}),
		Entry("uint16 = 999", testCase{
			name:           "uint16",
			cipType:        gologix.CIPTypeUINT,
			mockValue:      uint16(999),
			expectedString: "999",
		}),
		Entry("int32 = -555", testCase{
			name:           "int32",
			cipType:        gologix.CIPTypeDINT,
			mockValue:      int32(-555),
			expectedString: "-555",
		}),
		Entry("uint32 = 55566", testCase{
			name:           "uint32",
			cipType:        gologix.CIPTypeUDINT,
			mockValue:      uint32(55566),
			expectedString: "55566",
		}),
		Entry("float32 = 12.34", testCase{
			name:           "float32",
			cipType:        gologix.CIPTypeREAL,
			mockValue:      float32(12.34),
			expectedString: "12.34",
		}),
		Entry("int64 = -55566", testCase{
			name:           "int64",
			cipType:        gologix.CIPTypeLINT,
			mockValue:      int64(-55566),
			expectedString: "-55566",
		}),
		Entry("uint32 = 5556677", testCase{
			name:           "uint64",
			cipType:        gologix.CIPTypeULINT,
			mockValue:      uint64(5556677),
			expectedString: "5556677",
		}),
		Entry("float64 = 1234.567", testCase{
			name:           "float64",
			cipType:        gologix.CIPTypeLREAL,
			mockValue:      float64(1234.567),
			expectedString: "1234.567",
		}),
		Entry("string = Hello", testCase{
			name:           "string",
			cipType:        gologix.CIPTypeSTRING,
			mockValue:      "Hello World",
			expectedString: `"Hello World"`,
		}),
		Entry("array of byte = 0x01 0x02 0x03", testCase{
			name:           "arrayofbyte",
			cipType:        gologix.CIPTypeBYTE,
			mockValue:      []byte{0x01, 0x02, 0x03},
			expectedString: "[1,2,3]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of bool = true false", testCase{
			name:           "arrayofbool",
			cipType:        gologix.CIPTypeBOOL,
			mockValue:      []bool{true, false},
			expectedString: "[true,false]",
			isArray:        true,
			arrayLength:    2,
		}),
		Entry("array of uint8 = 1 2 3", testCase{
			name:           "arrayofuint8",
			cipType:        gologix.CIPTypeUSINT,
			mockValue:      []uint8{1, 2, 3},
			expectedString: "[1,2,3]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of string = 1234 abc", testCase{
			name:           "arrayofstring",
			cipType:        gologix.CIPTypeSTRING,
			mockValue:      []string{"1234", "abc"},
			expectedString: `["1234","abc"]`,
			isArray:        true,
			arrayLength:    2,
		}),
		Entry("array of int8 = 1 2 3", testCase{
			name:           "arrayofint8",
			cipType:        gologix.CIPTypeSINT,
			mockValue:      []int8{1, 2, 3},
			expectedString: "[1,2,3]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of int16 = -10 -20 -30", testCase{
			name:           "arrayofint16",
			cipType:        gologix.CIPTypeINT,
			mockValue:      []int16{-10, -20, -30},
			expectedString: "[-10,-20,-30]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of uint16 = 10 20 30", testCase{
			name:           "arrayofuint16",
			cipType:        gologix.CIPTypeUINT,
			mockValue:      []uint16{10, 20, 30},
			expectedString: "[10,20,30]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of int32 = -10 -20 -30", testCase{
			name:           "arrayofint32",
			cipType:        gologix.CIPTypeDINT,
			mockValue:      []int32{-10, -20, -30},
			expectedString: "[-10,-20,-30]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of uint32 = 10 20 30", testCase{
			name:           "arrayofuint32",
			cipType:        gologix.CIPTypeUDINT,
			mockValue:      []uint32{10, 20, 30},
			expectedString: "[10,20,30]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of int64 = -10 -20 -30", testCase{
			name:           "arrayofint64",
			cipType:        gologix.CIPTypeLINT,
			mockValue:      []int64{-10, -20, -30},
			expectedString: "[-10,-20,-30]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of uint64 = 10 20 30", testCase{
			name:           "arrayofuint64",
			cipType:        gologix.CIPTypeULINT,
			mockValue:      []uint64{10, 20, 30},
			expectedString: "[10,20,30]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of float32 = 10.123 20.456 30.789", testCase{
			name:           "arrayoffloat32",
			cipType:        gologix.CIPTypeREAL,
			mockValue:      []float32{10.123, 20.456, 30.789},
			expectedString: "[10.123,20.456,30.789]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of float64 = 10.123 20.456 30.789", testCase{
			name:           "arrayoffloat64",
			cipType:        gologix.CIPTypeLREAL,
			mockValue:      []float64{10.123, 20.456, 30.789},
			expectedString: "[10.123,20.456,30.789]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of float32 = NaN +Inf 1.5", testCase{
			name:           "arrayoffloat32nonfinite",
			cipType:        gologix.CIPTypeREAL,
			mockValue:      []float32{float32(math.NaN()), float32(math.Inf(1)), 1.5},
			expectedString: "[null,null,1.5]",
			isArray:        true,
			arrayLength:    3,
		}),
		Entry("array of float64 = NaN -Inf 1.5", testCase{
			name:           "arrayoffloat64nonfinite",
			cipType:        gologix.CIPTypeLREAL,
			mockValue:      []float64{math.NaN(), math.Inf(-1), 1.5},
			expectedString: "[null,null,1.5]",
			isArray:        true,
			arrayLength:    3,
		}),
	)
})

// GetUnderlyingEIPInputForTest extracts the underlying *EIPInput from a wrapped BatchInput.
// This relies on the fact that AutoRetryNacksBatched wraps your input in a struct that has an "Input" field.
func GetUnderlyingEIPInputForTest(bi service.BatchInput) *EIPInput {
	// Use reflection to try to get a field called "Input"
	v := reflect.ValueOf(bi)
	// If the wrapper is a pointer, get the element
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	// the wrapped input sits in an unexported field, hence the unsafe read
	field := v.FieldByName("child")
	if !field.IsValid() {
		return nil
	}

	wrapped := reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().Interface()
	if eip, ok := wrapped.(*EIPInput); ok {
		return eip
	}

	return nil
}
