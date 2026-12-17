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

package main

import (
	"bytes"
	"encoding/json"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("validateFormat", func() {
	DescribeTable("accepts valid formats and rejects others",
		func(format string, expectErr bool) {
			err := validateFormat(format)
			if expectErr {
				Expect(err).To(HaveOccurred())
			} else {
				Expect(err).NotTo(HaveOccurred())
			}
		},
		Entry("benthos", "benthos", false),
		Entry("json-schema", "json-schema", false),
		Entry("mapping", "mapping", false),
		Entry("empty", "", true),
		Entry("garbage", "nope", true),
	)
})

var _ = Describe("JSON Schema Generator", func() {
	Context("when validating format flag", func() {
		It("should accept 'benthos' format", func() {
			err := validateFormat("benthos")
			Expect(err).ToNot(HaveOccurred())
		})

		It("should accept 'json-schema' format", func() {
			err := validateFormat("json-schema")
			Expect(err).ToNot(HaveOccurred())
		})

		It("should reject invalid format", func() {
			err := validateFormat("invalid-format")
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid format"))
		})

		It("should reject empty format", func() {
			err := validateFormat("")
			Expect(err).To(HaveOccurred())
		})
	})

	Context("convertFieldToJSONSchema", func() {
		// Group 1: Array type conversion tests
		DescribeTable("array type conversion",
			func(benthosType string, expectedItemsType string) {
				field := FieldSpec{
					Name:        "testField",
					Type:        benthosType,
					Kind:        "array",
					Description: "Test array field",
				}
				result := convertFieldToJSONSchema(field)
				Expect(result["type"]).To(Equal("array"))
				items, ok := result["items"].(map[string]interface{})
				Expect(ok).To(BeTrue(), "items should be a map")
				Expect(items["type"]).To(Equal(expectedItemsType))
			},
			Entry("int array becomes number array", "int", "number"),
			Entry("string array becomes string array", "string", "string"),
			Entry("float array becomes number array", "float", "number"),
			Entry("bool array becomes boolean array", "bool", "boolean"),
			Entry("object array becomes object array", "object", "object"),
		)

		// Group 2: Field property preservation tests
		DescribeTable("field property preservation",
			func(field FieldSpec, expectedType string, checkFn func(map[string]interface{})) {
				result := convertFieldToJSONSchema(field)
				Expect(result["type"]).To(Equal(expectedType))
				checkFn(result)
			},
			Entry("preserves description, default, and advanced flags",
				FieldSpec{
					Name:        "timeout",
					Type:        "int",
					Kind:        "",
					Description: "Timeout in milliseconds",
					Default:     1000,
					Advanced:    true,
				},
				"number",
				func(result map[string]interface{}) {
					Expect(result["description"]).To(Equal("Timeout in milliseconds"))
					Expect(result["default"]).To(Equal(1000))
					Expect(result["x-advanced"]).To(BeTrue())
				},
			),
			Entry("marks secret fields with x-secret",
				FieldSpec{
					Name:   "password",
					Type:   "string",
					Secret: true,
				},
				"string",
				func(result map[string]interface{}) {
					Expect(result).To(HaveKeyWithValue("x-secret", true))
				},
			),
			Entry("leaves x-secret off fields that are not secret",
				FieldSpec{
					Name: "username",
					Type: "string",
				},
				"string",
				func(result map[string]interface{}) {
					Expect(result).NotTo(HaveKey("x-secret"))
				},
			),
			Entry("adds enum for fields with options",
				FieldSpec{
					Name:        "mode",
					Type:        "string",
					Description: "Operation mode",
					Options:     []string{"read", "write", "both"},
				},
				"string",
				func(result map[string]interface{}) {
					Expect(result["enum"]).To(Equal([]string{"read", "write", "both"}))
				},
			),
		)

		It("should handle nested object without array wrapper", func() {
			// Like modbus workarounds: {type: "object", kind: "", children: [...]}
			field := FieldSpec{
				Name:        "workarounds",
				Type:        "object",
				Kind:        "",
				Description: "Modbus workarounds",
				Children: []FieldSpec{
					{Name: "pauseAfterConnect", Type: "string", Description: "Pause after connect"},
					{Name: "oneRequestPerField", Type: "bool", Description: "Send each field separately"},
				},
			}
			result := convertFieldToJSONSchema(field)
			Expect(result["type"]).To(Equal("object"))
			Expect(result["description"]).To(Equal("Modbus workarounds"))

			// Properties should be at top level for non-array objects
			om, ok := result["properties"].(*orderedMap)
			Expect(ok).To(BeTrue(), "properties should be an orderedMap")
			properties := om.asMap()
			Expect(properties).To(HaveKey("pauseAfterConnect"))
			Expect(properties).To(HaveKey("oneRequestPerField"))
		})

		It("should handle object array with children (like modbus addresses)", func() {
			// Like modbus addresses: {type: "object", kind: "array", children: [...]}
			field := FieldSpec{
				Name:        "addresses",
				Type:        "object",
				Kind:        "array",
				Description: "Register addresses to read",
				Children: []FieldSpec{
					{Name: "name", Type: "string", Description: "Field name", Required: true},
					{Name: "register", Type: "string", Description: "Register type", Default: "holding"},
					{Name: "address", Type: "int", Description: "Address of the register", Required: true},
					{Name: "type", Type: "string", Description: "Data type"},
				},
			}
			result := convertFieldToJSONSchema(field)

			// Top level should be array
			Expect(result["type"]).To(Equal("array"))
			Expect(result["description"]).To(Equal("Register addresses to read"))

			// Properties should NOT be at top level for arrays
			Expect(result).NotTo(HaveKey("properties"), "properties should NOT be at top level for arrays")

			// Items should contain the object schema with properties
			items, ok := result["items"].(map[string]interface{})
			Expect(ok).To(BeTrue(), "items should be a map")
			Expect(items["type"]).To(Equal("object"))

			// Properties should be inside items
			itemOM, ok := items["properties"].(*orderedMap)
			Expect(ok).To(BeTrue(), "items should have properties as orderedMap")
			itemProperties := itemOM.asMap()
			Expect(itemProperties).To(HaveKey("name"))
			Expect(itemProperties).To(HaveKey("register"))
			Expect(itemProperties).To(HaveKey("address"))
			Expect(itemProperties).To(HaveKey("type"))

			// Required should be inside items
			itemRequired, ok := items["required"].([]string)
			Expect(ok).To(BeTrue(), "items should have required array")
			Expect(itemRequired).To(ContainElement("name"))
			Expect(itemRequired).To(ContainElement("address"))
		})
	})

	Context("additionalProperties validation", func() {
		It("should include additionalProperties false in plugin root schemas", func() {
			plugin := PluginSpec{
				Name:        "test-plugin",
				Type:        "input",
				Description: "Test plugin",
				Config: map[string]FieldSpec{
					"endpoint": {
						Name:        "endpoint",
						Type:        "string",
						Description: "Test endpoint",
						Required:    true,
					},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			// Plugin root must have additionalProperties: false
			Expect(result).To(HaveKey("additionalProperties"))
			Expect(result["additionalProperties"]).To(BeFalse())
		})

		It("should include additionalProperties false in nested object schemas", func() {
			field := FieldSpec{
				Name:        "handshake",
				Type:        "object",
				Description: "Handshake configuration",
				Children: []FieldSpec{
					{Name: "enabled", Type: "bool", Description: "Enable handshake"},
					{Name: "timeout", Type: "int", Description: "Timeout in ms"},
				},
			}

			result := convertFieldToJSONSchema(field)

			// Nested objects with properties must have additionalProperties: false
			Expect(result["type"]).To(Equal("object"))
			Expect(result).To(HaveKey("properties"))
			Expect(result).To(HaveKey("additionalProperties"))
			Expect(result["additionalProperties"]).To(BeFalse())
		})

		It("should include additionalProperties false in deeply nested objects", func() {
			// Plugin with nested object containing another nested object
			plugin := PluginSpec{
				Name:        "deep-plugin",
				Type:        "input",
				Description: "Plugin with deep nesting",
				FieldOrder:  []string{"connection"},
				Config: map[string]FieldSpec{
					"connection": {
						Name:        "connection",
						Type:        "object",
						Description: "Connection settings",
						Children: []FieldSpec{
							{Name: "host", Type: "string"},
							{
								Name:        "security",
								Type:        "object",
								Description: "Security settings",
								Children: []FieldSpec{
									{Name: "mode", Type: "string"},
									{Name: "certificate", Type: "string"},
								},
							},
						},
					},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			// Root plugin must have additionalProperties: false
			Expect(result).To(HaveKey("additionalProperties"))
			Expect(result["additionalProperties"]).To(BeFalse())

			// First level nested object (connection) must have additionalProperties: false
			properties := result["properties"].(*orderedMap).asMap()
			connection := properties["connection"].(map[string]interface{})
			Expect(connection).To(HaveKey("additionalProperties"))
			Expect(connection["additionalProperties"]).To(BeFalse())

			// Second level nested object (security) must have additionalProperties: false
			connectionProps := connection["properties"].(*orderedMap).asMap()
			security := connectionProps["security"].(map[string]interface{})
			Expect(security).To(HaveKey("additionalProperties"))
			Expect(security["additionalProperties"]).To(BeFalse())
		})
	})

	Context("map kind handling", func() {
		It("should convert kind=map to object with additionalProperties", func() {
			field := FieldSpec{Name: "headers", Type: "string", Kind: "map"}
			result := convertFieldToJSONSchema(field)
			Expect(result["type"]).To(Equal("object"))
			additionalProps, ok := result["additionalProperties"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(additionalProps["type"]).To(Equal("string"))
		})
	})

	Context("map kind with unrecognized type", func() {
		It("should produce unconstrained additionalProperties", func() {
			field := FieldSpec{Name: "meta", Type: "unknown_thing", Kind: "map"}
			result := convertFieldToJSONSchema(field)
			Expect(result["type"]).To(Equal("object"))
			additionalProps, ok := result["additionalProperties"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(additionalProps).To(BeEmpty())
		})
	})

	Context("array kind with unrecognized type", func() {
		It("should produce unconstrained items", func() {
			field := FieldSpec{Name: "params", Type: "unknown_thing", Kind: "array"}
			result := convertFieldToJSONSchema(field)
			Expect(result["type"]).To(Equal("array"))
			items, ok := result["items"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(items).To(BeEmpty())
		})
	})

	Context("component reference types", func() {
		DescribeTable("should map to object",
			func(benthosType string) {
				field := FieldSpec{Name: "testField", Type: benthosType}
				result := convertFieldToJSONSchema(field)
				Expect(result["type"]).To(Equal("object"))
			},
			Entry("input", "input"),
			Entry("output", "output"),
			Entry("processor", "processor"),
			Entry("scanner", "scanner"),
		)
	})

	Context("unknown type handling", func() {
		It("should return empty schema for unknown type", func() {
			field := FieldSpec{Name: "claims", Type: "unknown"}
			result := convertFieldToJSONSchema(field)
			Expect(result).NotTo(HaveKey("type"))
		})
	})

	Context("convertPluginToJSONSchema (modbus-like complex plugin)", func() {
		It("should convert a modbus-like plugin with mixed field types", func() {
			plugin := PluginSpec{
				Name:        "modbus",
				Type:        "input",
				Source:      "benthos-umh",
				Summary:     "Reads data from Modbus devices",
				Description: "This input plugin enables Benthos to read data directly from Modbus devices.",
				FieldOrder:  []string{"controller", "slaveIDs", "addresses", "workarounds"},
				Config: map[string]FieldSpec{
					"controller": {
						Name:        "controller",
						Type:        "string",
						Description: "The Modbus controller address",
						Required:    true,
						Default:     "tcp://localhost:502",
					},
					"slaveIDs": {
						Name:        "slaveIDs",
						Type:        "int",
						Kind:        "array",
						Description: "Slave IDs to poll",
					},
					"addresses": {
						Name:        "addresses",
						Type:        "object",
						Kind:        "array",
						Description: "Register addresses to read",
						Children: []FieldSpec{
							{Name: "name", Type: "string", Required: true},
							{Name: "register", Type: "string", Default: "holding"},
							{Name: "address", Type: "int", Required: true},
						},
					},
					"workarounds": {
						Name:        "workarounds",
						Type:        "object",
						Kind:        "",
						Description: "Modbus workarounds",
						Advanced:    true,
						Children: []FieldSpec{
							{Name: "pauseAfterConnect", Type: "string", Default: "0s"},
							{Name: "oneRequestPerField", Type: "bool", Default: false},
						},
					},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			// Top-level checks
			Expect(result["type"]).To(Equal("object"))
			Expect(result["description"]).To(Equal("This input plugin enables Benthos to read data directly from Modbus devices."))

			propertiesOM, ok := result["properties"].(*orderedMap)
			Expect(ok).To(BeTrue())
			properties := propertiesOM.asMap()

			// controller: simple string field
			controller, ok := properties["controller"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(controller["type"]).To(Equal("string"))
			Expect(controller["default"]).To(Equal("tcp://localhost:502"))

			// slaveIDs: int array (kind="array", type="int")
			slaveIDs, ok := properties["slaveIDs"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(slaveIDs["type"]).To(Equal("array"))
			slaveIDsItems, ok := slaveIDs["items"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(slaveIDsItems["type"]).To(Equal("number"))

			// addresses: object array with nested children
			addresses, ok := properties["addresses"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(addresses["type"]).To(Equal("array"))
			Expect(addresses).NotTo(HaveKey("properties"), "object array should not have properties at top level")
			addressItems, ok := addresses["items"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(addressItems["type"]).To(Equal("object"))
			addressItemProps := addressItems["properties"].(*orderedMap).asMap()
			Expect(addressItemProps).To(HaveKey("name"))
			Expect(addressItemProps).To(HaveKey("register"))
			Expect(addressItemProps).To(HaveKey("address"))

			// workarounds: nested object (no array wrapper)
			workarounds, ok := properties["workarounds"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(workarounds["type"]).To(Equal("object"))
			Expect(workarounds["x-advanced"]).To(BeTrue())
			workaroundProps := workarounds["properties"].(*orderedMap).asMap()
			Expect(workaroundProps).To(HaveKey("pauseAfterConnect"))
			Expect(workaroundProps).To(HaveKey("oneRequestPerField"))

			// Required array should include controller
			required, ok := result["required"].([]string)
			Expect(ok).To(BeTrue())
			Expect(required).To(ContainElement("controller"))
		})
	})

	Context("field order preservation in JSON output", func() {
		It("should emit properties in FieldOrder, not alphabetical order", func() {
			// Fields intentionally in non-alphabetical order: z_field, a_field, m_field
			plugin := PluginSpec{
				Name: "order-test",
				Type: "input",
				Config: map[string]FieldSpec{
					"z_field": {Name: "z_field", Type: "string"},
					"a_field": {Name: "a_field", Type: "string"},
					"m_field": {Name: "m_field", Type: "string"},
				},
				FieldOrder: []string{"z_field", "a_field", "m_field"},
			}

			result := convertPluginToJSONSchema(plugin)
			om := result["properties"].(*orderedMap)

			// Keys must be in insertion (FieldOrder) order, not sorted
			Expect(om.keys).To(Equal([]string{"z_field", "a_field", "m_field"}))
		})

		It("should emit properties in FieldOrder order in marshaled JSON", func() {
			plugin := PluginSpec{
				Name: "order-test",
				Type: "input",
				Config: map[string]FieldSpec{
					"z_field": {Name: "z_field", Type: "string"},
					"a_field": {Name: "a_field", Type: "string"},
					"m_field": {Name: "m_field", Type: "string"},
				},
				FieldOrder: []string{"z_field", "a_field", "m_field"},
			}

			result := convertPluginToJSONSchema(plugin)
			jsonBytes, err := json.Marshal(result["properties"])
			Expect(err).NotTo(HaveOccurred())
			jsonStr := string(jsonBytes)

			zPos := strings.Index(jsonStr, `"z_field"`)
			aPos := strings.Index(jsonStr, `"a_field"`)
			mPos := strings.Index(jsonStr, `"m_field"`)
			Expect(zPos).To(BeNumerically("<", aPos), "z_field must appear before a_field in JSON")
			Expect(aPos).To(BeNumerically("<", mPos), "a_field must appear before m_field in JSON")
		})
	})

	Context("inline-value plugins (e.g. bloblang)", func() {
		// The bloblang processor's entire config is a mapping string, e.g.
		//   - bloblang: |-
		//       root = this
		// so its schema must be type:string. Typing it as object made the editor
		// flag every valid mapping with "Expected object but received string". (ENG-4926)
		It("should emit type:string, not object, for a bloblang-like inline config", func() {
			plugin := PluginSpec{
				Name:        "bloblang",
				Type:        "processor",
				Description: "Executes a Bloblang mapping on messages.",
				RootType:    "string",
				RootKind:    "scalar",
			}

			result := convertPluginToJSONSchema(plugin)

			Expect(result["type"]).To(Equal("string"))
			Expect(result["description"]).To(Equal("Executes a Bloblang mapping on messages."))
			// A scalar carries none of the object machinery.
			Expect(result).NotTo(HaveKey("properties"))
			Expect(result).NotTo(HaveKey("additionalProperties"))
		})

		It("should emit type:array for an inline array config (e.g. try/for_each)", func() {
			plugin := PluginSpec{
				Name:     "try",
				Type:     "processor",
				RootType: "processor",
				RootKind: "array",
			}

			result := convertPluginToJSONSchema(plugin)

			Expect(result["type"]).To(Equal("array"))
			items, ok := result["items"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(items["type"]).To(Equal("object"))
		})
	})

	Context("anonymous list plugins (e.g. switch, group_by)", func() {
		// The switch processor's config is a list of case objects. Its schema
		// must be an array of case objects; an object with the case fields
		// made the editor flag every valid switch pipeline with "Expected
		// object but received array". (ENG-8842)
		It("should emit an array of case objects for a switch-like root", func() {
			plugin := PluginSpec{
				Name:     "switch",
				Type:     "processor",
				RootType: "object",
				RootKind: "array",
				RootChildren: []FieldSpec{
					{Name: "check", Type: "string", Kind: "scalar", Default: ""},
					{Name: "processors", Type: "processor", Kind: "array", Default: []any{}},
					{Name: "fallthrough", Type: "bool", Kind: "scalar", Default: false, Advanced: true},
					{Name: "continue", Type: "bool", Kind: "scalar", Default: false, Advanced: true},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			Expect(result["type"]).To(Equal("array"))
			items, ok := result["items"].(map[string]any)
			Expect(ok).To(BeTrue(), "items should be a map")
			Expect(items["type"]).To(Equal("object"))
			Expect(items["additionalProperties"]).To(BeFalse())
			properties, ok := items["properties"].(*orderedMap)
			Expect(ok).To(BeTrue(), "items properties should be an ordered map")
			for _, name := range []string{"check", "processors", "fallthrough", "continue"} {
				Expect(properties.asMap()).To(HaveKey(name))
			}
			// Every case field has a default, so none is required.
			Expect(items).NotTo(HaveKey("required"))
		})

		It("should require the fields without a default in a case object", func() {
			plugin := PluginSpec{
				Name:     "group_by",
				Type:     "processor",
				RootType: "object",
				RootKind: "array",
				RootChildren: []FieldSpec{
					{Name: "check", Type: "string", Kind: "scalar", Required: true},
					{Name: "processors", Type: "processor", Kind: "array", Default: []any{}},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			items, ok := result["items"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(items["required"]).To(Equal([]string{"check"}))
		})

		It("should keep the value structure of an anonymous map root", func() {
			// No plugin has a map root today; the schema must still describe
			// it, and the object machinery must not clobber the value schema
			// with additionalProperties: false.
			plugin := PluginSpec{
				Name:     "named_things",
				Type:     "processor",
				RootType: "object",
				RootKind: "map",
				RootChildren: []FieldSpec{
					{Name: "value", Type: "string", Kind: "scalar", Required: true},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			Expect(result["type"]).To(Equal("object"))
			value, ok := result["additionalProperties"].(map[string]any)
			Expect(ok).To(BeTrue(), "the map values keep their structure")
			Expect(value["required"]).To(Equal([]string{"value"}))
			Expect(result).NotTo(HaveKey("properties"), "a container root has no fields of its own")
		})

		It("should keep the element structure of an anonymous 2d-array root", func() {
			plugin := PluginSpec{
				Name:     "tiers",
				Type:     "processor",
				RootType: "object",
				RootKind: "2darray",
				RootChildren: []FieldSpec{
					{Name: "name", Type: "string", Kind: "scalar", Required: true},
				},
			}

			result := convertPluginToJSONSchema(plugin)

			Expect(result["type"]).To(Equal("array"))
			items, ok := result["items"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(items["type"]).To(Equal("array"))
			inner, ok := items["items"].(map[string]any)
			Expect(ok).To(BeTrue())
			Expect(inner["required"]).To(Equal([]string{"name"}))
		})
	})

	Context("nested container fields", func() {
		// workflow's branch order is a list of tiers, each a list of branch
		// names: order: [["foo", "bar"], ["baz"]].
		It("should emit an array of arrays for a kind=2darray field (e.g. workflow order)", func() {
			field := FieldSpec{
				Name:    "order",
				Type:    "string",
				Kind:    "2darray",
				Default: []any{},
			}

			result := convertFieldToJSONSchema(field)

			Expect(result["type"]).To(Equal("array"))
			items, ok := result["items"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(items["type"]).To(Equal("array"))
			inner, ok := items["items"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(inner["type"]).To(Equal("string"))
		})

		// A 2d array of objects has no real field today; when one appears, its
		// children must reach the innermost items, not the outer array.
		It("should carry the children of a 2d-array field of objects into its inner items", func() {
			field := FieldSpec{
				Name: "tiers",
				Type: "object",
				Kind: "2darray",
				Children: []FieldSpec{
					{Name: "name", Type: "string", Kind: "scalar", Required: true},
				},
			}

			result := convertFieldToJSONSchema(field)

			Expect(result["type"]).To(Equal("array"))
			Expect(result).NotTo(HaveKey("properties"), "the outer array has no properties of its own")
			items, ok := result["items"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(items["type"]).To(Equal("array"))
			item, ok := items["items"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(item["type"]).To(Equal("object"))
			Expect(item["required"]).To(Equal([]string{"name"}))
			Expect(item["additionalProperties"]).To(BeFalse())
		})

		It("should degrade an unrecognized kind to the element type, the workflow.order bug shape", func() {
			// No field carries this kind today; when Benthos grows one, the
			// export must lose the container — visibly, via the stderr warning
			// — rather than invent a schema for a kind it does not know.
			field := FieldSpec{
				Name: "mystery",
				Type: "string",
				Kind: "3darray",
			}
			var warned bytes.Buffer
			original := warnings
			warnings = &warned
			DeferCleanup(func() { warnings = original })

			result := convertFieldToJSONSchema(field)

			Expect(result["type"]).To(Equal("string"), "the element type is all that is known")
			Expect(result).NotTo(HaveKey("items"))
			Expect(warned.String()).To(ContainSubstring(`unrecognized Benthos kind "3darray"`))
		})

		// workflow's branches map each branch name to a branch object whose
		// children describe the value's fields.
		It("should describe one map value from the children of a structured map field (e.g. workflow branches)", func() {
			field := FieldSpec{
				Name: "branches",
				Type: "object",
				Kind: "map",
				Children: []FieldSpec{
					{Name: "request_map", Type: "string", Kind: "scalar", Default: ""},
					{Name: "processors", Type: "processor", Kind: "array", Required: true},
					{Name: "result_map", Type: "string", Kind: "scalar", Default: ""},
				},
			}

			result := convertFieldToJSONSchema(field)

			Expect(result["type"]).To(Equal("object"))
			value, ok := result["additionalProperties"].(map[string]interface{})
			Expect(ok).To(BeTrue())
			Expect(value["type"]).To(Equal("object"))
			properties, ok := value["properties"].(*orderedMap)
			Expect(ok).To(BeTrue())
			for _, name := range []string{"request_map", "processors", "result_map"} {
				Expect(properties.asMap()).To(HaveKey(name))
			}
			Expect(value["required"]).To(Equal([]string{"processors"}))
			Expect(value["additionalProperties"]).To(BeFalse())
		})
	})
})
