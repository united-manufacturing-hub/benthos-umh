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
	"encoding/json"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("detectSource", func() {
	DescribeTable("should correctly identify plugin sources",
		func(pluginName, expectedSource string) {
			result := detectSource(pluginName)
			Expect(result).To(Equal(expectedSource))
		},
		// UMH plugins (auto-detected from *_plugin directories)
		Entry("opcua", "opcua", "benthos-umh"),
		Entry("modbus", "modbus", "benthos-umh"),
		Entry("s7comm", "s7comm", "benthos-umh"),
		Entry("sparkplug_b", "sparkplug_b", "benthos-umh"),
		Entry("tag_processor", "tag_processor", "benthos-umh"),
		Entry("uns", "uns", "benthos-umh"),
		Entry("ads", "ads", "benthos-umh"),
		// Upstream Benthos plugins
		Entry("kafka", "kafka", "upstream"),
		Entry("http_client", "http_client", "upstream"),
		Entry("unknown_plugin", "unknown_plugin", "upstream"),
	)
})

var _ = Describe("extractFields", func() {
	Context("when given a simple scalar field", func() {
		It("should extract field correctly", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "controller",
						"type":        "string",
						"kind":        "scalar",
						"description": "Controller address",
						"is_optional": false,
						"is_advanced": false,
						"default":     "tcp://localhost:502",
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields).To(HaveLen(1))
			Expect(fields["controller"].Name).To(Equal("controller"))
			Expect(fields["controller"].Type).To(Equal("string"))
			Expect(fields["controller"].Kind).To(Equal("scalar"))
			Expect(fields["controller"].Description).To(Equal("Controller address"))
			// Field has default, so not required (Benthos will use default if omitted)
			Expect(fields["controller"].Required).To(BeFalse())
			Expect(fields["controller"].Advanced).To(BeFalse())
			Expect(fields["controller"].Default).To(Equal("tcp://localhost:502"))
			Expect(fields["controller"].Children).To(BeEmpty())
		})
	})

	Context("when given an array of primitives", func() {
		It("should have empty children", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "slaveIDs",
						"type":        "int",
						"kind":        "array",
						"description": "Slave IDs",
						"is_optional": false,
						"is_advanced": false,
						"children":    []interface{}{},
						"default":     []interface{}{1},
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields).To(HaveLen(1))
			Expect(fields["slaveIDs"].Name).To(Equal("slaveIDs"))
			Expect(fields["slaveIDs"].Type).To(Equal("int"))
			Expect(fields["slaveIDs"].Kind).To(Equal("array"))
			Expect(fields["slaveIDs"].Children).To(BeEmpty())
			Expect(fields["slaveIDs"].Default).To(Equal([]interface{}{1}))
		})
	})

	Context("when given an array of objects", func() {
		It("should populate children with nested fields", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "addresses",
						"type":        "object",
						"kind":        "array",
						"description": "Address list",
						"is_optional": false,
						"is_advanced": false,
						"children": []interface{}{
							map[string]interface{}{
								"name":        "name",
								"type":        "string",
								"kind":        "scalar",
								"description": "Address name",
								"is_optional": false,
								"is_advanced": false,
							},
							map[string]interface{}{
								"name":        "register",
								"type":        "string",
								"kind":        "scalar",
								"description": "Register type",
								"is_optional": false,
								"is_advanced": false,
							},
						},
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields).To(HaveLen(1))
			Expect(fields["addresses"].Name).To(Equal("addresses"))
			Expect(fields["addresses"].Type).To(Equal("object"))
			Expect(fields["addresses"].Kind).To(Equal("array"))
			Expect(fields["addresses"].Children).To(HaveLen(2))
			Expect(fields["addresses"].Children[0].Name).To(Equal("name"))
			Expect(fields["addresses"].Children[0].Type).To(Equal("string"))
			Expect(fields["addresses"].Children[1].Name).To(Equal("register"))
			Expect(fields["addresses"].Children[1].Type).To(Equal("string"))
		})
	})

	Context("when given fields with optional and advanced flags", func() {
		It("should map is_optional to Required correctly", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "required_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "Required field",
						"is_optional": false,
						"is_advanced": false,
					},
					map[string]interface{}{
						"name":        "optional_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "Optional field",
						"is_optional": true,
						"is_advanced": false,
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields["required_field"].Required).To(BeTrue())
			Expect(fields["optional_field"].Required).To(BeFalse())
		})

		It("should treat fields with defaults as not required even without is_optional", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "field_with_default",
						"type":        "int",
						"kind":        "scalar",
						"description": "Field with default but no .Optional()",
						"is_optional": false,
						"is_advanced": true,
						"default":     10000,
					},
					map[string]interface{}{
						"name":        "field_without_default",
						"type":        "string",
						"kind":        "scalar",
						"description": "Field without default",
						"is_optional": false,
						"is_advanced": false,
					},
				},
			}

			fields, _ := extractFields(configObj)

			// Field with default should NOT be required (Benthos won't fail if omitted)
			Expect(fields["field_with_default"].Required).To(BeFalse())
			// Field without default and not optional SHOULD be required
			Expect(fields["field_without_default"].Required).To(BeTrue())
		})

		It("should set Advanced and Deprecated flags correctly", func() {
			configObj := map[string]any{
				"children": []any{
					map[string]any{
						"name":        "basic_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "Basic field",
						"is_optional": false,
						"is_advanced": false,
					},
					map[string]any{
						"name":          "advanced_field",
						"type":          "string",
						"kind":          "scalar",
						"description":   "Advanced field",
						"is_optional":   false,
						"is_advanced":   true,
						"is_deprecated": true,
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields["basic_field"].Advanced).To(BeFalse())
			Expect(fields["basic_field"].Deprecated).To(BeFalse())
			Expect(fields["advanced_field"].Advanced).To(BeTrue())
			Expect(fields["advanced_field"].Deprecated).To(BeTrue())
		})
	})

	Context("when given fields with examples and options", func() {
		It("should extract examples array", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "example_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "Field with examples",
						"is_optional": false,
						"is_advanced": false,
						"examples":    []interface{}{"example1", "example2"},
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields["example_field"].Examples).To(HaveLen(2))
			Expect(fields["example_field"].Examples[0]).To(Equal("example1"))
			Expect(fields["example_field"].Examples[1]).To(Equal("example2"))
		})

		It("should extract options array", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "option_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "Field with options",
						"is_optional": false,
						"is_advanced": false,
						"options":     []interface{}{"option1", "option2", "option3"},
					},
				},
			}

			fields, _ := extractFields(configObj)

			Expect(fields["option_field"].Options).To(HaveLen(3))
			Expect(fields["option_field"].Options[0]).To(Equal("option1"))
			Expect(fields["option_field"].Options[1]).To(Equal("option2"))
			Expect(fields["option_field"].Options[2]).To(Equal("option3"))
		})
	})

	Context("when preserving field declaration order", func() {
		It("should return field names in children array order, not alphabetical", func() {
			// Children deliberately in non-alphabetical order: z, a, m
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "z_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "Z field",
						"is_optional": false,
						"is_advanced": false,
					},
					map[string]interface{}{
						"name":        "a_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "A field",
						"is_optional": false,
						"is_advanced": false,
					},
					map[string]interface{}{
						"name":        "m_field",
						"type":        "string",
						"kind":        "scalar",
						"description": "M field",
						"is_optional": false,
						"is_advanced": false,
					},
				},
			}

			_, order := extractFields(configObj)

			Expect(order).To(Equal([]string{"z_field", "a_field", "m_field"}),
				"FieldOrder must preserve children array order, not sort alphabetically")
		})

		It("should skip empty-name fields and not include them in order", func() {
			configObj := map[string]interface{}{
				"children": []interface{}{
					map[string]interface{}{
						"name":        "first",
						"type":        "string",
						"kind":        "scalar",
						"description": "First",
						"is_optional": false,
						"is_advanced": false,
					},
					map[string]interface{}{
						"name":        "",
						"type":        "string",
						"kind":        "scalar",
						"description": "Unnamed — should be skipped",
						"is_optional": false,
						"is_advanced": false,
					},
					map[string]interface{}{
						"name":        "third",
						"type":        "string",
						"kind":        "scalar",
						"description": "Third",
						"is_optional": false,
						"is_advanced": false,
					},
				},
			}

			fields, order := extractFields(configObj)

			Expect(fields).To(HaveLen(2))
			Expect(order).To(Equal([]string{"first", "third"}))
		})
	})
})

var _ = Describe("extractFields secret flag", func() {
	It("should keep is_secret and leave other fields unflagged", func() {
		configObj := map[string]interface{}{
			"children": []interface{}{
				map[string]interface{}{
					"name":        "username",
					"type":        "string",
					"kind":        "scalar",
					"is_optional": true,
				},
				map[string]interface{}{
					"name":        "password",
					"type":        "string",
					"kind":        "scalar",
					"is_optional": true,
					"is_secret":   true,
				},
			},
		}

		fields, _ := extractFields(configObj)

		Expect(fields["password"].Secret).To(BeTrue())
		Expect(fields["username"].Secret).To(BeFalse())
	})
})

var _ = Describe("generateSchemas secret flag", func() {
	It("should flag secret fields in the generated schema of the registered plugins", func() {
		schema, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		var secrets int
		for _, plugins := range []map[string]PluginSpec{schema.Inputs, schema.Processors, schema.Outputs} {
			for _, plugin := range plugins {
				for _, field := range plugin.Config {
					if field.Secret {
						secrets++
					}
				}
			}
		}

		Expect(secrets).To(BeNumerically(">", 0))
	})
})

var _ = Describe("FieldSpec JSON secret key", func() {
	It("should write secret into the benthos-format JSON only for secret fields", func() {
		secret, err := json.Marshal(FieldSpec{Name: "password", Secret: true})
		Expect(err).NotTo(HaveOccurred())
		plain, err := json.Marshal(FieldSpec{Name: "username"})
		Expect(err).NotTo(HaveOccurred())

		Expect(string(secret)).To(ContainSubstring(`"secret":true`))
		Expect(string(plain)).NotTo(ContainSubstring("secret"))
	})
})

var _ = Describe("extractFieldsArray", func() {
	Context("when a child field is secret", func() {
		It("should keep is_secret on the child", func() {
			childFields := []interface{}{
				map[string]interface{}{
					"name":      "token",
					"type":      "string",
					"kind":      "scalar",
					"is_secret": true,
				},
			}

			result := extractFieldsArray(childFields)

			Expect(result).To(HaveLen(1))
			Expect(result[0].Secret).To(BeTrue())
		})
	})

	Context("when a child field has no name", func() {
		It("should skip it", func() {
			childFields := []interface{}{
				map[string]interface{}{"type": "string", "kind": "scalar"},
				map[string]interface{}{"name": "check", "type": "string", "kind": "scalar"},
			}

			result := extractFieldsArray(childFields)

			Expect(result).To(HaveLen(1))
			Expect(result[0].Name).To(Equal("check"))
		})
	})

	Context("when given an array of field definitions", func() {
		It("should convert to FieldSpec slice", func() {
			childFields := []interface{}{
				map[string]interface{}{
					"name":        "field1",
					"type":        "string",
					"kind":        "scalar",
					"description": "First field",
					"is_optional": false,
					"is_advanced": false,
				},
				map[string]interface{}{
					"name":        "field2",
					"type":        "int",
					"kind":        "scalar",
					"description": "Second field",
					"is_optional": true,
					"is_advanced": false,
				},
			}

			result := extractFieldsArray(childFields)

			Expect(result).To(HaveLen(2))
			Expect(result[0].Name).To(Equal("field1"))
			Expect(result[0].Type).To(Equal("string"))
			Expect(result[0].Required).To(BeTrue())
			Expect(result[1].Name).To(Equal("field2"))
			Expect(result[1].Type).To(Equal("int"))
			Expect(result[1].Required).To(BeFalse())
		})
	})
})

var _ = Describe("generateSchemas", func() {
	Context("when generating schemas", func() {
		It("should return SchemaOutput with populated maps", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())
			Expect(result).NotTo(BeNil())
			Expect(result.Metadata.BenthosVersion).NotTo(BeEmpty())
			// Verify maps are populated with actual plugins, not just initialized
			Expect(result.Inputs).ToNot(BeEmpty(), "Should have at least one input plugin")
			Expect(result.Processors).ToNot(BeEmpty(), "Should have at least one processor plugin")
			Expect(result.Outputs).ToNot(BeEmpty(), "Should have at least one output plugin")
		})

		It("should include UMH plugins in inputs", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			// These UMH input plugins MUST exist - fail if missing
			umhInputs := []string{"opcua", "modbus", "s7comm", "sparkplug_b", "sensorconnect"}
			for _, pluginName := range umhInputs {
				Expect(result.Inputs).To(HaveKey(pluginName), "Missing required UMH input plugin: %s", pluginName)
				plugin := result.Inputs[pluginName]
				Expect(plugin.Source).To(Equal("benthos-umh"), "Plugin %s should be from benthos-umh", pluginName)
				Expect(plugin.Name).To(Equal(pluginName))
				Expect(plugin.Type).To(Equal("input"))
			}
		})

		It("should include UMH plugins in processors", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			// These UMH processor plugins MUST exist - fail if missing
			umhProcessors := []string{"tag_processor", "stream_processor", "downsampler", "topic_browser"}
			for _, pluginName := range umhProcessors {
				Expect(result.Processors).To(HaveKey(pluginName), "Missing required UMH processor plugin: %s", pluginName)
				plugin := result.Processors[pluginName]
				Expect(plugin.Source).To(Equal("benthos-umh"), "Plugin %s should be from benthos-umh", pluginName)
				Expect(plugin.Name).To(Equal(pluginName))
				Expect(plugin.Type).To(Equal("processor"))
			}
		})

		It("should include UMH plugins in outputs", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			// UNS output plugin MUST exist - fail if missing
			Expect(result.Outputs).To(HaveKey("uns"), "Missing required UMH output plugin: uns")
			plugin := result.Outputs["uns"]
			Expect(plugin.Source).To(Equal("benthos-umh"))
			Expect(plugin.Name).To(Equal("uns"))
			Expect(plugin.Type).To(Equal("output"))
		})

		It("should include upstream Benthos plugins", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			// Check that we have some upstream plugins
			upstreamCount := 0
			for _, plugin := range result.Inputs {
				if plugin.Source == "upstream" {
					upstreamCount++
				}
			}
			Expect(upstreamCount).To(BeNumerically(">", 0), "Should have at least some upstream input plugins")
		})

		It("should set metadata timestamp", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Metadata.GeneratedAt.IsZero()).To(BeFalse())
		})

		It("should set metadata versions", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())
			Expect(result.Metadata.BenthosVersion).NotTo(BeEmpty())
			Expect(result.Metadata.BenthosUMHVersion).NotTo(BeEmpty())
		})

		It("should populate FieldOrder with same keys as Config", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			for name, plugin := range result.Inputs {
				Expect(plugin.FieldOrder).To(HaveLen(len(plugin.Config)),
					"input %s: FieldOrder length must match Config length", name)
				for _, key := range plugin.FieldOrder {
					Expect(plugin.Config).To(HaveKey(key),
						"input %s: FieldOrder key %q not found in Config", name, key)
				}
			}
		})

		It("should preserve non-alphabetical field order for modbus plugin", func() {
			result, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			modbus, ok := result.Inputs["modbus"]
			Expect(ok).To(BeTrue(), "modbus plugin must exist")
			Expect(modbus.FieldOrder).NotTo(BeEmpty(), "modbus FieldOrder must be populated")

			// FieldOrder must NOT be sorted alphabetically — if it were, this would be a bug.
			// Verify that FieldOrder differs from its sorted version for at least this plugin.
			sorted := make([]string, len(modbus.FieldOrder))
			copy(sorted, modbus.FieldOrder)
			for i := 0; i < len(sorted)-1; i++ {
				for j := i + 1; j < len(sorted); j++ {
					if sorted[i] > sorted[j] {
						sorted[i], sorted[j] = sorted[j], sorted[i]
					}
				}
			}
			Expect(modbus.FieldOrder).NotTo(Equal(sorted),
				"modbus FieldOrder must not be alphabetically sorted — it should reflect Go struct order")
		})
	})
})

var _ = Describe("anonymous container configs (e.g. switch, group_by)", func() {
	// The switch processor's entire config is a list of case objects, e.g.
	//   - switch:
	//       - check: this.type == "foo"
	//         processors: [...]
	// so the case fields belong to one list item, not to the plugin. Hoisting
	// them to the plugin root made the editor flag every valid switch with
	// "Expected object but received array". (ENG-8842)
	It("should export switch as a list of cases, not a case-shaped object", func() {
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		sw, ok := result.Processors["switch"]
		Expect(ok).To(BeTrue(), "switch processor must exist")
		Expect(sw.Config).To(BeEmpty(), "the case fields are not the plugin's fields")
		Expect(sw.RootType).To(Equal("object"))
		Expect(sw.RootKind).To(Equal("array"))
		Expect(sw.RootChildren).To(HaveLen(4))
		names := []string{}
		for _, c := range sw.RootChildren {
			names = append(names, c.Name)
		}
		Expect(names).To(Equal([]string{"check", "processors", "fallthrough", "continue"}))
	})

	It("should export group_by cases with the required check field", func() {
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		gb, ok := result.Processors["group_by"]
		Expect(ok).To(BeTrue(), "group_by processor must exist")
		Expect(gb.RootKind).To(Equal("array"))
		found := false
		for _, c := range gb.RootChildren {
			if c.Name == "check" {
				found = true
				// benthos lint rejects a group_by case without check.
				Expect(c.Required).To(BeTrue(), "group_by check must stay required")
			}
		}
		Expect(found).To(BeTrue(), "group_by case must have a check field")
	})

	It("should export reject_errored as open for the child output, not as an object that rejects everything", func() {
		// reject_errored's config is one anonymous single output component.
		// The object machinery used to turn it into an object with
		// additionalProperties: false and no properties, which rejects every
		// valid child output configuration (ENG-8842).
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		re, ok := result.Outputs["reject_errored"]
		Expect(ok).To(BeTrue(), "reject_errored output must exist")
		Expect(re.Config).To(BeEmpty())
		Expect(re.RootType).To(Equal("output"))
		Expect(re.RootKind).To(Equal("scalar"))
		Expect(re.RootChildren).To(BeEmpty())

		schema := convertPluginToJSONSchema(re)
		Expect(schema["type"]).To(Equal("object"))
		Expect(schema).NotTo(HaveKey("additionalProperties"),
			"a child output's configuration must not be rejected property by property")
		Expect(schema).NotTo(HaveKey("properties"))
	})

	It("should keep container and inline roots apart from named fields", func() {
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		// A processor-list root (catch) keeps its empty config and root type.
		catch, ok := result.Processors["catch"]
		Expect(ok).To(BeTrue(), "catch processor must exist")
		Expect(catch.Config).To(BeEmpty())
		Expect(catch.RootType).To(Equal("processor"))
		Expect(catch.RootKind).To(Equal("array"))
		Expect(catch.RootChildren).To(BeEmpty())

		// An inline scalar root (bloblang) is unchanged.
		bloblang, ok := result.Processors["bloblang"]
		Expect(ok).To(BeTrue(), "bloblang processor must exist")
		Expect(bloblang.RootType).To(Equal("string"))
		Expect(bloblang.RootKind).To(Equal("scalar"))
		Expect(bloblang.Config).To(BeEmpty())

		// A usual object root keeps its named fields.
		xml, ok := result.Processors["xml"]
		Expect(ok).To(BeTrue(), "xml processor must exist")
		Expect(xml.RootType).To(BeEmpty())
		Expect(xml.Config).To(HaveKey("operator"))
	})

	It("should serialize the case fields of an anonymous list in the benthos format", func() {
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		data, err := json.Marshal(result.Processors["switch"])
		Expect(err).NotTo(HaveOccurred())
		var raw map[string]any
		Expect(json.Unmarshal(data, &raw)).To(Succeed())
		Expect(raw).To(HaveKey("root_type"))
		Expect(raw).To(HaveKey("root_kind"))
		children, ok := raw["root_children"].([]any)
		Expect(ok).To(BeTrue())
		Expect(children).To(HaveLen(4))
	})

	It("should keep workflow's 2d-array order and its structured branches", func() {
		// workflow's mistranslations live in fields, not in its root; pin
		// them on the real plugin so a benthos upgrade that changes its spec
		// turns this red.
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		wf, ok := result.Processors["workflow"]
		Expect(ok).To(BeTrue(), "workflow processor must exist")
		Expect(wf.Config).To(HaveKey("order"))
		Expect(wf.Config["order"].Kind).To(Equal("2darray"),
			"workflow.order is a list of tiers of branch names")
		branches, ok := wf.Config["branches"]
		Expect(ok).To(BeTrue())
		found := false
		for _, child := range branches.Children {
			if child.Name == "processors" {
				found = true
				// benthos lint accepts a workflow branch without processors, but
				// the pipeline then fails to start, so the schema requires them.
				Expect(child.Required).To(BeTrue(), "a workflow branch must keep its required processors")
			}
		}
		Expect(found).To(BeTrue(), "workflow branches must have a processors field")
	})

	It("should keep the chat processors' tool parameter structure", func() {
		result, err := generateSchemas()
		Expect(err).NotTo(HaveOccurred())

		oc, ok := result.Processors["openai_chat_completion"]
		Expect(ok).To(BeTrue(), "openai_chat_completion processor must exist")
		tools, ok := oc.Config["tools"]
		Expect(ok).To(BeTrue())
		var parameters *FieldSpec
		for i := range tools.Children {
			if tools.Children[i].Name == "parameters" {
				parameters = &tools.Children[i]
			}
		}
		if Expect(parameters).NotTo(BeNil(), "tools must have a parameters field") {
			var props *FieldSpec
			for i := range parameters.Children {
				if parameters.Children[i].Name == "properties" {
					props = &parameters.Children[i]
				}
			}
			if Expect(props).NotTo(BeNil(), "parameters must have a properties map") {
				Expect(props.Kind).To(Equal("map"),
					"a tool's parameter properties are a map of parameter-property objects")
			}
		}
	})
})

var _ = Describe("getBenthosVersion", func() {
	Context("when retrieving Benthos version", func() {
		It("should return a non-empty version string", func() {
			version := getBenthosVersion()
			Expect(version).NotTo(BeEmpty())
		})
	})
})

var _ = Describe("getUMHVersion", func() {
	Context("when retrieving UMH version", func() {
		It("should return a non-empty version string", func() {
			version := getUMHVersion()
			Expect(version).NotTo(BeEmpty())
		})
	})
})

var _ = Describe("Version Flag Handling", func() {
	Context("when generating versioned filename", func() {
		It("should strip 'v' prefix from version", func() {
			result := generateVersionedFilename("v0.11.6")
			Expect(result).To(Equal("benthos-schemas-v0.11.6.json"))
		})

		It("should handle version without prefix", func() {
			result := generateVersionedFilename("0.11.6")
			Expect(result).To(Equal("benthos-schemas-v0.11.6.json"))
		})
	})
})

// Verifies JSON output structure required by Management Console
var _ = Describe("JSON Output Contract", func() {
	Context("when marshaling real schema to JSON", func() {
		It("should produce valid JSON with expected structure for downstream consumers", func() {
			schema, err := generateSchemas()
			Expect(err).NotTo(HaveOccurred())

			// Marshal to JSON
			jsonBytes, err := json.Marshal(schema)
			Expect(err).NotTo(HaveOccurred())

			// Parse and verify structure
			var result map[string]interface{}
			err = json.Unmarshal(jsonBytes, &result)
			Expect(err).NotTo(HaveOccurred())

			// Verify metadata structure (required by Management Console)
			Expect(result).To(HaveKey("metadata"))
			metadata := result["metadata"].(map[string]interface{})
			Expect(metadata).To(HaveKey("benthos_version"))
			Expect(metadata).To(HaveKey("benthos_umh_version"))
			Expect(metadata).To(HaveKey("generated_at"))

			// Verify plugin collections exist
			Expect(result).To(HaveKey("inputs"))
			Expect(result).To(HaveKey("processors"))
			Expect(result).To(HaveKey("outputs"))

			// Verify at least one UMH plugin has expected field structure
			inputs := result["inputs"].(map[string]interface{})
			Expect(inputs).To(HaveKey("modbus"))
			modbus := inputs["modbus"].(map[string]interface{})
			Expect(modbus).To(HaveKey("name"))
			Expect(modbus).To(HaveKey("type"))
			Expect(modbus).To(HaveKey("source"))
			Expect(modbus).To(HaveKey("config"))
			Expect(modbus["source"]).To(Equal("benthos-umh"))

			// Verify nested config fields work correctly
			config := modbus["config"].(map[string]interface{})
			Expect(config).ToNot(BeEmpty(), "Plugin should have config fields")
		})

		It("should preserve FieldOrder in benthos-format JSON output", func() {
			plugin := PluginSpec{
				Name:   "order-test",
				Type:   "input",
				Source: "benthos-umh",
				Config: map[string]FieldSpec{
					"z_field": {Name: "z_field", Type: "string"},
					"a_field": {Name: "a_field", Type: "string"},
					"m_field": {Name: "m_field", Type: "string"},
				},
				FieldOrder: []string{"z_field", "a_field", "m_field"},
			}

			jsonBytes, err := json.Marshal(plugin)
			Expect(err).NotTo(HaveOccurred())
			jsonStr := string(jsonBytes)

			zPos := strings.Index(jsonStr, `"z_field"`)
			aPos := strings.Index(jsonStr, `"a_field"`)
			mPos := strings.Index(jsonStr, `"m_field"`)
			Expect(zPos).To(BeNumerically("<", aPos), "z_field must appear before a_field in benthos JSON")
			Expect(aPos).To(BeNumerically("<", mPos), "a_field must appear before m_field in benthos JSON")
		})
	})
})
