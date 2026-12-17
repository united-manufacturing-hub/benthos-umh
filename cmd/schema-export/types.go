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
	"time"
)

// SchemaOutput represents the complete schema in "benthos" format (UI format).
// Used by Management Console UI for rendering plugin configuration forms.
// Contains UMH-specific fields (source, summary) not present in JSON Schema format.
// For JSON Schema Draft-07 format (Monaco editor), use generateJSONSchema().
type SchemaOutput struct {
	Metadata   Metadata              `json:"metadata"`
	Inputs     map[string]PluginSpec `json:"inputs"`
	Processors map[string]PluginSpec `json:"processors"`
	Outputs    map[string]PluginSpec `json:"outputs"`
}

// Metadata contains information about the schema export
type Metadata struct {
	BenthosVersion    string    `json:"benthos_version"`
	GeneratedAt       time.Time `json:"generated_at"`
	BenthosUMHVersion string    `json:"benthos_umh_version"`
}

// PluginSpec represents a single Benthos plugin specification
type PluginSpec struct {
	Name        string               `json:"name"`
	Type        string               `json:"type"`
	Source      string               `json:"source"` // "benthos-umh" | "upstream"
	Summary     string               `json:"summary"`
	Description string               `json:"description,omitempty"`
	Config      map[string]FieldSpec `json:"config"`
	FieldOrder  []string             `json:"field_order"` // preserves Go struct declaration order
	// Set when the config is one inline value or one anonymous container,
	// not an object of named fields. RootType is the element type ("string"
	// for a bloblang mapping, "object" for switch cases, "processor" for the
	// catch processor list), RootKind its container kind: one of Benthos'
	// "scalar", "array", "2darray" or "map".
	RootType string `json:"-"`
	RootKind string `json:"-"`
	// RootChildren describes one list item or map value when the root is an
	// anonymous container (e.g. the fields of one switch case). Empty when
	// the root is an inline scalar or a container of plain components.
	RootChildren []FieldSpec `json:"-"`
}

// MarshalJSON serializes PluginSpec with Config keys in FieldOrder order.
// Without this, json.Marshal would sort map keys alphabetically.
func (p PluginSpec) MarshalJSON() ([]byte, error) {
	type pluginSpecJSON struct {
		Name        string      `json:"name"`
		Type        string      `json:"type"`
		Source      string      `json:"source"`
		Summary     string      `json:"summary"`
		Description string      `json:"description,omitempty"`
		Config      *orderedMap `json:"config"`
		FieldOrder  []string    `json:"field_order"`
		RootType    string      `json:"root_type,omitempty"`
		RootKind    string      `json:"root_kind,omitempty"`
		// RootChildren keeps the case fields of an anonymous object list
		// (e.g. switch) available to the Management Console.
		RootChildren []FieldSpec `json:"root_children,omitempty"`
	}

	// FieldOrder and Config are populated in lockstep by extractFields,
	// so FieldOrder always covers every Config key.
	config := newOrderedMap()
	for _, name := range p.FieldOrder {
		if field, ok := p.Config[name]; ok {
			config.set(name, field)
		}
	}

	return json.Marshal(pluginSpecJSON{
		Name:         p.Name,
		Type:         p.Type,
		Source:       p.Source,
		Summary:      p.Summary,
		Description:  p.Description,
		Config:       config,
		FieldOrder:   p.FieldOrder,
		RootType:     p.RootType,
		RootKind:     p.RootKind,
		RootChildren: p.RootChildren,
	})
}

// FieldSpec represents a single configuration field
type FieldSpec struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Kind        string `json:"kind"`
	Description string `json:"description"`
	// Required puts an asterisk on the field in the Management Console form.
	// A plugin field is required unless it has .Default() or .Optional().
	// A field with children is also not required when none of its children is required.
	Required bool        `json:"required"`
	Default  interface{} `json:"default"`
	// Examples are shown under the field in the Management Console as a hint.
	// An enum-like field lists every valid value, and a boolean lists true and false.
	// A number lists only its default, unless another value is a meaningful threshold.
	// A string list shows one example with one item and one with several.
	Examples []interface{} `json:"examples,omitempty"`
	Options  []string      `json:"options,omitempty"`
	// Advanced hides the field behind the form's advanced toggle.
	Advanced   bool `json:"advanced,omitempty"`
	Deprecated bool `json:"deprecated,omitempty"`
	// Secret makes the Management Console mask the value in the form.
	// A field gets it from .Secret() in the plugin spec.
	Secret   bool        `json:"secret,omitempty"`
	Children []FieldSpec `json:"children,omitempty"` // For nested objects/arrays
}
