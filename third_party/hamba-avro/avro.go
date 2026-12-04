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

// Package avro forwards the parts of github.com/hamba/avro/v2 that
// github.com/apache/pulsar-client-go uses to github.com/iskorotkov/avro/v2,
// the maintained fork with the decoder fixes. A go.mod replace cannot point
// at the fork directly, because the fork imports itself under its own path.
//
// If pulsar-client-go starts using more of the API, the build fails with an
// undefined symbol; add a forwarder here. Remove this module once
// pulsar-client-go imports the fork itself.
package avro

import (
	fork "github.com/iskorotkov/avro/v2"
)

// MaxMapAllocSize is the most entries Unmarshal decodes into one map. The
// value is the starting point that GHSA-mx64-mj3q-7prj recommends.
const MaxMapAllocSize = 10_000

// Schema is an Avro schema.
type Schema = fork.Schema

// config is used for every Marshal and Unmarshal call of this package.
var config = fork.Config{MaxMapAllocSize: MaxMapAllocSize}.Freeze()

// Parse parses a schema string.
func Parse(schema string) (Schema, error) {
	return fork.Parse(schema)
}

// Marshal returns the Avro encoding of v.
func Marshal(schema Schema, v any) ([]byte, error) {
	return config.Marshal(schema, v)
}

// Unmarshal parses the Avro encoded data and stores the result in v.
func Unmarshal(schema Schema, data []byte, v any) error {
	return config.Unmarshal(schema, data, v)
}
