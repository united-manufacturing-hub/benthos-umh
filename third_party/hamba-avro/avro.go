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

// Package avro stands in for github.com/hamba/avro/v2 in the benthos-umh
// build. The original module is archived and has no fix for
// GHSA-w8j3-pq8g-8m7w (CVE-2026-46385), GHSA-mc57-h6j3-3hmv (CVE-2026-46384)
// and GHSA-mx64-mj3q-7prj. The fixes are in the fork
// github.com/iskorotkov/avro/v2, but the fork imports itself under its own
// module path, so a plain go.mod replace directive cannot point at it.
//
// This package forwards the API that github.com/apache/pulsar-client-go, the
// only importer in the benthos binary, uses. It decodes with a map limit,
// because GHSA-mx64-mj3q-7prj stays open until MaxMapAllocSize is positive.
//
// If an upgrade of pulsar-client-go needs more of the API, the build fails
// with an undefined symbol. Add a forwarder for it here.
// Remove this module once pulsar-client-go imports the fork itself.
package avro

import (
	fork "github.com/iskorotkov/avro/v2"
)

// MaxMapAllocSize caps the number of entries the decoder puts into one map,
// counted across all blocks of that map. The value follows the starting point
// that GHSA-mx64-mj3q-7prj recommends.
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
