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

package bundle_test

import (
	"encoding/json"
	"fmt"

	"github.com/apache/pulsar-client-go/pulsar"
	hamba "github.com/hamba/avro/v2"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The Pulsar input and output encode and decode Avro through
// github.com/hamba/avro/v2, which go.mod replaces with ./third_party/hamba-avro.
// These specs check that the replacement still behaves like the original
// module for Pulsar, and that decoding enforces the map limit.
var _ = Describe("Pulsar Avro schema", func() {
	const schemaDef = `{
		"type": "record",
		"name": "Measurement",
		"fields": [
			{"name": "name", "type": "string"},
			{"name": "value", "type": "double"},
			{"name": "count", "type": "long"},
			{"name": "unit", "type": ["null", "string"], "default": null},
			{"name": "samples", "type": {"type": "array", "items": "int"}},
			{"name": "labels", "type": {"type": "map", "values": "string"}}
		]
	}`

	type measurement struct {
		Name    string            `avro:"name"`
		Value   float64           `avro:"value"`
		Count   int64             `avro:"count"`
		Unit    *string           `avro:"unit"`
		Samples []int32           `avro:"samples"`
		Labels  map[string]string `avro:"labels"`
	}

	labels := func(n int) map[string]string {
		m := make(map[string]string, n)
		for i := range n {
			m[fmt.Sprintf("k%d", i)] = "v"
		}
		return m
	}

	var schema *pulsar.AvroSchema

	BeforeEach(func() {
		var err error
		schema, err = pulsar.NewAvroSchemaWithValidation(schemaDef, map[string]string{"owner": "umh"})
		Expect(err).NotTo(HaveOccurred())
	})

	It("describes the parsed schema in its schema info", func() {
		info := schema.GetSchemaInfo()
		Expect(info.Type).To(Equal(pulsar.AVRO))
		Expect(info.Properties).To(HaveKeyWithValue("owner", "umh"))

		var resolved map[string]any
		Expect(json.Unmarshal([]byte(info.Schema), &resolved)).To(Succeed())
		Expect(resolved).To(HaveKeyWithValue("name", "Measurement"))
		Expect(resolved["fields"]).To(HaveLen(6))
	})

	It("rejects an invalid schema", func() {
		_, err := pulsar.NewAvroSchemaWithValidation(`{"type": "record"}`, nil)
		Expect(err).To(HaveOccurred())
	})

	It("round-trips a record into a struct", func() {
		unit := "°C"
		in := measurement{
			Name:    "temperature",
			Value:   21.5,
			Count:   1 << 40,
			Unit:    &unit,
			Samples: []int32{1, -2, 3},
			Labels:  map[string]string{"site": "aachen", "line": "1"},
		}

		data, err := schema.Encode(in)
		Expect(err).NotTo(HaveOccurred())

		var out measurement
		Expect(schema.Decode(data, &out)).To(Succeed())
		Expect(out).To(Equal(in))
	})

	It("decodes a record into a generic map", func() {
		data, err := schema.Encode(map[string]any{
			"name":    "pressure",
			"value":   1.25,
			"count":   int64(7),
			"unit":    nil,
			"samples": []int32{},
			"labels":  map[string]string{},
		})
		Expect(err).NotTo(HaveOccurred())

		var out map[string]any
		Expect(schema.Decode(data, &out)).To(Succeed())
		Expect(out).To(HaveKeyWithValue("name", "pressure"))
		Expect(out).To(HaveKeyWithValue("value", 1.25))
		Expect(out).To(HaveKeyWithValue("count", int64(7)))
		Expect(out).To(HaveKeyWithValue("unit", BeNil()))
	})

	It("rejects data that does not match the schema", func() {
		_, err := schema.Encode(map[string]any{"name": 42})
		Expect(err).To(HaveOccurred())
		Expect(schema.Decode([]byte{0x02}, &measurement{})).NotTo(Succeed())
	})

	It("decodes a map at the limit and rejects a map above it", func() {
		atLimit, err := schema.Encode(measurement{Labels: labels(hamba.MaxMapAllocSize)})
		Expect(err).NotTo(HaveOccurred())
		var out measurement
		Expect(schema.Decode(atLimit, &out)).To(Succeed())
		Expect(out.Labels).To(HaveLen(hamba.MaxMapAllocSize))

		aboveLimit, err := schema.Encode(measurement{Labels: labels(hamba.MaxMapAllocSize + 1)})
		Expect(err).NotTo(HaveOccurred())
		err = schema.Decode(aboveLimit, &out)
		Expect(err).To(MatchError(ContainSubstring("MaxMapAllocSize")))
	})
})
