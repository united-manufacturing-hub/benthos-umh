// This module replaces github.com/hamba/avro/v2, which is archived and has no
// fix for GHSA-w8j3-pq8g-8m7w, GHSA-mc57-h6j3-3hmv and GHSA-mx64-mj3q-7prj.
// It forwards the API that github.com/apache/pulsar-client-go uses to the
// maintained fork github.com/iskorotkov/avro/v2. See avro.go.
module github.com/hamba/avro/v2

go 1.26.0

require github.com/iskorotkov/avro/v2 v2.35.0

require (
	github.com/go-viper/mapstructure/v2 v2.5.0 // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
)
