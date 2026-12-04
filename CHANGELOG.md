# Changelog

## [v0.19.0]

### Improvements

- OPC UA input and output: the bridge now refuses an OPC UA server whose connection handshake offers buffer sizes below the 8192-byte minimum the OPC UA specification sets, and values nested deeper than 100 levels or arrays with more than 32 dimensions. A server that sends such values, which the specification allows, can no longer be read; real data rarely comes close. If a connection fails with "uacp: server receive buffer … is below the … byte minimum", or a read returns Bad_EncodingLimitsExceeded after updating, please report the server and its firmware
- OPC UA input: tags whose browse name also appears earlier in their browse path now publish under the topic their browse path says when the compatibility flag correct_tag_path is on. Before, element 1 of array arr in data block DB1 published to DB.arr.1.1 instead of DB1.arr.1, and a tag inside a folder of the same name did not publish at all. The flag is off by default; switching it on moves the affected tags to a new topic and leaves their history behind on the old one (ENG-7953)

### Fixes

- OPC UA input and output: fixed vulnerabilities that let the OPC UA server a bridge connects to, or anyone who can answer in its place, crash the bridge with one malformed answer, or make it reserve up to 4 GB of memory for every chunk it reads. Some of these work before the server has proven its identity, so a pinned server certificate does not protect against them. On 32-bit devices, such as a 32-bit Raspberry Pi, a crafted length in any message could also crash the bridge ([CWE-129](https://cwe.mitre.org/data/definitions/129.html), [CWE-674](https://cwe.mitre.org/data/definitions/674.html), [CWE-681](https://cwe.mitre.org/data/definitions/681.html)). Advisories: [GHSA-7m4c-fvxf-qg64](https://github.com/gopcua/opcua/security/advisories/GHSA-7m4c-fvxf-qg64), [GHSA-9gf7-v5cx-7gvf](https://github.com/gopcua/opcua/security/advisories/GHSA-9gf7-v5cx-7gvf). Affects benthos-umh v0.17.1 and earlier, including the version in the current umh-core. Update now

## [v0.18.0]

### Improvements

- Updated the bundled Redpanda Connect core (redpanda-data/benthos) from v4.84.0 to v4.85.0. The Redpanda Connect components stay at v4.118.0. See the [Benthos v4.85.0 changelog](https://github.com/redpanda-data/benthos/blob/v4.85.0/CHANGELOG.md) for the full list

### Fixes

- OPC UA, Modbus, S7, Ethernet/IP and Beckhoff ADS inputs, and other inputs that retry rejected messages, no longer hang on shutdown when the stop arrives while they wait between retries of a message that the output keeps rejecting. Before, benthos could wait for the full shutdown_timeout (20s by default) and then stop without closing the input
- HTTP client input and output (http_client) and HTTP processor (http) now hide a token sent as the user name of a URL without a password, such as `https://<token>@github.com/org/repo`, in errors, logs and traces. Before, it was written there in plain text
- Compress processor (compress) and the compress Bloblang method with the gzip algorithm, and the compressed responses of the HTTP server input (http_server), no longer write a modification time of July 2042 into the gzip header. The time is now left unset, so gunzip -N no longer gives unpacked files that date. The pgzip algorithm still writes it
- jq processor (jq) now gives the same results as jq for several edge cases, among them split on an empty input string, getpath on a string, match, test and capture with array arguments, and date functions on fractional or out-of-range numbers. A query that continues after an invalid path error no longer panics
- Bloblang methods parse_duration_iso8601, ts_add_iso8601 and ts_sub_iso8601 now handle durations with more than nine decimal places of seconds, such as PT10.1234567891S. Before, such a duration counted as zero. Fractional months and years are also more precise

## [v0.17.1]

### Fixes

- OPC UA input and output: fixed two vulnerabilities that let the OPC UA server a bridge connects to, or anyone who can inject into a connection with security mode None, take the bridge down with a crafted value. A 21-byte value made it use full CPU and ever more memory until it was killed ([CWE-835](https://cwe.mitre.org/data/definitions/835.html)); other crafted values crashed it or made it allocate gigabytes of memory from 10 bytes ([CWE-1284](https://cwe.mitre.org/data/definitions/1284.html), [CWE-789](https://cwe.mitre.org/data/definitions/789.html); reported by abdel084cb of Safetybits). Advisories: [GHSA-h3g2-2pf7-h77p](https://github.com/gopcua/opcua/security/advisories/GHSA-h3g2-2pf7-h77p), [GHSA-798p-q82c-7h3m](https://github.com/gopcua/opcua/security/advisories/GHSA-798p-q82c-7h3m). Affects benthos-umh v0.16.2 and earlier, including the version in the current umh-core. Update now; this fix might not be in a umh-core release yet
- OPC UA input and output: a bridge now rejects a replayed or out-of-order message from the server and reconnects, as the OPC UA specification requires. Conforming servers are unaffected. If a bridge keeps reconnecting to one server after this update while other servers stay connected, that server may break the rule; there is no setting to turn the check off, so please tell us the server and its firmware
- OPC UA input and output: a connection no longer keeps accepting messages secured with an expired security token when the server gives the channel and its token different ids ([CWE-324](https://cwe.mitre.org/data/definitions/324.html)). An attacker would still have needed that token's keys, so this could not be exploited on its own
- OPC UA input and output: username login no longer fails with `remote key size should be 128-256 bytes` on PLCs that list the old Basic128Rsa15 policy first for user names and have a certificate larger than 2048 bits, such as the Siemens S7-1200 G2 and S7-1500
- OPC UA input and output: when a server rejects a single read or write request, the bridge no longer loses its connection to the server, and the error log shows the status the server sent, such as `StatusBadTooManyOperations`, instead of `EOF`. A rejected subscription setup still makes the bridge reconnect
- OPC UA input and output: connecting to a PLC whose clock is behind the bridge's, for example one without a battery-backed clock or NTP, no longer times out with `unable to find instance for SecureChannelID`
- OPC UA input with `autoReconnect` enabled: after a short connection loss in which the server kept the session, the bridge no longer stops delivering data while still showing as connected and logging no error. It now also recovers the values it missed during the loss, as far as the server still holds them; values the server already discarded, for example from a full `queueSize` queue, stay lost
- OPC UA input and output: an endpoint such as `opc.tcp://localhost:4840` no longer fails to connect when the host name resolves to an IPv6 address first and the server listens on IPv4 only. The bridge now tries each address of the host name
- OPC UA input and output with `autoReconnect` enabled: stopping or redeploying a bridge while it reconnects no longer risks a crash or closing the wrong connection, and no longer leaves a socket open when the server accepts the TCP connection but never answers the OPC UA handshake
- OPC UA input and output: the Aes256_Sha256_RsaPss security policy no longer fails with `Could not validate signature` against servers built on the OPC Foundation .NET stack, such as opc-plc
- OPC UA input: a source or server timestamp before 1678 or after 2262 no longer turns into an unrelated date; a wire value of -1, for example, became 2185-07-21. Timestamps up to the year 9999 are now read correctly. In `opcua_source_timestamp` and `opcua_server_timestamp`, a value at or before 1601-01-01 now reads `0001-01-01T00:00:00.000000Z`, and a value after 9999 reads `9999-12-31T23:59:59.000000Z`

## [v0.17.0]

### New

- parquet_encode processor (parquet_encode) now skips type coercion for schemas without logical types, so it encodes them faster
- Azure Blob Storage output (azure_blob_storage) can now store blob index tags with each blob through the new tags field, so the blobs can be found and filtered by tag in Azure. A tag key that Azure does not allow is rejected when the config is loaded. With blob_type APPEND, tags are only set on a blob that the output creates, not on one that already exists

### Improvements

- Updated the bundled Redpanda Connect components from v4.116.1 to v4.117.0. See the [Redpanda Connect v4.117.0 release notes](https://github.com/redpanda-data/connect/releases/tag/v4.117.0) for the full list
- Updated the bundled Redpanda Connect components from v4.117.0 to v4.118.0. See the [Redpanda Connect v4.118.0 release notes](https://github.com/redpanda-data/connect/releases/tag/v4.118.0) for the full list

### Fixes

- Sparkplug B input now writes Bytes, File and array metrics to the UNS as base64 strings, and names their datatype in spb_datatype. Before, it dropped them without a warning. DataSet and Template metrics are still not supported, and the input now logs a warning when it drops one (ENG-7597)
- Updated the OpenTelemetry OTLP trace exporters (v1.44.0 to v1.46.0), so a verbose OpenTelemetry logger can no longer write the collector endpoint URL to the log. Only a tracing setup with a custom verbose OpenTelemetry logger was exposed (CVE-2026-81870). Images built before v0.17.0 still contain the older exporters (ENG-6614)
- Updated the OpenTelemetry log SDK (v0.19.0 to v1.47.0) and the Redpanda OpenTelemetry exporter that uses it, so a full log export buffer can no longer make the batch log processor spin and use up the CPU. benthos-umh itself does not set up such a processor, so only a custom setup that exports OpenTelemetry logs was exposed (CVE-2026-81872). Images built before v0.17.0 still contain the older version (ENG-6378)
- Rebuilt with Go 1.27.4, which clears twelve Go standard library and toolchain advisories (GO-2026-6848 to GO-2026-6859). The one in the shipped runtime, CVE-2026-97054 (a crash in HTTP/1 servers that limit the request body size), could only be reached through a configured HTTP input such as otlp_http. The other eleven affect only builds with cgo or malicious build inputs. Images built before v0.17.0 still use Go 1.27.3 (ENG-7791)
- Updated the OpenTelemetry modules (otel, otel/trace, otel/sdk and otel/sdk/log to v1.47.0), so a trace attribute value made of Unicode replacement characters (U+FFFD) can no longer get past the configured attribute value length limit, and a large W3C baggage header no longer allocates more memory than needed. Only a tracing setup with the open_telemetry_collector or jaeger tracer and a finite attribute length limit was exposed to the first flaw (CVE-2026-128085). The second one (CVE-2026-128086) was only reachable through W3C baggage propagation (ENG-7822)
- Azure Blob Storage output (azure_blob_storage) with blob_type APPEND no longer loses data when several writes create the same append blob at once
- OPC UA input now publishes every value under the node it was read from when the server rejects the deadband filter. Before, values could appear under another node's name and tag in the Topic Browser, with no error (ENG-5553)
- OPC UA input no longer stops reading when a server sends a notification it has no subscription for. Such a notification is now dropped and logged instead of ending the input (ENG-5554)
- Kafka output (kafka) with idempotent_write enabled now starts. Before, it always failed with a configuration error. The output now waits for all in-sync replicas, as if ack_replicas were true, and sends one request at a time per broker
- SFTP input (sftp) with minimum_age set no longer reads a file up to one second too early. SFTP reports modification times in whole seconds, so a file that a writer had just created could pass minimum_age and be read empty or incomplete. Files now wait up to one second longer than minimum_age
- InfluxDB metrics exporter (metrics.influxdb) stops writing metrics when benthos shuts down. Before, it kept writing the same values at each interval until the process exited
- UNS input (uns) no longer hangs on shutdown while its consumer group is rebalancing, for example when another benthos with the same consumer_group starts or stops at the same time
- AWS DynamoDB CDC input (aws_dynamodb_cdc) no longer emits duplicate events or skips events when the snapshot and the change stream overlap within the same second or across time zones. It also resumes an interrupted snapshot with the right segment count, and keeps retrying when refreshing the table's shards fails instead of stopping

## [v0.16.2]

### Improvements

- The Historian output reports a retention, compress_after, value_chunk_interval, attribute_chunk_interval or write_timeout it cannot use, such as `168` without a unit, as a config lint error that names the field, before it starts (ENG-5693)

### Fixes

- The mongodb input, output, processor and cache use version 2.9.3 of the MongoDB Go driver, so a malformed BSON document no longer crashes benthos. A pipeline was exposed only if it used one of those four components (CVE-2026-107324, CVE-2026-107325); the same version closes the GridFS and `Client.BulkWrite` advisories CVE-2026-88031 and CVE-2026-81521 (ENG-7559)
- Updated the JOSE library (go-jose v4.1.4 to v4.1.9), so maliciously crafted JSON Web Keys can no longer consume excessive CPU while being parsed (CVE-2026-116587). The same upgrade closes the two further advisories that applied at v4.1.4, CVE-2026-116585 and CVE-2026-116586 (ENG-7668)

## [v0.16.1]

### Improvements

- Wait time between reads on the S7 input is now configurable with `timeBetweenReads`, for example `500ms` or `2s`. The default is unchanged at `1s`, and very short values can overload the PLC (ENG-6196)

### Fixes

- The Snowflake output uses version 2 of the Snowflake Go driver, the same version Redpanda Connect uses, so benthos no longer exits at startup with "sql: Register called twice for driver snowflake" (ENG-7114)
- Beckhoff ADS symbol names are cut at the first NUL byte, so padding after the name no longer ends up in the symbol name (ENG-6641)

## [v0.16.0]

### Breaking Changes

- Beckhoff ADS input plugin for reading variables from TwinCAT 2 and TwinCAT 3 PLCs over the ADS protocol, with optional automatic route registration. It replaces the community `ads` plugin under the same input name, and a config using the old field names fails to start: `targetIP` and `targetPort` become `targetAddress` (`ip` or `ip:port`), `routeUsername` becomes `username`, `routePassword` becomes `password`, `routeHostAddress` becomes `hostIP`, `logLevel` is removed in favor of `logger.level`, `symbols` is removed in favor of `unifiedAddress`, and the `symbol_name` metadata field is now `ads_symbol_name` (ENG-4538)

### Fixes

- Sparkplug B input: metric datatypes now survive from BIRTH to DATA for devices that repeat the metric name in NDATA/DDATA. The alias cache restored the datatype only when the DATA metric arrived without a name, so devices sending name and alias together kept losing it, leaving `spb_datatype` missing and decoding signed integers as their unsigned wire value (an `Int32` of `-12` surfaced as `4294967284`). Devices sending the alias alone were already correct (ENG-6159)

## [v0.15.2]

### Improvements

- The historian output takes `value_chunk_interval` and `attribute_chunk_interval`, setting how wide a TimescaleDB chunk is for each of its two hypertables. Both default to 168h, the width the tables were previously fixed at. The interval applies when a table is created, so a later edit needs `set_chunk_time_interval` on the database; a restart warns when a configured interval no longer matches its table (ENG-5689)

### Fixes

- The historian output now applies compression and retention to every data contract. Previously it was only applied to the first one. This is backwards-compatible with existing historian-setups. (ENG-5757)
- The historian no longer stores timestamp_ms as a tag attribute, which previously wrote one attribute row per data point (ENG-5768)

## [v0.15.1]

### Improvements

- A message dropped for a missing `timestamp_ms` says how to supply one, noting that the tag processor sets the field automatically and that any other processing has to carry it in the payload (ENG-5412)
- The historian output reports dropped messages at error level, one aggregated line per reason per batch, naming the reason, how much of the batch it accounted for, an example topic and the fix. Reporting starts with the first batch rather than after 30 seconds, and `missing_value_or_timestamp` is split into `missing_value` and `missing_timestamp` (ENG-5414)
- The historian output refuses a whole batch carrying a message for a data contract other than its configured `data_contract_name`, rather than discarding those messages silently, and the batch is not retried. The error names the contracts that arrived and the `umh_topics` pattern to narrow to, so a subscription broader than one contract stores nothing until it is narrowed (ENG-5413)
- A versioned data contract whose schema was bypassed is rejected by the historian output, because the version claims a schema that was never applied; an unversioned contract such as `_historian` is stored, since it never claimed one. A tag that changes datatype still has its offending rows dropped, and the error names the new `allow_datatype_changes` option that stores both types on it instead. Payloads carrying fields beyond `value` and `timestamp_ms` are rejected as `not_timeseries` (ENG-5419, ENG-5415, ENG-5468)
- The historian output's drop counter is renamed from `historian_messages_dropped` to `messages_dropped`, matching the metric name every other plugin already uses (ENG-5507)
- The historian output stores `data_contract_version` as metadata, read as `attribute->>'data_contract_version'`, so a connected application can tell which contract version a reading arrived under. All versions of a contract share one table and one `umh.tag` row, so no column recorded the version and it was previously dropped (ENG-5474)

### Fixes

- The historian output no longer discards tags whose virtual path merely starts with the OPC UA diagnostics prefix, such as `Root.Objects.ServerRoom`; only the `Root.Objects.Server` subtree itself is skipped (ENG-5414)

## [v0.15.0]

### Improvements

- Stopping an EtherNet/IP input no longer waits out the current poll interval (ENG-5401)
- Connection and session diagnostics from the EtherNet/IP protocol library now surface in the input logs, including failures it previously swallowed (ENG-5401)

### Fixes

- The EtherNet/IP input now reconnects after losing the connection to the controller; it previously kept reporting a healthy connection while delivering no data (ENG-5401)
- A single unreadable tag or attribute no longer stops the rest of an EtherNet/IP poll; only a poll where nothing at all can be read triggers a reconnect (ENG-5401)
- `word`, `dword`, `uint8` and `uint64` values from the EtherNet/IP input are now labelled `eip_tag_type` `number` instead of `string`, and `word` and `dword` attributes decode to a number instead of a stringified byte slice (ENG-5401)

## [v0.14.0]

### New

- Node-RED JavaScript processor can return an array of message objects to publish one output message per array element (ENG-5240)

### Fixes

- A Node-RED JavaScript processor function or tag processor condition that throws now drops only the failing message (warn-logged) and lets the rest of the batch continue, instead of the whole batch failing and retrying (ENG-5240)
- Node-RED JavaScript and tag processor counters now report throws accurately: messages_errored is gone, throws count in messages_dropped{reason=js_throw}, and messages_processed counts produced outputs instead of every input attempt (ENG-5240)
- Metadata values in Kafka headers are now serialized consistently across the Node-RED JavaScript and tag processors; non-scalar and nested-null values serialize as JSON so a nested null no longer appears as the literal string <nil>, and in the Node-RED JavaScript processor numeric and boolean metadata values that were previously silently dropped now appear as strings (ENG-5240)
- UNS schema validation now reports a clear datatype mismatch (e.g. sent timeseries-number, tag registered as timeseries-string) instead of a confusing error that listed the tag as both valid and invalid (ENG-5347)
- Sparkplug B input derives `spb_timestamp` from each metric's own timestamp when present, falling back to the payload timestamp; multi-metric NDATA/DDATA no longer collapse to one timestamp (ENG-5341)
- The TimescaleDB historian output no longer warns when a batch holds only other contracts' data; it logs once when it stores its first message, and once if data arrives but none matches the configured data contract (ENG-5394)
- The tag processor no longer converts numeric-looking string values to numbers; a string read from the source stays a string in the UNS, and msg.meta.datatype = "number" remains available for explicit coercion (ENG-5422)

## [v0.13.2]

### New

- TimescaleDB Historian output that saves a UNS data contract into TimescaleDB under a dedicated umh schema. By default every metadata key is stored; `metadata_keys_exclude` drops selected keys by exact name or `prefix_*` while keeping the rest (ENG-5181)

## [v0.13.1]

### New

- Node-RED JS and tag processor expose a `protobuf` namespace (`protobuf.decode` / `protobuf.encode`) to decode and encode protobuf messages inline using an embedded base64 descriptor set, including proto2 extension fields (ENG-5243)
- Sparkplug B input decodes proto2 extension fields from an inline schema, exposing them per metric as `spb_ext_*` and `spb_metric_decoded` metadata (ENG-5229)

### Fixes

- Sparkplug B input can nest device data under its edge node via include_edge_node_in_location, so identically-named devices on different edge nodes no longer collide at the top of the hierarchy (ENG-5175)

## [v0.13.0]

### Improvements

- OPC UA: encrypted connections (`Basic256Sha256`, both `Sign` and `Sign & Encrypt`) now complete reliably, including signing-only mode which previously failed to connect

### Fixes

- OPC UA: reading or subscribing to large tag sets (roughly a thousand or more) over an encrypted connection no longer drops the connection with an `EOF` error
- OPC UA: subscriptions now survive a reconnect, so data collection resumes automatically after a network interruption instead of stalling until the input is restarted
- OPC UA: connecting to servers that present their certificate as a chain (leaf plus intermediates), such as Siemens WinCC Unified, now works
- OPC UA: a single unreadable or invalid node ID no longer blocks monitoring the rest of a subscribed batch
- OPC UA: browsing certain servers no longer crashes the input

## [v0.12.7]

### Fixes

- Sparkplug B output: a standard `tag_processor → sparkplug_b` flow now publishes its tags. The output read the value from a payload field named after the tag, but `tag_processor` emits it under `value`, so every message was silently dropped — leaving only an empty `NBIRTH` on the broker. The output now extracts the value the same way the Sparkplug B input does (`value`/`val`/`data`/`measurement`), makes `virtual_path` optional, and warns instead of dropping silently when a payload can't be turned into a metric (ENG-5087)
- OPC-UA input now preserves string values exactly; previously, numeric-looking strings like serial codes were emitted as numbers and lost precision. For tags processed by `tag_processor`, also set `msg.meta.datatype = "string"` so auto-detection does not convert them back (ENG-5011)
- Sparkplug B input: metric datatypes now survive from BIRTH to DATA. Per spec, `NDATA`/`DDATA` carries only alias + value while the BIRTH certificate defines name and datatype — but the input cached only the name, so DATA messages lost their `spb_datatype` metadata and signed integers decoded as their unsigned two's-complement wire value (an `Int32` of `-12` surfaced as `4294967284`). The alias cache now restores the datatype alongside the name, and `Int8`/`Int16`/`Int32`/`Int64` wire values are reinterpreted as signed (ENG-5126)

## [v0.12.6]

### Improvements

- Sparkplug B input: `request_birth_on_connect` now defaults to `true`, so `secondary_active`/`primary` bridges proactively rebirth newly seen nodes on connect. Set it to `false` to keep the prior behavior (ignored under `secondary_passive`) (ENG-5002)
- Sparkplug B input: field descriptions and the primary-role startup log now clarify that `identity.edge_node_id` is the Sparkplug v3.0-compatible `host_id` in the STATE topic (`spBv1.0/STATE/<host_id>`) (ENG-4974)
- New `snowflake_put` output: ports the [warpstreamlabs/bento Snowflake output](https://warpstreamlabs.github.io/bento/docs/components/outputs/snowflake_put/) into benthos-umh for writing batched messages to Snowflake stages with optional Snowpipe ingestion. Supports user/password and key-pair auth, all gosnowflake compression modes, and per-message stage/Snowpipe interpolation (ENG-5061)

### Fixes

- Sparkplug B input: `identity.group_id` now filters the MQTT subscription by default. Previously an empty `subscription.groups` subscribed to every Sparkplug group on the broker (`spBv1.0/+/#`) regardless of `identity.group_id`. To restore the old behavior, set `subscription.groups: ["+"]` explicitly (ENG-4974)
- Sparkplug B input: bridges now request a rebirth when DATA references aliases the cache hasn't seen (typically after a bridge restart with no retained `NBIRTH`/`DBIRTH` on the broker). Previously tags surfaced as `…/_historian/alias_<n>` until something external triggered recovery (ENG-5002)

## [v0.12.5]

### Fixes

- OPC-UA input could get stuck while browsing when a configured NodeID did not exist on the server, requiring a manual restart. Browse failures now trigger a clean reconnect
- OPC-UA input no longer spams `Variant is nil` errors when a node sends a status update without a value. These are harmless and now logged at debug level with the NodeID and status code
- Modbus TCP input now reconnects immediately on any transport-level error (timeouts, resets, network failures), not just broken pipes. Previously these stuck the connection for up to 10 seconds
- Modbus TCP input now recovers automatically from transaction-ID mismatches. Previously, when a slow PLC reply arrived after its read timeout, the next poll picked up the stale frame and failed with `modbus: response transaction id 'X' does not match request 'Y'`. The connection thrashed (reconnect, mismatch, reconnect) and reads stalled until conditions cleared or the input was restarted

## [v0.12.4]

### Improvements

- Tag processor now supports `msg.meta.datatype` to override value type auto-detection. Set to `"string"`, `"number"`, or `"bool"` to force the output type

## [v0.12.3]

### Improvements

- Cache API for JavaScript processors: new `cache.set(key, value)`, `cache.get(key)`, `cache.exists(key)`, and `cache.delete(key)` methods for tracking state across messages. Previously, state management required complex Benthos `branch`/`request_map`/`result_map` configurations. Now you can store any JSON-compatible value (strings, numbers, objects, arrays) directly from JavaScript. Use `cache.exists(key)` before `cache.get(key)` to handle missing keys. Available in both `nodered_js` and `tag_processor`. Currently in-memory only (lost on restart), persistent backend planned

## [v0.12.2]

### Improvements

- Updated Go dependencies, includes security fixes for OIDC and JOSE authentication libraries

## [v0.12.1]

### Improvements

- Unified Address Field for Modbus: introduces `unifiedAddresses` as a single-string alternative to the existing address object list. Format: `name.register.address.type[:key=value]*` (e.g., `temperature.holding.100.INT16:scale=0.1`). The legacy `addresses` object list continues to work with a deprecation warning. Both fields are mutually exclusive

### Fixes

- Map fields in the JSON schema incorrectly produced `"type": "string"` instead of `"type": "object"` with `additionalProperties`. Component reference types (`input`, `output`, `processor`, `scanner`) and unknown types had the same issue -- all now map to the correct schema types
- ADS symbol downloads failed in certain configurations -- bumped ADS plugin to v1.0.8 which fixes the issue

## [v0.12.0]

### Improvements

- S7 addresses for PE, PA, MK, C, and T areas no longer require a block number. You can now write `PE.X0.0` instead of `PE0.X0.0`. The old format still works but logs a deprecation warning and will be removed in a future version. Data Block addresses (`DB1.DW20`) are unchanged

### Fixes

- The S7 `DateAndTime` data type crashed due to an incorrect buffer size and now reads correctly
- Fields with children that already have default values were incorrectly marked as required when editing bridge configurations -- they are now correctly treated as optional
- Fields marked as deprecated in bridge plugin definitions were not flagged in the Management Console editor -- they now correctly appear as deprecated
