# Changelog

## [v0.25.0]

### Improvements

- Updated the bundled Redpanda Connect components from v4.123.0 to v4.124.0. See the [Redpanda Connect v4.124.0 release notes](https://github.com/redpanda-data/connect/releases/tag/v4.124.0) for the full list

### Fixes

- AWS DynamoDB CDC input (aws_dynamodb_cdc) can no longer be used in benthos-umh: the update enforces the input's enterprise license, which the benthos-umh binary cannot be given. Before, the input started here by mistake, so a pipeline that uses it no longer starts
- Kafka input (kafka_franz), Redpanda input (redpanda) and Redpanda Migrator input (redpanda_migrator) with a consumer group no longer deliver or commit records of a partition the group revoked or lost while the records were on their way from the poll, including a partition that was revoked and assigned back to the same member. Before, acknowledging such records moved the committed offset of a partition that another group member may already have owned, so that member skipped the records between the two offsets. The dropped records are never committed, so whichever member owns the partition reads them again
- Kafka input (kafka_franz) and Redpanda input (redpanda) with a per-partition `batching` policy (`unordered_processing.batching` with `unordered_processing.enabled: true` on the redpanda input) now register a batch with the checkpointer in the order the policy flushes it, so its offset is committed only after every earlier batch of the partition is acknowledged. Before, a batch flushed by the batching period and a batch flushed by the next record could be registered in the wrong order, so acknowledging the later batch committed past the earlier one and a restart skipped it
- JavaScript processor (javascript) no longer takes the process down when a null value reaches a function parameter that expects an object or an array, such as a message whose body is JSON null passed to the headers of `v0_fetch`: the processor now throws a script error. Before, the panic escaped the processor and stopped the process
- Beanstalkd input (beanstalkd) no longer takes the process down when the server answers with a negative or huge job body size: the input logs the reply, drops the connection and reconnects. Before, such a reply over-allocated memory or panicked the process. Each reply is now also paired with the command that asked for it, and an acknowledgement stays on the connection that reserved the job
- Prometheus metrics (prometheus) no longer take the process down when a metric label value is not valid UTF-8, as happens when labels come from message data, for example the labels of the `metric` processor. Before, such a label value took the process down. Each run of invalid bytes is replaced with the Unicode replacement character and the series is exported; distinct invalid values can end up as one series
- Prometheus metrics (prometheus) no longer take the process down when a metric name is reused with a different type, as happens when names come from user config, for example a counter and a gauge of the `metric` processor sharing a name. Before, such a name reuse took the process down. The later metric is skipped with an error log and the first one keeps being exported
- Kafka input (kafka) with `checkpoint_limit` above 1, and AWS Kinesis input (aws_kinesis), CockroachDB changefeed input (cockroachdb_changefeed) and Discord input (discord), now always finish stopping. Before, a stop while the checkpoint window was full could leave the input blocked forever, because the cancellation went unnoticed by the checkpoint that waited for room, so the process never exited

### Security updates

Update to reduce your attack surface.

- github.com/go-mysql-org/go-mysql, now v1.17.1 — not reachable through benthos-umh: its only user, the MySQL CDC input (`mysql_cdc`), is an enterprise-licensed component that cannot start in the benthos-umh binary ([GHSA-ww2m-xhgx-rjmr](https://github.com/go-mysql-org/go-mysql/security/advisories/GHSA-ww2m-xhgx-rjmr), [CVE-2026-156308](https://www.cve.org/CVERecord?id=CVE-2026-156308)). (ENG-9619)

### Early access

Early access features are off by default, aren't available to everyone yet, and can still change or break.

- UNS input (uns) with `compatibility.reliable_delivery: true` no longer skips records when the consumer group rebalances: records in flight when their partition is revoked or lost are dropped and read again by whichever member owns the partition, so after a rebalance a record can arrive twice, never zero times. Off unless you set it

## [v0.24.0]

### Fixes

- OPC UA output (opcua): the read-back, which reads each node again after writing it, acknowledged every message without writing anything to the machine when handshake.maxWriteAttempts was 0. That config now refuses to start and names the field; set it to 1 or more. The output also refuses to start with handshake.readbackTimeoutMs below 1 or above 3600000 while handshake.enabled is true, and with handshake.timeBetweenRetriesMs below 0 or above 3600000 while handshake.maxWriteAttempts is above 1 (ENG-8172)

### Early access

Early access features are off by default, aren't available to everyone yet, and can still change or break.

- OPC UA output (opcua): the programmable handshake confirms that the machine acted on a value, not only that the OPC UA server accepted it. You write the handshake your PLC expects, such as raising a request flag and waiting for the machine to confirm, as a short JavaScript script, and the output runs it for every message. A message counts as delivered only when your script reports success. Switch it on by setting handshake.script. Without a script, the output checks each write with the read-back as before. See the [OPC UA output docs](https://docs.umh.app/benthos-umh/output/opc-ua-output) (ENG-8130)

## [v0.23.0]

### Improvements

- Siemens S7 input (s7comm) reads addresses as TIA Portal shows them, such as `DB5.DBD4`, `MW12` or `I0.1`, in capitals or lowercase, and reads LReal, WString, S5Time, Date, TOD, LTOD, DT, LDT and DTL with a `:type=` option, for example `DB5.DBB12:type=LReal`. Dates and times arrive as ISO 8601 text, S5Time as milliseconds. Addresses in the old format, such as `DB1.DW20`, still work, except a string longer than 254 characters, such as `DB1.S0.300`, which now stops the input at startup; at startup the log names the address to use instead, where one exists. Counters keep the old format only. An old address that reads the same bytes as a unified one is not read, and the log says so; addresses that read some of the same memory are named in a warning at startup. Each message also carries the new metadata field `s7_unified_address` with the address as configured. (ENG-7558)
- Updated the bundled Redpanda Connect components from v4.120.0 to v4.123.0. See the [Redpanda Connect v4.121.0](https://github.com/redpanda-data/connect/releases/tag/v4.121.0), [v4.122.0](https://github.com/redpanda-data/connect/releases/tag/v4.122.0) and [v4.123.0](https://github.com/redpanda-data/connect/releases/tag/v4.123.0) release notes for the full list
- Updated the bundled Redpanda Connect core (redpanda-data/benthos) from v4.85.0 to v4.86.0. See the [Benthos v4.86.0 changelog](https://github.com/redpanda-data/benthos/blob/v4.86.0/CHANGELOG.md) for the full list
- Kafka input (kafka_franz) and Redpanda input (redpanda) can now start a partition with no committed offset from a chosen time. Set `start_offset: timestamp` and the new `start_timestamp` to an RFC 3339 time, and the partition starts from its first record at or after that time, or from its end when no record is that new. Before, `start_offset` offered only `earliest`, `latest` and `committed`
- SFTP output (sftp) with the all-bytes codec can now write each message through a temporary file: with `atomic_writes: true`, the output writes a hidden temporary file in the target directory and renames it to the target path, so a reader of the target path never sees an empty or partial file. A reader whose glob pattern also matches dot-prefixed names, such as `/upload/*`, can still see the temporary file itself. Before, a reader watching the target path could see a file before its data was written
- SFTP output (sftp) with the all-bytes codec now closes the target file after each message, and a message written to a path that already has a file replaces that file, matching what the documentation already said. Before, every message was appended to the target file, so all messages of a batch ended up in one file. To keep messages accumulating in one file, use the append codec instead, which writes each message to the end of the file

### Fixes

- UNS output (uns): a data contract whose schema reaches a `$dynamicAnchor` through a `$ref` that points into another schema resource, for example `contract#/$defs/stuff`, validated a message against the wrong anchor, so a message the contract allows could fail validation, and a message the contract forbids could be written to the topic tree. The `$dynamicRef` now resolves to the outermost anchor in the chain, as the JSON Schema spec defines. (ENG-9625)
- Kafka input (kafka_franz) and Redpanda input (redpanda) with a consumer group now count a partition that has no committed offset in the input_pending metric from the first record the input fetched from it, and as nothing before that. Before, such a partition counted from the start of the partition log, so an input started from the end of the log (`start_offset: latest`) reported the whole retained log as a backlog it would never read. A partition the input reads from its log start (`start_offset: earliest`) still counts from there
- Schema Registry decode processor (schema_registry_decode) now decodes Debezium date and time fields correctly. Before, a Debezium Year (io.debezium.time.Year) decoded to January 1 of 1970 plus its value, so a year of 2024 came out as 1 January 3994, and a Debezium MicroTimestamp (io.debezium.time.MicroTimestamp) before 1677 or after 2262 overflowed and decoded to a wrong time. A Year now decodes to January 1 of the year it names, and a MicroTimestamp decodes correctly across its whole range
- A processor that reshapes a batch of messages (a `mapping` that deletes messages, `split`, `group_by`, `group_by_value`, `select_parts`) now gives each message it returns the context of the message it was derived from. Before, a returned message carried the context of whichever message sat at its position in the batch, so a later failure was attributed to the wrong source message: that message was delivered again, and the message that had failed was acknowledged without being written
- With `error_handling.strict` enabled, a failed message is now handled on its own. Whether a failed message skips the remaining processors is decided for each message instead of from the first message of its batch, and a processor that acts across a batch is given only the messages that have not failed. The processors of a `batching` policy now skip a message that has failed, a message that has already failed is rejected before it joins the batch of an input or output, and a batch is rejected whole when a message fails within `batching` processors that also combine or remove messages. A `while` processor makes its `check` against the messages that have not failed, a `branch` processor reports an alignment error when its child processors move a failed message, and a `cached` processor no longer stores the result of a message that failed. Before, a failed message elsewhere in a batch could be combined, rewritten or dropped and then acknowledged, and a failed first message caused the messages behind it to be written unprocessed
- try_catch processor (try_catch) no longer runs its `catch` processors on messages that did not fail when a processor within it expands one message into several. Before, the `catch` processors then also ran on the messages that had not failed
- When the processors of a pipeline return more than one batch, an output error that identifies the messages that failed now applies to those messages alone, instead of to every message that shared a batch with them. Before, those other messages were treated as failed as well and delivered again
- An input with a `batching` policy no longer acknowledges a message that a processor expanded into several when one of those other than the first is rejected. Before, the input treated the whole original message as delivered and the rejected part was lost
- A value substituted for `${NAME}` in a config no longer ends the line it is on when it holds a carriage return, next line (U+0085), line separator (U+2028) or paragraph separator (U+2029). Before, the rest of such a value was read as config. These characters are now escaped as a line feed already was, a carriage return at the end of a value is removed, and a value that is not valid UTF-8 is now an error
- Memory cache (memory) no longer rejects adding a key whose time to live has expired. Before, a `dedupe` processor that saw the same key again and again could drop it forever; a key now passes again once its time to live ends
- The output_sent metric now counts all the messages that the archive processor (archive) combined into one. Before, the count was discarded on the way out of the processor, so an archived batch counted as a single sent message

### Security updates

Update to reduce your attack surface.

- github.com/coder/websocket, now v1.8.16 — reachable only through the Nanomsg input and output (nanomsg) with a `ws://` or `wss://` URL: a peer could make the bridge reserve far more memory than its WebSocket handshake carries, until it runs out of memory ([GHSA-33vc-2298-wqj8](https://github.com/coder/websocket/security/advisories/GHSA-33vc-2298-wqj8)). (ENG-9618)

### Early access

Early access features are off by default, aren't available to everyone yet, and can still change or break.

- Siemens S7 input (s7comm) with `compatibility.correct_counter_timer_reads: true` reads the counter or timer an address names. Without it, addresses such as `C.W5` and `T.W3` read counter 40 and timer 24, as before, and the input logs a warning that names each affected address at startup. Off unless you set it. The flag covers `W` and `I` only: an address such as `C.DW5` still reads counter 40, and the input names it in a warning. Switching it on changes the value of every `W` or `I` counter or timer address with a number other than 0 (ENG-9022)

## [v0.22.0]

### Fixes

- The Management Console no longer flags valid switch, group_by, workflow and reject_errored configurations as invalid: the schemas this release ships describe a list of cases as a list, a workflow's ordered branch tiers as the list of lists they are, and a reject_errored output's child output as an allowed configuration. The ads input is listed as a UMH plugin in the exported schemas again, after the generated plugin registry had missed it. (ENG-8842)

### Early access

Early access features are off by default, aren't available to everyone yet, and can still change or break.

- UNS input (uns) with `compatibility.reliable_delivery: true` keeps every message in flight until your pipeline acknowledges it, and redelivers a rejected message until it is accepted instead of losing it. Two cases still lose readings: a processor that merges the batch in front of an output that rejects per message, and a record whose `kafka_key` header is empty or does not match your patterns. Off unless you set it. Enabling it changes the metrics the input emits, refuses some values the default engine accepts and drops keyless records, so read "What changes when you enable it" in the UNS input documentation first (ENG-5105)
- OPC UA input (opcua) and UNS input (uns): an unknown key in `compatibility`, such as a misspelled flag, logs a warning that names it and the keys the plugin recognizes. On the OPC UA input this replaces an info line (ENG-5105)

## [v0.21.1]

### Fixes

- OPC UA input (opcua) and OPC UA output (opcua): `autoReconnect: false` was ignored — a bridge reconnected whatever the config said. The setting now takes effect. A bridge that sets it stops reconnecting: on an output, one network interruption then stops every later write to the machine until the bridge is restarted; on an input, subscription data stops arriving and a subscribe-timeout warning repeats every 3 seconds. An input still reconnects when a pull-mode read fails and through the `useHeartbeat` watchdog. To keep the behaviour you have now, drop `autoReconnect: false` from the config, or turn on Auto Reconnect in the bridge advanced settings. (ENG-8155)
- OPC UA input (opcua) and OPC UA output (opcua): a bridge that kept failing to connect to a server that accepted the connection but did not answer used up one more CPU core with every attempt, until the process was restarted. Failed attempts now cost nothing once they end. (ENG-8963, ENG-8812)
- OPC UA input (opcua) in subscribe mode: one bad answer from the server could stop data on every subscription until the bridge reconnected; against a server that answers every request at once, the bridge sent requests as fast as it could and kept a CPU core busy; after a reconnect a value could arrive twice; and after a reconnect, a server that stopped answering without closing the connection left the bridge waiting indefinitely, with no error and no reconnect. All four are fixed. (ENG-8404, ENG-8812)
- OPC UA input (opcua) and OPC UA output (opcua): when the server refused the bridge's periodic security-token renewal, answered it for another secure channel, or never answered it, nothing happened until the old token expired and every request failed. The bridge now reconnects at once, or reports the connection as lost at once when autoReconnect is off. (ENG-8404, ENG-8897)
- OPC UA input (opcua) and OPC UA output (opcua): when a server refused a connection or faulted the channel, the bridge saw EOF instead of the server's reason, so the logs could not say why a connection failed. The error log now shows the status the server sent, for example Bad_SecurityChecksFailed, and the reads and writes in flight fail with the status the server's error carries. (ENG-8404)
- OPC UA input (opcua): a node whose value carried one of the OPC UA built-in type ids 26 through 31, which the standard reserves but requires decoders to accept, failed the whole read with an invalid-type-id error instead of delivering the value. Such a value now arrives as a byte string. (ENG-7845)
- OPC UA input (opcua) and OPC UA output (opcua): closing the connection to a server that had stopped reading took up to the request timeout, 10 s by default, before the bridge gave up, delaying every reconnect and shutdown. The connection's reader now stops at once. (ENG-8404)

### Security updates

Update to reduce your attack surface.

- github.com/dlclark/regexp2, removed and replaced by github.com/dlclark/regexp2/v2 v2.11.0 — reachable only through the Text chunker processor (`text_chunker`) ([CVE-2026-77299](https://www.cve.org/CVERecord?id=CVE-2026-77299), [GHSA-wq9v-j77v-qr26](https://github.com/advisories/GHSA-wq9v-j77v-qr26)). (ENG-8636)
- The Go toolchain, now 1.27.5, fixes six advisories in the standard library: four in the HTTP components (http_client, http, http_server) and the HTTPS proxy they can use (proxy_url) ([CVE-2026-97044](https://go.dev/issue/82374), [CVE-2026-97048](https://go.dev/issue/83243), [CVE-2026-97049](https://go.dev/issue/83244), [CVE-2026-97053](https://go.dev/issue/83349)), one in the JSON parsing a flow does ([CVE-2026-97050](https://go.dev/issue/83251)), and one in net/http's ReverseProxy, which no component in this binary runs ([CVE-2026-97047](https://go.dev/issue/82948)). (ENG-8815)
- golang.org/x/net, now v0.64.0, fixes the two of those advisories that also live in that module. Its copy reaches this binary through the Snowflake output (snowflake_put) and Snowflake SQL connections, the GCP and Azure components, and OpenTelemetry's gRPC tracer ([CVE-2026-97044](https://go.dev/issue/82374), [CVE-2026-97047](https://go.dev/issue/82948)). (ENG-8815)
- k8s.io/client-go, now v0.37.4 — not reachable through benthos-umh: the Pulsar input and output (pulsar) use it only for AthenZ authentication, and the flaws are in parts the binary does not contain ([CVE-2026-126533](https://www.cve.org/CVERecord?id=CVE-2026-126533), [CVE-2026-124275](https://www.cve.org/CVERecord?id=CVE-2026-124275)). (ENG-8811)
- github.com/gopcua/opcua, now v0.9.5 — reachable through the OPC UA input (opcua) and OPC UA output (opcua): a malicious OPC UA server, or anyone who can answer in its place, could strip the signature and encryption from a bridge's SignAndEncrypt connection, or take the connection over with a certificate of its own ([GHSA-4p79-qhmm-w2hf](https://github.com/gopcua/opcua/security/advisories/GHSA-4p79-qhmm-w2hf)), and crash the bridge when an input stops or starts a subscription ([GHSA-j7fm-9qq8-2q35](https://github.com/gopcua/opcua/security/advisories/GHSA-j7fm-9qq8-2q35)). A bridge that pins the server with serverCertificateFingerprint now refuses a server whose certificate has changed; a bridge without the setting still connects. Update the setting after a planned certificate change on the server. (ENG-8404)
- github.com/tmc/langchaingo, now v0.1.17 — not reachable through benthos-umh: the Text chunker processor (`text_chunker`) uses only its text splitter, and the flaws are in parts the binary does not contain ([GHSA-5q23-4rx8-fmjf](https://github.com/tmc/langchaingo/security/advisories/GHSA-5q23-4rx8-fmjf), [GHSA-h8gp-27cm-286g](https://github.com/tmc/langchaingo/security/advisories/GHSA-h8gp-27cm-286g), [GHSA-m7p2-3526-4m7j](https://github.com/tmc/langchaingo/security/advisories/GHSA-m7p2-3526-4m7j), [GHSA-hw6m-pf8v-r48h](https://github.com/tmc/langchaingo/security/advisories/GHSA-hw6m-pf8v-r48h), [GHSA-jfmf-g297-mmh9](https://github.com/tmc/langchaingo/security/advisories/GHSA-jfmf-g297-mmh9)). (ENG-9010)
- Text chunker processor (`text_chunker`) with `token_encoding` set no longer downloads its vocabulary from openaipublic.blob.core.windows.net when it starts, so it now starts on a device without internet access, where it used to fail. The four built-in encodings are part of the binary, and the tokenizer behind this processor makes no outbound request. A firewall rule that allowed that host only for this processor can be removed. (ENG-9009, ENG-8738)

## [v0.21.0]

### Improvements

- EtherNet/IP input (ethernetip) with messagingMode unset now reads a controller that refuses to open a CIP connection: after the second connect attempt in a row that the controller refuses, it switches to unconnected messaging and logs the switch with the controller's reason. Until the switch, every connect asks for a CIP connection. After it, every connect reads without one and sends no Forward Open, so a controller that refused because it was momentarily out of connection slots stays on unconnected messaging until the bridge is restarted. It does not switch when the controller rejects the route path, whose error names the configured path, or the standard connection size, whose error names the controller's maximum when it reports one. Extended status 0x0318 (link address to self invalid) now counts as a route-path refusal too. It does not switch either while a configured tag may need more than the 498 bytes of data an unconnected reply carries; that error names the tags and what to change. Set messagingMode: connected to keep the previous behaviour, which never switches. (ENG-8531)
- EtherNet/IP input (ethernetip): a `struct` tag too large for one reply of the CIP connection is no longer published. Before, it was published cut off, holding only the bytes of the first reply, with nothing in the log. The input now skips the tag and warns `Skipping <tag>: partial transfer read of <tag>: structured tag types are not yet supported in fragmented reads`. On a CIP connection, a bridge whose only configured tags are such tags reconnects on every poll until the tags are changed. If you see this warning after the upgrade, read the struct's members as separate tags. (ENG-8463)
- EtherNet/IP input (ethernetip): a tag read the controller refuses with additional status words, such as a tag the connection may not reach, now fails with an error naming the controller's general status, e.g. `read of <tag> returned status Connection failure - A connection related service failed along the connection path.`, instead of an `unknown type` error. A refusal the controller sends without additional status words, such as the read of a misspelled tag, still reports a reply-parsing error; that is ENG-8653. (ENG-8463)

### Fixes

- EtherNet/IP input (ethernetip): a refused connection showed only the general status, for example "Connection failure", so its cause could not be diagnosed. The error now also shows the controller's additional status codes, for example general status 0x01 with additional status 0x031C, and for a routing error the remaining path size. (ENG-8525)
- EtherNet/IP input (ethernetip): one failed attempt to open the CIP connection, such as a network blip while the bridge and the PLC started together, left the input on the small 511-byte connection instead of 4000 bytes until the bridge restarted, so a tag that needs more than 511 bytes took several requests per poll or did not fit at all. The input now drops to 511 bytes only when the controller refuses the large connection size or does not support it. A controller that refuses the large request for another reason, but would have accepted the standard one, no longer connects in connected mode; set `messagingMode: unconnected` for such a controller. That mode reads at most 498 bytes of data per tag: a fixed-size tag that needs more is refused by name when the input starts, and a user-defined type, an Add-On Instruction or a string, whose size only the controller knows, is logged by name on every read it does not fit. (ENG-8526)
- EtherNet/IP input (ethernetip): a controller that refused every connection was asked again about once a second, for hours. The input now waits longer after each refusal, up to one minute. When the controller rejects the connection path (general status 0x01 with extended status 0x0311, 0x0312 or 0x0315), its error asks you to check `path` and the chassis slot instead of suggesting unconnected messaging. (ENG-8527)
- EtherNet/IP input (ethernetip): a tag configured as `string` that the controller holds as another type, such as a user-defined type, could make the input reserve several gigabytes of memory for one read, or crash the bridge when configured as `arrayofstring`. Such a read now fails with `problem reading tag <tag>: string length <n> exceeds the <m> bytes available`. (ENG-8463)
- EtherNet/IP input (ethernetip): every read of a number or boolean array too large for one reply of the CIP connection failed. Such an array is now read in full, in several requests. An array of strings that large still fails, now with an error that says so. (ENG-8463)
- EtherNet/IP input (ethernetip): a `bool` tag that addresses a bit of a SINT, such as `MySint.3`, failed on every read with `value was a SINT, but bit 3 was requested`, and now reads the bit. (ENG-8463)
- EtherNet/IP input (ethernetip): a `bool` tag that addresses a bit past the end of its tag, such as `MyInt.20`, was published as `false` on every read. Such a read now fails with `bit 20 is out of range for 0xC3 - INT`. A bridge whose only configured tags are such tags reconnects on every poll until the tags are changed. (ENG-8463)
- Updated dependencies with known vulnerabilities:
  - Goja (github.com/dop251/goja), the JavaScript engine, now v0.0.0-20261122185237-35fdc4b88e39 — not reachable in earlier releases: the flaw needs a script to detach an ArrayBuffer, which their Goja version cannot do. A script in the Node-RED JavaScript Processor (nodered_js), the Tag Processor (tag_processor), the Stream Processor (stream_processor) or the JavaScript processor (javascript) therefore cannot trigger it ([GHSA-943p-h5rg-xv8p](https://github.com/dop251/goja/security/advisories/GHSA-943p-h5rg-xv8p))
  - github.com/dvsekhvalnov/jose2go, now v1.13.0 — reachable only in the macOS and Windows binaries, through the Snowflake driver's credential cache: the Snowflake output (snowflake_put) and Snowflake connections (`driver: snowflake`) in the SQL inputs, outputs and processors (sql_select, sql_insert, sql_raw, and the deprecated sql) and the SQL cache (sql) ([GHSA-q88m-9w28-3cc4](https://github.com/dvsekhvalnov/jose2go/security/advisories/GHSA-q88m-9w28-3cc4), [GHSA-43qx-4w4f-26x2](https://github.com/dvsekhvalnov/jose2go/security/advisories/GHSA-43qx-4w4f-26x2), [GHSA-84m4-fx54-2xwf](https://github.com/dvsekhvalnov/jose2go/security/advisories/GHSA-84m4-fx54-2xwf)). The Linux binaries and the Docker image do not contain it

  Update to reduce your attack surface. (ENG-8632, ENG-8635)
- EtherNet/IP input (ethernetip): an array tag configured with a negative length crashed the input on its first poll, and the restart crashed the same way. `benthos lint` and the input at startup now refuse such a tag, with an error that names it. (ENG-8817)

## [v0.20.0]

### Improvements

- EtherNet/IP input (ethernetip) reads and logs the device information (vendor, device type, product code, serial and name) once, on its first successful connection, not on every reconnect. If the PLC drops the connection while the input reads the device information, that connection attempt fails, and the next attempt connects without reading it. A failed connection attempt logs one error line instead of two. (ENG-8402)
- EtherNet/IP input (ethernetip) can read tags without opening a CIP connection: set messagingMode: unconnected for controllers that refuse every Forward Open. It reads about 500 bytes of data per tag, and a tag of a fixed-size type that needs more is refused at startup. (ENG-8530)
- EtherNet/IP input (ethernetip): a path with an odd number of bytes, such as `1,0,1`, is now refused by `benthos lint` and at startup, so an input with such a path no longer starts after the upgrade. Check the path for a missing slot number first: the usual path is a port followed by a slot, such as `1,0`. If the odd path worked with your device, set `allowOddLengthPath: true`; the input then sends it as before and warns at startup. `benthos lint` also refuses a path with an element that is not a number from 0 to 255, which the input refuses at startup as well. (ENG-8521)
- Updated the bundled Redpanda Connect components from v4.118.0 to v4.120.0. See the [Redpanda Connect v4.119.0](https://github.com/redpanda-data/connect/releases/tag/v4.119.0) and [v4.120.0](https://github.com/redpanda-data/connect/releases/tag/v4.120.0) release notes for the full list
- Aerospike output (aerospike) is now available. It writes, replaces and deletes Aerospike records, with batching, TTL, generation checks and several authentication methods
- Bloblang method prune_empty removes null values, empty arrays and empty objects from a document, and is much faster than a recursive map that does the same
- Kafka inputs (kafka, kafka_franz) and Redpanda input (redpanda) now log a warning, at most every 10 seconds, when the output rejects their records, and count the rejected records per topic and partition in the kafka_nacks or redpanda_nacks metric. Before, a partition that kept replaying a rejected batch, or rejected records that `auto_replay_nacks: false` dropped, left no sign in the logs
- Azure Queue Storage input (azure_queue_storage) no longer deletes a message that the pipeline rejects. The queue now delivers it again right away, or after dequeue_visibility_timeout if the new reset_visibility field is false. Before, a rejected message was deleted from the queue and lost
- AWS DynamoDB CDC input (aws_dynamodb_cdc) with snapshot deduplication no longer skips change events for writes made just after the snapshot started when the host clock runs up to one minute ahead of AWS. Writes made in the minute before the snapshot start can now appear twice. If the host clock is further ahead, the input now logs a warning
- Redpanda output (redpanda) now writes up to max_in_flight batches at the same time. Before, it wrote one batch at a time, whatever max_in_flight was set to
- EtherNet/IP input (ethernetip) counts in a new `messages_dropped` metric each read that fails without losing the transport, and each value an interrupted poll had already read when a lost connection or a shutdown discarded it. Every drop carries a `reason` label, `skipped_read` for a read the poll skipped and `poll_interrupted` for a value an interrupted poll discarded, so a poll whose tags all fail no longer looks like a healthy stream that received nothing. A restart therefore adds one drop per tag the poll it interrupted had read, and the label keeps that routine event apart from a controller refusing reads. (ENG-8530)
- S7 input (s7comm): an address the PLC refuses, for example in a data block that does not exist or has optimized block access, no longer reads as 0. The input now sends no value for any of its addresses until you correct or remove the refused address. The log names the address and the PLC's reason. (ENG-8605)
- SFTP input (`sftp`): a path without wildcards is now used exactly as written in `paths`. Before, it was normalized, so `./in/a.csv` became `in/a.csv` and `/in//a.csv` became `/in/a.csv`. Such a path now appears as written in the `sftp_path` metadata, and with `watcher` enabled it is a new cache key, so a file already consumed is consumed once more. To keep the existing cache entries, write the path in its normalized form, e.g. `in/a.csv`. Paths that are already normalized and paths with wildcards do not change. (ENG-8652)

### Fixes

- EtherNet/IP input (ethernetip) closes the TCP connection of every connection attempt that the PLC refuses, for example with CIP status 0x01 (connection failure). Before, each refused attempt left one more session open on the PLC. In our tests each stayed open for up to two minutes, and one input held about 120 sessions on the PLC. These sessions could use up the PLC's connection slots and lock out other clients, such as HMIs or SCADA systems. (ENG-8402)
- EtherNet/IP input (ethernetip) waits one `pollRate` before it reconnects if it lost the connection before it delivered the values of a poll. Before, a PLC that closed the connection on every read got a new session many times per second, whatever the `pollRate`. If the input has delivered at least one poll on the connection, it reconnects without that wait, as before. (ENG-8402)
- EtherNet/IP input (ethernetip): an empty path (`path: ''`) was refused at startup, so a device that needs no routing, such as a Micro820, could not be configured. A path written with spaces, such as `1, 0`, was refused too. Both are now accepted, and when an element of the path is not a number from 0 to 255, the startup error names it. (ENG-8521)
- EtherNet/IP input (ethernetip) now sends a random, non-zero originator serial number, drawn once per input, instead of 0. A controller that rejects a zero originator serial number may have refused every connection from the input, and two inputs connecting to the same controller at the same moment no longer send identical connection identifiers. (ENG-8528)
- Updated dependencies with known vulnerabilities:
  - franz-go, now v1.22.4 — reachable only through the UNS input and output (uns) and the Kafka components kafka_franz, redpanda (input, output, cache and tracer), redpanda_migrator and ockam_kafka (GHSA-35vj-w9rx-j33h)
  - franz-go kmsg, now v1.15.3 — reachable only through the same components (GHSA-35vj-w9rx-j33h)
  - github.com/go-sql-driver/mysql, now v1.10.2 — reachable only through MySQL connections (`driver: mysql`) in the SQL inputs, outputs and processors (sql_select, sql_insert, sql_raw, and the deprecated sql), the SQL cache (sql), and the Apache Doris output (doris_stream_load) with `query_port` set ([GHSA-4v5x-9mc8-gr98](https://github.com/go-sql-driver/mysql/security/advisories/GHSA-4v5x-9mc8-gr98), [GHSA-9qjq-77h9-895w](https://github.com/go-sql-driver/mysql/security/advisories/GHSA-9qjq-77h9-895w))
  - OpenTelemetry OTLP trace and metrics exporters (gRPC and HTTP), now v1.48.0 — reachable only through the OpenTelemetry Collector tracer and metrics exporter (open_telemetry_collector) (GHSA-fjhj-hvgg-j937, GHSA-49pp-h3pg-v763, GHSA-g3pw-h497-xqr9)
  - sha1cd, now v0.8.0 — reachable only through the Git input (`git`), which could miss some SHA-1 collisions in the Git objects it reads ([GHSA-6qfv-cf29-c7pg](https://github.com/pjbgf/sha1cd/security/advisories/GHSA-6qfv-cf29-c7pg))

  Update to reduce your attack surface. (ENG-8638, ENG-8643, ENG-8646, ENG-8647)
- AWS DynamoDB output (aws_dynamodb) now writes the rest of a batch when some of its messages cannot be turned into an item, for example because a string_columns interpolation or a json_map_columns path fails. Before, one such message stopped the whole batch from being written
- AWS Kinesis input (aws_kinesis) now reads every shard of a stream that has more than 1000 shards, closed shards included, when it balances shards itself (streams listed without shard IDs). Before, it only found the first 1000 shards and never read the others
- Credentials in connection strings, URLs and configuration are now hidden in the error messages and logs of the bundled connectors. Before, some connectors wrote them there in plain text
- InfluxDB metrics exporter (metrics.influxdb) now applies its timeout field to writes as well as pings. Before, a write to an unresponsive InfluxDB server could hang without end
- Kafka output (kafka_franz) and Redpanda output (redpanda) now send a key that resolves to an empty string or to `null`, for example `${! @kafka_key }` for a record that had no key, as a null key. Before, such records got an empty key or the literal key `null`, and the default murmur2_hash partitioner sent all of them to the same partition
- Sparkplug B output (sparkplug_b) with qos 0 no longer stops sending when the connection to the MQTT broker drops while it publishes. Before, a publish could wait forever, and the output stopped sending any data
- S7 input (s7comm) no longer leaves its previous PLC connection open when it reconnects after a lost connection, or when the addresses do not fit the PDU size the PLC negotiated. On a PLC that allows only one connection, the leftover connection could block the reconnect until the connection timeout ran out, or for as long as the bridge ran with timeout: 0. (ENG-8671)
- S7 input (s7comm): a string address such as DB1.S0.10 now returns the whole text, up to 10 characters. Before, it returned at most 8, two fewer than the declared length, so a longer text lost its last characters. If you added 2 to the length in an address to work around this, remove it: the PLC refuses such a string at the end of a data block, and the input stops. (ENG-8604)
- S7 input (s7comm): when an address is listed more than once, the error now names it as you wrote it, so you can see which entry to remove. (ENG-8048)
- Updated dependencies with known vulnerabilities: github.com/pkg/sftp, now v1.13.13 — not reachable through benthos-umh: the SFTP input and output (`sftp`) use it only as an SFTP client, and the flaw is in its SFTP server ([GHSA-2cq8-f6vp-3rjq](https://github.com/pkg/sftp/security/advisories/GHSA-2cq8-f6vp-3rjq)). Update to reduce your attack surface. (ENG-8652)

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
