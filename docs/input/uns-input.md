# UNS (Input)

> **Works exclusively with UMH Core**
> Inside UMH Core you can leave the block empty — `uns: {}` — when UMH Core generates the
> flow; it sets the consumer group itself. A flow you write yourself needs its own
> `consumer_group` (see section 1): every flow that leaves it out shares the default group,
> and on the one-partition UNS topic only one flow in a group receives anything.
> If you run the plugin elsewhere, at minimum set `broker_address`.

## 1 Quick-start

**Single topic pattern:**
```yaml
input:
  uns:                     # broker and topic default on UMH Core
    consumer_group: temperature-to-erp # one group per flow – never share it
    umh_topic: "umh\\.v1\\..+" # optional regex – here "take everything"
pipeline:
  processors:
    - tag_processor:       # enrich, rename, move to UMH data model
        defaults: |
          msg.meta.location_path = "enterprise.demo.plant1.line1.plc1";
          msg.meta.data_contract = "_historian";
          msg.meta.tag_name      = "value";
          return msg;
output:
  uns: {}                  # hand the curated data back to UMH Core
```

**Multiple topic patterns (preferred for multiple filters):**
```yaml
input:
  uns:
    consumer_group: acme-sites # one group per flow – never share it
    umh_topics:            # list of regex patterns
      - "umh\\.v1\\.acme\\.berlin\\..+"
      - "umh\\.v1\\.acme\\.munich\\..+"
      - "umh\\.v1\\.acme\\.paris\\.production\\..+"
pipeline:
  processors:
    - tag_processor:       # same pipeline as above
        defaults: |
          msg.meta.location_path = "enterprise.demo.plant1.line1.plc1";
          msg.meta.data_contract = "_historian";
          msg.meta.tag_name      = "value";
          return msg;
output:
  uns: {}
```

| What | Default inside UMH Core |
|------|------------------------|
| **Broker address** | `localhost:9092` (embedded Redpanda) |
| **Kafka topic** | **`umh.messages`** (hard-wired) |
| **Consumer group** | `uns_plugin` — shared by every flow that leaves it unset. Always set one group per flow: inside UMH Core the UNS topic has one partition, so only one flow in a group receives anything (see section 5, Limits). |
| **Filter regex** | `.*` → receive all keys; override with `umh_topic:` (single pattern) or `umh_topics:` (multiple patterns) to limit what you pull |

## 2 Optional overrides

**Single topic pattern:**
```yaml
input:
  uns:
    umh_topic:           "umh\\.v1\\.acme\\.berlin\\..*"   # only Berlin site
    broker_address:  "edge-redpanda:9092"
    consumer_group:  "analytics_reader"
```

**Multiple topic patterns:**
```yaml
input:
  uns:
    umh_topics:          # list of regex patterns
      - "umh\\.v1\\.acme\\.berlin\\..*"
      - "umh\\.v1\\.acme\\.munich\\..*"
    broker_address:  "edge-redpanda:9092"
    consumer_group:  "analytics_reader"
```

| Field | Purpose & Default |
|-------|-------------------|
| `umh_topic` | **Single regex pattern** against the Kafka key (UMH topic). Default `.*`. Cannot be used with `umh_topics`. |
| `umh_topics` | **List of regex patterns** against the Kafka key (UMH topic). Preferred for multiple filters. Cannot be used with `umh_topic`. The patterns are combined into one, and a record matching several is delivered once. |
| `broker_address` | Bootstrap broker address. Default `localhost:9092`. A comma-separated list works only with `reliable_delivery: true`; without it, the input reads the whole value as one address. |
| `consumer_group` | Consumer-group ID (offset tracking). Default `uns_plugin`. Do not share a group between two flows: inside UMH Core the UNS topic has one partition, so only one flow in the group receives anything (see section 5, Limits). |
| `topic` | **[DEPRECATED]** Use `umh_topic` instead. Still supported for backward compatibility. |
| `metadata_format` | `string` (default) or `bytes` — whether a Kafka header reaches the pipeline as a string or as raw bytes. |
| `compatibility` | Opt-in behavior changes. See [Reliable delivery](#4-reliable-delivery). |

## 3 What the plugin does behind the scenes

1. **Poll** `umh.messages` continuously.

2. **Filter** records whose umh_topic matches the topic regex (fast path if you only need a subset).

3. **Convert** each record into a Benthos message:
  - Payload → Value (raw bytes).
  - Metadata →
    - `kafka_timestamp_ms` - Kafka record timestamp in milliseconds: the time the producer supplied under `CreateTime`, or the broker's append time under `LogAppendTime` (see section 5, With `reliable_delivery: true`, Time)
    - `kafka_msg_key` - Original Kafka message key (same as umh_topic)
    - `kafka_topic` - Physical Kafka topic name (e.g., "umh.messages")
    - `umh_topic` - **UMH topic structure** from Kafka message key (e.g., "umh.v1.enterprise.plant1._historian.temperature")
    - Every Kafka header becomes `meta(...)` for processors downstream

4. **Acknowledgement.** By default this input does not redeliver a message your pipeline rejects
   while it keeps running. A rejection is your pipeline giving up on a batch — an output
   that returns an error once its own retries are used up, or a processor that fails the
   batch. A rejection commits nothing, but a batch your pipeline accepts commits every
   offset read so far: the rejected one's included, and the offsets of batches already
   read but not yet acknowledged. From then on every reading of the rejected batch your
   output did not write is lost, not only the rejected one. A restart recovers only
   readings that are not committed yet.

   **If you need a reading to survive a destination that rejects it**, set
   `compatibility.reliable_delivery: true`. See [Reliable delivery](#4-reliable-delivery).

**Performance notes**
- A very complex regular expression can cost CPU (back-tracking). Stick to anchored, specific patterns such as
`umh\\.v1\\.acme\\.(berlin|munich)\\..*` rather than `.*temperature.*` if throughput matters.

## 4 Reliable delivery

`compatibility.reliable_delivery: true` routes this input to an engine that keeps every message
in flight until your pipeline acknowledges it. A rejected message is redelivered until it is
accepted, and the committed offset never moves past it. Two cases still lose readings; see
Limits under [Delivery guarantees](#5-delivery-guarantees).

```yaml
input:
  uns:
    compatibility:
      reliable_delivery: true
    umh_topics:
      - "umh\\.v1\\.acme\\.berlin\\..+"
    consumer_group: "analytics_reader"
```

The flag needs a benthos-umh release that includes it: the first release after v0.21.1 whose
changelog lists reliable delivery on the UNS input, or a binary built with `make build`. To check
an instance, set the flag and deploy the flow. A release from before the flag refuses the field
with `field compatibility not recognised`. A binary built without `make build` refuses the flag
with `uns: compatibility.reliable_delivery is not available in this benthos-umh build`.

The flag is off unless you set it to `true`: an absent `compatibility` block, an absent key and
an explicit `false` all keep the previous behavior. With the flag, your fields, their defaults,
the topic aliases and `metadata_format` mean what they meant before, except for the changes
listed below. Each message also carries more metadata: `kafka_key`, `kafka_partition`,
`kafka_offset`, `kafka_timestamp_unix`, `kafka_tombstone_message` and `kafka_lag`.

**What changes when you enable it**

- A rejected message is redelivered until it is accepted instead of being lost, so a destination
  that is temporarily down no longer costs you the readings sent while it was down. The two
  cases under Limits in [Delivery guarantees](#5-delivery-guarantees) are the exception.
- A record with an empty or absent Kafka key is dropped rather than delivered. The default `.*`
  pattern used to pass such records through, and the `uns` output rejects them forever, so this
  removes a way to stall your own flow. The exception is a keyless record with a Kafka header
  named `kafka_key`: under a pattern that matches an empty key, such as `.*`, it is delivered
  under the topic the header names if that topic matches your patterns (see Limits below).
- **The input's metrics change names.** See [Metrics](#6-metrics) before you enable it on a flow
  that has alerts or dashboards.
- The engine requests records as soon as they exist: its Kafka fetch minimum is 1 byte, not the
  default engine's 1 MB, so a low-volume flow no longer waits up to a second for each fetch to
  fill up.
- Some values the default engine accepts are refused at startup: an empty or whitespace-only
  `umh_topics` element, an empty `consumer_group`, and a `kafka_topic` that is not a legal Kafka
  topic name (1 to 249 of `a-z A-Z 0-9 . _ -`, and not `.` or `..`). The default engine starts
  with an empty `consumer_group` or `kafka_topic` but fails every connection attempt.
- `broker_address` is split on commas, so `broker1:9092,broker2:9092` gives two brokers. The
  default engine reads the whole value as one address and cannot connect to a list.
- A producer header named `kafka_topic` or `kafka_timestamp_ms` replaces the value the record
  carries. The default engine always delivers the record's own topic and timestamp. Both
  engines deliver `kafka_timestamp_ms` as a string. Under `metadata_format: bytes`, a
  `kafka_topic` header arrives as bytes.

## 5 Delivery guarantees

The input has two engines and their guarantees differ. This section describes both:
`reliable_delivery: true` first, then the default.

### With `reliable_delivery: true`

**Delivery and acknowledgement.** At-least-once, except in the two cases under Limits below.
A message stays in flight until your pipeline acknowledges it; a rejected message is
redelivered until it is accepted, and the committed offset never moves past it. Acknowledged
offsets are committed on the engine's 100 ms commit schedule; a batch your pipeline rejects
holds its partition's commit back until it is accepted.

The unit of acknowledgement is a batch of up to 32 KB of keys and values from one partition;
a larger record forms a batch alone. One fetch can become several batches, and records of
consecutive fetches can share one. Two things follow that your pipeline must tolerate:

- **A restart redelivers everything since the last commit.** Acknowledged offsets are
  committed every 100 ms, so at any moment the messages your output has already accepted but
  which are not yet committed will all be delivered again if UMH Core stops. That is usually
  one commit period's worth, but it is not a guaranteed bound: a batch the output keeps
  rejecting holds its partition's commit back, so after a long outage the replay reaches back
  to the oldest unacknowledged message. Two restarts close together can deliver a message
  three times. Reason about the time since the last commit, not about a batch size. Your
  output must be idempotent on the *n*th arrival, not just the second: for time-series data
  the topic and the timestamp are the key, so rewriting the same value is harmless, but
  anything that counts or appends is not safe. Each message carries `kafka_offset` and
  `kafka_partition` under the flag, so a deduplicator can recognise a repeat by its Kafka
  offset, which the default engine does not expose. A producer can override both: a Kafka
  header named `kafka_offset` or `kafka_partition` replaces the value, the same way a
  `kafka_key` header replaces the key (see Limits below). The `uns` output never writes such
  headers, so only a producer other than the `uns` output can do this, such as a third-party
  client or a Kafka output that forwards all metadata. `kafka_topic` and `kafka_timestamp_ms`
  can be overridden the same way. On a topic such a producer writes to, do not trust these
  values for deduplication or in `redpanda_nacks` labels.
- **One rejected message replays its batch.** When the output fails the whole batch with a
  plain error, as the `uns` output does, the whole batch is sent again on every retry, about
  once a second, for as long as the failure lasts. When the output reports which messages
  failed, as `reject_errored` or a `switch` output with a `reject` case does, only those are
  sent again. Either way, the partition delivers nothing else meanwhile (see Order for the
  exception). The cost is duplicate processing, and duplicate writes at the system you forward
  to when the output writes part of a batch before it fails.

**Order.** Messages for a given topic are first delivered in the order they were written. A
redelivery resends the whole batch, or only the failed messages when the output reports which
ones failed, so a consumer that tracks the stream sees it go back to the first failed message
and repeat. While a batch is in flight, its partition delivers nothing else, so a redelivered
batch is never written after a later one. Once the batch is accepted, the last value written
is the newest again.

The exception is an output that hands messages to a Kafka producer: `redpanda`,
`redpanda_common`, `redpanda_migrator`, `kafka_franz` or `ockam_kafka`, also inside
`fallback`, `switch` or `broker`. It releases the partition as soon as every record of a
batch is handed to the producer, before Kafka accepts it. Later batches are then delivered
while a rejected one retries, so a redelivered batch can be written after a later batch for
the same topic, and the last value written to your destination can be stale. A
batch in which this input dropped a record never reaches that point, because the dropped
record is never handed to the producer: a keyless record under a pattern such as `.*`, or a
record dropped for its `kafka_key` header (see Limits). Its partition stays blocked until the
batch is accepted, as with any other output. A keyless record under a narrower pattern is
dropped earlier, while the engine fetches it, and does not hold the partition.

A processor that accumulates state, such as a counter or a projection, must tolerate the
rewind as well as the duplicates.

**State.** The plugin keeps none. The read position lives in the Kafka consumer group and
survives a restart. A new `consumer_group` always starts at the oldest available message, and
there is no way to start from "now": a new flow on a busy topic reads the whole history first.
Whether `umh.messages` is compacted depends on the UMH Core instance's
`defaultTopicCleanupPolicy` setting. On a compacted topic, compaction removes older values
in the background, so the history holds the latest value per topic and possibly some older
ones. Do not treat it as a snapshot of the current state.

**Time.** `kafka_timestamp_ms` is the Kafka record timestamp, not when the measurement
was taken. UMH Core does not set `log.message.timestamp.type`, so the UNS topic uses
Kafka's default `CreateTime`: the timestamp the producer supplied when it sent the
record, which may be earlier than the moment Kafka stored it. Only a topic reconfigured
to `LogAppendTime` carries the broker's store time. Event time, if you need it, is
whatever your payload carries. The plugin does not read, set or reorder by event time.

**Errors.** There is no retry limit and no dead-letter queue. A message your pipeline rejects
every time is redelivered forever, and the committed offset never moves past it (except in
the batch-merging case under Limits). That includes a message whose Kafka key is not a valid
UMH topic: this input accepts any key matching your `umh_topics` patterns, while the `uns` output
refuses a key that is not a valid UMH topic, such as one with an empty level or without a `_`
data contract, so such a key from a third-party producer stalls the flow. `redpanda_nacks`
increasing and `redpanda_lag` staying above zero show the stall (see [Metrics](#6-metrics)).

The flow does not move on by itself. If the destination was down, fix it: the next retry
delivers the batch. If the message will never be accepted, change the flow so it is dropped
before the output, and deploy it again: narrow `umh_topics` so the key no longer matches, which
drops the record before your pipeline and commits past it, or drop the message in a processor
with `root = deleted()` under a condition that recognises it. Routing failed messages to a
[fallback output](https://docs.redpanda.com/redpanda-connect/components/outputs/fallback), which
tries a second destination when the first one rejects the message, also unblocks the flow, but
sends every later rejection there too.

While such a message is redelivered, its partition delivers nothing else. The engine reads
ahead of your pipeline into a read-ahead buffer per partition and keeps fetched records there,
the batch in flight included, until they are acknowledged. Once 1 MB or more of a partition's
records wait there, the engine stops fetching from that partition; a single fetch can take it
past 1 MB. This buffer is what fills up while the message retries. With
a Kafka producer output (see Order), later messages keep being delivered and acknowledged
while the rejected one retries, without a limit, but none of them is committed: a restart
redelivers all of them.

While the redelivery lasts, the engine logs a warning at most once every 10 seconds, with the
sentence "Fix the output error, route failed messages to a fallback output, or set
auto_replay_nacks to false to drop them". Only the first two apply: `auto_replay_nacks` is not a
field of this input, because the engine pins it to `true` — that is what makes the delivery
at-least-once. Every rejected message also counts in the engine's `redpanda_nacks` counter,
with `topic` and `partition` labels. When the output fails the whole batch, the count includes
records this input dropped from it.

**Limits.** Inside UMH Core the UNS topic has exactly one partition, so two flows sharing a
`consumer_group` do not share the work — one receives everything and the other receives
nothing. If the flow is down longer than the UNS topic's retention, the UNS deletes the oldest
readings the flow has not consumed yet, and no metric counts their loss. The engine suits
forwarding UNS data to systems that tolerate duplicates; it does not suit, yet, a flow that
must give up on a message it cannot process. Besides retention, two cases lose readings even
with the flag:

- **A `kafka_key` header that is empty, null or fails your patterns.** A producer that sets a
  Kafka header literally named `kafka_key` overrides the record key, so a message can be
  delivered, and written back, under a different topic; keep `umh_topics` as narrow as you can, since a
  spoofed topic still has to match your patterns. A `kafka_key` header that is empty, null or
  fails your patterns drops the record even when its real key matches them. That record never
  reaches your pipeline and is committed with its batch, so it is lost. Narrow patterns do not
  prevent this loss. `dropped_keyless` and `dropped_unmatched_key` count it (see
  [Metrics](#6-metrics)).
- **A processor that merges the batch, in front of an output that rejects per message.** If a
  processor collapses the batch into one message — `archive` does — and the output rejects
  individual messages — a `switch` output with a `reject` case does — Benthos maps the
  rejection back to the first source message only: it replays that one and, once it is
  accepted, commits the whole batch with it, so the other readings of the batch are never
  redelivered, silently. The mapping is made by Benthos's automatic nack replay, which this
  engine inherits; it is not specific to this input. An output that fails with a plain error
  replays the whole batch, so the `historian` and `uns` outputs are not affected. Until it is
  fixed, do not put a batch-merging processor in front of an output that rejects per message.

### Without `reliable_delivery`

This is what the input does by default, and what every flow that does not set the flag keeps
doing.

**Delivery and acknowledgement.** Neither at-least- nor at-most-once: the input can both
lose readings and repeat them. The input commits offsets itself when your pipeline
acknowledges a batch. A rejected batch commits nothing, but a batch your pipeline accepts
commits every offset read so far, the rejected one included, so the rejected batch's
readings are never redelivered after that. Every reading of it your output did not write
is lost.

**After a rejection.** A restart replays only the readings that no accepted batch has
committed. A rejection commits nothing itself, but the input reads ahead, so an accepted
batch commits the offsets of every batch already read — a rejected batch covered that way
is committed and is not replayed. Until an accepted batch covers it, the rejected batch
is uncommitted, and a restart delivers it again together with everything fetched since
the last commit.

**Reading ahead.** The input reads ahead of your pipeline, and an accepted batch commits
the offsets of everything already read — including batches still in flight. If the
process dies before a batch already read is written, that batch is lost too, without any
rejection ever happening.

**Duplicates.** None while the input keeps running and keeps its partition, because it
never redelivers. A consumer-group rebalance is the exception that needs no restart:
when another member joins or leaves your group, the partition moves on from the last
commit, and the readings fetched since then are delivered again. A restart delivers
again everything fetched since the last commit — a rejected batch no accepted batch has
committed, and any batch read but not yet written (see After a rejection). For
time-series data the topic and the timestamp usually make the repeat harmless, but your
sink decides: where it keeps the last write, a replayed older reading can overwrite a
newer one that shares its timestamp. The input exposes no `kafka_offset`, so a
deduplicator cannot recognise a repeat by its Kafka offset; it has to use what the
message itself carries.

**Order.** Messages for a given UMH topic (the Kafka key) arrive in the order they were
written; inside UMH Core the UNS topic has a single partition, so the order holds for all
messages.

**State.** The answer is the same as with the flag: the plugin keeps no state of its own,
the read position lives in the Kafka consumer group and survives a restart, and a new
`consumer_group` always starts at the oldest available message. See the **State** paragraph
above for what a compacted topic does to that history.

**Time.** The same as with the flag: `kafka_timestamp_ms` is the Kafka record timestamp, not
when the measurement was taken, and the plugin does not read, set or reorder by event time.
See the **Time** paragraph above for the `CreateTime` / `LogAppendTime` distinction.

**Errors.** A batch your pipeline rejects is not retried while the input keeps running, and
there is no dead-letter queue. Once a later batch commits past it, its readings are gone;
no metric counts the readings lost. The rejection itself is visible: a batch the output
failed to write adds one to the output's `output_error` counter, and a batch refused under
`error_handling.strict`, because a processor failed one of its messages, counts in
`output_rejected` instead, one per failed message. The log carries the error lines, the
input's `Error processing the batch: …` among them.

**Limits.** Inside UMH Core the UNS topic has exactly one partition, so two flows sharing a
`consumer_group` do not share the work: one receives everything and the other receives
nothing. The `kafka_key` header spoof described above does not exist here: the record
key decides the filter and the `umh_topic` your pipeline sees, and a Kafka header named
`kafka_key` (some producers set one) is forwarded as ordinary metadata and changes nothing. A keyless record, which a `.*` pattern accepts, is
delivered with an empty `umh_topic`. If your pipeline passes that metadata through
unchanged, the [`uns` output](../output/uns-output.md) refuses the whole batch and writes
none of it, so one such record can lose every reading of the batch it arrived in — for
good once an accepted batch has committed past it; until then, fixing the flow and
restarting replays the batch (see After a rejection). A pipeline whose processors set a
new `umh_topic` — the tag processor in the quick start does — is not affected. With the
flag, keyless records are dropped before your pipeline instead, unless they carry a
`kafka_key` header that matches your patterns (see section 4). If the flow is down longer
than the UNS topic's retention — on a new UMH Core instance seven days, because `umh.messages` uses `cleanup.policy = delete` — the UNS
deletes the oldest readings the flow has not consumed yet, and no metric counts their
loss. On an instance kept from an older configuration whose `defaultTopicCleanupPolicy`
is `compact` (or unset), `umh.messages` is compacted instead: readings are not deleted
by age, only superseded values are removed, so the latest value per topic survives
however long the flow was down (see State above). An older instance that sets `delete`
explicitly keeps the seven-day deletion. The input suits a flow that must keep moving
when a message cannot be processed; it does not suit a flow that must not lose readings.
A restart replays uncommitted readings, so the output must tolerate duplicates.

The counters in section 6 that describe redelivery do not move on this path.

## 6 Metrics

**Enabling `reliable_delivery` changes which metrics this input emits. Alerts and dashboards
built on the names below stop receiving data, silently — an alert that never fires looks exactly
like a system with no problems. Update them in the same change that sets the flag.**

Without the flag, the input emits `input_uns_connected`, `input_uns_records_received`,
`input_uns_records_filtered`, `input_uns_connection_errors`, `input_uns_poll_errors`,
`input_uns_batch_processing_time`, `input_uns_connection_time` and
`input_uns_records_commit_time`.

With the flag, none of those are emitted. The engine emits the standard Redpanda Connect input
metrics, including `redpanda_lag`, plus three counters of its own. Each counts records it drops.

`dropped_keyless` and `dropped_unmatched_key` count per drop, not per distinct record: a batch
the output keeps rejecting outright is replayed in full (see [One rejected message replays its
batch](#5-delivery-guarantees)), so a record the filter already dropped is dropped and counted
again on every replay. A climbing count is a hint, not a diagnosis: with a flat `redpanda_nacks`
it usually means new records, and with a climbing `redpanda_nacks` it usually means retries of
the same ones — but the drop counters count every filtering pass while `redpanda_nacks` counts
only rejections, so the retry of a rejection that began before you started watching can also
move a drop counter on its own. `redpanda_key_filtered_records_total`
counts each record once, as it is fetched: a batch that retries is resent from the engine's
read-ahead buffer (see Errors in [Delivery guarantees](#5-delivery-guarantees)) without
refetching, so this counter stays flat during retries.

A counter that has not counted anything yet does not appear on the metrics endpoint at all, so an
absent counter means zero:

- `redpanda_key_filtered_records_total` — a record whose key matched none of your `umh_topics`
  patterns, dropped before a message is built for it. If it counts every record and nothing is
  delivered, check your patterns.
- `dropped_keyless` — a record with an empty or absent Kafka key that your patterns would
  otherwise accept (for example under `.*`). Under narrower patterns, keyless records are counted
  in `redpanda_key_filtered_records_total` instead. A record whose real key matches but whose
  `kafka_key` header is empty or null is also counted here. A non-zero value therefore means a
  producer is writing keyless records to the topic, or records with an empty or null `kafka_key`
  header. The record is lost (see Limits in [Delivery guarantees](#5-delivery-guarantees)); a
  replay of that batch filters and counts it again. Under a pattern that matches an empty key,
  such as `.*`, a keyless record whose `kafka_key` header matches your patterns is
  delivered and is not counted here; under a narrower pattern, such as `umh\.v1\..*`, the engine
  drops it while fetching and counts it in `redpanda_key_filtered_records_total`.
- `dropped_unmatched_key` — a record whose Kafka key matched your patterns, but whose
  `kafka_key` metadata is a non-empty value that did not (an empty or null one counts in
  `dropped_keyless`). This happens when a producer sets a Kafka header named `kafka_key`, which
  overrides the record key in the metadata. The record is lost (see Limits in
  [Delivery guarantees](#5-delivery-guarantees)); a replay of that batch filters and counts it
  again. Remove that header from the producer.

The counters appear under these bare names, carrying the `path` and `label` labels that identify
the emitting component, in whatever metrics exporter you configure. Delivered records increment
none of them.

`input_received` does not show a stall: a flow stuck on a rejected message keeps it moving,
because every redelivery counts again. To detect a stall, alert on `redpanda_nacks` increasing
(it counts the rejected messages again on every retry, about once a second), or on `redpanda_lag`
staying above zero without falling. `redpanda_lag` is the distance from the end of the partition
to the committed offset, refreshed every 5 seconds, so it grows only while producers keep writing.

There is no `input_received` equivalent for a filtered record, because the engine never builds a
message for one — so while a flow works through a backlog that matches none of your patterns,
`redpanda_key_filtered_records_total` is the only counter that moves, and `redpanda_lag` falls as
the engine commits past the filtered records.

What each old metric maps to:

| Without the flag | With the flag |
| --- | --- |
| `input_uns_connected` (gauge, 1 while connected) | No gauge. The counters `input_connection_up`, `input_connection_failed` and `input_connection_lost` count connection events; alert on an increase of `input_connection_lost`. For a stalled flow, see the note above the table. |
| `input_uns_records_received` (every record consumed, before the filter) | No single metric. `input_received` counts delivery attempts of the records your patterns accept, redeliveries included; the three drop counters above (`redpanda_key_filtered_records_total`, `dropped_keyless`, `dropped_unmatched_key`) count the rest. These metrics do not add up to the records consumed: records the engine has fetched but not yet handed to your pipeline count nowhere, and during retries `input_received` counts every pass again, as do the two `dropped_` counters when the whole batch is replayed. `redpanda_lag` and `input_pending` show the backlog not yet committed. |
| `input_uns_records_filtered` (records that passed your `umh_topics` patterns) | `input_received`, with two differences. Records the engine drops after your patterns accepted them (keyless records under a pattern such as `.*`, and records whose `kafka_key` header is empty or fails your patterns) count in `dropped_keyless` or `dropped_unmatched_key` instead, where the old counter counted them. And every redelivery counts again. A record rejected 12 times and then accepted adds 13 where the old counter added 1, and when the output fails the whole batch, every record of that batch adds as many. The old counter counted each record once, because the default engine does not redeliver while it runs. |
| `input_uns_connection_errors` | `input_connection_failed`. The old counter was never incremented, so it never moved either. |
| `input_uns_poll_errors` | No equivalent. The engine logs poll errors and reconnects; a broker that keeps failing shows up as `input_connection_lost` followed by `input_connection_up`. |
| `input_uns_batch_processing_time` (one poll and its processing) | No equivalent. `input_latency_ns` measures more: the time from a batch being read until your pipeline acknowledges it. |
| `input_uns_connection_time` | No equivalent. |
| `input_uns_records_commit_time` | No equivalent. The engine commits marked offsets on its own 100 ms schedule, after the batch has been acknowledged; the commit is asynchronous, so its cost is not part of `input_latency_ns`, which ends at the acknowledgement. |

For the standard consumer metrics (throughput, latency, connection state, and consumer-group
lag), see the Redpanda Connect
[redpanda input](https://docs.redpanda.com/redpanda-connect/components/inputs/redpanda) and
[metrics](https://docs.redpanda.com/redpanda-connect/components/metrics/about) documentation.

## 7 Typical end-to-end flow

```mermaid
graph LR
  A[Redpanda umh.messages] -->|uns input| B[Tag Processor]
  B -->|curated<br>topic & payload| C[uns output]
  C --> D[Redpanda umh.messages]
```

Use this pattern when you need to tap into the Unified Namespace, enrich / transform the stream, and publish the result back (or to another cluster).

## 8 FAQs / Troubleshooting

- **"No messages appear"** – your regex under `umh_topic:` or `umh_topics:` filtered everything out,
  or another flow shares your `consumer_group`: inside UMH Core the UNS topic has one partition,
  so only one flow in a group receives anything; give each flow its own group (see [Delivery guarantees](#5-delivery-guarantees),
  Limits).
  Start with `.*` (or `[".*"]` for umh_topics), verify the flow works, then tighten the pattern.

- **"consumer group lag grows forever"** – your pipeline never ACKs.
  Check downstream processors / outputs for errors; the input only commits on ACK. With
  `reliable_delivery: true`, a message the output rejects every time holds the commit: watch
  `redpanda_nacks` and see [Delivery guarantees](#5-delivery-guarantees), Errors.
