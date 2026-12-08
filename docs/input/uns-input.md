# UNS (Input)

> **Works exclusively with UMH Core**
> Inside UMH Core you can leave the block empty — `uns: {}`.
> If you run the plugin elsewhere, at minimum set `broker_address`.

## 1 Quick-start (99 % of users)

**Single topic pattern:**
```yaml
input:
  uns:                     # nothing else needed on UMH Core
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
| **Consumer group** | `uns_plugin` |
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
| `umh_topics` | **List of regex patterns** against the Kafka key (UMH topic). Preferred for multiple filters. Cannot be used with `umh_topic`. |
| `broker_address` | Comma-separated bootstrap list. Default `localhost:9092`. |
| `consumer_group` | Consumer-group ID (offset tracking). Default `uns_plugin`. |
| `topic` | **[DEPRECATED]** Use `umh_topic` instead. Still supported for backward compatibility. |
| `metadata_format` | `string` (default) or `bytes` — whether a Kafka header reaches the pipeline as a string or as raw bytes. |
| `compatibility` | Opt-in behavior changes. See [Reliable delivery](#4-reliable-delivery). |

## 3 What the plugin does behind the scenes

1. **Poll** `umh.messages` continuously.

2. **Filter** records whose umh_topic matches the topic regex (fast path if you only need a subset).

3. **Convert** each record into a Benthos message:
  - Payload → Value (raw bytes).
  - Metadata →
    - `kafka_timestamp_ms` - Kafka record timestamp in milliseconds (when the record was written to Kafka)
    - `kafka_msg_key` - Original Kafka message key (same as umh_topic)
    - `kafka_topic` - Physical Kafka topic name (e.g., "umh.messages")
    - `umh_topic` - **UMH topic structure** from Kafka message key (e.g., "umh.v1.enterprise.plant1._historian.temperature")
    - Every Kafka header becomes `meta(...)` for processors downstream

4. **Acknowledgement — read this before you rely on it.** By default this input does **not**
   redeliver a message your pipeline rejects. A rejection commits nothing, but the next batch
   your pipeline accepts commits every offset read so far, the rejected one included. From then
   on the reading is lost, and a restart cannot bring it back: a restart recovers only readings
   that are not committed yet. A rejection loses the whole batch, not only the reading that failed.
   Measured 2026-12-01: the output rejected one of ten readings, the six readings in its batch
   never arrived, and consumer lag read zero afterwards. An earlier run on 2026-11-26 saw the flow
   stop after the rejection instead, until a restart replayed everything.

   **If you need a reading to survive a destination that rejects it**, set
   `compatibility.reliable_delivery: true`. See [Reliable delivery](#4-reliable-delivery).

**Performance notes**
- A very complex regular expression can cost CPU (back-tracking). Stick to anchored, specific patterns such as
`umh\\.v1\\.acme\\.(berlin|munich)\\..*` rather than `.*temperature.*` if throughput matters.

## 4 Reliable delivery

`compatibility.reliable_delivery: true` routes this input to an engine that keeps every message
in flight until your pipeline acknowledges it. A rejected message is redelivered until it is
accepted, and the committed offset never moves past it.

```yaml
input:
  uns:
    compatibility:
      reliable_delivery: true
    umh_topics:
      - "umh\\.v1\\.acme\\.berlin\\..+"
    consumer_group: "analytics_reader"
```

The flag needs an official benthos-umh release, or a binary built with `make build`. Any other
build refuses it at startup.

The flag is off unless you set it to `true`: an absent `compatibility` block, an absent key and
an explicit `false` all keep the previous behavior. Your existing fields, defaults, topic
aliases and `metadata_format` work unchanged in both modes.

**What changes when you enable it**

- A rejected message is redelivered until it is accepted instead of being lost, so a destination
  that is temporarily down no longer costs you the readings sent while it was down.
- A record with an empty or absent Kafka key is dropped rather than delivered. The default `.*`
  pattern used to pass such records through, and the `uns` output rejects them forever, so this
  removes a way to stall your own flow. The exception is a keyless record with a Kafka header
  named `kafka_key`: under a pattern that matches an empty key, such as `.*`, it is delivered
  under the topic the header names if that topic matches your patterns (see Limits below).
- **The input's metrics change names.** See [Metrics](#6-metrics) before you enable it on a flow
  that has alerts or dashboards.

## 5 Delivery guarantees

The input has two engines and their guarantees differ. This section describes both:
`reliable_delivery: true` first, then the default.

### With `reliable_delivery: true`

**Delivery and acknowledgement.** At-least-once. A message stays in flight until your pipeline
acknowledges it; a rejected message is redelivered until it is accepted, and the committed
offset never moves past it. Offsets are committed every 5 seconds, and only after the whole
batch has been acknowledged.

Because the unit of acknowledgement is a whole Kafka fetch, two things follow that your pipeline
must tolerate:

- **A restart redelivers everything since the last commit.** Offsets are committed every 5
  seconds, and only after a whole batch has been acknowledged, so at any moment the messages
  your output has already accepted but which are not yet committed will all be delivered again
  if UMH Core stops. That is not one fetch. In testing, 600 messages had been accepted
  downstream with nothing committed, and a restart at that point redelivered all 600; two
  restarts close together delivered some messages three times. Reason about five seconds of your
  throughput, not about a batch size. Your output must be idempotent on the *n*th arrival, not
  just the second: for time-series data the topic and the timestamp are the key, so rewriting
  the same value is harmless, but anything that counts or appends is not safe.
- **One rejected message replays its batch.** Messages the output already accepted are sent
  again on every retry, about once a second, for as long as the failure lasts. One rejected
  message among 500 produced roughly 36 delivery attempts per message over an 80-second outage.
  Nothing is lost; the cost is duplicate writes at the system you forward to.

**Order.** Within one delivery pass, messages for a given topic arrive in the order they were
written. A redelivery restarts at the beginning of its batch, so a consumer that tracks the
stream sees it go backwards and repeat. A redelivered batch can be written after a later batch
for the same topic, so the last value written to your destination can be stale. A processor that
accumulates state, such as a counter or a projection, must tolerate the rewind as well as the
duplicates.

**State.** The plugin keeps none. The read position lives in the Kafka consumer group and
survives a restart. A new `consumer_group` always starts at the oldest available message, and
there is no way to start from "now": a new flow on a busy topic reads the whole history first.
On a compacted topic, compaction removes older values in the background, so the history holds
the latest value per topic and possibly some older ones. Do not treat it as a snapshot of the
current state.

**Time.** `kafka_timestamp_ms` is the Kafka record timestamp, not when the measurement was
taken. Under the topic's default `CreateTime` the producer sets it when it sends the record;
under `LogAppendTime` it is when the broker stored the record. Event time, if you need it, is
whatever your payload carries. The plugin does not read, set or reorder by event time.

**Errors.** There is no retry limit and no dead-letter queue. A message your pipeline rejects
every time is redelivered forever, and the committed offset never moves past it. Later messages
on its partition are still delivered for a while, but none of them is committed, and once the
partition's buffer is full that partition stops. That includes a message whose Kafka key is not a valid UMH topic: this input accepts any key matching
your `umh_topics` patterns, while the `uns` output accepts only the UMH topic alphabet
(`a-z A-Z 0-9 . _ -`), so a key outside it from a third-party producer will stall the flow until
someone intervenes. Watch consumer-group lag to detect this.

**Limits.** Inside UMH Core the UNS topic has exactly one partition, so two flows sharing a
`consumer_group` do not share the work — one receives everything and the other receives nothing.
A producer that sets a Kafka header literally named `kafka_key` overrides the record key, so a
message can be delivered, and written back, under a different topic; keep `umh_topics` as narrow
as you can, since a spoofed topic still has to match your patterns. Suited to forwarding UNS data
to systems that tolerate duplicates. Not suited, yet, to a flow that must give up on a message it
cannot process.

### Without `reliable_delivery`

This is what the input does by default, and what every flow that does not set the flag keeps
doing.

**Delivery and acknowledgement.** At-most-once. The input commits offsets itself when your
pipeline acknowledges a batch. A rejected batch commits nothing, but the next batch your
pipeline accepts commits every offset read so far, the rejected one included, so the rejected
reading is never redelivered. That reading is lost (ENG-8191).

**After a rejection.** A restart recovers only the readings that are not committed yet. Once a
later batch has been accepted, a restart cannot bring the rejected reading back. This is not
fixed on this path; `reliable_delivery: true` is the fix.

**Duplicates.** None in normal operation, because nothing is redelivered.

**Order.** Messages for a given topic arrive in the order they were written.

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
A counter that has not counted anything yet does not appear on the metrics endpoint at all, so an
absent counter means zero:

- `redpanda_key_filtered_records_total` — a record whose key matched none of your `umh_topics`
  patterns, dropped before a message is built for it. If it counts every record and nothing is
  delivered, check your patterns.
- `dropped_keyless` — a record with an empty or absent Kafka key that your patterns would
  otherwise accept (for example under `.*`). Under narrower patterns, keyless records are counted
  in `redpanda_key_filtered_records_total` instead. A non-zero value means a producer is writing
  keyless records to the topic. A keyless record whose `kafka_key` header matches your patterns
  is delivered and is not counted here.
- `filtered_records` — a record whose Kafka key matched your patterns, but whose `kafka_key`
  metadata did not. This happens when a producer sets a Kafka header named `kafka_key`, which
  overrides the record key in the metadata. Remove that header from the producer.

The counters appear under these bare names, carrying the `path` and `label` labels that identify
the emitting component, in whatever metrics exporter you configure. Delivered records increment
none of them.

There is no `input_received` equivalent for a filtered record, because the engine never builds a
message for one — so while a flow works through a backlog that matches none of your patterns,
`redpanda_key_filtered_records_total` is the only number that moves.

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

- **"No messages appear"** – your regex under `umh_topic:` or `umh_topics:` filtered everything out.
  Start with `.*` (or `[".*"]` for umh_topics), verify flow, then tighten the pattern.

- **"consumer group lag grows forever"** – your pipeline never ACKs.
  Check downstream processors / outputs for errors; the input only commits on ACK.

</details>