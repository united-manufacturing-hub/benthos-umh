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
| **Consumer group** | `uns_plugin` — shared by every flow that leaves it unset. Always set one group per flow: inside UMH Core the UNS topic has one partition, so only one flow in a group receives anything (see section 4, Limits). |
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
| `broker_address` | Comma-separated bootstrap list. Default `localhost:9092`. |
| `consumer_group` | Consumer-group ID (offset tracking). Default `uns_plugin`. Do not share a group between two flows: inside UMH Core the UNS topic has one partition, so only one flow in the group receives anything (see section 4, Limits). |
| `topic` | **[DEPRECATED]** Use `umh_topic` instead. Still supported for backward compatibility. |

## 3 What the plugin does behind the scenes

1. **Poll** `umh.messages` continuously.

2. **Filter** records whose umh_topic matches the topic regex (fast path if you only need a subset).

3. **Convert** each record into a Benthos message:
  - Payload → Value (raw bytes).
  - Metadata →
    - `kafka_timestamp_ms` - Kafka record timestamp in milliseconds: the time the producer supplied under `CreateTime`, or the broker's append time under `LogAppendTime` (see section 4, Time)
    - `kafka_msg_key` - Original Kafka message key (same as umh_topic)
    - `kafka_topic` - Physical Kafka topic name (e.g., "umh.messages")
    - `umh_topic` - **UMH topic structure** from Kafka message key (e.g., "umh.v1.enterprise.plant1._historian.temperature")
    - Every Kafka header becomes `meta(...)` for processors downstream

4. **Acknowledgement.** This input does not redeliver a message your pipeline rejects
   while it keeps running. A rejection is your pipeline giving up on a batch — an output
   that returns an error once its own retries are used up, or a processor that fails the
   batch. A rejection commits nothing, but a batch your pipeline accepts commits every
   offset read so far: the rejected one's included, and the offsets of batches already
   read but not yet acknowledged. From then on every reading of the rejected batch your
   output did not write is lost, not only the rejected one. A restart recovers only
   readings that are not committed yet.

**Performance notes**
- A very complex regular expression can cost CPU (back-tracking). Stick to anchored, specific patterns such as
`umh\\.v1\\.acme\\.(berlin|munich)\\..*` rather than `.*temperature.*` if throughput matters.

## 4 Delivery guarantees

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

**State.** The plugin keeps no state of its own. The read position lives in the Kafka
consumer group and survives a restart, and a new `consumer_group` always starts at the oldest
available message. Whether `umh.messages` is compacted depends on the UMH Core instance's
`defaultTopicCleanupPolicy` setting. On a compacted topic, compaction removes older values in
the background, so the history holds the latest value per topic and possibly some older ones.
Do not treat it as a snapshot of the current state.

**Time.** `kafka_timestamp_ms` is the Kafka record timestamp, not when the measurement
was taken. UMH Core does not set `log.message.timestamp.type`, so the UNS topic uses
Kafka's default `CreateTime`: the timestamp the producer supplied when it sent the
record, which may be earlier than the moment Kafka stored it. Only a topic reconfigured
to `LogAppendTime` carries the broker's store time. Event time, if you need it, is
whatever your payload carries. The plugin does not read, set or reorder by event time.

**Errors.** A batch your pipeline rejects is not retried while the input keeps running, and
there is no dead-letter queue. Once a later batch commits past it, its readings are gone;
no metric counts the readings lost. The rejection itself is visible: a batch the output
failed to write adds one to the output's `output_error` counter, and a batch refused under
`error_handling.strict`, because a processor failed one of its messages, counts in
`output_rejected` instead, one per failed message. The log carries the error lines, the
input's `Error processing the batch: …` among them.

**Limits.** Inside UMH Core the UNS topic has exactly one partition, so two flows sharing a
`consumer_group` do not share the work: one receives everything and the other receives
nothing. The record key decides the filter and the `umh_topic` your pipeline
sees, and a Kafka header named `kafka_key` (some producers set one) is forwarded as
ordinary metadata and changes nothing. A keyless record, which a `.*` pattern accepts, is
delivered with an empty `umh_topic`. If your pipeline passes that metadata through
unchanged, the [`uns` output](../output/uns-output.md) refuses the whole batch and writes
none of it, so one such record can lose every reading of the batch it arrived in — for
good once an accepted batch has committed past it; until then, fixing the flow and
restarting replays the batch (see After a rejection). A pipeline whose processors set a
new `umh_topic` — the tag processor in the quick start does — is not affected. If the flow is down longer than the UNS topic's retention — on a new UMH
Core instance seven days, because `umh.messages` uses `cleanup.policy = delete` — the UNS
deletes the oldest readings the flow has not consumed yet, and no metric counts their
loss. On an instance kept from an older configuration whose `defaultTopicCleanupPolicy`
is `compact` (or unset), `umh.messages` is compacted instead: readings are not deleted
by age, only superseded values are removed, so the latest value per topic survives
however long the flow was down (see State above). An older instance that sets `delete`
explicitly keeps the seven-day deletion. The input suits a flow that must keep moving
when a message cannot be processed; it does not suit a flow that must not lose readings.
A restart replays uncommitted readings, so the output must tolerate duplicates.

## 5 Typical end-to-end flow

```mermaid
graph LR
  A[Redpanda umh.messages] -->|uns input| B[Tag Processor]
  B -->|curated<br>topic & payload| C[uns output]
  C --> D[Redpanda umh.messages]
```

Use this pattern when you need to tap into the Unified Namespace, enrich / transform the stream, and publish the result back (or to another cluster).

## 6 FAQs / Troubleshooting

- **"No messages appear"** – your regex under `umh_topic:` or `umh_topics:` filtered everything out,
  or another flow shares your `consumer_group`: inside UMH Core the UNS topic has one partition,
  so only one flow in a group receives anything; give each flow its own group (see section 4,
  Limits).
  Start with `.*` (or `[".*"]` for umh_topics), verify the flow works, then tighten the pattern.

- **"consumer group lag grows forever"** – your pipeline never ACKs.
  Check downstream processors / outputs for errors; the input only commits on ACK.
