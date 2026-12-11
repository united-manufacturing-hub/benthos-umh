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
    - `kafka_timestamp_ms` - Kafka record timestamp in milliseconds (when the record was written to Kafka; see section 4, Time)
    - `kafka_msg_key` - Original Kafka message key (same as umh_topic)
    - `kafka_topic` - Physical Kafka topic name (e.g., "umh.messages")
    - `umh_topic` - **UMH topic structure** from Kafka message key (e.g., "umh.v1.enterprise.plant1._historian.temperature")
    - Every Kafka header becomes `meta(...)` for processors downstream

4. **Acknowledgement.** By default this input does not redeliver a message your pipeline
   rejects while it keeps running. A rejection commits nothing, but the next batch your
   pipeline accepts commits every offset read so far, the rejected one included. From then
   on the whole rejected batch is lost, not only the rejected reading. A restart recovers
   only readings that are not committed yet.

**Performance notes**
- A very complex regular expression can cost CPU (back-tracking). Stick to anchored, specific patterns such as
`umh\\.v1\\.acme\\.(berlin|munich)\\..*` rather than `.*temperature.*` if throughput matters.

## 4 Delivery guarantees

**Delivery and acknowledgement.** Neither at-least- nor at-most-once: the input can both
lose readings and repeat them. The input commits offsets itself when your pipeline
acknowledges a batch. A rejected batch commits nothing, but the next batch your
pipeline accepts commits every offset read so far, the rejected one included, so the rejected
batch's readings are never redelivered after that. They are lost (ENG-8191).

**After a rejection.** A restart recovers only the readings that are not committed yet. Until
a later batch is accepted, nothing commits, and a restart replays everything fetched since the
last commit, the rejected batch included. Once a later batch has been accepted, a restart
cannot bring the rejected batch's readings back.

**Duplicates.** None while the input keeps running, because it never redelivers. A restart
before the next accepted batch is the exception: everything fetched since the last commit
(a rejected batch, and any batch read but not yet acknowledged) is delivered again, as
section 3, item 4 describes. For time-series data the topic and the timestamp make the repeat
harmless, but anything that counts or appends is not safe unless it deduplicates. The input
exposes no `kafka_offset`, so a deduplicator cannot recognise a repeat by its Kafka offset;
it has to use what the message itself carries.

**Order.** Messages for a given UMH topic (the Kafka key) arrive in the order they were
written; inside UMH Core the UNS topic has a single partition, so the order holds for all
messages.

**State.** The plugin keeps no state of its own. The read position lives in the Kafka
consumer group and survives a restart, and a new `consumer_group` always starts at the oldest
available message. Whether `umh.messages` is compacted depends on the UMH Core instance's
`defaultTopicCleanupPolicy` setting. On a compacted topic, compaction removes older values in
the background, so the history holds the latest value per topic and possibly some older ones.
Do not treat it as a snapshot of the current state.

**Time.** `kafka_timestamp_ms` is the Kafka record timestamp, not when the measurement was
taken. Under the topic's default `CreateTime` the producer sets it when it sends the record;
under `LogAppendTime` it is when the broker stored the record. Event time, if you need it, is
whatever your payload carries. The plugin does not read, set or reorder by event time.

**Errors.** A batch your pipeline rejects is not retried while the input keeps running, and
there is no dead-letter queue. Once a later batch commits past it, its readings are gone and
no metric counts the loss; the only trace is an error line in the log (ENG-8191).

**Limits.** Inside UMH Core the UNS topic has exactly one partition, so two flows sharing a
`consumer_group` do not share the work: one receives everything and the other receives
nothing (ENG-8936). The record key decides the filter and the `umh_topic` your pipeline
sees, and a Kafka header named `kafka_key` (some producers set one) is forwarded as
ordinary metadata and changes nothing. A keyless record, which a `.*` pattern accepts, is
delivered with an empty `umh_topic` and rejected by the [`uns` output](../output/uns-output.md):
one such record loses the whole batch it arrived in. If the flow is down longer than the UNS topic's retention, the UNS deletes the
oldest readings the flow has not consumed yet, and no metric counts their loss. The input
suits a flow that must keep moving when a message cannot be processed; it does not suit a
flow that must not lose readings. A restart replays uncommitted readings, so the output must
tolerate duplicates.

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
