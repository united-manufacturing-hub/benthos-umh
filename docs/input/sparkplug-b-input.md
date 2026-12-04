# Sparkplug B Input Plugin

## Overview

The **Sparkplug B Input plugin** allows the United Manufacturing Hub (UMH) to ingest data from MQTT brokers using the Sparkplug B specification. It subscribes to Sparkplug B MQTT topics (e.g., device birth/data/death messages) and converts the incoming Protobuf payloads into UMH-compatible messages. It maintains the stateful context required by Sparkplug B – tracking device birth certificates, metric alias mapping, and sequence numbers – so that incoming data is interpreted correctly.

This input plugin is designed to seamlessly integrate Sparkplug-enabled edge devices into the UMH **Unified Namespace**. It automatically decodes Sparkplug messages and enriches them with metadata (such as metric names, types, and timestamps) to fit the UMH-Core data model.

## Sparkplug B in UMH Architecture

### UMH's Modified Parris Method

UMH implements a **Modified Parris Method** that distributes hierarchy across both `device_id` and `metric_name` fields instead of cramming everything into `GroupID`. This approach provides significant advantages for multi-site deployments (e.g., a single UMH instance can ingest data from multiple sites):

**Key Innovation**:
- **Location Hierarchy** → `device_id`: `"enterprise.site.area.line"` → `"enterprise:site:area:line"`
- **Virtual Path Hierarchy** → `metric_name`: Supports multiple separators:
  - Colons: `"motor:diagnostics:temperature"` → virtual_path=`"motor.diagnostics"` + tag_name=`"temperature"`
  - Slashes: `"motor/diagnostics/temperature"` → virtual_path=`"motor.diagnostics"` + tag_name=`"temperature"`
  - Dots: `"motor.diagnostics.temperature"` → virtual_path=`"motor.diagnostics"` + tag_name=`"temperature"`

### Architecture Roles

**Sparkplug B Input Plugin** (this plugin):
- **Role**: Host (Secondary Host by default, Primary Host optional)
- **Function**: Consumes Sparkplug B messages from external systems
- **Output**: Converts to UMH-Core format for UNS integration

**Sparkplug B Output Plugin** ([see output documentation](../output/sparkplug-b-output.md)):
- **Role**: Edge Node
- **Function**: Publishes UMH-Core data as Sparkplug B messages
- **Input**: Receives UMH-Core format from UNS

### Integration with UMH Unified Namespace

The Sparkplug B plugins integrate seamlessly with the UMH UNS architecture:

**Data Ingestion Flow**:

External Sparkplug B Systems → Sparkplug B Input Plugin (Host) → [tag_processor](../processing/tag-processor.md) → [UNS Output](../output/uns-output.md) → UNS

**Data Publication Flow**:
UNS → [UNS Input](uns-input.md) → UMH-Core Format → [Sparkplug B Output Plugin](../output/sparkplug-b-output.md) (Edge Node) → External Systems

### Why Modified Parris Method Matters

Unlike the original Parris Method which creates separate state management per GroupID, UMH's approach enables unified state management across all organizational levels by preserving hierarchy in `device_id` and `metric_name` fields, allowing scalable multi-enterprise/multi-site data ingestion without state explosion.

## Quick Start

Most users should use this simple configuration to read Sparkplug B data:

```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "DeviceLevelTest"
    # role: "secondary_passive" is default - safest for brownfield deployments

pipeline:
  processors:
    - tag_processor:
        defaults: |
          // ============================================================
          // AUTOMATIC CONVERSION (works for 95% of cases)
          // ============================================================
          // SparkplugB fields are auto-converted to UMH format:
          // • Separators: colons/slashes → dots; the tag name is the part after the last separator
          // • Device identifiers → location_path: "Plant:Area" → "Plant.Area"
          // • Metric name → tag_name: "sensors/temp/value" → "value"
          // • Metric path → virtual_path: "sensors/temp/value" → "sensors.temp"

          msg.meta.location_path = msg.meta.umh_location_path;  // Auto-converted location
          msg.meta.data_contract = "_historian";                 // Time-series storage
          msg.meta.tag_name = msg.meta.umh_tag_name;            // Extracted tag name
          msg.payload = msg.payload.value;                      // SparkplugB metric value
          msg.meta.timestamp_ms = msg.meta.spb_timestamp;       // Native SparkplugB timestamp

          // Only set virtual_path if present (Benthos cannot store empty strings)
          if (msg.meta.umh_virtual_path) {
            msg.meta.virtual_path = msg.meta.umh_virtual_path;
          }

          return msg;

output:
  uns: {}
```

This configuration reads Sparkplug B messages from the configured group and converts them to UMH-Core format. The default `secondary_passive` role sends no commands to edge nodes. It still registers a retained `OFFLINE` STATE Will, so give each instance its own `identity.edge_node_id` and `mqtt.client_id` (see [Sparkplug B compatibility](#sparkplug-b-compatibility)). Every instance receives every message of its groups.

> `identity.group_id` is also the subscription filter. By default the plugin subscribes to `spBv1.0/<group_id>/#`, so the example above ingests only the `DeviceLevelTest` group. To listen to multiple groups, use `subscription.groups: ["GroupA", "GroupB"]`. To subscribe to every group on the broker, use the MQTT wildcard: `subscription.groups: ["+"]`. The subscribed topics are printed at startup (for example, `Operating as secondary_passive - subscribing to: [spBv1.0/DeviceLevelTest/#]`).

**To publish data as Sparkplug B**: After processing in the UNS, use the [Sparkplug B Output plugin](../output/sparkplug-b-output.md) to convert UMH-Core data back to Sparkplug B format for external systems.

### Sparkplug B to UMH-Core Mapping

Here's how a Sparkplug B message maps to UMH-Core using the Modified Parris Method:

**Input Sparkplug B Message:**
- **Topic**: `spBv1.0/FactoryA/DDATA/EdgeNode1/enterprise:factory:line1:station1`
- **Metric Name**: `sensors:ambient:temperature` (or `sensors/ambient/temperature` or `sensors.ambient.temperature`)
- **Payload**: Protobuf with metric alias, value 23.5, timestamp

**↓ Results in Structured JSON Message:**

**Payload:**
```json
{
  "name": "sensors:ambient:temperature",
  "alias": 42,
  "value": 23.5
}
```

**Metadata:**
```json
{
  "spb_group_id": "FactoryA",
  "spb_edge_node_id": "EdgeNode1",
  "spb_device_id": "enterprise:factory:line1:station1",
  "spb_metric_name": "sensors:ambient:temperature",
  "spb_message_type": "DDATA",
  "umh_location_path": "enterprise.factory.line1.station1",
  "umh_virtual_path": "sensors.ambient",
  "umh_tag_name": "temperature"
}
```

**Key Transformations:**
1. **Device ID to Location Path**: `enterprise:factory:line1:station1` → `location_path: "enterprise.factory.line1.station1"` (colons → dots)
2. **Metric Name Parsing**: Converts colons and slashes to dots, then splits at the last separator. The tag name is the part after it
   - `sensors:ambient:temperature` → `virtual_path: "sensors.ambient"` + `tag_name: "temperature"`
   - `sensors/ambient/temperature` → `virtual_path: "sensors.ambient"` + `tag_name: "temperature"`
   - `sensors.ambient.temperature` → `virtual_path: "sensors.ambient"` + `tag_name: "temperature"`
3. **Sparkplug Protobuf**: Metric value and alias → Structured JSON format `{"name": "...", "alias": X, "value": Y}`
4. **Topic Components**: Group/EdgeNode from MQTT topic used for `spb_group_id` and `spb_edge_node_id` metadata

**Reverse Transformation**: The [Sparkplug B Output plugin](../output/sparkplug-b-output.md) performs the inverse transformation to convert UMH-Core messages back to Sparkplug B format.

## Configuration Reference

### MQTT Section

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `mqtt.urls` | `[]string` | `["tcp://localhost:1883"]` | List of MQTT broker URLs |
| `mqtt.client_id` | `string` | `"benthos-sparkplug-input"` | MQTT client identifier |
| `mqtt.credentials.username` | `string` | `""` | MQTT username |
| `mqtt.credentials.password` | `string` | `""` | MQTT password |
| `mqtt.qos` | `int` | `1` | MQTT QoS level |
| `mqtt.keep_alive` | `duration` | `"60s"` | MQTT keep alive interval |
| `mqtt.connect_timeout` | `duration` | `"30s"` | Connection timeout |
| `mqtt.clean_session` | `bool` | `true` | MQTT clean session flag |

### Identity Section

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `identity.group_id` | `string` | **required** | Sparkplug B Group ID. Also acts as the default subscription filter (`spBv1.0/<group_id>/#`). Override via `subscription.groups`. |
| `identity.edge_node_id` | `string` | `""` | Required for the `primary` role, where it is used as the Sparkplug `host_id` in the STATE topic (`spBv1.0/STATE/<host_id>`). Optional for secondary roles, but every role registers a retained `OFFLINE` STATE Will on `spBv1.0/STATE/<edge_node_id>`. Give each input its own value, and never the `host_id` of another primary host |

### Role Section

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `role` | `string` | `"secondary_passive"` | Operating role for the Sparkplug B input plugin |

**Available Roles:**
- `"secondary_passive"` (default): Consumer that sends no rebirth commands
- `"secondary_active"`: Consumer that can request rebirths when needed
- `"primary"`: Primary Host that publishes STATE messages and can request rebirths

### Rebirth Configuration

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `request_birth_on_connect` | `bool` | `true` | Send REBIRTH when DATA arrives from a node this input has no record of. A death or command message of that node also creates the record, so DATA after it triggers no discovery REBIRTH although no BIRTH was seen. That record holds seq 0, so the next DATA with a seq other than 1 triggers a sequence-gap REBIRTH instead. Typical after a bridge restart. Ignored under `secondary_passive`. Controls only the discovery path; sequence-gap and unresolved-aliases recovery always run for `secondary_active` and `primary`. |
| `birth_request_throttle` | `duration` | `"1s"` | Minimum time between REBIRTH commands to the same node, shared across every rebirth reason. Collapses simultaneous discovery, sequence-gap, and unresolved-aliases signals into one broker command per window. Set to `0` to disable throttling. |

### Hierarchy Section

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `include_edge_node_in_location` | `bool` | `false` | Nest device-level data under its Sparkplug edge node. When `true`, device data maps to `location_path = <edge_node>.<device>`; node-level data (no device) is unaffected. |

**When to enable.** The default decode treats `device_id` as the full location path
(UMH's Modified Parris Method, where `enterprise:site:area` → `enterprise.site.area` and
the edge node is only a session identity). That is correct for UMH-published streams, but
a **native / brownfield** Sparkplug producer uses `Group / EdgeNode / Device` as genuine
nested levels — the `device_id` is just a device name. With the default, such device data
lands at the top of the hierarchy and identically-named devices on different edge nodes
collide. Set `include_edge_node_in_location: true` to put each device under the edge node
that owns it:

```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "FactoryA"
    include_edge_node_in_location: true
```

| Topic | `include_edge_node_in_location: false` (default) | `true` |
|-------|--------------------------------------------------|--------|
| `spBv1.0/g/DDATA/Line1/IO Controller` | `IO_Controller` | `Line1.IO_Controller` |
| `spBv1.0/g/DDATA/Line2/IO Controller` | `IO_Controller` (collides with Line1) | `Line2.IO_Controller` |
| `spBv1.0/g/NDATA/Line1` (node-level) | `Line1` | `Line1` (unchanged) |

Leave it `false` for Parris-encoded publishers, whose `device_id` already carries the full
location path — enabling it there would prepend the edge node and corrupt the path.

> **No-rebuild workaround:** on the default template you can achieve the same nesting in the
> bridge's `tag_processor` by setting `location_path` from `spb_edge_node_id_sanitized` and
> `virtual_path` from `spb_device_id_sanitized`.

### Extension Decoding

Sparkplug B lets publishers carry custom data in proto2 extensions of two messages:
`Payload.MetaData` (per-metric metadata) and `Payload.MetricValueExtension` (the metric
value). The standard decode keeps those bytes but cannot name them, because they are not in
the built-in schema. Supply the extension definitions and the plugin decodes them per metric.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `decode_extensions.extensions` | `string` | `""` | Inline proto2 schema declaring the extensions to decode. Empty (the default) disables decoding. |

Write only the `package` and `extend` blocks, plus any custom message types or well-known-type
imports (for example `google/protobuf/timestamp.proto`). The plugin compiles the snippet as
proto2 and adds the Sparkplug import, so do **not** write a `syntax` line or import the
Sparkplug schema yourself. The extendees must use these fully-qualified names:

- `org.eclipse.tahu.protobuf.Payload.MetaData`
- `org.eclipse.tahu.protobuf.Payload.MetricValueExtension`

```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "DeviceLevelTest"
    decode_extensions:
      extensions: |
        package example;
        extend org.eclipse.tahu.protobuf.Payload.MetaData {
          optional int64 extra_value = 9;
        }
```

For each metric that carries an extension, the plugin attaches:

- `spb_ext_<field>` — one metadata key per scalar extension (for example, `spb_ext_extra_value`), usable directly in a `tag_processor` with no protobuf handling.
- `spb_metric_decoded` — the full decoded metric as a JSON string, where extensions appear as `[package.field]` keys. Use it for message-typed extensions: `JSON.parse(msg.meta.spb_metric_decoded)`.

Metrics without an extension are emitted unchanged. The snippet compiles once at startup; an
unparseable snippet, a snippet with no extensions, or two scalar extensions whose names map to
the same `spb_ext_*` key fails the bridge at startup with the offending line. Extensions are a
proto2-only feature, so the snippet must be proto2; the device's own implementation language
is irrelevant, since the wire format is identical.

---

## Technical Details

### Operating Roles Explained

The Sparkplug B input plugin offers three operating roles that automatically configure all necessary settings. These roles provide clear choices for different deployment scenarios while eliminating the complexity of understanding Sparkplug B roles.

#### Role Overview

| Role | Name | Description | Safe for Brownfield |
|------|------|-------------|---------------------|
| `secondary_passive` | Secondary Host (Muted) | Consumer that sends no rebirth commands | ✅ Yes (Default) |
| `secondary_active` | Secondary Host (Unmuted) | Consumer that can request rebirths | ✅ Yes |
| `primary` | Primary Host | Host that publishes STATE messages | ⚠️ May conflict |

#### Role: `secondary_passive` (Default)

**What it does:**
- Operates as a read-only Secondary Host
- **Does NOT send rebirth commands** (fully passive)
- Publishes no STATE birth, but registers a retained `OFFLINE` STATE Will (see `identity.edge_node_id`)
- Can run as multiple instances when each has its own `mqtt.client_id` and `identity.edge_node_id`
- Consumes Sparkplug B messages from the configured group (set `subscription.groups: ["+"]` to consume every group)

**When to use:**
- ✅ **Default choice** - Sends no commands to edge nodes
- ✅ **Brownfield deployments** - Sends no commands to existing edge nodes
- ✅ **Multi-consumer environments** - Prevents rebirth storms
- ✅ **Uncertain scenarios** - When you're not sure about the infrastructure

**Configuration:**
```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "FactoryA"
    # role: "secondary_passive" is the default
```

**Technical behavior:** Pure consumer role with no command publishing capabilities.

#### Role: `secondary_active`

**What it does:**
- Operates as an active Secondary Host
- **Can send rebirth commands** when needed
- Publishes no STATE birth, but registers a retained `OFFLINE` STATE Will (see `identity.edge_node_id`)
- Can run multiple instances (though rebirth storms possible)
- Actively manages alias resolution through rebirth requests

**When to use:**
- ✅ **Single consumer deployments** - You're the only Sparkplug B consumer
- ✅ **Controlled environments** - You understand the rebirth implications
- ✅ **Active data management needed** - You need to request fresh BIRTH certificates

**Configuration:**
```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "FactoryA"
    role: "secondary_active"
```

**Technical behavior:** Secondary Host that publishes NCMD rebirth requests.

#### Role: `primary`

**What it does:**
- Operates as the Primary Host
- Publishes STATE messages for Edge Node coordination. Their format follows neither Sparkplug 2.2 nor 3.0, so edge nodes of either version may not read them (see [Sparkplug B compatibility](#sparkplug-b-compatibility)). Prefer the secondary roles
- Monitors sequence numbers and manages sessions
- Single instance only (multiple Primary Hosts conflict)

**When to use:**
- ✅ **Greenfield deployments** - UMH is your only Sparkplug B application
- ⚠️ Edge nodes that wait for a primary host may not read this host's STATE (see [Sparkplug B compatibility](#sparkplug-b-compatibility))

**Configuration:**
```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "FactoryA"
      edge_node_id: "UMH_Primary"  # Used as the Sparkplug host_id
    role: "primary"
```

> For the `primary` role, `identity.edge_node_id` is the Sparkplug `host_id`. With the config above, the plugin publishes STATE messages on `spBv1.0/STATE/UMH_Primary`. The startup logs make this explicit: `Primary Host: using identity.edge_node_id='UMH_Primary' as Sparkplug host_id for STATE topic spBv1.0/STATE/UMH_Primary`. The field is named `edge_node_id` for consistency with the secondary roles, but in `primary` mode it identifies the host.

**Technical behavior:** Primary Host that publishes STATE messages and NCMD rebirth requests.

#### Understanding Rebirth Storms

**What is a rebirth storm?**
A cascading effect that occurs when multiple Secondary Hosts simultaneously request rebirths from Edge Nodes, potentially overwhelming the MQTT infrastructure with redundant BIRTH messages.

**Scenario:**
1. Edge Node publishes DDATA with aliases
2. Multiple consumers don't have the alias mappings
3. All consumers simultaneously request rebirth
4. Edge Node publishes NBIRTH/DBIRTH for each request
5. Network and broker become saturated

**Prevention:**
- Use `secondary_passive` role (default) in multi-consumer environments
- Only use `secondary_active` when you're the sole consumer
- Coordinate rebirth requests if multiple active consumers are necessary

> **How throttling prevents rebirth storms.** This plugin rate-limits REBIRTH commands per node via `birth_request_throttle` (default `1s`). Without it, the alias-recovery path would loop until the next BIRTH arrives: every DATA in the round-trip window references the same uncached aliases and triggers another rebirth. Suppressed rebirths log at `info` when the throttle has been active longer than 100ms; same-dispatch co-fires (multiple reasons triggered by one DATA) log at `debug`. Throttling is an implementation choice, not Sparkplug B v3.0 behavior; the spec uses MAY for the Host's rebirth obligation and does not specify pacing. Set `birth_request_throttle: 0` to disable.

#### Choosing the Right Role

**Start with `secondary_passive` if:**
- You have any existing Sparkplug B infrastructure
- Multiple applications consume the same data
- You're unsure about the deployment environment
- You want an input that sends no commands to edge nodes

**Consider `secondary_active` if:**
- You're the only Sparkplug B consumer
- You need to actively request BIRTH certificates
- You understand and can manage rebirth timing
- Network bandwidth isn't a concern

**Use `primary` only if:**
- You're building a greenfield Sparkplug B system
- No other Primary Hosts exist in your infrastructure
- Every edge node on the broker has been tested with this host's STATE messages


### Advanced Configuration Options

For users who need to override the default subscription behavior, `subscription.groups` lets you listen to multiple groups or to every group on the broker:

```yaml
input:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "FactoryA"
      edge_node_id: "CustomHost"  # Optional for secondary role
    role: "secondary_passive"

    # Override the default subscription filter
    subscription:
      groups: ["FactoryA", "FactoryB"]   # Listen to several groups
      # groups: ["+"]                      # Or: subscribe to every group (MQTT wildcard)

    # Future options (planned):
    # include_data_contract_in_device_id: true  # Add data contract to device ID
```

When `subscription.groups` is omitted or empty, the plugin filters to `identity.group_id` (`spBv1.0/<group_id>/#`). Set this field only when you need to listen to groups other than your identity, or to opt back into the all-groups behavior with `["+"]`.

### STATE Topic Behavior

When using `primary` role, the plugin publishes STATE messages on this topic. Every role registers its `OFFLINE` Will on the same topic:

```
spBv1.0/STATE/<host_id>
```

- The `edge_node_id` is used as the `host_id`
- STATE topics do NOT include `group_id` (per specification)
- 2.2 edge nodes read `STATE/<host_id>` instead, and 3.0 edge nodes expect a JSON payload, so neither reads this host's state correctly (see [Sparkplug B compatibility](#sparkplug-b-compatibility))

### Deployment Considerations

#### Multiple Instance Support

**`secondary_passive` role (default)**:
✅ **Can run multiple instances** - No rebirth storms. Give each instance its own `mqtt.client_id` (the default is the same for every input, and the broker disconnects one when the other connects) and its own `identity.edge_node_id` (each instance registers a STATE Will on it)

**`secondary_active` role**:
✅ **Can run multiple instances** - But be aware of potential rebirth storms

**`primary` role**:
⚠️ **Single instance only** - Publishes STATE messages for its `host_id`

### Metadata Enrichment

The plugin attaches comprehensive Sparkplug-specific metadata fields to each output message. These are organized into **primary fields** (commonly used) and **secondary fields** (for advanced use cases):

#### Primary Metadata Fields

These are the main metadata fields that most users will need for processing Sparkplug messages:

* `spb_message_type`: The Sparkplug message type (e.g., "NBIRTH", "NDATA", "NDEATH", "DBIRTH", "DDATA", "DDEATH")
* `spb_group_id`: The Sparkplug Group ID of the source message
* `spb_edge_node_id`: The Edge Node ID (equipment or gateway name)
* `spb_device_id`: The Device ID. Node-level metrics with a supported value carry the Edge Node ID here. NDEATH events and node-level metrics without a supported value do not carry the field. With `include_edge_node_in_location: true`, a device metric whose UMH conversion fails carries `<edge_node>:<device>`
* `spb_device_key`: Combined device identifier in format "group_id/edge_node_id" or "group_id/edge_node_id/device_id"
* `spb_topic`: The original MQTT topic the message was received from
* `spb_metric_name`: The Sparkplug metric name (either from name field or alias_X format)

#### Secondary Metadata Fields (Advanced)

These fields provide additional Sparkplug context and are primarily for debugging or advanced processing:

* `spb_sequence`: The sequence number of the Sparkplug message
* `spb_bdseq`: The bdSeq the input stored for the node. When the NBIRTH is the first message the input sees from the node, the stored value is 0, whatever the NBIRTH carries. An NBIRTH with bdSeq 0 or without a timestamp does not change it
* `spb_timestamp`: The timestamp (in epoch ms) of the metric. The per-metric timestamp is used when present, falling back to the payload-level timestamp otherwise. This preserves each sample's own capture time — important for buffered or historical metrics that share one payload but were sampled at different moments.
* `spb_datatype`: The Sparkplug data type of the metric (e.g. "Int32", "Double", "Boolean")
* `spb_alias`: The alias number of the metric (for debugging alias resolution)
* `spb_is_historical`: "true" or "false", set when the metric carries the historical flag

#### Special Message Types

For NDEATH/DDEATH messages, the plugin sets:
* `event_type`: "device_offline"

#### UMH Conversion Metadata (Optional)

When UMH conversion is successful, additional metadata is added:

* `umh_conversion_status`: "success", "failed", "skipped_insufficient_data", "failed_no_value", or "failed_unsupported_type"
* `umh_location_path`: Converted UMH location path (dots format, sanitized)
* `umh_tag_name`: UMH tag name extracted from metric name (sanitized)
* `umh_data_contract`: UMH data contract. It is `_raw`, unless a location level after the first starts with `_`; then it is that level, for example `_dev`
* `umh_virtual_path`: UMH virtual path if present in metric name (sanitized)
* `umh_conversion_error`: Error message if conversion failed

**Automatic Sanitization**: The plugin handles Sparkplug metric names to ensure UMH compatibility through a clear architectural boundary at the format conversion layer:

1. **Input Processing**: Sparkplug messages are received with their original metric names intact (no preprocessing)
2. **Format Conversion**: The format converter parses and sanitizes during the conversion to UMH format:
   - Splits metric names at the last separator to extract virtual paths; colons and slashes count as dots
   - Example: `vpath:segment:metric` → virtual_path=`vpath.segment`, tag_name=`metric`
   - Trims leading/trailing separators before parsing
3. **Sanitization**: Applied only at the conversion boundary to preserve data integrity

Sanitization rules (applied during conversion):
- Hierarchy separators (`/`, `:`) are converted to dots (`.`) to preserve structure
- Invalid characters are replaced with underscores (`_`)
- Valid characters are: `a-z`, `A-Z`, `0-9`, `.`, `_`, `-`
- Multiple consecutive dots are collapsed into a single dot
- Leading and trailing dots are removed

Examples:
- `Refrigeration/Tower1/Pumps/chemHOA` → `Refrigeration.Tower1.Pumps.chemHOA`
- `Device@Name#123` → `Device_Name_123`
- `Area/Zone@1/Device#2` → `Area.Zone_1.Device_2`
- `Path//with///slashes` → `Path.with.slashes` (double dots prevented)
- `/hello123/test/` → virtual_path=`hello123`, tag_name=`test` (slashes trimmed, then split)
- `vpath:segment:metric` → virtual_path=`vpath.segment`, tag_name=`metric` (colons to dots)

The sanitized values are available in the UMH metadata fields:
- `umh_location_path`: The sanitized location path (from device ID)
- `umh_virtual_path`: The sanitized virtual path (from metric name)
- `umh_tag_name`: The sanitized tag name (from metric name)

This ensures that messages with non-compliant Sparkplug names are automatically converted to valid UMH topics while preserving the original values for reference.

**Usage Recommendation**: Use the **primary metadata fields** for most processing logic. The secondary fields are for debugging and advanced processing.

### Message Processing

The Sparkplug B input plugin **always splits metrics** into individual messages to ensure UMH-Core format compliance. Each Sparkplug metric becomes a separate Benthos message for downstream processing.

*Note: This behavior is required for UMH-Core format and cannot be disabled.*

#### Value Types

Numeric, Boolean, String, Text, UUID and DateTime values are written as they arrive. Bytes and File values are written as base64 strings. Array values (Int8Array to DateTimeArray) are written as base64 strings of their packed little-endian bytes, the encoding the Sparkplug 3.0 specification defines for arrays. DataSet, Template and extension values cannot be written to the UNS: the plugin emits the message with the value `null`, sets `umh_conversion_status` to `failed_unsupported_type`, counts each such metric in the `unsupported_value_drops` metric, and logs one warning per metric name.

## Stateless Architecture Considerations

### Understanding bdSeq (Birth-Death Sequence) in Sparkplug B

The Sparkplug B input plugin processes **bdSeq** values from incoming Edge Node messages. Understanding bdSeq behavior is important for monitoring Edge Node session lifecycle:

**Specification-Compliant Edge Nodes:**
- bdSeq should increment by +1 for each new MQTT session
- Example: Session 1: bdSeq=0 → Session 2: bdSeq=1 → Session 3: bdSeq=2

**Stateless Edge Nodes (like Benthos Sparkplug B Output):**
- bdSeq may reset to 0 on Edge Node component restart
- This is common in container-based or stateless Edge Node implementations

### Impact on Input Processing

**What to Expect:**
- Edge Nodes may send bdSeq=0 after restarts (not necessarily the first session)
- bdSeq jumps or resets indicate Edge Node restarts or different implementations
- This is normal behavior for stateless architectures

**Recommendation:**
The input emits a `device_offline` event for every NDEATH, also for a late NDEATH of an earlier session. A pipeline that tracks node state from these events can mark a running node offline (see [Sparkplug B compatibility](#sparkplug-b-compatibility)).


## Sparkplug B compatibility

The input follows parts of Sparkplug B 2.2 and parts of Sparkplug B 3.0. This section lists every behavior that differs from either version. The ID in each row appears in the name of the test that pins this behavior, in `sparkplug_plugin/specification_*_test.go` in the benthos-umh repository. "MUST", "MUST NOT", "SHOULD" and "SHOULD NOT" are the keywords of the Sparkplug text. "required" means text that requires something without a keyword, "definition" means a rule that follows from how Sparkplug defines a message, a field or a client, and "described" means a step of a 2.2 message flow.

The `primary` role is the least compatible: its STATE topic follows 3.0 and its payload follows 2.2, so edge nodes of neither version read it correctly. Use one of the secondary roles unless every edge node on the broker has been tested with it.

### Deliberate differences

| ID | What the input does | What Sparkplug expects | Reason |
|----|---------------------|------------------------|--------|
| IN-CMD-04 | The role `secondary_active` sends rebirth requests | Only the primary host commands edge nodes (3.0 SHOULD; other 3.0 sections allow any host) | UMH can request rebirths next to another primary host such as Ignition |
| IN-DEATH-04 | After an NDEATH or DDEATH, emits a `device_offline` event but marks no metric stale | The host marks the metrics stale (2.2 SHOULD, 3.0 MUST) | The UNS payload holds only `value` and `timestamp_ms`, so it has no field for a stale mark. The event carries the offline state |
| IN-DATA-05 | Emits historical values like current values, with the metadata `spb_is_historical` | A historical value is not treated as current (2.2 and 3.0 SHOULD NOT) | The flag reaches the pipeline, which decides |

### Known limitations

| ID | What the input does | What Sparkplug expects | What you notice |
|----|---------------------|------------------------|-----------------|
| IN-SESS-06 | Uses the client ID `benthos-sparkplug-input` when `mqtt.client_id` is not set | Every MQTT client has a unique client ID (2.2 required, 3.0 MUST) | Two inputs with the default on one broker disconnect each other again and again. Set `mqtt.client_id` |
| IN-DEATH-03 | Emits a `device_offline` event also for a late NDEATH of an earlier session and for a duplicate NDEATH | The host matches an NDEATH to its NBIRTH by bdSeq and ignores the others (3.0 MUST) | A running node shows as offline. The log says "Ignoring stale NDEATH", but the event is emitted |
| IN-STATE-04 | In every role, also the default `secondary_passive`, registers a retained `OFFLINE` Will on `spBv1.0/STATE/<identity.edge_node_id>` | 2.2: only the primary host publishes STATE (definition). 3.0: every host publishes its own STATE (MUST) | If a secondary input uses the ID of a primary host, its lost connection marks that primary host offline for every edge node |
| IN-STATE-01 | In the role `primary`, publishes STATE on `spBv1.0/STATE/<host_id>` | 2.2: `STATE/<host_id>` (definition). 3.0: `spBv1.0/STATE/<host_id>` (MUST) | 2.2 edge nodes never see the host. 3.0 edge nodes see the topic but cannot read the payload |
| IN-STATE-06 | In the role `primary`, publishes the text `ONLINE` | 2.2: the text `ONLINE`. 3.0: JSON with `online` and `timestamp` (MUST) | 3.0 edge nodes read the host as offline |
| IN-STATE-02 | Registers the text `OFFLINE` as the STATE Will | 2.2: the text `OFFLINE`. 3.0: JSON with `online: false` (MUST) | 3.0 edge nodes cannot read it |
| IN-STATE-07 | In the role `primary`, publishes `ONLINE` without the retain flag | `ONLINE` is retained (2.2 definition, 3.0 MUST) | An edge node that connects later finds no `ONLINE`. After an unclean stop it finds the retained `OFFLINE` and treats the running host as offline |
| IN-STATE-09 | In the role `primary`, publishes `OFFLINE` as text and not retained on a clean shutdown | JSON, QoS 1, retained (3.0 MUST; 2.2 has no rule) | 3.0 edge nodes cannot read it |
| IN-STATE-12 | In the role `primary`, publishes no `ONLINE` on a connection where a subscription reported an error | The primary host publishes `ONLINE` on every connect, as its first message (2.2 and 3.0 MUST) | Edge nodes that wait for the primary host see it offline while it runs |
| IN-STATE-05 | In the role `primary`, can publish a rebirth request before `ONLINE` after a connect | `ONLINE` is the first message (2.2 and 3.0 MUST) | Edge nodes get a command from a host that still looks offline |
| IN-STATE-03 | Registers the STATE Will with the QoS from `mqtt.qos` | The STATE Will uses QoS 1 (2.2 definition, 3.0 MUST) | Only with `mqtt.qos` 0 or 2 |
| IN-STATE-11 | Checks `identity.edge_node_id` only for being non-empty, and only in the role `primary` | The host ID contains no MQTT special characters (2.2 definition) | With `+` or `#`, the broker rejects the connection in every role |
| IN-SEQ-03 | Does not count a DDEATH in its seq tracking, so the next message after it looks like a gap | The host checks the seq order of birth and data messages (3.0 required), and a DDEATH carries the next seq (3.0 MUST) | The roles `secondary_active` and `primary` send a needless rebirth request after every DDEATH |
| IN-SESS-03 | When one subscription fails, for example for the group `#`, leaves the groups listed after it unsubscribed until the next connect | The host subscribes to the namespace right after connecting (3.0 MUST) | The data of those groups is missing. Only after a failed subscription |
| IN-SESS-01 | With several broker URLs, starts a second MQTT client with the same client ID after a connect timeout | Every MQTT client has a unique client ID (2.2 required, 3.0 MUST) | The two clients disconnect each other |
| IN-DEATH-05 | Uses the time it processed a DDEATH as the event time | 2.2: the receive time (SHOULD). 3.0: the timestamp in the DDEATH payload (MUST) | Historians store the processing time instead of the device's offline time |
| IN-DATA-02 | Never stores or resolves alias 0 | Any number is a valid alias (2.2 and 3.0 definition) | Metrics with alias 0 arrive as `alias_0` without their name. Only edge nodes that use alias 0 are affected |
| IN-DATA-06 | Drops the `is_transient` flag of a metric | Transient metrics are not stored in a historian (2.2 and 3.0 SHOULD NOT) | Historians store values the edge node marked as transient |
| IN-CMD-02 | Includes the datatype of the rebirth metric in the request | Commands leave the datatype out (3.0 SHOULD NOT) | Nothing in practice |

### Sparkplug 3.0 rules not implemented

| ID | What the input does | What Sparkplug 3.0 expects | What you notice |
|----|---------------------|----------------------------|-----------------|
| IN-SESS-04 | Emits nothing when it loses the connection to the broker | The host marks all metrics stale (MUST; 2.2 describes it) | Consumers keep treating the last values as current |
| IN-DEATH-02 | Emits one event for an NDEATH, none for the node's devices | The host marks every device of the node offline (MUST) | Consumers that track devices keep them online |
| IN-STATE-08 | Does not subscribe to its own STATE topic in any role | The host subscribes to its own STATE and publishes `ONLINE` again if another client overwrote it (MUST) | After such an overwrite, edge nodes see the host offline |
| IN-SEQ-02 | In the active roles, sends a rebirth request at once on a seq gap | The host waits for a reorder timeout first (SHOULD) | With clustered brokers, which can deliver out of order, the input sends needless rebirth requests |
| IN-SEQ-01 | Does not check the seq of NBIRTH and DBIRTH | The host checks the seq of births too (required) | A lost message right before a birth goes unnoticed |
| IN-CMD-03 | Sends rebirth requests with the QoS from `mqtt.qos`, default 1 | Commands use QoS 0 (MUST) | Strict 3.0 edge nodes and the 3.0 test kit flag it |
| IN-SESS-02 | Accepts `mqtt.clean_session: false` | Clean session is always true (MUST) | The broker keeps old subscriptions and queued messages across reconnects |
