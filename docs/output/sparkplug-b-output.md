# Sparkplug B (Output)

## Overview

The **Sparkplug B Output plugin** allows the United Manufacturing Hub (UMH) to publish industrial IoT data to MQTT brokers using the Sparkplug B specification. It acts as an **Edge Node** in the Sparkplug B ecosystem, converting UMH-Core messages into standardized MQTT-based Sparkplug B protocol with protobuf encoding and alias management.

Sparkplug B is an open standard for MQTT-based industrial IoT communication that minimizes bandwidth usage through metric aliases and efficient protobuf encoding. 

### Why Edge Node Only?

This output plugin **always operates as an Edge Node** because:

1. **Role Clarity**: In Sparkplug B architecture, data sources (PLCs, sensors, gateways) are Edge Nodes, while data consumers (SCADA, historians) are Hosts
2. **UMH Philosophy**: UMH acts as a data source when publishing to external systems, naturally fitting the Edge Node role
3. **No Conflicts**: Edge Nodes don't publish STATE messages, avoiding conflicts with existing Primary Hosts in your infrastructure
4. **Responds to Hosts**: Edge Nodes listen for rebirth commands from Host applications, enabling proper Sparkplug B session management

The complementary [Sparkplug B Input plugin](../input/sparkplug-b-input.md) handles the Host role for consuming Sparkplug B data.

**UMH-Core Format Requirement**: For metrics that are not in the `metrics` configuration, this output plugin only accepts data in the UMH-Core format (`{"value": X, "timestamp_ms": Y}`). Configured metrics read their value from any top-level field through `value_from`. When using the `uns` input plugin, data is already in the correct format. For other input sources, use the `tag_processor` to convert data to UMH-Core format before this output plugin.

**For Sparkplug B Architecture Overview**: See the [Sparkplug B Input plugin documentation](../input/sparkplug-b-input.md) for a comprehensive explanation of:
- UMH's Modified Parris Method and how it differs from industry standards
- Integration with the UMH Unified Namespace architecture
- Host vs Edge Node roles and their relationship

This output plugin implements the **Edge Node** role that complements the **Host** role of the input plugin.

## Quick Start

```yaml
input:
  uns: {}

output:
  sparkplug_b:
    mqtt:
      urls: ["tcp://localhost:1883"]
    identity:
      group_id: "FactoryA"
      edge_node_id: "EdgeNode1"
      # device_id is optional - if not specified, generated from location_path metadata
```

This configuration reads UMH-Core data and publishes it as Sparkplug B messages. The output plugin always acts as an Edge Node in the Sparkplug B ecosystem.

### UMH-Core to Sparkplug B Mapping

Here's how a UMH-Core message maps to Sparkplug B:

**Configuration:**
```yaml
identity:
  group_id: "FactoryA"
  edge_node_id: "EdgeNode1"
```

**Input UMH-Core Message:**

**Payload:**
```json
{
  "value": 23.5,
  "timestamp_ms": 1672531200000
}
```

**Metadata:**
```json
{
  "location_path": "enterprise.factory.line1.station1",
  "virtual_path": "sensors.ambient", 
  "tag_name": "temperature",
  "data_contract": "_sparkplug"
}
```

**↓ Results in Sparkplug B Message:**
- **Topic**: `spBv1.0/FactoryA/DDATA/EdgeNode1/enterprise:factory:line1:station1`
- **Metric Name**: `sensors:ambient:temperature` (virtual_path + tag_name joined with colons)
- **Payload**: Protobuf with metric alias, value 23.5, timestamp

**Key Transformations:**
1. **Location Path**: `enterprise.factory.line1.station1` → Device ID `enterprise:factory:line1:station1` (dots → colons)
2. **Virtual Path + Tag Name**: `sensors.ambient` + `temperature` → Metric Name `sensors:ambient:temperature` (joined with colons)
   - Note: The input plugin can parse metrics with colons, slashes, or dots as separators
3. **UMH-Core Format**: `{"value": 23.5, "timestamp_ms": 1672531200000}` → Sparkplug protobuf metric
4. **Topic Structure**: Uses configured `group_id` and `edge_node_id` from output plugin configuration


## Configuration Reference

### MQTT Section
| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `mqtt.urls` | `[]string` | `["tcp://localhost:1883"]` | List of MQTT broker URLs |
| `mqtt.client_id` | `string` | `"benthos-sparkplug-output"` | MQTT client identifier |
| `mqtt.credentials.username` | `string` | `""` | MQTT username |
| `mqtt.credentials.password` | `string` | `""` | MQTT password |
| `mqtt.qos` | `int` | `1` | MQTT QoS level |
| `mqtt.keep_alive` | `duration` | `"60s"` | MQTT keep alive interval |
| `mqtt.connect_timeout` | `duration` | `"30s"` | Connection timeout |
| `mqtt.clean_session` | `bool` | `true` | MQTT clean session flag |

### Identity Section
| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `identity.group_id` | `string` | **required** | Sparkplug B Group ID |
| `identity.edge_node_id` | `string` | **required** | Edge Node ID. An empty value is a configuration error |
| `identity.device_id` | `string` | `""` | Fixed device ID for every message. When empty, a message with `location_path` metadata goes to the device named after its location path. A message without it is published as node-level data (NDATA) only if it carries configured metrics; otherwise it publishes nothing |

### Advanced Configuration (Optional)

For advanced users who want to define static metric aliases:

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `metrics` | `[]object` | optional | List of static metric definitions (for advanced alias management) |

### Metric Definition

Each metric in the `metrics` array supports:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| **name** | `string` | **yes** | Human-readable metric name |
| **alias** | `uint64` | **yes** | Numeric alias. The output checks neither its range nor its uniqueness. Choose a unique value above 1: the output uses 0 for `bdSeq` and 1 for `Node Control/Rebirth` |
| **type** | `string` | no, default `double` | Sparkplug B data type |
| **value_from** | `string` | no, default `value` | JSON field name containing the value |

### Behavior Section
| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `behavior.auto_extract_tag_name` | `bool` | `true` | Whether to automatically extract tag_name from message metadata |
| `behavior.retain_last_values` | `bool` | `true` | Whether every NBIRTH and DBIRTH carries the last value of each configured metric. When `false`, configured metrics in a birth carry the null flag. Other metrics are not affected |



## Edge Node Behavior

### Automatic Session Management

As a Sparkplug B Edge Node, this plugin handles the complete session lifecycle:

1. **Connection**: Publishes NBIRTH with all configured metrics and bdSeq. With `identity.device_id` set, it publishes a DBIRTH instead
2. **Device Discovery**: Publishes DBIRTH when new devices (location_paths) appear
3. **Data Flow**: Publishes DDATA with efficient alias-based encoding
4. **Disconnection**: On a clean shutdown, the output publishes the NDEATH itself. When the connection is lost, the broker publishes the NDEATH that the output registered as its MQTT Will. With `identity.device_id` set, both are a DDEATH instead
5. **Reconnection**: After a reconnect, the output publishes a new NBIRTH but no new DBIRTH for devices it has seen before (see [Sparkplug B compatibility](#sparkplug-b-compatibility))

### Rebirth Command Handling

The Edge Node listens for rebirth requests from Host applications on the NCMD topic:

```
spBv1.0/<group_id>/NCMD/<edge_node_id>
```

**When a rebirth is requested:**
1. bdSeq increments by +1. The NDEATH registered as the MQTT Will keeps the old value
2. Republishes NBIRTH with all node-level metrics
3. Republishes DBIRTH for all known devices

DDATA publishing continues while the output answers the request, so a host can receive DDATA between its request and the new DBIRTH.

**Why This Matters:**
- Hosts can request fresh BIRTH certificates after restart
- Ensures alias mappings stay synchronized
- Maintains Sparkplug B session integrity

## Data Format Requirements

This output plugin requires input data to be in **UMH-Core format**:

```json
{
  "value": 25.4,
  "timestamp_ms": 1672531200000
}
```

**Compatible Input Sources:**
- ✅ `uns` input plugin (already in UMH-Core format)
- ✅ Any input + `tag_processor` (converts to UMH-Core format)

**Message Metadata:**

A message for a metric that is not in the `metrics` configuration needs `location_path`, `tag_name` and `behavior.auto_extract_tag_name: true`; without them it publishes nothing. A message that carries configured metrics needs neither.

- `location_path`: Hierarchical location (e.g., "enterprise.factory.line1.station1")
- `tag_name`: Metric name (e.g., "temperature", "pressure")
- `data_contract`: Optional data contract identifier (e.g., "_sparkplug"). When it is missing or empty, the output uses `_historian`. For a metric that is not configured, use a value with a leading `_`: when no part of the resulting UMH topic starts with `_`, the output publishes nothing for the message
- `virtual_path`: Optional sub-path within device (e.g., "sensors.ambient")

## Stateless Architecture Limitations

### bdSeq (Birth-Death Sequence) Behavior

The Sparkplug B output plugin sets **bdSeq** (Birth-Death Sequence) as follows:

**Within Component Lifetime**:
- bdSeq starts at 0 for the first MQTT session
- bdSeq stays the same when the output reconnects
- bdSeq increments by +1 for each rebirth request
- Example: Start: bdSeq=0 → reconnect: bdSeq=0 → rebirth request: bdSeq=1

**Across Component Restarts** (⚠️ Stateless Limitation):
- bdSeq resets to 0 when the Benthos component is restarted
- This is a fundamental limitation of Benthos's stateless architecture
- No persistence mechanism is available (no database/disk storage)

### What This Means for Users

**Expected Behavior:**
```
Component Start 1: bdSeq=0 → reconnect → bdSeq=0 → rebirth request → bdSeq=1
Component Restart: bdSeq=0 (resets)
Component Start 2: bdSeq=0 → reconnect → bdSeq=0 → rebirth request → bdSeq=1
```

**Impact:**
- **Acceptable** for most Sparkplug deployments where Edge Nodes naturally reset bdSeq on restart
- **Compatible** with brownfield deployments and development environments  
- **Limitation** for deployments requiring persistent bdSeq across component restarts

### Recommendation

This stateless behavior is acceptable for the majority of Sparkplug B use cases. Many industrial Edge Node implementations also reset bdSeq on restart. If your specific use case requires persistent bdSeq across component restarts, consider using a dedicated Sparkplug B implementation with persistent storage capabilities.

## Sparkplug B compatibility

The output follows parts of Sparkplug B 2.2 and parts of Sparkplug B 3.0. This section lists every behavior that differs from either version. The ID in each row appears in the name of the test that pins this behavior, in `sparkplug_plugin/specification_*_test.go` in the benthos-umh repository. "MUST", "MUST NOT", "SHOULD" and "SHOULD NOT" are the keywords of the Sparkplug text. "required" means text that requires something without a keyword, "definition" means a rule that follows from how Sparkplug defines a message, a field or a client, and "described" means a step of a 2.2 message flow.

### Deliberate differences

| ID | What the output does | What Sparkplug expects | Reason |
|----|----------------------|------------------------|--------|
| OUT-STATE-02 | Never reads the primary host's STATE, also with several brokers | Edge nodes subscribe to the primary host's STATE and move to a broker where it is online (2.2 required, 3.0 SHOULD) | The output does not depend on one primary host, so UMH can run next to another primary host such as Ignition |
| OUT-BIRTH-12 | Publishes NBIRTH and DBIRTH with the QoS from `mqtt.qos` and the retain flag set | Births use QoS 0 and are not retained (3.0 MUST) | Retained births give a host that connects later the current state |
| OUT-DATA-06 | Publishes NDATA and DDATA with the QoS from `mqtt.qos`, default 1 | Data messages use QoS 0 (3.0 MUST) | QoS 1 delivers each value at least once. `mqtt.qos` also sets the QoS of the NDEATH Will, which 3.0 fixes at 1 |
| OUT-DATA-05 | Publishes every pipeline message, also when the value did not change | Publish a metric only when its value changes (3.0 SHOULD) | The pipeline decides what is sent. The downsampler with deadband threshold 0 drops unchanged values |
| OUT-DATA-08 | Publishes each pipeline message as its own DATA message | Several values are combined into one DATA message (3.0 SHOULD) | One UMH message becomes one DATA message, so no value waits for others |
| OUT-SESS-05 | Starts bdSeq at 0 again after a process restart | bdSeq increases with every connect (2.2 SHOULD, 3.0 MUST) | The output keeps no state across restarts (see [Stateless Architecture Limitations](#stateless-architecture-limitations)) |
| OUT-ID-03 | Separates folders in metric names with `:`, for example `motor:diagnostics:temperature` | Folders are separated by `/` (2.2 and 3.0 SHOULD) | UMH's Modified Parris Method (see the [input docs](../input/sparkplug-b-input.md#umhs-modified-parris-method)) |

### Known limitations

| ID | What the output does | What Sparkplug expects | What you notice |
|----|----------------------|------------------------|-----------------|
| OUT-BIRTH-10 | After a reconnect, publishes the NBIRTH and then DDATA for devices it has seen before, without a new DBIRTH | After every NBIRTH, each device publishes a DBIRTH before its data (2.2 required, 3.0 MUST) | Hosts cannot decode the DDATA, because its aliases were defined in the previous connection. They drop the data or send rebirth requests |
| OUT-ALIAS-01 | Without configured metrics, gives the first metric alias 1, the alias of `Node Control/Rebirth` | Each alias is unique within one edge node (2.2 and 3.0 MUST) | Hosts map alias 1 to two metrics |
| OUT-ALIAS-02 | Gives the same alias to metrics with the same name on two devices | Each alias is unique within one edge node (2.2 and 3.0 MUST) | Hosts that key aliases per edge node assign one device's values to the other |
| OUT-VAL-02 | Publishes a value it cannot encode with neither a value nor the null flag, in births and in data messages. This covers every value of a UInt8 to UInt64 metric, negative values of Int8 to Int64 metrics, a text for a numeric metric, and a decimal for a metric first seen as an integer. A String metric without any value appears in a birth as the text `<nil>` | Every metric carries a value or the null flag (2.2 and 3.0 MUST) | Hosts show the metric without a value, and the value is lost |
| OUT-SESS-11 | Uses the client ID `benthos-sparkplug-output` when `mqtt.client_id` is not set | Every MQTT client has a unique client ID (2.2 required, 3.0 MUST) | Two outputs with the default on one broker disconnect each other again and again. Set `mqtt.client_id` |
| OUT-SESS-07 | Increases bdSeq in the NBIRTH after a rebirth request, while the registered NDEATH Will keeps the old value | The NBIRTH and the NDEATH of one connection carry the same bdSeq (2.2 SHOULD, 3.0 MUST) | When the connection is lost later, hosts that compare bdSeq treat the NDEATH as one from an earlier session and keep the node online |
| OUT-SESS-06 | Keeps the same bdSeq after a reconnect | bdSeq increases with every MQTT connect (2.2 SHOULD, 3.0 MUST) | Hosts cannot tell an NDEATH of the old connection from one of the new |
| OUT-BIRTH-03 | Continues the seq counter in the NBIRTH that answers a rebirth request | Every NBIRTH has seq 0 (2.2 and 3.0 MUST) | Hosts that check the NBIRTH seq see a wrong value |
| OUT-CMD-02 | Subscribes to its NCMD topic after it published the NBIRTH | Subscribe to commands before the NBIRTH (3.0 MUST) | A rebirth request sent right after the NBIRTH can be lost |
| OUT-DEATH-04 | Never publishes a DDEATH unless `identity.device_id` is set | The edge node publishes a DDEATH when a device stops (2.2 required, 3.0 MUST) | A device whose data stopped keeps its last values as current in every host. The NDEATH still marks the whole node offline when the output stops |
| OUT-BIRTH-02 | With `identity.device_id` set, publishes a DBIRTH and never an NBIRTH | The NBIRTH comes first (2.2 and 3.0 MUST) | The device belongs to a node that hosts never saw born |
| OUT-SESS-03 | With `identity.device_id` set, registers a DDEATH as the MQTT Will | The Will is the NDEATH (2.2 definition, 3.0 MUST) | When the connection drops, hosts do not see the node go offline |
| OUT-DEATH-06 | With `identity.device_id` set, publishes a DDEATH and no NDEATH on a clean shutdown | An NDEATH is published before the disconnect (3.0 MUST) | Hosts do not see the node go offline |
| OUT-BIRTH-13 | With configured metrics and `behavior.retain_last_values: true`, puts into a birth the last value it tried to publish under that metric name, from any device, also when that publish failed | A birth carries the current value of each metric (2.2 and 3.0 MUST) | A DBIRTH can show another device's value |
| OUT-ALIAS-03 | Does not check configured aliases for duplicates, and repeats configured metrics in the NBIRTH and every DBIRTH | Each alias is unique within one edge node (2.2 and 3.0 MUST) | Duplicate aliases reach every host. Give each configured metric a unique alias |
| OUT-ID-02 | Accepts `+`, `/` and `#` in group, edge node and device IDs, also in a device ID derived from `location_path` | IDs do not contain these characters (2.2 definition, 3.0 MUST NOT) | Topics turn into wildcards or gain extra levels |
| OUT-SESS-01 | With several broker URLs, starts a second MQTT client with the same client ID after a connect timeout, while the first keeps connecting | Every MQTT client has a unique client ID (2.2 required, 3.0 MUST) | The two clients disconnect each other |
| OUT-BIRTH-01 | After a reconnect, can publish a message that was being written when the connection dropped before the NBIRTH | The NBIRTH is the first message of a connection (2.2 and 3.0 MUST) | Hosts receive data before the birth that defines it. Only in a race after a reconnect |
| OUT-BIRTH-09 | When a DBIRTH publish fails, the retry of the same message publishes DDATA with an alias no DBIRTH defined | A DBIRTH lists every metric the device will publish (2.2 and 3.0 MUST) | Hosts cannot decode the new alias. Only after a failed publish |
| OUT-CMD-04 | After a failed DATA publish, leaves out of the rebirth DBIRTH the device's metrics that have no last value | A DBIRTH lists every metric the device will publish (2.2 and 3.0 MUST) | Later DDATA carries an alias the rebirth did not define. Only after a failed publish |
| OUT-DATA-01 | Uses up a seq number for a message whose publish fails | seq is one more than in the previous message sent (2.2 and 3.0 MUST) | Hosts see a gap and may send a rebirth request. Only after a failed publish |
| OUT-DEATH-03 | Puts seq 0 into the NDEATH | 2.2: every message carries a seq (MUST). 3.0: the NDEATH has no seq (MUST NOT) | Strict 3.0 hosts flag it |
| OUT-BIRTH-11 | Publishes the DBIRTH of a device that appears mid-session after DDATA of other devices | All DBIRTHs come before any data message (3.0 MUST, literal reading) | Only strict 3.0 hosts notice. UMH devices come from location paths that appear at runtime |
| OUT-ID-06 | Allows a metric name that is also the folder of another, for example `motor` and `motor:temperature` | A folder stays a folder (2.2 and 3.0 SHOULD) | Hosts that build a folder tree cannot show both |
| OUT-ID-04 | Allows names that differ only in upper and lower case | Names do not differ only in case (3.0 SHOULD NOT) | Hosts that ignore case merge the two |
| OUT-DATA-03 | Includes the datatype of each metric in data messages | Data messages leave the datatype out (3.0 SHOULD NOT) | Nothing in practice |

### Sparkplug 3.0 rules not implemented

| ID | What the output does | What Sparkplug 3.0 expects | What you notice |
|----|----------------------|----------------------------|-----------------|
| OUT-CMD-05 | Continues publishing data while it answers a rebirth request | Data stops until the new births are out (MUST) | A host receives DDATA between its request and the DBIRTH |
| OUT-SESS-04 | Registers the NDEATH Will with the QoS from `mqtt.qos` and the retain flag set | QoS 1, not retained (MUST; 2.2 has no rule) | The broker keeps the NDEATH, and hosts that subscribe later receive it while the node runs |
| OUT-SESS-08 | Sends bdSeq as UInt64 | bdSeq is Int64 (MUST; 2.2 examples use UInt64) | Strict 3.0 hosts and the 3.0 test kit flag it |
| OUT-SESS-10 | Lets bdSeq grow past 255 | bdSeq runs from 0 to 255 and starts at 0 again (MUST) | After 256 rebirth requests in one process, strict 3.0 hosts flag it |
| OUT-SESS-09 | Accepts `mqtt.clean_session: false` | Clean session is always true (MUST) | The broker keeps old subscriptions and queued messages across reconnects |
| OUT-BIRTH-05 | Gives `Node Control/Rebirth` alias 1 | That metric has no alias (MUST NOT) | Strict 3.0 hosts and the 3.0 test kit flag it |
| OUT-BIRTH-06 | Sends bdSeq and `Node Control/Rebirth` in the NBIRTH without a timestamp | Every metric in a birth has a timestamp (MUST) | Strict 3.0 hosts and the 3.0 test kit flag it |
