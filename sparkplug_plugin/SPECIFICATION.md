# Sparkplug B input and output: specification of the current behaviour

## 1. Purpose and how to read this document

This document describes what the benthos-umh `sparkplug_b` input and `sparkplug_b` output do today, and it compares each behaviour with Sparkplug B 2.2 and Sparkplug B 3.0. It is written for engineers who know benthos-umh and the UMH Unified Namespace (UNS) but not the internals of Sparkplug. It describes the code on `staging` at `969bb436`. It does not claim that either plugin complies with Sparkplug.

Every requirement in section 5 has an ID, a statement of one behaviour of the plugin, a status, the rule in 2.2 and in 3.0 unless the status is "Not covered by Sparkplug", and the code location. An ID is never reused or renumbered. A new requirement gets the next free number in its group. A requirement that turns out to be wrong is corrected in place. A requirement that must go keeps its ID with the text "Removed in review round <n>" and the reason. The numbered statements in the appendix section "Open readings and unverified statements" follow the same rules. Section 4 lists every requirement whose status is a difference, in one table per plugin. Some of these differences are deliberate. For those, the column "Deliberate" gives the reason. For the others, the column is empty.

Sparkplug 3.0 marks each testable rule with a `tck-id`, the identifier that the Eclipse Sparkplug test kit (TCK) uses for it. The TCK has separate tests for edge nodes and for host applications. "References" below says how to look up a `tck-id`.

The specification test suite checks each requirement against a Mosquitto broker. It runs with `make test-sparkplug-specification`, and its test files carry the build tag `specification`. The appendix section "Tests per requirement" names the test of each requirement.

A change to the behaviour of either plugin updates the matching requirement and its test in the same pull request. A fix for a difference changes the status of the requirement.

Aaron Berger maintains this specification.

### Status values

| Status | Meaning |
|---|---|
| Same as 2.2 and 3.0 | The plugin meets every rule that 2.2 and 3.0 have on this point. One of the two versions may have no rule on it. |
| Differs from 2.2 and 3.0 | The plugin breaks a rule that both versions have. |
| Differs from 2.2 only | The plugin breaks a 2.2 rule. 3.0 has no rule on this point, or the plugin meets it. |
| Differs from 3.0 only | The plugin breaks a 3.0 rule. 2.2 has no rule on this point, or the plugin meets it. |
| Not covered by Sparkplug | Neither version has a rule. The behaviour is listed because tests need it. |

A permission (MAY, or a lowercase "may" or "can" in text without a tck-id) counts as a rule. A plugin that does what a permission allows has the status "Same as 2.2 and 3.0".

A status can carry markers in parentheses:

- "(SHOULD)": the rule the plugin breaks is a "should" or "SHOULD" in every version that has it.
- "(SHOULD in 2.2)": the rule is a "should" in 2.2 and a MUST in 3.0.
- "(SHOULD in 3.0)": the rule is of the kind "required" in 2.2 and a "should" in 3.0.
- "(non-default setting)": the difference appears only when the user sets an optional setting, such as `metrics` or `identity.device_id`, or changes a setting from its default value, such as `role`, `mqtt.qos` or the single URL in `mqtt.urls`. A setting that has no default and that every configuration sets, such as `identity.group_id`, does not count: a difference that appears with some value of it carries no marker.
- "(timing)": the difference appears only when two parts of the code that run at the same time act in a certain order. The marker always comes with an appendix statement, which says whether a test observed the order.
- "(failure)": the difference appears only after an MQTT connect, subscribe or publish fails or times out, for example because the connection drops.
- "(see appendix, statement n)": the status rests on a reading of the spec text, or on a statement read from the code, that the team has to confirm.

Two markers can appear together, for example "(SHOULD, non-default setting)". When several of the markers "non-default setting", "timing" and "failure" appear together, the difference appears only when all of the named conditions hold.

A behaviour that depends on timing, on a failed MQTT operation, on a setting or on the content of a message counts like any other behaviour. If the code allows an order of events, a failure, a setting or a message content that leads to a breach of a rule, the status is a difference, and the markers above name the condition.

2.2 describes the session flows as numbered steps, often without "must" or "should" ("will publish", "will issue"). Such a step is not counted as a rule. The requirement names it as described behaviour. A 2.2 definition of a message, such as its topic, payload, QoS or retain flag, counts as a rule also without "must". Text without a keyword also counts as a rule when it says what a client is required to do ("does need to", "will still need to", "is responsible for", "requires", "are required to"). Where the status rests on such a reading, it points to an appendix statement.

3.0 text without a tck-id counts at the level of its own word, whatever its case: a lowercase "must" counts as MUST and a lowercase "should" as SHOULD. This document writes the normative word in capitals, also where the source uses lowercase. 3.0 text without a keyword that says what a client is required to do counts as a rule of the kind "required", in the same way as 2.2 text, and the status points to an appendix statement. A 3.0 definition of a field without a keyword is not a rule, unless an appendix statement reads it as one.

### References

- Sparkplug 2.2: [sparkplug-specification-2.2.pdf](https://sparkplug.eclipse.org/specification/version/2.2/documents/sparkplug-specification-2.2.pdf). "p.17 §7.5" means PDF page 17, section 7.5. The PDF page numbers match the printed page numbers.
- Sparkplug 3.0: the [specification chapters at tag v3.0.0](https://github.com/eclipse-sparkplug/sparkplug/tree/v3.0.0/specification/src/main/asciidoc/chapters). A rule is cited by its `tck-id`, which is the identifier the Eclipse Sparkplug test kit (TCK) uses for a testable assertion. Search for the ID in the chapter files. A rule without a `tck-id` is cited by chapter and section title. The document uses the ID in the `tck-testable tck-id-…` anchor, which is also the ID the TCK reports. For four assertions the printed label in the rendered spec differs from the anchor: `host-topic-phid-death-payload-timestamp-connect` is printed as `host-topic-phid-death-payload-connect`, the two `host-topic-phid-death-payload-timestamp-disconnect-…` IDs are printed without `timestamp-`, and `payloads-sequence-num-req-nbirth` is printed as `payloads-sequence-num-zero-nbirth`.
- Code: paths are relative to the benthos-umh repository at `969bb436`.
- MQTT 3.1.1: the [OASIS standard](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html), cited by section number.
- paho: [eclipse/paho.mqtt.golang at v1.5.1](https://github.com/eclipse/paho.mqtt.golang/tree/v1.5.1), cited by file and line.

## 2. Terms

- **Edge node**: an MQTT client that publishes data from machines. The `sparkplug_b` output is an edge node. 2.2 calls it "EoN node" (Edge of Network node).
- **Device**: a data source behind an edge node. The output creates one device per UMH `location_path`, or a single device when `identity.device_id` is set (OUT-ID-05).
- **Host application**: an MQTT client that consumes Sparkplug data and may send commands. The `sparkplug_b` input is a host application.
- **Primary host**: the one host application that edge nodes depend on. It announces whether it is online with STATE messages. The input takes this role with `role: primary`.
- **Host ID**: the identifier of a host application in its STATE topic. The input uses `identity.edge_node_id` as its host ID, in every role (IN-STATE-11).
- **Group ID, edge node ID, device ID**: the three identifiers in a Sparkplug topic, for example `spBv1.0/<group_id>/DDATA/<edge_node_id>/<device_id>`.
- **Namespace**: the Sparkplug topics under `spBv1.0/`. The group topics are the topics under `spBv1.0/<group_id>/`. The STATE topics `spBv1.0/STATE/<host_id>` are not group topics.
- **Metric**: one named value in a Sparkplug message, with a datatype, a value and an optional timestamp. A metric corresponds to one UMH tag.
- **Node-level metric**: a metric of the edge node itself, carried in NBIRTH and NDATA, as opposed to a metric of a device.
- **Configured metric**: a metric in the output's `metrics` list, with a fixed alias and datatype.
- **Dynamic metric**: a metric the output creates from `tag_name` without a configured entry. Its alias is a dynamic alias.
- **Payload timestamp, metric timestamp**: the time field of the whole Sparkplug message and the time field of one metric, in milliseconds since the Unix epoch.
- **is_null**: a metric field that marks the value as null instead of carrying one.
- **Report by exception**: publishing a metric only when its value changes.
- **Will**: an MQTT message that a client registers when it connects. The broker publishes it on the client's behalf when the connection ends without an MQTT DISCONNECT. The NDEATH and the offline STATE are registered as Wills. 2.2 calls it LW&T (Last Will and Testament).
- **Clean shutdown**: benthos closes the plugin, so the plugin can publish its death message and send an MQTT DISCONNECT. A crash or a lost network connection is not a clean shutdown. The term is not related to clean session.
- **NBIRTH**: the edge node's birth certificate. It lists every node-level metric with its name, alias, datatype and current value.
- **DBIRTH**: the device's birth certificate. It lists every metric of one device.
- **NDATA, DDATA**: data messages of the edge node and of a device. Sparkplug intends them to carry only metrics whose value changed (report by exception). The output does not do this (OUT-DATA-05).
- **DATA**: NDATA or DDATA.
- **NDEATH**: the edge node's death certificate. The edge node registers it as its Will, so the broker publishes it when the connection ends without an MQTT DISCONNECT. An edge node can also publish it itself on a clean shutdown.
- **DDEATH**: the device's death certificate. The edge node publishes it when a device stops delivering data.
- **NCMD, DCMD**: commands from a host application to an edge node or to a device.
- **STATE**: the message a host application publishes to announce that it is online or offline. The online message is the STATE birth. The offline message that the host registers as its Will is the STATE Will. The offline message that the host publishes itself on a clean shutdown is the STATE death.
- **Retain**: an MQTT flag. The broker stores the last retained message of a topic and delivers it to every new subscriber of that topic.
- **QoS**: the MQTT delivery guarantee: 0 at most once, 1 at least once, 2 exactly once.
- **Clean session**: an MQTT flag. With clean session true, the broker discards the client's subscriptions and queued messages when the client disconnects.
- **paho**: the Eclipse Paho Go MQTT client (`github.com/eclipse/paho.mqtt.golang` v1.5.1), which both plugins use for MQTT. It reconnects automatically after a lost connection.
- **Session**: in Sparkplug, the time from the edge node's MQTT connect and NBIRTH to its NDEATH. A rebirth does not start a new session. For the input, the requirements under "Session" mean the input's own MQTT connection, from connect to disconnect.
- **bdSeq**: birth/death sequence number. A metric in the NBIRTH and in the NDEATH Will. A host compares the two values to tell which session an NDEATH belongs to.
- **seq**: the sequence number in every birth message, every DATA message and every DDEATH an edge node publishes, from 0 to 255 and then 0 again. 3.0 forbids it in the NDEATH. A host uses it to detect lost or reordered messages.
- **Reorder timeout**: in 3.0, the time a host waits for a missing seq to arrive before it counts the gap as a lost message and sends a rebirth request. A broker can deliver the messages of one edge node out of order, because they use different topics.
- **Alias**: a number that stands for a metric name. A birth certificate defines it, and data messages then carry the alias instead of the name.
- **Rebirth request**: an NCMD from a host to an edge node with the metric `Node Control/Rebirth` set to true.
- **Rebirth**: the NBIRTH and the DBIRTHs that the edge node publishes again in answer to a rebirth request.
- **Known device**: a device for which the output has received a pipeline message that yielded at least one metric (OUT-DATA-05) since the process started. A rebirth contains a DBIRTH for every known device. Separately, the output records which devices got a DBIRTH since the last rebirth request. Only a rebirth request clears that record (OUT-BIRTH-10).
- **Last value of a configured metric**: the value that the output last put into a DATA message under the metric's name, from any device. The output stores it before the publish, and only with `behavior.retain_last_values: true` (OUT-BIRTH-13).
- **Last value of a device metric**: the value of the metric in the device's last DATA message that the output published without error (OUT-CMD-04).
- **Node state record**: the input's record of one edge node, with the node's last seq and its stored bdSeq. Any message of the node creates it: a birth, DATA, death or command message, and the STATE message of IN-ID-01. A new record holds no bdSeq, whichever message created it (IN-BIRTH-03). A record that a death, command or STATE message created holds seq 0.
- **Stale**: the quality of a metric whose last value can no longer be trusted, for example after the edge node's NDEATH.

## 3. Overview of the two plugins

### Output: an edge node

The output takes UMH messages from a benthos pipeline and publishes them as one Sparkplug edge node. The configuration sets the group ID (`identity.group_id`) and the edge node ID (`identity.edge_node_id`).

- When it connects, it registers an NDEATH Will, publishes an NBIRTH and subscribes to its NCMD topic.
- For each pipeline message it derives a device ID from the `location_path` metadata. Dots become colons: `enterprise.plant1.line3` becomes the device `enterprise:plant1:line3`. A static `identity.device_id` replaces the derived ID for every message. It also turns the Will into a DDEATH and replaces the NBIRTH with a DBIRTH (OUT-SESS-03, OUT-BIRTH-02).
- The metric name is the `tag_name` metadata, prefixed by `virtual_path` with colons (`motor:diagnostics:temperature`). Dots in `virtual_path` and in `tag_name` become colons. A level of `location_path` after the first that starts with `_` also changes the metric name (OUT-UMH-01). The value comes from the first field of the payload that is present, in the order `value`, `val`, `data`, `measurement`. A static `metrics` list in the configuration defines further metrics with a fixed alias and type.
- The UMH docs call both mappings, location path to device ID and virtual path to metric name, the "Modified Parris Method".
- The first message for a device produces a DBIRTH followed by a DDATA. Every later message that yields at least one metric produces one DDATA (OUT-DATA-05). If it yields a metric the device has not sent before, a new DBIRTH comes before that DDATA (OUT-BIRTH-09). A message with `tag_name` carries one metric, and a message without it carries every configured metric it contains (OUT-UMH-01). A message without a device ID produces an NDATA.
- On a rebirth request it publishes the NBIRTH and the DBIRTH of every known device again.
- It never reads STATE. Without `identity.device_id` it never publishes a DDEATH (OUT-DEATH-04).

### Input: a host application

The input subscribes to Sparkplug topics and turns every metric into one benthos message. It has three roles:

- `secondary_passive` (default) sends no commands and no STATE birth. It still registers a retained `OFFLINE` STATE Will (IN-STATE-04).
- `secondary_active` also sends rebirth requests.
- `primary` also sends rebirth requests and publishes the STATE birth.

Every role uses `identity.edge_node_id` as its host ID in the STATE topic (IN-STATE-11).

The UMH-specific behaviour of the input:

- **Metric splitting**: each metric of a birth, data or command message becomes one message with `spb_*` metadata (group, edge node, device, message type, metric name, alias, datatype, seq, timestamp).
- **UMH conversion metadata**: the input reverses the Modified Parris Method mapping. It sets `umh_location_path` from the device ID (colons become dots), `umh_tag_name` and `umh_virtual_path` from the metric name, and `umh_data_contract` to `_raw`. Node-level metrics use the edge node ID as the device. With `include_edge_node_in_location: true`, the location path of a device metric is the edge node ID, a dot, and the converted device ID.
- **Death events**: each NDEATH and DDEATH becomes one JSON message `{"event":"DeviceOffline", ...}`.

The Management Console's Sparkplug template sets neither `role` nor `client_id` nor `identity.edge_node_id`, so it runs the input as `secondary_passive` with the default client ID. Its tag processor drops death, command and STATE messages (ManagementConsole repository, branch `staging` at `a8fb50d292`, `frontend/src/lib/utils/benthos-samples/templates/sparkplugb.template.ts:65`).

## 4. Summary of differences

One row per requirement whose status is a difference. Rows are grouped by the same topics as section 5 and ordered by user impact within each group. "Status" repeats the status from section 5 with its markers. The cells "2.2 says" and "3.0 says" name the normative word: MUST, SHOULD, MAY, "definition" for a 2.2 message definition or for a 3.0 field definition that an appendix statement reads as a rule, "required" for text that requires something without a keyword, "described" for a 2.2 flow step, or "no rule" (section 1, "Status values"). "no host rule" means that the version has a rule for the edge node on this point but none for the host. "Who notices" names the peer or user that sees a wrong result. "Reason today" quotes the reason that code comments or user docs give. "none" means neither gives one. Where a comment or a doc only describes the behaviour, the cell says so after "none". "Deliberate" gives the reason for a difference that is deliberate and is empty for the others (section 1).

### Output (edge node)

| ID | Status | What the output does | 2.2 says | 3.0 says | Who notices | Reason today | Deliberate |
|---|---|---|---|---|---|---|---|
| **Session and bdSeq** | | | | | | | |
| OUT-SESS-07 | Differs from 2.2 and 3.0 (SHOULD in 2.2) | A rebirth request increments bdSeq, so every later NBIRTH, also after a reconnect, carries a bdSeq that differs from the registered NDEATH Will | SHOULD match the Will (p.58) | MUST match the Will; unchanged on rebirth | Any host that compares bdSeq ignores the later NDEATH and keeps the node online | none; the docs describe the increment (`docs/output/sparkplug-b-output.md:163`) | |
| OUT-SESS-06 | Differs from 2.2 and 3.0 (SHOULD in 2.2) | bdSeq stays the same on a reconnect | SHOULD increase by 1 per CONNECT (p.58) | MUST increase by 1 per CONNECT | Hosts cannot tell an NDEATH of the old connection from one of the new | none; the docs say it increases on reconnect (`docs/output/sparkplug-b-output.md:201`) | |
| OUT-SESS-05 | Differs from 2.2 and 3.0 (SHOULD in 2.2; see appendix, statement 7) | bdSeq restarts at 0 when the process restarts | SHOULD start at 0 and increase per CONNECT (p.58) | MUST increase per CONNECT | TCK; hosts that track bdSeq across restarts | "Stateless limitation" (`sparkplug_plugin/sparkplug_b_output.go:374-388`, `docs/output/sparkplug-b-output.md:193-224`) | The output keeps no state across restarts. The docs name this a stateless limitation |
| OUT-SESS-03 | Differs from 2.2 and 3.0 (non-default setting) | With `identity.device_id` set, the Will is a DDEATH | definition: the Will is the NDEATH (p.15) | Will MUST be the NDEATH | Every host: the node never goes offline | none | |
| OUT-SESS-04 | Differs from 3.0 only | NDEATH Will uses `mqtt.qos` and retain true | no rule | MUST use QoS 1, retain false | 3.0 hosts and the TCK; a retained NDEATH is delivered to every later subscriber | none | |
| OUT-SESS-08 | Differs from 3.0 only | bdSeq has datatype UInt64 | no rule; examples use UInt64 (p.61, p.67) | MUST be Int64 | 3.0 hosts that check the datatype | none | |
| OUT-SESS-11 | Differs from 2.2 and 3.0 (see appendix, statement 19) | The default MQTT client ID is the fixed `benthos-sparkplug-output` | required: the client "does need to provide a unique Client ID" (p.9; statement 19) | MUST provide a unique client ID (no tck-id) | Two outputs that keep the default on one broker: the broker disconnects one when the other connects | none | |
| OUT-SESS-01 | Differs from 2.2 and 3.0 (failure, non-default setting; see appendix, statement 19) | With several brokers in `mqtt.urls`, a connect timeout can leave a second MQTT client with the same client ID connecting in the background | required: the client "does need to provide a unique Client ID" (p.9; statement 19) | MUST provide a unique client ID (no tck-id) | Every host: the broker disconnects one client each time the other connects, and the earlier client can hold the session without having published an NBIRTH | none | |
| OUT-SESS-10 | Differs from 3.0 only | bdSeq has no upper limit and does not return from 255 to 0 | no rule | MUST return to 0 after 255 | 3.0 hosts and the TCK, after 256 rebirth requests in one process | none | |
| OUT-SESS-09 | Differs from 3.0 only (non-default setting) | `mqtt.clean_session: false` is accepted | no rule | MUST be true | 3.0 hosts and the TCK | none | |
| **Host state (STATE)** | | | | | | | |
| OUT-STATE-02 | Differs from 2.2 and 3.0 (SHOULD in 3.0, non-default setting; see appendix, statements 11 and 16) | With several brokers, the output never reads STATE and never moves away from a broker the primary host is not on | required: all EoN nodes "need to subscribe" to STATE (p.30; statement 16); SHOULD move to another broker (p.19, p.30) | SHOULD subscribe to STATE and move (no tck-id); the MUST rules need a configured primary host (statement 11) | Sites with several brokers and a primary host | none | The output does not depend on one primary host |
| **Births** | | | | | | | |
| OUT-BIRTH-10 | Differs from 2.2 and 3.0 (see appendix, statement 12) | After a reconnect, no DBIRTH is sent for devices that got one before; DDATA follows the NBIRTH directly | required: each device "will still need to provide this DBIRTH" (p.16); devices stay STALE until their DBIRTH (p.15) | DBIRTHs MUST follow the NBIRTH before any DATA | Every host: DDATA aliases cannot be resolved; hosts drop data or send rebirth requests | none | |
| OUT-BIRTH-02 | Differs from 2.2 and 3.0 (non-default setting) | With `identity.device_id` set, the output publishes a DBIRTH and never an NBIRTH | NBIRTH MUST be the first message (p.14) | NBIRTH MUST come first; DBIRTH only after NBIRTH | Every host: the device belongs to an edge node that was never born | none | |
| OUT-BIRTH-03 | Differs from 2.2 and 3.0 | The NBIRTH of a rebirth carries the next seq instead of 0 | NBIRTH seq MUST be 0 (p.46, p.58) | NBIRTH seq MUST be 0 | Hosts that check seq on NBIRTH | Comment: NBIRTH "participates in the global Edge Node sequence progression" (`sparkplug_plugin/sparkplug_b_output.go:1204-1211`) | |
| OUT-BIRTH-13 | Differs from 2.2 and 3.0 (non-default setting) | A configured metric in a birth carries the last value the output tried to publish under that name, from any device | MUST include the current value (p.58, p.59) | MUST be the current value or is_null | Hosts and users: a DBIRTH shows another device's value | none | |
| OUT-BIRTH-09 | Differs from 2.2 and 3.0 (failure; see appendix, statement 3) | After a failed DBIRTH publish, a retry of the same pipeline message publishes a DDATA with an alias that no DBIRTH of the device defined | MUST include every metric the device will report (p.59) | MUST include every metric the device will report | Every host: the new alias cannot be resolved | none | |
| OUT-BIRTH-01 | Differs from 2.2 and 3.0 (timing; see appendix, statement 8) | After a reconnect, a `Write` that started before the connection was lost, or a message the MQTT client stored during the reconnect, can be published before the NBIRTH | NBIRTH MUST be the first message (p.14) | NBIRTH MUST come first | Every host: DATA before the NBIRTH, or with a seq of the earlier connection | Comment: the NBIRTH flag "prevents the Write() method from processing device messages before NBIRTH" (`sparkplug_plugin/sparkplug_b_output.go:483-485`) | |
| OUT-BIRTH-12 | Differs from 3.0 only | NBIRTH and DBIRTH use `mqtt.qos` and retain true | no rule | MUST use QoS 0, retain false | 3.0 hosts and the TCK; retained births stay on the broker after the node stops | "BIRTH messages MUST be retained ... allows Primary Hosts to receive current state when they connect" (`sparkplug_plugin/sparkplug_b_output.go:1231-1232`) | Retained births give a host that connects later the current state |
| OUT-BIRTH-11 | Differs from 3.0 only (see appendix, statement 4) | A device that appears mid-session gets its DBIRTH after DDATA of other devices | no rule | MUST: all DBIRTHs precede any DATA (literal reading) | Strict 3.0 hosts | none | |
| OUT-BIRTH-05 | Differs from 3.0 only | `Node Control/Rebirth` has alias 1 | no rule | MUST NOT have an alias | 3.0 hosts and the TCK | none; a comment states that alias 1 is reserved for the rebirth metric (`sparkplug_plugin/sparkplug_b_output.go:569`) | |
| OUT-BIRTH-06 | Differs from 3.0 only | bdSeq and `Node Control/Rebirth` carry no metric timestamp | no rule | MUST: every birth metric has one | 3.0 hosts | none | |
| **Data, sequence numbers and aliases** | | | | | | | |
| OUT-ALIAS-01 | Differs from 2.2 and 3.0 | Without configured metrics, the first dynamic alias is 1, the alias of `Node Control/Rebirth` | aliases MUST be unique per edge node (p.47) | MUST be unique | Every host: alias 1 resolves to two metrics | Comment: "Start from 1, bdSeq uses alias 0" (`sparkplug_plugin/sparkplug_b_output.go:391`) | |
| OUT-ALIAS-02 | Differs from 2.2 and 3.0 | Two devices with the same metric name share one alias | MUST be unique per edge node (p.47) | MUST be unique | Every host that keys aliases per edge node | none | |
| OUT-ALIAS-03 | Differs from 2.2 and 3.0 (non-default setting) | Configured aliases are not validated and repeat in the NBIRTH and in every DBIRTH | MUST be unique per edge node (p.47) | MUST be unique | Every host | none | |
| OUT-DATA-01 | Differs from 2.2 and 3.0 (failure) | A birth or DATA message whose publish fails still takes a seq, so the next published message skips one seq number | MUST be one greater than the previous message (p.59) | MUST be one greater than the previous seq sent | Hosts that check seq see a gap and send a rebirth request | none | |
| OUT-DATA-05 | Differs from 3.0 only (SHOULD) | Every pipeline message that yields a metric is published; no report by exception | no rule against unchanged values; DATA MUST include the changed metrics, which the output meets (p.59, p.60); time-based NDATA allowed (p.15) | SHOULD publish only on change | Bandwidth; hosts see repeated values | none | The pipeline decides what is sent. The downsampler with deadband threshold 0 drops unchanged values |
| OUT-DATA-08 | Differs from 3.0 only (SHOULD) | Metrics of several pipeline messages are never combined into one DATA message | MAY: DDATA "can contain one or more metric values" (p.16); no aggregation rule | SHOULD aggregate several metrics per DATA | Bandwidth and broker load at high message rates | none | One UMH message becomes one DATA message, so no value waits for others |
| OUT-DATA-06 | Differs from 3.0 only | NDATA and DDATA use `mqtt.qos` (default 1) | no rule | MUST use QoS 0 | 3.0 hosts and the TCK | none | QoS 1 delivers each value at least once. `mqtt.qos` also sets the QoS of the NDEATH Will (OUT-SESS-04), so setting it to 0 breaks the 3.0 rule for the Will |
| OUT-DATA-03 | Differs from 3.0 only (SHOULD) | DATA metrics carry a datatype | no rule | SHOULD NOT carry one | none in practice | none | |
| **Deaths and offline handling** | | | | | | | |
| OUT-DEATH-04 | Differs from 2.2 and 3.0 (see appendix, statement 20) | Without `identity.device_id`, no DDEATH is ever published for a device | required: "it is the responsibility of the EoN node to publish a DDEATH" (p.16), and the specification "requires that an DDEATH be published" (p.25); p.67 says "should" | MUST publish DDEATH | Every host and every UNS consumer: a stopped device keeps its last values as current | none | |
| OUT-DEATH-06 | Differs from 3.0 only (non-default setting) | With `identity.device_id` set, a clean shutdown publishes a DDEATH and no NDEATH before the MQTT DISCONNECT | no rule (p.32) | MUST publish an NDEATH before the DISCONNECT | Every host: the node never goes offline, because its Will is also a DDEATH (OUT-SESS-03) | none | |
| OUT-DEATH-03 | Differs from 3.0 only | The NDEATH carries seq 0 | every message MUST carry seq (p.46); the NDEATH example has none (p.67) | MUST NOT carry seq | 3.0 hosts and the TCK | Comment: "NDEATH must have seq=0 per Sparkplug spec" (`sparkplug_plugin/sparkplug_b_output.go:1004`) | |
| **Commands and rebirth** | | | | | | | |
| OUT-CMD-04 | Differs from 2.2 and 3.0 (failure) | After a failed DATA publish, the rebirth DBIRTH leaves out the metrics of the device that have no last value | MUST include every metric the device will report (p.59) | MUST include every metric the device will publish | Every host: later DDATA carries an alias that the rebirth did not define | none | |
| OUT-CMD-05 | Differs from 3.0 only (timing; see appendix, statement 1) | DATA continues while a rebirth request is handled | no rule | MUST stop DATA until the births are out | 3.0 hosts: DDATA arrives between the request and the DBIRTH | none | |
| OUT-CMD-02 | Differs from 3.0 only | The NCMD subscription happens after the NBIRTH | described: subscribe, then NBIRTH (p.23) | MUST subscribe before NBIRTH (no tck-id) | A host that sends NCMD right after the NBIRTH can lose it | none | |
| **Value types and conversion** | | | | | | | |
| OUT-VAL-02 | Differs from 2.2 and 3.0 | A value the output cannot encode is published with neither a value nor is_null; a birth metric without a value is the string `<nil>` as datatype String | MUST supply a value of the listed types unless is_null (p.47, p.58) | MUST set a value or is_null (births: tck-ids; DATA: no tck-id) | Every host: the metric has no value; users lose negative and unsigned values, string values in numeric metrics, and non-integer values of metrics first seen as integers | none | |
| **Identifiers and topics** | | | | | | | |
| OUT-ID-02 | Differs from 2.2 and 3.0 | `+`, `/` and `#` in group, edge node or device IDs are accepted | definition: IDs exclude the reserved characters (p.12, p.13) | MUST NOT contain them | Every subscriber: topics become wildcards or gain levels | none | |
| OUT-ID-03 | Differs from 2.2 and 3.0 (SHOULD) | Metric folders are separated by `:` instead of `/` | SHOULD be `/` (p.46) | SHOULD be `/`; `:` is discouraged | Hosts that build a folder tree from metric names | Docs: UMH's Modified Parris Method (`docs/input/sparkplug-b-input.md`, section "UMH's Modified Parris Method") | UMH's Modified Parris Method |
| OUT-ID-06 | Differs from 2.2 and 3.0 (SHOULD) | A metric name can also be the folder of another metric name | a folder SHOULD remain a folder (p.46) | a folder SHOULD remain a folder (no tck-id) | Hosts that build a folder tree from metric names | none | |
| OUT-ID-04 | Differs from 3.0 only (SHOULD) | Metric names or IDs that differ only in case are not prevented | no rule | SHOULD NOT differ only in case | Case-insensitive hosts | none | |

### Input (host application)

| ID | Status | What the input does | 2.2 says | 3.0 says | Who notices | Reason today | Deliberate |
|---|---|---|---|---|---|---|---|
| **Session** | | | | | | | |
| IN-SESS-04 | Differs from 3.0 only | Nothing is emitted when the connection to the broker is lost | described: metrics will be set stale (p.21) | MUST set all metrics stale (no tck-id) | UNS consumers keep treating the last values as current | none | |
| IN-SESS-06 | Differs from 2.2 and 3.0 (see appendix, statement 19) | The default MQTT client ID is the fixed `benthos-sparkplug-input`, and the Management Console template sets none | required: the client "does need to provide a unique Client ID" (p.9; statement 19) | MUST provide a unique client ID (no tck-id) | Two bridges that keep the default on one broker: the broker disconnects one when the other connects | none | |
| IN-SESS-03 | Differs from 3.0 only (failure) | A failed subscription, for example for the group `#`, leaves the groups listed after it unsubscribed until the next connect, in every role | described: subscribe to the namespace (p.21) | MUST subscribe to the namespace right after connecting | UNS consumers miss the data of the unsubscribed groups | none | |
| IN-SESS-01 | Differs from 2.2 and 3.0 (failure, non-default setting; see appendix, statement 19) | With several brokers in `mqtt.urls`, a connect timeout can leave a second MQTT client with the same client ID connecting in the background | required: the client "does need to provide a unique Client ID" (p.9; statement 19) | MUST provide a unique client ID (no tck-id) | Edge nodes and UNS consumers: the broker disconnects one client each time the other connects | none | |
| IN-SESS-02 | Differs from 3.0 only (non-default setting) | `mqtt.clean_session: false` is accepted | no rule | MUST be true | 3.0 edge nodes and the TCK | none | |
| **Host state (STATE)** | | | | | | | |
| IN-STATE-07 | Differs from 2.2 and 3.0 (non-default setting) | The STATE birth `ONLINE` is not retained | definition: retain true (p.17) | MUST be retained | Edge nodes that connect later; after an unclean stop the retained `OFFLINE` stays while the host runs again | none | |
| IN-STATE-04 | Differs from 2.2 and 3.0 (see appendix, statement 14) | Every role, also `secondary_passive`, registers a retained `OFFLINE` Will on `spBv1.0/STATE/<edge_node_id>`; the secondary roles publish no STATE birth and no STATE death | definition: non-primary clients "do NOT issue" STATE (p.26; statement 14) | MUST: every host publishes a STATE birth and death | Edge nodes waiting for a primary host with the same ID: a secondary's lost connection marks the primary offline | none; the docs say the secondary roles do not publish STATE (`docs/input/sparkplug-b-input.md:287`, `:315`), which contradicts the code | |
| IN-STATE-06 | Differs from 3.0 only (non-default setting) | The STATE birth is the text `ONLINE` | MUST: text `ONLINE` (p.17, p.60) | MUST be JSON `{"online":true,"timestamp":…}` | 3.0 edge nodes and the TCK read the host as offline | none; a comment states the format (`sparkplug_plugin/sparkplug_b_input.go:667-668`) | |
| IN-STATE-02 | Differs from 3.0 only | The STATE Will is the text `OFFLINE` | MUST: text `OFFLINE` (p.17, p.60) | MUST be JSON with `online: false` and the connect time | 3.0 edge nodes and the TCK | none; as IN-STATE-06 | |
| IN-STATE-01 | Differs from 2.2 only (non-default setting) | STATE is published on `spBv1.0/STATE/<host_id>` | definition: `STATE/<host_id>` (p.17) | MUST be `spBv1.0/STATE/<host_id>` | 2.2 edge nodes never see the host | Comment: "Sparkplug v3.0 format" (`sparkplug_plugin/config.go:151-152`). The docs section "STATE Topic Behavior" names the topic without a Sparkplug version | |
| IN-STATE-09 | Differs from 3.0 only (non-default setting) | On a clean shutdown, the primary host publishes `OFFLINE` as text with retain false | no rule | MUST publish JSON, QoS 1, retain true | 3.0 edge nodes and the TCK | none | |
| IN-STATE-08 | Differs from 3.0 only | No role subscribes to its own STATE topic, and the primary host does not answer a foreign `OFFLINE` | no rule | MUST subscribe and republish its STATE birth | 3.0 edge nodes, after another client overwrote the host's STATE | none | |
| IN-STATE-12 | Differs from 2.2 and 3.0 (failure, non-default setting) | If paho reports an error for a subscription after a connect, the primary host publishes no STATE birth on that connection, and a rebirth request can be its first message. With the group `#` this happens on every connect | MUST publish a STATE birth on every new session, as the first message (p.16, p.17) | MUST publish the STATE birth right after connecting, as the first message | Edge nodes that wait for the primary host; they see it offline while it runs | none | |
| IN-STATE-05 | Differs from 2.2 and 3.0 (timing, non-default setting; see appendix, statement 5) | After a connect, the primary host can publish a rebirth request before its STATE birth: one triggered by a message that arrives right after the subscription, or one that the MQTT client stored during a reconnect | MUST: the STATE birth is the first message (p.17) | MUST: birth certificates are the first messages | Edge nodes that wait for the primary host get a command while the host still looks offline | none | |
| IN-STATE-03 | Differs from 2.2 and 3.0 (non-default setting) | The STATE Will uses `mqtt.qos` | definition: QoS 1 (p.17) | MUST use QoS 1 | Edge nodes when `mqtt.qos` is 0 or 2 | none | |
| IN-STATE-11 | Differs from 2.2 only | The host ID, which every role uses in its STATE Will topic, is checked only for being non-empty, and only in the primary role | definition: the host ID excludes the reserved characters (p.17) | MAY: the host ID "can be any UTF-8 string"; no character rule | The user: with `+` or `#` the broker rejects the connection in every role; with `/`, edge nodes look for STATE on another topic | none | |
| **Data, sequence numbers and aliases** | | | | | | | |
| IN-SEQ-03 | Differs from 3.0 only (see appendix, statements 15 and 21) | A DDEATH does not advance the node's seq, so after a DDEATH with the next seq the next NDATA or DDATA counts as a gap | no host rule; the edge node puts seq in DDEATH "so the backend application can ensure order" (p.60, p.67) | required: hosts validate the order (no tck-id; statement 21); MUST: a DDEATH takes the next seq | `secondary_active` and `primary` send a needless rebirth request after every DDEATH | none | |
| IN-SEQ-02 | Differs from 3.0 only (SHOULD; see appendix, statement 18) | In the roles `secondary_active` and `primary`, a seq gap triggers a rebirth request at once; there is no reorder timeout | MAY: a rebirth "can be requested" on an out-of-order seq (p.66); no reorder timeout | SHOULD offer a reorder timeout as a setting; required: the host ensures messages arrive within a reorder timeout (no tck-id; statement 18) | Sites with clustered brokers get rebirth requests for reordered messages | none | |
| IN-SEQ-01 | Differs from 3.0 only (see appendix, statement 21) | The seq of NBIRTH and DBIRTH is not validated | no host rule | required: hosts validate the seq of births and data (no tck-id; statement 21) | Hosts miss a lost message just before a birth | none | |
| IN-DATA-02 | Differs from 2.2 and 3.0 (see appendix, statement 23) | Alias 0 is never cached or resolved | definition: an alias is any unsigned 64-bit integer; no value is reserved (p.47; statement 23) | definition, without a keyword: the same text; read as a host rule (statement 23) | Edge nodes that send alias 0 in DATA, among them the benthos-umh output for a configured metric with alias 0 (OUT-ALIAS-03): those metrics arrive as `alias_0` without a name | Comment: "Alias 0 is the Sparkplug sentinel for no alias" (`sparkplug_plugin/sparkplug_b_core.go:285-286`) | |
| IN-DATA-05 | Differs from 2.2 and 3.0 (SHOULD; see appendix, statement 13) | Historical values are emitted like current ones; the flag is passed on as `spb_is_historical` | SHOULD NOT: a historical value "should not be considered" current (p.44, p.47) | SHOULD NOT, the same text (no tck-id) | UNS consumers: the Management Console template writes historical values like current ones | none | The flag reaches the pipeline, which decides |
| IN-DATA-06 | Differs from 2.2 and 3.0 (SHOULD; see appendix, statement 13) | The `is_transient` flag is dropped | SHOULD NOT: transient metrics "shouldn't be stored in a historian" (p.44, p.47) | SHOULD NOT, the same text (no tck-id) | Historians: transient metrics are stored | none | |
| **Deaths and offline handling** | | | | | | | |
| IN-DEATH-03 | Differs from 3.0 only | A late NDEATH of an earlier session, or a duplicate NDEATH, still emits a `DeviceOffline` event | no host rule; bdSeq exists to correlate NBIRTH and NDEATH (p.58) | MUST match an NDEATH to its NBIRTH by bdSeq; MUST ignore a duplicate Will (no tck-id) | UNS consumers see a running node as offline | none; the code logs "Ignoring stale NDEATH" but emits the event | |
| IN-DEATH-04 | Differs from 2.2 and 3.0 (SHOULD in 2.2) | No metric is marked stale after NDEATH or DDEATH | SHOULD set metrics stale (p.15, p.16) | MUST mark metrics stale | UNS consumers keep treating the last values as current | none | The UNS payload holds only `value` and `timestamp_ms`, so it has no field for a stale mark. The `DeviceOffline` event carries the offline state |
| IN-DEATH-02 | Differs from 3.0 only | An NDEATH emits no offline event for the node's devices | no rule | MUST mark all devices offline | UNS consumers that track devices | none | |
| IN-DEATH-05 | Differs from 3.0 only (see appendix, statement 22) | The DDEATH event uses the time the input processes the message | SHOULD note the receive time (p.16); the document counts the processing time as the receive time (statement 22) | MUST use the DDEATH payload timestamp (chapter "Topics" says SHOULD note the receive time) | Historians that store the offline time | none | |
| **Commands and rebirth** | | | | | | | |
| IN-CMD-04 | Differs from 3.0 only (SHOULD, non-default setting; see appendix, statement 10) | `secondary_active` sends rebirth requests | no rule for NCMD; only device commands are limited to the primary (p.19, p.28) | SHOULD: only the primary has the permission to command edge nodes (no tck-id); other sections allow any host (statement 10) | Edge nodes that receive rebirth requests from several hosts | Docs: role `secondary_active` for "Active data management needed" (`docs/input/sparkplug-b-input.md`, section "Role: `secondary_active`") | UMH can request rebirths next to another primary host such as Ignition |
| IN-CMD-03 | Differs from 3.0 only (non-default setting) | The rebirth NCMD uses `mqtt.qos` (default 1) | no rule | MUST use QoS 0 | 3.0 edge nodes and the TCK | none | |
| IN-CMD-02 | Differs from 3.0 only (SHOULD, non-default setting) | The rebirth metric carries a datatype | no rule | SHOULD NOT carry one (the 3.0 NCMD example has one) | none in practice | none | |

## 5. Specification by topic

### 5.1 Output (edge node)

#### Session and bdSeq

**OUT-SESS-01** The output holds one MQTT connection at a time and uses the `mqtt.urls` list as a failover list: on every connect and reconnect, paho tries the URLs in list order and stays on the first broker that accepts the connection.
- Status: Differs from 2.2 and 3.0 (failure, non-default setting; see appendix, statement 19)
- 2.2: p.30 §10 for the failover, which the output meets; p.9 §3.7.1 ("the client does need to provide a unique Client ID", counted as required, appendix, statement 19) for the second client of the note
- 3.0: `operational-behavior-primary-application-state-with-multiple-servers-single-server` for the failover, which the output meets; chapter "Introduction", section "Authentication" ("the client must provide a unique MQTT Client ID"; no tck-id) for the second client of the note
- Code: `sparkplug_plugin/sparkplug_b_core.go:986-988`; paho `client.go:375`
- Note: `Connect` waits `mqtt.connect_timeout` once for the whole connect attempt (`sparkplug_plugin/sparkplug_b_core.go:1043-1047`), while paho gives each broker in the list its own `mqtt.connect_timeout` (paho `client.go:375`, `:387`). With several brokers, `Connect` can return an error while paho still tries the next broker, and the output does not disconnect that client (`sparkplug_plugin/sparkplug_b_output.go:452-462`). The next `Connect` creates a second client with the same client ID. If the first client connects later, the broker disconnects one of the two each time the other connects (MQTT 3.1.1 §3.1.4). The specification test suite observed this with a first broker that accepts the TCP connection and never answers. The connect handler of the earlier client publishes the NBIRTH through `s.client` (`sparkplug_plugin/sparkplug_b_output.go:1233`), which already holds the newer client (`:456`). That client is not connected yet, so the NBIRTH fails with `not Connected`. The earlier client subscribes to NCMD and takes the session over without publishing an NBIRTH. The status counts this second client with the same client ID as the difference. The earlier client publishes no message of its own, so the rules on the first message of a session are not broken by it.

**OUT-SESS-02** On connect, the output registers a Will on `spBv1.0/<group_id>/NDEATH/<edge_node_id>` whose Sparkplug protobuf payload holds the bdSeq metric.
- Status: Same as 2.2 and 3.0
- 2.2: p.15 §7.1.1, p.22-23 §8.2 step 1, p.32 §11 (a non-persistent device "should still register a proper DEATH Certificate")
- 3.0: `message-flow-edge-node-birth-publish-will-message`, `message-flow-edge-node-birth-publish-will-message-topic`, `message-flow-edge-node-birth-publish-will-message-payload`, `payloads-ndeath-will-message`, `topics-ndeath-topic`; chapter "Principles", section "Persistent vs Non-Persistent Connections for Edge Nodes" (the same sentence; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_output.go:428-449`, `:980-1015`

**OUT-SESS-03** With `identity.device_id` set, the output registers the Will on `spBv1.0/<group_id>/DDEATH/<edge_node_id>/<device_id>` instead.
- Status: Differs from 2.2 and 3.0 (non-default setting)
- 2.2: p.15 §7.1.1
- 3.0: `message-flow-edge-node-birth-publish-will-message-topic`, `topics-ndeath-topic`
- Code: `sparkplug_plugin/sparkplug_b_output.go:986-988`

**OUT-SESS-04** The NDEATH Will uses QoS `mqtt.qos` (default 1) and retain true.
- Status: Differs from 3.0 only
- 2.2: no rule
- 3.0: `message-flow-edge-node-birth-publish-will-message-qos`, `message-flow-edge-node-birth-publish-will-message-will-retained`, `payloads-ndeath-will-message-qos`, `payloads-ndeath-will-message-retain`
- Code: `sparkplug_plugin/sparkplug_b_output.go:445-446`
- Note: the QoS differs only with `mqtt.qos` 0 or 2. The retain flag always differs.

**OUT-SESS-05** bdSeq starts at 0 every time the process starts, because it is not stored.
- Status: Differs from 2.2 and 3.0 (SHOULD in 2.2; see appendix, statement 7)
- 2.2: p.58 §16.1 ("should start at zero and increment by one on every new MQTT CONNECT")
- 3.0: `topics-nbirth-bdseq-increment`, `message-flow-edge-node-birth-publish-will-message-payload-bdSeq`
- Code: `sparkplug_plugin/sparkplug_b_output.go:374-388`
- Note: the integration test "should reset bdSeq to 0 on component restart" (`sparkplug_plugin/integration_test.go:1708`) asserts this behaviour. It runs only with `-tags=integration`, which CI does not set.

**OUT-SESS-06** bdSeq stays the same when the MQTT client reconnects, because the Will is built once in `Connect` and the paho client reuses it on every automatic reconnect.
- Status: Differs from 2.2 and 3.0 (SHOULD in 2.2)
- 2.2: p.58 §16.1
- 3.0: `topics-nbirth-bdseq-increment`, `message-flow-edge-node-birth-publish-will-message-payload-bdSeq`
- Code: `sparkplug_plugin/sparkplug_b_output.go:428-449`, `:468-513`; paho `ClientOptions` default `AutoReconnect: true`
- Note: `docs/output/sparkplug-b-output.md:201` states that bdSeq increases on every reconnect. The code does not do that.

**OUT-SESS-07** A rebirth request increments bdSeq. From then on, every NBIRTH, including the NBIRTH after each automatic reconnect, carries a bdSeq that differs from the registered Will, until the process ends.
- Status: Differs from 2.2 and 3.0 (SHOULD in 2.2)
- 2.2: p.58 §16.1 ("This should match the bdSeq number provided in the MQTT CONNECT packet's LW&T payload")
- 3.0: `topics-nbirth-bdseq-matching`, `payloads-nbirth-bdseq-repeat`, `message-flow-edge-node-birth-publish-nbirth-payload-bdSeq`, `operational-behavior-data-commands-rebirth-action-3`, `payloads-ndeath-bdseq`
- Code: `sparkplug_plugin/sparkplug_b_output.go:589-592`, `:1158-1165`; the Will is built once in `:433`, and `onConnect` publishes the NBIRTH with the current bdSeq (`:492`)
- Note: the NDEATH published on a clean shutdown uses the current bdSeq (`:769`), so it matches the last NBIRTH. The Will does not. The integration test "should handle NCMD rebirth commands and republish NBIRTH with incremented bdSeq" (`sparkplug_plugin/integration_test.go:2107`) asserts the increment at `:2317`. The test is skipped (`:2108`) and runs only with `-tags=integration`, which CI does not set.

**OUT-SESS-08** The bdSeq metric has datatype UInt64 (8) in the NBIRTH and in the NDEATH.
- Status: Differs from 3.0 only
- 2.2: p.61 §17.1 and p.67 §17.7 examples use UInt64
- 3.0: `message-flow-edge-node-birth-publish-will-message-payload-bdSeq`, `message-flow-edge-node-birth-publish-nbirth-payload-bdSeq` (Int64). The 3.0 NDEATH example in chapter "Payloads" uses UInt64.
- Code: `sparkplug_plugin/sparkplug_b_output.go:998`, `:1164`

**OUT-SESS-09** The output connects with the clean session flag from `mqtt.clean_session`, default true, and accepts false.
- Status: Differs from 3.0 only (non-default setting)
- 2.2: no rule
- 3.0: `principles-persistence-clean-session-311`
- Code: `sparkplug_plugin/sparkplug_b_output.go:104-106`, `sparkplug_plugin/sparkplug_b_core.go:994`

**OUT-SESS-10** bdSeq has no upper limit: after 255, the next rebirth request sets it to 256 instead of 0.
- Status: Differs from 3.0 only
- 2.2: no rule; p.58 §16.1 sets no upper limit
- 3.0: `message-flow-edge-node-birth-publish-will-message-payload-bdSeq` ("If in the previous NBIRTH a value of 255 was sent, the next MQTT Connect packet Will Message payload bdSeq number value MUST have a value of 0")
- Code: `sparkplug_plugin/sparkplug_b_output.go:182`, `:589-592`
- Note: within one process, bdSeq changes only on a rebirth request (OUT-SESS-06, OUT-SESS-07). The difference appears after 256 rebirth requests.

**OUT-SESS-11** The MQTT client ID is `mqtt.client_id`, default `benthos-sparkplug-output`, and the output does not make it unique.
- Status: Differs from 2.2 and 3.0 (see appendix, statement 19)
- 2.2: p.9 §3.7.1 ("the client does need to provide a unique Client ID", counted as required, appendix, statement 19)
- 3.0: chapter "Introduction", section "Authentication" ("the client must provide a unique MQTT Client ID"; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_output.go:80-82`, `sparkplug_plugin/sparkplug_b_core.go:991`
- Note: the difference appears only when two clients with the same client ID connect to one broker. MQTT 3.1.1 §3.1.4 then requires the broker to disconnect the client that was connected first.

#### Host state (STATE)

**OUT-STATE-01** The output has no setting for a primary host and publishes its births without waiting for a STATE message.
- Status: Same as 2.2 and 3.0 (see appendix, statement 11)
- 2.2: p.22 §8.2 (an edge node connects "completely asynchronous from any other MQTT Client", except with several brokers)
- 3.0: the rules apply only "If the Edge Node is configured to wait for a Primary Host Application": `message-flow-edge-node-birth-publish-phid-wait`, `message-flow-edge-node-birth-publish-phid-wait-id`, `message-flow-edge-node-birth-publish-phid-wait-online`, `message-flow-edge-node-birth-publish-phid-wait-timestamp`, `message-flow-edge-node-birth-publish-phid-offline`, `operational-behavior-edge-node-termination-host-offline`, `operational-behavior-edge-node-termination-host-offline-reconnect`, `operational-behavior-edge-node-termination-host-offline-timestamp`; chapter "Operational Behavior", section "Sparkplug Host Application Session Termination" (a STATE Will with an older timestamp "MUST be ignored by the subscribing Sparkplug clients"; no tck-id). With several brokers, `operational-behavior-edge-node-birth-sequence-wait` states no condition; it stands in the section on multiple brokers after `operational-behavior-primary-application-state-with-multiple-servers-state-subs` (appendix, statement 11).
- Code: `sparkplug_plugin/sparkplug_b_output.go:468-513`
- Note: the TCK tests for edge nodes check these rules as if the setting existed.

**OUT-STATE-02** With several brokers in `mqtt.urls`, the output never subscribes to STATE and stays on a broker that the primary host is not connected to.
- Status: Differs from 2.2 and 3.0 (SHOULD in 3.0, non-default setting; see appendix, statements 11 and 16)
- 2.2: p.30 §10 ("all EoN nodes need to subscribe to this STATE message", counted as required, appendix, statement 16; the EoN node "should issue a subscription" and moving on "should" happen), p.19 §8 item 2 ("should walk to the next available MQTT Server")
- 3.0: chapter "Operational Behavior", section "Primary Host Application STATE in Multiple MQTT Server Topologies": an edge node "configured with multiple available MQTT Servers" "should issue a subscription to the Primary Host Application STATE message" and "should disconnect and walk to the next available server" (no tck-id). `operational-behavior-primary-application-state-with-multiple-servers-state-subs` applies only to an edge node configured with a Primary Host Application. `operational-behavior-primary-application-state-with-multiple-servers-walk` and `operational-behavior-edge-node-birth-sequence-wait` state no condition (appendix, statement 11).
- Code: `sparkplug_plugin/sparkplug_b_output.go:468-513`, `sparkplug_plugin/sparkplug_b_core.go:986-988`

#### Births

**OUT-BIRTH-01** Without `identity.device_id`, after every connect, including automatic reconnects, the output publishes an NBIRTH on `spBv1.0/<group_id>/NBIRTH/<edge_node_id>` before the messages of every `Write` call that starts after the connection was lost. A `Write` call that started earlier is not held back, and messages that the MQTT client stored during the reconnect are sent without regard to the NBIRTH (note). While paho reconnects, pipeline messages wait up to 10 seconds for it, and after that `Write` returns an error to benthos. While the connect handler waits for the acknowledgement of its NBIRTH publish, it holds the mutex that `Write` takes before its 10-second wait, so a `Write` waits until that publish completes, without a time limit. If the NBIRTH publish fails, the output does not retry it, and every `Write` fails after 10 seconds until the next reconnect. A rebirth request publishes an NBIRTH but does not end this state (`sparkplug_plugin/sparkplug_b_output.go:496`, `:595`). With `identity.device_id`, see OUT-BIRTH-02.
- Status: Differs from 2.2 and 3.0 (timing; see appendix, statement 8)
- 2.2: p.14 §7.1, p.15 §7.1.2, p.22 §8.2, p.23 §8.2 step 4
- 3.0: `principles-birth-certificates-order`, `message-flow-edge-node-birth-publish-connect`, `topics-nbirth-topic`, `message-flow-edge-node-birth-publish-nbirth-topic`, `message-flow-edge-node-birth-publish-nbirth-payload`
- Code: `sparkplug_plugin/sparkplug_b_output.go:468-499`, `:662-689`, `:1142-1152`; the NBIRTH mutex is held from `:489` to the end of `onConnect`, and the NBIRTH publish waits without a time limit (`:1233-1234`)
- Note: a DATA or DBIRTH message with QoS 1 or 2 that the broker had not acknowledged when the connection was lost, or that the output published while the MQTT client was reconnecting, is stored by the client and sent again on the new connection. It can arrive before or after the NBIRTH, and it carries a seq of the earlier connection. When paho sends the stored copy, it completes the token that the output waits on, without waiting for the acknowledgement (paho `client.go:1115-1117`, `messageids.go:90-99`), so the waiting `Write` returns success. A `Write` that was in progress when the connection was lost can also publish before the NBIRTH (OUT-BIRTH-03, note). The specification test suite observed both for a message that was unacknowledged when the connection was lost (appendix, statement 8). Code: paho v1.5.1 `client.go:574`, `:809`, `:345-346`, `:634-635`; `sparkplug_plugin/sparkplug_b_output.go:515-522`, `:664-667`. With `mqtt.qos: 0`, paho discards a message that the output publishes while paho reconnects and reports success (paho `client.go:779-782`). `Write` then returns success for a DATA message that never reaches the broker, and a DBIRTH lost this way still marks the device as born (`sparkplug_plugin/sparkplug_b_output.go:743`). This was read from the code and not run.

**OUT-BIRTH-02** With `identity.device_id` set, the output publishes a DBIRTH on that device's topic in place of the NBIRTH, with bdSeq, `Node Control/Rebirth` and the configured metrics in it. With the first pipeline message that yields a metric, it publishes a second DBIRTH for the same device with every metric of the device. A rebirth request repeats the first DBIRTH and, once a pipeline message has yielded a metric, also the second one. After a reconnect, it publishes only the first DBIRTH, so DDATA of dynamic metrics follows a DBIRTH that does not list them (OUT-BIRTH-10).
- Status: Differs from 2.2 and 3.0 (non-default setting)
- 2.2: p.14 §7.1
- 3.0: `principles-birth-certificates-order`, `message-flow-device-birth-publish-nbirth-wait`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1147-1150`, `:1154-1202`, `:728-745`, `:607`

**OUT-BIRTH-03** The NBIRTH after a connect has seq 0, and the NBIRTH of a rebirth has the next seq of the running counter.
- Status: Differs from 2.2 and 3.0
- 2.2: p.46 §15.1.1, p.58 §16.1
- 3.0: `topics-nbirth-seq-num`. The weaker `payloads-nbirth-seq`, `message-flow-edge-node-birth-publish-nbirth-payload-seq` and `payloads-sequence-num-req-nbirth` accept 0 to 255.
- Code: `sparkplug_plugin/sparkplug_b_output.go:479-481`, `:1204-1218`
- Note: a `Write` that passed the NBIRTH check (`:665-667`) before the connection was lost is not stopped when `onConnectionLost` resets the NBIRTH flag (`:520`) or when `onConnect` resets the seq counter (`:479-481`). It can take seq 0 of the new connection before the NBIRTH does, so that the NBIRTH gets seq 1, and it can publish its DDATA before the NBIRTH. The specification test suite observed a `Write` in progress that published its DDATA on the new connection with seq 2, the next seq of the earlier connection's counter. It could not force the seq 0 case: between the seq reset and the NBIRTH's seq increment, `onConnect` can block only on the NBIRTH mutex. The only long holder of that mutex is the connect handler of an earlier connection, and paho releases it when the next connection starts, at the same time as the next `onConnect` starts (appendix, statement 8).

**OUT-BIRTH-04** The NBIRTH holds a payload timestamp, seq, the metric `bdSeq` (alias 0), the metric `Node Control/Rebirth` (Boolean, value false), and every configured metric with name, alias, datatype and a value or `is_null`.
- Status: Same as 2.2 and 3.0
- 2.2: p.58 §16.1
- 3.0: `topics-nbirth-timestamp`, `payloads-nbirth-timestamp`, `topics-nbirth-bdseq-included`, `payloads-nbirth-bdseq`, `topics-nbirth-rebirth-metric`, `payloads-nbirth-rebirth-req`, `operational-behavior-data-commands-rebirth-name`, `operational-behavior-data-commands-rebirth-datatype`, `operational-behavior-data-commands-rebirth-value`, `payloads-metric-datatype-req`, `payloads-alias-birth-requirement`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1154-1224`
- Note: values that cannot be encoded are OUT-VAL-02. The alias of the rebirth metric is OUT-BIRTH-05.

**OUT-BIRTH-05** The metric `Node Control/Rebirth` has alias 1 in the NBIRTH. The handling of an NCMD with alias 1 and no name is OUT-CMD-06.
- Status: Differs from 3.0 only
- 2.2: no rule; 2.2 lists `Node Control/Rebirth` as an optional NBIRTH metric (p.58 §16.1)
- 3.0: `operational-behavior-data-commands-rebirth-name-aliases`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1170-1178`

**OUT-BIRTH-06** The metrics `bdSeq` and `Node Control/Rebirth` carry no metric timestamp; every other birth metric carries the publish time.
- Status: Differs from 3.0 only
- 2.2: no rule; p.47 §15.1.2 defines the metric timestamp and does not require it
- 3.0: `payloads-name-birth-data-requirement`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1158-1178`, `:1553-1559`

**OUT-BIRTH-07** The NBIRTH lists every node-level metric the output will publish, because node-level data can only carry configured metrics.
- Status: Same as 2.2 and 3.0
- 2.2: p.58 §16.1; p.28 §9.1 allows new metrics with a new NBIRTH
- 3.0: `topics-nbirth-metric-reqs`, `operational-behavior-data-publish-nbirth`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1299-1313`, `sparkplug_plugin/format_converter.go:332-335`
- Note: a metric without a configured entry needs `location_path`, and `location_path` always yields a device ID. The output's own rebirth for new node-level metrics (`sparkplug_plugin/sparkplug_b_output.go:1367-1387`, `:1735-1765`) therefore cannot be reached. The specification test suite sent a node-level message, a message with `tag_name` and without `location_path`, new metrics on known and new devices, and with `identity.device_id` a new metric. None of them produced a second NBIRTH or the log line of that path.

**OUT-BIRTH-08** The first message for a device produces a DBIRTH on `spBv1.0/<group_id>/DBIRTH/<edge_node_id>/<device_id>` after the session's NBIRTH. The DBIRTH holds a payload timestamp, the next seq, every configured metric (values as in OUT-BIRTH-13) and every metric the device has sent, each with name, alias, datatype and metric timestamp. A dynamic metric of the message that triggers the DBIRTH carries that message's value. Every other dynamic metric of the device carries its last value of a device metric (section 2).
- Status: Same as 2.2 and 3.0
- 2.2: p.16 §7.3.1, p.59 §16.2
- 3.0: `topics-dbirth-topic`, `topics-dbirth-seq`, `topics-dbirth-timestamp`, `payloads-dbirth-timestamp`, `payloads-dbirth-seq`, `payloads-dbirth-seq-inc`, `message-flow-device-birth-publish-dbirth-topic`, `message-flow-device-birth-publish-dbirth-match-edge-node-topic`, `message-flow-device-birth-publish-dbirth-payload`, `message-flow-device-birth-publish-dbirth-payload-seq`, `message-flow-device-birth-publish-nbirth-wait`
- Code: `sparkplug_plugin/sparkplug_b_output.go:723-745`, `:887-921`, `:1027-1140`
- Note: configured metrics appear in every DBIRTH, whichever device they belong to (OUT-ALIAS-03). A metric of the device without a last value, which happens after a failed DATA publish, gets the value `nil`, which is encoded as the string `<nil>` for datatype String and as no value for every other datatype. The difference is counted under OUT-VAL-02. The DBIRTH of a rebirth is built differently (OUT-CMD-04, note).

**OUT-BIRTH-09** A new metric for a known device produces a new DBIRTH that lists every known metric of the device, before the DDATA that carries the new metric. If that DBIRTH publish fails, `Write` returns an error, and a retry of the same message publishes only the DDATA, whose new alias no DBIRTH of the device defined.
- Status: Differs from 2.2 and 3.0 (failure; see appendix, statement 3)
- 2.2: p.59 §16.2 ("The DBIRTH must include every metric the device will ever report on"); the retry case breaks it
- 3.0: `topics-dbirth-metric-reqs`, `operational-behavior-data-publish-dbirth`; the retry case breaks them
- Code: `sparkplug_plugin/sparkplug_b_output.go:726-745`, `:849-922`; the new name enters the device's metric list before the DBIRTH publish (`:866-871`), and `Write` returns before `markDeviceSeen` (`:738-742`)
- Note: the retry case was reproduced in review round 3 with a fake MQTT client that calls the output's `Write`, not against a broker. A publish fails when the MQTT client is not connected (paho `client.go:776-777`) or when its outbound queue blocks for 30 seconds (paho `client.go:819-826`).

**OUT-BIRTH-10** After a reconnect, the output publishes no DBIRTH for devices that got a DBIRTH before, so their next DDATA follows the NBIRTH without a DBIRTH.
- Status: Differs from 2.2 and 3.0 (see appendix, statement 12)
- 2.2: p.16 §7.3.1 (each device "will still need to provide this DBIRTH"), p.15 §7.1.2 (devices stay STALE until their DBIRTH); neither sentence says "must" or "should"
- 3.0: `payloads-dbirth-order`, `payloads-ddata-order`, `payloads-ndata-order`; chapter "Topics", section "Payload (NBIRTH)" (devices stay STALE until the DBIRTH of the new session)
- Code: `sparkplug_plugin/sparkplug_b_output.go:515-522`, `:818-828`
- Note: the record of devices that got a DBIRTH is cleared only by a rebirth request (`:607`).

**OUT-BIRTH-11** A device whose first message arrives mid-session gets its DBIRTH at that time, after DDATA of other devices.
- Status: Differs from 3.0 only (see appendix, statement 4)
- 2.2: no rule
- 3.0: `payloads-dbirth-order`
- Code: `sparkplug_plugin/sparkplug_b_output.go:728-745`

**OUT-BIRTH-12** NBIRTH and DBIRTH are published with QoS `mqtt.qos` (default 1) and retain true.
- Status: Differs from 3.0 only
- 2.2: no rule
- 3.0: `topics-nbirth-mqtt`, `topics-dbirth-mqtt`, `message-flow-edge-node-birth-publish-nbirth-qos`, `message-flow-edge-node-birth-publish-nbirth-retained`, `message-flow-device-birth-publish-dbirth-qos`, `message-flow-device-birth-publish-dbirth-retained`, `payloads-nbirth-qos`, `payloads-nbirth-retain`, `payloads-dbirth-qos`, `payloads-dbirth-retain`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1133`, `:1233`

**OUT-BIRTH-13** A configured metric in the NBIRTH or in a DBIRTH carries its last value of a configured metric (section 2): the value the output tried to publish under that metric name in a DATA message, from any device, or `is_null` before the first value. With `behavior.retain_last_values: false` (non-default setting), it is always `is_null`.
- Status: Differs from 2.2 and 3.0 (non-default setting)
- 2.2: p.58 §16.1, p.59 §16.2 ("The current value")
- 3.0: `operational-behavior-data-publish-nbirth-values`, `operational-behavior-data-publish-dbirth-values`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1046-1054`, `:1189-1197`, `:1442-1446`
- Note: the value is stored before the DATA publish (`:1442-1446`, `:1465`), so a value whose publish failed is still used in later births. The specification test suite observed this: after a failed NDATA publish, the NBIRTH of the reconnect carried the value of that NDATA. The DBIRTH that a pipeline message triggers (`:738`) is published before that message's DATA (`:748`), so it shows the configured metric's previous value; the value of that message follows in the DDATA. `behavior.retain_last_values` is read only for configured metrics (`:1046`, `:1189`). Dynamic metrics in a DBIRTH carry their last value of a device metric with either setting (`:887-921`, `:927-944`).

#### Data, sequence numbers and aliases

**OUT-DATA-01** A message with a device ID is published as DDATA on `spBv1.0/<group_id>/DDATA/<edge_node_id>/<device_id>`, a message without one as NDATA on `spBv1.0/<group_id>/NDATA/<edge_node_id>`, with a payload timestamp and the next seq of one counter shared by NBIRTH, DBIRTH, NDATA and DDATA that wraps from 255 to 0.
- Status: Differs from 2.2 and 3.0 (failure)
- 2.2: p.15 §7.2, p.16 §7.4, p.46 §15.1.1, p.59 §16.3, §16.4; the seq skip of the note breaks the rule that the seq is "one greater than the previous MQTT message from the EoN node" (p.59)
- 3.0: `topics-ndata-topic`, `topics-ddata-topic`, `topics-ndata-seq-num`, `topics-ddata-seq-num`, `topics-ndata-timestamp`, `topics-ddata-timestamp`, `payloads-ndata-timestamp`, `payloads-ndata-seq`, `payloads-ndata-seq-inc`, `payloads-ddata-timestamp`, `payloads-ddata-seq`, `payloads-ddata-seq-inc`, `payloads-sequence-num-always-included`, `payloads-sequence-num-incrementing`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1398-1458`
- Note: a birth or DATA message whose publish fails still takes a seq (`:1113-1119`, `:1212-1218`, `:1409-1415`), so the next published message skips one seq number and hosts see a gap. This is the difference; without a failed publish the output meets the rules. A reconnect resets the counter, so the skip reaches a host only when the publish fails while the connection stays up, for example when paho's outbound queue blocks for 30 seconds (paho `client.go:819-826`). Reproduced in review round 3 with a fake MQTT client.

**OUT-DATA-02** DATA metrics carry the alias and no name.
- Status: Same as 2.2 and 3.0
- 2.2: p.43 §14.2 proto comment ("should only be included on birth"), p.47 §15.1.2
- 3.0: `payloads-alias-data-cmd-requirement`, `payloads-name-requirement`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1432-1435`

**OUT-DATA-03** DATA metrics carry a datatype.
- Status: Differs from 3.0 only (SHOULD)
- 2.2: no rule
- 3.0: `payloads-metric-datatype-not-req`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1434`

**OUT-DATA-04** Every DATA metric carries a timestamp: the `timestamp_ms` field of the message payload when it is a JSON integer in the Int64 range, a Go `int`, `int64` or `float64` from Bloblang, or a string of decimal digits in the UInt64 range, otherwise the publish time. A JSON number with a fraction or an exponent, a JSON integer above the Int64 range, and a Go value of another numeric type such as `uint64`, `int32` or `float32`, fall back to the publish time. The value is not checked for range.
- Status: Same as 2.2 and 3.0 (see appendix, statement 24)
- 2.2: p.47 §15.1.2
- 3.0: `payloads-name-birth-data-requirement`, `payloads-metric-timestamp-in-UTC`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1439`, `:1518-1551`
- Note: a JSON integer is read with `json.Number.Int64` (`:1539-1542`) and a string with `strconv.ParseUint` (`:1535-1538`), so the digits `18446744073709551615` are taken as a string and fall back to the publish time as a JSON integer. A negative JSON integer becomes a very large timestamp, because it is converted to an unsigned integer. For a negative Go float, the Go specification leaves the result of the conversion to the platform (0 on arm64).

**OUT-DATA-05** The output publishes one DATA message for every pipeline message that yields at least one metric, also when the value did not change. A message that yields no metric is acknowledged without a publish. A message whose payload is not JSON makes `Write` return an error, so benthos does not acknowledge it.
- Status: Differs from 3.0 only (SHOULD)
- 2.2: no rule against publishing unchanged values. p.59 §16.3 and p.60 §16.4 require each DATA message to include the metrics that changed, and p.64 §17.3 and p.65 §17.4 say a change "should" produce a DATA message. The output meets both. p.15 §7.2 allows "Report by Exception (RBE) or time based reporting" for NDATA. p.16 §7.4 and p.25 §8.3 step 7 describe DDATA as report by exception, without "must" or "should".
- 3.0: `principles-rbe-recommended`, `operational-behavior-data-publish-nbirth-change`, `operational-behavior-data-publish-dbirth-change`; `topics-ndata-payload` and `topics-ddata-payload` are met, because every change is published
- Code: `sparkplug_plugin/sparkplug_b_output.go:662-759`, `:694-699`, `:701-720`, `:1245-1248`

**OUT-DATA-06** NDATA and DDATA are published with QoS `mqtt.qos` (default 1) and retain false.
- Status: Differs from 3.0 only
- 2.2: no rule
- 3.0: `topics-ndata-mqtt`, `topics-ddata-mqtt`, `payloads-ndata-qos`, `payloads-ddata-qos`. Retain false meets `payloads-ndata-retain` and `payloads-ddata-retain`.
- Code: `sparkplug_plugin/sparkplug_b_output.go:1465`

**OUT-DATA-07** A DATA message carries at most one value per metric name.
- Status: Same as 2.2 and 3.0
- 2.2: no rule
- 3.0: chapter "Operational Behavior", section "Data Publish" ("Multiple value changes for the same metric MAY be included in the same Sparkplug NDATA message as long as they have different timestamps", the same for DDATA; no tck-id). With one value per metric name, `operational-behavior-data-publish-nbirth-order` and `operational-behavior-data-publish-dbirth-order` are met.
- Code: `sparkplug_plugin/sparkplug_b_output.go:1417-1447`
- Note: with duplicate configured aliases (OUT-ALIAS-03), one DATA message can carry two values with the same alias, in random order (`:1420` iterates a Go map). The difference is counted under OUT-ALIAS-03. Two configured metrics with the same name are both listed in the births. In DATA, a metric of that name carries the value read from the `value_from` field of the first entry, with the alias and datatype of the last entry (`:341-372`, `:1324-1337`, `:1422-1423`). The specification test suite observed this with two entries named `level`: the NDATA carried one metric, with the alias of the second entry and the value of the field the first entry reads.

**OUT-DATA-08** The output publishes one DATA message per pipeline message and does not combine metrics of several pipeline messages into one DATA message.
- Status: Differs from 3.0 only (SHOULD)
- 2.2: no rule; p.16 §7.4 allows "one or more metric values"
- 3.0: chapter "Operational Behavior", section "Data Publish" ("NDATA messages SHOULD be aggregated to include multiple metrics", and the same for DDATA; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_output.go:662-759`

**OUT-ALIAS-01** Dynamic aliases start at the highest configured alias plus one. When no metric is configured, or every configured alias is 0, they start at 1. In that case the first dynamic metric gets alias 1, which `Node Control/Rebirth` already has. A configured alias of -1 becomes 2^64-1 (OUT-ALIAS-03), and the next dynamic alias then overflows to 0, the alias of `bdSeq`, when -1 is the last alias the loop reads. The loop reads the configured aliases in Go map order, so with -1 as the only configured alias this always happens. The specification test suite observed this with -1 as the only configured alias: the first dynamic metric got alias 0 in the DBIRTH and in the DDATA.
- Status: Differs from 2.2 and 3.0
- 2.2: p.47 §15.1.2
- 3.0: `payloads-alias-uniqueness`
- Code: `sparkplug_plugin/sparkplug_b_output.go:390-396`, `:1172`, `:1710-1719`

**OUT-ALIAS-02** The output assigns one alias per metric name, so the same metric name under two devices has the same alias.
- Status: Differs from 2.2 and 3.0
- 2.2: p.47 §15.1.2
- 3.0: `payloads-alias-uniqueness`
- Code: `sparkplug_plugin/sparkplug_b_output.go:184`, `:1079-1090`, `:1710-1719`

**OUT-ALIAS-03** The output accepts any configured alias, including 0, 1, duplicates and negative numbers, which it converts to unsigned 64-bit values near 2^64, and lists every configured metric with the same alias in the NBIRTH and in every DBIRTH.
- Status: Differs from 2.2 and 3.0 (non-default setting)
- 2.2: p.47 §15.1.2
- 3.0: `payloads-alias-uniqueness`
- Code: `sparkplug_plugin/sparkplug_b_output.go:341-372` (`uint64(alias)` at `:364`), `:1037-1058`, `:1180-1202`
- Note: the description of the `alias` field says "(1-65535)" (`:127`). The code does not check the range.

#### Deaths and offline handling

**OUT-DEATH-01** Without `identity.device_id`, on a clean shutdown, the output publishes an NDEATH on the topic of its Will. The payload is built at shutdown with the current bdSeq and the shutdown time, so after a rebirth request its bdSeq differs from the Will (OUT-SESS-07). The output waits up to 5 seconds for the publish to complete and then sends the MQTT DISCONNECT, whether or not the publish completed. With `identity.device_id`, see OUT-DEATH-06.
- Status: Same as 2.2 and 3.0
- 2.2: no rule; p.32 §11 describes a DISCONNECT without a death certificate
- 3.0: `operational-behavior-edge-node-intentional-disconnect-ndeath`, `operational-behavior-edge-node-intentional-disconnect-packet`, `payloads-ndeath-will-message-publisher`, `payloads-ndeath-will-message-publisher-disconnect-mqtt311`
- Code: `sparkplug_plugin/sparkplug_b_output.go:761-783`, `:992-1003`
- Note: the output discards the result of the 5-second wait. A publish that has not completed has no error (paho `token.go:110-114`), so the output logs `Published retained DEATH message before disconnect` and counts the NDEATH in `deaths_published` also when the publish did not complete (`:771-776`). The specification test suite withheld the acknowledgement of the NDEATH: the output sent the DISCONNECT 5.0 s after the NDEATH and logged that line. `Close` publishes the NDEATH also while paho reconnects, because `IsConnected` is true then (`:765`; paho `client.go:205-206`). A probe outside the suite stopped the output while paho reconnected: the output logged the same line, and no NDEATH from the output reached the broker.

**OUT-DEATH-02** The death message published on shutdown uses QoS `mqtt.qos` and retain true.
- Status: Not covered by Sparkplug
- 2.2: no rule
- 3.0: no rule for the published NDEATH; the rules for the Will are OUT-SESS-04
- Code: `sparkplug_plugin/sparkplug_b_output.go:766-770`
- Note: the code comment says the retained NDEATH clears the retained NBIRTH. MQTT stores one retained message per topic, and the death and birth messages have different topics, so the retained NBIRTH and every retained DBIRTH stay on the broker.

**OUT-DEATH-03** The NDEATH payload holds seq 0 and the single metric `bdSeq`. Its timestamp is OUT-DEATH-05.
- Status: Differs from 3.0 only
- 2.2: p.60 §16.8 (single metric). p.46 §15.1.1 asks for seq in every message, and the NDEATH example on p.67 §17.7 has none.
- 3.0: `topics-ndeath-payload`, `topics-ndeath-seq`, `payloads-ndeath-seq`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1002-1006`

**OUT-DEATH-04** Without `identity.device_id`, the output never publishes a DDEATH for a device. With `identity.device_id`, the DDEATH of that one device is the Will (OUT-SESS-03) and is also published on a clean shutdown (OUT-DEATH-06), with the NDEATH payload. That DDEATH uses QoS `mqtt.qos`, retain true and seq 0 (OUT-SESS-04, OUT-DEATH-02, OUT-DEATH-03), so it also breaks the QoS, retain and seq rules for DDEATH.
- Status: Differs from 2.2 and 3.0 (see appendix, statement 20)
- 2.2: p.16 §7.3.2 ("it is the responsibility of the EoN node to publish a DDEATH") and p.25 §8.3 step 8 ("requires that an DDEATH be published"), both counted as required (appendix, statement 20); p.60 §16.7; p.67 §17.8 ("should publish a DDEATH")
- 3.0: `operational-behavior-device-ddeath`, `topics-ddeath-topic`, `topics-ddeath-mqtt`, `topics-ddeath-seq-num`, `payloads-ddeath-timestamp`, `payloads-ddeath-seq`, `payloads-ddeath-seq-inc`, `payloads-ddeath-seq-number`
- Code: `sparkplug_plugin/sparkplug_b_output.go:986-988` builds the only DDEATH topic; the Will (OUT-SESS-03) and `:769-770` publish it

**OUT-DEATH-05** The NDEATH payload holds a payload timestamp. In the Will, it is the time of `Connect`. In the NDEATH published on a clean shutdown, it is the shutdown time.
- Status: Same as 2.2 and 3.0
- 2.2: no rule (p.60 §16.8, p.67 §17.7)
- 3.0: chapter "Payloads", section "NDEATH": an NDEATH "MAY include a timestamp", which "is typically set at the time of the MQTT CONNECT message" (no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_output.go:433`, `:769`, `:1003`
- Note: before review round 2 this behaviour was part of OUT-DEATH-03.

**OUT-DEATH-06** With `identity.device_id` set, on a clean shutdown the output publishes a DDEATH on the topic of its Will and no NDEATH, and then sends the MQTT DISCONNECT. The DDEATH carries the payload of OUT-DEATH-01.
- Status: Differs from 3.0 only (non-default setting)
- 2.2: no rule; p.32 §11 describes a DISCONNECT without a death certificate
- 3.0: `operational-behavior-edge-node-intentional-disconnect-ndeath`, `payloads-ndeath-will-message-publisher-disconnect-mqtt311`
- Code: `sparkplug_plugin/sparkplug_b_output.go:761-783`, `:984-988`
- Note: before review round 3 this behaviour was part of OUT-DEATH-01.

#### Commands and rebirth

**OUT-CMD-01** After every connect, the output subscribes to `spBv1.0/<group_id>/NCMD/<edge_node_id>` with QoS 1.
- Status: Same as 2.2 and 3.0
- 2.2: p.23 §8.2 step 3
- 3.0: `message-flow-edge-node-ncmd-subscribe`
- Code: `sparkplug_plugin/sparkplug_b_output.go:501-512`

**OUT-CMD-02** The output subscribes to NCMD after it has published the NBIRTH.
- Status: Differs from 3.0 only
- 2.2: no rule; p.23 §8.2 steps 3 and 4 describe the opposite order without "must" or "should"
- 3.0: chapter "Operational Behavior", section "Edge Node Session Establishment": "Prior to sending an NBIRTH message, the MQTT client associated with the Edge Node must subscribe to receive NCMD messages" (no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_output.go:492-512`

**OUT-CMD-03** The output does not subscribe to DCMD and ignores every NCMD metric other than `Node Control/Rebirth`, so hosts cannot write values.
- Status: Same as 2.2 and 3.0
- 2.2: p.23 §8.2 step 3
- 3.0: `message-flow-device-dcmd-subscribe` applies only "If the Device supports writing to outputs"; chapter "Operational Behavior", section "Commands" (an edge node "should be resilient to receiving metrics names that were not included in the NBIRTH message"; no tck-id), which the output meets by ignoring them
- Code: `sparkplug_plugin/sparkplug_b_output.go:557-585`

**OUT-CMD-04** Without `identity.device_id`, an NCMD with the metric `Node Control/Rebirth` set to true makes the output publish an NBIRTH and then the DBIRTH of every known device with its last values. With `identity.device_id`, see OUT-BIRTH-02.
- Status: Differs from 2.2 and 3.0 (failure)
- 2.2: p.58 §16.1, p.66 §17.5; p.59 §16.2 ("The DBIRTH must include every metric the device will ever report on"), which the left-out metrics of the note break
- 3.0: `operational-behavior-data-commands-rebirth-action-2`; `operational-behavior-data-publish-dbirth`, which the left-out metrics of the note break. The `nil` values of the note are counted under OUT-VAL-02.
- Code: `sparkplug_plugin/sparkplug_b_output.go:557-660`
- Note: the bdSeq change on rebirth is OUT-SESS-07, the seq of the NBIRTH is OUT-BIRTH-03. The DBIRTH of a rebirth lists the configured metrics and the device's metrics that have a last value of a device metric (section 2, `:628-643`). That value is stored only after a successful DATA publish (`:748-755`). A device metric without a last value, which happens after a failed DATA publish, is left out of the rebirth DBIRTH when another metric of the device has a last value. When no metric of the device has one, the rebirth DBIRTH lists all of them with `nil`, as the DBIRTH of OUT-BIRTH-08 does (`:639-643`, `:904-917`). The specification test suite observed both cases; a String metric without a last value had the value `<nil>`. The handler runs in paho's message callback and waits for each birth publish without a time limit (`:506`, `:1133-1134`, `:1233-1234`). A probe of the specification test suite, not kept in the suite, sent 40 rebirth requests at once with QoS 1. The output published the first rebirth NBIRTH and then no message for 30 s, and paho reported no lost connection. Two requests in a row did not have this effect.

**OUT-CMD-05** While the output handles a rebirth request, it keeps publishing DATA for incoming pipeline messages.
- Status: Differs from 3.0 only (timing; see appendix, statement 1)
- 2.2: no rule
- 3.0: `operational-behavior-data-commands-rebirth-action-1`
- Code: `sparkplug_plugin/sparkplug_b_output.go:525-660` runs on the MQTT client's callback, and `Write` (`:662-759`) does not wait for it. The pause flag in `:1389-1396` is set only by the unreachable path in `:1735-1765`.
- Note: the specification test suite held back the acknowledgement of the rebirth NBIRTH and observed a DDATA between the rebirth NBIRTH and the rebirth DBIRTH.

**OUT-CMD-06** The NCMD handler also accepts a metric with alias 1 and no name, with Boolean value true, as a rebirth request.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_output.go:565-571`
- Note: 3.0 requires a host to name the metric in a rebirth request (`operational-behavior-data-commands-ncmd-rebirth-name`, IN-CMD-01). Neither version has a rule for an edge node that receives one without a name. Before review round 2 this behaviour was part of OUT-BIRTH-05.

#### MQTT settings

The QoS, retain and clean session behaviour is part of the topics above: OUT-SESS-04, OUT-SESS-09, OUT-BIRTH-12, OUT-DATA-06, OUT-DEATH-02 and OUT-CMD-01.

#### Value types and conversion

**OUT-VAL-01** Each metric gets a valid Sparkplug datatype: the configured `type` (Double for a type name the output does not know), or a datatype inferred from the first value that produces the metric name. A JSON number becomes Int64 when its text has no `.` and Double otherwise. A Go integer from Bloblang becomes Int32 or Int64, an unsigned integer UInt32 or UInt64, a float Float or Double, a bool Boolean, and everything else String. The inferred datatype is kept for that metric name, for every device, until the process ends.
- Status: Same as 2.2 and 3.0
- 2.2: p.47 §15.1.2, p.51 §15.2.1
- 3.0: `payloads-metric-datatype-value-type`, `payloads-metric-datatype-value`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1474-1487`, `:1710-1723`, `sparkplug_plugin/sparkplug_b_core.go:878-906`

**OUT-VAL-02** A value that the output cannot encode for the metric's datatype is published with neither a value nor `is_null`, in births and in DATA. A metric without a value, such as a device metric without a last value in a DBIRTH (OUT-BIRTH-08, OUT-CMD-04), is published as the string `<nil>` when its datatype is String, instead of with `is_null`.
- Status: Differs from 2.2 and 3.0
- 2.2: p.47 §15.1.2, p.58 §16.1, p.59 §16.2
- 3.0: `topics-nbirth-metrics`, `topics-dbirth-metrics`, `operational-behavior-data-publish-nbirth-values`, `operational-behavior-data-publish-dbirth-values`; for DATA, chapter "Payloads", section "Metric", field `value`: "The value supplied with a metric MUST be one of the following types. Note if the metrics is_null flag is set to true the value can be omitted altogether" (no tck-id); this document reads it as: without is_null, a value is required. The status does not rest on this reading, because the tck-ids for births state it.
- Code: `sparkplug_plugin/sparkplug_b_output.go:1489-1516`, `:1561-1665`
- Note: the encoder accepts only these values; every other value is published without a value:
  - Int8, Int16, Int32: a Go `int`, `int32`, `int64` or `float64`, and a JSON number whose text is an integer in the Int64 range. Negative values are not accepted.
  - Int64: a Go `int`, `int64` or `float64`, and a JSON number whose text is an integer in the Int64 range. Negative values are not accepted.
  - UInt8, UInt16, UInt32, UInt64: no value, because the encoder has no case for these four datatypes.
  - Float, Double: a Go `int`, `float32` or `float64`, and a JSON number in the range of a 64-bit float.
  - Boolean: a Go `bool`, `string`, `int` or `float64`.
  - String: every value.
  - A configured metric whose `type` is not one of the twelve type names the output knows has datatype Double (OUT-VAL-01), but no value is accepted for it.
  - An accepted value outside the range of the datatype is published without a check. A JSON integer such as 5000000000 in an Int32 metric becomes 705032704, its value modulo 2^32, and 300 in an Int8 metric is published as 300. A Go `float64` with a fraction is truncated to an integer.
- Note: consequences of this list. A JSON number with a fraction, with an exponent such as `1e3`, or outside the Int64 range has no value in a metric of an integer datatype. A dynamic metric whose first value was a JSON integer has datatype Int64 for every device (OUT-VAL-01), so a later `20.5` is published without a value. A string or bool, such as `"12.5"` or `true`, has no value in a numeric metric, and a configured metric has datatype Double unless `type` says otherwise (`sparkplug_plugin/sparkplug_b_output.go:128-130`). A JSON number has no value in a Boolean metric. A configured metric whose value is JSON `null` gets the string `<nil>` as datatype String and no value as any other datatype. Part of this list was reproduced in review round 3 by calling `setMetricValue` directly. Neither 2.2 nor 3.0 says how a negative value is stored in the unsigned protobuf fields.

**OUT-VAL-03** The payload timestamps, and the metric timestamps that the output takes from its own clock, are UTC milliseconds since the Unix epoch. A DATA metric timestamp taken from `timestamp_ms` is the number the pipeline supplied (OUT-DATA-04).
- Status: Same as 2.2 and 3.0 (see appendix, statement 24)
- 2.2: p.46 §15.1.1, p.47 §15.1.2
- 3.0: `payloads-timestamp-in-UTC`, `payloads-metric-timestamp-in-UTC`
- Code: `sparkplug_plugin/sparkplug_b_output.go:1003`, `:1122`, `:1221`, `:1455`

#### Identifiers and topics

**OUT-ID-01** Topics have the form `spBv1.0/<group_id>/<message_type>/<edge_node_id>[/<device_id>]`, with a device ID only on DBIRTH, DDATA and DDEATH.
- Status: Same as 2.2 and 3.0
- 2.2: p.12 §6.1, §6.1.1
- 3.0: `topic-structure`, `topic-structure-namespace-a`, `topic-structure-namespace-device-id-associated-message-types`, `topic-structure-namespace-device-id-non-associated-message-types`, `intro-group-id-string`, `intro-edge-node-id-string`, `intro-device-id-string`
- Code: `sparkplug_plugin/sparkplug_b_output.go:986-990`, `:1033`, `:1147-1152`, `:1402-1407`

**OUT-ID-02** The output requires a non-empty edge node ID and a `group_id` field. It accepts an empty group ID, and it accepts `+`, `/` and `#` in the group ID, the edge node ID and the device ID, including a device ID derived from `location_path` for a message that carries configured metrics. A message whose metric is dynamic and whose `location_path` contains such a character yields no metric (OUT-UMH-01).
- Status: Differs from 2.2 and 3.0
- 2.2: p.12 §6.1.2, p.13 §6.1.4, §6.1.5; p.10 §4.1 (clients adhere to MQTT 3.1.1, whose §4.7.1 forbids `+` and `#` in topic names)
- 3.0: `intro-group-id-chars`, `intro-edge-node-id-chars`, `intro-device-id-chars`, `topic-structure-namespace-valid-group-id`, `topic-structure-namespace-valid-edge-node-id`, `topic-structure-namespace-valid-device-id`; chapter "Introduction", section "Sparkplug Edge Node" (an edge node is a "v3.1.1 or v5.0 compliant MQTT Client application")
- Code: `sparkplug_plugin/sparkplug_b_output.go:290-305`, `:796-816`
- Note: the output also accepts an empty group ID. The output then publishes on topics such as `spBv1.0//NBIRTH/<edge_node_id>`; the specification test suite observed this for NBIRTH, DBIRTH, DDATA and the NDEATH of a clean shutdown. Neither version has a rule against an empty ID, and `spBv1.0//NBIRTH/<edge_node_id>` is a valid MQTT topic name.

**OUT-ID-03** Metric names use `:` between the virtual path and the tag name (`motor:diagnostics:temperature`) instead of `/`.
- Status: Differs from 2.2 and 3.0 (SHOULD)
- 2.2: p.46 §15.1.2 ("should be represented as a slash delimited UTF-8 string")
- 3.0: chapter "Payloads", section "Metric", field `name`: names "should be represented as a forward-slash delimited UTF-8 string", and special characters including `:` and `.` "are discouraged" (no tck-id)
- Code: `sparkplug_plugin/format_converter.go:416-427`

**OUT-ID-04** The output does not prevent IDs or metric names that differ only in letter case.
- Status: Differs from 3.0 only (SHOULD)
- 2.2: no rule
- 3.0: `case-sensitivity-sparkplug-ids`, `case-sensitivity-metric-names`
- Code: no check exists in `sparkplug_plugin/sparkplug_b_output.go`

**OUT-ID-05** The device ID is the `location_path` metadata with dots replaced by colons, unless `identity.device_id` is set.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_output.go:785-816`
- Note: the mapping is not one-to-one. The `location_path` values `a.b` and `a:b` both give the device ID `a:b`, so their metrics are published as one device. A location path taken from a UMH topic cannot contain `:` (`pkg/umh/topic/uns_topic.go:58`). For a message whose metric is dynamic, the output applies the same check and drops the message (OUT-UMH-01). For a message that carries configured metrics, with or without `tag_name`, it does not check `location_path`, so `a.b` and `a:b` both give the device `a:b`. The device ID stays unique per edge node, so `topic-structure-namespace-unique-device-id` remains a deployment property.

**OUT-ID-06** The output does not prevent a metric name from also being used as the folder of another metric name.
- Status: Differs from 2.2 and 3.0 (SHOULD)
- 2.2: p.46 §15.1.2 ("across the infrastructure of MQTT publishers a defined folder should always remain a folder")
- 3.0: chapter "Payloads", section "Metric", field `name` (the same sentence; no tck-id)
- Code: no check exists in `sparkplug_plugin/sparkplug_b_output.go`; names are built in `sparkplug_plugin/format_converter.go:416-427`
- Note: a message with `tag_name: motor` and a message with `virtual_path: motor` and `tag_name: temperature` produce the metrics `motor` and `motor:temperature`. The output uses `:` as its folder separator (OUT-ID-03).

#### From UMH messages to Sparkplug metrics

**OUT-UMH-01** With `behavior.auto_extract_tag_name: true` (default), a message with `tag_name` metadata yields at most one metric. If a configured metric has the name in `tag_name`, its value comes from the configured `value_from` field, whatever `virtual_path` and `location_path` are, and the message yields no metric when that field is missing. Otherwise the metric is named from `virtual_path` and `tag_name`. Its value is the first field present in the order `value`, `val`, `data`, `measurement`, else the field named like `tag_name`, and when the payload is a bare JSON number, string or bool, the payload itself. That message yields no metric when the value is not a scalar, when `location_path` or `tag_name` is missing, or when `location_path`, `data_contract`, `virtual_path` and `tag_name` do not form a valid UMH topic. A valid UMH topic has only letters, digits, `.`, `_` and `-` in each part, no empty level, a first location level that does not start with `_`, and a data contract that starts with `_` and has more than one character; a missing `data_contract` defaults to `_historian`. Dots in `tag_name` become colons in the metric name, as dots in `virtual_path` do. A level of `location_path` after the first that starts with `_` is read as the data contract: the levels after it and the real data contract become part of the metric name, while the device ID keeps the whole `location_path`. So `location_path` `ent._x` with `tag_name` `t` gives the metric `_historian:t` on the device `ent:_x`. Any other message yields every configured metric whose `value_from` field it contains.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_output.go:1242-1342`, `:804-805`, `sparkplug_plugin/format_converter.go:252-368`, `:416-427`, `pkg/umh/topic/builder.go:418-437`, `pkg/umh/topic/uns_topic.go:58`, `:195-223`, `:279-291`, `:304-318`
- Note: review round 4 observed the `ent._x` case, a `tag_name` `a.b` that gave the metric `a:b`, and a `virtual_path` `_vp.x` with `tag_name` `u` that gave `_vp:x:u`, with a benthos binary against Mosquitto.
- Note: with `behavior.auto_extract_tag_name: false`, `tag_name` is ignored and every message is handled as one without `tag_name`.
- Note: a `tag_name` set to the empty string is treated in two ways, depending on how it was set. Benthos `MetaSet` deletes a key whose value is empty (benthos v4.84.0 `public/service/message.go:393-397`), so the message is handled as one without `tag_name`. A Bloblang `meta` assignment keeps the empty value (`internal/bloblang/mapping/assignment.go:116-120`), so the message has a `tag_name` and yields no metric. The specification test suite observed the second case.

### 5.2 Input (host application)

#### Session

**IN-SESS-01** The input holds one MQTT connection at a time and uses `mqtt.urls` as a failover list, as the output does (OUT-SESS-01), so a primary host is online on one broker only.
- Status: Differs from 2.2 and 3.0 (failure, non-default setting; see appendix, statement 19)
- 2.2: no rule for the failover (note); p.9 §3.7.1 ("the client does need to provide a unique Client ID", counted as required, appendix, statement 19) for the second client of the note
- 3.0: no rule for the failover (note); chapter "Introduction", section "Authentication" ("the client must provide a unique MQTT Client ID"; no tck-id) for the second client of the note
- Code: `sparkplug_plugin/sparkplug_b_core.go:986-988`
- Note: both versions describe a primary host that is connected to every broker (2.2 p.19 §8 item 2, p.30-31 §10; 3.0 chapter "Operational Behavior", section "Primary Host Application STATE in Multiple MQTT Server Topologies"), but neither states a rule for it. `operational-behavior-host-application-multi-server-timestamp` applies only "if the Host Application is connecting to more than one MQTT Server". With one connection, edge nodes that follow the multiple-broker rules (OUT-STATE-02) move to the one broker the primary host is on. The input's `Connect` has the same connect timeout as the output's, so it can also leave a second client with the same client ID connecting in the background (OUT-SESS-01, note; `sparkplug_plugin/sparkplug_b_input.go:539-548`). The specification test suite observed the takeovers for the input. The input's connect handler publishes through the client it is called with (`:578`), so the NBIRTH failure of OUT-SESS-01, note, has no counterpart in the input. The status counts the second client with the same client ID as the difference. Before review round 4 the status was "Not covered by Sparkplug", which describes the failover alone.

**IN-SESS-02** The input connects with the clean session flag from `mqtt.clean_session`, default true, and accepts false.
- Status: Differs from 3.0 only (non-default setting)
- 2.2: no rule
- 3.0: `message-flow-phid-sparkplug-clean-session-311`
- Code: `sparkplug_plugin/sparkplug_b_input.go:123-125`, `sparkplug_plugin/sparkplug_b_core.go:994`
- Note: with `clean_session: false`, messages that the broker queued while the input was stopped can arrive before the connect handler has subscribed, because paho runs the connect handler in its own goroutine (paho `client.go:634-635`) and adds a route for a topic only in `Subscribe` (paho `client.go:879`). paho then passes them to the default handler, which logs `Received message on unhandled topic` and drops them (`sparkplug_plugin/sparkplug_b_input.go:533-535`). After a reconnect of the same MQTT client, the routes of the earlier connection still apply. The specification test suite observed both cases. To force each case, it subscribed two groups and delayed the SUBACK of the first, so that a queued message of the second group arrived before the input had subscribed that group. In the reconnect case, the test declines unless the queued message arrived before the input subscribed the second group again.

**IN-SESS-03** After every connect, the input subscribes to `spBv1.0/<group>/#` for each group in `subscription.groups` (default `identity.group_id`; `+` means every group) with QoS `mqtt.qos`. In every role, the first subscription for which paho reports an error ends the connect handler, and the remaining groups stay unsubscribed until the next connect (IN-STATE-12). A subscription that the broker refuses with SUBACK return code 0x80 is logged as successful.
- Status: Differs from 3.0 only (failure)
- 2.2: no rule; p.21 §8.1 step 3 describes the subscription ("will issue an MQTT subscription") without "must" or "should"
- 3.0: `message-flow-phid-sparkplug-subscription` and `host-topic-phid-birth-sub-required` (the subscription to the group topics; the STATE part is IN-STATE-08); chapter "Operational Behavior", section "Host Application Session Establishment", step 2 ("Sparkplug Host Application MUST issue an MQTT subscription for the defined Sparkplug Topic Namespace"; no tck-id). The groups left unsubscribed after a failed subscription break these rules. With the group `#` they stay unsubscribed on every connect (IN-STATE-12).
- Code: `sparkplug_plugin/config.go:123-149`, `sparkplug_plugin/sparkplug_b_input.go:555-571`, `sparkplug_plugin/sparkplug_b_core.go:1079`; paho `net.go:209-216`

**IN-SESS-04** When the connection to the broker is lost, the input only logs it and emits nothing.
- Status: Differs from 3.0 only
- 2.2: no rule; p.21 §8.1 step 4 describes that metric data "will be updated to a STALE data quality", without "must" or "should"
- 3.0: chapter "Operational Behavior", section "Host Application Session Establishment": "All metric data ... MUST be updated to a STALE data quality if the Host Application loses connection to the MQTT Server" (no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_input.go:587-589`
- Note: after the reconnect, the input keeps its node states and its alias cache (`:555-585`). With clean session true, the broker drops the messages published during the outage, so a node that kept publishing shows a seq gap (IN-SEQ-02). The specification test suite observed this in the role `secondary_active`: after the reconnect the input resolved the alias from its cache, logged the gap with `expected 2, got 4` and sent a rebirth request.

**IN-SESS-05** The input buffers up to 1000 received messages and drops new messages while the buffer is full, counting them in `messages_dropped`.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_input.go:480`, `:618-628`
- Note: a dropped DATA message shows up as a seq gap (IN-SEQ-02). The specification test suite blocked the consumer and published 1200 NBIRTHs. The input dropped 198, counted them in `messages_dropped` and logged `Message buffer full, dropping message` 198 times. After the consumer was released, it emitted the other 1002: 1000 from the buffer and 2 that had already left it. Messages wait in the buffer longer when the input receives messages that produce no output message (IN-STATE-10, note).

**IN-SESS-06** The MQTT client ID is `mqtt.client_id`, default `benthos-sparkplug-input`, and the input does not make it unique.
- Status: Differs from 2.2 and 3.0 (see appendix, statement 19)
- 2.2: p.9 §3.7.1 ("the client does need to provide a unique Client ID", counted as required, appendix, statement 19)
- 3.0: chapter "Introduction", section "Authentication" ("the client must provide a unique MQTT Client ID"; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_input.go:98-100`, `sparkplug_plugin/sparkplug_b_core.go:991`
- Note: the difference appears only when two clients with the same client ID connect to one broker. MQTT 3.1.1 §3.1.4 then requires the broker to disconnect the client that was connected first. The Management Console template sets no `client_id` (section 3), so two bridges from that template on one broker use the same client ID.

#### Host state (STATE)

**IN-STATE-01** The primary host publishes STATE on `spBv1.0/STATE/<host_id>`, where the host ID is `identity.edge_node_id`.
- Status: Differs from 2.2 only (non-default setting)
- 2.2: p.17 §7.5, §7.5.1
- 3.0: `host-topic-phid-birth-topic`, `host-topic-phid-death-topic`, `operational-behavior-host-application-connect-will-topic`, `operational-behavior-host-application-connect-birth-topic`, `operational-behavior-host-application-death-topic`, `payloads-state-will-message`
- Code: `sparkplug_plugin/config.go:151-155`

**IN-STATE-02** The STATE Will payload is the text `OFFLINE`.
- Status: Differs from 3.0 only
- 2.2: p.17 §7.5.1, p.60 §16.9
- 3.0: `host-topic-phid-death-payload`, `host-topic-phid-death-payload-timestamp-connect`, `operational-behavior-host-application-connect-will-payload`, `operational-behavior-host-application-death-payload`, `payloads-state-will-message-payload`
- Code: `sparkplug_plugin/sparkplug_b_input.go:516-517`

**IN-STATE-03** On every connect the input registers the STATE Will with retain true and QoS `mqtt.qos` (default 1).
- Status: Differs from 2.2 and 3.0 (non-default setting)
- 2.2: p.17 §7.5.1, p.20 §8.1 step 1
- 3.0: `host-topic-phid-death-required`, `host-topic-phid-death-qos`, `host-topic-phid-death-retain`, `operational-behavior-host-application-connect-will`, `operational-behavior-host-application-connect-will-qos`, `operational-behavior-host-application-connect-will-retained`, `payloads-state-will-message-qos`, `payloads-state-will-message-retain`
- Code: `sparkplug_plugin/sparkplug_b_input.go:527-530`

**IN-STATE-04** The roles `secondary_passive` and `secondary_active` also register the retained `OFFLINE` Will, on `spBv1.0/STATE/<edge_node_id>`, or on `spBv1.0/STATE/` when `identity.edge_node_id` is empty. They never publish a STATE birth, and they publish no STATE death on a clean shutdown. In the role `secondary_active`, a rebirth request is therefore the first message the host publishes.
- Status: Differs from 2.2 and 3.0 (see appendix, statement 14)
- 2.2: p.26 §8.4 ("non-primary Client do NOT issue the STATE Birth/Death certificates"), counted as a definition of a non-primary client (appendix, statement 14)
- 3.0: `intro-sparkplug-host-state`, `components-ph-state`, `conformance-primary-host` (every host application publishes STATE birth and death), `operational-behavior-host-application-termination`; `host-topic-phid-birth-message`, `principles-birth-certificates-order`, `operational-behavior-host-application-connect-birth` (a birth is the first message of every host application). Chapter "Operational Behavior", section "Sparkplug Host Applications": "The only fundamental difference between a Primary Host Application MQTT Client and other Sparkplug Host Application MQTT Clients is that the Edge Nodes in the infrastructure know to make sure the Primary Host Application is online before publishing data."
- Code: `sparkplug_plugin/sparkplug_b_input.go:512-536`, `:1013`, `sparkplug_plugin/sparkplug_b_core.go:1004-1007`

**IN-STATE-05** After every connect, the primary host subscribes to its group topics (IN-SESS-03) and then publishes its STATE birth. The case of a failed subscription is IN-STATE-12. A rebirth request can be published before the STATE birth (note).
- Status: Differs from 2.2 and 3.0 (timing, non-default setting; see appendix, statement 5)
- 2.2: p.17 §7.5.1 (first message), p.30 §10; p.20-21 §8.1 steps 2 and 3 describe the opposite order without "must" or "should"
- 3.0: `host-topic-phid-birth-message`, `operational-behavior-host-application-connect-birth`, `operational-behavior-primary-application-state-with-multiple-servers-state`, `principles-birth-certificates-order`
- Code: `sparkplug_plugin/sparkplug_b_input.go:555-585`
- Note: a rebirth NCMD, triggered by a message that arrives between the subscription and the STATE birth, can be published before the STATE birth (see appendix, statement 5). After a reconnect, a rebirth request that paho stored during the outage (IN-SEQ-02) is sent while the connect handler runs, so it can also be published before the subscription and before the STATE birth (paho `client.go:345-346`, `:634-635`). `ReadBatch` publishes rebirth requests from its own goroutine (`sparkplug_plugin/sparkplug_b_input.go:1568-1569`). The specification test suite observed both. It forced the first by holding back the SUBACK. It forced the second by refusing reconnects for more than 5 seconds and holding back the SUBACK, and the stored request was published before the STATE birth. In each of three runs it was also published before the SUBSCRIBE; the test does not force that order.

**IN-STATE-06** The STATE birth payload is the text `ONLINE`.
- Status: Differs from 3.0 only (non-default setting)
- 2.2: p.17 §7.5.1, p.60 §16.9
- 3.0: `host-topic-phid-birth-payload`, `host-topic-phid-birth-payload-timestamp`, `message-flow-phid-sparkplug-state-publish-payload`, `message-flow-phid-sparkplug-state-publish-payload-timestamp`, `operational-behavior-host-application-connect-birth-payload`, `payloads-state-birth-payload`
- Code: `sparkplug_plugin/sparkplug_b_input.go:578`

**IN-STATE-07** The STATE birth is published with retain false and QoS `mqtt.qos`.
- Status: Differs from 2.2 and 3.0 (non-default setting)
- 2.2: p.17 §7.5.1
- 3.0: `host-topic-phid-birth-retain`, `host-topic-phid-birth-qos`, `operational-behavior-host-application-connect-birth-retained`, `operational-behavior-host-application-connect-birth-qos`, `payloads-state-birth`
- Code: `sparkplug_plugin/sparkplug_b_input.go:578`
- Note: only the primary role publishes a STATE birth. The QoS differs only with `mqtt.qos` 0 or 2. The retain flag differs in the primary role with every QoS. Because the Will is retained and the birth is not, the broker keeps a retained `OFFLINE` after an unclean stop even while the host runs again.

**IN-STATE-08** No role subscribes to its own STATE topic. The primary host also does not republish its birth when another client publishes `OFFLINE` there.
- Status: Differs from 3.0 only
- 2.2: no rule
- 3.0: `host-topic-phid-birth-sub-required`, `host-topic-phid-birth-required`, `payloads-state-subscribe`, `message-flow-phid-sparkplug-subscription`, `message-flow-phid-sparkplug-state-publish` (the STATE birth follows the STATE subscription), `message-flow-hid-sparkplug-state-message-delivered`
- Code: `sparkplug_plugin/config.go:123-136`, `sparkplug_plugin/sparkplug_b_core.go:358-361`
- Note: with `subscription.groups: ["+"]` the filter `spBv1.0/+/#` also matches `spBv1.0/STATE/<host_id>`, but the topic parser drops topics with fewer than four levels.

**IN-STATE-09** On a clean shutdown, the primary host publishes the text `OFFLINE` with QoS `mqtt.qos` and retain false. It waits up to 5 seconds for the publish to complete and then sends the MQTT DISCONNECT, whether or not the publish completed.
- Status: Differs from 3.0 only (non-default setting)
- 2.2: no rule
- 3.0: `operational-behavior-host-application-termination`, `operational-behavior-host-application-death-payload`, `operational-behavior-host-application-death-qos`, `operational-behavior-host-application-death-retained`, `host-topic-phid-death-payload-timestamp-disconnect-clean`, `operational-behavior-host-application-disconnect-intentional`
- Code: `sparkplug_plugin/sparkplug_b_input.go:1011-1020`
- Note: the specification test suite held back the acknowledgement of the `OFFLINE`. The DISCONNECT followed 5.00 s after the PUBLISH. With the acknowledgement delivered, it followed within 1 ms.

**IN-STATE-10** The input does not process STATE messages of other hosts: `spBv1.0/STATE/<id>` has three levels and is dropped by the topic parser, and `STATE/<id>` is outside the subscription.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_core.go:358-361`, `sparkplug_plugin/config.go:123-136`
- Note: `processStateMessage` (`sparkplug_plugin/sparkplug_b_input.go:936-1001`) is reached only by the topic `spBv1.0/<group>/STATE/<id>`, which Sparkplug does not define (IN-ID-01). A dropped STATE message delays the next message. For every received message that produces no output message, `ReadBatch` returns an empty batch (`sparkplug_plugin/sparkplug_b_input.go:645-648`), and Benthos waits before the next read. The wait grows from 100 ms to at most 1 s with each empty batch and resets after a non-empty one (benthos v4.84.0 `internal/component/input/async_reader.go:55-58`, `:203-221`). With `subscription.groups: ["+"]`, the input receives the retained STATE messages of every host on connect. The specification test suite observed an NBIRTH emitted 21 ms and 42 ms after it was published, and 2.26 s and 2.12 s after six STATE messages.

**IN-STATE-11** Every role uses `identity.edge_node_id` as host ID in the STATE Will topic. Only the primary role checks it, and only for being non-empty. No role checks it for `+`, `/` or `#`. With `+` or `#` the broker rejects the CONNECT, so the input never connects. With `/` the STATE topic gets additional levels.
- Status: Differs from 2.2 only
- 2.2: p.17 §7.5; p.10 §4.1 (clients adhere to MQTT 3.1.1)
- 3.0: no character rule for the host ID; chapter "Payloads", section "STATE" says it "can be any UTF-8 string", a permission that the input meets. `operational-behavior-host-application-host-id` requires uniqueness, which is a deployment property.
- Code: `sparkplug_plugin/config.go:115-119`, `sparkplug_plugin/sparkplug_b_input.go:516`, `:527`
- Note: MQTT 3.1.1 §4.7.1 forbids wildcard characters in a topic name, and the Will topic is a topic name. The specification test suite observed this in every role with `+` and with `#`. Mosquitto 2.1.4 closed each connection and logged `disconnected: bad socket read/write: Invalid input`, a line that names no client ID. The input logged `Failed to connect to sparkplug_b` and never subscribed. With `/`, the primary host published `ONLINE` on a four-level topic such as `spBv1.0/STATE/site/host`.

**IN-STATE-12** If paho reports an error for a subscription after a connect, the primary host stops the connect handler: the remaining groups are not subscribed, and no STATE birth is published on that connection. paho reports an error when the connection drops during the subscription and when the filter is invalid, such as for the group `#` (filter `spBv1.0/#/#`), which then fails on every connect. A refusal by the broker (SUBACK return code 0x80, for example from an ACL) is not reported: the input logs the subscription as successful and publishes the STATE birth. The groups subscribed before the failure stay subscribed, so a rebirth request (IN-DATA-03, IN-DATA-04) can be the first message the primary host publishes on that connection.
- Status: Differs from 2.2 and 3.0 (failure, non-default setting)
- 2.2: p.16 §7.5 (Birth/Death Certificates "that the SCADA/IIoT Host MQTT Client MUST publish when a new MQTT session is established"), p.17 §7.5.1 ("The first message a SCADA/IIoT MQTT Host MUST publish is a Birth Certificate")
- 3.0: `operational-behavior-host-application-connect-birth`, `operational-behavior-primary-application-state-with-multiple-servers-state`, `host-topic-phid-birth-message`
- Code: `sparkplug_plugin/sparkplug_b_input.go:564-584`, `sparkplug_plugin/sparkplug_b_core.go:1079`; paho `topic.go:81-82`, `net.go:209-216`, `client.go:846-866`
- Note: the specification test suite observed the `#` case on two connects: the group before `#` was subscribed, the group after it was not, no STATE birth was published, and a rebirth request was the first message the primary host published. It observed the SUBACK case with a SUBACK whose return code a proxy between the input and the broker had changed to 0x80; it did not use a broker ACL. Before review round 2 this behaviour was part of IN-STATE-05.

#### Births

**IN-BIRTH-01** For each NBIRTH and DBIRTH, the input emits one message per metric, except the metrics that IN-VAL-01 drops, creates or updates the node state record, and caches each metric's alias with its name and datatype under the device key (`group/edge_node` or `group/edge_node/device`).
- Status: Same as 2.2 and 3.0 (see appendix, statement 9)
- 2.2: p.15 §7.1.2, p.16 §7.3.1, p.47 §15.1.2
- 3.0: `payloads-alias-birth-requirement`
- Code: `sparkplug_plugin/sparkplug_b_input.go:698-705`, `:741-778`, `sparkplug_plugin/sparkplug_b_core.go:210-242`
- Note: both versions say a host "should" set the node and the device online with a date and time on NBIRTH and DBIRTH (2.2 p.15 §7.1.2, p.16 §7.3.1; 3.0 chapter "Topics", sections "Birth Message (NBIRTH)" and "Birth Message (DBIRTH)"). The input sets an internal online flag that nothing reads. Consumers see the birth metric messages with `spb_message_type`, but no online event that corresponds to the `DeviceOffline` event.

**IN-BIRTH-02** A new NBIRTH or DBIRTH adds its aliases to the cache of its device key and overwrites aliases with the same number, but removes none. An alias that the new birth no longer lists keeps resolving to its old name. An NBIRTH leaves the alias caches of the node's devices unchanged.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_core.go:210-242`, `sparkplug_plugin/sparkplug_b_input.go:741-778`
- Note: 2.2 p.15 §7.1.2 says devices stay stale until their DBIRTH. It sets no rule for the alias cache.

**IN-BIRTH-03** The input stores the bdSeq of a birth message only when the node already has a node state record, the payload has a timestamp and the value is not 0. It adds the stored value, or 0 when none is stored, as `spb_bdseq` metadata to every metric message.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_input.go:750-771`, `:1197-1203`
- Note: any earlier message of the node creates the node state record (`:764-770`, `:802`, `:851`, `:906`). An NBIRTH that is the node's first message therefore leaves `spb_bdseq` at 0. An NBIRTH with bdSeq 0, which the output sends after every restart (OUT-SESS-05), keeps the bdSeq of the previous session. IN-DEATH-03 depends on this value. A DBIRTH with a `bdSeq` metric also sets the stored bdSeq, because the check runs for every birth message (`:698-705`, `:754-763`); the specification test suite observed `spb_bdseq` 8 after a DBIRTH with bdSeq 8.

#### Data, sequence numbers and aliases

**IN-DATA-01** For NDATA and DDATA, the input restores each metric's name and datatype from the alias cache of the same device key and emits one message per metric, except the metrics that IN-VAL-01 drops.
- Status: Same as 2.2 and 3.0
- 2.2: p.47 §15.1.2
- 3.0: `payloads-alias-data-cmd-requirement`
- Code: `sparkplug_plugin/sparkplug_b_core.go:251-315`, `sparkplug_plugin/sparkplug_b_input.go:786-839`, `:1061-1096`

**IN-DATA-02** The input treats alias 0 as "no alias": it never caches alias 0 from a birth and never resolves it in DATA.
- Status: Differs from 2.2 and 3.0 (see appendix, statement 23)
- 2.2: p.47 §15.1.2 ("This is an unsigned 64-bit integer representing an optional alias"; no value is reserved), read as a rule that a host resolves every alias value (appendix, statement 23)
- 3.0: chapter "Payloads", section "Metric", field `alias` (the same sentence, no keyword; no value is reserved), read in the same way (appendix, statement 23). `payloads-alias-data-cmd-requirement` is a rule for the sender of DATA and commands.
- Code: `sparkplug_plugin/sparkplug_b_core.go:230`, `:285-293`, `sparkplug_plugin/sparkplug_b_input.go:1075`
- Note: a metric with alias 0 and no name is emitted with the name `alias_0` and does not trigger a rebirth request.

**IN-DATA-03** An NDATA or DDATA metric without a name whose alias is neither 0 nor in the cache is emitted with the name `alias_<n>`, and the roles `secondary_active` and `primary` send a rebirth request for the node, independent of `request_birth_on_connect`. No request is sent within the throttle window, for empty IDs or IDs with whitespace, or before the first connect (IN-SEQ-02). A DATA metric with a name and an unknown alias is emitted under its name and triggers no rebirth request. In NCMD and DCMD, an unknown alias also gives `alias_<n>`, without a rebirth request.
- Status: Same as 2.2 and 3.0
- 2.2: p.66 §17.5 (a rebirth "can be requested")
- 3.0: chapter "Operational Behavior", section "Sparkplug Host Application Receive Data", list of "other reasons a Host Application may send" a rebirth request (lowercase "may"; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_input.go:836-838`, `:924-927`, `:1075-1081`, `:1158-1165`
- Note: the specification test suite observed the cases with a name and an unknown alias in DATA, and with an unknown alias in NCMD and DCMD, in the role `secondary_active`.

**IN-DATA-04** DATA from a node without a node state record is emitted, and the roles `secondary_active` and `primary` send a rebirth request when `request_birth_on_connect` is true (default). No request is sent within the throttle window, for empty IDs or IDs with whitespace, or before the first connect (IN-SEQ-02).
- Status: Same as 2.2 and 3.0
- 2.2: no rule
- 3.0: chapter "Operational Behavior", section "Sparkplug Host Application Receive Data", list of "other reasons a Host Application may send" a rebirth request (lowercase "may"; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_input.go:305-319`, `:830-832`, `:1476-1480`
- Note: any earlier message of the node creates the node state record, so no IN-DATA-04 rebirth request follows. A record that a death or command message created holds seq 0 (`:851-854`, `:906-909`). The next NDATA or DDATA with a seq other than 1 is then a seq gap, and the roles `secondary_active` and `primary` send a rebirth request under IN-SEQ-02, also with `request_birth_on_connect: false` (`:322`, `:1476`). Observed in review round 2.

**IN-DATA-05** When a metric has the `is_historical` field, the input passes its value on as `spb_is_historical` metadata (`true` or `false`). Historical values are emitted like current ones.
- Status: Differs from 2.2 and 3.0 (SHOULD; see appendix, statement 13)
- 2.2: p.47 §15.1.2 `is_historical` ("This flag denotes that the message should not be considered a real time/current value"), p.44 §14.2 proto comment ("If this is historical data and should not update real time tag")
- 3.0: chapter "Payloads", section "Metric", field `is_historical` (the same sentence; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_input.go:1193-1195`
- Note: the input passes the flag on, so a consumer can act on it. The Management Console template writes every birth and DATA metric with `data_contract` `_historian` and does not read `spb_is_historical`. A run of the template's tag processor at `a8fb50d292` observed this: a metric with `is_historical` true was written to `umh.v1.<location>._historian.<tag>`, like a current one.

**IN-DATA-06** The input ignores the `is_transient` flag: it neither drops transient metrics nor passes the flag on as metadata.
- Status: Differs from 2.2 and 3.0 (SHOULD; see appendix, statement 13)
- 2.2: p.47 §15.1.2 `is_transient` ("Transient metrics can be considered those that are of interest to a back-end application(s) but shouldn't be stored in a historian"), p.44 §14.2 proto comment ("Tells consuming clients such as MQTT Engine to not store this as a tag")
- 3.0: chapter "Payloads", section "Metric", field `is_transient` ("should not be stored in a historian"; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_input.go:1193-1195` handles only `is_historical`

**IN-DATA-07** Each emitted metric carries the metric timestamp, or the payload timestamp when the metric has none, as `spb_timestamp` metadata. When neither is set, `spb_timestamp` is absent.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_input.go:1121-1129`, `:1180-1182`
- Note: before review round 2 this behaviour was part of IN-DATA-05.

**IN-SEQ-01** The input checks seq only on NDATA and DDATA, against the last seq of the same edge node; NBIRTH and DBIRTH set that reference without a check, and a missing seq counts as 0.
- Status: Differs from 3.0 only (see appendix, statement 21)
- 2.2: p.46 §15.1.1 states the edge node's rule; it has no host rule
- 3.0: chapter "Operational Behavior", section "Sparkplug Host Application Message Ordering": "Sparkplug Host Applications are required to validate the order of messages" of NBIRTH, DBIRTH, NDATA and DDATA (no tck-id), counted as required (appendix, statement 21)
- Code: `sparkplug_plugin/sparkplug_b_input.go:750-771`, `:786-802`, `:305-333`, `:1583-1606`

**IN-SEQ-02** On a seq gap, the roles `secondary_active` and `primary` send a rebirth request at once, and the out-of-order message is still emitted. Rebirth requests are limited to one per node per `birth_request_throttle` (default 1 s), shared by the three reasons of IN-DATA-03, IN-DATA-04 and IN-SEQ-02. The input sends no rebirth request to a node whose group ID or edge node ID is empty, contains a space, or starts or ends with a whitespace character such as a tab, and none before its first connect or after `Close`. While paho reconnects after a lost connection, the input still hands each request to paho: with `mqtt.qos` 0 paho discards it, and with QoS 1 or 2 paho stores it and publishes it after the reconnect.
- Status: Differs from 3.0 only (SHOULD; see appendix, statement 18)
- 2.2: p.66 §17.5 (a rebirth "can be requested")
- 3.0: `operational-behavior-host-reordering-param`; chapter "Operational Behavior", section "Sparkplug Host Application Message Ordering": "It is the responsibility of the Sparkplug Host Application to ensure that all messages arrive within a 'Reorder Timeout'", and at a gap a reorder timer "SHOULD be started" (no tck-id; appendix, statement 18). Section "Sparkplug Host Application Receive Data": a host "MAY send Node Control/Rebirth NCMD messages if messages arrive out of sequence order and can not be reordered within the sequence reordering timeout" (no tck-id). Chapter "Payloads", section "NCMD": a rebirth "can be requested if a Host Application gets an out of order seq number" (no tck-id). `operational-behavior-host-reordering-start`, `operational-behavior-host-reordering-rebirth` and `operational-behavior-host-reordering-success` apply only with a configured reorder timeout, which the input does not have.
- Code: `sparkplug_plugin/sparkplug_b_input.go:815-835`, `:1433-1493`, `:1506-1535` (the empty and whitespace check at `:1519-1535`); paho `client.go:205-206` (`IsConnected` is true while paho reconnects), `:779-782` (QoS 0 discarded), `:809-814` (QoS 1 and 2 stored)
- Note: 3.0 `intro-group-id-chars`, `intro-edge-node-id-chars` and `topic-structure-namespace-valid-edge-node-id` allow spaces in IDs, so `Line 1` is a valid 3.0 edge node ID. 2.2 p.12 §6.1.2 and p.13 §6.1.4 say "alphanumeric", which read literally excludes a space. The counters `discovery_rebirths`, `sequence_gap_rebirths` and `alias_rebirths` are incremented, and the throttle window starts, also when no request is sent: before the first connect, for an empty ID or an ID with whitespace, and when the publish fails or times out (`:1448`, `:1495-1535`, `:1570-1577`). `rebirths_requested` counts each request that paho accepted without error within 5 seconds (`:1579`), including a QoS 0 request that paho discarded while reconnecting. A QoS 1 or 2 request stored during a reconnect of more than 5 seconds is logged as "Timed out publishing" and still published after the reconnect. The specification test suite observed the reconnect cases. With QoS 0, no request reached the broker, and `rebirths_requested` and `sequence_gap_rebirths` were 1. With QoS 1, the input logged the timeout, `rebirths_requested` stayed 0, `sequence_gap_rebirths` was 1, and the request was published after the reconnect. The suite observed the whitespace gate for `Line 1` and ` leading`. An empty ID arrives on a topic such as `spBv1.0/<group>/NDATA/`, which the topic parser accepts with an empty edge node ID (`sparkplug_plugin/sparkplug_b_core.go:359`, `:370`). It could not send a topic with a tab: Mosquitto 2.1.4 disconnected the publisher with `disconnected: malformed packet`, which MQTT 3.1.1 §1.5.3 allows for the code points U+0001 to U+001F.

**IN-SEQ-03** A DDEATH does not update the node's last seq. When the edge node gives the DDEATH the next seq, as both versions require, the next NDATA or DDATA of that node therefore counts as a seq gap.
- Status: Differs from 3.0 only (see appendix, statements 15 and 21)
- 2.2: no host rule; p.60 §16.7 and p.67 §17.8 require the edge node to put a seq in DDEATH "so the backend application can ensure order of messages"
- 3.0: chapter "Operational Behavior", section "Sparkplug Host Application Message Ordering" (hosts "are required to validate the order", counted as required, appendix, statement 21; no tck-id), with `topics-ddeath-seq-num` and `payloads-ddeath-seq-number` (a DDEATH takes the next seq of the edge node)
- Code: `sparkplug_plugin/sparkplug_b_input.go:841-893` (no seq update), `:786-802`
- Note: neither version has a host rule for the DDEATH seq. The status follows from the host's duty to validate the order together with the edge node's rule that a DDEATH takes the next seq.

#### Deaths and offline handling

**IN-DEATH-01** For every NDEATH with a decodable payload, the input emits one `DeviceOffline` event for the node, stamped with the time the input processes the message, also for a node it has never seen.
- Status: Same as 2.2 and 3.0 (see appendix, statement 22)
- 2.2: p.15 §7.1.1 ("should note the time stamp when the NDEATH message was received"), p.23 §8.2 step 5
- 3.0: `operational-behavior-edge-node-termination-host-action-ndeath-node-offline`; chapter "Operational Behavior", section "Edge Node Session Termination" ("the timestamp associated with NDEATH events must use the timestamp of receipt on the Sparkplug Host Application"; no tck-id). The status counts the processing time as the receive time (appendix, statement 22).
- Code: `sparkplug_plugin/sparkplug_b_input.go:679-683`, `:712-718`, `:1239-1280`
- Note: the input processes a message when `ReadBatch` takes it from the buffer of IN-SESS-05 (`:637-639`), which can be later than its arrival from the broker. The specification test suite kept an NDEATH in the buffer behind a blocked consumer for 2 s: the event's `timestamp_ms` was later than the release of the consumer. It observed the same for a DDEATH (IN-DEATH-05).

**IN-DEATH-02** An NDEATH emits no offline event for the devices of that node.
- Status: Differs from 3.0 only
- 2.2: no rule for devices
- 3.0: `operational-behavior-edge-node-termination-host-action-ndeath-devices-offline`
- Code: `sparkplug_plugin/sparkplug_b_input.go:712-718`

**IN-DEATH-03** The input emits the `DeviceOffline` event also for an NDEATH whose bdSeq does not match the current session, such as a late Will of an earlier session or a duplicate NDEATH.
- Status: Differs from 3.0 only
- 2.2: no host rule; p.58 §16.1 and p.67 §17.7 state that bdSeq lets hosts correlate NBIRTH and NDEATH
- 3.0: chapter "Payloads", section "NDEATH": "the bdSeq number used in the NBIRTH and NDEATH messages MUST be used to determine that an NDEATH matches a prior NBIRTH", and hosts "SHOULD NOT use" the NDEATH timestamp to find the matching NBIRTH, which the input meets; chapter "Operational Behavior", section "Edge Node Session Termination": a Will with a duplicate bdSeq "MUST be ignored"; chapter "Operational Behavior", section "Edge Node Session Establishment": the Primary Host Application "should" set the node offline on an NDEATH "with a bdSeq number metric that matches"; chapter "Topics", section "Death Message (NDEATH)": any Host Application "should" set the metrics STALE on an NDEATH whose bdSeq matches; no tck-id
- Code: `sparkplug_plugin/sparkplug_b_input.go:712-718`, `:859-879`
- Note: the bdSeq check returns early and logs "Ignoring stale NDEATH", but it only skips an update of an internal flag that nothing reads. The event is created afterwards in any case. Because the first NBIRTH of a node stores no bdSeq (IN-BIRTH-03), the warning is also logged for the matching NDEATH of the current session when its bdSeq is not 0 (`:874`).

**IN-DEATH-04** After an NDEATH or a DDEATH, the input marks no metric as stale and emits no event per metric.
- Status: Differs from 2.2 and 3.0 (SHOULD in 2.2)
- 2.2: p.15 §7.1.1, p.16 §7.3.2, p.23 §8.2 step 5, p.25 §8.3 step 8
- 3.0: `operational-behavior-edge-node-termination-host-action-ndeath-node-tags-stale`, `operational-behavior-edge-node-termination-host-action-ndeath-devices-tags-stale`, `operational-behavior-edge-node-termination-host-action-ddeath-devices-tags-stale`
- Code: `sparkplug_plugin/sparkplug_b_input.go:841-893`, `:1239-1280`

**IN-DEATH-05** For every DDEATH with a decodable payload, the input emits one `DeviceOffline` event for the device, stamped with the time the input processes the message.
- Status: Differs from 3.0 only (see appendix, statement 22)
- 2.2: p.16 §7.3.2 ("should note the time stamp when the DDEATH message was received")
- 3.0: `operational-behavior-edge-node-termination-host-action-ddeath-devices-offline` (the DDEATH payload timestamp), and chapter "Operational Behavior", section "Device Session Termination" (the DDEATH payload timestamp "must be used"). Chapter "Topics", section "Death Message (DDEATH)" says hosts "should note the timestamp when the DDEATH message was received", like 2.2.
- Code: `sparkplug_plugin/sparkplug_b_input.go:679-683`, `:1239-1252`
- Note: the status counts the processing time as the receive time of 2.2 p.16 §7.3.2 (appendix, statement 22). With a full buffer (IN-SESS-05, IN-DEATH-01 note) the two differ.

#### Commands and rebirth

**IN-CMD-01** A rebirth request is an NCMD on `spBv1.0/<group_id>/NCMD/<edge_node_id>` with a payload timestamp, no seq, and one metric named `Node Control/Rebirth` with Boolean value true, without alias and without metric timestamp.
- Status: Same as 2.2 and 3.0 (see appendix, statement 17)
- 2.2: p.17 §7.6, p.60 §16.5, p.66 §17.5. p.46 §15.1.1 asks for a seq in "every Sparkplug™ MQTT message". This document reads it as a rule for the messages of an edge node, because p.60 §16.5 lists no seq for NCMD and the NCMD example on p.66 has none (appendix, statement 17).
- 3.0: `topics-ncmd-topic`, `topics-ncmd-timestamp`, `topics-ncmd-payload`, `payloads-ncmd-timestamp`, `payloads-ncmd-seq`, `payloads-ncmd-retain`, `operational-behavior-data-commands-ncmd-rebirth-verb`, `operational-behavior-data-commands-ncmd-rebirth-name`, `operational-behavior-data-commands-ncmd-rebirth-value`, `operational-behavior-data-commands-ncmd-verb`, `operational-behavior-data-commands-ncmd-metric-name`, `operational-behavior-data-commands-ncmd-metric-value`, `payloads-name-cmd-requirement`
- Code: `sparkplug_plugin/sparkplug_b_input.go:1537-1566`
- Note: `payloads-alias-data-cmd-requirement` asks NCMD metrics to carry only an alias when aliases are used. For the rebirth request, `operational-behavior-data-commands-ncmd-rebirth-name` requires the name. `operational-behavior-data-commands-rebirth-name-aliases` forbids an alias for the rebirth metric in the edge node's NBIRTH, so a host has no alias to send. The input sends the name without an alias.

**IN-CMD-02** The rebirth metric carries the datatype Boolean.
- Status: Differs from 3.0 only (SHOULD, non-default setting)
- 2.2: no rule; the example on p.66 §17.5 carries a datatype
- 3.0: `payloads-metric-datatype-not-req`; the NCMD example in chapter "Payloads" also carries a datatype
- Code: `sparkplug_plugin/sparkplug_b_input.go:1547-1553`

**IN-CMD-03** The rebirth NCMD is published with QoS `mqtt.qos` (default 1) and retain false.
- Status: Differs from 3.0 only (non-default setting)
- 2.2: no rule
- 3.0: `topics-ncmd-mqtt`, `payloads-ncmd-qos`
- Code: `sparkplug_plugin/sparkplug_b_input.go:1566`

**IN-CMD-04** The roles `secondary_active` and `primary` send rebirth requests, and `secondary_passive` sends none.
- Status: Differs from 3.0 only (SHOULD, non-default setting; see appendix, statement 10)
- 2.2: no rule for NCMD. p.19 §8 item 1 limits commands "to end devices" to the primary ("Only the Host Primary Application(s) should have the permission to issue commands to end devices"), and p.28 §9.1 allows NCMD from "all MQTT Clients in the system (to the level of permission and application)".
- 3.0: chapter "Operational Behavior", introduction, item 1: "Only the Primary Host Application should have the permission to issue commands to Edge Nodes" (no tck-id). Sections "Sparkplug Host Applications", "Edge Node NDATA and NCMD Messages" and "Commands" of the same chapter allow any host application to send commands, and the last two leave the restriction to ACLs (appendix, statement 10).
- Code: `sparkplug_plugin/sparkplug_b_input.go:1469-1480`

**IN-CMD-05** NCMD and DCMD messages that match the subscription, including the rebirth requests the input sends itself, are emitted as one message per metric with UMH metadata, except the metrics that IN-VAL-01 drops. A rebirth request becomes a message with `umh_virtual_path` `Node_Control` and `umh_tag_name` `Rebirth` under the edge node's location path.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_input.go:719-721`, `:895-934`, `:1540`, `sparkplug_plugin/config.go:129`
- Note: MQTT 3.1.1 has no option that stops a client from receiving its own messages. An NCMD for an unknown node also creates a node state record for that node (`:903-910`).

#### MQTT settings

The QoS, retain and clean session behaviour is part of the topics above: IN-SESS-02, IN-SESS-03, IN-STATE-03, IN-STATE-07, IN-STATE-09 and IN-CMD-03.

#### Value types and conversion

**IN-VAL-01** The input reads Int8, Int16, Int32 and Int64 values as two's complement from the unsigned protobuf fields when the metric carries its datatype, or when its alias resolves to a birth metric that has one (IN-DATA-01). Otherwise it emits the unsigned value: a DATA metric with a name, no alias and no datatype that carries Int32 -5 is emitted as 4294967291. It emits UInt8 to UInt64, Float, Double, Boolean, String, Text, UUID and DateTime values as they are, and Bytes, File and every array datatype as base64 of the raw bytes. It emits `null` for `is_null`, omits `value` for a metric without a value, and emits `null` with `umh_conversion_status: failed_unsupported_type` for DataSet, Template and extension values. A Float or Double metric whose value is NaN, +Inf or -Inf is not emitted: the input logs `Failed to marshal metric value` and counts it in no metric.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_input.go:1133-1136`, `:1282-1330`, `:1747-1759`, `:1812-1840`, `sparkplug_plugin/sparkplug_b_core.go:285-305`
- Note: neither version says how a negative value is stored in the unsigned fields. The 3.0 array datatypes are carried in the bytes field, so the input does not decode them.
- Note: a DataSet, Template or extension metric is emitted with the value `null`, although it is counted in `unsupported_value_drops` and the warning for its name says that its values are dropped (`:1647-1650`, `:1761-1778`). The specification test suite observed the emitted `null` and the status for all three types. A NaN or infinite value is counted in none of `messages_errored`, `unsupported_value_drops` and `messages_dropped`.

#### Identifiers and topics

**IN-ID-01** The input accepts topics in the namespace `spBv1.0` with at least four levels and a known message type, and it ignores the levels after the fifth. It ignores every other topic. It drops a message whose payload is not a valid Sparkplug protobuf, counts it in `messages_errored`, and sends no rebirth request for it. It also accepts a topic `spBv1.0/<group>/STATE/<id>`, which Sparkplug does not define: it reads the payload as text and emits one JSON message `{"event":"StateChange", ...}` with the metadata `spb_state` and `event_type: state_change`. It also creates the node state record of `<group>/<id>` with seq 0 when none exists (`sparkplug_plugin/sparkplug_b_input.go:946-954`).
- Status: Same as 2.2 and 3.0
- 2.2: p.12 §6.1
- 3.0: `topic-structure`, `topic-structure-namespace-a`; chapter "Operational Behavior", section "Sparkplug Host Application Receive Data" (a host "MAY send Node Control/Rebirth NCMD messages if malformed payloads arrive"; no tck-id)
- Code: `sparkplug_plugin/sparkplug_b_core.go:113-130`, `:353-383`, `sparkplug_plugin/sparkplug_b_input.go:659-672`, `:679-683`, `:936-1001`
- Note: the specification test suite observed the `StateChange` event and the node state record: after the STATE message, an NDATA of that node with seq 1 triggered no rebirth request, and one with seq 5 triggered a seq gap rebirth request.

#### From Sparkplug metrics to UMH messages

**IN-UMH-01** Each metric message with a value the input can extract gets UMH metadata. `umh_location_path` is the device ID with colons replaced by dots. For node-level metrics it is the edge node ID. For device metrics with `include_edge_node_in_location: true` it is the edge node ID, a dot, and the converted device ID. `umh_tag_name` is the part of the metric name after its last `:`, `/` or `.`, whichever comes last. `umh_virtual_path` is the part before it, with every `:` and `/` replaced by a dot. `umh_data_contract` is `_raw`.
- Status: Not covered by Sparkplug
- Code: `sparkplug_plugin/sparkplug_b_input.go:1608-1745`, `sparkplug_plugin/format_converter.go:90-126`, `:213-247`, `:442-491`
- Note: leading and trailing `/`, `:` and `.` are trimmed from the metric name first. The location path, the virtual path and the tag name are then sanitized: `/` and `:` become `.`, every character other than a letter, a digit, `.`, `_` or `-` becomes `_`, repeated dots collapse to one, and leading and trailing dots are removed. A metric with `is_null`, without a value, or with a DataSet, Template or extension value gets no `umh_*` path metadata, only `umh_conversion_status` (`failed_no_value` or `failed_unsupported_type`). A DDATA without a device ID gets `umh_conversion_status: skipped_insufficient_data` (`sparkplug_plugin/sparkplug_b_input.go:1634`). A DBIRTH or DCMD without a device ID, on a topic such as `spBv1.0/<group>/DBIRTH/<edge_node>`, is converted like a node-level metric: its location path and its `spb_device_id` are the edge node ID (`:1665-1673`). When the UMH topic cannot be built, the message gets `umh_conversion_status: failed`, the reason in `umh_conversion_error`, and no `umh_*` path metadata (`sparkplug_plugin/sparkplug_b_input.go:1703-1712`). This happens when the location path starts with `_`, for example the device `_dev` with `include_edge_node_in_location: false`, when the location path is empty after sanitization, for example the device `:` or `.` (`sparkplug_plugin/format_converter.go:123`, `:498-500`), and when the metric name consists only of `/`, `:` and `.`. Review round 4 observed the empty location path by calling the converter directly. A later location level that starts with `_` does not make the conversion fail, because, after the first location level, the topic parser takes the first part that starts with `_` as the data contract (`pkg/umh/topic/uns_topic.go:279-290`). With `include_edge_node_in_location: true`, the device `_dev` of the edge node `node1` gives `umh_conversion_status` `success`, `umh_location_path` `node1`, `umh_data_contract` `_dev`, `umh_virtual_path` `_raw` and `umh_tag_name` from the metric name. The specification test suite observed this. Observed in review round 2: the metric `a:b/c` gives `umh_virtual_path` `a.b` and `umh_tag_name` `c`. For node-level metrics with an extractable value, the input also sets `spb_device_id` and `spb_device_id_sanitized` to the edge node ID (`sparkplug_plugin/sparkplug_b_input.go:1667-1671`). When the conversion fails, it sets `spb_device_id` to the device ID used for the location path, which with `include_edge_node_in_location: true` is `<edge_node>:<device>` (`:1700`, `:1710`). The specification test suite observed both `spb_device_id` cases.

## 6. Appendix

### How this document was checked

- Every statement about the plugins was read from the code at `b453ed5`. Between `b453ed5` and `969bb436`, the Sparkplug Go files changed only in comments, in two configuration descriptions and in one log message, so no behaviour changed and no line of the plugin code moved. The citations into the user docs and into `integration_test.go`, which [[ENG-8053] Sparkplug B docs: remove the Sparkplug 3.0 compliance claims](https://github.com/united-manufacturing-hub/benthos-umh/pull/510) changed, were checked again at `969bb436`. The Sparkplug files at `b453ed5` are identical to `61ccbde`, the commit of the earlier compliance audit, which is attached to [ENG-8050 Sparkplug B 3.0 compliance for the input and output plugins](https://linear.app/united-manufacturing-hub/issue/ENG-8050/rollout-sparkplug-b-30-compliance-for-the-input-and-output-plugins). Each cited line range was re-read after writing.
- Every 3.0 `tck-id` was compared with its text in the 3.0 chapters at `v3.0.0`. A script, which is not published, compared the cited IDs with the 299 testable assertions: each applicable assertion is cited in section 5, and the rest are listed below.
- Every 2.2 page reference was compared with the 2.2 PDF text.
- The earlier audit and the TCK 3.0.0 run it summarises were used as claims to re-check, not as sources. The same holds for the difference lists in commit `2fa7865` of [[ENG-8053] Sparkplug B docs: remove the Sparkplug 3.0 compliance claims](https://github.com/united-manufacturing-hub/benthos-umh/pull/510).
- Paho defaults were read from `github.com/eclipse/paho.mqtt.golang` v1.5.1 `options.go`: `AutoReconnect` true, `ResumeSubs` false, MQTT 3.1.1.
- Review round 1 (2026-11-25): four reviewers re-checked the output against the code, the input against the code, the spec references and completeness, and the readability. Two of them ran a benthos binary built from `b453ed5` against a Mosquitto 2 broker. These runs observed OUT-BIRTH-01 and OUT-BIRTH-02 with `identity.device_id`, OUT-SESS-07, OUT-BIRTH-03, OUT-ALIAS-01, OUT-VAL-02, OUT-DEATH-01 to OUT-DEATH-04, IN-STATE-04, IN-STATE-07, IN-STATE-09, IN-STATE-11, IN-BIRTH-02, IN-BIRTH-03, IN-DATA-02, IN-SEQ-03, IN-DEATH-03, IN-CMD-05, IN-VAL-01 and IN-UMH-01. The run logs of review round 1 are not published.
- Review round 2 (2026-11-25): four reviewers repeated the four checks. One of them ran a benthos binary built from `b453ed5` against a Mosquitto 2 broker and observed the IN-DATA-04 note, the NaN and infinity case of IN-VAL-01, the alias-only datatype lookup of IN-VAL-01, the Text value of IN-VAL-01, the IN-UMH-01 split and the `failed` status of IN-UMH-01, and the UMH metadata of IN-CMD-05. Another checked the value conversion of OUT-VAL-01, OUT-VAL-02 and OUT-DATA-04 with a test that was not added to the repository. The run logs of review round 2 are not published.
- Review round 3 (2026-11-25): four reviewers repeated the four checks. One of them called the output's `Write`, `extractMessageData` and `setMetricValue` with a fake MQTT client in a test that was not added to the repository. It observed the retry case of OUT-BIRTH-09, the seq skip of OUT-DATA-01, the non-JSON case of OUT-DATA-05, the bare payload and the invalid topic parts of OUT-UMH-01, the location path cases of OUT-ID-02 and OUT-ID-05, and part of the list in OUT-VAL-02. The paho behaviour that OUT-SESS-01, IN-SESS-02, IN-SESS-03, IN-STATE-05, IN-STATE-12 and IN-SEQ-02 rely on was read from paho v1.5.1 and not run. Round 3 ran nothing against a broker.
- Specification test suite (2026-11-25): `make test-sparkplug-specification` runs the tests in `sparkplug_plugin/specification_*_test.go` against a Mosquitto 2.1.4 broker in Docker. Each test runs the plugin in a Benthos stream and watches the broker with a separate MQTT client. A proxy between the plugin and the broker forces the orders of events that depend on timing: it drops connections, refuses reconnects, holds back acknowledgements and stops reading. Run 1 tested the statements that until then were read only from the code, in `specification_output_test.go` and `specification_input_test.go`. Run 2 tested every other requirement, in `specification_outsession_test.go`, `specification_outdata_test.go`, `specification_insession_test.go` and `specification_indata_test.go`. In run 2, each of the four files ran twice on its own broker, with a Ginkgo focus on its requirement groups, and every spec passed. The four files were not run together through the Make target in run 2. Run 1 corrected two statements: OUT-BIRTH-01 said that pipeline messages wait up to 10 seconds for the NBIRTH in every case, and IN-UMH-01, note, said that every location level that starts with `_` makes the conversion fail. Run 2 confirmed every requirement it tested and changed no status. The run logs are not published.
- Review round 4 (2026-11-25): three reviewers re-checked the output against the code, the input against the code, and the spec references and completeness. The output reviewer ran a benthos binary built from the worktree against a Mosquitto 2 broker and observed the DBIRTH values of OUT-BIRTH-08, the location levels that start with `_` and the dots in `tag_name` of OUT-UMH-01, and the integer values outside the datatype's range of OUT-VAL-02. That reviewer also ran the OUT tests of the specification test suite, and all passed. The input reviewer ran five IN test groups, and all passed. A program outside the repository called the input's converter and observed the empty location path of IN-UMH-01. Review round 4 also compared the table below with the assertions in the test files. The run logs of review round 4 are not published.
- Vacuity review (2026-12-04): five reviewers checked every spec of the specification test suite, and its harness, for specs that pass without checking the requirement. They used the method of an earlier review of the gopcua tests: six review questions per spec; arm polarity, which means that a spec asserting that something is absent also asserts a presence showing that the scenario reached the point where the plugin would act; and the decline rule, which means that a spec whose setup failed fails with a message that starts with `could not set the test up:`, so that it is not read as a verdict on the plugin. The reviews changed 41 specs in the four test files. Applying the harness proposals then changed the setup checks of every spec and the assertions of the IN-STATE-02 spec in its three roles. No requirement, status or count in this document changed. Afterwards the suite passed all 197 specs in two runs through the Make target. The run logs are not published.

#### Tests per requirement

Each test is a Ginkgo `Describe` in `sparkplug_plugin/`, and its name starts with the requirement ID. The last column says what the test asserts with an `Expect`, `Eventually` or `Consistently`, and names the parts of the requirement that it does not assert. A value that a test only records in its report is not asserted. Review round 4 compared every row with the assertions in the test files. Every part without an assertion is also listed in "Parts without a test".

| ID | File | Test | What the test asserts |
|---|---|---|---|
| OUT-SESS-01 | `specification_output_test.go` | "OUT-SESS-01 note: a connect timeout with several brokers leaves a second client with the same client ID" | Checks the note with a first broker that accepts the TCP connection and never answers: the broker takes the session over at least twice, the second broker gets at least three CONNECTs with the client ID, and the output logs the failed NBIRTH. The order in which paho tries the URLs, that the output stays on the first broker that accepts, and that the earlier client subscribes to NCMD without an NBIRTH are not asserted |
| OUT-SESS-02 | `specification_outsession_test.go` | "OUT-SESS-02: the NDEATH Will holds the bdSeq metric" | Checks the Will flag, the NDEATH topic, bdSeq 0 as the only metric, and that the published Will equals the registered payload |
| OUT-SESS-03 | `specification_outsession_test.go` | "OUT-SESS-03: with identity.device_id the Will is a DDEATH" | Checks the DDEATH Will topic, bdSeq 0, and that no NDEATH is published |
| OUT-SESS-04 | `specification_outsession_test.go` | "OUT-SESS-04: the Will QoS and retain flag" | Checks QoS 1 by default, QoS 0 and 2, and retain true on the wire and on the broker |
| OUT-SESS-05 | `specification_outsession_test.go` | "OUT-SESS-05: bdSeq starts at 0 every time the output starts" | Checks bdSeq 0 in the NBIRTH and the Will of a new output in the same process, with the same configuration and client ID. A restart of the process is not run |
| OUT-SESS-06 | `specification_outsession_test.go` | "OUT-SESS-06: bdSeq stays the same when the client reconnects" | Checks bdSeq 0 in the first Will, that the Will payload is unchanged on the second and third connection, and bdSeq 0 in the NBIRTH |
| OUT-SESS-07 | `specification_outsession_test.go` | "OUT-SESS-07: a rebirth request increments bdSeq, and the Will keeps the old value" | Checks bdSeq 1 in the rebirth NBIRTH and in the NBIRTHs after reconnects, and bdSeq 0 in the Will after a reconnect and in the published Will. The test of OUT-DEATH-01 checks the note's shutdown NDEATH |
| OUT-SESS-08 | `specification_outsession_test.go` | "OUT-SESS-08: the bdSeq metric has datatype UInt64" | Checks datatype 8 in the NBIRTH, the Will and the shutdown NDEATH. The shutdown NDEATH is the PUBLISH the plugin wrote, read from the wire, so the Will that the broker publishes cannot stand in for it |
| OUT-SESS-09 | `specification_outsession_test.go` | "OUT-SESS-09: the clean session flag" | Checks the clean session flag true and false in the CONNECT and in the broker log |
| OUT-SESS-10 | `specification_outsession_test.go` | "OUT-SESS-10: bdSeq has no upper limit" | Checks bdSeq 255 and 256 in the births after 255 and 256 rebirth requests, and 256 in the NDEATH. Each request is sent after the previous rebirth completed. Requests sent at once stop the output (OUT-CMD-04, note) |
| OUT-SESS-11 | `specification_outsession_test.go` | "OUT-SESS-11: the MQTT client ID" | Checks the default client ID, and that two outputs with the same configured ID send it unchanged and take each other's session over. Which client the broker disconnects is not asserted |
| OUT-STATE-01 | `specification_outsession_test.go` | "OUT-STATE-01: no primary host setting, births without waiting for STATE" | Checks that no configuration field names a primary host or STATE, on the configuration spec without a broker; that births and data are published while the broker holds a retained `OFFLINE` STATE in the 2.2 and the 3.0 format, which the test checks before the output starts; and that only NCMD is subscribed |
| OUT-STATE-02 | `specification_outsession_test.go` | "OUT-STATE-02: several brokers and the primary host STATE" | Checks one connection for 3 s on the first of two relays to one broker, no DISCONNECT, and only the NCMD subscription. An `OFFLINE` STATE in the 2.2 and the 3.0 format on that broker stands for the absent primary host. A second broker with the primary host online was not set up |
| OUT-BIRTH-01 | `specification_output_test.go` | "OUT-BIRTH-01 note and OUT-BIRTH-03 note: messages before the NBIRTH after a reconnect" | Checks the NBIRTH after a reconnect, that a `Write` started earlier is not held back, the wait without a time limit while the NBIRTH is unacknowledged, the 10-second wait while paho reconnects, and the note's resent DDATA with the seq of the earlier connection. A failed NBIRTH publish and the state after it, a message published while paho reconnects, and the order of the resent message relative to the NBIRTH are not asserted. The test of OUT-BIRTH-10 also sees the NBIRTH before the first DDATA after a reconnect |
| OUT-BIRTH-02 | `specification_outdata_test.go` | "OUT-BIRTH-02: births with identity.device_id" | Checks the first DBIRTH, the second DBIRTH with the device metrics, the rebirth before and after the first pipeline metric, that no NBIRTH is published, and after a reconnect only the first DBIRTH followed by DDATA of a dynamic metric |
| OUT-BIRTH-03 | `specification_output_test.go` | "OUT-BIRTH-01 note and OUT-BIRTH-03 note: messages before the NBIRTH after a reconnect" | Checks seq 0 of the NBIRTH after a reconnect, and seq 3 of the second DDATA of the first connection, which counts from seq 0 of the first NBIRTH; seq 0 of the first NBIRTH is not read directly. It checks that a `Write` in progress publishes its DDATA on the new connection before the new NBIRTH reaches the broker. The seq of a rebirth NBIRTH is not asserted. The note's seq 2 of that DDATA is only recorded, and the note's seq 0 case has no test |
| OUT-BIRTH-04 | `specification_outdata_test.go` | "OUT-BIRTH-04: the content of the NBIRTH" | Checks the payload timestamp and seq, the metric names, bdSeq with alias 0, `Node Control/Rebirth` as Boolean false, the configured metrics with datatype, alias and `is_null`, and a last value in a rebirth NBIRTH |
| OUT-BIRTH-05 | `specification_outdata_test.go` | "OUT-BIRTH-05: the alias of Node Control/Rebirth" | Checks alias 1 |
| OUT-BIRTH-06 | `specification_outdata_test.go` | "OUT-BIRTH-06: metric timestamps in births" | Checks that bdSeq and `Node Control/Rebirth` have no metric timestamp in the NBIRTH, and that the other birth metrics carry the publish time. The DBIRTH that replaces the NBIRTH with `identity.device_id` is not checked |
| OUT-BIRTH-07 | `specification_output_test.go` | "OUT-BIRTH-07 note: the output's own rebirth for new node-level metrics" | Checks the note in two cases. Without `identity.device_id`, the messages tried produce no second NBIRTH and no log line of the output's own rebirth. With `identity.device_id` the output publishes no NBIRTH at all, so that case checks no extra DBIRTH (three in total), two DDATA and no log line. That the NBIRTH lists every metric of a later NDATA is not asserted. That the output's own rebirth cannot be reached rests on reading the code |
| OUT-BIRTH-08 | `specification_outdata_test.go` | "OUT-BIRTH-08: the DBIRTH of a device's first message" | Checks the order NBIRTH, DBIRTH, DDATA, the payload timestamp, seq 2, and for a configured and a dynamic metric the alias, datatype, value and timestamp. It checks the value of the triggering message, and the last value of another device metric in a later DBIRTH. The note's `nil` value in a DBIRTH that a `Write` triggers is not asserted |
| OUT-BIRTH-09 | `specification_outdata_test.go` | "OUT-BIRTH-09: a new metric for a known device" | Checks the new DBIRTH with every known metric before the DDATA. After a DBIRTH publish that fails because the connection is dropped, it checks the error and a retry that publishes only the DDATA, with an alias that no DBIRTH defined. The note's blocked outbound queue has no test |
| OUT-BIRTH-10 | `specification_outdata_test.go` | "OUT-BIRTH-10: devices after a reconnect" | Checks one DBIRTH, and that the second connection publishes exactly the NBIRTH and a DDATA. That only a rebirth request clears the record of the note is not asserted |
| OUT-BIRTH-11 | `specification_outdata_test.go` | "OUT-BIRTH-11: a device that appears mid-session" | Checks that the DBIRTH of the second device follows the DDATA of the first |
| OUT-BIRTH-12 | `specification_outdata_test.go` | "OUT-BIRTH-12: QoS and retain of NBIRTH and DBIRTH" | Checks QoS from `mqtt.qos` unset, 0, 1 and 2 with retain true for NBIRTH and DBIRTH, and that both are retained on the broker |
| OUT-BIRTH-13 | `specification_output_test.go` | "OUT-BIRTH-13 note: a value whose publish failed" | Checks the note with `retain_last_values: true`: the NBIRTH after a reconnect carries the value of a failed NDATA. The tests of OUT-BIRTH-04 and OUT-BIRTH-08 check `is_null` before a value, a last value in a rebirth NBIRTH, and a node-level value in a device DBIRTH. `retain_last_values: false`, a value from another device's DDATA, and the previous value in a DBIRTH that a message with a configured metric triggers are not asserted |
| OUT-DATA-01 | `specification_outdata_test.go` | "OUT-DATA-01: DATA topics and the shared seq counter" | Checks 264 publishes: the topics, the payload timestamp and seq, seq from 0 increasing by one modulo 256 with one wrap, and 131 NDATA and 131 DDATA. The note's seq of a failed publish has no test |
| OUT-DATA-02 | `specification_outdata_test.go` | "OUT-DATA-02: DATA metrics carry the alias and no name" | Checks that DATA metrics have an alias and no name |
| OUT-DATA-03 | `specification_outdata_test.go` | "OUT-DATA-03: DATA metrics carry a datatype" | Checks the datatypes String and Double in DATA, equal to the birth |
| OUT-DATA-04 | `specification_outdata_test.go` | "OUT-DATA-04: DATA metric timestamps" | Checks each kind of `timestamp_ms` in the statement, the fallbacks, and that `-1` becomes 2^64-1. A JSON integer above the Int64 range and a string of digits above it are not tested. The note's negative Go float has no test |
| OUT-DATA-05 | `specification_outdata_test.go` | "OUT-DATA-05: one DATA message per pipeline message" | Checks three DDATA for three equal values, that a message without a metric is acknowledged and the broker receives no message for it (exact topic list), and the error for a payload that is not JSON |
| OUT-DATA-06 | `specification_outdata_test.go` | "OUT-DATA-06: QoS and retain of NDATA and DDATA" | Checks QoS and retain false on the wire, and that DATA is not retained on the broker |
| OUT-DATA-07 | `specification_outdata_test.go` | "OUT-DATA-07: at most one value per metric name" | Checks that two configured metrics named `level` yield one NDATA metric. The note's alias and value of that metric, and that both entries are in the NBIRTH, are only recorded. The test of OUT-ALIAS-03 checks the note's duplicate aliases |
| OUT-DATA-08 | `specification_outdata_test.go` | "OUT-DATA-08: no aggregation of pipeline messages" | Checks seven DDATA with one metric each for seven pipeline messages, five of which wait while the proxy holds the PUBACK of the DDATA before them |
| OUT-ALIAS-01 | `specification_output_test.go` | "OUT-ALIAS-01: a configured alias of -1 makes the next dynamic alias 0" | Checks the alias -1 case: bdSeq alias 0, the configured alias 2^64-1, and dynamic alias 0 in the DBIRTH and the DDATA. Each alias 0 is an alias field set to 0, not a missing alias. The start at the highest configured alias plus one, and the start at 1 without configured metrics or with every configured alias 0, are not asserted |
| OUT-ALIAS-02 | `specification_outdata_test.go` | "OUT-ALIAS-02: one alias per metric name" | Checks one alias for the same metric name in the DBIRTHs and DDATA of two devices. The second device sends another metric first, so an alias counter per device fails the test |
| OUT-ALIAS-03 | `specification_outdata_test.go` | "OUT-ALIAS-03: configured aliases are not checked" | Checks the aliases 0, 1, a duplicate 5 and a negative value in the NBIRTH and in the DBIRTHs of two devices, two metrics with alias 5, and the description "(1-65535)" on the registered configuration spec |
| OUT-DEATH-01 | `specification_outsession_test.go` | "OUT-DEATH-01: the NDEATH on a clean shutdown" | Checks the NDEATH topic, the current bdSeq after a rebirth request, the DISCONNECT after the NDEATH, and the 5-second wait for an unacknowledged NDEATH. The note's log line is only recorded, and `deaths_published` is not read. A shutdown while paho reconnects has no test |
| OUT-DEATH-02 | `specification_outsession_test.go` | "OUT-DEATH-02: QoS and retain flag of the death message on shutdown" | Checks QoS from `mqtt.qos`, retain true, and that the NDEATH is retained on the broker. That the retained NBIRTH and DBIRTHs stay on the broker (note) is not asserted |
| OUT-DEATH-03 | `specification_outsession_test.go` | "OUT-DEATH-03: the NDEATH payload holds seq 0 and only bdSeq" | Checks seq 0, bdSeq as the only metric and a payload timestamp, in the Will and in the NDEATH that the plugin wrote after seq 4, read from the wire |
| OUT-DEATH-04 | `specification_outsession_test.go` | "OUT-DEATH-04: DDEATH messages" | Checks without `identity.device_id` that the plugin writes no DDEATH up to its DISCONNECT and that the Will of both connections is the NDEATH. With it, it checks the DDEATH Will topic, the DDEATH the plugin wrote on shutdown with seq 0 and bdSeq as the only metric, and no NDEATH up to the DISCONNECT. The QoS and retain flag of that DDEATH are not asserted |
| OUT-DEATH-05 | `specification_outsession_test.go` | "OUT-DEATH-05: the NDEATH payload timestamp" | Checks the Will timestamp within the `Connect` window, unchanged when the broker publishes it, and the shutdown timestamp within the shutdown window |
| OUT-DEATH-06 | `specification_outsession_test.go` | "OUT-DEATH-06: the DDEATH on a clean shutdown with identity.device_id" | Checks the DDEATH on the Will topic with the current bdSeq, seq 0 and the shutdown time, no NDEATH among the plugin's publishes up to the DISCONNECT, and the DISCONNECT after the DDEATH |
| OUT-CMD-01 | `specification_outsession_test.go` | "OUT-CMD-01: the NCMD subscription after every connect" | Checks only the NCMD subscription, with QoS 1 while `mqtt.qos` is 0, on three connections |
| OUT-CMD-02 | `specification_outsession_test.go` | "OUT-CMD-02: the NCMD subscription follows the NBIRTH" | Checks that no SUBSCRIBE is sent while the NBIRTH acknowledgement is held, and then the order CONNECT, NBIRTH, SUBSCRIBE |
| OUT-CMD-03 | `specification_outsession_test.go` | "OUT-CMD-03: no DCMD subscription, and NCMD metrics other than the rebirth request are ignored" | Checks only the NCMD subscription with `identity.device_id`, read after a DDATA, so that a later SUBSCRIBE of the same connect would be seen, and three ignored NCMD metrics in the log without an output message or a value change |
| OUT-CMD-04 | `specification_output_test.go` | "OUT-CMD-04 note: the rebirth DBIRTH after a failed DATA publish" | Checks the note: the rebirth DBIRTH leaves out a metric without a last value, and lists the device's metrics with the String value `<nil>` when none has one. With the test of OUT-CMD-05, it checks that the rebirth DBIRTHs follow the NBIRTH. The other values of a rebirth DBIRTH and its configured metrics are not asserted. The stop after many requests was seen in a probe that is not in the suite |
| OUT-CMD-05 | `specification_output_test.go` | "OUT-CMD-05: DATA while a rebirth request is handled" | Checks a `Write` that succeeds while the rebirth NBIRTH is unacknowledged, and the order rebirth NBIRTH, DDATA, rebirth DBIRTH |
| OUT-CMD-06 | `specification_outsession_test.go` | "OUT-CMD-06: a rebirth request by alias 1 without a name" | Checks that three invalid requests are logged, that alias 1 without a name starts a rebirth with bdSeq 1, and two NBIRTHs in total |
| OUT-VAL-01 | `specification_outdata_test.go` | "OUT-VAL-01: datatypes" | Checks the configured types, 17 inferred types, and that the inferred type is kept per metric name |
| OUT-VAL-02 | `specification_outdata_test.go` | "OUT-VAL-02: values the output cannot encode" | Checks JSON values in NDATA, a rebirth NBIRTH, a DBIRTH and DDATA, the String value `<nil>` for JSON `null`, and Double for an unknown type name. Go values from Bloblang, Int16, Float or Double outside the range of a 64-bit float, Boolean from a JSON bool, an integer or a float, and integers outside the datatype's range are not asserted. The `<nil>` of a device metric without a last value is asserted only in a rebirth DBIRTH (OUT-CMD-04) |
| OUT-VAL-03 | `specification_outdata_test.go` | "OUT-VAL-03: timestamps are UTC milliseconds since the Unix epoch" | Checks the timestamps that the output takes from its clock against the wall clock, in NBIRTH, NDATA, DBIRTH, DDATA and NDEATH. The test sets the local time zone of the test process to UTC+05:30 while the output runs. The test of OUT-DATA-04 checks `timestamp_ms` |
| OUT-ID-01 | `specification_outdata_test.go` | "OUT-ID-01: topic structure" | Checks the message types and topic levels with and without `identity.device_id` |
| OUT-ID-02 | `specification_output_test.go` | "OUT-ID-02 note: an empty group ID" | Checks the empty group ID on NBIRTH, DBIRTH, DDATA and NDEATH. The required edge node ID and `group_id` field, and `+`, `/` and `#` in IDs and in `location_path`, are not tested; review round 3 observed the location path cases with a fake MQTT client |
| OUT-ID-03 | `specification_outdata_test.go` | "OUT-ID-03: the metric name separator" | Checks `motor:diagnostics:temperature` |
| OUT-ID-04 | `specification_outdata_test.go` | "OUT-ID-04: IDs and metric names that differ only in letter case" | Checks edge node IDs, device IDs and metric names that differ only in letter case. Group IDs are not tested |
| OUT-ID-05 | `specification_outdata_test.go` | "OUT-ID-05: the device ID" | Checks `enterprise:plant1:line3`, `a.b` and `a:b` as one device for configured metrics, a dynamic metric with `c:d` that is dropped, and `identity.device_id` taking precedence. A configured metric named in `tag_name` with a `:` in `location_path` is not tested |
| OUT-ID-06 | `specification_outdata_test.go` | "OUT-ID-06: a metric name that is also a folder" | Checks the metrics `motor` and `motor:temperature` |
| OUT-UMH-01 | `specification_outdata_test.go` | "OUT-UMH-01: metrics from UMH messages" | Checks each clause of the statement with a space as the invalid character, `_custom` and the default data contract, and `auto_extract_tag_name: false`. The note's empty `tag_name` set with `MetaSet`, a location level after the first that starts with `_`, and dots in `tag_name` are not asserted; review round 4 observed the last two with a benthos binary |
| IN-SESS-01 | `specification_input_test.go` | "IN-SESS-01 note: a connect timeout with several brokers leaves a second client with the same client ID" | Checks the note in the role `secondary_passive` with a first broker that accepts the TCP connection and never answers: at least two session takeovers, and at least three CONNECTs through the second URL. That a primary host is online on one broker only is not asserted |
| IN-SESS-02 | `specification_input_test.go` | "IN-SESS-02 note: clean_session false" | Checks the note in the role `secondary_passive`: a queued message that arrives before the subscription is logged and dropped, and after a reconnect of the same client a queued message is emitted. The reconnect case subscribes two groups and holds each SUBACK, so that the queued message arrives before the input subscribes its group again; the test declines otherwise. The clean session flag of the CONNECT is not asserted |
| IN-SESS-03 | `specification_input_test.go` | "IN-SESS-03 and IN-STATE-12: a subscription error ends the connect handler" | Checks the subscription error for the group `#` and a SUBACK 0x80 that a proxy sets, in the role `primary` only. The test declines unless the proxy rewrote a SUBACK whose return codes are all 0x80. The tests of IN-STATE-08 and IN-STATE-10 check the filters, and the tests of IN-STATE-03 and IN-SESS-04 the subscription after a reconnect. The QoS of the SUBSCRIBE and the subscription error in the secondary roles are not asserted |
| IN-SESS-04 | `specification_input_test.go` | "IN-SESS-04 note: a node that kept publishing during an outage" | Checks the note in the role `secondary_active`: after the reconnect the alias resolves from the cache, the gap from seq 2 to seq 4 is logged, one rebirth request is sent, and seq 2 and 3 are never emitted. That nothing is emitted when the connection is lost is not asserted; only the log line is |
| IN-SESS-05 | `specification_insession_test.go` | "IN-SESS-05: the input buffers up to 1000 received messages" | Checks between 197 and 200 dropped messages, a log count equal to `messages_dropped`, and the emitted rest. The note's exact counts are only recorded. The seq gap of a dropped DATA message is not asserted |
| IN-SESS-06 | `specification_insession_test.go` | "IN-SESS-06: the client ID is mqtt.client_id, default benthos-sparkplug-input, and is not made unique" | Checks the default client ID in every role, and an unchanged configured ID with a session takeover. Which client the broker disconnects is not asserted. The Management Console template is not tested |
| IN-STATE-01 | `specification_insession_test.go` | "IN-STATE-01: the primary host publishes STATE on spBv1.0/STATE/<identity.edge_node_id>" | Checks the STATE birth topic, the Will topic and one live STATE message in the role `primary` |
| IN-STATE-02 | `specification_insession_test.go` | "IN-STATE-02: the STATE Will payload is the text OFFLINE" | Checks the Will payload `OFFLINE` and its publication by the broker in every role, and in the role `primary` the `ONLINE` before it |
| IN-STATE-03 | `specification_insession_test.go` | "IN-STATE-03: the STATE Will has retain true and QoS mqtt.qos on every connect" | Checks QoS 0, 1 and 2 with retain true on two connects in the role `primary`, and the default QoS 1 with retain true on the first connect of the secondary roles. The secondary roles with QoS 0 or 2, and their second connect, are not asserted |
| IN-STATE-04 | `specification_insession_test.go` | "IN-STATE-04: the secondary roles register the retained OFFLINE Will and publish no STATE birth and no STATE death" | Checks, for one connection of each secondary role, the retained `OFFLINE` Will, no STATE message, no PUBLISH after a clean stop, and the Will on `spBv1.0/STATE/` with an empty ID. That a rebirth request is the first message in the role `secondary_active` is not asserted |
| IN-STATE-05 | `specification_input_test.go` | "IN-STATE-05 and its note: a rebirth request before the STATE birth" | Checks, in the role `primary`, a rebirth request before the STATE birth while the SUBACK is held, and a stored request sent before the STATE birth after a reconnect. The stored request came before the SUBSCRIBE in three runs; that order is only recorded |
| IN-STATE-06 | `specification_insession_test.go` | "IN-STATE-06: the STATE birth payload is the text ONLINE" | Checks `ONLINE` as received and on the wire in the role `primary` |
| IN-STATE-07 | `specification_insession_test.go` | "IN-STATE-07: the STATE birth has retain false and QoS mqtt.qos" | Checks retain false and QoS 0, 1 and 2 on the wire and as delivered, no retained birth, and the retained `OFFLINE` while the host runs again after an unclean stop, in the role `primary` |
| IN-STATE-08 | `specification_insession_test.go` | "IN-STATE-08: the primary host does not subscribe to its own STATE topic and does not answer a foreign OFFLINE" | Checks the role `primary` with the default groups and with `+`: the only filter is the group filter, and a foreign `OFFLINE` gets no new birth and no input message. The test of IN-STATE-10 checks the filter of every role with `+`. The filters of the secondary roles with the default groups are not asserted |
| IN-STATE-09 | `specification_insession_test.go` | "IN-STATE-09: on a clean shutdown the primary host publishes OFFLINE with QoS mqtt.qos and retain false, then disconnects" | Checks `OFFLINE` with retain false and QoS 0, 1 and 2, no retained death, and the DISCONNECT 4.9 to 6.5 s after an unacknowledged PUBLISH and under 1 s after an acknowledged one. The note's 5.00 s and 1 ms are only recorded |
| IN-STATE-10 | `specification_insession_test.go` | "IN-STATE-10: the input does not process STATE messages of other hosts" | Checks in every role the filter `spBv1.0/+/#`, the ignored three-level topic and no event for `STATE/<id>`, and in the role `secondary_passive` a read delay of under 500 ms without STATE messages and at least 1 s after six. The note's times, the 1 s cap and reset of the delay, and the retained STATE messages received on connect are not asserted |
| IN-STATE-11 | `specification_insession_test.go` | "IN-STATE-11: the host ID is identity.edge_node_id in every role, checked only by the primary and only for being empty" | Checks the refusal of an empty ID by the primary role only, `+` and `#` rejected by the broker in every role, and `/` in the Will topic and in the birth topic. The broker's rejection is counted from a Mosquitto log line that names no client ID (note) |
| IN-STATE-12 | `specification_input_test.go` | "IN-SESS-03 and IN-STATE-12: a subscription error ends the connect handler" | Checks, in the role `primary`, the filter `spBv1.0/#/#`: the group before it is subscribed, the group after it is not, no STATE birth, and a rebirth request as the first message; on the second connect, the failure and the missing STATE birth. It checks a SUBACK 0x80 that a proxy sets, not a broker ACL, and declines unless the proxy rewrote a SUBACK whose return codes are all 0x80. A connection drop during the subscription is not tested |
| IN-BIRTH-01 | `specification_indata_test.go` | "IN-BIRTH-01: births emit one message per metric, set the node state record and cache aliases with name and datatype per device key" | Checks in every role one message per metric, the dropped NaN metric, the alias cache per device key with name and datatype, and the node state record (no discovery log, no gap log, no rebirth request). A DBIRTH as the node's first message and the absence of an online event are not asserted. The note's internal online flag has no test |
| IN-BIRTH-02 | `specification_indata_test.go` | "IN-BIRTH-02: a new birth adds and overwrites aliases, removes none, and an NBIRTH leaves the device caches unchanged" | Checks the resolved names after a second NBIRTH, an alias that the new birth no longer lists, and the device cache after an NBIRTH |
| IN-BIRTH-03 | `specification_indata_test.go` | "IN-BIRTH-03: the stored bdSeq and spb_bdseq" | Checks `spb_bdseq` on NBIRTH, DBIRTH, NDATA and NCMD messages for each storage condition. DDATA and DCMD messages are not asserted |
| IN-DATA-01 | `specification_indata_test.go` | "IN-DATA-01: DATA restores name and datatype from the alias cache of the same device key" | Checks the name and datatype restored from the same device key, and `alias_1` without a datatype under another device key |
| IN-DATA-02 | `specification_indata_test.go` | "IN-DATA-02: alias 0 is never cached and never resolved" | Checks in every role that alias 0 is not cached, is emitted as `alias_0` and triggers no request, with a non-zero alias as control, and in the active roles `alias_rebirths` 1 for the non-zero alias, the control for the 0 that the test of IN-DATA-04 reads |
| IN-DATA-03 | `specification_input_test.go` | "IN-DATA-03: unknown aliases with a name, and in commands" | Checks in the role `secondary_active` a name with an unknown alias, unknown aliases in NCMD and DCMD, and `alias_98` with one rebirth request. The tests of IN-DATA-02 and IN-CMD-04 check the request in both active roles. The request with `request_birth_on_connect: false`, the throttle window and the whitespace gate for this reason are not asserted. An empty ID and "before the first connect" have no test |
| IN-DATA-04 | `specification_indata_test.go` | "IN-DATA-04: DATA from a node without a node state record" | Checks every role with `request_birth_on_connect` true, both active roles with false, one request when two reasons fire on one message, and the whitespace gate for a space and for leading whitespace in the edge node ID. The note's records created by death or command messages, trailing whitespace, whitespace in the group ID, an empty ID, an ID with a tab and "before the first connect" are not asserted |
| IN-DATA-05 | `specification_input_test.go` | "IN-DATA-05 note: historical values" | Checks `spb_is_historical` `true` on an NBIRTH metric, no `spb_is_historical` key on a metric without the field, the status `success` and the location path of the historical metric, and three UMH keys equal to those of a current metric. The value `false` and DATA messages are not asserted. The Management Console template part ran outside the repository |
| IN-DATA-06 | `specification_indata_test.go` | "IN-DATA-06: the is_transient flag is ignored" | Checks that a transient metric is emitted with the same keys as a plain metric and without transient metadata |
| IN-DATA-07 | `specification_indata_test.go` | "IN-DATA-07: spb_timestamp" | Checks the metric timestamp, the payload timestamp as fallback, and the absent key |
| IN-SEQ-01 | `specification_indata_test.go` | "IN-SEQ-01: seq is checked only on NDATA and DDATA, against the same edge node; births set the reference; a missing seq counts as 0" | Checks in every role that births set the reference without a check, that a missing seq counts as 0, one gap, and a request in the active roles only. A seq gap on a DDATA is not asserted |
| IN-SEQ-02 | `specification_input_test.go` | "IN-SEQ-02: rebirth requests while paho reconnects" | Checks the reconnect cases with QoS 0 and 1 in the role `secondary_active`, with their counters. The tests of IN-SEQ-01, IN-SEQ-03 and IN-CMD-04 check the request on a gap. The test of IN-DATA-04 checks one request when two reasons fire on one message, and the whitespace gate for a space and for leading whitespace. `birth_request_throttle`, its default, the end of the window, "after `Close`", an empty ID, QoS 2 and the counters of a request the gate stops are not asserted. An ID with a tab and "before the first connect" have no test |
| IN-SEQ-03 | `specification_indata_test.go` | "IN-SEQ-03: a DDEATH does not update the node's last seq" | Checks in every role no gap at the DDEATH, the gap at the next NDATA, and a request in the active roles only. A DDATA after the DDEATH is not asserted |
| IN-DEATH-01 | `specification_indata_test.go` | "IN-DEATH-01: every decodable NDEATH emits one DeviceOffline event for the node" | Checks one `DeviceOffline` event per NDEATH, also for a node never seen, its fields and its time window, the time after a 2-second hold in the buffer after the input logged the arrival of the NDEATH, and that an undecodable NDEATH is dropped and counted in `messages_errored` |
| IN-DEATH-02 | `specification_indata_test.go` | "IN-DEATH-02: an NDEATH emits no offline event for the node's devices" | Checks, after both DBIRTH messages were emitted, that the NDEATH adds exactly one message, the node's event |
| IN-DEATH-03 | `specification_indata_test.go` | "IN-DEATH-03: an NDEATH whose bdSeq does not match the session still emits the event" | Checks the event for a late Will, for the matching NDEATH and for a duplicate, and one `Ignoring stale NDEATH` log line |
| IN-DEATH-04 | `specification_indata_test.go` | "IN-DEATH-04: no metric is marked stale after NDEATH or DDEATH" | Checks that only the `DeviceOffline` events are emitted, with no message per metric and no metadata key that names stale |
| IN-DEATH-05 | `specification_indata_test.go` | "IN-DEATH-05: every decodable DDEATH emits one DeviceOffline event for the device" | Checks one `DeviceOffline` event per DDEATH, also for an unknown device, its fields and its time window, the time after a hold in the buffer after the input logged the arrival of the DDEATH, and no event for an undecodable payload |
| IN-CMD-01 | `specification_insession_test.go` | "IN-CMD-01: the rebirth request NCMD" | Checks the topic, a payload timestamp, no seq, one metric `Node Control/Rebirth` with Boolean true, no alias and no metric timestamp, in both active roles |
| IN-CMD-02 | `specification_insession_test.go` | "IN-CMD-02: the rebirth metric carries the datatype Boolean" | Checks datatype 11 (Boolean) on the rebirth metric |
| IN-CMD-03 | `specification_insession_test.go` | "IN-CMD-03: the rebirth NCMD has QoS mqtt.qos (default 1) and retain false" | Checks QoS 0, 1 and 2 with retain false in the role `secondary_active`, and the default QoS 1 in the role `primary` |
| IN-CMD-04 | `specification_insession_test.go` | "IN-CMD-04: secondary_active and primary send rebirth requests, secondary_passive sends none" | Checks a discovery, a seq gap and an unknown alias in every role: one request per trigger in the active roles, and no PUBLISH with three suppressed requests in `secondary_passive` |
| IN-CMD-05 | `specification_insession_test.go` | "IN-CMD-05: NCMD and DCMD messages are emitted as one message per metric with UMH metadata" | Checks in every role the status `success`, a non-empty location path, the NCMD and DCMD tags and the dropped NaN metric, and in the active roles the input's own rebirth request with `umh_virtual_path` `Node_Control` and `umh_tag_name` `Rebirth` under the edge node's location path. The note's node state record created by an NCMD for an unknown node is not asserted |
| IN-VAL-01 | `specification_indata_test.go` | "IN-VAL-01: value conversion" | Checks every scalar datatype, Bytes, File, Int8Array, StringArray, `is_null`, a metric without a value, DataSet, Template and extension values, the alias-only and the named Int32 -5, and the dropped Float NaN and Double infinities with the log line and the three counters at 0, and `unsupported_value_drops` 1 after a DataSet metric in DATA, the control for the 0 after the NaN and infinite values. Array datatypes other than Int8Array and StringArray, Float infinities, and the `unsupported_value_drops` count of the second note for Template and extension values are not asserted |
| IN-ID-01 | `specification_input_test.go` | "IN-ID-01: the StateChange path" | Checks the `StateChange` path in the role `secondary_active` and the node state record with seq 0. The tests of IN-STATE-10, IN-DEATH-01 and IN-DEATH-05 check the ignored three-level topics and undecodable payloads in the role `secondary_passive`. The levels after the fifth, an unknown message type, and no rebirth request for an undecodable payload in an active role are not asserted |
| IN-UMH-01 | `specification_input_test.go` | "IN-UMH-01 note: spb_device_id set by the UMH conversion, and location levels that start with _" | Checks `spb_device_id` in both cases of the note, the status `failed` for a location path that starts with `_`, and a later level that starts with `_`. The test of IN-CMD-05 checks the split at `/` and a space replaced by `_`. The location path values, the location `<edge_node>.<device>` of a successful conversion, the split at `:` and `.`, `_raw` as data contract, the sanitization and trimming, `failed_no_value`, `skipped_insufficient_data`, `umh_conversion_error`, an empty location path and a DBIRTH or DCMD without a device ID are not asserted |

#### Parts without a test

Each item names the part and the reason it has no test. "No test asserts it" means that the run gave no reason: the part can be tested, and no test does.

Output:

- OUT-SESS-01: the order in which paho tries the URLs, and that the output stays on the first broker that accepts. No test asserts it.
- OUT-SESS-01, note: that the earlier client subscribes to NCMD without an NBIRTH. No test asserts it.
- OUT-SESS-05: a restart of the process. The suite starts a new output in the same process.
- OUT-SESS-11 and IN-SESS-06, note: which of the two clients the broker disconnects. No test asserts it.
- OUT-BIRTH-01: a failed NBIRTH publish, the `Write` failures after it, and the rebirth NBIRTH that does not end that state. The proxy can make a publish fail only by ending the connection, which starts a reconnect.
- OUT-BIRTH-01, note: a message that the output publishes while paho reconnects, with QoS 1 or 2 and with QoS 0, and the order of a resent message relative to the NBIRTH. No test asserts it.
- OUT-BIRTH-03: the seq of a rebirth NBIRTH, and seq 0 of the first NBIRTH, which the test only infers from seq 3 of the second DDATA. No test asserts them; review round 1 observed the first.
- OUT-BIRTH-03, note: the seq 2 of the DDATA of a `Write` in progress is only recorded. A `Write` that takes seq 0 of the new connection, so that the NBIRTH gets seq 1, has no test, because no test controls that interleaving; the note says why.
- OUT-BIRTH-06: the metrics bdSeq and `Node Control/Rebirth` in the DBIRTH that replaces the NBIRTH with `identity.device_id`. No test asserts it.
- OUT-BIRTH-07: that the NBIRTH lists every node-level metric of a later NDATA. No test compares them.
- OUT-BIRTH-08, note: the `nil` value of a device metric without a last value, in a DBIRTH that a `Write` triggers. Run 1 observed it in the rebirth DBIRTH (OUT-CMD-04, note), which the same functions build (`sparkplug_plugin/sparkplug_b_output.go:646`, `:738`, `:887-921`).
- OUT-BIRTH-09, note: a DBIRTH publish that fails because the outbound queue blocks for 30 seconds. The proxy cannot block the queue for 30 seconds without dropping the connection.
- OUT-BIRTH-10, note: that only a rebirth request clears the record of devices that got a DBIRTH. No test asserts it.
- OUT-BIRTH-13: `retain_last_values: false`, a value from another device's DDATA, and the previous value in a DBIRTH that a message with a configured metric triggers. No test asserts them.
- OUT-DATA-01, note: the seq that a failed publish takes. Every failure the proxy can force ends the connection, and the reconnect resets the counter, so the skipped seq never reaches the broker. Review round 3 observed the skip with a fake MQTT client.
- OUT-DATA-04: a JSON integer above the Int64 range, and a string of digits above it. No test asserts it.
- OUT-DATA-04, note: a negative Go float. The result depends on the platform, so a test would assert the value of one platform.
- OUT-DATA-07, note: the alias and value of the metric named twice, and both entries in the NBIRTH. The test only records them.
- OUT-ALIAS-01: the start at the highest configured alias plus one, and the start at 1 without configured metrics or with every configured alias 0. No test asserts it; review round 1 observed it with a benthos binary.
- OUT-DEATH-01, note: the log line for an unacknowledged NDEATH is only recorded, and `deaths_published` is not read. A clean shutdown while paho reconnects has no test; a probe that was not kept ran it.
- OUT-DEATH-02, note: that the retained NBIRTH and DBIRTHs stay on the broker after the shutdown. No test asserts it.
- OUT-DEATH-04: the QoS and retain flag of the DDEATH with `identity.device_id`. No test asserts it.
- OUT-CMD-04: the values of a rebirth DBIRTH other than `<nil>`, and its configured metrics. No test asserts them.
- OUT-VAL-02: Go values from Bloblang, Int16, Float or Double outside the range of a 64-bit float, Boolean from a JSON bool, an integer or a float, and integers outside the datatype's range. No test asserts them; review round 4 observed the out-of-range integers with a benthos binary.
- OUT-ID-02: the required edge node ID and `group_id` field, and `+`, `/` and `#` in IDs and in `location_path`. No test asserts them; review round 3 observed the location path cases with a fake MQTT client.
- OUT-ID-04: group IDs that differ only in letter case. No test asserts it.
- OUT-ID-05, note: a configured metric named in `tag_name` with a `:` in `location_path`. No test asserts it.
- OUT-UMH-01: a location level after the first that starts with `_`, and dots in `tag_name`. No test asserts them; review round 4 observed both with a benthos binary.
- OUT-UMH-01, note: an empty `tag_name` set with `MetaSet`. No test asserts it.

Input:

- IN-SESS-01: that a primary host is online on one broker only. No test asserts it.
- IN-SESS-02: the clean session flag of the CONNECT. No test asserts it.
- IN-SESS-03: the QoS of the SUBSCRIBE, and the subscription error in the roles `secondary_passive` and `secondary_active`. No test asserts them.
- IN-SESS-04: that nothing is emitted when the connection is lost. The test asserts only the log line.
- IN-SESS-05, note: the exact counts are only recorded, and the seq gap of a dropped DATA message is not asserted. No test asserts it.
- IN-SESS-06, note: that the Management Console template sets no `client_id`. It was read from the template, which is in another repository.
- IN-STATE-03: the secondary roles with QoS 0 or 2, and their second connect. No test asserts it.
- IN-STATE-04: that a rebirth request is the first message in the role `secondary_active`. No test asserts it.
- IN-STATE-05, note: that the stored request is published before the SUBSCRIBE. The test only records the order.
- IN-STATE-08: the filters of the secondary roles with the default groups. No test asserts it.
- IN-STATE-09, note: the times 5.00 s and 1 ms are only recorded; the test asserts bounds.
- IN-STATE-10, note: the times are only recorded, and the 1 s cap and reset of the read delay and the retained STATE messages on connect are not asserted. No test asserts them.
- IN-STATE-12: a paho error from a connection drop during the subscription. No test asserts it.
- IN-BIRTH-01: a DBIRTH as the node's first message, and the absence of an online event. No test asserts them.
- IN-BIRTH-01, note: the internal online flag. Nothing reads it, so no test can observe it.
- IN-BIRTH-03: `spb_bdseq` on DDATA and DCMD messages. No test asserts it.
- IN-DATA-03: the request with `request_birth_on_connect: false`, and the throttle window and the whitespace gate for this reason. No test asserts them.
- IN-DATA-03, IN-DATA-04 and IN-SEQ-02: no rebirth request before the first connect. The input processes only messages of the subscriptions that the connect handler makes after paho connected (`sparkplug_plugin/sparkplug_b_input.go:555-571`). The default handler for other messages only logs (`:533-535`). So no DATA message reaches the connection check (`:1506`) before the first connect.
- IN-DATA-03, IN-DATA-04 and IN-SEQ-02: no rebirth request for an empty group ID or edge node ID. No test asserts it.
- IN-DATA-04, note: records created by a death or command message, and the seq gap request with `request_birth_on_connect: false`. No test asserts them; review round 2 observed them.
- IN-DATA-04: trailing whitespace and whitespace in the group ID. No test asserts them.
- IN-DATA-04 and IN-SEQ-02: a group ID or edge node ID with a tab. Mosquitto 2.1.4 disconnects a publisher whose topic contains a tab (IN-SEQ-02, note).
- IN-DATA-05: the value `false` and DATA messages. No test asserts them.
- IN-SEQ-01: a seq gap on a DDATA. No test asserts it.
- IN-SEQ-02: `birth_request_throttle`, its default of 1 s, a second request after the window, and the window shared with the seq gap reason. No test sets `birth_request_throttle`.
- IN-SEQ-02: no rebirth request after `Close`, QoS 2 while paho reconnects, the reconnect cases in the role `primary`, and the counters of a request that the gate stops. No test asserts them.
- IN-SEQ-03: a DDATA after the DDEATH. No test asserts it.
- IN-CMD-05, note: the node state record that an NCMD for an unknown node creates. No test asserts it.
- IN-VAL-01: array datatypes other than Int8Array and StringArray, Float infinities, and the `unsupported_value_drops` count of the second note for Template and extension values; the test asserts it for a DataSet value. No test asserts them.
- IN-ID-01: the levels after the fifth, an unknown message type, and no rebirth request for an undecodable payload in an active role. No test asserts them.
- IN-UMH-01: the location path values, the location `<edge_node>.<device>` of a successful conversion, the split at `:` and `.`, `_raw` as data contract, and the virtual path. No test asserts them; review round 2 observed the split of `a:b/c`.
- IN-UMH-01, note: the sanitization and trimming, `failed_no_value`, `skipped_insufficient_data`, `umh_conversion_error`, a metric name made only of separators, an empty location path, and a DBIRTH or DCMD without a device ID. No test asserts them; review round 4 observed the empty location path by calling the converter.

### Open readings and unverified statements

1. Runtime behaviour that depends on timing (OUT-CMD-05, IN-STATE-05) was first read from the code. Neither the runs of review rounds 1 to 3 nor the earlier TCK run tested it. The specification test suite forced the order of events with a proxy between the plugin and the broker and observed both (run 1, 2026-11-25).
2. Removed in review round 1: IN-SEQ-03 was observed against Mosquitto 2.
3. OUT-BIRTH-09 assumes that a second DBIRTH within one session is allowed. Both versions list `Device Control/Rebirth` "to request a new DBIRTH from a device" (2.2 p.59 §16.2; 3.0 chapter "Topics"), but neither says so for a DBIRTH that adds a metric.
4. OUT-BIRTH-11 follows the literal text of `payloads-dbirth-order`. 3.0 chapter "Operational Behavior", section "Device Session Establishment" says "A Device can publish a DBIRTH as long as an NBIRTH has been sent previously and the MQTT session is active", and that "at some point the device interface will need to provide a state". That text allows a device to be born later in the session. The team has to decide which reading applies.
5. IN-STATE-05: a rebirth NCMD can be published before the STATE birth, either triggered by a message that arrives right after the subscription, or stored by paho during a reconnect and sent while the connect handler runs. The specification test suite observed both, with the order forced by a proxy.
6. Who notices a difference, in section 4, is an assessment of typical peers. It was not tested against each named peer.
7. OUT-SESS-05 follows the reading that "the previous MQTT CONNECT packet" includes one sent before a process restart (3.0 `message-flow-edge-node-birth-publish-will-message-payload-bdSeq`; chapter "Payloads", section "NDEATH": a new CONNECT "must increment the bdSeq number"). `topics-nbirth-bdseq-increment` and 2.2 p.58 §16.1 say that bdSeq starts at zero, and they do not say whether a process restart is a start. The team has to decide which reading applies.
8. OUT-BIRTH-01, note: that a DATA or DBIRTH stored by the MQTT client during a reconnect is sent on the new connection with a seq of the earlier connection is an inference from the code of the output and of paho. OUT-BIRTH-03, note: that a `Write` in progress during a reconnect can take seq 0 before the NBIRTH and publish its DDATA before the NBIRTH is an inference from the same code. The specification test suite observed the first for a message that was unacknowledged when the connection was lost. It observed a `Write` in progress that published its DDATA on the new connection while the NBIRTH was unacknowledged. It could not force the seq 0 case; OUT-BIRTH-03, note, says why.
9. IN-BIRTH-01 counts the internal online flag as the online state that both versions ask a host to set. The flag has no reader, and consumers get no online event. The team has to decide whether that meets the "should" in 2.2 p.15 §7.1.2 and 3.0 chapter "Topics", section "Birth Message (NBIRTH)".
10. IN-CMD-04 follows the sentence in 3.0 chapter "Operational Behavior", introduction, item 1: "Only the Primary Host Application should have the permission to issue commands to Edge Nodes". Sections "Sparkplug Host Applications", "Edge Node NDATA and NCMD Messages" and "Commands" of the same chapter, and chapter "Introduction" ("Host Applications may also send Sparkplug NCMD or DCMD messages to Edge Nodes"), let any host application send NCMD. Sections "Edge Node NDATA and NCMD Messages" and "Commands" leave the restriction to ACLs. Both versions phrase the rule as a permission, which a broker enforces with ACLs. The team has to decide which reading applies.
11. OUT-STATE-01 and OUT-STATE-02: `operational-behavior-primary-application-state-with-multiple-servers-walk` and `operational-behavior-edge-node-birth-sequence-wait` state no condition. Read together with `operational-behavior-primary-application-state-with-multiple-servers-state-subs`, they apply only to an edge node configured with a Primary Host Application, and the output, which has no such setting, meets them. Read alone, they apply to every edge node with several brokers; then OUT-STATE-01 and OUT-STATE-02 break two MUST rules with several brokers in `mqtt.urls`. The team has to decide which reading applies.
12. OUT-BIRTH-10 counts 2.2 p.16 §7.3.1 (each device "will still need to provide this DBIRTH") as a rule of the kind "required" (section 1). The sentence has no "must" or "should". The team has to decide whether it is a rule. If it is not, the status is "Differs from 3.0 only".
13. IN-DATA-05 and IN-DATA-06 read the flag definitions in 2.2 p.47 §15.1.2 and 3.0 chapter "Payloads", section "Metric" as host rules. The texts define the flags and name no actor, except the 2.2 proto comments on p.44, which address the "real time tag" and "consuming clients". The input passes `is_historical` on, so whether a historical value is taken as current depends on its consumers. The team has to decide whether the flag definitions are rules for a host.
14. IN-STATE-04 counts 2.2 p.26 §8.4 ("The ONLY difference between a Primary Application MQTT client and all other clients that non-primary Client do NOT issue the STATE Birth/Death certificates") as a definition of a non-primary client. The sentence has no "must" or "should" and is not a flow step. The team has to decide whether it is a rule. If it is not, the status is "Differs from 3.0 only".
15. IN-SEQ-03 follows the reading that a host counts the DDEATH seq, because 3.0 requires the edge node to give the DDEATH the next seq (`topics-ddeath-seq-num`). 3.0 chapter "Operational Behavior", section "Sparkplug Host Application Message Ordering" names only NBIRTH, DBIRTH, NDATA and DDATA as the messages whose seq the host checks. A host that follows that sentence literally behaves like the input. The team has to decide which reading applies.
16. OUT-STATE-02 counts 2.2 p.30 §10 ("the Primary Application instance must be configured to publish a STATE Birth Certificate and all EoN nodes need to subscribe to this STATE message") as a rule of the kind "required" (section 1). The same page says that the EoN node "should issue a subscription". The team has to decide whether "need to subscribe" is a rule. If it is not, the marker of OUT-STATE-02 is "(SHOULD, non-default setting)".
17. IN-CMD-01 reads 2.2 p.46 §15.1.1 ("A sequence number must be included in the payload of every Sparkplug™ MQTT message") as a rule for the messages of an edge node. The NCMD definition on p.60 §16.5 lists no seq, and the NCMD example on p.66 §17.5 has none. 3.0 `payloads-sequence-num-always-included` limits the rule to messages "from an Edge Node". OUT-DEATH-03 applies the same sentence to the NDEATH, which an edge node publishes. If the team reads p.46 literally, the status of IN-CMD-01 is "Differs from 2.2 only".
18. IN-SEQ-02 counts the sentence "It is the responsibility of the Sparkplug Host Application to ensure that all messages arrive within a 'Reorder Timeout'" (3.0 chapter "Operational Behavior", section "Sparkplug Host Application Message Ordering") as met. The input acts like a host with a fixed reorder timeout of zero, and the same section says that "this timeout could be zero" where the broker delivers in order. Only the SHOULD of `operational-behavior-host-reordering-param`, a configurable timeout, is broken. Three further sentences support this reading: section "Sparkplug Host Application Receive Data" lets a host send a rebirth request when messages "can not be reordered within the sequence reordering timeout", the example in section "Sparkplug Host Application Message Ordering" says a reorder timer "SHOULD be started" at a gap, and chapter "Payloads", section "NCMD" says a rebirth "can be requested if a Host Application gets an out of order seq number". If the team reads the first sentence as a requirement to wait, the status is "Differs from 3.0 only" without "(SHOULD)".
19. OUT-SESS-01, OUT-SESS-11, IN-SESS-01 and IN-SESS-06 count 2.2 p.9 §3.7.1 ("From an MQTT client perspective, the client does need to provide a unique Client ID") as a rule of the kind "required" (section 1). The sentence has no "must" or "should". The team has to decide whether it is a rule. If it is not, the status of the four requirements is "Differs from 3.0 only", with their other markers.
20. OUT-DEATH-04 counts 2.2 p.16 §7.3.2 ("it is the responsibility of the EoN node to publish a DDEATH") and p.25 §8.3 step 8 ("the Sparkplug™ specification requires that an DDEATH be published") as rules of the kind "required" (section 1). p.67 §17.8 says the EoN node "should publish a DDEATH". The team has to decide whether the first two sentences are rules. If they are not, the status is "Differs from 2.2 and 3.0 (SHOULD in 2.2)".
21. IN-SEQ-01 and IN-SEQ-03 count the sentence "Sparkplug Host Applications are required to validate the order of messages arriving from Edge Nodes" (3.0 chapter "Operational Behavior", section "Sparkplug Host Application Message Ordering"; no tck-id) as a rule of the kind "required" (section 1). The team has to decide whether it is a rule. If it is not, neither version has a host rule on these points, and the status of both requirements is "Not covered by Sparkplug".
22. IN-DEATH-01 and IN-DEATH-05 count the time at which the input processes a death message as the time at which it received it. Both versions name the receive time: 2.2 p.15 §7.1.1 and p.16 §7.3.2 ("should note the time stamp when the NDEATH message was received"), 3.0 `operational-behavior-edge-node-termination-host-action-ndeath-node-offline` ("Immediately after receiving an NDEATH", "the current Host Application's system UTC time") and chapter "Operational Behavior", section "Edge Node Session Termination" ("the timestamp of receipt"). With a full buffer (IN-SESS-05) the two times differ by seconds; the specification test suite observed 2 s. The team has to decide whether the processing time counts as the receive time. If it does not, the status of IN-DEATH-01 is "Differs from 2.2 and 3.0 (SHOULD in 2.2, timing)" and the status of IN-DEATH-05 is "Differs from 2.2 and 3.0 (SHOULD in 2.2)".
23. IN-DATA-02 reads the alias definitions (2.2 p.47 §15.1.2 and 3.0 chapter "Payloads", section "Metric", field `alias`: "This is an unsigned 64-bit integer representing an optional alias") as a rule that a host resolves every alias value, also 0. The texts name no actor and contain no keyword. `payloads-alias-data-cmd-requirement` is a rule for the sender. The team has to decide whether the definitions are host rules. If they are not, the status is "Not covered by Sparkplug".
24. OUT-DATA-04 and OUT-VAL-03 count a `timestamp_ms` that the pipeline supplies as a UTC timestamp. The output cannot tell in which time zone a number was taken, and it converts a negative JSON integer to a number near 2^64. 2.2 p.47 §15.1.2 says it is "highly recommended" that the metric timestamp is in UTC, and 3.0 `payloads-metric-timestamp-in-UTC` says it MUST be in UTC. The team has to decide whether the output is responsible for the value it passes on. If it is, the status of both requirements is "Differs from 2.2 and 3.0 (SHOULD in 2.2)".

### Statements read from the code and never observed in a run

The statements below rest only on reading the code of the plugins and of paho, or on an inferred order of events. No run of review rounds 1 to 4, no TCK run and no run of the specification test suite observed them. "Parts without a test" in the section "How this document was checked" gives the reason each has no test.

- OUT-BIRTH-03, note: a `Write` that takes seq 0 of the new connection, so that the NBIRTH gets seq 1 (statement 8). A test cannot force this order; the note says why.
- OUT-BIRTH-09, note: a publish that fails because paho's outbound queue blocks for 30 seconds (paho `client.go:819-826`).
- IN-BIRTH-01, note: the internal online flag that nothing reads.
- IN-DATA-03, IN-DATA-04 and IN-SEQ-02: no rebirth request before the first connect.
- OUT-BIRTH-01: a rebirth NBIRTH that does not end the state after a failed NBIRTH publish (`sparkplug_plugin/sparkplug_b_output.go:496`, `:595`).
- OUT-BIRTH-01, note: with `mqtt.qos: 0`, a DATA or DBIRTH that paho discards while it reconnects, which `Write` reports as success (paho `client.go:779-782`).
- OUT-DATA-01, note: a skipped seq that reaches a host, which needs a publish that fails while the connection stays up.
- OUT-DATA-04: the Int64 range for a JSON integer and the UInt64 range for a string of digits.
- IN-DATA-03, IN-DATA-04 and IN-SEQ-02: no rebirth request for an empty group ID or edge node ID, and none after `Close`.
- IN-UMH-01, note: a DBIRTH or DCMD without a device ID, converted like a node-level metric.

### Rules that do not apply

- Broker rules, because benthos-umh ships no MQTT server: `conformance-mqtt-qos0`, `conformance-mqtt-qos1`, `conformance-mqtt-will-messages`, `conformance-mqtt-retained`, `conformance-mqtt-aware-basic`, `conformance-mqtt-aware-store`, `conformance-mqtt-aware-nbirth-mqtt-topic`, `conformance-mqtt-aware-nbirth-mqtt-retain`, `conformance-mqtt-aware-dbirth-mqtt-topic`, `conformance-mqtt-aware-dbirth-mqtt-retain`, `conformance-mqtt-aware-ndeath-timestamp`; 2.2 p.8 §3.1.
- MQTT 5.0 rules, because both plugins use MQTT 3.1.1: `principles-persistence-clean-session-50`, `message-flow-phid-sparkplug-clean-session-50`, `payloads-ndeath-will-message-publisher-disconnect-mqtt50`.
- Recommendations on the length of IDs, which the user chooses: 2.2 p.12 §6.1.2, p.13 §6.1.4-6.1.5 and 3.0 chapter "Topics", sections "group_id Element", "edge_node_id Element" and "device_id Element" (IDs SHOULD be as short as possible; no tck-id). The output's device ID is the `location_path`.
- Deployment properties, which the plugins cannot enforce: `intro-edge-node-id-uniqueness`, `topic-structure-namespace-unique-edge-node-descriptor`, `topic-structure-namespace-unique-device-id`, `topic-structure-namespace-duplicate-device-id-across-edge-node`, `payloads-nbirth-edge-node-descriptor`, `operational-behavior-host-application-host-id`; 2.2 p.13 §6.1.4-6.1.5 (uniqueness); 3.0 chapter "Operational Behavior", sections "Timestamps in Sparkplug" and "Edge Node Session Termination" (synchronised clocks; no tck-id).
- Templates, because the output never publishes them: `topics-nbirth-templates`, `payloads-template-definition-nbirth-only`, `payloads-template-definition-is-definition`, `payloads-template-definition-ref`, `payloads-template-definition-members`, `payloads-template-definition-nbirth`, `payloads-template-definition-parameters`, `payloads-template-definition-parameters-default`, `payloads-template-instance-is-definition`, `payloads-template-instance-ref`, `payloads-template-instance-members`, `payloads-template-instance-members-birth`, `payloads-template-instance-members-data`, `payloads-template-instance-parameters`, `payloads-template-version`, `payloads-template-ref-definition`, `payloads-template-ref-instance`, `payloads-template-is-definition`, `payloads-template-is-definition-definition`, `payloads-template-is-definition-instance`, `payloads-template-parameter-name-required`, `payloads-template-parameter-name-type`, `payloads-template-parameter-value-type`, `payloads-template-parameter-type-value`, `payloads-template-parameter-type-req`, `payloads-template-parameter-value`; 2.2 p.50-51 §15.1.10-15.1.11, p.56 §15.2.4, p.58 §16.1.
- DataSets, because the output never publishes them: `payloads-dataset-column-size`, `payloads-dataset-column-num-headers`, `payloads-dataset-types-def`, `payloads-dataset-types-num`, `payloads-dataset-types-type`, `payloads-dataset-types-value`, `payloads-dataset-parameter-type-req`, `payloads-template-dataset-value` (a DataSet rule despite its name, in section "DataSet.DataSetValue"); 2.2 p.49-50 §15.1.7-15.1.9, p.55 §15.2.3.
- PropertySets, because the output never publishes them: `payloads-propertyset-keys-array-size`, `payloads-propertyset-values-array-size`, `payloads-metric-propertyvalue-type-type`, `payloads-metric-propertyvalue-type-value`, `payloads-metric-propertyvalue-type-req`, `payloads-propertyset-quality-value-type`, `payloads-propertyset-quality-value-value`; 2.2 p.48-49 §15.1.4-15.1.6, p.53 §15.2.2.
- DCMD rules, because the input never sends a DCMD (its DCMD branch has no caller, `sparkplug_plugin/sparkplug_b_input.go:1542-1545`): `topics-dcmd-topic`, `topics-dcmd-mqtt`, `topics-dcmd-timestamp`, `topics-dcmd-payload`, `operational-behavior-data-commands-dcmd-verb`, `operational-behavior-data-commands-dcmd-metric-name`, `operational-behavior-data-commands-dcmd-metric-value`, `payloads-dcmd-timestamp`, `payloads-dcmd-seq`, `payloads-dcmd-qos`, `payloads-dcmd-retain`; 2.2 p.18 §7.7, p.60 §16.6.
- A host that disconnects without DISCONNECT, because the input always sends one: `host-topic-phid-death-payload-timestamp-disconnect-with-no-disconnect-packet`.
- Security, because it is a property of the deployment (TLS, authentication, ACLs): 3.0 chapter "Security" (no tck-id); 2.2 p.9 §3.7.2-3.7.3.
- High availability, because 3.0 marks the chapter as non-normative: 3.0 chapter "High Availability".
- MetaData, because the output never publishes it: 2.2 p.48 §15.1.3; 3.0 chapter "Payloads", section "MetaData" (no tck-id).
