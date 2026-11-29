# OPC UA (Output)

The **OPC UA output** plugin writes data into an OPC UA server, such as a PLC. It can check a write in two ways:

- The **programmable handshake** (Early access) runs the machine's own acknowledgement procedure, written as a short script, for every message. See [The programmable handshake](#the-programmable-handshake).
- The **deprecated read-back** reads each node again after writing it.

The plugin also supports dynamic configuration through interpolated fields.

> **Data Transformations**\
> It is recommended to perform JSON-to-field transformations _before_ this plugin (e.g., via Node-RED JavaScript or [Bloblang](https://www.benthos.dev/docs/guides/bloblang/about)). That way, you feed the final fields directly to this plugin without extra logic here.

## Dynamic Configuration Support

The OPC UA output plugin supports interpolated strings for the following fields:
- `nodeId` - Dynamically determine which OPC UA node to write to based on message content
- `dataType` - Dynamically determine the OPC UA data type based on message content

This enables use cases such as:
- Routing writes to different nodes based on message content
- Dynamically selecting data types based on message metadata
- Building flexible, reusable configurations

***

**Basic Configuration**

> **Deprecation notice**
>
> The read-back fields of `handshake` below (`enabled`, `readbackTimeoutMs`, `maxWriteAttempts`, `timeBetweenRetriesMs`) are deprecated. They still work. `nodeMappings` is not deprecated. To check that the machine acted on a write, use the [programmable handshake](#the-programmable-handshake) instead. A config cannot combine the deprecated read-back fields with the programmable handshake, or `nodeMappings` with a script.

```yaml
output:
  opcua:
    # endpoint, username, password, securityMode, securityPolicy, serverCertificateFingerprint, clientCertificate
    # see OPC UA Input for more information

    # Static configuration example
    nodeMappings:
      - nodeId: "ns=2;s=MySetpoint"
        valueFrom: "setpoint"   # The JSON field to write
        dataType: "Int32"       # OPC UA data type (required)
      - nodeId: "ns=2;s=MyEnableFlag"
        valueFrom: "enable_flag"
        dataType: "Boolean"     # OPC UA data type (required)

    handshake:
      enabled: true               # enable read-back
      readbackTimeoutMs: 2000     # how long to wait for the new value to appear

      maxWriteAttempts: 3         # how many times to retry if the write fails
      timeBetweenRetriesMs: 1000  # time (ms) between write retries
```

**Supported Data Types**

The OPC UA output plugin supports the following commonly used data types for writing to OPC UA servers:

* `Boolean`: True/false values
* `Byte`: 8-bit unsigned integer (0 to 255)
* `SByte`: 8-bit signed integer (-128 to 127)
* `Int16`: 16-bit signed integer
* `UInt16`: 16-bit unsigned integer
* `Int32`: 32-bit signed integer
* `UInt32`: 32-bit unsigned integer
* `Int64`: 64-bit signed integer
* `UInt64`: 64-bit unsigned integer
* `Float`: 32-bit floating-point number
* `Double`: 64-bit floating-point number
* `String`: UTF-8 encoded string
* `DateTime`: Date and time values

**Note:** When selecting a data type, ensure it matches the expected type on the OPC UA server. Mismatched types may cause write operations to fail or data to be interpreted incorrectly.

**Fields:**

| Field                              | Description                                                                                                                                                                                                                                                                                                                                                                              |
| ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **nodeMappings** (array)           | <p>List of nodes to write to, each with:<br>- <code>nodeId</code>: The OPC UA Node ID, e.g., <code>"ns=2;s=MyVariable"</code><br>- <code>valueFrom</code>: The JSON field name (string) in your message containing the final value.<br>- <code>dataType</code>: The OPC UA data type for the value (e.g., <code>"Boolean"</code>, <code>"Int32"</code>, <code>"Double"</code>, etc.)</p> |
| **handshake**                      | (Optional) Holds either the deprecated read-back fields below or the fields of the [programmable handshake](#the-programmable-handshake), never both.                                                                                                                                                                                                                                                     |
| **handshake.enabled**              | **Deprecated.** Default `true` (for safe writes). If `true`, the plugin attempts to read the node(s) after writing. If the new value doesn’t match, the write is considered failed.                                                                                                                                                                                                                      |
| **handshake.readbackTimeoutMs**    | **Deprecated.** How long to wait for the server to show the updated value (default 2000 ms). If it times out, the plugin fails (Benthos will not ACK the message). A value below 1 or above 3600000 (one hour) is refused when the config loads, even with `enabled: false`: above an hour it is a unit mistake far more often than an intention.                                                                                                        |
| **handshake.maxWriteAttempts**     | **Deprecated.** Number of write attempts if the server fails (default 1). A value below 1 is refused when the config loads, because it made the output report every message as written without sending anything.                                                                                                                                                                                                                                                                                                                                |
| **handshake.timeBetweenRetriesMs** | **Deprecated.** Delay between write attempts (default 1000 ms). A negative value or one above 3600000 (one hour) is refused when the config loads.                                                                                                                                                                                                                                                                             |

***

**Usage Example**

**Incoming Message** (e.g., from a Benthos input or pipeline):

```json
{
  "setpoint": 123,
  "enable_flag": true
}
```

**Plugin Configuration**:

```yaml
output:
  opcua:
    endpoint: "opc.tcp://192.168.0.10:4840"
    nodeMappings:
      - nodeId: "ns=2;s=MySetpoint"
        valueFrom: "setpoint"
        dataType: "Int32"
      - nodeId: "ns=2;s=MyEnableFlag"
        valueFrom: "enable_flag"
        dataType: "Boolean"

    handshake:
      enabled: true
      readbackTimeoutMs: 2000
      maxWriteAttempts: 3
      timeBetweenRetriesMs: 1000
```

**Behavior**:

1. The plugin connects to the OPC UA server at `opc.tcp://192.168.0.10:4840`.
2. It **writes** the field `setpoint=123` to node `ns=2;s=MySetpoint` and `enable_flag=true` to `ns=2;s=MyEnableFlag`.
3. Immediately after, it **reads** these nodes back:
   * If the server now reports `MySetpoint=123` and `MyEnableFlag=true`, the write is considered successful.
   * If the read times out after 2 s or shows a different value, the plugin fails the write. Benthos will _not_ ACK the message upstream, so it can be retried or routed to an error output.
4. Assuming success, the message is **acknowledged** and removed from the pipeline.

If, for example, the `ns=2;s=MyEnableFlag` node is read-only or the server rejects the update, the read-back will fail, causing the plugin to retry up to 3 times (`maxWriteAttempts`). If all attempts fail, Benthos escalates the failure.

***

**Read-back and acknowledgement**

> This section describes the **deprecated read-back**. For the programmable handshake, see [below](#the-programmable-handshake).

By default, the plugin **reads back** each node it wrote to confirm the new value appears. This ensures:

1. **Benthos Message ACK**: If the read-back fails or times out, the output plugin fails. Benthos will _not_ acknowledge the message upstream, and you can configure fallback or retry strategies.
2. **Consistent Setpoints**: If the OPC UA server discards or modifies the value, you’ll see an immediate error.

> **Disable** the read-back by setting `handshake.enabled: false` if you prefer no check (faster, but less safe).

**Example**: If you disable the read-back:

```yaml
handshake:
  enabled: false
```

The plugin will write to the OPC UA server but **not** confirm. It will “succeed” as soon as the write request is sent.

***

## The programmable handshake

> **Early access.** The programmable handshake is off until you set `handshake.script`. It can still change or break.

An OPC UA write tells you that the server accepted a value. It does not tell you that the machine acted on it. PLC programmers close that gap with a procedure of their own, called a handshake. For example: raise a request flag, wait for the machine's confirmation, then lower the flag again. Every machine has a different one.

The programmable handshake runs your machine's handshake for every message. You write the handshake as a short JavaScript script. The output runs the script once per message. Each run has one of three outcomes:

- **Delivered**: the script returned `opcua.success()`, normally after it saw the machine's confirmation. The output acknowledges the message.
- **Transient**: the run failed in a way that may fix itself, for example because the machine was busy or could not be reached. The output hands the message back, which means it does not acknowledge it, and the bridge retries it.
- **Persistent**: retrying will not help, or is not safe, for example because the message holds a value the machine refuses. The output hands the message back, and the bridge should send it to a dead-letter queue: an output, such as a file or a topic your team watches, that collects the messages a person must look at.

By default, the bridge retries every message the output hands back, without limit, a persistent one included. [Retries and the dead-letter queue](#retries-and-the-dead-letter-queue) shows how to limit that.

After every run, one of two cleanup blocks runs: `onSuccess` after a delivery and `onError` after any other outcome. `onError` runs even when the script was stopped at its deadline (`maxScriptRuntimeMs`), so the machine is not left half-way through the handshake.

> **A handshake does not prove which server answered.** The script trusts whatever server answers on `endpoint`. Anyone who can reach that address can pose as the machine and confirm a handshake the machine never saw. Only this combination checks the server:
>
> - `securityMode` set to `Sign` or `SignAndEncrypt`;
> - `securityPolicy` set to `Basic128Rsa15`, `Basic256` or `Basic256Sha256`;
> - `serverCertificateFingerprint` set to the server's fingerprint (see the [OPC UA input](../input/opc-ua-input.md)).
>
> With any other `securityPolicy`, the output connects without encryption and without checking the server. A missing fingerprint is only logged.

### Example: load a parameter set

A machine loads a parameter set when its `Apply` flag goes up. When it has loaded the set, it raises its own `Loaded` flag. Each message carries one parameter set.

**Incoming message**:

```json
{
  "parameters": [
    { "name": "Torque", "dataType": "Double", "value": 12.5 },
    { "name": "Count",  "dataType": "Int32",  "value": 4 }
  ]
}
```

**Configuration**:

```yaml
output:
  opcua:
    endpoint: "opc.tcp://192.168.0.10:4840"
    handshake:
      maxScriptRuntimeMs: 30000
      script: |
        const APPLY  = { nodeId: "ns=2;s=Machine.Apply", dataType: "Boolean" };
        const LOADED = { nodeId: "ns=2;s=Machine.Loaded" };

        // Is the machine ready? This step only reads, so a run that stops
        // here has changed nothing. Loaded must be down: a Loaded flag left
        // up by the last parameter set would end the wait below at once.
        // (!== means "is not exactly".)
        if (opcua.read(APPLY) !== false || opcua.read(LOADED) !== false) {
          return opcua.error_not_ready();
        }

        // Check every parameter before writing any of them. Only these
        // names may be written, each in its own type, so the message
        // cannot choose which node is written.
        const ALLOWED = { Torque: "Double", Count: "Int32" };
        const params = msg.parameters;
        for (const p of params) {
          if (ALLOWED[p.name] !== p.dataType) {
            return opcua.error_persistent("parameter not allowed: " + p.name);
          }
        }

        for (const p of params) {
          opcua.write({ nodeId: "ns=2;s=Machine." + p.name, dataType: p.dataType }, p.value);
        }

        // The committing write: the machine acts on this one, so it comes last.
        opcua.write(APPLY, true);

        // Wait up to 10 seconds for the machine's confirmation.
        // v => v === true is a small function: "the value v is exactly true".
        opcua.wait_until(LOADED, v => v === true, 10000);

        return opcua.success({ parameters: params.length });

      onSuccess: |
        opcua.write({ nodeId: "ns=2;s=Machine.Apply", dataType: "Boolean" }, false);

      onError: |
        opcua.write({ nodeId: "ns=2;s=Machine.Apply", dataType: "Boolean" }, false);
```

**What happens**:

1. The script reads `Apply` and `Loaded`. If either flag is up, the machine is still busy with the last parameter set. The run ends with `error_not_ready()`, which is transient, and the bridge retries the message later.
2. If a parameter is not in `ALLOWED`, or has another type, the run ends as persistent before anything is written.
3. The script writes each parameter to its own node, then raises `Apply`.
4. When `Loaded` comes up within 10 seconds, the run is delivered. `onSuccess` lowers `Apply`, and the machine is ready for the next message.
5. After every other outcome, the busy machine of step 1 included, `onError` lowers `Apply`. Without `onError`, the first failed run would leave `Apply` up. Step 1 would then refuse every later message until someone lowered the flag by hand. If the write in `onError` fails, the run is persistent.

If `Loaded` does not come up in time, the run is transient, and the bridge retries the message. That is safe for this machine, because loading the same parameter set twice leaves it in the same state. The next example shows a machine where it is not safe.

### Example: send a recipe when the machine asks for one

This machine raises `Request` when it needs a new recipe. The script lowers `Request`, writes the recipe and raises the `Ack` flag. The machine takes the recipe when `Ack` goes up, and lowers `Ack` itself when it is done. Nothing on the machine says which recipe it holds.

**Incoming message**:

```json
{
  "recipe": {
    "name": "Bracket-A",
    "points": [ { "x_mm": 12.5, "y_mm": 40.0 }, { "x_mm": 80.25, "y_mm": 40.0 } ]
  }
}
```

**Configuration**:

```yaml
output:
  opcua:
    endpoint: "opc.tcp://192.168.0.20:4840"
    handshake:
      # Every value is one round trip, and a large recipe has hundreds of
      # values. Send one test message, measure how long the run takes,
      # and set this well above that.
      maxScriptRuntimeMs: 180000
      script: |
        const REQUEST = { nodeId: "ns=2;s=Press.Request", dataType: "Boolean" };
        const ACK     = { nodeId: "ns=2;s=Press.Ack",     dataType: "Boolean" };
        const point   = name => ({ nodeId: "ns=2;s=Press.Recipe." + name, dataType: "Int32" });

        // The machine must be asking, and the last Ack must be gone.
        if (opcua.read(REQUEST) !== true || opcua.read(ACK) !== false) {
          return opcua.error_not_ready();
        }

        // This machine expects its request to be cleared before the recipe arrives.
        opcua.write(REQUEST, false);

        const r = msg.recipe;
        opcua.write({ nodeId: "ns=2;s=Press.Recipe.Name", dataType: "String" }, r.name);
        for (let i = 0; i < r.points.length; i++) {
          // The PLC holds positions in hundredths of a millimeter.
          opcua.write(point("X" + (i + 1)), Math.round(r.points[i].x_mm * 100));
          opcua.write(point("Y" + (i + 1)), Math.round(r.points[i].y_mm * 100));
        }
        opcua.write({ nodeId: "ns=2;s=Press.Recipe.PointCount", dataType: "Int16" }, r.points.length);

        // The committing write, last. If any write above failed, the run
        // has already ended, Ack stays down, and the machine never takes
        // half a recipe.
        opcua.write(ACK, true);

        // The machine lowers Ack when it has taken the recipe. If it does
        // not, nobody knows whether the recipe was loaded, so a person
        // should look: the wait ends the run as persistent, not transient.
        opcua.wait_until(ACK, v => v === false, 30000, { onTimeout: "persistent" });

        return opcua.success({ recipe: r.name, points: r.points.length });

      # onSuccess and onError are left out on purpose.
      # After a delivery, the machine has already lowered Ack itself.
      # After a failure, Ack is either still down, or up because every
      # recipe write succeeded; lowering it would cancel a good transfer.
      # Writing Request would clear a new request the machine raised since.
```

**What happens**:

1. If the machine is not asking for a recipe, or `Ack` is still up from the last one, the run ends with `error_not_ready()`.
2. The script lowers `Request`, writes the recipe, and raises `Ack` last.
3. When the machine lowers `Ack` within 30 seconds, the run is delivered.
4. If a recipe write fails, the run ends before `Ack` goes up, so the machine does not take the recipe. `Request` is already down, so each retry ends with `error_not_ready()` until the machine asks again.
5. If `Ack` stays up, the run ends as persistent, and the message goes to the dead-letter queue.

This example does not make a repeated message harmless (rule 8 below). If the connection drops after `Ack` went up, the run is transient, and the bridge retries it. If the machine has meanwhile asked for its next recipe, the retry sends the old recipe as the answer. To prevent that, give the PLC a field that holds a recipe ID, write the ID from the message with the recipe, and have the script check it before raising `Ack`.

### Rules for a script

1. **Check that the machine is ready, with reads only.** A run that stops during the check has changed nothing, so retrying it is safe. Return `error_not_ready()` when the machine is busy or not in remote mode, meaning it does not take commands from outside.
2. **Require the confirmation flag to be down before you start.** A flag left up by the last message ends the next wait at once, and the run reports a delivery that never happened.
3. **Make the committing write the last write.** The committing write is the one the machine acts on, such as `Apply` or `Ack` above. Write everything the machine needs before it, and nothing after it.
4. **Write `onError` for the worst moment.** It runs after every outcome except a delivery, so it must be safe when the script wrote nothing, and when the machine has already acted. It returns the machine to idle. It cannot undo a write.
5. **Keep each deadline well above the waits.** The deadline only stops a script that hangs. A script stopped at its deadline in the middle of a transfer ends as persistent.
6. **Do not let the message choose the node.** Take node IDs and data types from a fixed list, as the first example does. Otherwise, whoever writes the message chooses which node is written.
7. **Catch only the failures you expect.** See [Handling a failure yourself](#handling-a-failure-yourself).
8. **Make a repeated message harmless.** A message can arrive twice, for example after a restart, and the script then runs again from the top. Either the run writes the same values each time, as in the first example, or the message carries an idempotency key: an ID that stays the same when the message is repeated. The machine holds the key, and the script checks it before the committing write.
9. **Agree on the machine's side with the PLC programmer.** The machine must publish flags the script can read for rules 1 and 2. Without them, no script can tell a busy machine from a ready one, and the handshake is not safe to use. If the script clears a request flag, as in the second example, the machine must raise it again after its own timeout. Otherwise, a failed transfer leaves the machine waiting forever.

### Retries and the dead-letter queue

The output never retries a run by itself. It hands the message back with an error, and the bridge decides what happens next. When a run has an outcome, the error text starts with `handshake ended transient:` or `handshake ended persistent:`. A failed connection, or a run interrupted because the output is stopping, has no such prefix.

No other field carries the outcome yet, so Benthos's own components treat both outcomes alike. By default, the bridge's input replays every message the output hands back until it is acknowledged (`auto_replay_nacks`), a persistent one included. To stop that, wrap the output in `retry`, which limits the retries, and `fallback`, which sends a message that still fails to the next output, the dead-letter queue:

```yaml
output:
  fallback:
    - retry:
        max_retries: 10
        backoff:
          initial_interval: 5s
          max_interval: 5m
        output:
          opcua:
            endpoint: "opc.tcp://192.168.0.10:4840"
            handshake:
              script: |
                // your handshake
                return opcua.success();
    # The dead-letter queue. Use an output your team watches.
    # The file output writes only the message, not the error;
    # the error is in the bridge's log.
    - file:
        path: ./opcua-dead-letter.jsonl
        codec: lines
```

Because `retry` cannot read the outcome, it treats all of them alike:

- A persistent message is retried too, up to `max_retries`. Each retry runs the script and `onError` again.
- A transient message, a busy machine included, goes to the dead-letter queue once `max_retries` runs out.

So choose `max_retries` and `backoff` to cover the longest time the machine can stay busy or unreachable. `max_retries: 0` means no limit.

### Configuration

| Field | Default | Description |
|---|---|---|
| `handshake.script` | none, required | The handshake, in JavaScript. Runs once per message, and keeps nothing from the last message. Must end by returning one of the [four endings](#how-a-run-ends). |
| `handshake.onSuccess` | empty | Runs after a delivered run. Usually lowers the flag that made the machine act. |
| `handshake.onError` | empty | Runs after every other run, including one stopped at its deadline. Returns the machine to a state in which it can take the next message. |
| `handshake.maxScriptRuntimeMs` | `120000` | The script's deadline in milliseconds. Set it well above the waits the script performs. The `wait_until` timeouts written as plain numbers in the script must add up to less than this, or the output does not start. |
| `handshake.maxOnSuccessRuntimeMs` | `15000` | The deadline of `onSuccess`. A cleanup block is usually one or two writes. |
| `handshake.maxOnErrorRuntimeMs` | `15000` | The deadline of `onError`. |

A deadline must be between 1 and 3600000 (one hour). There is no way to turn a deadline off, because a cleanup block without one could stall the output forever with nothing in the log.

The `handshake` block holds the settings for both ways of checking a write: the deprecated read-back fields (`enabled`, `readbackTimeoutMs`, `maxWriteAttempts`, `timeBetweenRetriesMs`) or the fields above, never both. Only the fields you write count: the defaults of the deprecated read-back fields do not conflict with `script`.

### Refused at startup

The output does not start, and the error says why, when:

- `script`, `onSuccess` or `onError` does not compile;
- a field of the programmable handshake is set, but `script` is missing or empty;
- a deprecated read-back field and a field of the programmable handshake are both set;
- `nodeMappings` and a field of the programmable handshake are both set;
- neither `script` nor a `nodeMappings` entry is set;
- a deadline is below 1 or above 3600000;
- the `wait_until` timeouts written as plain numbers in a block add up to more than that block's deadline;
- the fourth argument of a `wait_until`, written out in the script, names an option other than `pollMs` and `onTimeout`, or sets `onTimeout` to a text other than `"transient"` and `"persistent"`;
- `handshake.maxWriteAttempts` is below 1, `handshake.readbackTimeoutMs` is below 1 or above 3600000, or `handshake.timeBetweenRetriesMs` is below 0 or above 3600000.

A value the script calculates cannot be checked at startup. A calculated timeout or `pollMs` that is negative, `NaN` or above one hour ends the run as persistent, unless the script catches the error. A calculated timeout that is longer than the time left before the deadline is shortened to that time.

### Addresses

Every function takes an address, which is a JavaScript object:

```js
{ nodeId: "ns=2;s=Machine.Setpoint", dataType: "Int32" }
```

- `nodeId` (required): the node, written as in any OPC UA client, such as `ns=2;s=MyVariable`, `ns=3;i=1000` or `i=85`.
- `dataType` (required for `write`, optional otherwise): one of the types listed under **Supported Data Types** above. On a Siemens PLC, `INT` is `Int16`, `DINT` is `Int32`, `REAL` is `Float` and `LREAL` is `Double`.
- `objectId` (required for `call_method`): the object the method belongs to. `nodeId` is then the method.

Other fields in an address are ignored, so a script keeps working when a later release adds one.

### Functions

The script sees the incoming message as `msg`. A message `{"setpoint": 42}` gives `msg.setpoint`, which is `42`. The script talks to the machine through four functions:

| Function | Returns | Description |
|---|---|---|
| `opcua.read(address)` | the node's value | See [Reading values](#reading-values). |
| `opcua.write(address, value)` | nothing | Writes one value in the address's `dataType`. See [Writing values](#writing-values). |
| `opcua.wait_until(address, check, timeoutMs, options)` | the value that passed the check | Reads the node again and again until `check(value)` returns true, or until `timeoutMs` has passed. See [Waiting](#waiting). |
| `opcua.call_method(address, inputs)` | the method's output arguments, as an array | Calls the method `address.nodeId` on the object `address.objectId`. `inputs` is an array, in the order the method declares its arguments, and each input is converted to the declared type with the rules of `write`. |

The examples use a little JavaScript beyond these functions: `const` and `let` name a value, `===` and `!==` compare strictly (the number `1` is not equal to `true`), and `v => v === true` is a short function. For more, see the [JavaScript guide](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Guide).

#### Reading values

`opcua.read` returns `true` or `false` for `Boolean`, a number for the number types, a string for `String`, a date string such as `"2024-03-15T12:00:00Z"` for `DateTime`, and an array for a node that holds an array.

- A *Bad* status ends the run. An *Uncertain* status still returns the value, because KEPServerEX, for example, answers the first read of a healthy tag that way.
- An `Int64` or `UInt64` value beyond ±2^53 ends the run as persistent, because the script could not hold it exactly.
- A value of a type the script cannot hold, such as `ByteString`, `Guid`, `LocalizedText` or a structure, ends the run as persistent.

#### Writing values

`opcua.write` never rounds or clamps an integer. A value it cannot write ends the run as persistent, and nothing is sent:

- The integer types take whole numbers only: `42.0` works, `42.5` does not. The value must fit the type.
- Integers are exact up to 2^53 (9007199254740992), because JavaScript holds every number as a 64-bit floating-point number. A larger integer is refused, whether it came from the message or the script calculated it.
- `Boolean` takes only `true` or `false`, and `String` only a string.
- `DateTime` takes a date string such as `"2024-03-15T12:00:00Z"`. A string without a time zone, such as `"2024-03-15 12:00:00"` or `"2024-03-15"`, is read as UTC.
- `Double` and `Float` take any finite number and round it to their precision. They refuse `NaN` (not a number) and infinity. A `Float` has 32-bit precision, so compare a `Float` you read back with a tolerance, not with `===`.
- A node that holds an array cannot be written. A node that holds one element of an array, such as `ns=3;s="DB"."Values"[5]` on a Siemens PLC, is written like any other node.

A write or `call_method` that the server answers with any status other than *Good* fails. That includes *Uncertain* and *Good* variants such as `GoodClamped`, which end the run as transient.

#### Waiting

`opcua.wait_until(address, check, timeoutMs, options)` reads the node every 100 ms. `options` is optional:

- `{ pollMs: 20 }` reads more often, for a fast machine. A larger value loads a slow server less.
- `{ onTimeout: "persistent" }` makes a wait that runs out end the run as persistent instead of transient. Use it when a wait that runs out leaves the machine in an unknown state, as in the second example.

A wait that runs out ends the run even if the script catches it, and every later call in that run fails. Inside `onSuccess` and `onError`, `onTimeout` is ignored: a wait that runs out there means the block did not finish (see [Cleanup blocks](#cleanup-blocks)).

#### Handling a failure yourself

A call that fails ends the run on its own, with the right outcome, so a script does not need to handle failures. If you expect a call to fail, catch it with `try` and `catch`, and the script keeps running. This does not work for a `wait_until` that runs out.

```javascript
const SETPOINT = { nodeId: "ns=2;s=Setpoint", dataType: "Int32" };
let serial = null;
try {
  serial = opcua.read({ nodeId: "ns=2;s=Serial" });   // not every machine has this node
} catch (e) {
  // carry on without the serial number
}
opcua.write(SETPOINT, msg.setpoint);
return opcua.success({ serial: serial });
```

After a catch, the ending the script returns decides the outcome. The example above delivers the message even though the read failed. So catch only the calls you expect to fail, not the whole script. A `catch` around a write the machine refused hides the refusal: the message is acknowledged, and the machine never got the value.

### How a run ends

The script ends by returning one of four endings: `success`, `error_not_ready`, `error_transient` or `error_persistent`. `detail` is optional: a string or an object that goes into the error text. A run can also end without one of them, for example when a call fails.

| How the run ended | Outcome | What the bridge should do |
|---|---|---|
| `return opcua.success(obj)` | delivered | Nothing. The message is acknowledged. `obj` is optional, and is written only to the output's debug log. |
| `return opcua.error_not_ready()` | transient | Retry later. The machine is busy or not in remote mode, which is a normal answer. |
| `return opcua.error_transient(detail)` | transient | Retry later. |
| `return opcua.error_persistent(detail)` | persistent | Send it to the dead-letter queue. |
| A call failed because the machine could not be reached, the network timed out, or the session was lost. | transient | Retry later. |
| A call failed with a status the server would give again for the same request (listed below). | persistent | Send it to the dead-letter queue. |
| A value could not be written, an address is wrong, the script threw an error it did not catch, or the script ended without returning an ending. | persistent | Send it to the dead-letter queue. |
| A `wait_until` ran out. | transient, or persistent with `{ onTimeout: "persistent" }` | Transient: retry later. Persistent: send it to the dead-letter queue. |
| The script reached its deadline. | persistent | Send it to the dead-letter queue. The deadline is configuration, so a retry will not help. |
| `onError` did not finish. | persistent | Send it to the dead-letter queue. The machine's state is unknown. |
| `onSuccess` did not finish. | delivered | Nothing. The machine has the data; the failure is logged as a warning. |
| The message is not a JSON object. | persistent | Send it to the dead-letter queue. The script never runs, and neither does a cleanup block. |
| The output was stopping. | none | The message is handed back without an outcome. Whether it is retried after the restart depends on the bridge's input. If `onError` did not finish, the run is persistent instead. |

These statuses are persistent, because the server gives them again for the same request: `BadTypeMismatch`, `BadNodeIdUnknown`, `BadNodeIdInvalid`, `BadAttributeIdInvalid`, `BadIndexRangeInvalid`, `BadIndexRangeNoData`, `BadNotWritable`, `BadNotReadable`, `BadOutOfRange`, `BadNotSupported`, `BadNotFound`, `BadObjectDeleted`, `BadWriteNotSupported`, `BadUserAccessDenied`, `BadServiceUnsupported`, `BadMethodInvalid`, `BadArgumentsMissing`, `BadInvalidArgument` and `BadTooManyArguments`. Every other status is transient.

### Cleanup blocks

Exactly one cleanup block runs after every run: `onSuccess` after a delivery, and `onError` after any other outcome. Their job is to return the machine to idle.

The blocks see only the machine. They do not see `msg` or the script's variables, and they cannot change the outcome to a delivery. They use the same four functions. They run on their own deadline, even while the output is stopping, so stopping the output can take up to `maxOnErrorRuntimeMs` longer.

A block has not finished when:

- its deadline ran out;
- a write or `call_method` in it failed;
- a `wait_until` in it ran out.

Then nobody knows what state the machine is in. After a failed run, the run becomes persistent, whatever the failure was. After a delivery, the delivery stands, because the machine has the data, and the failure is logged as a warning.

A failed `read` is the exception, because a read cannot change the machine. A block can try a read, catch the failure and carry on. A read inside a `wait_until` is not an exception: the wait ran out, so the rest of the block never ran.

### Migrating from the deprecated read-back

The deprecated read-back still works. One thing changes on upgrade: some values that used to load are now refused at startup. `maxWriteAttempts: 0`, for example, acknowledged every message without writing it. The refused values are `maxWriteAttempts` below 1, `readbackTimeoutMs` below 1 or above 3600000, and `timeBetweenRetriesMs` below 0 or above 3600000. Any other config that uses only the deprecated read-back behaves as before.

When you move a config to the programmable handshake:

- **A plain write with no check** (`handshake.enabled: false`): use a script that only writes and returns `opcua.success()`.
- **A write with read-back** (`enabled: true`): replace the `nodeMappings` with a script that writes, reads back and compares:

  ```yaml
  handshake:
    script: |
      const SETPOINT = { nodeId: "ns=2;s=MySetpoint", dataType: "Int32" };
      opcua.write(SETPOINT, msg.setpoint);
      if (opcua.read(SETPOINT) !== msg.setpoint) {
        return opcua.error_persistent("setpoint did not stick");
      }
      return opcua.success({ setpoint: msg.setpoint });
  ```

- **Values are converted strictly in a script.** The deprecated read-back converts loosely. It turns the string `"123"` into an `Int32`, `0` and `1` into a `Boolean`, and `42.5` into `42`. A script's `opcua.write` refuses all three as persistent. If your messages carry values like these, convert them in the script, or before the output.
- **Large integers.** The deprecated read-back writes an integer above 2^53 (9007199254740992) rounded, and reports success. A script refuses it.
- **Write retries** (`maxWriteAttempts`, `timeBetweenRetriesMs`) move out of the output and into the bridge (see [Retries and the dead-letter queue](#retries-and-the-dead-letter-queue)). Retrying inside the output could run half a handshake again on a machine that already acted on the first half.

***

## Delivery guarantees

- **Delivery**: at-least-once. The output acknowledges a message only after a delivered run, and hands back every other message, so a message can run more than once. A run that ended early can still have changed the machine. Delivered means the script returned `success`, so it proves only what the script checked: a script that returns `success` without waiting for the machine proves only that the server accepted the writes. A run interrupted because the output is stopping is handed back without an outcome. The deprecated read-back retries a failed write by itself, up to `maxWriteAttempts`, and then fails without an outcome.
- **State**: the output keeps nothing about a message. A repeated message runs the script again from the top, and nothing recognizes the repeat. The connection and its settings last as long as the output.
- **Time**: the output does not use the message's timestamps, and does not check time-series data. The deadlines bound the script, `onSuccess` and `onError`, including a call the server does not answer. Each `wait_until` stops at its own timeout or at its block's deadline, whichever comes first. The deadlines come only from the config; a timeout can come from the message.
- **Errors**: every run that is not delivered is handed back to the bridge with its outcome in the error text (see [How a run ends](#how-a-run-ends)). The output does not retry and does not send anything to a dead-letter queue itself. By default the bridge retries without limit, which eventually holds up later messages; [Retries and the dead-letter queue](#retries-and-the-dead-letter-queue) shows how to limit that. An error quotes at most about 128 bytes of a value that could not be converted; other text, such as the `detail` a script passes, is not shortened. A lost connection shows up as the error the call hit, such as `EOF` (the server closed the connection) or `write: broken pipe`, and is transient. With `autoReconnect` on, the client rebuilds the session, and the next message is written without a log entry. With it off, which is the default, every later write fails until the output is restarted, so the retries cannot fix it.
- **Limits**:
  - Not suited for a machine that publishes no state the script can read (rule 9 under [Rules for a script](#rules-for-a-script)).
  - One message is handled at a time per output. A machine with two different handshakes needs two outputs and two connections, and some servers, such as some Siemens PLCs, drop one connection when the other opens.
  - Every `read` and `write` is one round trip; nothing is batched. A recipe of 640 values costs 640 round trips. A `call_method` costs three, because it first looks up the method's input arguments.
  - Two reads in a script can come from two different PLC cycles, so the machine can change between them.
  - Not exactly-once: a message can reach the machine twice.
  - If nothing on the machine identifies a request, a repeated message can send an old recipe as the answer to a new request.
  - Nothing runs a failed cleanup block again, so the machine stays where the block left it until a person resets it.
  - A run that stopped part-way is not resumed; the message runs again from the top.
  - The bridge cannot route on the outcome yet: the outcome is only in the error text, and the object `success` returns reaches only the debug log.

***

## Dynamic Configuration Example

The OPC UA output plugin supports dynamic node IDs using interpolated fields:

```yaml
output:
  opcua:
    endpoint: "opc.tcp://localhost:4840"

    # Dynamic node mapping based on message content
    nodeMappings:
      - nodeId: "${! json(\"target_node\") }"     # Node ID from message field
        valueFrom: "value"
        dataType: "${! json(\"dataType\") }"      # Data type from message field
```

**Example with message routing:**

```yaml
pipeline:
  processors:
    - mapping: |
        # Route to different nodes based on tag type
        root.target_node = match this.tag_type {
          "color" => "ns=2;s=[default]/PaintRoom1/Spraytan1/Color",
          "speed" => "ns=2;s=[default]/PaintRoom1/Spraytan1/Speed",
          "temp"  => "ns=2;s=[default]/PaintRoom1/Spraytan1/Temperature"
        }
        # Set appropriate data type based on tag type
        root.target_datatype = match this.tag_type {
          "color" => "String",
          "speed" => "Double", 
          "temp"  => "Float"
        }
        root.value = this.tag_value

output:
  opcua:
    endpoint: "opc.tcp://plc.factory.local:4840"
    nodeMappings:
      - nodeId: "${! json(\"target_node\") }"
        valueFrom: "value"
        dataType: "${! json(\"target_datatype\") }"
```

This enables building reusable configurations that adapt to different environments and message types without hardcoding node paths.
