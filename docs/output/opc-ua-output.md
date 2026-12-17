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
> The read-back fields (`enabled`, `readbackTimeoutMs`, `maxWriteAttempts`, `timeBetweenRetriesMs`) are deprecated. They still work, but they have moved from `handshake` into their own `readback` block: a config that still names one of them under `handshake` does not start (see [Migrating from the deprecated read-back](#migrating-from-the-deprecated-read-back)). A config that omits `readback` keeps the read-back with its defaults, exactly as before. `nodeMappings` is not deprecated. To check that the machine acted on a write, use the [programmable handshake](#the-programmable-handshake) instead. A config cannot set a `readback` field together with a field of the programmable handshake, or `nodeMappings` with a script.

```yaml
output:
  opcua:
    # endpoint, username, password, securityMode, securityPolicy, serverCertificateFingerprint, clientCertificate
    # see OPC UA Input for more information

    autoReconnect: true     # default. The bridge rebuilds a lost session by
                            # itself. With false, one network interruption
                            # stops every later write until the bridge is
                            # restarted.

    # Static configuration example
    nodeMappings:
      - nodeId: "ns=2;s=MySetpoint"
        valueFrom: "setpoint"   # The JSON field to write
        dataType: "Int32"       # OPC UA data type (required)
      - nodeId: "ns=2;s=MyEnableFlag"
        valueFrom: "enable_flag"
        dataType: "Boolean"     # OPC UA data type (required)

    readback:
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
| **handshake**                      | (Optional) Holds the fields of the [programmable handshake](#the-programmable-handshake) below, and nothing else: the deprecated read-back fields have moved into their own `readback` block.                                                                                                                                                                                                                                                     |
| **readback**                       | (Optional) Holds the deprecated read-back fields below. A config that omits the block gets their defaults. A config cannot set one of these fields together with a field of the programmable handshake.                                                                                                                                                                                                                                             |
| **readback.enabled**               | **Deprecated.** Default `true` (for safe writes). If `true`, the plugin attempts to read the node(s) after writing. If the new value doesn’t match, the write is considered failed.                                                                                                                                                                                                                      |
| **readback.readbackTimeoutMs**     | **Deprecated.** How long to wait for the server to show the updated value (default 2000 ms). If it times out, the plugin fails (Benthos will not ACK the message). With `enabled: true`, a value below 1 or above 3600000 (one hour) is refused when the config loads: above an hour it is a unit mistake far more often than an intention. With `enabled: false` the value is not used and not checked.                                                                                                        |
| **readback.maxWriteAttempts**      | **Deprecated.** Number of write attempts if the server fails (default 1). A value below 1 is refused when the config loads, because it made the output report every message as written without sending anything.                                                                                                                                                                                                                                                                                                                                |
| **readback.timeBetweenRetriesMs**  | **Deprecated.** Delay between write attempts (default 1000 ms). With `maxWriteAttempts` above 1, a negative value or one above 3600000 (one hour) is refused when the config loads. With one attempt the delay is not used and not checked.                                                                                                                                                                                                                                                                             |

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

    readback:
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

> **Disable** the read-back by setting `readback.enabled: false` if you prefer no check (faster, but less safe).

**Example**: If you disable the read-back:

```yaml
readback:
  enabled: false
```

The plugin will write to the OPC UA server but **not** confirm. It will “succeed” as soon as the write request is sent.

***

## The programmable handshake

> **Early access.** The programmable handshake is off until you set `handshake.script`. It can still change or break.

An OPC UA write tells you that the server accepted a value. It does not tell you that the machine acted on it. PLC programmers close that gap with a procedure of their own, called a handshake. For example: raise a request flag, wait for the machine's confirmation, then lower the flag again. Every machine has a different one.

The programmable handshake runs your machine's handshake for every message. You write the handshake as a short JavaScript script. The output runs the script once per message. Each run has one of three outcomes:

- **Delivered**: the script returned `opcua.success()`, normally after it saw the machine's confirmation. The output acknowledges the message: it tells the bridge's input that the message is done.
- **Transient**: the run failed in a way that may fix itself, for example because the machine was busy or could not be reached. The output hands the message back, which means it does not acknowledge it, and the bridge retries it.
- **Persistent**: retrying will not help, or is not safe, for example because the message holds a value the machine refuses. The output hands the message back, and the bridge should send it to a dead-letter queue. A dead-letter queue is an output, such as a file or a topic your team watches, that collects the messages a person must look at.

What happens to a message the output hands back depends on the bridge's input. Some inputs retry it without limit, a persistent one included, which holds up later messages. The `uns` input does not retry it at all: the message is lost once a later message is acknowledged. [Retries and the dead-letter queue](#retries-and-the-dead-letter-queue) shows how to retry a limited number of times and keep every message that still fails.

After every run, one of two cleanup blocks runs: `onSuccess` after a delivery, and `onError` after every other run. `onError` runs even when the script was stopped at its deadline (`maxScriptRuntimeMs`), or interrupted because the output is stopping, so the machine is not left half-way through the handshake. The one exception is a write that arrives while the output is already stopping: that run is refused before it starts, and neither the script nor a cleanup runs, because the machine was never asked for anything.

> **A handshake does not prove which server answered.** The script trusts whatever server answers on `endpoint`. Anyone who can reach that address can pose as the machine and confirm a handshake the machine never saw. The output checks the server only with all three of these settings:
>
> - `securityMode` set to `Sign` or `SignAndEncrypt`;
> - `securityPolicy` set to `Basic128Rsa15`, `Basic256` or `Basic256Sha256`;
> - `serverCertificateFingerprint` set to the server's fingerprint (see the [OPC UA input](../input/opc-ua-input.md)).
>
> With these, a server whose fingerprint does not match is refused. Without a fingerprint, the output logs a message and connects anyway. With any other `securityMode` or `securityPolicy`, the output does not check the server: it connects to an endpoint without encryption, or, with `directConnect`, it uses the given settings and only logs a fingerprint that does not match.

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

        // Is the machine ready? This step only reads. onError still runs
        // after it and lowers Apply. Loaded must be down: a Loaded flag left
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
5. After every run that is not delivered, including a busy machine in step 1, `onError` lowers `Apply`. Without `onError`, the first failed run would leave `Apply` up. Step 1 would then refuse every later message until someone lowered the flag by hand. If the write in `onError` fails, the run is persistent.

This example assumes two things about the machine. Only this bridge writes `Apply`, because `onError` cannot tell who raised it and lowers it in every case. And the machine latches a request once `Apply` has gone up, so lowering `Apply` early does not cancel a load in progress.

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

This example does not make a repeated message harmless. If the connection drops after `Ack` went up, the run is transient, and the bridge retries it. If the machine has meanwhile asked for its next recipe, the retry sends the old recipe as the answer. To prevent that, send an idempotency key with the recipe, as rule 10 below shows.

### Rules for a script

1. **Wait for a state, read for a value.** Use `wait_until` when you are waiting for the machine to be in a state, such as ready or finished. Use `read` when you want a value to compare or carry, such as an idempotency key. A read that fails before the script has written anything costs nothing: the machine has not been changed, and the bridge re-runs the script from the top. A read that fails after a write, even one before the committing write, leaves that write on the machine.
2. **Start with a wait.** A server that has just connected to its device answers the first read or two under a status that clears. Whichever operation goes first absorbs that, so make it the readiness wait and the rest of the run talks to a settled server.
3. **Check that the machine is ready, with reads only.** The check itself writes nothing, so retrying it is safe. `onError` still runs after it (rule 6). Return `error_not_ready()` when the machine is busy or not in remote mode, meaning it does not take commands from outside.
4. **Require the confirmation flag to be down before you start.** A flag left up by the last message ends the next wait at once, and the run reports a delivery that never happened.
5. **Make the committing write the last write.** The committing write is the one the machine acts on, such as `Apply` or `Ack` above. Write everything the machine needs before it, and nothing after it.
6. **Write `onError` for the worst moment.** It runs after every outcome except a delivery, so it must be safe when the script wrote nothing, and when the machine has already acted. It returns the machine to idle. It cannot undo a write.
7. **Keep each deadline well above the waits.** The deadline only stops a script that hangs. A script stopped at its deadline in the middle of a transfer ends as persistent.
8. **Do not let the message choose the node.** Take node IDs and data types from a fixed list, as the first example does. Otherwise, whoever writes the message chooses which node is written.
9. **Catch only the failures you expect.** See [Handling a failure yourself](#handling-a-failure-yourself).
10. **Make a repeated message harmless.** A message can arrive twice, for example after a restart, and the script then runs again from the top. One way is a run that writes the same values each time, as in the first example. The other is an idempotency key: an ID, such as an order number, that stays the same when the message is repeated. The script writes the key with the values. The machine copies it into a field of its own once it has taken the values. Before it writes anything, the script compares that field with the key from the message:

   ```javascript
   const READY         = { nodeId: "ns=2;s=Machine.Ready",        dataType: "Boolean" };
   const ORDER_ID      = { nodeId: "ns=2;s=Machine.OrderId",      dataType: "Int32" };
   const LAST_ORDER_ID = { nodeId: "ns=2;s=Machine.LastOrderId", dataType: "Int32" };

   // The wait goes first, so it absorbs a server that has just connected
   // to its device (rule 2).
   opcua.wait_until(READY, v => v === true, 5000);

   // The machine already took this order: nothing to do. A plain read,
   // because this is a value to compare and nothing has been written yet.
   if (opcua.read(LAST_ORDER_ID) === msg.orderId) {
     return opcua.success({ orderId: msg.orderId, repeated: true });
   }
   // ... values as above ...
   opcua.write(ORDER_ID, msg.orderId);
   // ... committing write and wait ...
   ```

   The check in the script is not enough on its own. If the script reads `LastOrderId` while the machine is still working on order A, and the machine finishes A before the committing write, the retry of A has already passed the check and sends A again. So the machine must also refuse, at the committing write, an order whose key equals its `LastOrderId`. Only then is a repeated order harmless.

   This recognizes only a repeat of the last order. If order B arrives between two copies of order A, the second A is loaded again. If your order numbers only grow, the script can also refuse a key below the last one as persistent.
11. **Agree on the machine's side with the PLC programmer.** The machine must publish flags the script can read for rules 3 and 4. Without them, no script can tell a busy machine from a ready one, and the handshake is not safe to use. If the script clears a request flag, as in the second example, the machine must raise it again when no recipe arrives within a time the PLC sets. Otherwise, a failed transfer leaves the machine waiting forever.

### Retries and the dead-letter queue

The output never retries a run by itself. It hands the message back with an error, and the bridge decides what happens next. When a run has an outcome, the error text starts with `handshake ended transient:` or `handshake ended persistent:`. A message that never reached the script, because the output could not connect, has no such prefix, and neither has a run interrupted because the output is stopping.

The outcome of a message the output hands back has no field of its own yet. A `fallback` directly around the output puts the error text into the metadata field `fallback_error` of the message it passes on, so the next output can route on the prefix. A `retry` between them, as in the example below, replaces the error with `message failed to reach a target destination` once it runs out, and the prefix is lost.

What happens next depends on the bridge's input:

- Most inputs replay every message the output hands back until it is acknowledged (`auto_replay_nacks`, on by default), a persistent one included.
- The `uns` input does not replay it. It logs the error, and the message is lost once a later message is acknowledged.

In both cases, wrap the output in `retry` and `fallback`. `retry` retries a message a limited number of times. `fallback` then sends a message that still fails to the next output, the dead-letter queue. A message is lost only if the dead-letter queue cannot take it either, for example because the disk is full. `fallback` then hands the error back to the input, as if there were no dead-letter queue:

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

So choose `max_retries` and `backoff` to cover the longest time the machine can stay busy or unreachable. `max_retries` counts retries after the first try; `max_retries: 0` means no limit.

### Configuration

| Field | Default | Description |
|---|---|---|
| `handshake.script` | none, required | The handshake, in JavaScript. Runs once per message, and keeps nothing from the last message. Must end by returning one of the [four endings](#how-a-run-ends). |
| `handshake.onSuccess` | empty | Runs after a delivered run. Usually lowers the flag that made the machine act. |
| `handshake.onError` | empty | Runs after every run that was not delivered, including one stopped at its deadline. Returns the machine to a state in which it can take the next message. |
| `handshake.maxScriptRuntimeMs` | `120000` | The script's deadline in milliseconds. Set it well above the waits the script performs. The `wait_until` timeouts written as plain numbers in the script must not add up to more than this, or the output does not start. The check adds every literal timeout in the script, whether or not each one runs; a timeout the script calculates counts as nothing. |
| `handshake.maxOnSuccessRuntimeMs` | `15000` | The deadline of `onSuccess`. A cleanup block is usually one or two writes. |
| `handshake.maxOnErrorRuntimeMs` | `15000` | The deadline of `onError`. |

A deadline must be between 1 and 3600000 (one hour). There is no way to turn a deadline off, because a cleanup block without one could stall the output forever with nothing in the log.

The `handshake` block holds the fields above, and nothing else: the deprecated read-back has moved into its own `readback` block (see [Basic Configuration](#basic-configuration)). A config that sets a `readback` field together with one of the fields above does not start.

### Refused at startup

The output does not start, and the error says why, when:

- `script`, `onSuccess` or `onError` does not compile;
- a field of the programmable handshake is set, but `script` is missing or empty;
- a `readback` field and a field of the programmable handshake are both set;
- a read-back field is still named under `handshake`, where it lived before the move to `readback`;
- `nodeMappings` and a field of the programmable handshake are both set;
- neither `script` nor a `nodeMappings` entry is set;
- a deadline is below 1 or above 3600000;
- the `wait_until` timeouts written as plain numbers in a block add up to more than that block's deadline. The check adds every literal timeout in the block, whether or not each one runs: it ignores the script's control flow, so the sum can be higher than any single run waits. A timeout the script calculates counts as nothing.
- the fourth argument of a `wait_until`, written out in the script, names an option other than `pollMs` and `onTimeout`;
- it sets `onTimeout` to anything other than the text `"transient"` or `"persistent"`, such as a number;
- `readback.maxWriteAttempts` is below 1, `readback.readbackTimeoutMs` is below 1 or above 3600000 while `readback.enabled` is true, or `readback.timeBetweenRetriesMs` is below 0 or above 3600000 while `readback.maxWriteAttempts` is above 1.

A value the script calculates cannot be checked at startup. A `wait_until` that gives no timeout — a missing third argument, or `undefined` or `null` — is refused at run time as a persistent fault, and so is a timeout that is `0`, negative, `NaN` or below a nanosecond: each would end the wait before its first read. A calculated timeout or `pollMs` that is negative, `NaN` or above one hour ends the run as persistent the same way, unless the script catches the error. Any timeout longer than the time left before the block's deadline is shortened to end just before it. A wait shortened this way that runs out ends like any wait that runs out, not like a deadline.

### Addresses

Every function takes an address, which is a JavaScript object:

```js
{ nodeId: "ns=2;s=Machine.Setpoint", dataType: "Int32" }
```

- `nodeId` (required): the node, written as in any OPC UA client, such as `ns=2;s=MyVariable`, `ns=3;i=1000` or `i=85`.
- `dataType` (required for `write`, optional otherwise): one of the types listed under **Supported Data Types** above. On a Siemens PLC, `INT` is `Int16`, `DINT` is `Int32`, `REAL` is `Float` and `LREAL` is `Double`.
- `objectId` (required for `call_method`): the object the method belongs to. `nodeId` is then the method.
- `acceptStatusCodes` (optional, `read` only): the *Uncertain* statuses you will take a value under. See [Reading under a status that holds](#reading-under-a-status-that-holds).

A field the address does not take is refused when the script runs, naming the field. A misspelled `acceptStatusCodes` would otherwise be ignored, and every read would fail while the option looked set.

### Functions

The script sees the incoming message as `msg`. A message `{"setpoint": 42}` gives `msg.setpoint`, which is `42`. The script talks to the machine through four functions:

| Function | Returns | Description |
|---|---|---|
| `opcua.read(address)` | the node's value | See [Reading values](#reading-values). |
| `opcua.write(address, value)` | nothing | Writes one value in the address's `dataType`. See [Writing values](#writing-values). |
| `opcua.wait_until(address, check, timeoutMs, options)` | the value that passed the check | Reads the node again and again until `check(value)` returns true, or until `timeoutMs` has passed. `timeoutMs` is required, in milliseconds. See [Waiting](#waiting). |
| `opcua.call_method(address, inputs)` | the method's output arguments, as an array | Calls the method `address.nodeId` on the object `address.objectId`. `inputs` is an array, in the order the method declares its arguments. Each input is converted to its declared type with the rules of `write`. An input declared as an array or as a type not listed under the write rules, including a server's own type outside namespace 0, and every input of a method that declares no input arguments or whose declaration the server refuses for good, such as a server without the Browse service, is sent by its JavaScript type: `Boolean`, `Int64`, `Double` or `String`. A number sent this way follows the `Int64` and `Double` write rules: `NaN`, infinity and an integer of 2^53 or more end the run as persistent, and the method is not called. A BigInt is refused the same way, because there is no declared type to convert it to; only an input declared as `Int64`, `UInt64`, `Float` or `Double` takes one. If the declaration cannot be read for a reason a retry can fix, such as a lost connection or a status that clears, the method is not called and the run ends as transient. |

The examples use a little JavaScript beyond these functions:

- `const` and `let` give a value a name.
- `===` means "is exactly", and `!==` "is not exactly": the number `1` is not exactly `true`. `||` means "or".
- `v => v === true` is a short function, and `name => ({ ... })` one that returns an object.
- `for (const p of params)` runs once for each entry of `params`.

For more, see the [JavaScript guide](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Guide).

#### Reading values

`opcua.read` returns `true` or `false` for `Boolean`, a number for the number types, a string for `String`, a date string such as `"2024-03-15T12:00:00Z"` for `DateTime`, and an array for a node that holds a one-dimensional array.

Two types read the way JavaScript writes them:

- A `Float` (REAL) value reads as its own shortest decimal: a node that holds 0.1 reads as `0.1`, not as the 32-bit widened `0.10000000149011612`, and comparing it with `===` works.
- An `Int64` or `UInt64` value reads as a BigInt, exactly as the node holds it, also beyond 2^53: compare it as `v === 9007199254740993n`.

**Only a *Good* status returns a value.** Any other status ends the run, and the error names the status and what to do about it. You will see one of these:

```
read ns=2;s=Tank.Level failed: the server returned status UncertainLastUsableValue. Only a Good status returns a value.
This status normally clears by itself. Wait for the node instead of reading it:
wait_until re-reads until the status is Good and your check passes, or the timeout runs out.

    opcua.wait_until({ nodeId: "ns=2;s=Tank.Level" }, v => v === true, 5000)
```

```
read ns=2;s=Oven.Temp failed: the server returned status UncertainSensorNotAccurate. Only a Good status returns a value.
This status holds until the condition at the server changes, so waiting will not clear it.
To read the value under this status, name the status on the address:

    { nodeId: "ns=2;s=Oven.Temp", acceptStatusCodes: ["UncertainSensorNotAccurate"] }
```

You do not need to know in advance which status a node will return. Write the script, and the error tells you which of the two the node is.

**A read before you have written anything is fine as a read.** Nothing is on the machine yet, so a run that ends there costs nothing: the bridge retries the message and the script starts again from the top. Leave it a `read`, and let the error tell you what the node does.

You may be tempted to write a wait with a check that is always true, to get a read that re-reads:

```javascript
const last = opcua.wait_until(LAST_ORDER_ID, () => true, 5000);   // don't
```

Use `read` there. A check that is always true says you are not waiting for anything, and the wait then hides a failure inside one run that the bridge would otherwise handle by retrying the whole message.

The rest of what `read` refuses:

- An *Uncertain* read in `onError` or `onSuccess` is a failed read, too. If the block does not catch it, the block did not finish (see [Cleanup blocks](#cleanup-blocks)), and after `onError` that makes the run persistent.
- A value of a type the script cannot hold, such as `ByteString`, `Guid`, `LocalizedText`, a structure or an array of two or more dimensions, ends the run as persistent.
- A `Double` or `Float` value that is `NaN` or infinity, alone or in an array, ends the run as persistent: a comparison with it means nothing, and a write refuses the same values.

#### Writing values

`opcua.write` never rounds or clamps an integer. A value it cannot write ends the run as persistent, and nothing is sent:

- The integer types take whole numbers only: `42.0` works, `42.5` does not. The value must fit the type.
- Integers are exact below 2^53 (9007199254740992), because JavaScript holds every number as a 64-bit floating-point number. A number of 2^53 or more is refused, whether it came from the message or the script calculated it: the write cannot tell 2^53 from a larger number that was rounded down to it. Write one as a BigInt instead, such as `9007199254740993n`, which the 64-bit types take exactly, up to the type's own range.
- `Boolean` takes only `true` or `false`, and `String` only a string.
- `DateTime` takes a date string such as `"2024-03-15T12:00:00Z"`. A string without a time zone, such as `"2024-03-15 12:00:00"` or `"2024-03-15"`, is read as UTC. OPC UA counts a DateTime in steps of 100 nanoseconds, so a date that is not a whole step, such as `"1970-01-01T00:00:00.000000001Z"`, is refused. The date must lie between 1677-09-21T00:12:43.1452242Z and 2262-04-11T23:47:16.8547758Z; a date outside that range is refused. That is a limit this output sets on what a script may write, not a limit of OPC UA, which carries years 1601 to 9999. A value you read is not bounded that way, so a script can be handed a date it would not be allowed to write back. The one exception is `0001-01-01T00:00:00Z`, which is written and read as the lowest OPC UA DateTime.
- `Double` and `Float` take any finite number, a whole number or a BigInt, and round it to their precision. They refuse `NaN` (not a number) and infinity. A `Float` has 32-bit precision: a value the node holds compares with `===` (a `Float` 0.1 reads as `0.1`), but a value the script computed from it needs a tolerance.
- A node that holds an array cannot be written. A node that holds one element of an array, such as `ns=3;s="DB"."Values"[5]` on a Siemens PLC, is written like any other node.

A write and a `call_method` succeed on any *Good* status, not only on plain `Good`. Two of them say something you may want to know, and both are logged with the node and the status:

| Status | What the server is telling you |
|---|---|
| `GoodClamped` | the value was accepted and changed to fit the node's range, so the machine now holds a different number from the one you sent |
| `GoodCompletesAsynchronously` | the server took the value but has not written it to the device yet, so the machine may not have it |

An *Uncertain* or *Bad* status fails the call. A status in the persistent list under [How a run ends](#how-a-run-ends), such as `BadNotWritable`, ends the run as persistent. Every other failing status ends it as transient.

#### Waiting

`opcua.wait_until(address, check, timeoutMs, options)` reads the node every 100 ms. `timeoutMs` is required and measured in milliseconds, such as `5000`; a call without it is refused when the script runs. `options` is optional:

- `{ pollMs: 20 }` reads more often, for a fast machine. A larger value loads a slow server less.
- `{ onTimeout: "persistent" }` makes a wait that runs out end the run as persistent instead of transient. Use it when a wait that runs out leaves the machine in an unknown state, as in the second example.

`opcua.wait_until` re-reads the node until the status is *Good* **and** your check passes. A status that has not cleared yet is not an answer, so the wait keeps going. Your check never sees a value from a non-Good read.

A status that holds rather than clears ends the wait at once rather than running it to the timeout, because the next read answers the same way. The error names the status, as it does for a `read`.

**When the timeout runs out, the run ends transient** and the bridge retries the whole message. `{ onTimeout: "persistent" }` ends it persistent instead, and the message goes to the dead-letter queue. Use that when a wait that does not finish leaves the machine mid-transaction and a blind retry would make it worse. The error names the status the machine kept answering, so a wait that ran out against a node that was answering all along does not read as a silent machine.

**If the connection drops during a wait, the wait ends there.** The run ends the way your `onTimeout` says, and the error names the connection fault rather than a timeout. The bridge retries the message and the script starts again from the top; a handshake is never picked up half way. Whether the next attempt finds a working connection is the connection's own behaviour, under [Delivery guarantees](#delivery-guarantees).

A wait that runs out ends the run even if the script catches it, and every later call in that run fails. Inside `onSuccess` and `onError`, `onTimeout` is ignored: a wait that runs out there means the block did not finish (see [Cleanup blocks](#cleanup-blocks)).

An address with `acceptStatusCodes` is refused by `wait_until` before anything is read, as a persistent failure the script can catch like any other read failure. A wait confirms only from a *Good* reading; to act on a value under an accepted status, read it with `opcua.read`.

#### Reading under a status that holds

Some nodes carry a non-Good status permanently: a sensor past its calibration limit, a node left in manual, a simulated node on a line still being commissioned. Waiting for one of those never ends. To read the value anyway, name the status on the address:

```javascript
const TEMP = { nodeId: "ns=2;s=Oven.Temp",
               acceptStatusCodes: ["UncertainSensorNotAccurate"] };

const r = opcua.read(TEMP);   // { value: 212.4, status: "UncertainSensorNotAccurate" }
```

An address with `acceptStatusCodes` returns that object from every read, including a *Good* one, so the script reads the same way whatever the server answers. Name only the statuses you mean: `acceptStatusCodes: ["UncertainSubstituteValue"]` accepts an operator's manual override, and nothing else. A name that is not an OPC UA status, or that names a *Good* or *Bad* status, is refused when the script runs.

A *Bad* status is never accepted. The specification requires the server to send no value with one.

#### The statuses

| Status | What it means | Clears by itself? |
|---|---|---|
| `UncertainLastUsableValue` | whatever was updating the node has stopped | yes, when it resumes |
| `UncertainNoCommunicationLastUsableValue` | the server cannot reach the device; this is the last good value | yes, when the device returns |
| `Uncertain` | no reason given | yes, treated as clearing |
| `BadWaitingForInitialData` | the first value has not arrived yet | yes |
| `BadNoCommunication` | no value received yet from the data source | yes |
| `UncertainSubstituteValue` | an operator overwrote the value by hand | no |
| `UncertainTransducerInManual` | the transducer is in manual mode | no |
| `UncertainSimulatedValue` | the value is simulated | no |
| `UncertainInitialValue` | the node is out of service, still being configured | no |
| `UncertainSensorNotAccurate` | the value is at a sensor limit | no |
| `UncertainSensorCalibration` | a sensor calibration fault | no |
| `UncertainEngineeringUnitsExceeded` | outside the range defined for the parameter | no |
| `UncertainSubNormal`, `UncertainDataSubNormal` | fewer Good sources than the node requires | no |
| `UncertainConfigurationError` | a configuration issue at the server | no |
| `UncertainDominantValueChanged`, `UncertainDependentValueChanged` | an engineering unit changed and has not been applied | no |

A status in the first group ends the run as transient, so the bridge retries the message. A status in the second ends it as persistent and the message goes to the dead-letter queue, because the next read answers the same way. An *Uncertain* status not listed here is treated as one that holds: none of them is defined as clearing on its own, so the error names it and tells you to put it in `acceptStatusCodes` if the value is one you can act on. After a `wait_until`, which refuses `acceptStatusCodes`, the error tells you to read the node with `opcua.read` instead.

#### Handling a failure yourself

A call that fails ends the run on its own, with the outcome listed in [How a run ends](#how-a-run-ends), so a script does not need to handle failures. If you expect a call to fail, catch it with `try` and `catch`, and the script keeps running. This does not work for a `wait_until` that runs out.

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
| `return opcua.success(obj)` | delivered | Nothing. The message is acknowledged. `obj` is optional, and goes to the output's sync response (see [The delivered run's result](#the-delivered-runs-result)). |
| `return opcua.error_not_ready()` | transient | Retry later. The machine is busy or not in remote mode, which is a normal answer. |
| `return opcua.error_transient(detail)` | transient | Retry later. |
| `return opcua.error_persistent(detail)` | persistent | Send it to the dead-letter queue. |
| A call failed because the machine could not be reached, the network did not answer, or the session was lost. | transient | Retry later. |
| A call failed with a status the server would give again for the same request (listed below). | persistent | Send it to the dead-letter queue. |
| A value could not be written, or an address is wrong. | persistent | Send it to the dead-letter queue. |
| The script threw an error it did not catch, or ended without returning an ending. | persistent | Send it to the dead-letter queue. |
| A `wait_until` ran out. | transient, or persistent with `{ onTimeout: "persistent" }` | Transient: retry later. Persistent: send it to the dead-letter queue. |
| The script reached its deadline. | persistent | Send it to the dead-letter queue. The deadline is configuration, so a retry will not help. A `wait_until` that reaches the deadline ends as a wait that ran out instead. |
| `onError` did not finish. | persistent | Send it to the dead-letter queue. The machine's state is unknown. |
| `onSuccess` did not finish. | delivered | Nothing. The machine has the data; the failure is logged as a warning, and the sync-response copy carries it in its `handshake_cleanup_error` metadata (see [The delivered run's result](#the-delivered-runs-result)). |
| The message is not a JSON object. | persistent | Send it to the dead-letter queue. The script never runs, and neither does a cleanup block. |
| Stopping the output interrupted the run. | none | The message is handed back without an outcome. Whether it is retried after the restart depends on the bridge's input. If `onError` did not finish, the run is persistent instead. A run that had already ended keeps its outcome, even if the stop came while `onError` ran. |

These statuses are persistent, because the server gives them again for the same request:

`BadTypeMismatch`, `BadNodeIdUnknown`, `BadNodeIdInvalid`, `BadAttributeIdInvalid`, `BadIndexRangeInvalid`, `BadIndexRangeNoData`, `BadNotWritable`, `BadNotReadable`, `BadOutOfRange`, `BadNotSupported`, `BadNotFound`, `BadObjectDeleted`, `BadWriteNotSupported`, `BadUserAccessDenied`, `BadServiceUnsupported`, `BadMethodInvalid`, `BadArgumentsMissing`, `BadInvalidArgument` and `BadTooManyArguments`.

For a write or `call_method`, every other failing status is transient. A `read` or `wait_until` classifies an *Uncertain* status as [The statuses](#the-statuses) table does, so one that holds, such as `UncertainSensorNotAccurate`, is persistent; every other *Bad* status is transient there too.

### The delivered run's result

On a delivered run, the output adds a copy of the message to Benthos's sync-response store. The copy's payload is the object the script passed to `success()`, or JSON `null` when the script passed none. Its metadata carries `handshake_outcome: delivered`, and, when `onSuccess` did not finish, `handshake_cleanup_error` with the cleanup's error. The copy is a copy of the whole message, so it also carries the message's other metadata, whatever the bridge's input and processors put there.

A pipeline reads the sync response only where one is set up to read it. Nothing in benthos-umh reads it today, so standalone the copy is ignored. A future `destination` output will publish the copy as `extra.result` of the `_response.success` message.

### Cleanup blocks

Exactly one cleanup block runs after every run of the script: `onSuccess` after a delivery, and `onError` after every other run. Their job is to return the machine to idle.

The blocks see only the machine. They do not see `msg` or the script's variables, and they cannot change the outcome to a delivery. They use the same four functions. They run on their own deadline, even while the output is stopping, so stopping the output can take up to the block's deadline longer. Keep that below the bridge's `shutdown_timeout`, or the block can be cut off.

A block has not finished when:

- its deadline ran out;
- a write or `call_method` in it failed;
- a `wait_until` in it ran out;
- it threw an error it did not catch, a failed `read` included.

Then nobody knows what state the machine is in. After a run that was not delivered, the run becomes persistent, whatever the failure was. After a delivery, the delivery stands, because the machine has the data, and the failure is logged as a warning.

A failed `read`, an *Uncertain* one included, is the exception, because a read cannot change the machine. A block can try a read, catch the failure and carry on, unless the block's deadline cut the read off: then the block did not finish, even if it caught the error. A failed read inside a `wait_until` is not an exception. It ends the wait, so the block did not finish.

### Migrating from the deprecated read-back

The deprecated read-back still works. Its fields have moved, though: they now live under a `readback` block of their own, no longer under `handshake`. A config that names one of them under `handshake` does not start; move it to `readback`, so `handshake.enabled: false` becomes `readback.enabled: false`. A config that omits the `readback` block keeps the read-back with its defaults, as before.

Some values that used to load are now refused at startup. `maxWriteAttempts: 0`, for example, acknowledged every message without writing it. The refused values are `maxWriteAttempts` below 1, `readbackTimeoutMs` below 1 or above 3600000 when `enabled` is true, and `timeBetweenRetriesMs` below 0 or above 3600000 when `maxWriteAttempts` is above 1. Otherwise a config that uses only the deprecated read-back behaves as before, with one exception: `autoReconnect: false` is now honoured, so a bridge configured that way no longer rebuilds a dropped session. The field defaults to `true`, so a config that does not name it is unaffected.

When you move a config to the programmable handshake, remove `nodeMappings` and the whole `readback` block. The output does not start while a `readback` field is set together with `script`.

- **A plain write with no check** (`readback.enabled: false`): use a script that only writes and returns `opcua.success()`.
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

- **Delivery**: at-least-once only if the bridge's input replays the messages the output hands back, or the output is wrapped in a `retry` without a limit. With a `fallback` to a dead-letter output, each message either reaches the machine or lands in the dead-letter output, as long as the dead-letter output can write it. If it cannot, the message is handed back to the input. The output acknowledges a message only after a delivered run, and hands back every other message, so a message can run more than once. The `uns` input does not replay a message: once a later message is acknowledged, the failed one is lost and can reach the machine zero times (see [Retries and the dead-letter queue](#retries-and-the-dead-letter-queue)). A run that ended early can still have changed the machine. Delivered means only that the script returned `success`. If the script did not wait for the machine's confirmation, it shows only that the server accepted the writes. The deprecated read-back retries a failed write by itself, up to `maxWriteAttempts`, and then hands the message back without an outcome prefix.
- **State**: the output keeps nothing about a message. A repeated message runs the script again from the top, and nothing recognizes the repeat. The connection and its settings last as long as the output.
- **Time**: the output does not read or check timestamps in the message. The deadlines bound the script, `onSuccess` and `onError`, including a call the server does not answer. One case is not cut off at the deadline: sending a request to a server that has stopped taking data in. The OPC UA client bounds each chunk it sends only by its own 10-second request timeout, so a large write can run past the deadline by that much per chunk. Each `wait_until` stops at its own timeout or at its block's deadline, whichever comes first. The deadlines come only from the config; a timeout can come from the message.
- **Errors**:
  - Every run that does not deliver is handed back with the outcome in the error text (see [How a run ends](#how-a-run-ends)). A run that stopping the output interrupted, and a message that never reached the script because the output could not connect, are handed back without one. A delivered run is acknowledged, even while the output is stopping.
  - The output does not retry, and does not send anything to a dead-letter queue itself. The bridge's input decides, and the `uns` input loses the message (see [Retries and the dead-letter queue](#retries-and-the-dead-letter-queue)).
  - An error quotes at most about 128 bytes of a value that could not be converted. Other text, such as the `detail` a script passes, is not shortened.
  - A lost connection shows up as the error the call hit, such as `EOF` (the server closed the connection) or `write: broken pipe`, and is transient. With `autoReconnect` on, which is the default, the client rebuilds the session, and the reconnect is not logged. With it off, every later write fails until the output is restarted, so retries cannot fix it: one network interruption is enough to stop every write to the machine. Restart the bridge to recover, and set `autoReconnect: true`, or turn on **Auto Reconnect** in the bridge's advanced settings, to keep it from happening again.
- **Limits**:
  - Not suited for a machine that publishes no state the script can read (rule 11 under [Rules for a script](#rules-for-a-script)).
  - One message is handled at a time per output. A machine with two different handshakes needs two outputs and two connections. Some servers, such as some Siemens PLCs, drop one connection when the other opens.
  - Every `read` and `write` is one round trip; nothing is batched. A recipe of 640 values costs 640 round trips. A `call_method` without inputs costs one. A `call_method` with inputs first looks up the method's input arguments, with a browse and a read, so it usually costs three. Each further page of the browse adds one, and so does releasing a page it no longer needs. That release runs on its own half-second limit, so it still reaches the server when the lookup was cut off by its deadline, and can end a run up to half a second after it.
  - Two reads in a script can come from two different PLC cycles, so the machine can change between them.
  - Not exactly-once: a message can reach the machine twice.
  - If nothing on the machine identifies a request, a repeated message can send an old recipe as the answer to a new request.
  - Nothing runs a failed cleanup block again, so the machine stays where the block left it until a person resets it.
  - A run that stopped part-way is not resumed; the message runs again from the top.
  - The outcome of a message the output hands back has no field of its own yet. It is only in the error text, which a `fallback` directly around the output passes on in `fallback_error`, and which a `retry` between them replaces once it runs out. The object `success` returns goes to the sync-response store (see [The delivered run's result](#the-delivered-runs-result)).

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
