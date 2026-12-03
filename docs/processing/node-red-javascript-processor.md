# Node-RED JavaScript Processor

The Node-RED JavaScript processor allows you to write JavaScript code to process messages in a style similar to Node-RED function nodes. This makes it easy to port existing Node-RED functions to Benthos or write new processing logic using familiar JavaScript syntax.

Use the `nodered_js` processor instead of the `tag_processor` when you need full control over the payload and require custom processing logic that goes beyond standard tag or time series data handling. This processor allows you to write custom JavaScript code to manipulate both the payload and metadata, providing the flexibility to implement complex transformations, conditional logic, or integrate with other systems.

For the full list of available JavaScript globals (`msg`, `console`, `cache`, `protobuf`), see the [JavaScript API Reference](javascript-api.md).

**Configuration**

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Your JavaScript code here
          return msg;
```

**Message Format**

Messages in Benthos and in the JavaScript processor are handled differently:

**In Benthos/Bloblang:**

```yaml
# Message content is the message itself
root = this   # accesses the message content

# Metadata is accessed via meta() function
meta("some_key")   # gets metadata value
meta some_key = "value"   # sets metadata
```

**In JavaScript (Node-RED style):**

```javascript
// Message content is in msg.payload
msg.payload   // accesses the message content

// Metadata is in msg.meta
msg.meta.some_key   // accesses metadata
```

The processor automatically converts between these formats.

**Examples**

1. **Pass Through Message**\
   Input message:

```json
{
  "temperature": 25.5,
  "humidity": 60
}
```

Metadata:

```yaml
sensor_id: "temp_1"
location: "room_a"
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Message arrives as:
          // msg.payload = {"temperature": 25.5, "humidity": 60}
          // msg.meta = {"sensor_id": "temp_1", "location": "room_a"}

          // Simply pass through
          return msg;
```

Output: Identical to input

2. **Modify Message Payload**\
   Input message:

```json
["apple", "banana", "orange"]
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // msg.payload = ["apple", "banana", "orange"]
          msg.payload = msg.payload.length;
          return msg;
```

Output message:

```json
3
```

3. **Create New Message**\
   Input message:

```json
{
  "raw_value": 1234
}
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Create new message with transformed data
          var newMsg = {
            payload: {
              processed_value: msg.payload.raw_value * 2,
              timestamp: Date.now()
            }
          };
          return newMsg;
```

Output message:

```json
{
  "processed_value": 2468,
  "timestamp": 1710254879123
}
```

4. **Drop Messages (Filter)**\
   Input messages:

```json
{"status": "ok"}
{"status": "error"}
{"status": "ok"}
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Only pass through messages with status "ok"
          if (msg.payload.status === "error") {
            return null;  // Message will be dropped
          }
          return msg;
```

Output: Only messages with status "ok" pass through

5. **Working with Metadata**\
   Input message:

```json
{"value": 42}
```

Metadata:

```yaml
source: "sensor_1"
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Add processing information to metadata
          msg.meta.processed = "true";
          msg.meta.count = "1";

          // Modify existing metadata
          if (msg.meta.source) {
            msg.meta.source = "modified-" + msg.meta.source;
          }

          return msg;
```

Output message: Same as input

Output metadata:

```yaml
source: "modified-sensor_1"
processed: "true"
count: "1"
```

Equivalent Bloblang:

```coffee
meta processed = "true"
meta count = "1"
meta source = "modified-" + meta("source")
```

6. **String Manipulation**\
   Input message:

```json
"hello world"
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Convert to uppercase
          msg.payload = msg.payload.toUpperCase();
          return msg;
```

Output message:

```json
"HELLO WORLD"
```

7. **Numeric Operations**\
   Input message:

```json
42
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Double a number
          msg.payload = msg.payload * 2;
          return msg;
```

Output message:

```json
84
```

8. **Logging**\
   Input message:

```json
{
  "sensor": "temp_1",
  "value": 25.5
}
```

Metadata:

```yaml
timestamp: "2024-03-12T12:00:00Z"
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Log various aspects of the message
          console.log("Processing temperature reading:" + msg.payload.value);
          console.log("From sensor:" + msg.payload.sensor);
          console.log("At time:" + msg.meta.timestamp);

          if (msg.payload.value > 30) {
            console.warn("High temperature detected!");
          }

          return msg;
```

Output: Same as input, with log messages in Benthos logs

9. **Returning an Array (Fan-out)**\
   A function may return an array of message objects to publish one output message per element. Each element is an independent message and must be a message object (`{payload, meta}`). `null` and `undefined` elements are skipped. An element that is not a message object, or whose `meta` is not an object, is dropped on its own; the other elements still flow.

   Input message:

```json
{
  "records": [
    {"id": 1, "temp": 22},
    {"id": 2, "temp": 23}
  ]
}
```

JavaScript code:

```yaml
pipeline:
  processors:
    - nodered_js:
        code: |
          // Publish one message per record, propagating the input's metadata
          return msg.payload.records.map(r => ({payload: r, meta: msg.meta}));
```

Output: Two messages, `{id: 1, temp: 22}` and `{id: 2, temp: 23}`, each carrying the input's metadata.

This is the typical pattern for read bridges that fetch a JSON array from an API (for example, an ERP system) and need one UNS message per record.

**Drops and the `messages_dropped` metric**

A message the processor does not pass on is dropped. Each drop adds 1 to `messages_dropped`, with one of these reasons:

| Reason | When |
|---|---|
| `deliberate` | The function returns `null`, `undefined`, an empty array `[]` or an array of only `null`/`undefined` elements, such as `[null, null]`. This is a normal drop, not an error, and is not logged. |
| `js_throw` | The function throws an exception, or a built-in such as `cache` fails while it runs. |
| `bad_return` | The function returns a single value that is not a message object or `null`, or a message object whose `meta` is not an object. |
| `bad_array_element` | The function returns an array and one element is not a message object, or its `meta` is not an object. Only that element is dropped. Each such element adds 1. |
| `infra_failed` | The processor cannot prepare the input message for the script. |

Every drop except `deliberate` also logs a warning. The rest of the batch continues normally.

An array whose elements are all rejected counts only its `bad_array_element` drops, not a `deliberate` one. One input can therefore add more than 1 to `messages_dropped`. The `messages_processed` counter counts output messages, not inputs, so under array fan-out one input can also yield several processed messages. For drop-rate alerts, use `messages_dropped` by reason, for example `js_throw`, `bad_return` and `bad_array_element`, rather than a `dropped/(dropped+processed)` ratio.

**Delivery guarantees**

* **Delivery and acknowledgement:** the processor never acknowledges or rejects a message itself and never returns an error to Benthos. A message it passes on keeps the at-least-once delivery of the pipeline. A dropped message is acknowledged with the rest of its batch. The processor does not retry it. If the rest of its batch is redelivered, it runs again and is usually dropped and counted again.
* **Idempotence:** a redelivered message runs the function again. It produces the same output only if the function depends on nothing but the message. `cache`, `Date.now()` and `Math.random()` can make the output differ.
* **State:** the only state is the [`cache`](javascript-api.md#cache). It is held in memory, one store per processor, and is lost on restart. A redelivered message changes it again. Two messages can overwrite each other's update when the pipeline runs more than one thread. Use `cache` only for values where a lost or repeated update does no harm. Do not count events with it.
* **Time:** the processor neither reads nor sets a timestamp. The function decides.
* **Errors:** there is no retry and no dead-letter queue. A message the function cannot handle is dropped and counted (see Drops and the `messages_dropped` metric above), so a bad message never blocks the pipeline.
* **Limits:** the function has no time limit. A function that never returns blocks its pipeline thread.

**Performance Comparison**

When choosing between Node-RED JavaScript and Bloblang for message processing, consider the performance implications. Here's a benchmark comparison of both processors performing a simple operation (doubling a number) on 1000 messages:

**JavaScript Processing:**

* Median: 15.4ms
* Mean: 20.9ms
* Standard Deviation: 9.4ms
* Range: 13.8ms - 39ms

**Bloblang Processing:**

* Median: 3.7ms
* Mean: 4ms
* Standard Deviation: 800µs
* Range: 3.3ms - 5.6ms

**Key Observations:**

1. Bloblang is approximately 4-5x faster for simple operations
2. Bloblang shows more consistent performance (smaller standard deviation)
3. However, considering typical protocol converter workloads (around 1000 messages/second), the performance difference is negligible for most use cases. The JavaScript processor's ease of use and familiarity often outweigh the performance benefits of Bloblang, especially for smaller user-generated flows.

Note that these benchmarks represent a simple operation. The performance difference may vary with more complex transformations or when using advanced JavaScript features.
