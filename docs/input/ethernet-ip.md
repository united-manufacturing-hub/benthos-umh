# Ethernet/IP


The plugin is designed to read data from configured tags within Rockwell Automation PLCs that support the CIP protocol over Ethernet/IP, such as **ControlLogix**, **CompactLogix**, and **Micro820**. It uses the [`gologix`](https://github.com/danomagnum/gologix) driver — a native Go implementation modeled after pylogix — to establish and maintain communication with the controller.

Currently, the plugin behaves similarly to the `s7comm` plugin: you must explicitly configure the **tag names** and **data types** you want to read. Automatic browsing or discovery of tags is **not yet implemented**. As such, you should already know the tag names and structures from the PLC program (e.g., via Studio 5000 or Connected Components Workbench).

> ⚠️ Support is limited to modern controllers that use **CIP over Ethernet/IP**. Legacy PLCs such as **PLC-5**, **SLC-500**, or **MicroLogix** models using **PCCC** are *not supported*.

## Configuration options

The following options can be specified in the `benthos.yaml` configuration file:

```yaml
input:
  ethernetip:
    endpoint: '127.0.0.1:44818'
    path: '1,0' # optional (default: '1,0') route path to the controller: port, then slot; lint and startup refuse an odd number of bytes unless allowOddLengthPath is true
    allowOddLengthPath: false # optional (default: false) start even when the path has an odd number of bytes; warns at startup
    pollRate: 1000 # optional (default: 1000) The rate in milliseconds at which to poll the EthernetIP plc
    messagingMode: connected | unconnected # optional (default: unset, which opens a CIP connection and switches to unconnected messaging if the controller refuses one)
    listAllTags: false | true # optional (default: false) currently the only effect: the input starts even with no tags or attributes configured
    useMultiRead: false | true # optional (default: true) currently the only effect: with true, a tag whose type is word or dword fails at startup; the input reads every tag one at a time whatever this is set to
    attributes:
      - path: "1-1-1" # specify the path like `Class-Instance-Attribute`
        type: "int16"
        alias: "vendorID" # optional (default: unset)
    tags:
      - name: "tagName"
        type: "bool"
        alias: "tagAlias" # optional (default: unset)
        length: 1 # optional (default: 1) you only need to set this for arrays; while the input reads over a CIP connection, an array left at 1 is skipped on every read
```

## Endpoint

The `endpoint` is the address of the Ethernet/IP device: a host, or `host:port`. Without a port, the input connects to 44818.

```yaml
input:
  ethernetip:
    endpoint: '127.0.0.1:44818'
    tags:
      - name: "tagName"
        type: "bool"
```

## Path

The `path` is the CIP route path from the device at `endpoint` to the controller. It is a list of numbers from 0 to 255, separated by commas; spaces around the commas are allowed. The numbers come in pairs: a port, then the link address on that port. On the backplane (port 1) the link address is the chassis slot.

* `1,0`: the backplane, slot 0. This is the default when the `path` field is left out.
* `1,3`: the backplane, slot 3.
* `1,2,2,5,1,0`: the backplane to the bridge module in slot 2, out of its port 2 to node 5, then that chassis's backplane to slot 0.
* `path: ''`: no route, for a device that needs no routing, such as a Micro820. A blank `path:` line, or `path: ~`, is read as `''` too, not as the default.

An Ethernet hop cannot be written as an IP address; its link address is the bytes of the address, so enter it byte by byte. The input checks only that each number is from 0 to 255, not what it means: a port from 1 to 14 is written as its number, and a larger port needs CIP's extended port form, which this syntax does not build.

The input at startup refuses a path with an element that is not a number from 0 to 255, and `benthos lint` refuses it too. Both refuse a path with an odd number of bytes, such as `1,0,1`. If your path is refused, first check the path for a missing slot number.

The connection request counts the size of the path in 16-bit words. Right after the path, the input adds the address of the controller's Message Router, which answers the reads. An odd path shifts that address by one byte, so a controller that follows CIP misreads the route. An odd path can only have worked with a device that ignores the path.

If an odd path worked with your device, set `allowOddLengthPath: true`. The input then starts with the odd path and warns at startup while the setting is on and the path is odd. Set it back to `false` to restore the check.

```yaml
input:
  ethernetip:
    endpoint: '127.0.0.1:44818'
    path: '1,0,1'
    allowOddLengthPath: true
    tags:
      - name: "tagName"
        type: "bool"
```

## Tags

You can specify the Tags in the configuration file:

```yaml
input:
  ethernetip:
    endpoint: '127.0.0.1:44818'
    tags:
      - name: "testInt16" # the name of the tag to read
        type: "int16"
        alias: "counter" # optional (default: unset)
```

* **Key**: `name`
* **Description**: The `name` is basically the name of the tag you want to read data from. This is specified in your device's software and you have to know the name of that.
* **Example**: `testInt16`
* **Key**: `type`
* **Description**: The `type` specifies the tags type, which has to be set correctly otherwise you will receive an error. You can also get this from your device's software.
* **Example**: `int16`
* **Key**: `alias`
* **Description**: The `alias` is an option to store your data under a specific name, so you can access this tag's data under that name later.
* **Example**: `testAlias`
* **Key**: `length` (only for an array `type`, e.g. `arrayofint16`)
* **Description**: The `length` sets the number of elements read from an array type (`arrayof...`). It is ignored for every other type and defaults to 1. While the input reads over a CIP connection, an array left at 1 is skipped on every read, as [Datatypes](#datatypes) says. A negative length on an array is refused by `benthos lint` and at startup, with an error that names the tag.
* **Example**: 3

## Attributes

You can specify the Attributes in the configuration file:

```yaml
input:
  ethernetip:
    endpoint: '127.0.0.1:44818'
    attributes:
      - path: "1-1-1" # specify the path like `Class-Instance-Attribute`
        type: "int16"
        alias: "vendorID" # optional (default: unset)
```

* **Key**: `path`
* **Description**: The `path` always consists of this pattern: "Class-Instance-Attribute". Path to the specific attribute you want to read. Attributes are usually used for some device specific information, therefore you have to check your device's manual to check whether a specific attribute exists.
* **Example**: `1-1-1`
* **Key**: `type`
* **Description**: The `type` specifies the attributes type, which has to be set correctly otherwise you will receive an error. You can also get this from your device's manual.
* **Example**: `int16`
* **Key**: `alias`
* **Description**: The `alias` is an option to store your data under a specific name, so you can access this attribute under that name later.
* **Example**: `testAlias`

## Datatypes

`type` takes one of the following values. A tag's `type` is lowercased before it is compared, so case does not matter for tags; an attribute's `type` is compared as written. Array types are the element type with `arrayof` in front; `length` says how many elements to read and defaults to 1.

* `bool`
* `byte`
* `int8`
* `int16`
* `int32`
* `int64`
* `uint8`
* `uint16`
* `uint32`
* `uint64`
* `float32` (also accepted: `real`, `float`)
* `float64`
* `string`
* `arrayofbool` (`length` must be set to a multiple of 32 — the default 1 fails on every read — because a BOOL array is read in whole 32-bit words)
* `arrayofbyte`
* `arrayofuint8`
* `arrayofint8`
* `arrayofint16`
* `arrayofint32`
* `arrayofint64`
* `arrayofuint16`
* `arrayofuint32`
* `arrayofuint64`
* `arrayoffloat32`
* `arrayoffloat64`
* `arrayofstring`

An `arrayof...` tag whose `length` is left at the default of 1 is skipped on every read while the input reads over a CIP connection: the single element comes back as a plain value, and the read fails with `couldn't cast array. %!w(<nil>)`. Set `length` to the array's number of elements — 2 or more — or read the one element with the plain type. `messagingMode: unconnected` reads a one-element array; an unset `messagingMode` never switches to it while a STRING tag is configured, as [When messagingMode is unset](#when-messagingmode-is-unset) describes. `arrayofbool` is the exception on every count: its `length` must be a multiple of 32, as its list entry says.

The input also accepts `word`, `dword` and `struct`: `word` and `dword` work only for attributes, `struct` only for tags. A `struct` read removes the structure's header and publishes the payload's bytes in decimal, like an array's values: a payload of `2A 00` arrives as `[42 0]`, not as the raw bytes. `int8` and the `arrayof...` types work only for tags: an attribute configured with `int8` or an `arrayof...` type fails at startup.

## Metadata outputs

Each tag or attribute is published as its own message, and the message body is the value as text: `true`, `123`, `Hello World`. An array arrives as its values in brackets, separated by spaces — `[1 2 3]` — not as JSON. Each message also carries three metadata keys. Each key keeps the same value on every message of a tag: they identify the tag, not the message, so they cannot tell two messages of the same tag apart. They can be used to route the output by tag.

| Metadata       | Description                                                                                                                                        |
| -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `eip_tag_name` | The Name of the Tag that sent the message. If an alias was specified it will replace the original naming of the tag; for an attribute, its `path` string, e.g. `1-1-1`.      |
| `eip_tag_path` | The tag's name before the alias is applied; for an attribute, its `path` string, e.g. `1-1-1`.                                                     |
| `eip_tag_type` | The kind of the tag's `type`: `bool` for `bool`, `number` for every numeric type, `string` for everything else. For an array it is the element's kind. |

## listAllTags

The input does not list a controller's tags. Setting `listAllTags: true` has one effect: the input starts even when no tags or attributes are configured, which it otherwise refuses.

## useMultiRead

The input reads every tag one at a time, whatever `useMultiRead` is set to. The setting's one effect is at startup: with `useMultiRead: true` (the default), a tag whose `type` is `word` or `dword` makes the input fail to start with `Failed to resolve CIP-Itemtype for variable creation: 0xD2 - WORD` (a `dword` tag says `0xD3 - DWORD`). With `useMultiRead: false` the same configuration starts; the tag then fails on every read instead.

## Messaging mode

`messagingMode` decides how the input talks to the controller. Both modes first open a session: the EtherNet/IP registration on the TCP connection that every request travels in.

* Unset (the default): the input opens a CIP connection. If the controller keeps refusing one, the input switches to unconnected messaging. See [When messagingMode is unset](#when-messagingmode-is-unset).
* `connected`: the input always opens a CIP connection with a Forward Open request and never switches to unconnected messaging. This is how earlier versions of the input read.
* `unconnected`: the input never opens a CIP connection. It reads every tag as its own Unconnected Send request. Use it for a controller that refuses every Forward Open.

The values are case-insensitive. Anything else, including an empty string, is rejected when the configuration is parsed.

### How much a tag can hold

In `connected` mode, or with `messagingMode` unset, the input first asks for a Large Forward Open connection, 4000 bytes. It drops to the standard Forward Open, 511 bytes, only when the controller refuses the large one for its size: extended status `0x0109` (invalid connection size), or general status `0x08` (service not supported) from a controller without Large Forward Open. It then stays at 511 bytes until the bridge restarts: an input that has already dropped to 511 bytes asks for 511 bytes again after every later refusal and every reconnect, and no refusal returns it to 4000 bytes. Any other refusal of the 4000-byte request is reported with the controller's status, and the next attempt asks for the large size again, after the wait described under [Connection handling](#connection-handling) (once a minute for a refused connection path) — unless `messagingMode` is unset and this is the refusal that switches the input to unconnected messaging, as [When messagingMode is unset](#when-messagingmode-is-unset) describes; the next attempt then sends no Forward Open. The input does not drop to the standard size for such a refusal; to read a controller that only accepts the standard Forward Open but refuses the large one with another code, set `messagingMode: unconnected`.

In `unconnected` mode the input reads at most 498 bytes of data per tag, 504 bytes including the reply's headers. This is a limit of how this input reads: it sends one Read Tag request per tag and does not split a tag over several requests. It is not a limit of the tag itself. Because of that:

* A tag of a fixed-size type that needs more, such as a large array, is refused when the input starts. The error names the tag, the bytes it needs and the limit.
* The input cannot size a user-defined type, an Add-On Instruction, a STRING or an attribute at startup. Their size is known only to the controller. The input starts anyway. If such an item is too big, its read fails every poll and the input logs it by name ([ENG-8622](https://linear.app/united-manufacturing-hub/issue/ENG-8622)).

When a read does not fit, the controller sends only the bytes that fit and marks the reply with general status `0x06` (partial transfer). In `unconnected` mode the input never publishes such a tag. It logs the tag by name, with the bytes that did fit, and publishes the other tags of the same poll. The session stays open, even when this tag is the only one configured. In `connected` mode a user-defined type or an Add-On Instruction that does not fit is published truncated ([ENG-8621](https://linear.app/united-manufacturing-hub/issue/ENG-8621)). A scalar or an array that does not fit fails with a decode error and is not published.

### When messagingMode is unset

When the controller refuses a Forward Open, the error names its reason. If unconnected messaging could get past the refusal, the error also names `messagingMode`. A route-path refusal (`0x0311`, `0x0312`, `0x0315` or `0x0318`) is not one of them: an unconnected read is routed over the same route, so the error points at the route instead.

The first refused connection attempt changes nothing. When the controller also refuses the second attempt, the input switches to unconnected messaging. It opens a new TCP connection and session for it. The refused attempt's own error says that the next attempt reads the tags without a connection.

The input does not switch when the refusal cannot be fixed that way:

* The controller says the route path is wrong (`0x0311`, `0x0312`, `0x0315` or `0x0318`). An unconnected read is routed over the same route, so the input retries the CIP connection once a minute, as [Connection handling](#connection-handling) describes.
* The controller refuses the connection size (`0x0109`) of the standard Forward Open. Its 511 bytes are the smallest size the input asks for, so a connection is not possible. The error names the controller's maximum size when the controller sends it.

Before it switches, the input checks that every configured tag fits an unconnected reply:

* If a tag needs more than 498 bytes of data, the input stays on the CIP connection and keeps retrying. The error names each such tag. Remove those tags from the list to let the input switch.
* If the input cannot work out a tag's size, it also stays on the CIP connection. This applies to user-defined types, Add-On Instructions, STRINGs and attributes. To read these tags without a connection, set `messagingMode: unconnected`. The input then reads the tags that fit and logs the others by name on every read.

The switch is logged once, as a warning, at the moment it happens. The line names the controller's reason, the 498 bytes of data per tag that unconnected messaging carries, the configured tags — the first ten, then a count of the rest — and who has to act: whoever administers the controller has to make it accept connections again, and restart the bridge, for the input to return to a CIP connection. A controller that also refuses the unconnected transport's session registration never lets a poll run, and the warning is still written.

The input asks for a CIP connection on every connect until two refusals in a row switch it; the switch is one way, and the input keeps unconnected messaging until the bridge restarts. After the switch, every later connect goes straight to unconnected messaging and sends no Forward Open, whatever made Benthos call Connect again — a network blip, a controller reboot. A controller that refused because it was, for example, momentarily out of connection slots is therefore not asked again automatically: when the controller accepts connections again, restart the bridge, and the input asks for a CIP connection as at its first start.

## Connection handling

If the PLC refuses a connection, the input closes the TCP connection of that attempt, so no session stays open on the PLC. Benthos then retries. The delay between attempts grows by a factor of 1.5 from 100 ms to one second, and each delay varies randomly by up to 50 %.

The error of a refused Forward Open names the controller's own reason, for example `general status 0x01 (connection failure), additional status 0x031C`. The general status comes with its meaning, or `unknown` for a code the input has no meaning for. Every additional status word follows as a bare hex value, in the order the controller sent it, without an interpretation: look it up in the controller's documentation. `0x031C`, for example, is ODVA's code for a miscellaneous connection failure, so the controller gives no more specific reason. For a routing error the message also names the remaining path size, for example `remaining path size 2 words`.

If the controller refuses the Forward Open with a CIP status, the input waits before the next attempt: twice the `pollRate` after the first refusal, doubling after each further refusal, up to one minute. A successful connection resets the wait. If the controller rejects the connection path (general status `0x01`, connection failure, with a first additional status word of `0x0311`, `0x0312`, `0x0315` or `0x0318`; the same word under another general status is a parameter of that status, not a route-path refusal), the input retries once a minute and its error names the configured `path` and asks you to check it against the controller's configuration; `messagingMode: unconnected` does not help, because it sends the same path. Failures without a CIP status, such as an unreachable device, are retried at Benthos's pace only. A `pollRate` of 0 disables this wait.

With `messagingMode` unset, the second refused attempt in a row switches the input to unconnected messaging, unless the refusal names the route path or the connection size. [When messagingMode is unset](#when-messagingmode-is-unset) describes the switch; the input then keeps unconnected messaging until the bridge restarts.

If the input loses a connection before it has delivered the values of a poll, the input waits one `pollRate` before it reconnects. A PLC that drops every read therefore gets about one new connection per `pollRate`. The input reports the lost connection to Benthos before that wait, not after it. If the input has delivered at least one poll on the connection, it reconnects after Benthos's fixed delay of 100 ms. If none of the configured tags and attributes can be read, the input waits one `pollRate`. Whether it reconnects depends on why the reads failed:

* In `unconnected` mode, if the controller answered every failed read with an error status, such as a partial transfer or an unknown tag, the session works. The input keeps it and polls again. A refusal by a communication module on the CIP route, for example because the CPU was removed or the Unconnected Send timed out, also counts as such an answer: the input keeps the session and logs the failure every poll instead of reconnecting.
* Otherwise the input closes the connection and reconnects. In `connected` mode the driver's errors do not carry the controller's status, so the input always reconnects.

The input reads the device information (vendor, device type, product code, serial and name) once, on its first successful connection, and logs it. If the PLC drops the connection while the input reads the device information, that connection attempt fails. The next attempt does not read the device information.

On unconnected messaging, whether set with `messagingMode: unconnected` or switched to, the input opens a session and logs `EIP unconnected session established`; it never sends a Forward Open, and `Close` closes the session's TCP connection without a Forward Close. `pollRate` still paces the reads and the reconnects in this mode, although there is no connection whose request packet interval it could set.

## Delivery guarantees

### Delivery and acknowledgement

The input polls the configured tags and attributes; a CIP read carries no acknowledgement, so the input acknowledges nothing to the controller. A poll that reaches its end publishes one message per tag or attribute that could be read and hands the batch to the pipeline, which delivers that batch at least once. A poll that is interrupted publishes nothing. A read can lose the transport, or the input can be shut down mid-poll or during the pause at the end of a poll. The values the poll already read are then discarded before the pipeline receives them, and the input counts each of them in its `messages_dropped` metric. The tags are read again on a later poll, so what is lost is that moment's sample, not the tag. A tag whose read fails without losing the transport is not published for that poll — an intentional drop the input counts in its `messages_dropped` metric — and a value that changes between polls is missed: polling samples, it does not subscribe.

### State

The input keeps its state in memory only: whether it has queried the device information, whether the current session has delivered a poll, whether the next connect waits one `pollRate` first, how many connect attempts in a row the controller has refused and the wait before the next one, the connection size the input asks for, 4000 bytes until a size refusal demotes it to 511, whether an unset `messagingMode` has switched to unconnected messaging, and the session handle itself. None of it survives a restart. Nothing depends on it that the input cannot rebuild: after a restart it connects again, reads the device information on its first successful connection and polls on. A value is never recovered from state, only read fresh from the controller.

### Time

The input carries no timestamps of its own: a CIP read returns values, not the time at which the controller held them, and the input stamps no time on a message. Whatever timestamp a message carries is stamped after it leaves the input, so it is a processing time, and nothing bounds its distance to the moment the controller held the value: the input reads the items of a poll one after another and waits one `pollRate` after the last read before it hands the batch to the pipeline, so even the last value of a poll reaches the pipeline one `pollRate` after its read, an earlier one only after the reads in between as well, and whatever the pipeline does before stamping adds to that. The reads of one poll are not consistent with each other either: they happen one after another, so they can span scan cycles of the PLC, and values that must belong together need a consistency mechanism, such as a struct the PLC holds unchanged for the read. The input checks none of the assumptions for time-series data itself.

### Errors

A tag whose read fails without losing the transport is skipped, logged by name and counted in the input's `messages_dropped` metric, and the other tags of the same poll are published. A read that loses the transport does not skip just that tag: it ends the poll and discards the values the poll already read, as [Delivery and acknowledgement](#delivery-and-acknowledgement) says. No per-tag failure is retried within a poll: a read that does not fit returns the same partial reply every time, so a retry would fail the same way. A failure of the transport — the TCP connection, the session, or a refused Forward Open — makes the input ask the pipeline to reconnect. The delay between attempts grows by a factor of 1.5 from 100 ms to one second. [Connection handling](#connection-handling) describes the wait before a reconnect. The input waits one `pollRate` when the session has not delivered a poll yet. It also waits one `pollRate` when none of the configured items could be read. Otherwise it reconnects after Benthos's fixed delay of 100 ms. How long the input waits after a refused Forward Open is described under [Connection handling](#connection-handling). With `messagingMode` unset, a refused Forward Open can also switch the input to unconnected messaging, as [When messagingMode is unset](#when-messagingmode-is-unset) describes.

### Limits

The first three limits are described under [How much a tag can hold](#how-much-a-tag-can-hold).

* In `unconnected` mode a tag gets at most 498 bytes of data, 504 including the reply's headers ([ENG-8754](https://linear.app/united-manufacturing-hub/issue/ENG-8754)). With `messagingMode` unset, the input does not switch to unconnected messaging while a configured tag needs more or cannot be size-checked, so large tags do not start failing after a switch ([ENG-8531](https://linear.app/united-manufacturing-hub/issue/ENG-8531)).
* In `unconnected` mode a user-defined type, an Add-On Instruction, a STRING or an attribute cannot be size-checked at startup. Such an item is read if it fits and is logged by name on every read that does not ([ENG-8622](https://linear.app/united-manufacturing-hub/issue/ENG-8622)).
* In `connected` mode a user-defined type or an Add-On Instruction that does not fit the connection is published truncated ([ENG-8621](https://linear.app/united-manufacturing-hub/issue/ENG-8621)).
* In `connected` mode the input ships no size check of the tags against the CIP connection: no tag is refused at startup for needing more bytes than the connection holds, so an input demoted to the standard 511 bytes starts with tags that do not fit it. Such a tag is then published truncated or fails with a decode error, as [How much a tag can hold](#how-much-a-tag-can-hold) describes ([ENG-8753](https://linear.app/united-manufacturing-hub/issue/ENG-8753)).
* A connection demoted to the standard size asks for 511 bytes whatever maximum the controller sent in the word after `0x0109`. The input does not read the size the controller offers, so a controller that supports more than 511 bytes is never asked for more ([ENG-8755](https://linear.app/united-manufacturing-hub/issue/ENG-8755)).
* The values of a poll are held only in memory between the read and their delivery. A crash in that time loses them. The pipeline retries a failed batch only in memory too ([ENG-6683](https://linear.app/united-manufacturing-hub/issue/ENG-6683)).
