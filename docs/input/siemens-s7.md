# Siemens S7

The Siemens S7 input reads values from S7-300, S7-400, S7-1200 and S7-1500 PLCs over the S7 communication protocol. It sends one message per configured address on every read. The input only reads: it never writes to the PLC.

This page describes the configuration, the address format and what each message carries. To process the data, go to [Data types](#data-types), [Dates and times](#dates-and-times) and [Output](#output). To connect a PLC, start at [Configuration](#configuration). What happens to values when a read fails or the process stops is in [Delivery guarantees](#delivery-guarantees).

An S7-1200 or S7-1500 gives out data only after two changes in TIA Portal:

1. Turn off "Optimized block access" for each data block you read, then compile and download the block. The input reads by absolute address, and an optimized block has none. After compiling, the "Offset" column of the block shows the byte offset of each variable; use it in the address.
2. In the "Protection" section of the CPU properties, select "Permit access with PUT/GET".

PUT/GET has no authentication: any host that reaches the PLC on TCP port 102 can then read and also write every data block without optimized access, inputs, outputs and bit memory. The partial protection levels of the CPU do not block it; only "No access (complete protection)" does, and that also blocks this input. Let only the UMH instance reach port 102, with a firewall or a separate network.

## Configuration

The input needs the PLC's network address, the rack and slot of its CPU, and the list of addresses to read.

```yaml
input:
  s7comm:
    tcpDevice: '192.168.0.1'
    rack: 0
    slot: 1
    timeBetweenReads: 1s
    timeout: 10
    disableCPUInfo: false
    addresses:
      - "DB1.DBD20"                  # double word at byte 20 of data block 1
      - "DB1.DBD24:type=Real"        # Real at byte 24
      - "DB1.DBB30:type=String[10]"  # String of up to 10 characters at byte 30
```

### Configuration parameters

The input takes the following fields. Only `tcpDevice` and `addresses` are required.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `tcpDevice` | string | required | IP address or hostname of the PLC, optionally with a port, for example `192.168.0.1:102`. Without a port, the input connects to port 102. |
| `rack` | integer | `0` | Rack of the CPU. |
| `slot` | integer | `1` | Slot of the CPU in the rack. An S7-1200 or S7-1500 is usually in slot 1, an S7-300 in slot 2. |
| `timeBetweenReads` | duration | `1s` | Time between two reads, with a unit: `ns`, `us`, `ms`, `s`, `m` or `h`, for example `500ms`, `1s` or `2m`. The input refuses to start on a bare number such as `1000`. Zero or a negative value logs a warning, and the input uses `1s`. Low values can overload the PLC. |
| `timeout` | integer, seconds | `10` | Timeout for connecting and for each read request. Keep it longer than `timeBetweenReads`: the connection closes after `timeout` seconds without a request, and the input then delivers no data. `0` turns off both the timeout and that idle close; a PLC that stops answering then holds the read forever. |
| `disableCPUInfo` | boolean | `false` | Set to `true` to skip reading the CPU information. Use it when the log shows `Failed to get CPU information`. |
| `batchMaxSize` | integer | none | Deprecated and ignored. The input logs a warning when it is not `0`. The input agrees the PDU (protocol data unit) size, the largest message either side sends, with the PLC when it connects. |
| `addresses` | list of strings | required | The addresses to read. See [Address format](#address-format). |
| `compatibility` | object | none | Opt-in behavior changes. See [Counters and timers in the old format](#counters-and-timers-in-the-old-format). |

## Address format

Each entry in `addresses` is a unified address: a Siemens address, then options as `key=value` pairs after a colon. The Siemens address says where in the PLC memory to read. Write it as TIA Portal shows it, without the leading `%`. The only option, `type`, says which data type the bytes hold.

```text
<Siemens address>[:type=<Type>]
<Siemens address> = <area><size><offset>[.<bit>]
```

The `.<bit>` part is required for a bit and not allowed otherwise: `DB5.DBX5` alone is refused. A bit outside a data block has no size letter (`I0.3`), and a timer is `T<n>`, see [Memory areas](#memory-areas).

Examples: `DB5.DBD4:type=Real`, `DB5.DBX0.1`, `MW12:type=Int`, `I0.1`.

| Part | What it means | Example |
|------|---------------|---------|
| `area` | Memory area in the PLC | `DB5.DB`, `M`, `I`, `Q` |
| `size` | Size letter: `X` bit, `B` byte, `W` word, `D` double word | `D` in `DB5.DBD4` |
| `offset` | Byte position within the area | `4` in `DB5.DBD4` |
| `bit` | Bit number 0–7, for a bit address only. Bit 0 is the least significant bit of the byte. | `1` in `DB5.DBX0.1` |
| `type` | Data type, optional | `Real` in `DB5.DBD4:type=Real` |

Without `type=`, the size letter gives the type: `X` is Bool, `B` is Byte, `W` is Word and `D` is DWord.

Addresses are not case-sensitive: `db1.dbw0:type=int` reads the same as `DB1.DBW0:type=Int`. The input refuses to start if an address contains `%`. It does not read the peripheral areas that TIA Portal writes as `%IW0:P`.

### Memory areas

The area names the part of the PLC memory that an address reads.

| Area | Name | Description | Example |
|------|------|-------------|---------|
| `DB<n>.DB` | Data block | Main data storage, most commonly used | `DB1.DBD20` |
| `I` | Input | Process image of the inputs (sensors, switches) | `IW0`, `I0.1` |
| `Q` | Output | Process image of the outputs (actuators, relays) | `QW0`, `Q0.1` |
| `M` | Bit memory (Merker) | Internal flags and words | `MW10`, `M0.0` |
| `T<n>` | Timer, S7-300 and S7-400 only | Timer `n`, read as a Word, or in milliseconds with `type=S5Time`. An S7-1200 or S7-1500 has no such timers: the PLC refuses the address on every read, and then the input sends no value for any of its addresses. On these CPUs, read an IEC timer from its data block instead, for example its elapsed time as `DInt`. | `T3`, `T3:type=S5Time` |

A bit outside a data block has no size letter: `M10.1`, `I0.1`, `Q4.7`.

Counters have no unified address yet: `C5` is refused. Read a counter with the [old format](#the-old-address-format), `C.W5`, and set `compatibility.correct_counter_timer_reads` as [Counters and timers in the old format](#counters-and-timers-in-the-old-format) describes. The input sends the counter's raw word. A PLC likely codes the count in BCD (binary-coded decimal, one decimal digit per 4 bits), so a count of 12 arrives as 18 (`0x0012`); this is not verified on a PLC with counters. Counters, like timers, exist on S7-300 and S7-400 only; on an S7-1200 or S7-1500 a counter address stops every value of the read, as for timers.

### Data types

Name a type with `type=`. It must fit the size letter. A type longer than 4 bytes uses `B` and its start byte, the offset TIA Portal shows for the variable; for a `String` or `WString` that is its header, not its first character: `DB5.DBB12:type=LReal` reads 8 bytes from byte 12. This use of `B` is an extension of the Siemens syntax.

| Type | Size | Size letter | Value in the message | Example address |
|------|------|-------------|----------------------|-----------------|
| `Bool` | 1 bit | `X` | `true` or `false` | `DB1.DBX5.2` |
| `Byte` | 1 byte | `B` | number 0 to 255 | `DB1.DBB10` |
| `Char` | 1 byte | `B` | one character; a byte from 0x80 up as the Latin-1 character | `DB1.DBB10:type=Char` |
| `Word` | 2 bytes | `W` | number 0 to 65535 | `DB1.DBW20` |
| `Int` | 2 bytes | `W` | number -32768 to 32767 | `DB1.DBW20:type=Int` |
| `S5Time` | 2 bytes | `W` | duration in milliseconds, such as `1200` | `DB1.DBW30:type=S5Time` |
| `Date` | 2 bytes | `W` | text, such as `2026-12-11` | `DB1.DBW36:type=Date` |
| `DWord` | 4 bytes | `D` | number 0 to 4294967295 | `DB1.DBD100` |
| `DInt` | 4 bytes | `D` | signed 32-bit number | `DB1.DBD100:type=DInt` |
| `Real` | 4 bytes | `D` | 32-bit floating-point number; `NaN`, `+Inf` or `-Inf` as text | `DB1.DBD200:type=Real` |
| `TOD` | 4 bytes | `D` | text, such as `12:34:56.789` | `DB1.DBD66:type=TOD` |
| `LReal` | 8 bytes | `B` | 64-bit floating-point number; `NaN`, `+Inf` or `-Inf` as text | `DB1.DBB74:type=LReal` |
| `LTOD` | 8 bytes | `B` | text, such as `12:34:56.789000000` | `DB1.DBB0:type=LTOD` |
| `DT` | 8 bytes | `B` | text, such as `2026-12-11T12:34:56.789` | `DB1.DBB24:type=DT` |
| `LDT` | 8 bytes | `B` | text, such as `2026-12-11T12:34:56.789000000` | `DB1.DBB12:type=LDT` |
| `DTL` | 12 bytes | `B` | text, such as `2026-12-11T12:34:56.789000000` | `DB1.DBB160:type=DTL` |
| `String[n]` | n + 2 bytes | `B` | text of up to n characters, n is 1 to 254 | `DB1.DBB86:type=String[20]` |
| `WString[n]` | 2n + 4 bytes | `B` | text of up to n characters, n is 1 to 16382 | `DB1.DBB112:type=WString[20]` |

The input also accepts `Time_Of_Day`, `LTime_Of_Day` and `Date_And_Time` for `TOD`, `LTOD` and `DT`.

An address must fit into one reply from the PLC. The PLC sets the PDU size when the input connects; the input asks for 480 bytes. A reply holds 25 bytes besides the data, so at a PDU size of 240 a `String` holds up to 212 characters and a `WString` up to 105. An address that does not fit keeps the input from connecting: it logs `exceeds PDU size` on every attempt.

Each address is checked against the others when the input starts:

* The same address twice, in any case, stops the input with `duplicate address`.
* One Siemens address with two types, such as `DB1.DBW0` and `DB1.DBW0:type=Int`, stops the input. Both would send the same `s7_address`, so one tag would get two values. Keep one of them.
* An address in the old format that reads exactly the same bytes as a unified address, such as `DB1.W0` next to `DB1.DBW0`, is not read. The input logs a warning that names both. Counters and timers are not dropped this way.
* Addresses that read some of the same memory, in either format, such as `DB1.DBD0` and `DB1.DBB1`, or `DB1.DBB0` and `DB1.DBX0.7`, are all read. The input logs one warning that names each pair.

The input does not decode SInt, USInt, UInt, UDInt, LInt, ULInt, LWord, Time, LTime and WChar. Read them as the type of the same size, for example `DInt` for `Time` (milliseconds), `Word` for `UInt` or two `DWord` addresses for `LInt`. The error message names the type to use.

### Dates and times

The input sends a date, a time of day or a date and time as ISO 8601 text, as the PLC holds it. The text has no time zone, because the S7 date and time formats carry none: the bytes do not say whether the PLC program stored UTC or local time. Check which one your program writes, for example with the CPU's time-of-day settings in TIA Portal, before you add an offset. It sends a duration (`S5Time`) as a number of milliseconds.

The value does not set the message timestamp. The input sets no timestamp; the [tag processor](../processing/tag-processor.md) stamps each message with the time it processes it.

The input does not check the bytes. Bytes that hold no valid date still give a date that looks real: twelve zero bytes read as `DTL` give `-0001-11-30T00:00:00.000000000`.

To turn a `DT`, `LDT` or `DTL` value into Unix milliseconds in a `nodered_js` processor, add the time zone yourself. Keep one of the two lines:

```javascript
// The PLC program stores UTC:
msg.payload = new Date(msg.payload + "Z").getTime();
// The PLC program stores local time at a fixed offset; daylight saving time is not applied:
// msg.payload = new Date(msg.payload + "+01:00").getTime();
return msg;
```

This works for the types with a date; for `LDT` and `DTL` JavaScript keeps the first three of the nine fraction digits. A `TOD` or `LTOD` value has no date, and the snippet turns it into `NaN`. To get milliseconds since midnight instead:

```javascript
// TOD or LTOD to milliseconds since midnight; digits after the third are dropped:
const [h, m, s] = msg.payload.split(":");
const [whole, fraction = ""] = s.split(".");
msg.payload = ((Number(h) * 60 + Number(m)) * 60 + Number(whole)) * 1000 + Number(fraction.slice(0, 3).padEnd(3, "0"));
return msg;
```

Do not call `new Date(msg.payload)` without `Z` or an offset. JavaScript then reads the text in the time zone of the benthos-umh process, which differs between hosts. A `Date` such as `2026-12-11` is read as midnight UTC.

### Examples

These addresses show each memory area and some of the types.

```yaml
addresses:
  # Data block reads
  - "DB1.DBX0.0"                 # Bit 0 of byte 0, a boolean flag
  - "DB1.DBD8"                   # Unsigned 32-bit double word at byte 8
  - "DB1.DBD16:type=Real"        # 32-bit float at byte 16
  - "DB1.DBB28:type=String[50]"  # String of up to 50 characters at byte 28
  - "DB1.DBB80:type=DTL"         # Date and time at byte 80

  # Inputs (I), reading from sensors, switches and so on
  - "I0.0"                       # Input bit 0, for example a digital sensor
  - "IW4"                        # Input word at byte 4, for example an analog value

  # Outputs (Q), reading back output states
  - "Q0.0"                       # Output bit 0, for example a relay state

  # Bit memory (M)
  - "M0.0"                       # Merker bit, an internal flag
  - "MW10:type=Int"              # Merker word at byte 10, as a signed number
```

### The old address format

The old format is the address format of earlier versions of this input, such as `DB1.DW20`. The input still reads it, and one input can mix both formats. Use unified addresses in new bridges. At startup the input logs an info line for each old address, with the unified address to use instead, where one exists. The old format uses the area names of the Snap7 library: `PE` for inputs, `PA` for outputs and `MK` for bit memory. Write it in capitals. Do not end an old address with a dot: `DB1.DW20.` is read, but its `s7_address` is not a valid tag name.

```text
DB<number>.<type><offset>[.<extra>]
<area>.<type><offset>[.<extra>]
```

| Old format | Unified address |
|------------|----------------|
| `DB1.X5.2` | `DB1.DBX5.2` |
| `DB1.B10` | `DB1.DBB10` |
| `DB1.C10` | `DB1.DBB10:type=Char` |
| `DB1.W20` | `DB1.DBW20` |
| `DB1.I20` | `DB1.DBW20:type=Int` |
| `DB1.DW100` | `DB1.DBD100` |
| `DB1.DI100` | `DB1.DBD100:type=DInt` |
| `DB1.R200` | `DB1.DBD200:type=Real` |
| `DB1.DT0` | `DB1.DBB0:type=DT` |
| `DB1.S30.10` | `DB1.DBB30:type=String[10]` |
| `MK.X0.0`, `MK.W10` | `M0.0`, `MW10` |
| `PE.X0.0`, `PE.W0` | `I0.0`, `IW0` |
| `PA.X0.0`, `PA.W0` | `Q0.0`, `QW0` |
| `T.W0` | `T0`, S7-300 and S7-400 only |
| `C.W0` | none yet, keep `C.W0`; S7-300 and S7-400 only |

Moving an address from the old format to a unified address changes these things downstream:

* `s7_address` and `s7_unified_address` carry the address in the format it is written in, so they change with it. `s7_address` of a unified address is always in capitals. With `s7_address` as tag name, the tag moves to a new topic, and its history continues under the new name.
* `DT` changes its value. The old `DB1.DT0` sends Unix nanoseconds as a number. `DB1.DBB0:type=DT` sends text such as `2026-12-11T12:34:56.789`. Unix nanoseconds are too large for a 64-bit floating-point number, so `nodered_js` and the tag processor lose their last digits and may print the number as `1.765468496789e+18`.

#### Counters and timers in the old format

An old counter or timer address such as `C.W5` or `T.W3` reads a different counter or timer than it names, unless you set a flag: `C.W5` reads counter 40 and `T.W3` reads timer 24, eight times the number. Number 0 reads the right one either way. The unified `T3` always reads timer 3.

```yaml
input:
  s7comm:
    compatibility:
      correct_counter_timer_reads: true
```

With the flag, `C.W<n>`, `C.I<n>`, `T.W<n>` and `T.I<n>` read the counter or timer they name. The flag and the warning below cover only these four forms: any other old type on a counter or timer, such as `C.DW5`, still reads number × 8, with or without the flag, and the input names it in a separate warning at startup. Use `W` or `I`. The flag is off unless you set it to `true`: an absent `compatibility` block, an absent key and an explicit `false` all keep the old behavior. Without the flag, the input logs a warning at startup that names each address it affects, for example `C.W5 reads counter 40`. Turning the flag on changes the values those addresses send. A benthos-umh version without the flag refuses to start with `field compatibility not recognised`.

#### Typed requests

A unified address reads every type as plain bytes and decodes them in benthos-umh, except `Bool`, counters and timers. The old format asks the PLC for typed values. A PLC can refuse such a request with `CPU : Invalid Transport size`. An S7-1200 CPU 1211C refuses the old `DT` this way.

### If the PLC refuses an address

If an address points at something the PLC does not give out, the read fails. The likeliest cause is a data block with optimized block access, which the PLC does not give out over PUT/GET. Others are a data block that does not exist and an offset past the end of a block. The log names the address and the PLC's reason, for example `the PLC refused DB99.DBW0: CPU : Item not available`.

The input then sends no value for any of its addresses, not only for the refused one, and logs the error on every read. A value for the refused address would be made up. Correct or remove that address: check the block number, the offset and the block's access setting against your PLC project.

## Output

The input sends one message per address and read. The payload is the value as JSON: a decimal number, `true` or `false`, or text in double quotes. A STRING, WSTRING, CHAR, date, time of day or date and time is text, such as `"Hello"` or `"12:34:56.789"`. A Real or LReal that is not a number or is infinite is the exception: its payload is `NaN`, `+Inf` or `-Inf` without quotes, which is not JSON, and the `tag_processor` turns it into the string `"NaN"`, `"+Inf"` or `"-Inf"`. Each message carries two metadata fields:

| Metadata | Value | Example |
|----------|-------|---------|
| `s7_address` | The Siemens address, without options, in capitals: `db5.dbd4:type=real` sends `DB5.DBD4`. It contains only characters a UNS topic allows, so it can serve as the tag name. Its dots split the topic: `DB5.DBD4` as tag name gives the virtual path `DB5` and the name `DBD4`. | `DB5.DBD4` |
| `s7_unified_address` | The unified address, exactly as configured. It tells two reads of the same bytes as different types apart. | `DB5.DBD4:type=Real` |

For an address in the old format, both fields hold the address as configured, such as `DB1.DW20`.

## Batching behavior

The input splits its addresses into requests, because the S7 protocol limits each request:

* A request holds at most 20 addresses.
* The request must fit into the PDU size the PLC set when the input connected. It takes 19 bytes plus 12 per address, so at a PDU size of 240 a request holds 18 addresses.
* The reply must fit into the PDU size too. It takes 21 bytes plus, per address, 4 bytes and its data rounded up to an even number of bytes.

The first limit an address list reaches sets the number of requests. At a PDU size of 240, 40 words need three requests. Each read then makes its requests one after the other. Addresses in different requests are read at slightly different times, and each extra request adds a round trip to the PLC.

## Delivery guarantees

### Delivery and acknowledgement

The input polls: it waits `timeBetweenReads`, reads every address, and waits again. An S7 read carries no acknowledgement, so the input acknowledges nothing to the PLC. A read that completes sends one message per address and hands them to the pipeline as one batch. If an output rejects the batch, the input sends the same batch again from memory until it is accepted, so a value can arrive twice. A read that fails sends nothing: the values it already read are discarded. The log shows each failed read; no metric counts the discarded values. The addresses are read again on the next read, so what is lost is that moment's value, not the address. A value that changes and changes back between two reads is missed: polling samples the PLC, it does not subscribe to changes.

### State

The input keeps its state in memory only: the connection, the PDU size the PLC set, and the requests it built from `addresses` when it connected. None of it survives a restart, and the input rebuilds all of it when it connects again. A value is never taken from state, only read fresh from the PLC.

### Time

The input sets no timestamp. Whatever timestamp a message carries is stamped after it leaves the input, for example by the [tag processor](../processing/tag-processor.md), so it is a processing time. The input hands the values to the pipeline right after the read. The requests of one read happen one after another, so values from different requests can come from different PLC cycles. Values that must belong together need a mechanism in the PLC, such as a data block the program holds unchanged while it is read. A date or time the PLC holds is data, as [Dates and times](#dates-and-times) says, and does not set the timestamp. The input checks none of the assumptions for time-series data itself.

### Errors

A request that fails, for example because the connection dropped, ends the read. The input logs `Failed to read batch <n>` and connects again. An address the PLC refuses also ends the read, but the connection stays open. The input then logs `the PLC refused <address>: <reason>` on every read. It sends no value for any address until the address is fixed, as [If the PLC refuses an address](#if-the-plc-refuses-an-address) describes. The input retries no PLC request within a read and has no dead-letter queue: every read starts fresh. Only a batch an output rejects is sent again, as [Delivery and acknowledgement](#delivery-and-acknowledgement) describes.

### Limits

* Polling misses a change that is shorter than `timeBetweenReads`. Do not count events by watching a value change; count them in the PLC and read the counter.
* One refused address stops every value of the read.
* With `timeBetweenReads` longer than `timeout`, the input delivers no data.
* Each address must fit into one reply of the PLC, as [Data types](#data-types) describes.
* Counters are read only as their raw word, through the old format.
* A DB number above 65535 or a byte offset above 2,097,151 reads other data without an error.
* The values of a read are held only in memory between the read and their delivery. A crash in that time loses them.
* Discarded values are logged, not counted.
