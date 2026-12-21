# Value types of input plugins

Input plugins keep each value's type from the device to the UNS: a number stays a number, a string stays a string, a boolean stays `true` or `false`.

## String tags

The Modbus, Siemens S7, Ethernet/IP and sensorconnect inputs send a string tag as a JSON string. This covers Modbus and Ethernet/IP STRING tags, S7 STRING, WSTRING and CHAR, Ethernet/IP STRING attributes and sensorconnect text values. Earlier versions sent them without quotes, so the tag processor turned a string of digits into a number.

| String on the device | UNS value in earlier versions | UNS value now |
|---|---|---|
| `1234` | `1234` | `"1234"` |
| `12345678901234567` | `12345678901234568` | `"12345678901234567"` |

A processor that reads the payload before the tag processor sees `"1234"` with the quotes.

## Tags that change from number to string

The historian output drops every new row of a tag whose type changes from number to string. Choose one:

- Keep the tag a number: set `msg.meta.datatype = "number"` for it in the tag processor.
- Store both types: set `allow_datatype_changes: true` on the historian output.

## Ethernet/IP arrays

The Ethernet/IP input sends an array as a JSON array, `[1,2,3]` instead of `[1 2 3]`, with `null` for an element that is NaN or infinite. In the UNS the value is a string that holds the JSON array, such as `"[1,2,3]"`.
