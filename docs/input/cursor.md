# Cursor (Input)

The `cursor` input picks up new records from a source that only answers queries, such as a CSV file that an ERP appends to, a database table or a REST endpoint. Each poll reads only the records past a saved cursor (a byte offset, an id or a timestamp), and the cursor moves forward only after the output has accepted the records.

Use it for sources that do not push changes. Streaming inputs such as `uns`, OPC UA, Modbus or Kafka track their own position and do not need it.

## Quick start: new rows from a SQL table

```yaml
input:
  cursor:
    initial: '0'
    advance: root = this.id
    read:
      - sql_raw:
          driver: postgres
          dsn: postgres://user:pass@erp:5432/erp
          query: SELECT id, customer, quantity FROM orders WHERE id > $1 ORDER BY id LIMIT 1000
          args_mapping: root = [ @cursor ]
      - unarchive:
          format: json_array
```

`read` asks for the rows past `@cursor`, `unarchive` turns the result into one message per row, and `advance` takes the `id` of the last row as the next cursor. This example is safe for a table with one writer; see [Rules for `read` and `advance`](#rules-for-read-and-advance) for tables with several writers.

## Example: orders appended to a CSV file

The cursor is the byte offset of the first line that was not sent yet.

```yaml
input:
  cursor:
    initial: '0'
    advance: root = @next_offset
    read:
      # complete rows after the cursor; a shorter file restarts at the top
      - mapping: |
          let data = file(path: "/data/orders.csv", no_cache: true).catch("".bytes())
          let header = $data.string().split("\n").index(0).catch("")
          let header_end = $header.bytes().length() + 1
          let start = if @cursor < $header_end || @cursor > $data.length() { $header_end } else { @cursor }
          let lines = $data.slice($start).catch("".bytes()).string().split("\n").slice(0, -1)
          let rows = $lines.filter(l -> l.trim() != "")
          meta next_offset = $start + $lines.map_each(l -> l.bytes().length() + 1).sum()
          root = if $rows.length() == 0 { deleted() } else { ($header + "\n" + $rows.join("\n")).parse_csv() }
      - unarchive:
          format: json_array
```

A row is sent once its line ends with a newline, so a row that is still being written waits for the next poll. When the file becomes shorter than the cursor, for example after a fresh export, the input reads it again from the top. The mapping reads the whole file on every poll, which suits files of a few MB. The file must only be appended to; editing or deleting a row can resend the whole file or stop the flow, see [Known limitations](#limitations-of-a-csv-file-with-a-byte-offset-cursor).

## Fields

| Field | Meaning | Default |
|---|---|---|
| `read` | Processors that fetch the rows past `@cursor`, such as `sql_raw`, `http` or `mapping`. Each message they return is one row. At least one processor. | required |
| `advance` | Bloblang that maps the last row of a batch to the next cursor, such as `root = this.id`. | required |
| `initial` | The cursor before the first poll, as JSON, such as `0`. Used only while the cursor file does not exist. Without it, a query such as `WHERE id > $1` would match no row. | required |
| `interval` | How long to wait after a poll that returned no rows or failed. At least `100ms`. | `5s` |
| `timeout` | The longest `read` may run before the poll counts as failed. | `1m` |
| `cursor_path` | The file the cursor is saved in, as JSON. Leave it empty; see [The cursor file](#the-cursor-file). | empty: a file under `/data/cursors/` |

## How a poll works

1. The input waits until the output has accepted the previous batch. Only one batch is in flight at a time.
2. It runs `read` on one empty message that carries the saved cursor in `@cursor`.
3. If `read` returns no rows, the input waits `interval` and polls again. The cursor does not change.
4. It runs `advance` on the last row and sends all rows as one batch.
5. When the output accepts the batch, the input writes the new cursor to the cursor file. When the output rejects it, the same batch is sent again until the output accepts it; `read` does not run again in the meantime, and the cursor stays.

Delivery is at least once. A clean restart sends nothing again. If the flow stops or crashes after the output received a batch but before the cursor was saved, that one batch is sent again after the restart. Rows are never skipped. Give every row a key that stays the same when it is sent twice, so that a consumer can drop the repeat.

If `read` fails, runs longer than `timeout`, returns a message with an error, or `advance` fails or returns `null`, the input logs an error with the current cursor, sends nothing and polls again after `interval`.

## Rules for `read` and `advance`

The input cannot check what `read` and `advance` do. They have to follow these rules, or rows are skipped or sent again:

- **Oldest first, unique cursor.** `read` returns rows in cursor order, and `advance` gives every row a different value. A timestamp alone is not unique; use the timestamp plus a key, such as `root = {"ts": this.ts, "id": this.id}` with `WHERE ts > $1 OR (ts = $1 AND id > $2) ORDER BY ts, id`.
- **Bounded page.** `read` limits the rows per poll, for example with `LIMIT 1000`. A page is held in memory and is sent again as a whole after a crash.
- **No filtering inside `read`.** Filter rows in the query or in `pipeline`. If `read` drops every row of a page, the cursor never moves past it.
- **Commit order.** An id-only cursor is safe only when rows commit in id order, which a single writer guarantees. For a table with several writers, use the timestamp plus a key, and read only rows older than a settle time on the database clock, such as `AND ts < now() - interval '5 seconds'`.
- **A cursor that survives JSON.** `advance` returns numbers and strings, alone or in an object or array. Integers keep 64 bits. Timestamps keep the full precision of the column.

Do not use a `buffer` or an output wrapped in `drop_on` in a cursor flow: both accept messages that were not delivered, so the cursor moves past lost rows.

## The cursor file

The input saves the cursor as JSON in `/data/cursors/`, the folder umh-core keeps across restarts. The file is named after a hash of `read`, `advance` and `initial`, such as `cursor-3f9a0c1b2d4e5f60.json`, and the flow's log names it at start.

- **Renaming a flow** keeps its cursor.
- **Changing `read`, `advance` or `initial`** starts a new file, so the flow reads from `initial` again instead of applying an old cursor to a new query. Changing `interval`, `timeout` or the `pipeline` keeps the cursor.
- **Two flows with the same `read`, `advance` and `initial` share one file.** Change one of them, or give one its own `cursor_path`.
- **Deleting a flow leaves its file.** A new flow with the same `read`, `advance` and `initial` continues from it.
- **Moving a flow** to another instance without the file starts it from `initial`, which sends the whole source again. Copy the file along to prevent that.
- **To read again from an earlier point,** stop the flow, edit or delete its file, and start the flow. A file edited under a running flow is overwritten at the next accepted batch.

Set `cursor_path` only to keep the cursor somewhere else, such as outside umh-core. The file must be on a volume that survives restarts.

## Known limitations

The `cursor` input reads a source by asking it for the rows past the cursor. It sees a row only when the row is new and sorts after the cursor. Changes to rows it already sent are invisible to it. When you need updates and deletes, read the source's change log with a change data capture (CDC) tool instead.

### Limitations of every source

These limits come from reading the source with a query. They apply to files, SQL tables and REST endpoints alike.

| Case | What happens |
|---|---|
| A row that was already sent is updated | Nothing is sent. The consumer keeps the old values. |
| A row is deleted | Nothing is sent. No message tells the consumer that the row is gone. |
| A row is inserted and deleted between two polls | The row is never sent. |
| A row appears with a cursor value below the saved cursor: a late commit, a backfill, a device sending buffered data, a writer with a wrong clock | The row is never sent. |
| A row changes several times between two polls | The states between the two polls are lost. At most the state at the second poll is sent. |
| The cursor is a last-modified timestamp, such as `updated_at` | An updated row is sent again in its latest state, if every writer keeps the column current. Deletes are still not sent. |
| The cursor file is lost: the volume is recreated or the flow moves to another instance without it | The flow starts from `initial` and sends the whole source again. |
| The flow stops on a fault: the source is unreachable, a row cannot be parsed, the output rejects a row | The cursor stays on that row, and no later row is sent until the fault is fixed. |
| A whole page is sent again after a crash | At most one batch arrives twice. Give every row a stable key, see [How a poll works](#how-a-poll-works). |

### Limitations of a CSV file with a byte-offset cursor

The [CSV example](#example-orders-appended-to-a-csv-file) works only for a file that is appended to and never edited. Any other change moves the bytes under the saved offset.

| Case | What happens |
|---|---|
| A row above the offset is edited and the file keeps its length | Nothing is sent. |
| A row above the offset is deleted, or the file is rewritten shorter than the offset | The input reads the file again from the top and sends every row again. Edited rows arrive with their new values, mixed with every unchanged row. |
| A row above the offset is deleted while new rows are appended, or the file is replaced by one at least as long | The offset now points into the middle of a row. Either every poll fails with `wrong number of fields` and no later row is sent, or one row is sent with its first field cut. The flow stays stuck until the file or the cursor file is fixed by hand. |
| The file is rewritten in place while a poll reads it | The poll can see a shorter file and send every row again. Have the export write a temporary file and rename it. |
| One malformed row, such as a stray quote or a missing field | Every poll fails, and no later row is sent. |
| The file is missing or its share is unreachable | The file counts as empty. No rows are sent and no error is logged. |
| The first read of a large file | All rows arrive as one batch. |
| A file larger than a few MB | The whole file is read on every poll, which costs memory and time. |
| A byte order mark at the start of the file | The first column arrives as `null`. |
| An encoding other than UTF-8, such as Windows-1252 | Characters outside ASCII arrive unreadable. The export has to write UTF-8. |
| Quoted fields that span several lines | Safe only when the whole row is written before the next poll. |
| One new file per export in a folder | Not supported: the mapping reads one fixed path. |

### Limitations of a SQL table

A query returns only the rows it can match, so the cursor column decides what is captured.

| Case | What happens |
|---|---|
| Several writers and an id-only cursor | A row that commits after a row with a higher id was read is never sent. Use the timestamp plus a key with a settle time, see [Rules for `read` and `advance`](#rules-for-read-and-advance). |
| The table is truncated or swapped, or the id counter is reset | New rows sort below the cursor. The query returns nothing, and nothing reports it. |
| Timestamps stored in local time | In the hour that repeats when clocks go back in autumn, new rows sort behind the cursor and are never sent. Use an id or a UTC column. |
| A cursor value changes on its way back to the query, such as a timestamp cut to milliseconds or an id above 2^53 read as a float | The same rows are sent again on every poll, or rows are skipped. |
| `NULL` in the cursor column, random UUID keys, or no ordered column | Those rows are never sent: `>` never matches `NULL`, and without an ordered column there is no cursor. |
| No index on the cursor column | Every poll scans the whole table. |
