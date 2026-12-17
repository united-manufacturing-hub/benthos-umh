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

A row is sent once its line ends with a newline, so a row that is still being written waits for the next poll. When the file becomes shorter than the cursor, for example after a fresh export, the input reads it again from the top. The mapping reads the whole file on every poll, which suits files of a few MB.

## Fields

| Field | Meaning | Default |
|---|---|---|
| `read` | Processors that fetch the rows past `@cursor`, such as `sql_raw`, `http` or `mapping`. Each message they return is one row. | required |
| `advance` | Bloblang that maps the last row of a batch to the next cursor, such as `root = this.id`. | required |
| `initial` | The cursor before the first poll, as JSON. Used only while the cursor file does not exist. | `null` |
| `interval` | How long to wait after a poll that returned no rows or failed. | `5s` |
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
