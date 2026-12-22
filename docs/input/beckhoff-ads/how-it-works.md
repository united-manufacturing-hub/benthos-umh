# How it works

This section covers the background that makes the settings on the other pages understandable. It
explains how ADS addresses a device, how the PLC decides whether to accept this client, and what
the timing options control. None of it is required reading to get data flowing — the
[Quick start](quick-start.md) is enough for that.

## How ADS works

Four ideas cover almost everything you need to configure this input.

**A router, not a device.** Every TwinCAT system runs an AMS router, and you always talk to the
router rather than to the PLC program directly. It forwards each request to one of the devices behind it
(the PLC runtime, the I/O layer, the logger), selected by a port number. `851` is the first PLC
runtime on TwinCAT 3, `801` on TwinCAT 2.

**Two addresses, not one.** The IP address gets you to the router; an **AMS NetID** (six numbers,
usually written like an IP with `.1.1` appended) identifies the system at either end. Your request
carries both your own NetID and the target's. The plugin asks the PLC for its NetID on connect, so
normally only the IP needs configuring.

**A route authorizes you.** The PLC answers only clients it has a route for: an entry pairing your
NetID with the address it expects you to come from. Routes live on the PLC, survive reboots, and
can be created by the plugin itself (`username` + `password`) or by hand in TwinCAT. If a request
arrives with no matching route, the connection is accepted and then ignored. That is the most
common cause of an input that looks connected but reads nothing. See
[How a route is matched](#how-a-route-is-matched).

**One connection, two ways to read.** Everything runs over a single outbound TCP connection to port
48898, and normally no inbound port is needed. On that connection you either poll (`readType: interval`) or
subscribe and let the PLC push values when they change (`readType: notification`, the default).
Use `interval` when the symbol list is long enough to pass the PLC's notification limit, and
`notification` when values change less often than you would otherwise poll. Symbols are addressed by name, so `GVL_ProcessData.nMasterCycleCounter`
is all you need; the PLC resolves it to a handle.

## Getting the PLC to accept this client

A route has to exist on the PLC before any data flows, and there are three ways to create one: the
TwinCAT Connection Manager on a Windows host, a static route added in the TwinCAT System Manager or
XAE, or automatic registration by the plugin itself from `username` and `password`. Automatic
registration also needs `hostIP`, because that becomes the address stored in the route.
[Networking](networking.md) has the procedure for each, and
[How a route is matched](#how-a-route-is-matched) explains what the PLC checks.

## How a route is matched

An AMS route pairs an AMS NetID with an address, and the runtime uses both. The NetID selects the route, and it must equal the source NetID the client advertises. The address is checked against the **source IP the runtime observes**. If they disagree, the TCP connection stays up and the requests are silently dropped: no error, no reply. Replies to requests that do pass come back over the connection the client opened.

```mermaid
flowchart LR
  C["Client<br/>NetID 192.168.1.50.1.1<br/>IP 192.168.1.50"]
  subgraph PLC["PLC"]
    R["AMS router"]
    T["Route<br/>NetId 192.168.1.50.1.1<br/>Address 192.168.1.50"]
    Q{"Address = source IP<br/>the PLC sees?"}
  end
  OK["Reply on the client's<br/>own connection"]
  NO["Request dropped,<br/>no reply, connection stays up"]
  C -->|"request on TCP 48898"| R
  R -->|"look up by source NetID"| T
  T --> Q
  Q -->|yes| OK
  Q -->|no| NO
  OK --> C
```

`NetId` only has to match what the client advertises (`hostAMS`) and need not resemble the address.
`Address` must equal the source IP the PLC observes. Note *observes*, not *can reach*.

Replies and notifications normally arrive over the connection the client opened, so the input works
from a Docker container with no inbound path and no listening ports.

A device can instead answer only on a connection it opens back to the client on TCP `48898`. The
plugin accepts that connection and reads the replies from it, so there is nothing to configure. Two
things still have to hold: `48898` must be free on the client host, and the PLC must be able to
reach it. If the port is already taken, the plugin logs a warning that names it, and that device
cannot be read.

Routes are bidirectional by default. Leave that alone: with `Unidirectional` ticked, the runtime
stops accepting ADS calls from the system at the far end of the route, which is this client, so it
refuses the plugin's own requests.

A wrong `Address` produces a session that connects and registers successfully and then fails,
usually as repeated request timeouts rather than a connection error.

Automatic registration derives both fields from `hostIP` (`Address` = `hostIP`, `NetId` = `hostIP`
+ `.1.1`). Firmwares differ in what they store when `hostIP` is left as `auto`. Some record the source
address they observe, others the value the client advertises, so set `hostIP` explicitly or add
the route manually.

## Notifications or polling

The `interval` and `notification` read types can produce similar-looking results (periodic data), but they work differently under the hood:

- **`interval`**: The client polls the PLC every `intervalTime`, reading the whole symbol list in one
  sum command. No PLC notification overhead, and the 550-notification limit does not apply.
- **`notification` + `serverOnChange`**: The PLC pushes data only when a value changes. After one initial sample at the first check, it sends nothing while the value is unchanged. Counts against the 550-notification limit.
- **`notification` + `serverCycle`**: The PLC pushes data at every `cycleTime` interval regardless of changes. Similar result to `interval` but PLC-driven: more precise timing, with no request/response overhead per cycle. Counts against the 550-notification limit.

| Aspect | `interval` | `notification` + `serverOnChange` | `notification` + `serverCycle` |
|--------|-----------|-----------------------------------|-------------------------------|
| Who drives | Client polls | PLC pushes on change | PLC pushes on timer |
| Network per cycle | Request + response | Push only | Push only |
| Sends unchanged values | Yes | No, after the initial sample | Yes |
| Timing precision | Subject to network latency | PLC real-time task | PLC real-time task |
| PLC notification limit | No limit | 550 per device | 550 per device |
| Best for | Large symbol lists, simple setup | Event-driven data (most use cases) | Precise periodic sampling |

## Choosing cycleTime and maxDelay

**cycleTime** controls how often the PLC checks the variable:
- `serverCycle` mode: PLC sends a notification every `cycleTime` regardless of value change
- `serverOnChange` mode: PLC checks the value every `cycleTime` and sends a notification only if it changed

**maxDelay** controls how long the PLC can buffer notifications before sending:
- The PLC collects notification events and sends them in a batch when `maxDelay` expires
- This is a network optimization: fewer packets, multiple notifications bundled in one AMS packet

**Practical example**, `cycleTime: 10ms`, `maxDelay: 100ms`, mode `serverOnChange`:
1. PLC checks variable every 10ms
2. If value changed, queues a notification
3. Sends queued notifications at most every 100ms (batched)

**Edge cases:**
- `maxDelay: 0s`: send immediately, no batching
- `cycleTime: 0s`: check as fast as the PLC task cycle allows
- `maxDelay` < `cycleTime`: effectively no batching (fires before next check)

Think of it as:
- **cycleTime** = polling interval (sensor sampling rate)
- **maxDelay** = delivery batch window (network efficiency)

**Important:** If a variable changes faster than `cycleTime`, intermediate values are missed:

```text
cycleTime = 1000ms, mode = serverOnChange

Time:    0ms    200ms   400ms   600ms   800ms   1000ms
Value:   5  →   10  →   3   →   7   →   2   →   8
PLC checks:  ↑                                    ↑
Notifies: 5                                       8  (missed 10,3,7,2)
```

The PLC only samples at `cycleTime` intervals. Between checks it is blind. This is not a continuous event stream.

For fast-changing values, set `cycleTime` close to the PLC task cycle time (typically 1–10ms). The trade-off is more CPU load on the PLC and more network traffic. Even at minimum `cycleTime`, there is no guarantee of capturing every value: if a variable changes twice within one PLC scan cycle, the intermediate value is lost. ADS notifications are polling with push delivery, not event capture.

Which of the four transmission modes applies, and what the `2` variants change, is in
[Transmission modes](configuration.md#transmission-modes).

## Limits and sizing

A PLC past its notification capacity does not refuse the subscription. It stops sending, drops
subscriptions, or in the worst case stops the runtime until it is power-cycled. Every notification
takes memory in the PLC's AMS router, which other clients on the PLC, such as an HMI, share. When
the PLC reports its router memory, the ADS library stops subscribing before the router runs out and
the input warns with `ads::plc_overloaded`. When it cannot read the router memory, the input logs
`ads::plc_capability_missing` and subscribes without that check. The rules below keep a setup away
from that point.

- Keep notifications under 550 per PLC, counting every client and this input's heartbeat.
- For long symbol lists, use `readType: interval`. Polling holds no state on the PLC.
- Subscribe to a struct or array instead of each of its members.
- Prefer `serverCycle` to `serverOnChange` for large sets.
- At a `cycleTime` of 10 ms or less, set `maxDelay` to 10–20 ms.
- On TwinCAT 2.10, use a `cycleTime` of 500 ms or more and a wired link.
- Poll at 100 ms or slower, or 500 ms or slower on a small CPU such as the CX7000.

The ADS library's authors measured these on four PLCs. Each figure is one run on one PLC and
varies with CPU, TwinCAT version and other clients, so treat it as a guide, not a limit:

| Measurement | CX8190 (TC3) | CX7000 (TC3) | CX1020 (TC2.11) | TwinCAT 2.10 CE |
|---|---|---|---|---|
| One poll of 550 symbols, p50 / p99 (`interval`) | 7.3 / 9.3 ms | 15.7 / 29 ms | 3.9 / 5.4 ms | 7.9 / 8.8 ms |
| One poll of 5000 symbols, p50 (Wi-Fi) | 47 ms | 166 ms | 24 ms | 70 ms |
| PLC CPU, polling 10 → 5000 symbols at 100 ms (lab test) | 42 → 44 % | 41 → 50 % | 21 → 21 % | 22 → 22 % |
| Highest clean notification rate | 274,000 samples/s | 25,000–49,000 samples/s | 98,000 samples/s | 97,000 samples/s |
| Notifications held at 10 ms cycle, `maxDelay` 0 | 200 (failed at 400) | failed at 50 | 1000 | 1000 |
| Notifications held at 10 ms cycle, `maxDelay` 10–20 ms | 800 | 400 | not measured | not measured |

Polling up to 5000 symbols did not change the PLC's free router memory. The remaining figures in
this paragraph come from the go-ads lab tests and are not in its published results: free router
memory moved by 1 KB at most, and at 100 ms polling moved the PLC's real-time CPU load by 2
percentage points at most, except on the
CX7000 (9 points). Polling back to back, one read after the other, raised it by up to 13 points
on the CX8190 and 16 on the CX7000. Those steps ran 20 s each; the longest
polling run, 550 symbols back to back for 2 hours, had no read errors.

A poll also returns about 1 MB at most on TwinCAT 2 and 4 MB on TwinCAT 3, so keep the symbols of
one input below that size; 5000 small symbols take about 40 KB. A second input to the same PLC
needs its own source address that the PLC sees, or it displaces the first (see
[Prerequisites](README.md#prerequisites)). Test setup, router memory per notification and the full
results are in
[go-ads PERFORMANCE.md](https://github.com/RuneRoven/go-ads/blob/v2.4.0/docs/PERFORMANCE.md).

## What to expect from notifications

### First batch completeness

When `readType: notification`, TwinCAT sends an initial sample for every subscribed symbol in every one of the four transmission modes, including for a symbol whose value never changes: the first check has no previous value to compare against, so it always reports.

That initial sample arrives at the **first check, one `cycleTime` after registration** (plus `maxDelay` where the PLC batches), not at registration itself. `cycleTime` is the interval at which the PLC compares the value, floored by the task cycle, so the wait scales with what you configure:

| `cycleTime` | First sample arrives after |
|-------------|----------------------------|
| `0s` | one PLC task cycle (~10ms on a 10ms task) |
| `100ms` (default) | ~120ms |
| `1s` | ~1.02s |
| `60s` | ~60.02s |

The plugin waits for these initial samples before returning from `Connect`, so the **first `ReadBatch` returns a complete batch** containing one message per successfully registered symbol, and no separate read or warm-up period is needed to get the current state of all symbols.

The consequence is that a large `cycleTime` delays startup, because `Connect` cannot complete before the slowest symbol's first check. With the defaults that is about 0.2s. The wait is bounded at `cycleTime + maxDelay + 10s` for the slowest configured symbol; if a symbol has still not reported by then, a warning names it and startup continues, and that symbol's data arrives once the PLC does report it.

### The connection heartbeat

With `readType: notification` the plugin subscribes to one extra cyclic notification of its own, on
the PLC's symbol-version group. Those beats are the sign that the runtime is still serving
notifications. The beat arrives every 2 s by default, carries one byte, and counts as one of the
PLC's 550 notifications.

It exists because a runtime restart or a CONFIG toggle can empty the PLC's notification table
without dropping the TCP connection, which would otherwise leave the input connected and silent.

`notificationSilenceTimeout` sets how much silence is tolerated, and is converted into a number of
beats: 10 s against a 2 s cycle means five missed beats mark the subscriptions dead. What happens
then is `heartbeatRecovery`, see
[Silent notification delivery](troubleshooting.md#silent-notification-delivery). A PLC that refuses
the subscription is logged as a warning and still serves data; only the ability to notice a silent
death is lost.

`readType: interval` has no heartbeat, and needs none: a runtime that stops answering fails the
next read.

### Partial registration failures

If a symbol fails to register (unknown name, PLC-side ADS error), the plugin:
- Logs an **error** through the Benthos logger identifying the symbol and reason
- Continues with the remaining symbols, so data still flows for every symbol that did register
- Does **not** trigger a reconnect for partial failures; only a full failure (zero symbols registered) forces a reconnect

This means a misconfigured symbol name is surfaced immediately in logs without blocking data from the other symbols.

### Interval read: empty batches during reconnect

When `readType: interval`, the first one or two batches after a reconnect may be **empty or partial** while symbol handles are re-resolved. This is normal, Benthos retries the next poll and subsequent batches are complete. No action is needed; the gap is typically one poll interval (default 1 second).
