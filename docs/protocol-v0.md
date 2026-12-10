# Engine protocol v0

Status: draft for the walking skeleton (T1). Owner: architect. Implemented by `crates/tickbrew-proto` and
`crates/tickbrew-engine`.

This is the wire contract between the Gateway and the engine process. Future external modules (journal, stream)
reuse the same envelope rules. NautilusTrader is the only authority for order state: the engine translates
NautilusTrader events and never invents them.

## Transport

- Unix domain socket, path given to the engine with `--socket <path>`. The engine creates it with mode `0600` and
  removes a stale socket file at start. Windows transport is out of scope for v0.
- One client connection at a time (the Gateway). A second connection is refused with an `error` line and closed.
- Newline-delimited JSON (NDJSON), UTF-8. One message per line, at most 64 KiB per line.
- Every message carries `"v": 0` and a `"type"`. A message with another `v` gets an `error` with code
  `unsupported_version` and the connection is closed.

## Value rules

- Prices, quantities and money are **decimal strings** (`"100.25"`, `"1"`), never JSON numbers.
- Timestamps are **integer nanoseconds** since the Unix epoch (JSON integers): `ts_event` and `ts_init` come from
  NautilusTrader; the engine adds no clock of its own to order events.
- `command_id` is a UUID chosen by the caller. It is the idempotency key: a repeated `command_id` never creates a
  second order (see `command_received.duplicate`).
- `side` is `"buy"` or `"sell"`. `order_type` is `"limit"` in v0.
- Accounts are TickBrew account names (`"SIM-001"`, `"SIM-002"`). The engine maps each one to its own sandbox venue
  and NautilusTrader account, because NautilusTrader 0.69 allows one simulated execution client per venue.
- Instruments are TickBrew symbols (`"SYN"`). The engine maps a symbol to one NautilusTrader instrument per venue.

## Engine → Gateway

### `hello`

Sent once, first, after a connection is accepted.

```json
{"v":0,"type":"hello","engine":"tickbrew-engine","version":"0.1.0","nautilus":"0.69.0",
 "accounts":["SIM-001","SIM-002"],
 "instruments":[{"symbol":"SYN","tick_size":"0.25","price_precision":2,"quote_currency":"USD"}]}
```

### `quote`

Synthetic top of book, one per generator step, per symbol (all venues share the same synthetic series).

```json
{"v":0,"type":"quote","symbol":"SYN","bid":"100.00","ask":"100.25","bid_size":"10","ask_size":"10","ts_event":1765000000000000000}
```

### `command_received`

Transport acknowledgement: the engine parsed the command, recorded it in its command log and handed it to
NautilusTrader (or recognised a duplicate). **It is not an order state.**

```json
{"v":0,"type":"command_received","command_id":"0b9c...","client_order_id":"O-20261209-000001","duplicate":false}
```

### `order_event`

One per NautilusTrader order event, in emission order for that order.

```json
{"v":0,"type":"order_event","event":"filled","command_id":"0b9c...","account":"SIM-001",
 "symbol":"SYN","client_order_id":"O-20261209-000001","venue_order_id":"SIM1-1",
 "last_px":"99.75","last_qty":"1","reason":null,"ts_event":1765000000250000000,"ts_init":1765000000250000000}
```

- `event` is one of `submitted`, `accepted`, `filled`, `denied`, `rejected`, `canceled`, `expired`.
- `venue_order_id` is present once the venue assigned one; `last_px` and `last_qty` only on `filled`; `reason` only
  on `denied` and `rejected` and carries NautilusTrader's text unchanged.

### `error`

A protocol-level refusal: the command never reached NautilusTrader. Distinct from `denied` (NautilusTrader risk)
and `rejected` (venue).

```json
{"v":0,"type":"error","command_id":"0b9c...","code":"unknown_account","message":"account SIM-009 is not configured"}
```

Codes: `malformed`, `unsupported_version`, `unknown_type`, `unknown_account`, `unknown_symbol`, `invalid_value`,
`busy` (second connection).

## Gateway → engine

### `submit_order`

```json
{"v":0,"type":"submit_order","command_id":"0b9c...","account":"SIM-001","symbol":"SYN",
 "side":"buy","order_type":"limit","quantity":"1","price":"99.75"}
```

The engine answers with `command_received` (or `error`), then streams `order_event` lines as NautilusTrader emits
them.

### `ping`

`{"v":0,"type":"ping","nonce":7}` → `{"v":0,"type":"pong","nonce":7}`. Liveness for the Gateway's Unknown
detection.

## Engine command line (v0)

```text
tickbrew-engine --socket <path> [--seed <u64>] [--interval-ms <ms>] [--script <file>]
                [--command-log <file>] [--fault exit-after-receive] [--exit-on-stdin-eof]
```

- `--seed`: seed of the synthetic random walk (default 42). Same seed, same series.
- `--interval-ms`: generator step (default 250).
- `--script <file>`: instead of the random walk, replay a scripted series of bid prices (one decimal per line, ask
  = bid + one tick), then hold the last value. Used by tests to cross a limit price at a known step.
- `--command-log <file>`: append one NDJSON line per received command before dispatch (evidence for AC5).
- `--exit-on-stdin-eof`: exit with status 0 when standard input reaches end of file. `tickbrew serve` holds the
  child's stdin, so the engine stops even if the Gateway is killed (portable replacement for a parent-death signal).
- `--fault exit-after-receive`: simulation-only fault. After logging the first `submit_order`, exit with status 70
  without dispatching or answering. Used to prove the Unknown outcome.

## Guarantees and non-goals in v0

- No persistence: restarting the engine loses orders; nothing is reconciled or resent.
- Idempotency holds for the lifetime of one engine process. `command_id` is compared case-insensitively (UUID hex).
- A command gets exactly one of `command_received` or `error`. `command_received` is sent from the node thread only
  after NautilusTrader accepted the order into its cache, so it precedes that order's first `order_event`.
- A duplicate is answered by the connection handler and may arrive before the original's `command_received`.
- Known limitation: a duplicate that arrives while the original is still being handed to NautilusTrader is answered
  `duplicate: true`; if the original then fails, that duplicate answer was premature. No input is known to reach
  that failure path in v0; revisit when the Gateway adds its own command tracking (T2).
- Order events for one order keep NautilusTrader's order; no ordering across orders is promised.
