# Engine protocol v1

Status: contract for feature `gateway-v1` (replaces v0), extended by feature `ctrader-adapter` (account and
instrument announcements for namespace v2, `docs/namespace-v2.md`). Owner: architect. Implemented by
`crates/tickbrew-proto` and `crates/tickbrew-engine`.

This is the wire contract between the Gateway and the engine process. Future external modules (journal, stream)
reuse the same envelope rules. NautilusTrader is the only authority for order and position state: the engine
translates NautilusTrader events and never invents them.

## Transport

- Unix domain socket, path given to the engine with `--socket <path>`. The engine creates it with mode `0600` and
  removes a stale socket file at start. A socket path whose parent directory does not exist, or a non-socket file at
  the path, stops the engine (exit `1`) before the node starts. The socket is bound only after everything that can
  fail at startup (the command log included), so a failed start leaves no socket file. Windows transport is out of
  scope.
- One client connection at a time (the Gateway). A second connection is refused with an `error` line and closed.
- Newline-delimited JSON (NDJSON), UTF-8. One message per line, at most 64 KiB per line.
- Every message carries `"v": 1` and a `"type"`. A message with another `v` gets an `error` with code
  `unsupported_version` and the connection is closed.

## Value rules

- Prices, quantities and money are **decimal strings** (`"100.25"`, `"1"`), never JSON numbers.
- Timestamps are **integer nanoseconds** since the Unix epoch (JSON integers): `ts_event` and `ts_init` come from
  NautilusTrader; the engine adds no clock of its own to order or position events.
- `command_id` is a UUID chosen by the caller and identifies one command (submit, cancel or modify). It is the
  idempotency key, compared case-insensitively. A repeated `command_id` with the same type and target is answered
  `command_received` with `duplicate: true` and has no other effect. A repeated `command_id` with another type or
  target gets `error` `invalid_value`.
- `side` is `"buy"` or `"sell"`.
- `order_type` is `"market"`, `"limit"`, `"stop"` (stop-market) or `"stop_limit"`:

  | `order_type` | `price` | `trigger_price` |
  | --- | --- | --- |
  | `market` | absent | absent |
  | `limit` | required | absent |
  | `stop` | absent | required |
  | `stop_limit` | required | required |

  Prices must be multiples of the instrument's `tick_size`; `quantity` must be a positive multiple of its
  `size_increment`. Trailing zeros are accepted (`"99.750"` is `99.75`); the engine normalizes prices and quantities
  to the instrument's precision before NautilusTrader sees them. Any other combination is `error` `invalid_value`.
  All orders are GTC.
- Accounts on the wire are account ids (`"account"`), never canonical names: the engine announces each account's name
  parts (§ `hello`, § `account_update`) and the Gateway builds the name. Simulated accounts are the configured ids.
  The engine maps each simulated account to its own sandbox venue and NautilusTrader account,
  because NautilusTrader 0.69 allows one simulated execution client per venue: account number `n` (from 1, in
  configuration order) uses venue `SIM<n>` and NautilusTrader account `SIM<n>-001`. The TickBrew id appears only on
  the wire. Every account can open a short position from flat.
- Decimals have at most 9 decimal places and 30 significant digits; longer values are `invalid_value`.
- Instruments are the venue's symbols (`"symbol"`). The engine maps a symbol to one NautilusTrader instrument per
  venue.
- An order is addressed by `order_command_id`: the `command_id` of the `submit_order` that created it.

## Engine configuration

`tickbrew-engine --config <file>` reads accounts and instruments from JSON. It never contains user identities or
tokens. Without `--config` the engine uses the development configuration below.

```json
{"accounts":[{"id":"SIM-001","oms":"netting","currency":"USD","starting_balance":"1000000"},
             {"id":"SIM-002","oms":"netting","currency":"USD","starting_balance":"1000000"}],
 "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                 "start_price":"100.00","top_size":"10"}]}
```

- `oms` is `netting` (one position per instrument) or `hedging` (a new position per opening fill). Default `netting`.
- `price_precision` and `size_precision` are the number of decimals of `tick_size` and `size_increment`.
- `start_price` is where the instrument's synthetic series starts; `top_size` is the bid and ask size it quotes.
- Optional per instrument: `description` (text), `asset_class` and `category` (broker-style classification, announced
  as the attributes of the same names). Files without them load unchanged.
- Validation: at least one account and one instrument; ids and symbols unique and made only of ASCII letters,
  digits, `.`, `_` and `-` (not empty, not `.` or `..`), so they are safe as path segments; positive decimals that
  NautilusTrader can represent; `start_price` a multiple of `tick_size`. An invalid file makes the engine exit with status 2 and a message on
  stderr before it opens the socket.
- Optional `clx_deadline_ms` (positive integer, default `10000`): how long the panic close (`panic_close`) waits for
  the answers of each of its two phases, the cancels and then the closes, before an action without a terminal answer
  is reported `unknown`. Files without it load unchanged.

### cTrader account (optional)

A `ctrader` list adds a cTrader account next to the simulated ones; at most one entry in this slice:

```json
"ctrader":[{"id":"CT-1","credentials":"/home/me/.config/tickbrew/ctrader-demo.toml",
            "ctid_trader_account_id":49906084,"symbols":["EURUSD"]}]
```

- `id` is the account's wire id, with the same rules as simulated ids and unique across both lists. `symbols` are
  the venue's symbol names the engine loads and streams. Optional `url` defaults to
  `wss://demo.ctraderapi.com:5035`; the session refuses every other host except loopback (tests).
- `credentials` is the absolute path of a TOML file with `environment = "demo"`, `client_id`, `client_secret`,
  `access_token` and `refresh_token`. Keep it outside any repository or workspace and give it mode `600`: the
  engine refuses, with exit code `2` and before reading it, a file inside a git working tree (a directory above the configured
  path, or above the file it resolves to through symlinks, holds a `.git` entry), and it refuses a file readable by group or others, or
  whose `environment` is not `demo`. The probe applies the same rules. Only the engine reads the
  file; its contents never appear in logs, errors, events or Gateway responses, and the path is the only part that
  reaches `engine-config.json`.
- Demo only: before authenticating, the engine checks that the token's account list holds the configured account
  and that the venue reports it as demo (`isLive` false; an absent `isLive` counts as live); otherwise it exits
  without authenticating any account. Other accounts in the list, live ones included, are never authenticated.
- At startup the engine connects, resolves the account's OMS and currency, and lets NautilusTrader reconcile its
  balance, orders and positions (scoped to the configured symbols). The account is announced with `account_update`,
  never in `hello`, under `adapter:/cTrader/<brokerTitleShort>/<demo|live>/<traderLogin>` (`docs/namespace-v2.md`).
- Minimal order path (phase 1, demo only): the session's request allow-list carries exactly four trading
  messages, `ProtoOANewOrderReq`, `ProtoOAAmendOrderReq`, `ProtoOACancelOrderReq` and `ProtoOAClosePositionReq`;
  every other trading request (amending a position's stop loss or take profit, and so on) is refused by the session
  before it is sent. A reduce-only market order tied to a position (`close_position`) is sent as
  `ProtoOAClosePositionReq` with that position's id and the order's volume; any other order with a position or
  reduce-only stays `denied`. cTrader gives the closing order the `clientMsgId` of the `ProtoOAClosePositionReq` as its
  client order id (measured on the demo), so the client sends that request with the close order's client order id
  as `clientMsgId` and matches the closing order's execution events by it. A closing order without a client order id
  falls back to the pending close of its position (`closingOrder` true); one with any other client order id (a stop
  loss, take profit or stop-out order) never matches a pending close. `submit_order` sends
  market, limit, stop and stop-limit orders, `modify_order` amends and `cancel_order` cancels; the order events
  follow cTrader's answers only, and a cTrader error is carried verbatim in the event's `reason`
  (`<errorCode>: <description>`). A command the client refuses before anything is sent (not connected, an order type, time in
  force or stop-limit cTrader cannot honor exactly, a contingent order, a given position to close or reduce) comes
  back `denied` with the reason; a refusal reported by cTrader comes back `rejected`. A request whose answer is lost is reported as unknown and never resent; the order
  keeps its last state reported by cTrader until reconciliation settles it.
- After a lost venue link, the engine reads orders, deals and a fresh position snapshot and delivers recovered
  changes through the ordinary event lines, without resending trading requests. Unproven outcomes remain unknown.
  A comparison also detects report fills older than a synthetic startup opening; a persistent difference leaves
  the account incomplete. The rules and limits are in [reconnect reconciliation](reconnect-reconciliation.md).
- A connection or authentication failure at startup makes the engine exit nonzero with a message naming the
  account; there is no fallback.

### Cache database (optional)

Without `cache_database` the engine keeps NautilusTrader's cache in memory only: orders held by the engine (Local
custody) are lost when it stops. With it, NautilusTrader's cache is backed by a database: the engine saves state when
it stops and loads it when it starts, so held orders survive a restart.

```json
"cache_database":{"type":"redis","host":"127.0.0.1","port":6379}
```

- `type` is `redis`: NautilusTrader's Redis cache adapter (`nautilus-infrastructure`), used with a Valkey or Redis
  server. It is the only type in this slice; an embedded backend for a single-user installation and service
  databases for larger ones come with the installer.
- `host` is a loopback address (`127.0.0.1`, `::1` or `localhost`) and `port` a TCP port; default `127.0.0.1` and
  `6379`. This slice has no username, password or TLS, so any other host is refused at load (exit code `2`).
- Keys are namespaced by the trader id only (not by the engine's instance id), so a restarted engine finds them;
  the database is never flushed at start. Two engines must not share one database.
- If the database cannot be reached at startup the engine exits nonzero with a message naming the host and port;
  there is no fallback to memory.

#### Restored orders

- Every order the engine creates (submit, close, conversion market order) carries NautilusTrader order tags that
  NautilusTrader saves with the order (`OrderInitialized.tags`): always `tickbrew.command=<command_id>` and
  `tickbrew.account=<account id>` (the wire account id: an order held by the `OrderEmulator` has no NautilusTrader
  account id yet); `tickbrew.closes=<position_id>` for a close; `tickbrew.stop_in_market=market` when the order's
  policy is `market`; and on netting plan legs, `tickbrew.intent=submit|close|keep_long|keep_short` and
  `tickbrew.legs=<number of legs of the plan>`. Tags never reach a venue. Unknown tags and malformed or absent
  `tickbrew.legs` values are ignored so orders saved by older engines restore and answer unchanged. They are the only
  TickBrew data kept with an order; nothing else is persisted.
- At startup, after NautilusTrader loads its state, the engine rebuilds its order table for every restored order that
  carries `tickbrew.command`, is not closed and has left `initialized` (it has an `order_event` status): account from
  `tickbrew.account`; symbol from the order; order type is the submitted type (the order's first
  `OrderInitialized`, also after the `OrderEmulator` released it as another type); custody `local` when the order
  was held by the `OrderEmulator`; `stop_in_market` and `closes_position` from the tags. From then on its events are
  reported as `order_event` with that `command_id`, like any other order; events loaded from the database are not
  reported again. Its `command_id` stays reserved (a new command reusing it is a duplicate or a conflict, as for a
  live order); a cancel or modify may address it by that `command_id`; a restored close keeps its position's close
  reservation; `panic_close` treats it like any other working order.
- Logged once at startup with its `client_order_id`, and not reported: a restored order that is not closed and has
  no `tickbrew.command` tag (created before this slice), whose `tickbrew.account` is not a configured account, or
  that is still `initialized` (except a netting primary that was being sent, below). `panic_close` still cancels the
  ones on configured accounts.
- Netting legs also carry `tickbrew.intent=submit|close|keep_long|keep_short` and `tickbrew.legs=<number of legs>`.
  The engine restores every open child of the command, its close reservations and its submit/virtual-close/keep
  identity. Repeats send `command_received` with `duplicate: true` and an empty `client_order_id`; cancel and modify
  of an intent are `invalid_state`. A held order that has not triggered remains a plain, cancelable and modifiable
  order.
- Plans are not restored or resumed. Open restored legs count as unresolved unknown outcomes: market intents
  are refused and triggered held orders are denied with `intent_unknown: <command_id>`. Virtual close, keep
  and CLX remain allowed. Terminal leg outcomes clear the unknown; CLX adopts restored close legs.
- Order records and initial position membership are rebuilt before subscribing to quotes, with the execution
  algorithm running. A restored primary that was released and never submitted has no recoverable plan and is denied
  with `stopped: restart`, before any quote; it is never held, triggered or sent again, and its snapshot says
  `released`. That denial is reported normally. A `raw` account with an open restored `TICKBREW-NETTING` order exits with status 2.
- A netting primary that was submitted (as the last close or as an entry) is restored as an intent leg: its
  submitted order type, its quantity as sent, its prices as last modified, `closes_position` for a close, custody
  `venue` and the command identity. Before sending it the engine writes all of this, with the `tickbrew.intent`,
  `tickbrew.legs` and `tickbrew.closes` tags, into the order's `OrderInitialized`, the only event the cache database
  keeps of its history before the submission.
- Every restored child gets its own `order_snapshot`, with `closes_position` for closes on snapshots and subsequent
  events. Without a replayed plan, the Gateway groups distinct child ids into one leg per child under the command.
- Restored orders are announced to the Gateway with `order_snapshot` (§ `order_snapshot`).

## Engine → Gateway

### `hello`

Sent once, first, after a connection is accepted.

```json
{"v":1,"type":"hello","engine":"tickbrew-engine","version":"0.2.0","nautilus":"0.69.0",
 "run_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a",
 "accounts":[{"account":"SIM-001","adapter":"sim","broker":"TickBrew","environment":"sim","number":"SIM-001",
              "oms":"netting","currency":"USD"}],
 "instruments":[{"symbol":"SYN","kind":"cfd","tick_size":"0.25","price_precision":2,"size_increment":"1",
                 "size_precision":0,"quote_currency":"USD","accounts":["SIM-001"]}]}
```

- `run_id` is a UUID generated once when the engine process starts: identical on every connection to the same
  engine process and different in every new process. It is required; a Gateway treats a `hello` without a valid
  UUID `run_id` as a mismatch and refuses the engine.
- Each account carries its name parts: `adapter` (`sim`, `cTrader`), `broker` as delivered (`TickBrew` for
  simulated accounts), `environment` (`sim`, `demo` or `live`) and `number`, the account number the broker shows
  (the configured id for simulated accounts). `account` is the wire id used by every other message.
- Each instrument carries `kind`, the NautilusTrader instrument kind in snake case (simulated instruments are
  `cfd`), and `accounts`, the wire ids of the accounts that trade it. Optional: `lot_size`, `description` and
  `attributes` (an object of strings, for example `asset_class` and `category`), present only when the adapter or
  configuration reports them.
- Accounts whose name parts are known only after connecting (cTrader) are not in `hello`; they arrive in
  `account_update`.
- Optional identity fields (omitted by older engines; a line without them still decodes):
  - `outlives`: `true` when the engine was started with `--outlive-parent`; absent otherwise.
  - `started_at`: wall-clock time when the engine process started, in integer nanoseconds of the Unix epoch (not
    the monotonic `host_clock_ns`). Always sent by current engines.
  - `config_digest`: lowercase hexadecimal BLAKE3 digest over the canonical engine identity (the parsed
    configuration with defaults materialized, `--seed`, `--interval-ms`, `--fault`, `--outlive-parent`, and
    the paths of `--settings-file`, the winning `--script` for each symbol, `--command-log`, and
    `ctrader.credentials` with their parent directory resolved and their file name kept as given; excluding
    `--socket`, the `--config` path, `--exit-on-stdin-eof`, and the contents of external files). Always sent
    by current engines; never logged.

### `replay_done`

Sent once per connection, after the last replayed line (startup `stopped: restart` denials included) and before
any live line.

```json
{"v":1,"type":"replay_done"}
```

- The replay order after `hello` is fixed: every retained `account_update`, every `account_balance`, every
  `account_link`, every retained `position_event`, every retained `virtual_position`, every `account_settings`
  (`command_id: null`), every open `order_snapshot`, every working `external_order`, every retained startup
  `stopped: restart` denial pair (`order_snapshot` then `order_event`), and then `replay_done`.
- `replay_done` is a barrier: after sending `hello`, the engine passes a mark through the node's command queue
  and output forwarder before taking the replay, sending `replay_done`, and registering the connection for live
  events. The barrier orders the commands that the node has processed and the lines it has already emitted: every
  retained update emitted before the mark is in the replay, and live lines emitted after the mark arrive only
  after `replay_done`. Outcomes that NautilusTrader still has in its queues, or that a venue has not answered
  yet, for a command processed before the barrier can still arrive after `replay_done` as live lines (an
  `order_snapshot` or `order_event` of an order that was not in the replay, a `position_event`, or a
  `virtual_position`). A client must therefore not read absence from the replay as proof that a command never
  arrived. Lines sent by the new client while the engine waits on the barrier are buffered and handled after
  `replay_done`. Passing the barrier never waits for an in-progress conversion, netting plan or panic close. If
  the node stops before the barrier completes, the connection closes without `replay_done`.

### `account_update`

An account announced after `hello`, or an announced account whose name parts or instruments changed:

```json
{"v":1,"type":"account_update","account":{"account":"CT-1","adapter":"cTrader","broker":"Fusion Markets",
 "environment":"demo","number":"10161651","oms":"hedging","currency":"USD"},"instruments":[...]}
```

- `instruments` has the same shape as in `hello` and replaces what was known for that account.
- The engine keeps the last `account_update` of each account and sends them again right after `hello` on every new
  connection. Simulated accounts never produce one.

### `account_balance`

NautilusTrader's account state, translated: the account's total balance in its base currency.

```json
{"v":1,"type":"account_balance","account":"SIM-001","currency":"USD","balance":"1000000.00",
 "ts_event":1765000000000000000}
```

- Sent when NautilusTrader reports it and on every change; nothing before the first report. The engine sends the
  last one of each account right after `hello` on every new connection.

### `account_link`

The venue link of an account that has one, so that a reader knows how old its picture can be. Simulated accounts
have no link and never appear.

```json
{"v":1,"type":"account_link","account":"CT-1","state":"current","connected":true,"ts_event":1765000000000000000}
```

- `state`: `current` (the engine knows what the venue knows), `catching_up` (something may be missing; with the link up,
  a catch-up is running or being retried) or `incomplete` (a difference is known and logged, and retrying cannot fix
  it). `connected`: whether the venue link is up. `ts_event`: when the engine saw the change.
- Sent when the engine first knows both values and when either one changes, never repeated without a change; a link
  that goes down is announced at once. The engine sends the last one of each account after `hello` and the account's
  `account_update` on every new connection.
- Information only: it does not change which commands are refused.

### `quote`

Top of book. Simulated quotes come one per generator step, per symbol, and all simulated accounts share the series
of a symbol: they carry no `account`. A quote from an account's own connection (cTrader) carries that account's wire
id in `account` and applies to that account only. The engine forwards every tick NautilusTrader delivers, in
order, without sampling. `ts_event` is the venue's time and `ts_init` when TickBrew received the tick (NautilusTrader's
`ts_init`; the simulated series uses one time for both), integer nanoseconds. `bid_size` and `ask_size` are sent only
when the source provides sizes: cTrader spots carry none, so its quotes omit them. A Gateway accepts a quote
without `ts_init` (older engine) and omits it.

```json
{"v":1,"type":"quote","symbol":"SYN","bid":"100.00","ask":"100.25","bid_size":"10","ask_size":"10","ts_event":1765000000000000000,"ts_init":1765000000000000000}
{"v":1,"type":"quote","symbol":"EURUSD","account":"CT-1","bid":"1.08000","ask":"1.08010","ts_event":1765000000000000000,"ts_init":1765000000000000900}
```

### `command_received`

Transport acknowledgement for any command: the engine parsed it, recorded it in its command log and handed it to
NautilusTrader (or recognised a duplicate). **It is not an order state.**

```json
{"v":1,"type":"command_received","command_id":"0b9c...","client_order_id":"O-20261209-000001","duplicate":false}
```

`client_order_id` is the order the command applies to. For `panic_close` it is the empty string: the command has no
order of its own (its actions are listed in `clx_plan`).

### `order_event`

One per NautilusTrader order event, in emission order for that order.

```json
{"v":1,"type":"order_event","event":"partially_filled","status":"partially_filled",
 "command_id":"0b9c...","cause_command_id":null,"account":"SIM-001","symbol":"SYN",
 "client_order_id":"O-20261209-000001","venue_order_id":"SIM1-0-1",
 "last_px":"99.75","last_qty":"4","trade_id":"SIM1-0-1-001","position_id":"SYN.SIM1-TICKBREW-001",
 "filled_qty":"4","leaves_qty":"6","avg_px":"99.75",
 "quantity":null,"price":null,"trigger_price":null,
 "reason":null,"custody":"venue","ts_event":1765000000250000000,"ts_init":1765000000250000000}
```

- `event` is the NautilusTrader event: `submitted`, `accepted`, `denied`, `rejected`, `triggered`,
  `pending_update`, `pending_cancel`, `updated`, `modify_rejected`, `cancel_rejected`, `canceled`, `expired`,
  `emulated`, `released`, or a
  fill. A fill is sent as `partially_filled` when quantity remains open and as `filled` when none does.
- `status` is NautilusTrader's order status after the event (`submitted`, `accepted`, `denied`, `rejected`,
  `triggered`, `pending_update`, `pending_cancel`, `partially_filled`, `filled`, `canceled`, `expired`, `emulated`,
  `released`). It is the authoritative order state; the Gateway copies it and computes no transitions.
- `emulated` and `released` (events and statuses) occur only for local custody: the `OrderEmulator` took the order,
  and later released it to the venue with the same `client_order_id`: a `stop` or `limit` as a market order, a
  `stop_limit` as a limit order (`docs/gateway-api-v1.md` § Local custody).
- `custody` is on every event: `"local"` while the emulator holds the order (from `emulated` until `released`),
  `"venue"` otherwise.
- `command_id` is always the order's `submit_order` command, or the `market_command_id` of a conversion for the
  market order it created.
- NautilusTrader's risk-engine denials of a cancel or modify (`CancelDenied`, `ModifyDenied`) are sent as
  `cancel_rejected` and `modify_rejected` with NautilusTrader's reason; the wire has no separate `*_denied` events.
- The NautilusTrader 0.69 sandbox answers a cancel with `canceled` and a modify with `updated` directly, without
  `pending_cancel` or `pending_update`; an `updated` order keeps its working status (for example `accepted`). Live
  venues may send the pending events, and the Gateway handles both.
- `cause_command_id` is the cancel or modify command an event answers: `pending_cancel`, `cancel_rejected` and a
  `canceled` that follows a cancel carry the order's in-flight cancel; `pending_update`, `updated` and
  `modify_rejected` carry the in-flight modify. Otherwise `null`.
- `last_px`, `last_qty`, `trade_id` and `position_id` only on fills. `filled_qty`, `leaves_qty` and `avg_px` on every
  event once known. `quantity`, `price` and `trigger_price` only on `updated` (the new values). `reason` on `denied`,
  `rejected`, `modify_rejected` and `cancel_rejected`, with NautilusTrader's text unchanged.
- Averages are not prices on the tick grid: `avg_px` here and `avg_px_open`/`avg_px_close` in `position_event` carry
  NautilusTrader's value rounded to at most 9 decimal places, trailing zeros removed (fills of 10 at `100.25` and 2
  at `100.50` give `"100.291666667"`).

`closes_position` optionally names the real position this closing order closes. It is present on every event of a closing
order, including a released primary submitted as the last close, and omitted otherwise. It has the same value as the
order snapshot. The fill's `position_id` remains unchanged and serves a separate purpose.

#### Stop orders

The engine keeps NautilusTrader 0.69's sandbox defaults (`L1_MBP` book, no fill model, `reject_stop_orders: true`,
`liquidity_consumption: false`). What follows is NautilusTrader's behavior, which the engine translates unchanged:

- A stop triggers on the top of book, inclusively: a buy when `ask >= trigger_price`, a sell when
  `bid <= trigger_price`.
- `triggered` appears **only for `stop_limit`**: on trigger NautilusTrader emits `triggered`, then fills or rests as a
  limit at `price`. A `stop` (stop-market) never emits `triggered`: it goes from `accepted` straight to its fills.
- A `stop` or `stop_limit` whose trigger is already in the market at submission is answered with `command_received`
  and then an `order_event` `rejected` with NautilusTrader's `reason`, for example
  `"STOP_MARKET BUY order stop px of 100.25 was in the market: bid=100.00, ask=100.25, but rejected because of
  configuration"`. It is not an `error`: neither the Gateway nor the engine checks a trigger against the market,
  because only NautilusTrader knows the book at that instant.
- A modify that moves a trigger into the market is answered `modify_rejected`; the order keeps working unchanged.
- What happens next depends on the command's `stop_in_market` (§ Stop moved or placed into the market).
- On the L1 book a market or stop-market quantity larger than the top size fills the top size, then the remainder at
  one tick of slippage (two fills, ending `filled`). A marketable limit larger than the top size fills the top size
  and stays `partially_filled`; the next quote offers its full size again.

#### Stop moved or placed into the market

`submit_order` and `modify_order` carry `stop_in_market`: `"reject"` or `"market"`, resolved by the Gateway from the
user's settings. With `"reject"` the engine forwards NautilusTrader's answer and does nothing else (the behavior
above). With `"market"`, a stop or stop-limit that NautilusTrader refuses **because its trigger is in the market**
becomes a market order:

- **Detection.** Only NautilusTrader's own answer: a `rejected` of a `stop`/`stop_limit` submit, or a
  `modify_rejected`, whose reason is NautilusTrader 0.69's text for a trigger in the market. The engine forwards that
  event unchanged first. Any other rejection is not converted. The sandbox book lives in the engine's process, so
  this detection is exact; a pre-check against the last quote belongs to remote connectors.
- **Market order.** A NautilusTrader market order on the same account, symbol and side. Its `order_command_id` is the
  stopped order's `order_command_id` followed by `.m` (`"0b9c....m"`); its `order_event`s carry that `command_id`.
  At most one conversion per order.
- **Route** (`route` below):
  - `direct`: a converted submit. No stop exists; the market order is for the submit's `quantity`.
  - `together`: a converted modify that is a pure exit: the account is `netting`, the stop's side is opposite to the
    open position, the stop's `leaves_qty` is at most the position's quantity, and the venue enforces reduce-only
    (the 0.69 sandbox does: `use_reduce_only`). The engine submits a **reduce-only** market order for `leaves_qty`,
    then cancels the stop, without waiting between them. If the stop fills first, the venue caps the reduce-only
    order at what is left of the position, so the position never flips.
  - `cancel_first`: any other converted modify (an entry stop, a stop larger than the position, a `hedging` account,
    or a venue without reduce-only). The engine cancels the stop and waits for its terminal event. On `canceled` it
    submits a market order (not reduce-only) for the `leaves_qty` of that event. On any other terminal event (for
    example the stop filled), or on `cancel_rejected`, it submits nothing and reports `aborted`.
- The engine's own cancel produces the stop's `pending_cancel`/`canceled`/`cancel_rejected` events with
  `cause_command_id` `null`. Nothing is resent; a market order that is denied or rejected stays so.
- No conversion starts while a client `cancel_order` of the stop is in flight: the modify stays `modify_rejected`
  and no `conversion` line is sent. From `started` until the stop is terminal, or until the engine's own cancel of it
  is answered `cancel_rejected` while the stop stays open (then the stop is working again and a `cancel_first`
  conversion is `aborted`), a `cancel_order` or `modify_order` of the stop is answered `error` `invalid_state`. This
  check is made when the command is handled, not only when it is received, so a `modify_order` already queued when
  the conversion starts is also refused and never reaches NautilusTrader.

### `order_snapshot`

After `hello` (and the retained `account_update`, `account_balance`, `account_link`, `position_event`, `virtual_position` and `account_settings`
messages), on every
connection, one `order_snapshot` per order the engine reports that is not closed and has an `order_event` status
(not `initialized`): its state when the connection is established. Events reported after the snapshot follow
`replay_done` on the wire; none is lost or sent twice between them. An engine with no such order sends none.

Orders denied during engine startup with reason `stopped: restart` are an exception:
the engine retains their snapshot from before the denial and the subsequent `denied` event. Every connection
receives both, in that order, after any replayed `external_order` lines and before `replay_done`. Open sibling
legs of the same command keep their own snapshots. Other terminal orders and historical events are not retained
for replay.

```json
{"v":1,"type":"order_snapshot","command_id":"0b9c...","account":"SIM-001","symbol":"SYN",
 "client_order_id":"O-20261209-000001","venue_order_id":"SIM1-0-1","side":"buy","order_type":"stop",
 "quantity":"10","price":null,"trigger_price":"101.25","status":"accepted","filled_qty":"0",
 "avg_px":null,"custody":"venue","stop_in_market":"reject","reduce_only":false,"closes_position":null,
 "ts_event":1765000001000000000,"ts_init":1765000001000100000}
```

- `status` uses the `order_event` status values. `ts_event` and `ts_init` are those of the order's last event (§ Value
  rules: the engine adds no clock of its own).
- `order_type` is the submitted type (as in the rebuilt order table). `quantity`, `price` and `trigger_price` are
  the values of the last submit or modify, before any release by the `OrderEmulator`; `price` or `trigger_price` is
  `null` when the submitted type has none.
- `filled_qty` is `"0"` before the first fill; `avg_px` is `null` before the first fill. The snapshot carries no list
  of earlier fills.
- `venue_order_id` is `null` before the venue acknowledged the order. `closes_position` is the position a close
  targets, else `null`. `stop_in_market` is `reject` or `market` for a `stop` or `stop_limit` submitted
  with `venue` custody that is not a close or a netting algorithm order, else `null`.
  An order submitted with local custody keeps `stop_in_market: null` after release. `reduce_only` is `true` for a
  close and for a `together` conversion's market order.
- `reason` is optional and absent when there is none; for a `denied` or `rejected` order it carries the `reason` of
  NautilusTrader's `denied` or `rejected` event verbatim.
- Terminal statuses (`filled`, `canceled`, `denied`, `rejected`, `expired`) are not replayed on connection, except
  the startup `stopped: restart` denials above, but are allowed and emitted in answer to `query_command` (§
  `query_command`).

### `account_settings`

The position virtualization settings of one account (`docs/virtualization-settings.md`). After `hello`, on every
connection, one line per configured account with `command_id` `null`. The replay order after `hello` is fixed: every
retained `account_update`, every `account_balance`, every `account_link`, every retained `position_event`, every
retained `virtual_position`, every `account_settings`, every `order_snapshot`, every working `external_order`, every
retained startup `stopped: restart` denial pair, and then `replay_done`. Then, after each successful
`set_account_settings`, one line for its account with that command's `command_id`: it is the answer to the command.

```json
{"v":1,"type":"account_settings","account":"SIM-001","command_id":null,"persisted":true,
 "settings":{"position_mode":"raw","netting_entries":"add_to_first","reduction_order":"fifo","reversal":"off",
 "warnings_popup":"on","warnings_confirm":"on","virtual_stops":"emulated","authority":"full"}}
```

- `settings` always holds every key with its current value, defaults included, so a key added later reaches an older
  reader as an extra key.
- `persisted` is `false` when the engine runs without `--settings-file`: the settings are lost at restart.

### `conversion`

One per conversion step, after the event that caused it:

```json
{"v":1,"type":"conversion","stage":"started","account":"SIM-001","order_command_id":"0b9c...",
 "cause_command_id":"5a2d...","market_command_id":"0b9c....m","route":"together","quantity":"4",
 "reduce_only":true,"reason":null}
```

- `stage` `started`: the conversion begins. For `direct` and `together` the market order is submitted with it, so
  this line comes before the market order's first `order_event`. For `cancel_first`, `quantity` and `reduce_only` are
  `null` and only the cancel is sent.
- `stage` `market_submitted`: `cancel_first` only; the stop was canceled and the market order for `quantity` is
  submitted. Comes before its first `order_event`.
- `stage` `aborted`: no market order was sent. `reason` says why (`stop_filled`, `cancel_rejected` with
  NautilusTrader's text, the stop's terminal status, or `panic_close`: a panic close began on the account, so the
  conversion submits nothing, whatever its route). It is sent when the panic close starts for every conversion of
  the account in progress (queued or waiting for its stop's cancel), also on an offline account, and the
  conversion never submits a market order afterwards, even if its step was already queued.
- `cause_command_id` is the converted command: the `submit_order` (equal to `order_command_id`) or the
  `modify_order`.

### `position_event`

One per NautilusTrader position event (opened, changed, closed), in emission order for that position.
An authority commit also replays the last real events of positions opened during settings persistence with
corrected `virtual_id` annotations. The resulting `virtual_position` projections come first, followed by the
replayed `position_event` lines, then the `account_settings` reply. This order lets Gateway positions watchers
apply the new membership before the real-position annotations.

```json
{"v":1,"type":"position_event","event":"changed","account":"SIM-001","symbol":"SYN",
 "position_id":"SYN.SIM1-TICKBREW-001","owner":"tickbrew","side":"long","quantity":"4","avg_px_open":"99.75","avg_px_close":null,
 "realized_pnl":"0.00","currency":"USD","ts_opened":1765000000250000000,"ts_closed":null,
 "ts_event":1765000000250000000,"ts_init":1765000000250000000}
```

- `side` is `long`, `short` or `flat` (closed).
- `owner` says who opened the position (`docs/account-authority.md`): `tickbrew` (its strategy is TickBrew's, or the
  venue's order label is `tickbrew`), `external` (the venue reports it with another label or none, or the engine saw
  it open and did not send its order), or `unknown` (it was open when the engine finished its startup reconciliation
  and nothing proves either answer). On a venue that reports labels, an answer made before the position's
  label arrives is provisional: `unknown` or `external` may become `tickbrew` or `external` once the label is read.
  A position first seen during startup without a label stays `unknown` until evidence arrives, including after
  startup finishes; one first seen after startup without a label stays provisionally `external`.
  A label-backed answer never changes back. On venues without labels the first answer stays fixed for that
  position cycle. Replays carry the current answer.
- On a `netting` account one `position_id` covers every cycle of the instrument: a close then a reopen gives
  `closed` then `opened` with the same id, and a flip (long 4, sell 6) gives `closed` (flat) then `opened` (short 2)
  with no `changed` between them. On a `hedging` account every opening fill gets its own `position_id`, and an
  opposite order without a `position_id` opens a new position instead of reducing one. `ts_opened` tells cycles of
  one id apart.
- `venue_avg_px_open`, when present, is the venue's own average entry price at the last position event,
  as a decimal string with up to nine fractional digits, without rounding to the tick grid. It is omitted when
  unreported (including the simulator and natively netted cTrader accounts) and on `closed`. Retained replay
  preserves it. A venue-only price change emits no extra event. `avg_px_open` remains NautilusTrader's weighted
  average; virtual averages and PnL calculations keep using NautilusTrader's values.
- `realized_pnl` is NautilusTrader's realized PnL of the position in `currency`, with commissions as NautilusTrader
  applies them.
- For every account (simulated and cTrader alike), the engine keeps the last `position_event` of each position
  cycle, closed ones included, indexed by (`account`, `position_id`, `ts_opened`) in first-seen order, and sends
  them again on every new connection, right after the retained `account_update`, `account_balance` and
  `account_link` lines. At startup, after loading the cache database and running reconciliation, the engine also
  retains an `opened` `position_event` (with its resolved `owner`, `virtual_id` and `ts_opened`) for every open
  position in NautilusTrader's cache that produced no startup event — for example, a position restored from
  `cache_database` that matched the venue — once per position, for replay only.

### `virtual_position`

A derived cycle of joined real positions on a `netting` account, emitted after the member's
`position_event`. A member's event carries `virtual_id`; that field is omitted for other positions,
including every position on a `raw` account.

Fields: `account`, `symbol`, `virtual_id` (`virtual-<symbol>`, opaque to clients), `state`
(`open`, `mixed`, `closed`), `side` (`long`, `short`, `flat`), `quantity`, `avg_px_open`,
`realized_pnl`, `unrealized_pnl`, `currency`, `position_ids`, `unknown`, `ts_opened`,
`ts_closed` and `ts_event`. Quantities, prices and PnL are decimal strings. Absent averages,
unrealized PnL and closing times are explicit `null`. `unknown` is currently always `false`.

Membership is fixed at opening, activation of netting, or startup, except that an authority change settles
positions opened during settings persistence when the change commits. A late label proving TickBrew ownership
also admits a previously unresolved position. TickBrew positions join;
positions of another `owner` join only with `authority = full` at that moment. A cycle ends when
its last open member closes. Its opening time never changes, its ids include closed members,
and realized PnL sums their last position events. The closed cycle keeps its last open average.

Open averages are weighted by remaining volume. PnL sums NautilusTrader's member values at the
latest bid for longs and ask for shorts, scoped to the account and instrument; it is `null`
before a quote or when calculation fails. Position changes emit immediately. PnL changes emit at
most once per 500 ms, including the final pending value when the window expires without a new
quote. `ts_event` is the triggering position or quote timestamp; settings use the node clock.

Only `mixed` includes `sides`: `long` and `short`, each with `quantity`, `avg_px_open`,
`unrealized_pnl` and open `position_ids`. Mixed averages are `null`; the top-level quantity
and side are the absolute net quantity and its direction (`"0"`, `flat` when balanced).
Closed cycles have quantity `"0"`, side `flat` and unrealized PnL `null`.

The latest record of every cycle is retained for all accounts by
(`account`, `virtual_id`, `ts_opened`). Replay order after `hello` is `account_update`,
`account_balance`, `account_link`, `position_event`, `virtual_position`, `account_settings`,
`order_snapshot`, `external_order`, startup `stopped: restart` denials, `replay_done`.
A switch with more than 200 open members in one instrument is refused with `unsupported_setting`.
Startup classifies all restored open positions before readiness, without applying this bound.
Applying `netting` emits virtual records before its settings reply. Returning to `raw` emits
no virtual line and discards retained virtual records that are not closed.

### `netting_plan` and `netting_status`

A market `submit_order` on a `netting` account is planned on the node thread against its joined real positions.
Flat or same-side entries add to the oldest member with `add_to_first`, or open a member with `one_per_entry`.
Opposite intents close members by id, reduce-only, in FIFO or LIFO order. Excess is reported as `cut` with reversal
off. With reversal on it is an entry sent only after every close filled and the virtual position is flat.
Pending orders retain their existing behavior in this unit.

An intent emits `command_received` with an empty `client_order_id`, then `netting_plan`, then order events. A repeat
acknowledges the intent with that same empty id and sends no leg again. Cancel and modify of an intent are refused
with `invalid_state`. Raw accounts retain their existing submit behavior and order ids.

```json
{"v":1,"type":"netting_plan","command_id":"3c7a...","account":"SIM-001","symbol":"SYN","virtual_id":"virtual-SYN","origin":"submit","side":"sell","quantity":"3","legs":[{"client_order_id":"O-...-1","kind":"close","side":"sell","position_id":"P-1","quantity":"2","after_closes":false},{"client_order_id":"O-...-2","kind":"entry","side":"sell","position_id":null,"quantity":"1","after_closes":true}],"cut":null,"last":true,"ts_event":1765000001000000000}
{"v":1,"type":"netting_status","command_id":"3c7a...","account":"SIM-001","legs":[{"client_order_id":"O-...-2","status":"not_sent"}],"stopped":"close O-...-1 rejected","ts_event":1765000001500000000}
```

Plans split into frames bounded by `MAX_LINE_BYTES`, with `last: true` only on the final frame. Each leg has its own
order id; all order events carry the intent's command id. `cut` is the unsent decimal excess or null.
`netting_status` reports `unknown` after a leg's submission deadline, or `not_sent` for an unsent stopped leg;
when a deadline also stops an unsent leg, both appear in one status line. `stopped` is omitted if every leg was
already sent. Submission deadlines and the PnL throttle use monotonic time; wire timestamps keep the node clock.
`stopped` is `expired` when the engine found that it had been stopped for longer than the order deadline and left
the entry unsent (§ `expires_at` and the clock).
The virtual position's `unknown` aggregates unresolved intents bound to its cycle. An entry that becomes unknown
from flat remains unresolved until its own outcome arrives; it never marks or resolves through an unrelated cycle.
When an outcome clears `unknown`, `ts_event` is the causing order event's timestamp.
Planning, deadline status and stop timestamps use the node clock.
An unresolved unknown marks an open virtual position's `unknown` field and blocks market intents. A late outcome
clears that flag and never resumes a stopped entry. Nothing is resent. Only one intent may progress per account
and instrument; changing to raw while intents progress is refused, naming the counts of open algorithm orders and intents.
Terminal outcomes are processed before a subsequent submit, settings change or panic close checks intents.
A plan needing a position with a close already in flight is refused with `invalid_state`, naming the position,
before `command_received`. A reserved cancel or modify still answers repeats with `duplicate: true` if its target
command becomes an intent while that action is in flight.
A new member beyond the 200-member cycle bound is refused; adding to an existing member remains allowed.
`mixed_position` refuses a market intent before any order exists, names both side quantities and asks the user to
keep a side or close the position. The Gateway records the plan and its
status in the intent's order record (`docs/gateway-api-v1.md`).

### Pending orders on netting accounts

Every new `limit` and `stop` on a netting account is held by NautilusTrader's `OrderEmulator`, even when the
request specifies `custody: venue`. Its snapshot reports `custody: local` and `stop_in_market: null`.
`stop_limit` is refused before an order exists with `unsupported_order` and
`stop_limit is not supported with position_mode = netting`.

At the trigger, a limit or stop becomes a market order. The driver plans it against the current virtual position
using the same planner as market intents, then emits `netting_plan` with `origin: trigger` before submitting any
leg. The initial submit already received its acknowledgment; triggering does not send another `command_received`.
Orders triggered while the instrument has an active intent wait in trigger order. The next plan uses the position
left by the preceding intent. An unresolved unknown denies queued or newly triggered orders with reason
`intent_unknown:` followed by the unresolved intent's command id. A mixed position denies with `mixed_position:`.
The member bound and close-in-flight guard also apply at the trigger.

For an entry the released primary is submitted, tied to the oldest member when `netting_entries = add_to_first`.
For a reduction, reduce-only market close legs are spawned and tied to their members. With no excess, the primary
is the last close; it is submitted only while its member's open quantity is at least the primary quantity, otherwise
it is denied with `position_changed:`. When reversal is off, the primary's excess becomes a `cut` leg and is denied
with `cut:`. When reversal is on, the primary waits as the entry until all closes fill and the virtual position is flat.
A failed or unknown close stops it with `stopped:` and the primary is denied. A primary whose cached quantity
differs from its planned quantity is also denied with `stopped:`; no leg is resent.
NautilusTrader's quantity changes produce ordinary `updated` events with no client modify cause.

Cancel and modify work while the emulator holds an order. Once it is queued or planned they return `invalid_state`.
Panic close denies released primaries and stops waiting reversals before canceling orders still in the emulator.
Raw accounts retain their existing custody and execution behavior.

### `clx_plan`

The actions of a `panic_close`, sent right after its `command_received` and before any of their events.

```json
{"v":1,"type":"clx_plan","command_id":"c1c1...","actions":[
  {"account":"CT-1","target":"order","target_id":"O-20261219-000002","symbol":"EURUSD",
   "child_command_id":"c1c1....1","order_command_id":"0b9c..."},
  {"account":"CT-1","target":"position","target_id":"55709243","symbol":"EURUSD","child_command_id":"c1c1....2"}]}
```

- `target` is `order` (`target_id` is its `client_order_id`) or `position` (`target_id` is its `position_id`).
  `order_command_id` is the `command_id` of the `submit_order` that created an order TickBrew submitted; it is absent
  for an order from elsewhere.
- `child_command_id` is the `command_id` the engine gave the action, so the order and position events that follow can
  be correlated: the events of a canceled order carry it as `cause_command_id`, and the closing order's events (and
  the fill that closes the position) carry it as `command_id`, as for `close_position`. Correlate by this field:
  - When a client's `cancel_order` of the order, or a single `close_position` of the position, is already in flight,
    the action carries that command's `command_id` and no second cancel or close is sent.
  - An order the engine's own `stop_in_market` conversion is canceling keeps that cancel (no second one is sent):
    its events carry the conversion's cause, not `child_command_id`. An order that did not come from TickBrew has no
    command: its events carry no `cause_command_id`, so correlate those by `target_id`.
  - An action may be announced again in a later `clx_plan` of the same `command_id` with another
    `child_command_id`, before anything was sent under the old one: a cancel or close of a client was found in
    flight after the first plan, or the client's close ended before the closes began. The last announcement of an
    action (same `account`, `target` and `target_id`) replaces the earlier ones.
  - A close in flight of a client that ends without closing the position (rejected, canceled, or filled with the
    position still open) keeps its own action and result (`rejected`, with the reason); the engine then closes the
    position under a new action with a new `child_command_id`, announced in a further `clx_plan` before its close is
    sent. That close is a new decision on the confirmed state, not a resend. It is not sent once the account's close
    phase has passed its deadline: the close that ended keeps its result. When a close of the position is open at
    the moment the engine reserves its own (a client's `close_position` just accepted, or the follow-up of another
    panic close), the action adopts it: it is announced again with that close's `command_id` and nothing is sent.
- The plan lists the working orders and the positions open when the command was handled. A working order is every
  order of the account's venue that has not ended, including one not acknowledged yet (it is canceled when the venue
  acknowledges it, or reported `unknown` at the deadline with a reason saying that no cancel was sent). The positions
  are read again after the cancels end (a stop may have filled meanwhile, and a netting position may have closed and
  opened again): a position that opened since is announced in a further `clx_plan` of the same `command_id`, and the
  actions of all of them make up the panic close.
- No line exceeds the 64 KiB line limit (§ Transport): a plan with many actions is sent as several `clx_plan` lines of
  the same `command_id`, never truncated or dropped.

### `clx_summary`

The end of a `panic_close`: one result per action of the plans (`left_unknown_owner` first across all accounts
and chunks, then the remaining results in account and plan order), sent when every action is terminal or the deadline (`clx_deadline_ms`) passed for its phase, whichever comes first. Accounts with nothing to cancel or close
get an empty plan and an immediate summary.

A summary with many results is sent as several `clx_summary` lines of the same `command_id` (each within the 64 KiB
frame limit), in order; `last` is `true` on the final line only (an absent `last` reads as `true`). The panic close
has ended when the line with `last: true` arrived.

```json
{"v":1,"type":"clx_summary","command_id":"c1c1...","last":true,"results":[
  {"action":{"account":"CT-1","target":"order","target_id":"O-20261219-000002","symbol":"EURUSD",
             "child_command_id":"c1c1....1","order_command_id":"0b9c..."},"outcome":"canceled"},
  {"action":{"account":"CT-1","target":"position","target_id":"55709243","symbol":"EURUSD",
             "child_command_id":"c1c1....2"},"outcome":"unknown","reason":"no terminal answer by the deadline; nothing is resent"}]}
```

`outcome` is `canceled`, `closed`, `rejected` (`reason` is the venue's or NautilusTrader's text, verbatim: the
`cancel_rejected` (a `cancel_denied` too), `rejected` or `denied` reason), `filled` (an order that filled instead of canceling), `unknown` (no
terminal answer by the deadline: it stays unknown and nothing is resent) or `not_closed` (the account's execution
client was not connected, so nothing was sent). A position that was already closed when the closes began is `closed`
with a `reason` saying so.

With `authority = own`, `left_external` and `left_unknown_owner` report positions and working orders left untouched.
Their `child_command_id` is the empty string: no child command was reserved, adopted or sent. It is a report entry,
not an execution correlation id. All other actions keep their existing child-id semantics. Left entries are terminal
immediately: they never wait, time out or turn into `unknown`. `left_unknown_owner` prevents a successful CLX result.

The final `clx_summary` also carries `incomplete_accounts: [{"account","reason"}]` when any selected
cTrader account is not `current` at completion. It is omitted when empty and absent on earlier chunks.
Reasons are fixed texts: `catching up after a lost link` or `reconciliation incomplete`. Closing everything
known does not prove success while an account could not be checked. Simulated accounts are always current.

### `external_order`

The complete current cached state of an order without TickBrew `OrderMeta`, after NautilusTrader applied its
event. It is emitted once per change, including venue closing orders, position stops and take profits as reported.
Every external working order reconciled or restored at startup is announced. The latest state of each still-working
order is replayed on every new connection after `order_snapshot`, on simulated and venue accounts. Terminal orders
are removed from replay.

```json
{"v":1,"type":"external_order","account":"CT-1","symbol":"EURUSD","order_id":"external-801",
 "venue_order_id":"801","owner":"external","side":"buy","order_type":"limit","quantity":"1000",
 "filled_qty":"0","price":"1.09500","trigger_price":null,"state":"working","reduce_only":false,
 "cancel":{"command_id":"7f1e...","state":"pending","reason":null},"ts_event":1700000100000000000}
```

`order_id` is NautilusTrader's client order id, exactly the `clx_plan.target_id` for that order.
`owner` uses the CLX order classification. `state` is `working`, `canceled`, `filled`, `expired` or `rejected`.
Prices that do not apply and an absent venue id are null. The usual types are `market`, `limit`, `stop` and
`stop_limit`; other NautilusTrader types use their own name in lowercase, so clients must accept unfamiliar text.
`reduce_only` is exactly what the cached order reports. `cancel` is null until this feature sends a cancel, then
contains the last cancel's `command_id`, `state` (`pending` or `rejected`) and nullable `reason`.
A venue refusal carries its reason verbatim. Without a terminal answer, pending remains visible; the Gateway
reports unknown at its deadline. Nothing is resent.

### `command_status`

Ends the engine's answer to `query_command` (§ `query_command`).

```json
{"v":1,"type":"command_status","command_id":"0b9c...","account":"SIM-001","state":"done"}
{"v":1,"type":"command_status","command_id":"0b9c...","account":"SIM-001","state":"refused","code":"unknown_symbol","message":"symbol BAD is not configured"}
```

- `state` is `in_progress`, `done`, `refused` or `not_received`.
- `code` and `message` appear only when `state` is `refused` (the `error` code and message of the command's refusal);
  they are absent for all other states.
- Preceded, in order, by any `netting_plan` lines of the command, any `conversion` lines of a stop, one
  `order_snapshot` per order of the command (closed orders and `<command_id>.m` included), and a `netting_status`
  when a leg is unknown or was not sent or the plan stopped. The entire answer is emitted as a single uninterrupted
  sequence so no live line of the same command or concurrent connection reply arrives between its parts.
- After a restart with `cache_database`, when the engine has no remembered `netting_plan` for the command and
  NautilusTrader's cache holds fewer legs than `tickbrew.legs` records, no `netting_plan` is invented; the answer
  emits the known legs' snapshots followed by a `netting_status` with the legs it knows and
  `stopped: "engine restarted before every leg was sent"`. `state` is `in_progress` while any known leg is open, then
  `done` — never `done` without that `netting_status` line. An unsent held primary (carrying no `tickbrew.legs`) does
  not count as a sent leg unless it was denied with `cut: reversal is off` as part of a finished plan. Orders saved
  without `tickbrew.legs` answer as before.
- A restored open order still in `initialized` with the command's tags and without restored metadata counts as
  `in_progress` (without emitting a snapshot) rather than `not_received`.
- A refusal of a command that is not a `submit_order`, `close_position` or `keep_side` never replaces a remembered
  refusal of one that is.

### `error`

A protocol-level refusal: the command never reached NautilusTrader. Distinct from `denied` (NautilusTrader risk),
`rejected` (venue), `cancel_rejected` and `modify_rejected`.

```json
{"v":1,"type":"error","command_id":"0b9c...","code":"unknown_account","message":"account SIM-009 is not configured"}
```

With the link up while an account is `catching_up`, `close_position`, `keep_side` and every
`submit_order` on a `netting` account are refused with `invalid_state`: `the account is catching up after a lost link`.
Their command reservations are released. `incomplete` permits these actions as today. Raw orders and modifies,
raw local triggers, stop conversions and cancels keep their ordinary behavior.

Codes: `mixed_position` (a market intent on joined positions on both sides), `malformed`, `unsupported_version`, `unknown_type`, `unknown_account`, `unknown_symbol`, `unknown_order`,
`unknown_position`, `not_owned` (`close_position` or `cancel_external_order` with `authority = own`),
`invalid_value` (also an empty, blank or repeated `panic_close` account list), `invalid_state` (cancel or modify of an order that is closed, modify of a market order, or a second
cancel or modify while one of the same kind is in flight, or a cancel or modify of a stop being converted to a
market order), `busy` (second connection), `unsupported_setting` (`set_account_settings`: a valid value the
account's connector or this version cannot honor; the message names the key and the reason), `settings_not_saved`
(`set_account_settings`: the settings file could not be written; nothing changed), `expired` (the command was not
started because its `expires_at` had passed, § `expires_at` and the clock).

### `pong`

`{"v":1,"type":"pong","nonce":7}`

## Gateway → engine

### `expires_at` and the clock

`submit_order`, `modify_order`, `close_position`, `keep_side`, `panic_close` and `set_account_settings` take
`expires_at`: integer nanoseconds of a clock of the host that nobody adjusts and that goes on while the machine is
suspended (`CLOCK_BOOTTIME` on Linux, `CLOCK_MONOTONIC` on macOS). The socket is local, so both sides read the same
one. It is not the Unix time of `ts_event`. The field is optional: a command without it never expires, and a value
that is not an unsigned integer (`null` included) is `error` `malformed`. `cancel_order` and `cancel_external_order`
have none, since a late cancel opens no risk; one that carries it ignores it like any unknown field.

The node checks it immediately before it starts the command, after any wait in its queue;
`set_account_settings` is checked just before the settings file is saved, which is its first effect. A command is
expired when the clock is past `expires_at` (at exactly `expires_at` it still starts). An expired command gets
`error` `expired` and nothing of it is started: its `command_id` is released as for any other refusal, and
`query_command` answers `refused` with that code for the commands it covers (§ `query_command`). A repeated
`command_id` of a command that already started is answered as a duplicate, expired or not
(`set_account_settings` has no duplicate answer: its ids are not tracked).

A netting plan or a panic close that started goes on. But when the engine finds that it was itself stopped for
longer than the order deadline (3 s) while a netting intent was active, the legs of a plan that open exposure and
were not sent are not sent: the plan stops with `not_sent` and `stopped: "expired"` (§ `netting_plan` and
`netting_status`). Legs that reduce go on, a panic close goes on, and a stop being converted still places its market
order. A long rest with no active intent is not such a stop.

### `submit_order`

```json
{"v":1,"type":"submit_order","command_id":"0b9c...","account":"SIM-001","symbol":"SYN",
 "side":"buy","order_type":"stop_limit","quantity":"10","price":"101.00","trigger_price":"100.75",
 "stop_in_market":"reject","expires_at":81234567890123}
```

`stop_in_market` is required and only acts on `stop` and `stop_limit` orders in venue custody. A missing or
non-string value is `error` `malformed`; another string is `error` `invalid_value`, as for `side` and `order_type`.

Optional `custody` is `"venue"` (absent means venue) or `"local"`; another value is `error` `invalid_value`, and a
local `market` order is `error` `invalid_value`. For `"local"` the engine sets the order's emulation trigger to the
bid/ask quotes and hands the submit to NautilusTrader's `OrderEmulator` instead of the risk engine (in 0.69 only the
Strategy layer routes emulated orders there, so the engine does it itself); `stop_in_market` is not applied. A
`cancel_order` or `modify_order` of an order the emulator holds goes to the emulator too. Once released, the order
follows the normal path to the venue.

### `cancel_order`

```json
{"v":1,"type":"cancel_order","command_id":"7f1e...","account":"SIM-001","order_command_id":"0b9c..."}
```

### `cancel_external_order`

```json
{"v":1,"type":"cancel_external_order","command_id":"7f1e...","account":"CT-1","order_id":"external-801"}
```

Cancels exactly one cached order without `OrderMeta`, through the same NautilusTrader dispatch as `cancel_order`.
The command id is a UUID; the order id is nonblank text. It shares the process command-id registry:
a repeat for the same account and order is acknowledged as a duplicate without another dispatch; a conflicting id
is `invalid_value`. It is allowed during CLX, and CLX and this command share cancel tracking to prevent double sends.

| Refusal code | Condition, checked before dispatch |
| --- | --- |
| `unknown_account` | Account is not configured |
| `unknown_order` | No cached order of that account, or it has `OrderMeta`; the latter message says to use `cancel_order` |
| `invalid_state` | Order ended, or a cancel is in flight, including a panic close's cancel |
| `not_owned` | Authority is `own` and order owner is external or unknown |
| `invalid_value` | Command id conflicts with another command |

An accepted command answers `command_received`, then `external_order` with `cancel.state = pending`, then
the cached result as another `external_order`: a canceled order or a working order whose cancel was rejected.
Fills and other changes are also reported. A lost answer leaves pending and never causes a resend.

### `modify_order`

```json
{"v":1,"type":"modify_order","command_id":"5a2d...","account":"SIM-001","order_command_id":"0b9c...",
 "quantity":"5","price":"99.50","trigger_price":null,"stop_in_market":"market","expires_at":81234567890123}
```

`stop_in_market` is required, as in `submit_order`.

At least one of `quantity`, `price`, `trigger_price` is present, each valid for the order's type.

### `close_position`

```json
{"v":1,"type":"close_position","command_id":"3c7a...","account":"CT-1","position_id":"55709243","expires_at":81234567890123}
```

Closes the whole open quantity of one position. With the account's `authority = full` the position may have any
`owner`; with `own` only `tickbrew`. The setting is read when the engine handles the command. `position_id` is the record's `position_id`
from `position_event`. The engine answers `error` `unknown_position` when the account has no such position,
`invalid_state` when it is closed or a close of it is already in flight, and `not_owned` when `authority` is `own` and
the position's `owner` is not `tickbrew`.
Otherwise it answers `command_received`, builds a market order (opposite side, the position's open quantity,
reduce-only, GTC) and submits it through the risk engine tied to that position (`SubmitOrder.position_id`). Its
`order_event` lines carry this `command_id`, as for `submit_order`. On a cTrader account the order is sent as
`ProtoOAClosePositionReq` (§ cTrader account).

On a `netting` account, `position_id` may be a `virtual_id`. The engine plans one reduce-only leg for
its whole open quantity per open member, including mixed and balanced positions. No open member is
`invalid_state`; on a `raw` account a virtual id remains `unknown_position`. Closing a member's real id is
`invalid_state`: `position <id> belongs to <virtual_id>; close or reduce the virtual position`.
Positions kept apart (`authority = own`) use the ordinary close rules above.

### `keep_side`

```json
{"v":1,"type":"keep_side","command_id":"9b1e...","account":"CT-1","virtual_id":"virtual-EURUSD","side":"long","expires_at":81234567890123}
```

`side` is `long` or `short`. Only mixed virtual positions accept this command (`invalid_state` otherwise).
It plans a full reduce-only close of each open member of the other side. Virtual close and keep share the
market intent planner, intent table, submission path and deadline reporting. Both refuse a command while
another intent on that account and instrument is in progress (`invalid_state`, `an intent on <symbol> is in
progress`), and both remain allowed with an unresolved unknown outcome. Under the registry lock they leave
out members with a close already in flight, including an unknown close; no member left is `invalid_state`.
Nothing is resent automatically.

Their `netting_plan.origin` is `close` or `keep`. For a plan with legs on both sides, top-level `side` is null
and `quantity` is the gross sum of the planned legs. Otherwise `side` is the legs' order side. Both acknowledge
with an empty `client_order_id` before the plan. A repeated `command_id` with the same (account, virtual id)
for close, or (account, virtual id, side) for keep, is a duplicate and sends no plan or leg. A different key or
command kind is `invalid_value`. CLX adopts their in-flight legs by real position id.

### `panic_close`

```json
{"v":1,"type":"panic_close","command_id":"c1c1...","accounts":["CT-1","SIM-001"],"expires_at":81234567890123}
```

The panic close (CLX, `VISION.md` § Product principles). The Gateway names the accounts the caller may trade;
`accounts` has at least one account, none blank, none repeated (`invalid_value`), and every account must be
configured (`unknown_account` refuses the whole command, nothing is sent). A repeated `command_id` for the same
accounts is acknowledged as a duplicate and does nothing else; for other accounts it is `invalid_value`.

While CLX is active on an account, every new `submit_order` for that account, market or pending, in raw or netting mode,
is refused before an order exists with `invalid_state`: `a panic close is in progress on <account>`.
The refused command id is released. Submits are accepted again when every CLX action is terminal or unknown by the deadline.
Other accounts are unaffected. Closes and cancels stay allowed. Held netting orders that trigger during CLX are denied
with `stopped: panic close` before planning.

With the link up and the account `catching_up`, known cancels go out immediately. The cancel phase waits
for recovery within its deadline, replans working orders when recovery ends, and begins closes with fresh
positions. At the cancel deadline it begins closes with the known picture. The close phase likewise waits
for recovery within its own deadline, then replans under the captured authority. New positions and newly
learned volumes are new actions with new child ids; actions without an answer are never resent.
After recovery, the close phase plans again after polling its last close result and before ending.
A completed close that leaves volume open (an add or a partial fill) permits a new action with a new
child id, within the phase deadline. Only one close per position may be in flight; an unanswered close
is never repeated. A position still open when the phase ends is never reported as `closed`.
The two phase deadlines are unchanged. See `docs/reconnect-reconciliation.md` for the recovery contract.

Each account uses its own `authority` at acceptance; changing it while CLX runs is refused. `full` keeps the
existing behavior below, regardless of ownership. With `own`, only TickBrew-owned positions and working orders
are acted on; others, including those discovered during the run, get `left_external` or `left_unknown_owner`.
Position ownership uses the same classification as `position_event.owner`. An order belongs to TickBrew if its
strategy id is TickBrew's or its venue label, looked up by `VenueOrderId`, is `tickbrew`. Another label or no label
is external. Without a venue answer, an order present at startup is unknown; one seen afterwards is external.
CLX ends when its actionable orders and positions are settled, irrespective of left entries.
Under `own`, every tick also lists newly discovered orders and positions. Once the current phase deadline has
passed, it sends no new cancel or close; an unsent action's unknown reason says that nothing was sent.
Cancels precede closes on each replanning tick. An order still unacknowledged in the close phase says no cancel
was sent at its deadline. The close phase starts with its own full deadline, even when the cancel phase timed out.

A left external order that could reopen or reduce a TickBrew position is outside this operation's scope: CLX
neither cancels that order nor coordinates future fills from it.

For each account, independently of the others, the engine:

1. cancels every working order within its authority in NautilusTrader's cache (TickBrew's, or under `full` from elsewhere,
   or held by the `OrderEmulator`), through the path of `cancel_order`;
2. waits until each cancel is terminal (canceled, `cancel_rejected`, or the order filled) or the deadline passes (an
   order the venue has not acknowledged yet is canceled once it is, and every `stop_in_market` conversion of the
   account in progress when the command starts is aborted at once and submits no market order, now or later: its
   `conversion` line says `aborted` with the reason `panic_close`);
3. reads the account's open positions again and closes each within its authority (under `full` the `not_owned` refusal of
   `close_position` does not apply: this is an explicit user action), through the path of `close_position`
   (reduce-only market order tied to the position; on a cTrader account `ProtoOAClosePositionReq`).

The answer is `command_received` (`client_order_id` empty), then `clx_plan`, then the `order_event` and
`position_event` lines of the actions, then `clx_summary`. A position whose single close is already in flight is not
closed twice, and a cancel in flight (a client's, or an earlier panic close's) is not sent twice. When NautilusTrader's execution engine reports the account's client as not connected, its actions are
reported `not_closed` and nothing is sent. Nothing is ever resent: an action without a terminal answer by the
deadline is `unknown` and stays so.

Every command is answered with exactly one `command_received` or `error` (`set_account_settings`: exactly one
`account_settings` or `error`). Then NautilusTrader's events follow as `order_event` and `position_event` lines.

### `set_account_settings`

```json
{"v":1,"type":"set_account_settings","command_id":"5e7a...","account":"SIM-001","settings":{"warnings_confirm":"off"},"expires_at":81234567890123}
```

Changes some of an account's settings (`docs/virtualization-settings.md`). The Gateway sends it only for the
account's owner. `command_id` is a UUID as for every command; `settings` is a non-empty object of string values;
keys absent from it keep their current value. A malformed `command_id`, an empty or non-object `settings` or a
non-string value is refused at decoding (`malformed` or `invalid_value`, as for the other commands' field rules). The
engine then validates the whole command before changing anything, in this order, answering with the first failure:
an unknown account is `unknown_account`; an unknown key or a value outside the key's values is `invalid_value`, with
a message naming the first such key in sorted key order; a valid value no account supports (`virtual_stops = venue`)
is `unsupported_setting`. The node then checks its configured OMS (simulator) or resolved OMS (cTrader):
`position_mode = netting` on native netting is `unsupported_setting`, with
`position_mode: the account is netting natively`, and so is `authority = own`, with
`authority: the venue merges every order into one position`. A change of `authority` is `invalid_state` while a panic
close is in progress on the account, and, when `position_mode` is `netting` before and after the change, while a
position whose `owner` is not `tickbrew` is open; the whole command is refused and nothing is saved. Finally, switching from `netting` to `raw` while the account has
open `TICKBREW-NETTING` algorithm orders (including emulated orders) is `invalid_state`; the reason names the count.
Like every command it is written to the `--command-log` before validation, and `--fault exit-after-receive` fires on
it as on any first command.

The node checks the candidate after commands already queued. On allowance the server saves the file
(§ Storage of that document); a save failure answers once with `settings_not_saved`, changes nothing and discards
the node's candidate. On success the node applies the committed settings and queues `account_settings` with the
`command_id` through its ordered output, after all preceding node lines. The reply is never written directly to
the socket. The connection waits for the node's application acknowledgement before reading another line, so a
`submit_order` in the same burst runs with the new settings. Replay retains the settings with `command_id: null`.
If the node channel closes, the connection ends without inventing an answer. A set is idempotent by value: the
engine does not track its command ids. Working orders and open positions are not touched.

Persisted `netting` or `authority = own` on native netting (including a cTrader account resolved at connect), or persisted `raw` with
restored open `TICKBREW-NETTING` orders, stops startup with exit status `2` and an account diagnostic before the
socket is bound.

### `query_command`

```json
{"v":1,"type":"query_command","command_id":"0b9c...","account":"SIM-001"}
```

Asks what the engine knows of a `submit_order`, `close_position` or `keep_side` command (including a stop
conversion's market order `<command_id>.m`). Read-only: it creates no reservation, places no order, emits no line for
any other account, and does not trigger `--fault exit-after-receive`. It is written to `--command-log` like other
commands.

- `command_id` must be a UUID or `<UUID>.m` and `account` must be non-empty (`invalid_value` otherwise; missing or
  wrongly typed fields are `malformed`).
- The query travels through the node's command channel and its answer through the node's output queue, so it is
  ordered with live events and sees every command read before it; the server alone never answers `not_received`.
- Answer order:
  1. any `netting_plan` lines of the command (active or finished);
  2. any `conversion` lines of a stop;
  3. one `order_snapshot` per order of the command from NautilusTrader's cache (closed orders and `<command_id>.m`
     included; after a restart with `cache_database`, closed orders carrying `tickbrew.command` answer from the cache
     even though startup replay and reservations skip them);
  4. a `netting_status` line when a leg is still `unknown` or was `not_sent`, or the plan stopped;
  5. `command_status` (§ `command_status`).
- `state` is `in_progress` while any leg, stop conversion (queued, waiting for the stop's cancel, or market step
  queued) or order of the command has not ended, or the command is reserved and has not started; `done` when all
  have ended; `refused` (with `code` and `message`) when the command was refused before starting; `not_received`
  when nothing is known of it on `account`.
- `<command_id>.m` may be queried by itself: before that market order exists and while its stop's conversion is in
  progress, it answers `in_progress`; once created it answers with its own `order_snapshot` and `in_progress` or
  `done`.
- A command belonging to another account answers `command_status` `not_received` and reveals nothing of the other
  account.
- A command on `account` that is not a `submit_order`, `close_position` or `keep_side` (such as `cancel_order`,
  `modify_order`, `cancel_external_order`, `panic_close` or `set_account_settings`) answers `error` `invalid_state`.

### `ping`

`{"v":1,"type":"ping","nonce":7}` → `pong`. Liveness for the Gateway's Unknown detection.

## Engine command line

```text
tickbrew-engine --socket <path> [--config <file>] [--seed <u64>] [--interval-ms <ms>]
                [--script <symbol>=<file>]... [--command-log <file>] [--fault exit-after-receive]
                [--exit-on-stdin-eof [--outlive-parent]] [--settings-file <file>]
```

- `--config <file>`: accounts and instruments (see above).
- `--settings-file <file>`: where the accounts' position virtualization settings are kept across restarts
  (`docs/virtualization-settings.md` § Storage). Without it they are kept in memory only.
- `--seed`: seed of the synthetic random walks (default 42). Instrument number `i` (from 0, in configuration order)
  uses seed `seed + i`. Same seed and configuration, same series.
- `--interval-ms`: generator step (default 250).
- `--script <symbol>=<file>` (repeatable): instead of the random walk for that symbol, replay a scripted series, then
  hold the last value. One line per step: `<bid>` or `<bid> <size>`; ask = bid + one tick; `<size>` sets bid and
  ask size (default `top_size`) and must be a positive multiple of the
  instrument's `size_increment`. Used by tests to cross a price at a known step and to force partial fills. An unknown
  symbol is a usage error.
- `--command-log <file>`: append one NDJSON line per received command before dispatch.
- `--exit-on-stdin-eof`: exit with status 0 when standard input reaches end of file. The input is attended from the
  first moment, including while startup reads its files (even if blocked on a FIFO) or starts the node. While
  `setup` reads and validates its files (including when standard input had already ended), EOF waits at most 1 s for
  `setup`: if `setup` finishes with an error, the engine keeps that exit status (`2` or `1`) and diagnostic; if
  `setup` succeeds, it exits with status `0` without starting the node, broker connection or socket, keeping the
  settings file locked until the process exits; if `setup` is still blocked after 1 s, it exits with status `0`
  without waiting further. While the node is starting up (before it is ready), EOF ends the engine at once with
  status `0` and opens no socket. Once the node is ready (including while opening `--command-log`, even if blocked),
  it stops the node in order (state saved, cache database closed, at most 10 s), removes the socket if it was bound
  and is still the one this engine bound, and keeps the settings file locked until the process exits.
- `--outlive-parent`: valid only together with `--exit-on-stdin-eof` (otherwise exit status `2`). Standard input
  EOF ends the engine only until the socket is bound; once bound, EOF is written once to stderr and changes nothing.
- Signals (`SIGTERM`, `SIGINT`): orderly stop at any moment, with or without `--outlive-parent`, attended from
  the first moment. While `setup` reads and validates its files (even if blocked, e.g. on a FIFO), the engine waits
  at most 1 s for `setup`: if `setup` finishes with an error, it keeps that exit status (`2` or `1`) and diagnostic;
  if `setup` succeeds, it exits with status `0` without starting the node, broker connection or socket, keeping the
  settings-file lock until the process exits; if `setup` is still blocked after 1 s, it exits with status `0`
  without waiting further, keeping any settings-file lock already held until the process exits. While the node is
  still starting up (before it is ready), it exits at once with status `0`, leaving no socket behind and keeping the
  settings-file lock until the process exits. Once the node is ready (including while opening `--command-log`, even
  if blocked, before binding the socket), it stops the node in order (10 s limit; no order, cancel or close is sent;
  the cache database is closed) without waiting on a blocked command-log open, removes the socket file only if it
  was bound and its device and inode still match the one this engine bound, and holds the settings-file lock until
  the process terminates. Additional `SIGTERM`/`SIGINT` signals during that 1 s setup grace wait or during shutdown
  change nothing.
- Startup log: when the engine starts to listen on its socket, it writes one line to stderr containing its process
  id and `run_id` (never `config_digest` or configuration values).
- `--fault exit-after-receive`: simulation-only fault. After logging the first command, exit with status 70 without
  dispatching or answering. Used to prove the Unknown outcome.

Exit status: `0` it was asked to stop; `2` only a person can correct it (arguments, configuration file, a settings file
that cannot be opened, read or parsed, or that the configuration refuses), so starting it again is useless; any other
status can be tried again, among them `1` when another process holds the settings file (an engine still stopping, for
example).

## Guarantees and non-goals

- Without `cache_database`, restarting the engine loses orders and positions. With it, orders held by the engine and
  orders TickBrew created survive a restart (§ Restored orders) and are announced with `order_snapshot`; nothing is
  resent. Closed orders carrying `tickbrew.command` are not replayed and do not reserve their `command_id`, but
  still answer `query_command` from NautilusTrader's cache after a restart.
- For the life of one engine process, whether a client is connected or not, the engine remembers per lower-case
  `command_id`: the `error` of a command that never started, the `netting_plan` lines, the last state of each leg and
  `stopped` from `netting_status` lines, and the `conversion` lines of a stop (one entry per command; repeats do not
  grow history). A refusal is remembered even though its reservation is deleted, so the same `command_id` may be
  reused and a later acceptance replaces the refusal; a repeat answered as a duplicate or refused because the id
  belongs to another command never overwrites what is known of the first one.
- Every `query_command` answer travels through the node and its output queue and is delivered whole, with no live
  line of the same command interleaved between its parts.
- Idempotency holds for the lifetime of one engine process; with `cache_database`, the `command_id` of a restored
  order that is not closed stays reserved across restarts (§ Restored orders); other ids do not.
- A command gets exactly one of `command_received` or `error` (`set_account_settings`: `account_settings` or
  `error`). `command_received` for a submit is sent only after
  NautilusTrader accepted the order into its cache, so it precedes that order's first `order_event`.
- A duplicate is answered by the connection handler and may arrive before the original's `command_received`.
- At most one cancel and one modify are in flight per order; that is what makes `cause_command_id` unambiguous.
- Events for one order keep NautilusTrader's order; events for one position keep NautilusTrader's order; no ordering
  across orders or positions is promised.
