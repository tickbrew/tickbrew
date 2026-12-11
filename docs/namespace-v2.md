# Namespace v2: one name for every object

Status: contract for feature `ctrader-adapter` (S8). Replaces the namespace sections of `docs/gateway-api-v1.md`
(`/accounts/...`, `/market/...`); everything else in Gateway v1 (operations, bodies, messages, errors, rights)
stays. Owner: architect. Implemented by `crates/tickbrew-proto`, `crates/tickbrew-engine`, `crates/tickbrew-gateway`,
`crates/tickbrew` (CLI) and the web client.

Every object in TickBrew (an account, an instrument, a quote stream, an order, a position, later a setting or a
module) has exactly one canonical name. Any client or module can find it, reach it, follow it and be authorized on
it the same way. The model follows Redox schemes and Plan 9 namespaces (VISION): a scheme names who serves the
object, the path names the object, and the kernel arranges the hierarchy.

## Principles

- **NautilusTrader is the authority; TickBrew translates.** Names never expose NautilusTrader ids (`AccountId`,
  `Venue`, `InstrumentId`, `ClientOrderId`, `PositionId`). The engine is the only place that maps names to those ids,
  so a future engine core (even a NautilusTrader fork) changes no name.
- **Names come from whoever delivers the object.** Each path level carries the exact string the adapter reports
  (the broker's own name, the account number the broker shows). TickBrew invents no alias in a canonical name.
- **The kernel owns the hierarchy below an account** (groups such as `orders`, `positions`, `instruments`), so
  names never collide and every level can be listed.
- **One search for everything** (`search:`), filtered by the caller's rights.
- **Every message carries the canonical name of its object** (`path`), so an event can be traced back to it.

## Syntax

- Canonical form: `<scheme>:/<segment>/<segment>/...`, for example
  `adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD/quotes`.
- A segment is the delivered string, case-sensitive, percent-encoded per RFC 3986 (anything outside unreserved
  characters, so a space is `%20` and `/` is `%2F`). Empty segments are invalid. Clients display segments decoded:
  "Fusion Markets".
- HTTP: `<scheme>:/<path>` is `/v1/ns/<scheme>/<path>`. Query parameters follow the path.
- CLI: `tickbrew read|watch|exec` accept the canonical form and the HTTP path form (`adapter/cTrader/...`).

## Schemes

| Scheme | Serves | In this feature |
| --- | --- | --- |
| `adapter:` | what adapters deliver: accounts, their instruments and data, orders, positions | yes |
| `search:` | search across every scheme | yes |
| `users:` | identities (`users:/me` = `GET /v1/whoami`) | `users:/me` only |
| `settings:` | configuration editable from any client (L3) | reserved |
| `modules:` | registered modules (journal, scanners, ...) | reserved |
| `accounts:` | kernel view: union of every account the caller can read, each entry pointing to its `adapter:` name (Plan 9 union) | reserved |

## `adapter:`

```text
adapter:/<adapter>/<broker>/<environment>/<account>/
    balance
    orders                      (v1 /accounts/<id>/orders)
    orders/<order command_id>   (v1 /accounts/<id>/orders/<order command_id>)
    positions                   (v1 /accounts/<id>/positions)
    instruments
    instruments/<kind>/<symbol>
    instruments/<kind>/<symbol>/quotes
    instruments/<kind>/<symbol>/trades      (later, where the venue reports prints)
    instruments/<kind>/<symbol>/depth       (later, book changes)
    instruments/<kind>/<symbol>/bars/...    (later, derived by TickBrew from ticks)
```

- `<adapter>`: the name the adapter declares: `cTrader`, `sim`.
- `<broker>`: as delivered (cTrader: `brokerTitleShort` of the account, for example `Fusion Markets`; sim:
  `TickBrew`).
- `<environment>`: `demo`, `live` or `sim` (cTrader: from `isLive`).
- `<account>`: the account number the broker shows (cTrader: `traderLogin`, unique per broker server; sim: the
  configured id, `SIM-001`). The cTrader `ctidTraderAccountId` stays an internal attribute.
- `<kind>`: the NautilusTrader instrument kind in snake case (`cfd`, `currency_pair`, `futures_contract`, `equity`,
  ...), the same vocabulary for every adapter. The broker's own classification (cTrader asset class and symbol
  category) is an attribute.
- `<symbol>`: the venue's spelling (`EURUSD`, `ESZ6`, `BTC/USD` → `BTC%2FUSD`).
- An instrument lives under the account that trades it: its quotes and metadata come from that account's
  connection, and a broker's market data is licensed to that account.
- A name whose parts are known only after connecting (cTrader broker and account number) appears once the adapter
  reports them; before that it does not exist, never a placeholder.

Operations:

- Any level above an account (`adapter:/`, `adapter:/cTrader`, `adapter:/cTrader/Fusion%20Markets`, ...): read →
  `{"path":"adapter:/cTrader","children":[{"name":"Fusion Markets","path":"adapter:/cTrader/Fusion%20Markets"}]}`,
  listing only children that lead to an account the caller can read.
- Account: read and the owner's `grant`/`revoke` exec as v1 `/accounts/<id>`, plus `"path"`, `"adapter"`,
  `"broker"`, `"environment"`. `balance`: read/watch `{"path":...,"currency":"USD","balance":"1000.00",
  "ts_event":...}` from the engine's account state (absent until reported).
- `orders`, `orders/<order command_id>`, `positions`: bodies, messages, rules and errors exactly as v1, with
  `"account"` replaced by `"path"` (the account's canonical name) in every record.
- `instruments`: read → `{"instruments":[<entry>...]}`. `instruments/<kind>/<symbol>`: read → `<entry>`.
- `<entry>`: `{"path":"adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD","symbol":"EURUSD",
  "kind":"cfd","description":"Euro vs US Dollar","quote_currency":"USD","price_precision":5,"tick_size":"0.00001",
  "size_increment":"1000","lot_size":"100000","attributes":{"asset_class":"Forex","category":"Majors"}}`. Fields an
  adapter does not report are omitted, never invented.
- `.../quotes`: read → last quote `{"path":<instrument path>,"bid":"…","ask":"…","bid_size":"…","ask_size":"…",
  "ts_event":…}` (`404` `not_found` before the first quote); watch → `{"type":"quote", ...}` per quote. Zero spread is
  valid.
- `exec` `submit` on `orders` names the instrument by `"instrument":"<kind>/<symbol>"` (relative to the account)
  instead of v1 `"symbol"`; other fields unchanged.

## Data streams: tick level

- TickBrew works at tick level. An adapter delivers every tick its venue sends (each quote change, each print, each
  book change) with the venue's timestamp; the engine forwards every tick NautilusTrader receives; nothing
  aggregates, samples or drops ticks on the way by default.
- Streams under an instrument: `quotes` (every top-of-book change) now; `trades` (every print, where the venue
  reports them; cTrader spot FX has none) and `depth` (book changes; cTrader `ProtoOADepthEvent`) later.
- Every tick message carries `ts_event` (venue time) and `ts_init` (when TickBrew received it), integer
  nanoseconds, so latency is visible.
- Bars of any kind (time, range, tick, volume) and order-flow views are derived by TickBrew from ticks, never
  requested pre-aggregated from an adapter for live data. They hang under the instrument (`bars/range/10`,
  `bars/time/1m`, ...) when added, and the chart renders them (Vela plugins for range bars and order flow).
- **Throttling is TickBrew's decision and always explicit.** A watch is raw by default: every tick, in order. A
  consumer that wants less asks for it: `watch .../quotes?conflate_ms=100` delivers the last tick of each interval,
  and each message says how many ticks it folded (`"conflated":7`). Conflation applies to `quotes` only; `trades`
  and `depth` are never conflated. A raw watcher that falls behind is closed with code `1013` `lagged` (Gateway v1
  rule) and re-subscribes; no stream ever has silent gaps.
- Rendering rate is the client's concern: a chart may draw at its frame rate, but the data it receives is the
  stream it asked for.

## `search:`

- read `search:?q=eur&kind=instrument&adapter=cTrader&environment=demo&instrument_kind=cfd&limit=20` →
  `{"results":[{"path":...,"kind":"instrument","title":"EURUSD — Euro vs US Dollar","adapter":"cTrader",
  "broker":"Fusion Markets","environment":"demo"}],"truncated":false}`.
- `q`: case-insensitive match on the last segment and the title; ranking exact, then prefix, then substring; ties by
  path. Empty `q` lists everything readable of the filtered kinds.
- `kind`: `account` or `instrument` in this feature (orders and positions later). Filters are optional and exact.
  `limit` 1-200, default 50; out of range `400` `invalid`.
- Results include only objects the caller can read. Every client and module uses this search (the chart's symbol
  picker, the CLI, later scanners and journals); no module keeps its own list.

## Authorization

- The owner of an account holds `read` and `execute` on its canonical name and on everything below it, and alone
  grants or revokes there (v1 rules: grantees cannot re-grant; only `read` can be granted).
- There is no public market data: an instrument's quotes are readable by whoever can read its account.
- Names cannot be enumerated: below the listing levels, a caller without rights gets `403` `forbidden` for an
  unknown account and for another user's account alike; listings and search omit what the caller cannot read.
- Authorization stays central and runs before dispatch.

## Engine mapping (internal)

- The engine announces each account with its name parts, and later account updates when an adapter resolves them
  at connect time (`docs/protocol-v1.md`).
- sim: one NautilusTrader venue per account (`SIM1`, `SIM2`, ...), the same synthetic instruments on each.
- cTrader: one venue per connected account, internal to the engine.

## Migration from Gateway v1

| v1 | v2 |
| --- | --- |
| `/accounts` | `search:?kind=account` (and `accounts:` later) |
| `/accounts/<id>` | `adapter:/<adapter>/<broker>/<environment>/<account>` |
| `/accounts/<id>/orders[/<cmd>]` | `<account name>/orders[/<cmd>]` |
| `/accounts/<id>/positions` | `<account name>/positions` |
| `/market/<symbol>/quotes` | `<account name>/instruments/<kind>/<symbol>/quotes` |

v1 paths are removed, not aliased: only TickBrew's own client and CLI consume them, and both move in this feature.

## Data storage

NautilusTrader stores time series and instrument definitions (`ParquetDataCatalog` in `nautilus-persistence`
0.69.0, laid out as `data/{data_type}/{instrument_id}/{start_ts}-{end_ts}.parquet`, queried by instrument id and
time range, no text search). TickBrew defines no file format; it names, catalogs, searches and displays. Adopting
the crate brings `datafusion` and `arrow` and needs a build-time and memory measurement on the reference machine
first.

## Non-goals in v2

`settings:`, `modules:`, `accounts:` views, searching orders and positions, recording and history, symbol aliases
across brokers, `trades`, `depth` and derived bars (named here so the hierarchy is fixed; built later).
