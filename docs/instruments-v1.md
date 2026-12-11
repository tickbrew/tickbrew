# Instruments v1: identity, catalog and search

Status: contract for feature `ctrader-adapter` (S8). Owner: architect. Implemented by `crates/tickbrew-proto`,
`crates/tickbrew-engine`, `crates/tickbrew-gateway` and the web client.

Every connector (the simulator, cTrader, later others) brings instruments. This contract says how TickBrew names
them, how any module or client finds them, and who stores their data. It follows the Gateway's namespace design
(VISION: "Plan 9 namespaces and Redox schemes are references for addressing resources"): an instrument is a path,
and everything about it hangs under that path.

## Division of work

| Concern | Owner |
| --- | --- |
| Instrument definitions (precision, increments, currency) and their operational use | NautilusTrader (cache, `InstrumentAny`) |
| Stored time series (quotes, trades, bars) and stored instrument definitions | NautilusTrader `ParquetDataCatalog` (`nautilus-persistence`), when recording is added; TickBrew defines no file format of its own |
| Names, paths, the searchable catalog, authorization and display | TickBrew |

NautilusTrader 0.69 ships `ParquetDataCatalog` in Rust (`nautilus-persistence` 0.69.0,
`backend/parquet/catalog/mod.rs:238`), organized as `data/{data_type}/{instrument_id}/{start_ts}-{end_ts}.parquet`,
queried by instrument id and time range (`query.rs:963`). It has no text search, so TickBrew owns search. Adopting
the crate brings `datafusion` and `arrow`; it needs a build-time and memory measurement on the reference machine
before it becomes a dependency. Recording is not part of this contract's first implementation.

## Names

- **Provider:** the connector kind: `sim`, `ctrader` (later `ib`, `ironbeam`, ...).
- **Source:** one configured connection of a provider, named by its owner in the configuration, for example
  `sim` or `fusion-demo`. Unique in the installation. Lowercase ASCII letters, digits and `-`, 1-32 characters.
  A source records its provider, its venue (the broker or exchange, for display: "Fusion Markets"), its environment
  (`demo`, `live`, `sim`) and its owner (the user who configured it; none for `sim`).
- **Symbol:** the venue's own spelling (`EURUSD`, `ESZ6`, `BTC/USD`). In a path it is percent-encoded as one
  segment (`BTC%2FUSD`).
- **Instrument path:** `/instruments/<source>/<symbol>`. The same symbol at two sources is two instruments: two
  brokers quote different prices, and cTrader symbol ids differ between servers.
- **NautilusTrader id:** the engine is the only place that maps paths to ids. For a broker source it is
  `<symbol>.<SOURCE>`, where `SOURCE` is the source name in uppercase (`EURUSD.FUSION-DEMO`), one to one in both
  directions. For `sim`, every simulated account is its own venue (`SIM1`, `SIM2`, ...) and the same synthetic
  instrument exists on each, so `/instruments/sim/<symbol>` stands for `<symbol>.SIM1`, `<symbol>.SIM2`, ... and
  an order on a simulated account uses that account's venue.
- An account belongs to one source; its orders and positions name instruments of that source.

## Namespace

### `/instruments`

- read with query parameters → search results:
  `GET /v1/ns/instruments?q=eur&provider=ctrader&source=fusion-demo&limit=20`.
  - `q`: case-insensitive match on symbol and description; ranking exact symbol, then symbol prefix, then
    substring of symbol or description; ties by source, then symbol. Empty `q` lists everything readable.
  - `provider`, `source`: optional exact filters. `limit`: 1-200, default 50.
  - Response: `{"instruments":[<entry>...],"truncated":false}`.
- `<entry>`: `{"path":"instruments/fusion-demo/EURUSD","symbol":"EURUSD","description":"Euro vs US Dollar",
  "source":"fusion-demo","provider":"ctrader","venue":"Fusion Markets","environment":"demo","asset_class":"fx",
  "quote_currency":"USD","price_precision":5,"tick_size":"0.00001","size_increment":"1000","lot_size":"100000"}`.
  Values follow the wire rules (decimal strings). Fields a source does not know are omitted, never invented.
- Results contain only instruments the caller can read. This search is the one every client and module uses (the
  chart's symbol picker, the CLI, later scanners and journals): no module keeps its own instrument list.

### `/instruments/<source>/<symbol>`

- read → the `<entry>` above. Unknown, or not readable: see Authorization.

### `/instruments/<source>/<symbol>/quotes`

- read → last quote `{"path":"instruments/<source>/<symbol>","bid":"…","ask":"…","bid_size":"…","ask_size":"…",
  "ts_event":…}` (`404` `not_found` before the first quote).
- watch → `{"type":"quote", ...}` per quote. Zero spread is valid.
- Later data kinds hang under the same path (`/bars/<timeframe>`, `/history/...` from the catalog).

### `/market/<symbol>/quotes` (deprecated)

- Kept as an alias of `/instruments/sim/<symbol>/quotes` until every client uses the new path; removed in the next
  contract version.

## Authorization

- `/instruments/sim/**` is readable by every authenticated user (as `/market/**` in Gateway v1).
- A broker source's instruments and quotes are readable by its owner and by users the owner granted `read` on
  `/instruments/<source>` (same grant rules as accounts: grantees cannot re-grant). Market data from a broker
  account is licensed to that account's holder, so it is never public by default.
- Sources cannot be enumerated: a caller without rights gets `403` `forbidden` for an unknown source and for
  another user's source alike; search omits them silently.

## Configuration

A source is configuration, like accounts. Today it is written in the configuration file; the same fields will be
editable from TickBrew's own UI in any client (maintainer, L3), so they stay plain data the Gateway can serve and,
later, change, never values compiled into code.

## Non-goals in v1

Recording and history queries (catalog adoption), symbol aliases across sources ("EURUSD everywhere"), continuous
futures, option chains, editing sources from the UI.
