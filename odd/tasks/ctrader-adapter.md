# cTrader adapter, slice 1 (data and read-only reconciliation)

Objective: a cTrader demo account becomes one more TickBrew account: a NautilusTrader `DataClient` streams its quotes
and a read-only `ExecutionClient` reconciles its balance, orders and positions; trading stays off. Branch:
`feat/ctrader-adapter`, stacked on `feat/gateway-v1` (`65e2b49`, PRs #17-#22 not merged yet). Delivery:
`ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`).

## Specs

- **S1 — Scope.** Maintainer choice, verbatim: "Adaptador cTrader (Recomendado)" for the option "Es núcleo, como
  pediste. Primer corte: datos (spots → quotes de NT) y reconciliación de solo lectura en la demo 49906084; la
  ejecución va en un corte posterior. Rechazar cuentas isLive queda como invariante probado (riesgo alto:
  credenciales)."
  - In scope: a reusable cTrader session (S3), the data client (S4), the read-only execution client (S5), engine
    and Gateway integration from configuration (S6), the instrument identity and search contract (S8) with the
    smallest client change that lets the maintainer find and watch a cTrader instrument (S9), one live demo run,
    the maintainer's browser test and docs (S7).
  - Not in scope: sending orders, amends or cancels to cTrader (a later slice), deal-history re-sync after a
    reconnect, recording market data, editing settings from the UI, more than one cTrader account per
    installation.
  - Design reference: `docs/ctrader-adapter-eval.md` §4-§9; NautilusTrader 0.69 traits `DataClient`
    (`nautilus-common/src/clients/data.rs:61`), `ExecutionClient` (`.../clients/execution.rs:107`), factories
    (`.../factories/client.rs:48`, `:76`); reference adapter `nautilus-bybit` 0.69.0 (`data.rs:1001`,
    `execution.rs:1175`). A `LiveNode` in `Environment::Sandbox` accepts real clients
    (`nautilus-live/src/node/config.rs:67-74`, checked).
- **S2 — Safety invariants** (each is a test). Maintainer, verbatim: "Los tokens de cTrader no se pueden revocar
  (incluyen las 2 cuentas live): pruebas estrictamente en la demo 49906084; tocar una live es un fallo a detectar."
  - Connect only to the demo host `demo.ctraderapi.com` (loopback allowed for tests); any other URL is refused
    before connecting.
  - The credentials file lives outside the workspace, is mode 600 and declares `environment = "demo"` (same format
    and loader rules as `tickbrew-ctrader-probe/src/config.rs`); otherwise startup fails with a clear error.
  - Before `ProtoOAAccountAuthReq`, the account list from `ProtoOAGetAccountListByAccessTokenReq` must contain the
    configured `ctidTraderAccountId` with `isLive == false` (absent counts as live). Otherwise the session refuses
    and never authenticates any account. No code path authenticates an account the server reports as live.
  - No request that changes trading state (`ProtoOANewOrderReq`, `ProtoOAAmendOrderReq`,
    `ProtoOAAmendPositionSLTPReq`, `ProtoOACancelOrderReq`, `ProtoOAClosePositionReq`) is ever written to the wire
    in this slice; a test asserts it against the scripted server.
  - Secrets (client id, secret, tokens) never appear in logs, errors, events or Gateway responses.
  - Touching a live account is a security defect: if any run shows one, stop, record it in `## Log` and fix it
    before anything else.
  - Forward constraint (L3, not built in this slice): "en su momento todos los settings y configuraciones deben
    poder ser modificados por nuestro UI/UX en cualquier cliente, independiente a poder hacerlo directamente desde
    los archivos de configuración en texto." Settings stay plain configuration data, never compiled-in values.
- **S3 — Session** in `crates/tickbrew-ctrader` (new module; the crate gains the async WebSocket dependencies the
  probe already uses, no new crates beyond those).
  - One background task owns the socket: requests are correlated by `clientMsgId` with a timeout; venue events
    (spots, execution events, errors) go to a channel; a heartbeat is sent every 10 s.
  - Rate limits from `docs/ctrader-adapter-eval.md` §8: at most 50 requests/s, 5 historical requests/s.
  - Application auth, account list, demo guard (S2), account auth, in that order.
  - On disconnect: reconnect with bounded exponential backoff, re-authenticate, re-subscribe the active spot
    subscriptions; the session reports connected/disconnected. A request whose answer never arrives is reported
    as unknown and is never resent.
  - AC: tests against a scripted 127.0.0.1 WebSocket server for correlation, timeout → unknown, heartbeat, the demo
    guard (live account, absent `isLive`, unknown id), the URL allow-list, and reconnect with re-subscription.
- **S4 — Data client** in a new crate `crates/tickbrew-ctrader-adapter` (NautilusTrader-facing code stays out of
  the protocol crate).
  - Instruments: the configured symbol names are resolved with `ProtoOASymbolsListReq` and `ProtoOASymbolByIdReq`;
    each becomes an `InstrumentAny::Cfd` (same type the engine uses for simulated instruments) with price
    precision `digits`, size increment `stepVolume` and lot size `lotSize` in units (volume cents ÷ 100), and is
    published to the cache. Its NautilusTrader id is `<symbol>.<SOURCE>` per `docs/instruments-v1.md` (S8); the
    symbol's description and asset class from the venue feed the catalog entry. An unknown symbol fails startup
    with its name.
  - Quotes: `subscribe_quotes` sends `ProtoOASubscribeSpotsReq`; each `ProtoOASpotEvent` becomes a `QuoteTick`
    through `convert::price_from_e5` with nanosecond timestamps; a spot carrying only bid or only ask reuses the
    last known other side, and none is published until both are known. Zero spread (bid == ask) is valid.
    `unsubscribe_quotes` sends `ProtoOAUnsubscribeSpotsReq`.
  - AC: scripted-server tests for instrument metadata, the decimal conversion of bids and asks, the one-sided spot,
    and subscribe/unsubscribe.
- **S5 — Read-only execution client** in `crates/tickbrew-ctrader-adapter`.
  - Venue OMS from the trader (`ProtoOATraderReq`: hedged → `OmsType::Hedging`, netted → `OmsType::Netting`);
    account state from balance and `moneyDigits` (`convert::money_from_scaled`).
  - Reconciliation from `ProtoOAReconcileReq`: `OrderStatusReport` per pending order, `PositionStatusReport` per
    open position (with the venue position id on hedged accounts), and `FillReport`s from `ProtoOADealListReq`
    within the lookback; `generate_mass_status` combines them. `ProtoOAExecutionEvent`s received later update the
    same reports; nothing is fabricated.
  - Trading is refused locally: `submit_order`, `modify_order` and `cancel_order` (and their batch forms) emit
    NautilusTrader rejection events with the reason "trading is disabled for cTrader accounts in this slice" and
    send nothing (S2).
  - AC: scripted-server tests for a hedged account with one pending order and two open positions on the same
    symbol, a netted account, an empty account, money with `moneyDigits` 2 and 8, and the local refusal.
- **S6 — Engine and Gateway integration.**
  - `EngineConfig` gains an optional `ctrader` list (at most one entry in this slice): the source name and venue
    display name (S8), the TickBrew account id (its Gateway path), the credentials file path, the
    `ctidTraderAccountId` and the symbol names. The simulated instruments form the source `sim`. Existing
    configurations without it load and behave exactly as before.
  - The node registers the cTrader data and execution clients next to the simulated ones; startup reconciliation
    runs for the cTrader client without changing the simulated accounts' behavior.
  - Through the Gateway, with the existing central authorization: `read`/`watch` of the account's quotes, orders,
    positions and balance work like a simulated account; `exec` reaches the engine and comes back rejected with
    the S5 reason (NautilusTrader owns that state).
  - AC: an end-to-end test with the engine and Gateway against the scripted server (quotes watched, a reconciled
    position read, an `exec` rejected, nothing trading-related on the wire); the existing workspace tests stay
    green; a differential check that the dev configuration's simulated accounts behave as on the base commit.
- **S7 — Live demo run and docs.**
  - With maintainer authorization for the run: start the engine with the cTrader demo account 49906084, watch
    EURUSD quotes and read balance and positions through `tickbrew` CLI for about 60 s; record the result in
    `## Log`. No `exec` is sent to the live run.
  - Maintainer test (L3): leave a TickBrew session running with the demo source and give step-by-step instructions
    to test it from the browser the maintainer chooses (ask which one): search EURUSD, watch its chart, see
    balance and positions, and see an order attempt rejected with the S5 reason.
  - Docs: the configuration entry, the credentials rules and the read-only limitation, in the existing docs that
    describe engine configuration and the Gateway API.

- **S8 — Instrument identity, catalog and search**, contract `docs/instruments-v1.md`. Maintainer, verbatim (L3):
  "debemos dejar claros los contratos de como guardar, catalogar, buscar y/o desplegar data en tickbrew
  (provedor/exchange/symbolname/etc.... [...] Creo que un ticker debe poderse facilmente buscar desde cualquier
  search o modulo de tickbrew y podriamos bien usar el lenguaje de schemas que propusimos tipo RedoxOS".
  - Implement in this slice: sources (`sim` and the cTrader source), instrument paths
    `/instruments/<source>/<symbol>`, the NautilusTrader id mapping, search `read /instruments?q=...`,
    entry read, quotes read/watch under the instrument path, the deprecated `/market/<symbol>/quotes` alias, and
    the source authorization (owner and `read` grants; `sim` public; no enumeration).
  - Storage stays NautilusTrader's (`ParquetDataCatalog`); recording is not in this slice.
  - AC: Gateway tests for search ranking and filters, `limit` and `truncated`, the percent-encoded symbol, search
    omitting another user's source, `403` alike for an unknown and a foreign source, a grantee reading quotes, the
    alias, and existing `/market` tests unchanged; the engine `hello` and configuration carry sources.
- **S9 — Client.** The web client gets a symbol search box backed by `read /instruments?q=...` and charts the chosen
  instrument from `/instruments/<source>/<symbol>/quotes` (the hard-coded `market/SYN/quotes` goes away); the
  account selector includes the cTrader account. No new chart gestures, no theming.
  - AC: Playwright tests against the mock for searching, choosing an instrument and seeing its quotes; the existing
    client tests stay green.

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T1 | S2, S3 | writer (agy, then tickbrew-writer); Risk: item 2 (credentials, live-account guard) → verifier | open | |
| T2 | S4 | writer (agy, then tickbrew-writer) | open | |
| T3 | S2, S5 | writer (agy, then tickbrew-writer); Risk: item 2 (no trading request on the wire) → verifier | open | |
| T4 | S6 | writer (agy, then tickbrew-writer); Risk: item 2 (credentials path in configuration) | open | |
| T0 | S8 | orchestrator (contract `docs/instruments-v1.md`) | done | |
| T5 | S8 | writer (agy, then tickbrew-writer); Risk: item 2 (source authorization, no enumeration) → verifier | open | |
| T6 | S9 | writer (agy, then tickbrew-writer) | open | |
| T7 | S7 | orchestrator (run with authorization, browser session) + writer for docs | open | |

Route evidence: every task writes Rust source, which CLAUDE.md rule 3 assigns to a writer. T2 and T3 share the new
crate, so they run one after the other, not in parallel. T5 (Gateway and engine identity) has a surface disjoint
from T1-T3 (cTrader crates) and runs in parallel with them; T4 waits for T2, T3 and T5; T6 waits for T5. Forecast:
about 2,600 authored changed lines, so the
delivery strategy applies when the maintainer asks to publish.

## Log

**L1 (2026-12-11):** Maintainer request, verbatim: "Retoma TickBrew. PRs #17–#22 (gateway-v1, stacked-to-main) y
#23 (visión) abiertos con CI verde; L32 es el commit local 65e2b49 en feat/gateway-v1, sin push. El probe de cTrader
ya corrió en vivo en la demo; su L6 está en la rama local docs/ctrader-probe-live-run (1f31518), sin push. Los tokens
de cTrader no se pueden revocar (incluyen las 2 cuentas live): pruebas estrictamente en la demo 49906084; tocar una
live es un fallo a detectar. Recupera de Engram (proyecto tickbrew) odd/gateway-v1/progress, ctrader/demo-account y
ctrader/token-policy. Si ya fusioné PRs de la cadena, cambia el siguiente a base main. Luego propón la siguiente
feature (adaptador cTrader o gestos en el gráfico)." Choice: "Adaptador cTrader (Recomendado)" (S1).

**L2 (2026-12-11):** No PR of the chain was merged, so no base changed. L32 pushed (PR #22 updated); L6 pushed and
opened as PR #24. Scout (`tools/agy/scout.sh`, Gemini Hydrogen) mapped the NautilusTrader 0.69 traits and factories,
`nautilus-bybit` 0.69.0 (pure Rust; quotes via `send_data(DataEvent::Data(Data::Quote))`, order events via
`ExecutionEventEmitter`, instruments published as `Data::Instrument`) and the engine node (config-driven accounts
and instruments, `Environment::Sandbox`, `.with_reconciliation(false)` at `node.rs:1119-1140`, Cfd instruments,
`AccountType::Cash`). Spot-checked: `validate_live_environment` accepts `Sandbox`. Open technical point for T4:
the node disables reconciliation globally; enabling it for the cTrader client must not change the simulated
accounts.

**L3 (2026-12-11):** Maintainer review of the design, verbatim: "S2: Por el momento estoy de acuerdo, en su momento
todos los settings y configuraciones deben poder ser modificados por nuestro UI/UX en cualquier cliente,
independiente a poder hacerlo directamente desde los archivos de configuración en texto. S4: Como ya estamos
trabajando con adaptadores con data y ejecución creo debemos dejar claros los contratos de como guardar, catalogar,
buscar y/o desplegar data en tickbrew (provedor/exchange/symbolname/etc.... Desconozco si nautilusTrader en sus
crates ya tenga implementada una forma nativa para esto, si es así a nosotros nos correspondería solo administrar la
forma en que tickBrew las despliega o maneja en el UI/UX. Creo que un ticker debe poderse facilmente buscar desde
cualquier search o modulo de tickbrew y podriamos bien usar el lenguaje de schemas que propusimos tipo RedoxOS,
acepto aquí tus recomendaciones si existen mejores metodos. S5: Aceptado. S6: No veo inconvenientes al momento.
Notas adicionales para considerar al workflow de desarrollo: Conforme vamos avanzando en el desarrollo, necesito ir
probando yo mismo lo que va saliendo como producción para darte instrucciones de que me gusta, que no o que
modificaciones ir haciendo antes de que el proyecto crezca demasiado. Al terminar de implementar un feature, debes
dejar abierta una sesión de TickBrew y darme instrucciones de como probarla desde el navegador que yo eliga. Dicho
esto, continúa." Changes: S2 forward constraint; S8 and S9 added; S4, S6, S7 updated; T0 contract written
(`docs/instruments-v1.md`), T5-T7 added. Finding: NautilusTrader 0.69 ships `ParquetDataCatalog` in Rust
(`nautilus-persistence` 0.69.0) keyed by data type and instrument id, without text search and with a heavy
`datafusion` dependency; decision: NautilusTrader stores, TickBrew names, catalogs, searches and displays.
The browser-test step is now a CLAUDE.md workflow rule.
