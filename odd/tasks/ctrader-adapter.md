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
    published to the cache under the account's internal venue (`docs/namespace-v2.md` § Engine mapping). The
    symbol's description, asset class and category from the venue feed the instrument entry and its attributes
    (S8). An unknown symbol fails startup with its name.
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
  - The session exposes the account it authenticated (`Session::account()`); the data and execution clients take
    the account from it, and `ctid_trader_account_id` leaves the data client configuration (L10).
  - AC: scripted-server tests for a hedged account with one pending order and two open positions on the same
    symbol, a netted account, an empty account, money with `moneyDigits` 2 and 8, and the local refusal.
- **S6 — Engine and Gateway integration.**
  - `EngineConfig` gains an optional `ctrader` list (at most one entry in this slice): the credentials file path,
    the `ctidTraderAccountId`, the symbol names, and (Gateway configuration) the owner. The account's canonical
    name `adapter:/cTrader/<brokerTitleShort>/<demo|live>/<traderLogin>` is resolved from the venue at connect time
    (S8). Configurations without the list load and behave exactly as before.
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
    balance and positions under the account's `adapter:` name, and see an order attempt rejected with the S5
    reason.
  - Docs: the configuration entry, the credentials rules and the read-only limitation, in the existing docs that
    describe engine configuration and the Gateway API.

- **S8 — Namespace v2: one name for every object**, contract `docs/namespace-v2.md` (replaces the namespace
  sections of Gateway v1). Maintainer, verbatim (L3): "debemos dejar claros los contratos de como guardar,
  catalogar, buscar y/o desplegar data en tickbrew (provedor/exchange/symbolname/etc.... [...] Creo que un ticker
  debe poderse facilmente buscar desde cualquier search o modulo de tickbrew y podriamos bien usar el lenguaje de
  schemas que propusimos tipo RedoxOS". And (L5): "este contrato debe aplicar a TODO en TickBrew, no solo a los
  instrumentos [...] debemos usar estrictamente el nombre que el adapter entregue y en otro nivel catalogar si es
  live o demo (adapter:/cTrader/Fusion_Markets/demo/10161651/cfd/EURUSD/dataStream)". Choices (L5): NautilusTrader
  instrument kind for the class level; kernel groups below the account; `traderLogin` as the cTrader account
  segment; namespace v2 inside this feature, v1 paths removed without aliases.
  - Implement: canonical names and their HTTP and CLI forms; `adapter:` with listing levels, account (read, grant,
    revoke), `balance`, `orders`, `positions`, `instruments`, instrument entries and `quotes`; `search:` for accounts
    and instruments; `users:/me`; v1 `/accounts/...` and `/market/...` removed; every record carries `path`; submit
    names `"instrument":"<kind>/<symbol>"`; authorization by account name with no enumeration; the engine
    announces name parts (sim now, cTrader at connect in T4).
  - Storage stays NautilusTrader's (`ParquetDataCatalog`); recording is not in this slice.
  - AC: Gateway tests through HTTP/WebSocket for every operation above: listing levels showing only readable
    children, percent-encoded segments (`Fusion%20Markets`, `BTC%2FUSD`), search ranking, filters, `limit` and
    `truncated`, search and listings omitting another user's account, `403` alike for an unknown and a foreign
    account, a grantee reading quotes, v1 paths gone (`404`), the v1 order, cancel, modify and position behaviors
    unchanged under the new names; CLI accepts both forms; the existing workspace suites pass after migration.
- **S9 — Client.** The web client moves to namespace v2 (S8): a symbol search box backed by
  `search:?kind=instrument`, the chart fed from the chosen instrument's `quotes`, accounts listed from
  `search:?kind=account` (the hard-coded `market/SYN/quotes` and `/accounts/...` paths go away), and the cTrader
  account selectable. No new chart gestures, no theming.
  - AC: Playwright tests against the mock for searching, choosing an instrument and seeing its quotes; the existing
    client tests stay green.

- **S10 — Tick-level streams and explicit throttling**, `docs/namespace-v2.md` § Data streams. Maintainer,
  verbatim (L7): "bars o ticks, la idea es que manejemos data a nivel tick.. en un futuro podriamos agregar a Vela
  nuestro propio plugin para orderFlow, barras de rango, etc. La idea de ser nuestra propia terminal de trading es
  que nosotros administremos que hace throttling y que no del datastream que nos entregue cada adaptador, exchange,
  etc..."
  - Every tick from the adapter reaches a raw watcher in order: no sampling, coalescing or dropping between the
    cTrader session, NautilusTrader, the engine link and the Gateway (audit each hop; the synthetic generator's
    own step is a simulation parameter, not throttling).
  - Quote messages carry `ts_event` and `ts_init`; cTrader spots carry the server timestamp (requested with
    `subscribeToSpotTimestamp`).
  - `watch .../quotes?conflate_ms=N` (N 10-10000, else `400` `invalid`) delivers the last tick per interval with
    `"conflated":k`; raw is the default; a lagging raw watcher is closed `1013` `lagged`, never silently thinned.
  - Sizes a source does not provide (cTrader spots carry none; NautilusTrader's `QuoteTick` gets `0`): the Gateway
    omits `bid_size`/`ask_size` for that source and the client shows "—" (L10).
  - AC: a test that N quotes injected at the engine reach a raw watcher as N messages in order; a conflated watch
    test (count and last value per interval); `conflate_ms` bounds; the lagged close; `ts_init` present; a quote
    from a sizeless source has no `bid_size`/`ask_size`.

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T1 | S2, S3 | agy (quota cut mid-run), finished by tickbrew-writer; Risk: item 2 (credentials, live-account guard) → verifier | done (verifier + Neon, one correction batch, recheck FIXED) | `a04d5ea`, `8a3287a` |
| T2 | S4, S10 | tickbrew-writer (agy quota spent) | done (Neon recheck: 5/5 FIXED; 5 new races carried into T3) | `264585d`, `1aca66c` |
| T3 | S2, S5 | tickbrew-writer (agy quota spent); Risk: item 2 (no trading request on the wire) → verifier | done (verifier PASS; Neon recheck 4/4 FIXED; 1 new major + 1 minor carried into T4) | `be38268`, `bd80a82` |
| T4 | S6 | tickbrew-writer (agy quota spent); Risk: item 2 (credentials path in configuration) → verifier | done (verifier PASS; Neon: no blocker, 1 major + 3 minors in one batch; recheck 4/4 FIXED; 2 new carried to the next engine task) | `bdcb5b4`, `febab6d`, `132ee4a` |
| T0 | S8 | orchestrator (contract `docs/namespace-v2.md`, first drafted as `instruments-v1.md`) | done | `ed6d120`, `205738b`, this commit |
| T5 | S8 | tickbrew-writer (agy quota spent); Risk: item 2 (authorization by name, no enumeration) and item 3 (replaces Gateway v1 paths) → verifier | done (verifier PASS; Neon recheck 7/7 FIXED; 1 new minor carried into T4) | `f44ded2`, `754d2f8`, `ea683cb` |
| T6 | S9 | tickbrew-writer (agy quota spent), in parallel with T3 (disjoint surface) | done (Neon: 3 majors + minors, one batch) | `59b7cbe`, `b997d2e` |
| T8 | S10 | tickbrew-writer (after T5, Gateway and engine surface) | moved to its own feature after the maintainer's browser tests (L18) | |
| T7 | S7 | orchestrator (run with authorization, browser session; docs by the orchestrator) | done (L22, L23); maintainer browser test pending | `8123fea`, `e065d68` |

Route evidence: every task writes Rust source, which CLAUDE.md rule 3 assigns to a writer. T2 and T3 share the new
crate, so they run one after the other, not in parallel. T5 (namespace v2 in Gateway, engine and CLI) has a surface disjoint
from T1-T3 (cTrader crates) and runs in parallel with them; T4 waits for T2, T3 and T5; T6 waits for T5. Forecast:
about 3,500 authored changed lines (T1 alone landed about 1,400 net, mostly tests), so the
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

**L4 (2026-12-11):** Contract fix: `sim` keeps one NautilusTrader venue per account (`SYN.SIM1`, ...), so the
`<symbol>.<SOURCE>` mapping applies to broker sources only (`205738b`). T1 and T5 launched in parallel on the agy
writer (Writer trigger (a): independent units, disjoint surfaces — T1 the two cTrader crates and `Cargo.lock`, T5
proto/engine/gateway/CLI). The orchestrator writes the S8 sections of `docs/gateway-api-v1.md` and
`docs/protocol-v1.md` after T5 returns.

**L5 (2026-12-11):** Maintainer, verbatim: "Lo ideal sería podernos catalogar con tipo schema como en Redox:
'provider:/ctrader/data/FusionMarkets/ticker/extras:cfd' No tengo conocimiento a la fecha, si es que ya lo hiciste,
como diseñaste esta arquitectura para alcanzar "objetos" dentro de TickBrew y todos puedan ser facilmente buscables,
alcanzables, rastreables, accesibles, etc... pero esta es una idea que ahorita me surgió y se me olvidó mencionarte en
mi pasado prompt." Then, on the naming options: "Tu primera opción, la que recomendaste se ve adecuada, pero recuerda
que este contrato debe aplicar a TODO en TickBrew, no solo a los instrumentos, por eso mi ejemplo apuntaba al scheme
'adapter' como el módulo "root" de quien entrega que al sistema. Tamibén nombraste 'fusion-demo', me supongo es un
nombre genérico que escogiste, debemos usar estrictamente el nombre que el adapter entregue y en otro nivel catalogar
si es live o demo (adapter:/cTrader/Fusion_Markets/demo/10161651/cfd/EURUSD/dataStream) Esto es un ejemplo, pero la
jerarquia entre dataStream, execution, etc puede estar logicamente administrada por el kernel de trickbrew. Bueno, al
menos esto entiendo, pero al estar nosotros sujetos a NautilusTrader, este es la autoridad del internal engine,
nosotros solo debemos ser un wrapper que traduzca lo que pasa bajo el capote y lo haga de una maneja lo
suficientemetne lógica, racional y facil de seguir, incluso si el día de mañana decidimos diseñar nuestro propio fork
del nucleo nautilusTrader aplicando este tipo de metodologías internas." Choices: "Tipo de NautilusTrader
(Recomendado)", "Grupos del kernel (Recomendado)", "traderLogin (Recomendado)", "Namespace v2 dentro de esta feature
(Recomendado)". cTrader fields checked in the vendored proto: `brokerTitleShort`, `traderLogin` (shown in the UI,
unique per broker server), `isLive`, asset class and symbol category names. `docs/instruments-v1.md` became
`docs/namespace-v2.md`; S4, S6, S7, S8, S9 updated; T5 rewritten.

**L6 (2026-12-11):** Both agy writer runs stopped on the agy Claude quota (429, resets in about 161 h); `write.sh`
exited 0 without a `## Report`. T5's partial edits (engine and proto, instruments v1 shape) were stashed
(`stash@{0}`) and are superseded by namespace v2. T1 was finished by tickbrew-writer: 15 session tests plus the
moved probe suites; the orchestrator re-ran `cargo test -p tickbrew-ctrader -p tickbrew-ctrader-probe` (all green)
and committed `a04d5ea`. `cargo clippy` is not installed on this machine (Fedora `rust` without the `clippy`
package) and CI does not run it, so clippy is not part of the checks. Neon review and the independent verifier of
T1 are running.

**L7 (2026-12-11):** Maintainer, verbatim: "bars o ticks, la idea es que manejemos data a nivel tick.. en un
futuro podriamos agregar a Vela nuestro propio plugin para orderFlow, barras de rango, etc. La idea de ser nuestra
propia terminal de trading es que nosotros administremos que hace throttling y que no del datastream que nos
entregue cada adaptador, exchange, etc..." S10 and T8 added; namespace v2 gains § Data streams (raw by default,
explicit `conflate_ms`, `1013` `lagged` already in Gateway v1, derived bars, `trades`/`depth` named for later).
T1 review: verifier (partial: allow-list, unknown request written after reconnect, connect without demo check) and
Neon (blocker: same unknown-request race; majors: missing `subscribeToSpotTimestamp`, spot-set race, token-bearing
events, historical limit blocking other requests, environment check; minors) — the orchestrator confirmed the spot
timestamp, the inverted rate test and the probe treating an absent `isLive` as demo (pre-existing). One correction
batch sent to the T1 writer with all items and the verifier's probes as regression tests.

**L8 (2026-12-11):** T1 correction batch `8a3287a` (13 items plus the probe's absent-`isLive` guard; RED observed
for 2 items, the rest written with their tests in one pass). Orchestrator re-ran `cargo test -p tickbrew-ctrader -p
tickbrew-ctrader-probe`: all suites green (session 27). Neon recheck limited to the blockers
(`neon-t1-r2.md`): unknown request never written, read-only allow-list, demo check in `connect`, spot timestamp —
all FIXED. T1 closed. Open, non-blocking: unused dependencies in the probe's `Cargo.toml`. Maintainer asked how data
and history are handled: answered that no history is stored today (Gateway keeps the last quote, the client builds
candles from live ticks), NautilusTrader's `ParquetDataCatalog` is not wired yet, and tick recording and history
are proposed as the next feature (whether the 0.69 Rust `LiveNode` records to the catalog natively is unverified).
T2 launched on tickbrew-writer in parallel with T5 (disjoint surfaces).

**L9 (2026-12-11):** T2 committed `264585d`: new crate `tickbrew-ctrader-adapter` (`CtraderDataClient`,
factory, config with a shared `CatalogHandle`), 13 tests (RED 13/13 against a `todo!()` stub, then GREEN; mutation
check on the clear-on-disconnect line). Orchestrator re-ran `cargo test -p tickbrew-ctrader -p
tickbrew-ctrader-adapter -p tickbrew-ctrader-probe`: green. Decisions to review: quote sizes are zero (cTrader
spots carry none; T8 decides display); `AssetClass` mapped from the venue name by substring (venue text kept as
attribute); `ts_init` from NautilusTrader's atomic real-time clock; config carries `ctid_trader_account_id`
(a `Session::account()` getter would remove it); `log` crate added. T5 committed `f44ded2` (about 3k lines, mostly
test migration): full runner green (cli 41, e2e 43, namespace 10, engine 28 + protocol 66, gateway lib 48,
hello_mismatch 2, proto 31) after one correction: configured sim owners are registered at Gateway startup, so a
mismatched engine still answers `503 engine_unavailable` to the owner (v1 behavior); names known only at connect
stay `403` until announced. RED for T5 was compile-level only; the CLI `normalize_path` differential against the
base was not run. T5 open items for T4: relax `check_hello` for an account not in the Gateway configuration;
records under an old name become unreachable after a rename; account search title is only the number. Wire
report for the docs: `/home/xel/Dev/TickBrew/.handoff/ctrader-adapter/t5-report.md`. Next: Neon on T2 and T5,
verifier on T5, docs rewrite from the wire report, then T3.

**L10 (2026-12-11):** Maintainer choices on the T2 decisions (L9), verbatim: quote sizes "0 = sin dato, mostrar
«—» (Recomendado)" (S10 updated; built in T8); asset class "Subcadena + texto original (Recomendado)" (kept);
`ts_init` "Reloj atómico de NT (Recomendado)" (kept); account id "Getter Session::account() en T3 (Recomendado)"
(S5 updated). PRs #17-#24 are merged; `65e2b49` is in `main`, so this feature's PR targets `main`. Neon run on a
detached worktree under the scratch directory failed (`read_file` denied outside the agy workspace); review
worktrees go under `/home/xel/Dev/TickBrew/`.

**L11 (2026-12-11):** T5 review. Verifier (Sonnet, black-box HTTP/WebSocket probes against a real engine plus the
T5 runner: proto 31, engine 28 + protocol 66, gateway 48 + hello_mismatch 2, tickbrew 1 + cli 41 + e2e 43 +
namespace 10, all green): authorization, paths, search, submit and v1 behaviors PASS; nits: `normalize_path` drops
the colon of `a:b/c`-style input, and a submit with both `instrument` and `symbol` is accepted; the engine's
`account_update` replay has no engine-level test. Neon (`neon-t5.md`), each confirmed against the code: blocker —
an account rename clears the old owner but leaves grants and watches, so a grantee gets `404` where others get
`403` and would inherit a reused name; majors — `%+A` decodes (`u8::from_str_radix` accepts `+`),
`normalize_path` trims `/` from a query and glues `scheme:x`, account-less simulated quotes would also land on a
broker account trading the same symbol; minors — `exec` with a query breaks the follow-up path, modify resolves the
instrument by symbol only, `announce` accepts empty or dot name parts and a canonical name already held by another
wire id. Decision: on rename the owner and grants move to the new name and old-name watches close with `renamed`
(`4410`); a grant on an unowned name gives no right. The verifier also found that the T5 file rename
(`accounts.rs` → `adapter.rs`) had been committed in the T1 correction, so two commits did not build the gateway;
maintainer: "Sí, reescribir la rama local (Recomendado)". Commits rebuilt with `commit-tree` (same messages and
authors; final tree identical; `cargo check` of the gateway and adapter at the new T2 commit green): `87ec02d` →
`8a3287a`, `c8cdbde` → `3e1bd65`, `bc20ccd` → `264585d`, `fe3f2f3` → `f44ded2`, `f742307` → `ac6349d`. agy 1.5.29
asks a permission for `read_file`, which headless mode denies: the read-only wrappers now allow it for the
repository root and their scratch directory only. `docs/gateway-api-v1.md` and `docs/protocol-v1.md` rewritten for
namespace v2 from the wire report, checked against the code, including the batch's intended behaviors.

**L12 (2026-12-11):** T2 review (Neon, `neon-t2.md`), confirmed against the code: blocker — subscriptions are lost
(`ALREADY_SUBSCRIBED` and `Disconnected` errors delete the entry; `disconnect()` leaves spots subscribed on the
shared session; the session does not record `ALREADY_SUBSCRIBED` for reconnect, pre-existing from T1); majors — a
spot with neither side republishes the cached quote, a stale failed subscribe removes a newer one (ABA), a
subscribe during a reconnect is dropped, `stop()` keeps stale sides; minors — partial mutation in
`subscribe_quotes`, no `Drop`, duplicate account id, a rejected spot keeps stale sides. Decision: the data client's
subscriptions are the desired state, re-sent after reconnect, removed only by unsubscribe, disconnect, stop, dispose
or a definitive venue refusal. The `Session::account()` getter (S5) moves into this batch. Noted for T8 (S10 audit):
the session's event channel is a `broadcast` of 1024; a longer burst loses ticks (counted, sides cleared). T2 and
T5 correction batches run in parallel on tickbrew-writer (Writer trigger (a): disjoint surfaces).

**L13 (2026-12-12):** T2 correction batch `1aca66c` (9 items; RED 10 of 23 data-client tests before the fixes,
item 8 compile-level; data_client 24, session 27, probe green; orchestrator re-ran `data_client`: 24 passed).
Desired-subscription model built as decided, plus a `stale` set for unsubscribes the venue did not receive and the
counter `subscriptions_refused`. Open gap: a disconnect while the socket is down leaves the spots recorded in the
shared session, which re-subscribes them (a leftover, never a loss); closing it needs a session API (T3/T4). T5
correction batch `ea683cb` (9 items, RED per item or by mutation for items 4 and 9; account_update replay test is a
unit test in `server.rs` because `tests/protocol.rs` cannot inject one; Gateway warnings via `eprintln!` as the
crate has no logger): runner green (tickbrew bin 5, cli 42, e2e 43, namespace 14, engine 29 + protocol 66, gateway
49 + hello_mismatch 2, proto 31); orchestrator re-ran `namespace`: 14 passed. CLI differential (base `a04d5ea`
binary vs `ea683cb`, request lines captured by a local stub, 22 inputs): 6 differences, all intended by S8
(`adapter:/...`, `users:/me` and `adapter:` canonical forms; queries now accepted); `a:b/c`, `x:y:z`,
`http://evil/x`, `adapter:sim/...` and `adapter://x` match the base. agy reviewer may read the cargo registry
sources (`c1cd0da`) after a recheck failed on a denied read there.

**L14 (2026-12-12):** Neon rechecks limited to the batch findings. T2 (`neon-t2-r2.md`): blocker and 4 majors
FIXED; 5 new findings introduced by the batch, all races in the data client: the detached release of `stop()`
can unsubscribe a symbol re-subscribed right after `connect()`; a queued stale `Unsubscribe` can undo a resync
confirmation; `take_subscriptions()` drops `stale` and queued unsubscribes; one refused symbol in a resync batch
drops the valid ones; a `Lagged` gap that swallowed `Connected` never triggers a resync. T5 (`neon-t5-r2.md`): 7/7
FIXED; 1 new minor: a rename that races a watch's upgrade or an already-dequeued event closes it with
`grant_revoked`/`4403` instead of `renamed`/`4410` (no unauthorized frame). Per the correction bounds new findings
earn no second batch: the T2 races go into T3 (same crate, next writer) and the close-reason race into T4 (where a
cTrader account is announced and can be renamed). T2 and T5 closed.

**L15 (2026-12-12):** T3 committed `be38268` (execution client, 12 tests, RED 11/12 against a skeleton; data-client
races 6/6, RED per item or by mutation for item 5; orchestrator re-ran `execution_client`: 12 passed). Independent
verifier: S2 PASS (no trading type reachable, including `forget_spots` and reconnect probes), S5 PASS, races PASS;
commission sign confirmed against NautilusTrader (`position.rs:1132`: a charge is positive), unstated in the cTrader
proto, to check in the T7 live run; advisories: deal-list `hasMore` not paged, one-week clamp not backed by the
proto for deal lists, a deal-only event dropped silently. Neon (`neon-t3.md`): blocker confirmed by the orchestrator —
NautilusTrader copies `oms_type()` at registration (`nautilus-live` `execution/client.rs:92`, `nautilus-execution`
`engine/mod.rs:412`), so an OMS learned at connect stays `Unspecified` and hedged fills take netting position ids;
majors — fills dropped when the order part is unmappable (server-side SL/TP), stop reports without trigger type,
spot-release races across reconnect; minors and a T2-introduced batch `ALREADY_SUBSCRIBED` defect. One correction
batch sent (`t3-fix.md`); the OMS becomes configuration resolved before the node is built (T4 uses it). T6 committed
`59b7cbe` in parallel with T3 (vitest 125, Playwright 15, real e2e 5), Neon found no blocker (3 majors: rename not
followed, overlays leaking across symbols, search crowding), one batch `b997d2e` (vitest 146, Playwright 16;
orchestrator re-ran vitest: 146). T6 deviations for the maintainer's browser test: the account label no longer shows
owner and rights; no order menu on instruments whose tick is not whole hundredths (EURUSD); a revoked quote watch
shows the revoked banner. T6 closed.

**L16 (2026-12-12):** T3 correction batch `bd80a82` (8 items; execution_client 21, data_client 31, session 34;
orchestrator re-ran `execution_client`: 21 passed; allow-list unchanged). Public API for T4: `resolve_oms_type`,
`CtraderExecutionClientConfig::new(.., oms_type, ..)`, `Session::release_spots` (replaces `forget_spots`). Stop-limit
orders without a venue `limitPrice` (cTrader sends `stopPrice` + `slippageInPoints`) are counted as unmappable until
a price rule is decided (execution slice). Neon recheck (`neon-t3-r2.md`): blocker and 3 majors FIXED; new: a
subscribe answer arriving after `release_spots` records the symbol again (major), and the handshake unsubscribe
swallows every remote error and skips the rate limiter (minor). Both sent to the running T4 writer as items T4-a and
T4-b (`session.rs` is in its surface). T3 closed. T4 launched on tickbrew-writer with the T5 close-reason race.

- L17 (2026-12-12): T4 writer report. Workspace suite green (exit 0); parent re-ran
  `cargo test -p tickbrew-engine --test ctrader` (6 passed); diff inside the t4.md surfaces. Committed bdcb5b4.
  Deviations to settle: (1) the engine retains the last `position_event` of each cTrader position and replays it
  after `hello`/`account_update`/`account_balance` (NT reconciles before any Gateway connects);
  `docs/protocol-v1.md` needs that line. (2) Optional `url` on the `ctrader` entry (default
  `wss://demo.ctraderapi.com:5035`) for loopback tests; the session allow-list still refuses other hosts. (3) The e2e
  lives in `crates/tickbrew-engine/tests/ctrader.rs`. (4) NT reconciliation is turned on only with a cTrader entry,
  scoped by `reconciliation_instrument_ids` to the cTrader instruments, startup delay 0. (5) Gateway user
  `settings.accounts` still refuses a cTrader id (harmless while trading is off). No test for the T4-b rate-limiter
  path and no e2e for a rename racing a live watch. Next: independent verifier (risk 2) and Neon on bdcb5b4, one
  correction batch, recheck limited to blockers.

- L18 (2026-12-12): T4 independent verifier (risk 2) on `bdcb5b4`: S2, S6, T4-a/T4-b and the rename close reason
  PASS, no blocker. Advisories: a disallowed `url` exits 1 at connect instead of 2 at configuration (nothing
  connects); "outside the workspace" for the credentials file is not enforced (absolute path, mode 600, `demo` are);
  a rename tells a just-revoked watcher the new name (pre-existing); Gateway `settings.accounts` refuses a cTrader id;
  no test for the T4-b limiter path nor an e2e for a rename racing a live watch. Probes: seven hostile `url` values
  refused before any socket, marker secrets absent from every engine output. `docs/protocol-v1.md` gained the
  position replay line (`febab6d`). Maintainer decision, verbatim answer: "T4 → T7 → PR; T8 aparte (Recomendado)"
  (close T4, then T7 and the browser test, publish this feature without T8; S10/T8 becomes its own feature after
  the maintainer's tests).


- L19 (2026-12-12): T4 correction batch `132ee4a` (tickbrew-writer): Neon's major (a revoked watcher was told the
  renamed account's new name; now `renamed` only when the caller holds the right under the new name, else
  `grant_revoked`), netting cycles kept in the replay (key adds `ts_opened`), `ctrader[].url` checked in `setup()`
  (exit 2, nothing bound), socket bound only after the node is ready and none left on a startup failure. Workspace
  suite green (writer); parent re-ran `cargo test -p tickbrew-engine --test ctrader`: 9 passed. Neon's other T4
  note (`release_spots` bypasses the rate limiter, pre-existing from T3) and the verifier advisories (Gateway
  `settings.accounts` refuses a cTrader id; "outside the workspace" unenforced) are follow-ups. The writer left a
  self-matching `until ! pgrep -f` wait loop running; killed, and `.claude/agents/tickbrew-writer.md` now forbids it.
  T7 live run authorized by the maintainer ("Autorizo la corrida en la demo 49906084 (Recomendado)") and attempted
  on Saturday 08:50 CST: the engine stopped at startup with `server error CANT_ROUTE_REQUEST: Cannot route request`
  and left no socket file; the read-only probe (`ctrader-probe --account 49906084 --seconds 5`, no `--trade`), which
  passed on 2026-12-11, fails the same way right after the account list (two live accounts refused, never
  authenticated). The venue is not routing the demo account during the weekend (FX closed until Sunday evening);
  rerun T7 when it routes again.

- L20 (2026-12-12): Neon recheck of the T4 batch (`neon-t4-r2.md`): 4/4 FIXED, no blocker (the derived access path
  matches `directory.rs` byte for byte, percent-encoded segments included). New, carried to the next task that
  touches `crates/tickbrew-engine` (no second batch): the test
  `a_non_socket_file_at_the_path_fails_fast_before_the_node_starts` writes the non-socket file after spawning the
  engine (race, possible flake; write it before the spawn), and `server::check_free` no longer fails fast on a
  socket path whose parent directory is missing (check the parent as `bind` does). Pre-existing: a failing
  `--command-log` open after `bind` leaves the socket file. T4 closed. Next: T7 when the venue routes the demo
  account again, then publication (T8 moved out, L18).


- L21 (2026-12-12): Maintainer browser test (zen-browser) on the simulated dev session, notes recorded for later
  features (no spec change; details wait until this feature closes). Verbatim: "Veo muy rudimentadrio el uso de
  limits, se pone, Vela-charts dibuja objetos sencillos como una linea y su texto descriptivo, aunque mueva la linea
  la orden limit no se modifica, solo queda en el lugar original. cuando el prcio llega a dicho limit (no
  modificable por el momento) se dispara y se tranforma en filled (vela agrega una flecha indicando el lado de la
  orden en el mercado). Esto está bien por el momento, aún no tenemos position line verdadero, ni modificador de
  ordenes. No encontré por ningún lado como agregar un stop (y modificarlo, no hay aparentemente modificadores de
  ordenes en el gráfico)., tampoco encontré donde seleccionar la preferencia de usuario sobre el stop, no me
  indicaste si ese setting es aún por tecto o archivo de configuración, en el gráfico no tenemos nada de so
  aparentemente todavía." Facts given in reply: the client only places limit orders (right click); stops, modify
  and cancel exist in the Gateway API and CLI (`exec`), not in the client; dragging the line moves only the drawing;
  `stop_in_market` is per user in the Gateway configuration file (`settings.stop_in_market`, per-account override),
  default `reject`, no UI yet. Candidate future work: order modify by dragging, stop entry, position line, settings
  UI.

- L22 (2026-12-14): T7 live run, Monday 09:43 CST. The read-only probe (`ctrader-probe --account 49906084
  --seconds 5`, no `--trade`) routed again: the two live accounts were listed as refused and never authenticated,
  49906084 authenticated (Fusion Markets, `traderLogin` 10161651, `HEDGED`, balance 1000.00, `moneyDigits` 2),
  EURUSD resolved (`digits` 5, `stepVolume` 1000), reconcile empty. Then `tickbrew serve` (`127.0.0.1:7611`, owner
  `xel`, `SIM-001` + `CT-1`, web client built) and the CLI: the engine reconciled `CTRADER` (0 orders, 0 fills, 0
  positions, 0.46 s) and subscribed `EURUSD.CTRADER`; `search:?kind=account` lists
  `adapter:/cTrader/Fusion%20Markets/demo/10161651` (`oms` hedging, `currency` USD); `search:?kind=instrument&q=EURUSD`
  finds `.../instruments/cfd/EURUSD` ("EURUSD — Euro vs US Dollar", tick 0.00001, size increment 1000, lot 100000,
  attributes Forex); a 60 s watch of its `quotes` received 43 quotes in `ts_event` order, all with bid == ask (zero
  spread on this demo, valid per S4) and sizes `0` (shown as "—" in T8); `balance` 1000.00 USD, `positions` and
  `orders` empty. No `exec` was sent. The marker check found none of the credentials file's values in the Gateway
  log, the engine log or the quote stream. Not checkable on this run, carried to the execution slice: the commission
  sign (no deal in the lookback) and pending STOP_LIMIT orders (none on the account). Docs fix: `protocol-v1.md`
  § cTrader account said no account in the token's list may be live; the guard (and S2) refuse only when the
  configured account is not reported as demo, and never authenticate the others. The session stays running for the
  maintainer's browser test.

- L23 (2026-12-14): Workspace suite green at `e065d68` (`cargo test --workspace` exit 0, 23 suites; client vitest 146,
  typecheck ok); test merge with `origin/main` (`e8f535a`, 11 merges since `65e2b49`) has no conflict. Maintainer
  choice, verbatim: "stacked-to-main en 4 PRs (Recomendado)". Slices at commit boundaries, sizes without lockfiles:
  #25 `feat/ctrader-adapter-1-session` (`b41cded`..`3e1bd65`, T0, T1, +2387/-121) → `main`; #26
  `feat/ctrader-adapter-2-namespace` (..`77e5a86`, T2, T5, +5131/-906); #27 `feat/ctrader-adapter-3-clients`
  (..`6b9d926`, T6, T3, +3657/-282); #28 `feat/ctrader-adapter` (..this commit, T4, T7, +2331/-95). Each slice is
  above 400 lines; size exception recommended in every body (one or two units each, mostly tests). PR 2 removes the
  v1 paths and the web client moves to v2 in PR 3: merge them without a pause. Browser session for the maintainer:
  `tickbrew serve` on `127.0.0.1:7611`, `alice` (`dev-alice`) owns `SIM-001` and the cTrader account, `bob` owns
  nothing (grant/revoke test). Next features proposed: T8 raw ticks; tick recording and history; the L21 chart
  notes; the egui-charts evaluation the maintainer asked for.

- L24 (2026-12-14): Maintainer browser test (zen-browser) of the cTrader session, verbatim: "Listo, ya funciona,
  sigo probando y encuentro un funcionamiento normal, entiendo que TickBrew aún no tiene estilos, workspace, ni
  muchos elementos que lo hagan un atrminal aún funcional para operar el instrumento". One finding during the test:
  typing in «Server» instead of «Symbol» sent requests to `/eur/v1/ns/...`, got `404` and left the client offline
  with "Cannot reach the server: search: HTTP 404"; fixed on `style/client-theme` (the field must be an absolute
  `http(s)://` URL, else "Invalid server URL: <value>" and no request), together with the maintainer's request to
  make the chrome black like Vela's dark theme and white for light. PRs #25-#28 merged (`main` `69a6032`). Session
  closed.
