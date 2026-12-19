# Phase 1: OrderEmulator with the cTrader adapter, on demo 49906084 only

Objective: verify, on the cTrader demo account 49906084 only, how NautilusTrader 0.69's `OrderEmulator` behaves with
TickBrew's cTrader adapter (release, data and venue link loss, crossed stops, restart with a cache database) and how
cTrader answers stops beyond the market. Branch: `feat/phase1-emulator` from `main` `7129c0b`. Delivery:
`ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`).

## Specs

- **S1 — Origin and scope.** VISION.md § Next phases, phase 1; `docs/client-core-contract.md` § Order custody, open
  items. Maintainer request, verbatim (L1): "verificar, solo en la demo 49906084: que el OrderEmulator de nautilus-live
  0.69 funciona con el adaptador de cTrader, qué pasa con las órdenes emuladas si se caen los datos o el enlace con el
  broker, la respuesta de cTrader a stops más allá del mercado (stop loss de posición enmendado y orden stop nueva), si
  un stop emulado ya cruzado se libera de inmediato y si la base de datos del cache del engine conserva las órdenes
  retenidas tras un reinicio."
  - Not in scope (phase 2): brackets, the crossed-stop policy for users, custody and portfolio overlays in the
    egui-charts client, Gateway representation of orders restored after an engine restart, closing positions from
    TickBrew other than the demo-only close of positions TickBrew opened (S13, L21), amending a position's stop
    loss from TickBrew, the embedded cache backend and the installer.
- **S2 — Safety invariants** (each is a test; unchanged ones keep their tests). Maintainer, verbatim (handoff): "Solo
  la cuenta demo 49906084; tocar una cuenta real es una falla de seguridad."
  - The session still connects only to `demo.ctraderapi.com` (loopback for tests), still requires
    `environment = "demo"` in the credentials file and still refuses any account list with an `isLive` account
    (`crates/tickbrew-ctrader/src/url.rs`, `session.rs` `connect` and `establish`).
  - The session's request allow-list grows only by the order requests this feature needs (S3) and by
    `ProtoOAClosePositionReq` for S13 (L21); every other trading request (amend position SL/TP, deposit, and so on)
    stays refused by the session.
  - A request whose answer is lost (timeout or connection lost) is reported as unknown and never resent.
- **S3 — Minimal cTrader order path.** Maintainer choice (L3), verbatim: "Mínimo para verificar (Recomendado)" for
  the option "El cliente de ejecución envía órdenes market, limit y stop, cancel y modify a cTrader solo en la demo,
  con lo justo para que el emulador libere y para probar stops más allá del mercado; brackets, política de stop
  cruzado y UI quedan en la Fase 2."
  - `submit_order` sends market, limit, stop-market and stop-limit orders as `ProtoOANewOrderReq`; `modify_order`
    sends `ProtoOAAmendOrderReq`; `cancel_order` sends `ProtoOACancelOrderReq`. The NautilusTrader events follow
    cTrader's answers only: submitted when sent, then accepted, rejected, filled, partially filled, updated,
    modify-rejected, canceled or cancel-rejected as cTrader reports; a cTrader error code and description are kept
    verbatim in the reason. An unknown outcome produces no fabricated order state (CLAUDE.md invariants).
  - A stop-limit that cTrader cannot represent (cTrader's `STOP_LIMIT` takes a slippage in points, not a limit
    price) is rejected locally with a reason naming the mismatch, or mapped exactly; never approximated silently.
- **S4 — cTrader's answer to stops beyond the market** (raw, through `ctrader-probe`, demo only). Two cases, each
  recorded with cTrader's exact answer (execution type, error code, description) in `docs/` and the Log:
  - **Amended position stop loss:** open one minimum-volume position with a market order, send
    `ProtoOAAmendPositionSLTPReq` with a stop loss already beyond the market (a buy position's stop loss at or above
    the bid), then close the position. Assumption: opening and closing one minimum-volume demo position is implied by
    "stop loss de posición enmendado"; the flow reports any position it could not close as unknown, never resends.
  - **New stop order:** a stop order whose stop price is already beyond the market (a buy stop at or below the ask,
    a sell stop at or above the bid); cancel it if cTrader accepts it.
  - Also record whether an existing stop order amended to beyond the market is answered like the new one.
- **S5 — Cache database: selector and Valkey.** Maintainer requirement (L2), verbatim: "Esta decisión de diseño justo
  es la que debe tomar en consideración que hoy TickBrew pueda soportar al menos 10 usuarios retail y en un futuro
  pueda crecer su capacidad a bases de datos de servicio tipo SaaS." Maintainer choice (L4), verbatim: "Valkey ahora,
  embebido después (Recomendado)" for the option "El engine gana un ajuste cache_database seleccionable; la Fase 1
  implementa y verifica el perfil servidor con Valkey y el RedisCacheDatabaseAdapter upstream (el único completo en
  0.69, ligero para 10 usuarios). El backend embebido del binario de un solo usuario y PostgreSQL/SaaS quedan como
  opciones del selector para la fase del instalador."
  - Engine configuration gains an optional `cache_database`. Absent: today's behavior (no database, load and save
    state off). `{"type": "redis", "host": ..., "port": ...}`: the node gets the upstream `RedisCacheConfig` factory
    (`nautilus-infrastructure` 0.69, `with_cache_database_factory`) with load and save state on, keys without the
    instance id (`CacheConfig.use_instance_id = false`, so a restart finds them) and no flush on start.
  - Assumption (security, until the installer phase): phase 1 accepts only a loopback host, without username,
    password or TLS; any other host is refused at configuration load with a clear error.
  - The upstream PostgreSQL adapter is not offered: in 0.69 `index_venue_order_id` is `todo!()`
    (`nautilus-infrastructure-0.69.0/src/sql/cache.rs`), a panic as soon as an order gets a venue id.
- **S6 — Emulated ("Local") orders through the Gateway.** An optional submit field asks for engine custody; the
  engine sets the order's emulation trigger and sends it to the `OrderEmulator` itself, because in 0.69 only the
  Strategy layer routes emulated orders there (`nautilus-trading-0.69.0/src/strategy/mod.rs` `send_emulator_command`)
  and TickBrew's engine sends straight to the risk engine (`crates/tickbrew-engine/src/node.rs` `dispatch_submit`).
  Cancel and modify of an emulated order go to the emulator too. The order record carries `custody` as the contract
  defines (`local` while emulated, `venue` once released), and the engine maps NautilusTrader's emulated and released
  events instead of dropping them. Exact wire field names and states are fixed in `docs/gateway-api-v1.md` before
  the task's writer starts.
- **S7 — The emulator works with the cTrader adapter.** On the demo: a Local stop and a Local limit are held by the
  engine (not visible at cTrader), and when the bid/ask reaches the trigger the emulator releases them (market or
  limit order) to cTrader, where they fill or rest as cTrader reports.
- **S8 — Market data loss and venue link loss.** On the demo, with Local orders held: what the emulator and the
  engine do when the instrument's quotes stop while the link is up, and when the link to cTrader drops and comes
  back; whether a held order stays held, triggers on stale or resumed prices, or is lost; how TickBrew can detect
  `local_inactive` (contract § Order custody). The way to cut data or the link on purpose is part of the task.
  - **Fault switches (T6).** Maintainer design (handoff 2026-12-18, verbatim): "caída de datos = unsubscribe spots;
    caída de enlace = cerrar el socket y retrasar la reconexión; detrás de una feature de cargo apagada por defecto,
    disparados por señales".
  - Cargo feature `fault-switches` of `tickbrew-ctrader`, forwarded by a `fault-switches` feature of
    `tickbrew-engine`; both off by default. A build without the feature contains no switch code and installs no
    signal handler. With the feature, the switches are armed only when the process environment has
    `TICKBREW_FAULT_SWITCHES=1`; otherwise the session behaves exactly as a build without the feature.
  - `SIGUSR1` toggles a **data cut**. Cut on: the session sends `ProtoOAUnsubscribeSpotsReq` for every symbol whose
    spots are subscribed, keeps the link and the account authorized, and delivers no spot of those symbols to its
    callers while the cut lasts (spots cTrader still sends after the unsubscribe are dropped), also after a
    reconnect (the re-subscription skips cut symbols). Cut off (the next `SIGUSR1`): the session subscribes those
    symbols again and spots flow as before.
  - `SIGUSR2` triggers a **link cut**: the session closes its socket at once, as if the connection had dropped, and
    its first reconnect attempt waits `TICKBREW_FAULT_LINK_DELAY_SECS` seconds (default 30) instead of the normal
    backoff; then it reconnects with its normal handshake (application and account authorization, re-subscription
    of the active spots, minus cut symbols). A request whose answer is lost by the cut is reported unknown and never
    resent (S2).
  - Each switch writes one line to stderr with the fault, the instant (`ts` in integer nanoseconds) and the affected
    symbols. The switches send no order request and change none of the demo-only guards (S2).
  - Tests use the scripted local cTrader server (`test-util`): the data cut sends the unsubscribe for the subscribed
    symbols, no spot of a cut symbol reaches the caller (also after a reconnect), and the second toggle subscribes
    them again; the link cut closes the connection and no new connection is opened before the delay; without
    `TICKBREW_FAULT_SWITCHES=1` a signal changes nothing.
- **S9 — Already-crossed emulated stop.** On the demo: a Local stop whose trigger is already crossed when submitted
  is released at once if a price exists, or waits for the first quote, as the 0.69 sources say (research map).
- **S10 — Held orders across an engine restart.** On the demo with Valkey (S5): Local orders held before an engine
  stop are held again after it starts and still release on their trigger; with no cache database they are lost.
- **S11 — Installation interview recorded.** Maintainer idea (L2), verbatim: "Creo que aquí debemos tomar en
  consideración la etapa o entrevista de instalación (script o llamado y administrado el mismo por agente) en donde
  demos la opción de construir un binario estático si el uso es para un solo usuario en su propio equipo, o si se
  selecciona la opción de inslar el server/gateway como servicios por separado del cliente, aunque esten en el mismo
  equipo, este llame a otra etapa de la entrevista de instalación para preguntar por los servicios adicionales mas
  recomendables o adecuados según el host donde se estén instalando." Maintainer choice (L4), verbatim: "Sí, en
  VISION e inventario (Recomendado)".
- **S12 — Close.** Findings of S4 and S7-S10 resolve the open items of `docs/client-core-contract.md` § Order custody
  (how the engine detects `local_inactive` and its transitions); inventory rows `engine,order-emulation` and
  `adapter,ctrader` are updated at each task close; a TickBrew session on the demo is left running for the
  maintainer's test (CLAUDE.md § Maintainer testing).

- **S13 — Close what TickBrew opened (L20, L21).** Maintainer, verbatim (L20): "Lo que abras en una cuenta agena al
  simulador local, siempre debe cerrarse antes de cualquier continuidad por seguridad." and (L21): "si ya escribiste
  los adaptadores para abrir, debiste haber creado para poder cerrar posiciones. Todo lo que tu abras automatico, lo
  debes de cerrar antes de abandonar la sesión." Choice: "T8: cierre demo-only + corrida automática (Recomendado)".
  - Gateway `exec <account>/positions/<position_id>` `{"op":"close"}` and engine `close_position`, exactly as
    `docs/gateway-api-v1.md` § `<account>/positions/<position_id>` and `docs/protocol-v1.md` § `close_position` and
    § cTrader account define them: the whole open quantity, only positions opened by TickBrew's own orders
    (`not_owned` otherwise), a reduce-only market order tied to the position, sent to cTrader as
    `ProtoOAClosePositionReq`; its events matched to the pending close by the close's client order id, which
    cTrader echoes from the request's `clientMsgId` (L26), and by position id only for a closing order without one.
  - An automated demo run (BTCUSD over the weekend) exercises S7-S10, then closes every position its orders opened
    and cancels its working orders through TickBrew, and compares the account's positions and orders with the state
    before the run; anything left is printed and the run exits nonzero. The maintainer watches the run from the
    cTrader app.

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T1 | S11 | orchestrator (VISION.md and inventory are orchestrator artifacts); Risk: none (docs) | done | `820aa90` |
| T2 | S2, S3 | writer `tickbrew-writer` (agy Claude quota spent until about 2026-12-18, CLAUDE.md rule 6); parallel with T3, T4; Risk: item 2 (session allow-list guards trading requests) → independent verifier | done, independent verifier PASS (L19) (RED observed by the orchestrator on old sources: 10 + 2 failures, fix 4 failures; GREEN; Neon 2 blockers, 1 major, 4 minors fixed, recheck 7/7 FIXED, NO BLOCKERS); independent verifier: one for the whole feature after T7 (L12) | `0ee04b5`, `22bb328` |
| T3 | S2, S4 | writer `tickbrew-writer` (probe flow); parallel with T2, T4; demo run by the orchestrator; Risk: item 2 (probe sends market orders on the demo) | done (RED/GREEN; demo runs L7, L8; RED of the fix observed by the orchestrator) | `c571bdc`, `0527c18`, close commit |
| T4 | S5 | writer `tickbrew-writer`; parallel with T2, T3; Risk: items 1 (persisted cache state) and 5 (new dependency `nautilus-infrastructure`, Valkey service) → independent verifier | done, independent verifier PASS (L19) (restart test passes against real Valkey; Neon 2 blockers, 3 majors, 1 minor fixed, recheck 6/6 FIXED, NO BLOCKERS; RED of the id seed observed by the writer); independent verifier: one for the whole feature after T7 (L12) | `8eb5672`, `8dd353d` |
| T5 | S6 | writer `tickbrew-writer` (agy Claude quota back only about 09:45 on 2026-12-18); correction batch on Codex (L17); contract in `838fdfc`, release wording corrected (L15); Risk: none (fields and states only added) | done (RED observed by the writer for proto and engine, by Codex for the trigger fix; orchestrator suites green; Neon: NO BLOCKERS, 1 major + 1 minor fixed in `74d619f`, recheck FIXED) | `3fdd0e8`, `74d619f` |
| T6 | S8 (fault switches) | writer `tickbrew-writer`, stopped at the quota threshold (L16), finished on Codex (L17); Risk: none for default builds (switch code compiled out by an off-by-default feature) | done (RED observed by Codex; orchestrator ran the socket tests outside the Codex sandbox: 96 passed with the feature; Neon: NO BLOCKERS, 1 major + 2 minors fixed by Codex in `2ca1f83` (RED observed by Codex; 99 passed outside the sandbox), recheck 3/3 FIXED) | `85b6318`, `2ca1f83` |
| T7 | S1-S12 | orchestrator demo runs, contract update, inventory; Neon cross review; one independent verifier (`tools/agy/verify.sh`, Gemini Neon read-only, with evidence run by the orchestrator; L13) for the whole feature, covering the high-risk units T2 and T4 (L12); maintainer test session | demo runs S7-S10 done (L18); contract § Order custody and inventory updated; independent verifier S1-S12 PASS (L19); maintainer session not needed (L28): phase summary instead | `db9336b`, verifier record (L19) |
| T8a | S2, S13 | writer agy `write.sh` (parallel with T8b, which runs on `tickbrew-writer`; CLAUDE.md rule 9); `tickbrew-ctrader` allow-list plus `tickbrew-ctrader-adapter` close path; Risk: item 2 (session allow-list) → Neon review, verifier recheck | done; Neon blockers fixed (recheck 5/5 FIXED, L22); independent verifier S2, S13 PASS (L27) | 2131bf7, 5e90582 |
| T8b | S13 | writer `tickbrew-writer`; `tickbrew-proto` plus `tickbrew-engine` `close_position` with the ownership check; Risk: item 2 (a guard on who may close) | done; Neon blockers fixed in 855f4ae (recheck 7/7 FIXED, L22); independent verifier S13 PASS (L27) | ccbf1d6, 855f4ae |
| T8c | S13 | writer after T8b; `tickbrew-gateway` positions exec and `closes_position`; Risk: none (operation added) | done; review majors fixed in 855f4ae | 8d2ba5c, 4b0c316, 855f4ae |
| T9 | S7-S10, S13 | orchestrator: automated demo run on BTCUSD with cleanup and state comparison; maintainer watches from the cTrader app | done: run 1 (L25) S13 failed → T10; run 2 (L27) exit 0, closing orders `filled`, account clean before and after | `ceeeb32`, L27 record |
| T10 | S13 | writer (agy `write.sh` first, CLAUDE.md rule 6): first the probe records the closing order fields the adapter matches on, the orchestrator runs it on the demo, then the adapter matches cTrader's real closing order with a RED test built from those fields; Risk: item 2 (close guard) → Neon review, verifier recheck | done: T10a probe fields; measurement (L26); T10b fix; Neon NO BLOCKERS, 2 majors fixed (recheck 2/2 FIXED); T10c CLI help (L27); independent verifier S2, S13 PASS | `4ffdd28`, `e67dc6f`, `477084e`, `d6db324` |

Route evidence: T2, T3 and T4 are independent units with disjoint edit surfaces (`tickbrew-ctrader` plus
`tickbrew-ctrader-adapter`; `tickbrew-ctrader-probe`; `tickbrew-engine` plus `tickbrew-proto` config), each several
files or 150+ lines: launched together in one turn (Writer trigger a). Code goes to writers by CLAUDE.md rule 3.
Parallel writers format only their own packages (`cargo fmt -p ...`), never `cargo fmt --all`. Forecast: about 1700
authored changed lines (T2 about 600, T3 about 250, T4 about 250, T5 about 400, T6 about 150, docs about 100): above
400, the delivery strategy applies when the maintainer asks to publish.

## Log

- **L1 (2026-12-16, maintainer request, verbatim):** "Tarea: empieza la Fase 1 (bloqueante). Crea su documento de
  feature en odd/tasks/ (rama nueva desde main) para verificar, solo en la demo 49906084: que el OrderEmulator de
  nautilus-live 0.69 funciona con el adaptador de cTrader, qué pasa con las órdenes emuladas si se caen los datos o el
  enlace con el broker, la respuesta de cTrader a stops más allá del mercado (stop loss de posición enmendado y orden
  stop nueva), si un stop emulado ya cruzado se libera de inmediato y si la base de datos del cache del engine conserva
  las órdenes retenidas tras un reinicio." Also: "Actualiza las filas engine,order-emulation y adapter,ctrader de
  docs/progress/features.csv al cerrar cada tarea."
- **L2 (2026-12-16, maintainer answer on the cache backend, verbatim):** "Esta decisión de diseño justo es la que debe
  tomar en consideración que hoy TickBrew pueda soportar al menos 10 usuarios retail y en un futuro pueda crecer su
  capacidad a bases de datos de servicio tipo SaaS. Creo que aquí debemos tomar en consideración la etapa o entrevista
  de instalación (script o llamado y administrado el mismo por agente) en donde demos la opción de construir un
  binario estático si el uso es para un solo usuario en su propio equipo, o si se selecciona la opción de inslar el
  server/gateway como servicios por separado del cliente, aunque esten en el mismo equipo, este llame a otra etapa de
  la entrevista de instalación para preguntar por los servicios adicionales mas recomendables o adecuados según el
  host donde se estén instalando."
- **L3 (2026-12-16, maintainer choice):** order path "Mínimo para verificar (Recomendado)".
- **L4 (2026-12-16, maintainer choices):** cache "Valkey ahora, embebido después (Recomendado)"; installer "Sí, en
  VISION e inventario (Recomendado)".
- **L5 (exploration).** Correction to the research map: `nautilus-infrastructure` 0.69 is on crates.io (it was only
  absent from the local registry); `RedisCacheDatabaseAdapter` implements the whole `CacheDatabaseAdapter`, the
  PostgreSQL adapter has a `todo!()` in `index_venue_order_id`. `LiveNodeBuilder::with_cache_database_factory`
  (`nautilus-live-0.69.0/src/node/builder.rs:317`) takes a `CacheDatabaseFactory` (`RedisCacheConfig` implements
  it); Redis keys include the instance id only if `CacheConfig.use_instance_id` (default false). Routing: the 0.69
  RiskEngine and ExecEngine do not send submits to the emulator; only the Strategy layer does
  (`send_emulator_command`). The cTrader execution client rejects every submit, modify and cancel today
  (`crates/tickbrew-ctrader-adapter/src/execution.rs:1058-1079`); the session's allow-list refuses order requests
  (`crates/tickbrew-ctrader/src/session.rs:268-289`). Scout output: `/var/tmp/tickbrew-phase1/scout-01.md`.
- **L6 (progress).** T1 done (`820aa90`). Contract for T2 and T4 written in `docs/protocol-v1.md` (`f59b8b3`). T2, T3, T4
  writers launched together on `tickbrew-writer`.
- **L7 (T3 demo run 1, 2026-12-16, demo 49906084, EURUSD, volume 100000 = minimum).** Raw output:
  `/var/tmp/tickbrew-phase1/stops-run1.jsonl`. cTrader's answers:
  - New BUY STOP 10 pips below the ask (1.06594) and new SELL STOP 10 pips above the bid (1.06793): `ORDER_ACCEPTED`
    then `ORDER_FILLED` at once. cTrader executes a stop placed beyond the market at market; it does not reject it.
  - Valid BUY STOP (1.07193) amended to 1.06596 (beyond the market): `ORDER_REPLACED`, then `ORDER_FILLED` at once.
  - BUY position's stop loss amended to 1.06796 (above the bid): `ORDER_ERROR` `TRADING_BAD_STOPS`, verbatim "New SL
    for BUY position should be <= current BID price. current BID: 1.06696, SL: 1.06796". The position is unchanged.
  - Probe defects found: the amended stop's fill arrived in the cancel answer and cleanup closed with volume 0
    (`TRADING_BAD_VOLUME` "Order closeVolume 0.00 must be positive."), leaving demo position 54839084 open; the probe
    exited 0 with a non-empty `left_open`. Sent back to the T3 writer.
- **L8 (T3 close).** Fix `0527c18`: the orchestrator observed RED (3 new tests fail on `c571bdc` sources) and GREEN
  (11 pass). Demo run 2 (`/var/tmp/tickbrew-phase1/stops-run2.jsonl`): the same four answers as run 1, `left_open`
  empty, exit 0. Position 54839084 from run 1 is still open on the demo (the probe closes only what it opened in the
  same run). Answers recorded in `docs/ctrader-adapter-eval.md` § 14; inventory row `adapter,ctrader,stop beyond
  market answer` is `unverified` (orchestrator check only).
- **L9 (T2 and T4, 2026-12-16).** All three writers hit the Claude 5-hour limit mid-work and were resumed. T2
  `0ee04b5`: execution events are owned by the pump (the session publishes an execution event that answers a
  request before resolving it), errors by the request; stop-limit at the venue is rejected locally (cTrader's
  `STOP_LIMIT` has no limit price; a Local stop-limit is unaffected because the emulator releases it as a limit);
  a market order with GTC is sent without `timeInForce` (orchestrator decision: rejecting it would break the
  emulator, which releases stops as market GTC). T4 `8eb5672`: the Redis adapter's startup load blocks the caller,
  so the factory builds it on NautilusTrader's runtime (`OnNautilusRuntime` in `node.rs`); `RedisCacheConfig`
  timeouts bounded (2 s connect, 5 s response, 2 retries). The restart test asserts the order's Redis key survives
  a restart, not that the emulator restores it (that is S10, T7). The gateway's `EngineConfig` literal needed
  `cache_database: None` (surface extended by the orchestrator). Writer scratch removed. Weekly Claude quota about
  10%: independent verifiers for T2 and T4 deferred to the next window; Neon reviews run now (agy, no Claude
  quota).
- **L10 (T2 review, 2026-12-16).** Neon (`/var/tmp/tickbrew-phase1/review-t2.md`): blocker 1 confirmed by the
  orchestrator in `nautilus-model-0.69.0/src/orders/mod.rs:238-241` (from `Released` only Submitted, Denied, Canceled,
  Updated are valid), so a local refusal after the emulator released an order must be Denied, not Rejected; blocker
  2 (`ORDER_CANCEL_REJECTED` dropped); major (no venue-id tracking); 4 minors. Fixed in `22bb328` with the protocol
  wording (local refusal = `denied`, cTrader refusal = `rejected`); recheck
  (`/var/tmp/tickbrew-phase1/review-t2-recheck.md`) 7/7 FIXED, NO BLOCKERS. T4 review
  (`/var/tmp/tickbrew-phase1/review-t4.md`): blockers confirmed by the orchestrator (clean shutdown exits without
  stopping LiveNode, so no save_state; the client order id sequence restarts at 0 and collides with restored ids),
  3 majors, 1 minor: correction batch sent to the T4 writer.
- **L11 (T4 close, 2026-12-16).** Correction `8dd353d`: SIGINT and stdin EOF send a shutdown command and wait up to
  10 s, so LiveNode stops, saves state and closes the Redis adapter; the client order id sequence is seeded above
  today's restored ids; loading the cache replaced the simulated instruments (orders were denied
  `INSTRUMENT_NOT_FOUND` with a cache database), so missing ones are re-added once the node runs; the cache failure
  context is attached only to the adapter's creation; the loopback guard is re-checked in `run_node`. Neon recheck
  (`/var/tmp/tickbrew-phase1/review-t4-recheck.md`) 6/6 FIXED, NO BLOCKERS. Follow-up (not a blocker): a simulated
  instrument whose definition changes in the engine config keeps the definition restored from the cache database.
  Thread closed by the maintainer with 7% weekly Claude quota; branch pushed without a PR.
- **L12 (2026-12-16, maintainer choice, verbatim):** "Tu recomendación del númeral 2 está bien." for the option
  "Uno solo al final de la Fase 1. Un verificador sobre toda la feature, después de T7, en lugar de uno por tarea."
  The independent verifier (Claude Sonnet sub-agent, CLAUDE.md role chain) runs once after T7 with the whole
  document and baseline `7129c0b`, and covers T2 (Risk item 2) and T4 (items 1 and 5); Neon stays the per-slice
  cross reviewer.
- **L13 (2026-12-16, maintainer choice):** "Neon vía agy, con prueba previa (Recomendado)" for the independent
  verifier. `tools/agy/verify.sh` (`05d176d`, then `fd3eb68` with `--evidence`): plan mode mounts every directory read-only,
  so cargo cannot run inside it (trials: "Read-only file system" in `target/` and in an added directory); switching it
  to accept-edits was blocked by Claude Code's auto mode as weakening oversight and was not pursued. Final design:
  the verifier stays read-only and the orchestrator passes executed outputs with `--evidence`. Trial
  (`/var/tmp/tickbrew-phase1/verify-trial4.md`): S4 PASS with code, docs and test evidence; worktree unchanged.
  CLAUDE.md role chain and rule 7 updated.
- **L14 (2026-12-16, maintainer choice):** "Hydrogen, escala a Neon (Recomendado)" for the verifier's model. A/B on
  the same S4 trial with the same evidence: `gemini-4-hydrogen-high` 50 s, Gemini 5-hour quota 84% → 83%, weekly 86%
  → 86%; `gemini-4-neon-high` 72 s, 83% → 82%, weekly 86% → 85%; both PASS with equivalent evidence (agy reports one
  shared Gemini pool at 1% granularity, no per-model cost). `verify.sh` defaults to Hydrogen; FAIL or unexplained
  NOT VERIFIED on a high-risk S# is rechecked on Neon.
- **Next (new thread, after the weekly reset):** T5 (Local custody via the Gateway, contract in
  `838fdfc`, writer after reading `docs/gateway-api-v1.md` § Local custody and `docs/protocol-v1.md` § submit_order);
  T6 fault switches (design: unsubscribe spots = data loss, drop the socket and delay reconnect = link loss, behind an
  off-by-default cargo feature, triggered by signals; write its spec first); T7 demo runs S7-S10, then the single independent verifier for the whole feature (`tools/agy/verify.sh` with `--evidence` outputs of the
  test suites and demo runs), contract § Order
  custody update, inventory, maintainer session. Restart Valkey for tests: `valkey-server --port 6390 --bind
  127.0.0.1 --dir <mktemp -d> --save "" --appendonly no` (background tasks stop at their time limit). Demo position
  54839084 from probe run 1 may still be open.
- **Old next:** review T2, T3, T4 diffs against their surfaces; Valkey must be installed (`sudo dnf install valkey`) by
  the maintainer before T4's integration test and T7.
- **L15 (2026-12-18, new thread).** Maintainer handoff, verbatim for T5 and T6: "T5: órdenes Local por el Gateway
  (contrato en 838fdfc: docs/gateway-api-v1.md § Local custody y docs/protocol-v1.md § submit_order y order_event).
  El engine envía las órdenes emuladas al OrderEmulator él mismo (en 0.69 solo la capa Strategy lo hace)." and "T6:
  escribe primero su spec en el documento y luego lanza el escritor de los interruptores de fallas (caída de datos =
  unsubscribe spots; caída de enlace = cerrar el socket y retrasar la reconexión; detrás de una feature de cargo
  apagada por defecto, disparados por señales)." Scout (`/var/tmp/tickbrew-phase1/scout-t5.md`, spot-checked in
  `emulator.rs`): the emulator requires the order in the cache before `SubmitOrder` (`expect`, :602-606); it
  publishes `Emulated`, `Released`, `Updated` and `Canceled` itself on `events.order.{strategy_id}`; on release it
  replaces the cached order with the transformed one (`add_order(..., true)`, :1536) and publishes the transformed
  order's last event again (:1547), so the engine sees an already-reported event a second time. Contract
  correction: a touched local `limit` is released as a market order (`release_order`, `(Limit, Limit)` →
  `fill_market_order`, :1330-1336), not a limit order; only `stop_limit` is released as a limit. Fixed in
  `docs/gateway-api-v1.md` § Local custody and `docs/protocol-v1.md` § order_event. T6 spec written under S8; T5 and T6
  launched together on `tickbrew-writer` (agy Claude quota returns about 09:45).
- **L16 (2026-12-18, maintainer feedback, verbatim):** "Ten cuidado con usar en paralelo agentes de alto consumo de
  cuota, con la tarea que acabas de realizar, estas se comieron casi un 60% de la cuota de 5h en menos de 30 minutos."
  Choices: rules "1-6 (Recomendado)" and the quota threshold, with "tu puedes trabajar, te comento que en este equipo
  tengo instalado 'tokscale', a lo mejor puedes usarlo tu mismo para evaluar los tokens que tenemos disponibles";
  switching the orchestrator to Sonnet rejected ("induce a pausas que requieran mas mi atención"). T6 writer: "Esperar
  a que acabe T5 (Recomendado)" (it is paused on a Bash permission prompt; the maintainer approves it after T5).
  CLAUDE.md rule 6 amended and rule 9 added. `tokscale usage` at 08:00: Claude 5-hour window 35% left.
- **L17 (2026-12-18).** Maintainer, verbatim: "si crees que puedes hacer uso de sus agentes en lo que esto sucede sin
  que lo declaremos como colaborador agéntico canónico, está bien" (Codex Plus, subscription cancelled). Codex ran the
  rest of T6 and the T5 correction batch (`codex exec -s workspace-write`); its sandbox refuses socket binds (EPERM), so
  the engine protocol, CLI and scripted-server tests ran only in the orchestrator's background checks
  (`/var/tmp/tickbrew-phase1/checks/`): `cargo fmt --all --check` ok; clippy `-D warnings` ok, also with
  `fault-switches`; `cargo test --workspace` 552 passed, 0 failed (Valkey on 6390); `cargo test -p tickbrew-ctrader
  --features fault-switches` 96 passed. Neon review of T5 (`/var/tmp/tickbrew-phase1/review-t5.md`): NO BLOCKERS;
  major confirmed (the emulation trigger was set after construction, so `OrderInitialized` kept `None` and a rebuild
  from events lost it, which S10 depends on) and minor (`exec --help`), both fixed in `74d619f` with RED observed.
  0.69 behaviors pinned by T5 tests: a local stop already crossed with a quote is released at once and never reported
  `emulated`; orders released as market go `submitted` then `filled` with no `accepted`. Maintainer asked to use the
  spare Gemini quota for more mechanical work ("investiga cuales y que esfuerzos serían los mas óptimos"): A/B of one
  lookup question with 8 known facts (`/var/tmp/tickbrew-phase1/ab/summary.txt`): hydrogen-low 33 s 8/8 137 words,
  hydrogen-medium 55 s 8/8, neon-medium 56 s 8/8, carbon-medium 203 s 8/8 (about 3% of the 5-hour pool), neon-low
  229 s 8/8. Maintainer choice: "Scout y digest (Recomendado)": scout default `gemini-4-hydrogen-low`, new
  `tools/agy/digest.sh` (trial on the fault-switch test log matched the orchestrator's count of 96).
- **L18 (2026-12-18, new thread).** T6 correction: Codex fixed the three Neon findings (a symbol subscribed again
  during a data cut leaves the cut; the signal listener ends when a signal stream ends; signal handlers are installed
  only after the session is established); diff limited to `fault.rs`, `session.rs` and `tests/fault_switches.rs`;
  outside the sandbox `cargo test -p tickbrew-ctrader --features fault-switches` 99 passed, 0 failed, clippy
  `-D warnings` and `cargo fmt --all --check` ok; commit `2ca1f83`; Neon recheck
  (`/var/tmp/tickbrew-phase1/review-t6-recheck.md`) 3/3 FIXED, NO BLOCKERS. T7 demo runs (demo 49906084, Fusion
  Markets demo login 10161651, EURUSD, 1000 units, 19:50-20:00 UTC): `tickbrew-engine` built with
  `--features fault-switches` and run directly with `TICKBREW_FAULT_SWITCHES=1` (the `tickbrew` binary does not
  forward the feature), `tickbrew serve --no-spawn-engine`, Valkey on 6390. Evidence in `/var/tmp/tickbrew-phase1/t7/`
  (engine logs A, B with Valkey; C, C2, D without; `orders-a.jsonl`, `quotes-a.jsonl`, `digest.md` from
  `tools/agy/digest.sh`, counts spot-checked). Findings, recorded in `docs/client-core-contract.md` § Order custody:
  - S7: local stop, limit and stop-limit held (`emulated`/`local`), then released when touched: stop and limit as
    market orders (filled), stop-limit as a limit at 1.06828 (accepted, resting; canceled through the Gateway).
    cTrader reports `accepted` before `filled` for released market orders.
  - S9: a local stop crossed at submit (trigger 2 pips below the ask) released at once, never `emulated`.
  - S8 data cut (`kill -USR1`, 62 s): held orders stayed `emulated` with no event; a crossed local stop submitted
    during the cut was released on the stale cached quote and filled at the real price. Link cut (`kill -USR2`):
    held orders stayed `emulated`; a crossed local stop released during the outage was `denied` "the cTrader
    execution client is not connected" (not resent); quotes resumed after about 32 s. A natural 39 s quote gap with
    the link up was seen, so quote age cannot detect `local_inactive`.
  - S10: after SIGINT and a restart with Valkey the emulator held all four orders again (`Emulating` x4) and released
    one on its trigger 2 s after start (filled at cTrader); without `cache_database` (engines C2, D) no held order
    survived. On engine link loss the Gateway reported held orders `unknown`/`local`.
  - Follow-up: without a cache database the client order id sequence restarts at `O-<date>-000001` on every engine
    start, reusing ids already sent to cTrader the same day (T4 seeds it only from a restored cache).
  - Incident: one submit script read no price (the Gateway had no quote yet) and sent a local buy stop with trigger
    0.00030, released at once as a 1000-unit market buy on the demo; later submits abort without a valid price.
    T7 left about six 1000-unit demo positions open (closing positions stays outside phase 1, S2); probe position
    54839084 may still be open.
  - `docs/gateway-api-v1.md` no longer calls the cTrader account read-only. Inventory: the five
    `engine,order-emulation` rows of S7-S10 are `unverified` (orchestrator checks) until the independent verifier.
- **L19 (2026-12-18).** Independent verifier (`tools/agy/verify.sh`, Hydrogen, baseline `7129c0b`, evidence in
  `/var/tmp/tickbrew-phase1/evidence/`: workspace tests 552 passed and clippy, `tickbrew-ctrader` with
  `fault-switches` 99 passed, demo engine logs A-D, Gateway order summary, probe run 2): S1-S4 and S6-S12 PASS, S5 NOT
  VERIFIED because `a_resting_order_survives_a_restart_in_the_cache_database` returns early without
  `TICKBREW_TEST_VALKEY`. The orchestrator ran the command it named against a fresh Valkey on 6391
  (`TICKBREW_TEST_VALKEY=127.0.0.1:6391 cargo test -p tickbrew-engine --test cache_database`: 3 passed, no skip line)
  and the S5 recheck returned PASS (`/var/tmp/tickbrew-phase1/verify-phase1.md`, `verify-phase1-s5.md`): every S#
  PASS, covering T2 (item 2) and T4 (items 1 and 5). Inventory rows of S3-S10 are `verified`. Verifier findings
  outside the specs (follow-ups, not blockers): the Valkey restart test passes silently when skipped (no `#[ignore]`);
  client order ids reused across restarts without a cache database (L18); `tickbrew serve --config` cannot set
  `cache_database` (Valkey needs `--no-spawn-engine`); `modify_one` and `cancel_one` check the mapper instead of
  `is_connected()` (the session still refuses before the wire). Probes for writers: Local order id seeding after a
  Valkey restart; modify and cancel of a released Local stop-limit routed to the venue; more refused trading payloads;
  modify and cancel while disconnected never hit the wire; unarmed fault-switch build keeps default signal
  termination. Branch pushed (`2ca1f83`, `db9336b`).
  Maintainer, verbatim: "Tu sesión de tickbrew sigue corriendo con Vela-charts, creí que ya estaba descartada. Si hay
  algo que se me haya escapado avisame. Dos, estas usando EURUSD para hacer tus pruebas, considera usar algún indice
  sintético de USA dado que en estos momentos corre la hora de cierre de NY y tendrá seguramente mas actividad que el
  EUR." Choices: "Solo CLI, cierro Vela (Recomendado)", "NAS100 (Recomendado)", "Sí, ambos (Recomendado)" (S5
  recheck and push). Read-only probe, 8 s per symbol on the demo: NAS100 76 spots, US30 37, US500 7 (EURUSD about
  1 per second); USTEC and SPX500 do not exist at Fusion Markets. The maintainer session runs on NAS100 (tick 0.01,
  size increment 0.01) without the web client.
- **L20 (2026-12-18, maintainer, verbatim):** "Dato adicional:  Ya cerré todas las posiciones abiertas que dejaste en
  la demo de Fusion Markets en EURUSD.  Que esto no vuelva a pasar.  Lo que abras en una cuenta agena al simulador
  local, siempre debe cerrarse antes de cualquier continuidad por seguridad." Rule added to CLAUDE.md § Broker
  accounts (outside the local simulator). Still open from the orchestrator: the NAS100 long 0.01 smoke-test position
  55709243 (entry 27777.24), read through the Gateway; the account is hedging, so an opposite order would open a
  second position, and neither TickBrew (S2) nor `ctrader-probe` can close an arbitrary position.
- **L21 (2026-12-18, maintainer, verbatim notes on the choices).** On closing the NAS100 smoke position: "Ya la cerré,
  verificalo." (verified through the Gateway: 55709243 `flat 0.00`, no working orders). On the test session: "¿Que
  vamos a probar, porque debo hacer esto yo desde cTrader..?  Estoy perdido con este paso, si ya escribiste los
  adaptadores para abrir, debiste haber creado para poder cerrar posiciones.  Todo lo que tu abras automatico, lo
  debes de cerrar antes de abandonar la sesión., yo solo puedo monitorear cTrader desde mi teléfono
  esporadicamente, si veo algo abierto que no es ejercicio de alguna prueba que estes corriendo, la cerraré.." On
  the phase close: "T8: cierre demo-only + corrida automática (Recomendado)" with "No entiendo como diseñaste algo
  que no tiene manera de abrir y cerrar ordenes por igual." On the session: "Sí, detenla ahora (Recomendado)" with
  "Estamos perdiendo tiempo de oro, el mercado cerrará y lo único que quedará abierto el fin de semana serán criptos
  para realizar pruebas.." Cause: L3's minimal order path left closing positions out (S1 phase 2 list) while the
  demo runs generated fills; corrected by S13. Session stopped and its scratch removed. Read-only probe: BTCUSD 85
  spots in 6 s, ETHUSD 14. Contract for S13 written in `docs/protocol-v1.md` and `docs/gateway-api-v1.md`.
- **L22 (2026-12-18, orchestrator).** T8 written: T8a (agy) 2131bf7, T8b (`tickbrew-writer`) ccbf1d6, T8c (Codex)
  8d2ba5c. Neon review of T8a found 2 blockers, 1 major, 2 minors in the `p:<positionId>` fallback (matched events
  with a clientOrderId, stayed active after binding, matched SL/TP and stop-out closing orders; leading-zero ids;
  tests). Fixed by agy in 5e90582 (RED: 5 new tests fail on 2131bf7; GREEN: execution_client 40/0, session 39/0);
  Neon recheck: 5/5 FIXED, NO BLOCKERS (`/var/tmp/tickbrew-phase1/review-t8a-recheck.md`). Neon review of T8b/T8c
  found 3 blockers (close command_id reused for another position answered duplicate; submit and close ids confused;
  a blank position_id panicked the engine) and 2 majors (Gateway idempotency after close; CLI exit 0 on a refused
  close). Fixed by Codex in 855f4ae; outside the sandbox: proto 47/0, engine lib 39/0, protocol 82/0, gateway 65/0
  and 2/0, e2e 47/0, cli 47/0, fmt and clippy clean. Neon recheck: 7/7 FIXED, NO BLOCKERS
  (`/var/tmp/tickbrew-phase1/review-t8bc-recheck.md`). Next: verifier recheck of S2 and S13 with evidence, then T9 on
  BTCUSD (`/var/tmp/tickbrew-phase1/t9/run.py`), announced to the maintainer first.
- **L23 (2026-12-18, maintainer, verbatim).** "Queda mas de 10% de cuota, trata de cerrar limpiamente engram, si
  consideras que puedes hacer las pruebas todavía con mercado abierto hazlo, puedes hacerte valer de codex o gemini
  como los auxiliares para tareas mecánicas.  La prueba de CLI la puedes realizar tú también, yo como usuario rara
  vez usaré el CLI, solo documenta lo que hace, como lo hace y si lo hace bien.  Hacemos esto aquí o en chat
  nuevo..?" Consequence: the feature-close CLI test is run by the orchestrator, which documents what each command
  does, how, and whether it works; the maintainer does not run it. Forex and index CFDs close at 22:00 UTC Friday;
  T9 uses BTCUSD, which trades through the weekend.
- **L24 (2026-12-18, maintainer and orchestrator).** Maintainer, verbatim: "Otra cosa que debes notar, Gemini acaba de
  sacar su nuevo modelo Helium para tareas mecánicas me parece,  considera ese 12% que nos queda de cuota para
  evaluarlo y ver si conviene modificar los parámetros de nuestro arnés actuales.." Measured
  (`/var/tmp/tickbrew-phase1/ab/run2.sh`, `summary2.txt`): on the L17 lookup question (8 known facts)
  `gemini-helium-low` 16 s 8/8 209 words, `gemini-helium-medium` 22 s 8/8 235 words, control `gemini-4-hydrogen-low`
  16 s 8/8 126 words. On a review of the pre-fix T8b/T8c range (2131bf7..8d2ba5c, worktree removed afterwards),
  `gemini-helium-high` took 110 s and about 2% of the 5-hour pool; it found 4 of Neon's 7 findings: the reused close
  command_id, submit/close id confusion, Gateway idempotency and the CLI exit code. It graded the two blockers as
  majors and missed the blank position_id engine panic (blocker) and the misplaced doc comment. Decision: no harness
  change. Scout and digest stay on Hydrogen low (same accuracy and speed, shorter answers that cost fewer Claude
  tokens to read); review stays on Neon high. Not measured yet: Helium as the boilerplate writer (now Hydrogen
  medium) and as the verifier (now Hydrogen high); try it on the next fully specified boilerplate unit.
- **L25 (2026-12-19, orchestrator).** Verifier recheck of S2/S13 (base `cb5aace`), run on Hydrogen high (171 s) and
  on Helium high (128 s) to evaluate Helium as the verifier: both S2 PASS; both left S13 NOT VERIFIED for missing
  evidence only (unit suites, `tickbrew-engine --test ctrader`, T9) and proposed overlapping regression probes
  (partial-fill close, `MarketRange` close, `not_owned` end to end, Gateway vs engine in-flight close states). The
  extra evidence passed: proto 47/0, engine lib 39/0, gateway lib 65/0, `tickbrew --bin tickbrew` 7/0 (the crate has
  no `--lib`), progress_inventory 11/0, engine ctrader 13/0; execution_client 40/0, session 39/0, protocol 82/0,
  e2e 47/0, cli 47/0. The maintainer updated the system to Rust 1.100.1 (Fedora) during the session: every artifact
  was rebuilt on it; `cargo fmt --all --check` and the CI clippy command pass. Confirmed doc findings fixed: the
  positions `state` bullet sat under `<account>/positions/<position_id>`; single-order `watch` was undocumented; the
  CLI section omitted `close` (generated UUID, followed at its closing order, `refused` exits `6`); S1 still listed the
  demo-only close as out of scope. Still open for a writer: CLI help says "one order (read only)".
  T9 run 1 (BTCUSD, 03:55-04:14 UTC, `/var/tmp/tickbrew-phase1/t9/out-20261219T0353/`). Before the run the script was
  hardened: cleanup after S9 (balance about 1000 USD), S10 triggers at `d`, a wait until both restored S10 orders log
  `OrderReleased` (the restarted Gateway cannot see or cancel them), engine stopped first and Valkey left up until the
  account was checked. Account before and after, read with `ctrader-probe` without `--trade`: 0 positions, 0 orders.
  S7: BTCUSD did not reach the triggers in 180 s, the three Local orders stayed `emulated` and were canceled (S7
  release was verified in T7). S9: the crossed Local stop was released at once and filled. S8: held orders stayed
  `emulated` through the data cut and the link cut; a crossed stop submitted during the data cut filled; one submitted
  during the link cut was denied locally ("the cTrader execution client is not connected"). S10: both orders restored
  from Valkey were released after the restart (`O-20261219-000011`, `-000012`). S13 FAILED: cTrader closed all four
  positions (deal offsets in `probe-after.jsonl`), but every TickBrew closing order stayed `submitted` with no fill,
  and the Gateway still showed position 55733426 `open` 63 s after its close, so the run exited 1. The engine log
  shows cTrader's closing order arriving as an external order (`Created external order tb-14 (36641599) ...
  [ACCEPTED]`, then `Reconciling fill for tb-14`) instead of matching the pending close `O-20261219-000005`.
  Hypothesis, not measured: the adapter matches a pending close by `order.positionId` of the execution event
  (`execution.rs` `tracked_events`, `is_close_position_order`), the scripted tests set it, and the real event may
  carry it only in `position.positionId` (what the T3 probe recorded) or differ in another matched field. Next: T10.
- **L26 (2026-12-19, orchestrator).** T10a `4ffdd28` (agy `write.sh`; the boilerplate writer on
  `gemini-helium-medium` stopped after 9 s because `boilerplate.sh` allows no commands and the prompt asked for
  RED/GREEN, so Helium as boilerplate writer is still not measured): the probe's execution answers carry the order
  fields the close matcher reads (probe tests 1 + 8 + 22 + 11 passed). Measured on demo 49906084 with
  `ctrader-probe --account 49906084 --symbol BTCUSD --trade --stops-beyond-market` (`/var/tmp/tickbrew-phase1/t10/`;
  account 0 positions, 0 orders before and after; `left_open` empty): for all 4 closes, the closing order's ORDER_ACCEPTED
  and ORDER_FILLED carry `clientOrderId` equal to the `clientMsgId` of the `ProtoOAClosePositionReq` (`probe-35`,
  `probe-37`, `probe-41`, `probe-44`), `closingOrder: true`, `orderType: MARKET`, `isStopOut: null`, and
  `order.positionId` equal to the position. Root cause of the T9 failure: TickBrew's session names requests `tb-N`, so
  the closing order arrived with `clientOrderId: "tb-14"` and `is_close_position_order` refuses any closing order with
  a client order id; the scripted tests built closing orders without one. The positionId hypothesis of L25 was wrong.
  Fix (T10b, prompt `/var/tmp/tickbrew-phase1/prompts/t10b.md`): the session gains `request_with_id`, and the adapter
  sends the close with the close order's `client_order_id` as `clientMsgId`, so cTrader echoes it and the existing
  `c:` lookup matches; the `p:` fallback and the refusal of foreign client order ids stay. Same run, recorded for S4:
  new buy and sell stops beyond the market were accepted and filled at once; an amended stop beyond the market was
  replaced and filled; a position stop loss amended beyond the market was refused with `TRADING_BAD_STOPS`.
- **L27 (2026-12-19, orchestrator).** T10 closed. Neon review of T10a-T10b (`/var/tmp/tickbrew-phase1/review-t10.md`):
  NO BLOCKERS, 2 majors (a dropped `request_with_id` future released its reserved id, so it could be sent again with
  an unknown outcome; a `tb-` close client order id ended `rejected` instead of `denied`), fixed in `477084e` by agy
  with RED observed; recheck 2/2 FIXED, NO BLOCKERS. Orchestrator checks at `477084e`: session 44/0, execution_client
  42/0, engine ctrader 13/0, e2e 47/0, fault-switches 103/0, fmt and CI clippy clean. T9 run 2 (BTCUSD, 04:42-05:07
  UTC, `/var/tmp/tickbrew-phase1/t9/out-20261219T0442/`): exit 0, nothing left; account 0 positions, 0 orders before
  and after by `ctrader-probe`; all three TickBrew closing orders reached `filled` with their price; no external order
  after the restart (the 16 at the first start are the startup reconciliation of the probe's historical orders). S7:
  triggers not reached again (quiet market; verified in T7). S8 and S9 as in run 1. S10: `O-20261219-000011` and
  `-000012` were restored from Valkey after the restart (`Emulating`); `-000012` was released, `-000011` did not reach its
  trigger in 900 s and died with the engine, which the script stops first. Independent verifier rerun of S2/S13 with
  that evidence (base `cb5aace`): Hydrogen high 204 s and Helium high 107 s, both S2 PASS and S13 PASS
  (`/var/tmp/tickbrew-phase1/verify2-*.md`); inventory rows for closing positions set to verified. On both verifier
  passes Helium matched Hydrogen's verdicts in about half the time; its findings overlapped Hydrogen's. Feature-close CLI
  check run by the orchestrator (L23) on the local simulator: 34 checks, all as the contract says, recorded in
  `docs/cli-phase1-check.md`; it found the help calling one order "read only", fixed in `d6db324` (T10c: the agy
  Claude quota ran out after the RED assertion, about 159 h to reset; finished on `tickbrew-writer`). Follow-ups, not
  blocking: the Gateway does not block a second close while a closing order is `partially_filled` (the engine refuses
  it, leaving a `refused` record); the Valkey restart test passes when `TICKBREW_TEST_VALKEY` is unset instead of being
  ignored; the verifiers' regression probes (partial-fill close, `MarketRange` close, `not_owned` end to end). Open for
  the maintainer: the T7 maintainer session (S12) and publishing the branch.
- **L28 (2026-12-19, maintainer choices, verbatim).** Publishing: "Push y PRs stacked-to-main (Recomendado)". Maintainer
  test session (S12): "Sin sesión; cierro la fase así (Recomendado)", with the note: "Dame un resumen al cierre de la
  fase de que fue lo que hiciste, de que es capáz con esto ya TickBrew en su SIM y con cTrader y que es lo que le hace
  falta en base a su proyección en función operativa." Verifier: "Helium high por defecto (Recomendado)":
  `tools/agy/verify.sh` defaults to `gemini-helium-high` and CLAUDE.md rule 7 says so; escalation to Neon is unchanged.
  T7 closes without a maintainer session; the phase summary goes to the maintainer in the chat.
- **L29 (2026-12-19, orchestrator).** Published as a stacked-to-main chain (L28), one honest slicing pass by work unit
  over contiguous commit ranges from `7129c0b`; changed lines per PR (additions plus deletions): #45
  `phase1/01-contracts` to `838fdfc` (240), #46 `02-probe-stops` to `582fa9f` (1141), #47 `03-ctrader-orders` to
  `0ee04b5` (1769), #48 `04-cache-database` to `1f51fa1` (1123), #49 `05-harness-verifier` to `5d886bd` (214), #50
  `06-local-custody` to `74d619f` (1259), #51 `07-fault-switches` to `2ca1f83` (1373), #52 `08-demo-runs` to `016cb7d`
  (229), #53 `09-close-position-core` to `ccbf1d6` (1087), #54 `10-close-position-gateway` to `c6630e6` (1625), #55
  `11-real-close-match` to the end of this branch (903 plus this entry). Eight slices exceed 400 lines; each is one
  behavior with its tests and docs, so their bodies recommend `size:exception`. Merge in order; GitHub retargets the
  next PR to `main` after each merge (the repository merges with merge commits). Phase 1 is complete.
