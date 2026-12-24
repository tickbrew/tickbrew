# Phase 2: panic close (CLX) and netting over hedging, on the simulator and demo 49906084 only

Objective: the panic close (CLX) in the engine, the cTrader adapter, the simulator, the Gateway and the CLI, and the
per-account position virtualization settings with netting over hedging first, plus the phase 1 follow-ups. Branch:
`feat/phase2-clx-netting` from `main` `034dbc9`. Delivery: `ask-on-risk`. Test runner: `cargo test`
(`CARGO_BUILD_JOBS=2`).

## Specs

- **S1 — Origin and scope.** VISION.md § Product principles ("Native by default, virtualized on request", "Panic
  close everywhere") and § Next phases, phase 2. Maintainer requests, verbatim, in L1 and L2.
  - Not in scope (later phase 2 features): the egui-charts client and its CLX button and shortcut, the chart's
    virtual position and breakeven line, brackets, the crossed-stop policy for users, custody and portfolio
    overlays, the workspace with bars, automated control of the client, the campaign ledger (§ "Show positions as
    each source reports them"), connectors other than cTrader and the NautilusTrader simulator, and the upstream
    proposal to NautilusTrader (VISION § Future directions).
- **S2 — Safety invariants** (phase 1 S2 still holds; each is a test; unchanged ones keep their tests). Maintainer,
  verbatim: "Solo la cuenta demo 49906084; tocar una cuenta real es una falla de seguridad." and "Lo que abras en
  una cuenta agena al simulador local, siempre debe cerrarse antes de cualquier continuidad por seguridad."
  - The session still connects only to the demo endpoint, requires `environment = "demo"` and refuses accounts
    lists with an `isLive` account. Its request allow-list grows only by what a task here names; enabling
    `ProtoOAAmendPositionSLTPReq` (stops of a virtual position at the venue, VISION) is a separate reviewed security
    change, not part of this feature unless the maintainer adds it.
  - A request whose answer is lost is reported as unknown and never resent, CLX included.
  - Every demo run reads positions and orders before and after; anything left from the run is closed at once or
    reported first.
- **S3 — Measurement before design** (raw, through `ctrader-probe`, demo only). VISION, verbatim: "Whether adding to
  an existing position on a hedging account is possible, or every entry opens its own `position_id`, is measured
  on the demo before it is designed."
  - Same-side `ProtoOANewOrderReq` (market, minimum volume) carrying the `positionId` of an open position on the
    hedging demo: record whether cTrader adds volume to that position, opens a new position, or rejects (execution
    type, error code, description, resulting positions).
  - Partial `ProtoOAClosePositionReq(volume)` on a position with more than the minimum volume: record the
    resulting volume, the closing order fields and the deal.
  - The probe opens only minimum-volume positions, closes every position it opened, and reports anything it could
    not close as unknown. Results go to `docs/` and the Log.
- **S4 — CLX in the engine.** VISION, verbatim: "closes every open position and cancels every working order of an
  account, or of all accounts the user may trade" and "It acts on everything the connector reports while it is
  online: positions and orders opened outside TickBrew and orders held by the engine's `OrderEmulator` are
  included; virtual positions are closed through their real positions." Maintainer, verbatim (L1b): "Esta
  directiva si o si debe cerrar cualquier posición que este virtualizada o reportada por el broker mientras esté
  en linea."
  - CLX is an explicit user action: the phase 1 `not_owned` refusal of a single close does not apply to it.
  - Working orders are canceled before positions are closed, so no stop or limit fills against a close.
  - "Each close and cancel is reported with its outcome. An unknown outcome stays visible and is never resent
    automatically. When a connector is offline, its positions are shown as not closed."
  - On a hedging cTrader account each real position closes with `ProtoOAClosePositionReq` (phase 1 close path); on
    the simulator through NautilusTrader's own close.
- **S5 — CLX in the Gateway.** One `exec` operation at the account path (one account) and one for every account the
  caller may trade (`execute` right; today the caller's own accounts, since `execute` cannot be granted on
  accounts). Authorization runs before dispatch as for every `exec`. The reply lists every position and order with
  its outcome (`closed`, `canceled`, `rejected` with the venue's reason, `unknown`, `not_closed` for an offline
  connector). `docs/gateway-api-v1.md` documents it.
- **S6 — CLX in the CLI.** A command for one account and for all accounts. VISION, verbatim: "It asks for
  confirmation unless the user turned warnings off." Until the warnings setting exists (S8) the CLI asks for
  confirmation unless the user passes an explicit flag; output is structured (JSON lines) like the other commands.
  Help text and docs updated. Since L32 the CLI skips the question only when the account's `warnings_confirm` is
  `off` (it was `warnings` in T6).
- **S7 — Position virtualization settings, server-side, per account.** Maintainer choice (L2), verbatim: "Servidor,
  por cuenta (Recomendado)". Contract: `docs/virtualization-settings.md` (T2), the reference for keys, values,
  defaults, the `<account>/settings` resource (`read`/`watch`; owner-only `exec {"op":"set"}`, validated as a whole)
  and persistence across a restart. Keys and defaults (native by default): `position_mode` `raw`; `netting_entries`
  `add_to_first`; `reduction_order` `fifo`; `reversal` `off`; `warnings_popup` `on`; `warnings_confirm` `on`;
  `virtual_stops` `emulated`; `external_positions` `apart`. A setting a connector cannot honor is refused with a
  reason.
  - Warnings (L32, maintainer note verbatim there): `warnings` (T6) splits into `warnings_popup` (clients show
    warnings as pop-ups) and `warnings_confirm` (clients stop and ask for confirmation before an execution and before
    CLX), both `on` by default. Not in this feature, recorded in VISION: the master warnings log that records every
    warning whatever these settings say, the pop-ups themselves (egui client), and presetting them in the
    installation interview.
  - Maintainer choices (L8), verbatim: "Setting: sumar o separar (Recomendado)" and "Emulados ahora, broker después
    (Recomendado)": `virtual_stops = venue` is defined and refused in this feature; enabling
    `ProtoOAAmendPositionSLTPReq` is a separate reviewed task.
  - Not in scope (L8 note, recorded in VISION): connector-native cTrader settings (rescue stop at the broker for a
    lost link; loss limits per instrument for a campaign, session, day or week).
- **S8 — Netting over hedging: where it lives.** Maintainer choice (L2), verbatim: "Capa TickBrew sobre HEDGING
  (Recomendado)". NautilusTrader keeps the account in HEDGING with the real positions, so its reconciliation of the
  venue's positions is unchanged. The engine derives the virtual position (quantity, average price, the portfolio's
  live value) from the real positions; nothing in it fabricates an order or position state.
- **S9 — Netting over hedging: execution** (contract § "Behavior with `position_mode = netting`"; S3 result: on
  cTrader a same-side order with `positionId` adds to that position, a partial `ProtoOAClosePositionReq` reduces it).
  - Same-side entry: `add_to_first` sends the oldest joined real position's id; `one_per_entry` sends none.
  - Opposite intent up to the virtual quantity: never an opposite order; closes by id in `reduction_order`, fully or
    partially, until the quantity is covered.
  - Beyond the virtual quantity: `reversal = off` cuts it down to a close and says so; `reversal = on` closes first
    and opens the excess only after every close is confirmed; a failed or unknown close stops the reversal, nothing
    is resent.
  - Independent stops and limits of the virtual position are `OrderEmulator` orders; a trigger executes as an
    opposite intent (closes). Unknown outcomes stay visible on the virtual and the real position.
  - Maintainer choice (L32), verbatim: "Todas locales, evaluadas al disparo (Recomendado)": with `netting` every
    limit and stop order is held by the `OrderEmulator` and, when it triggers, becomes an intent evaluated against
    the virtual position of that moment (close, add or reverse); a limit then executes at market; `stop_limit` is
    refused with a reason.
  - Maintainer choice (L32), verbatim: "Rechazar hasta cerrar un lado (Recomendado)", with the note there and
    "Soporte de servidor ahora (Recomendado)": when the joined real positions of an instrument are on both sides, the
    virtual position is `mixed` with a per-side breakdown (quantity, average price, live unrealized PnL); a new order
    of that instrument is refused with `mixed_position`; `keep` with a side closes every joined position of the other
    side; closing the virtual position and CLX still work. The pop-up is the egui client's (later).
  - Measured (L72, L74): an add at another price yields the volume-weighted average that NautilusTrader computes. A
    partial close does **not** keep cTrader's price: it removes the first volume first, so after an add the broker's entry
    price and the engine's weighted average differ until the position closes.
    Both are shown (L77): the broker's on each real position, the weighted one on the virtual position.
  - Implementation contract: `docs/netting-execution.md` (L33).
- **S10 — Gateway representation of the virtual position.** With `netting`, `<account>/positions` lists the virtual
  positions (`virtual: true`, with the joined real position ids) and external positions kept `apart`; the broker's
  positions stay readable at `<account>/raw_positions`. `close` on a virtual position closes its joined real
  positions. With `raw`, phase 1 behavior is unchanged (tested). A virtual position carries its live unrealized PnL
  (S8) and, when `mixed`, the per-side breakdown and the `keep` operation (S9, L32).
- **S11 — Phase 1 follow-ups.**
  - (a) The Gateway refuses a second close while one is `partially_filled`.
  - (b) The Valkey restart test reports a skip when `TICKBREW_TEST_VALKEY` is unset instead of passing silently.
  - (c) `tickbrew serve` can set `cache_database`.
  - (d) The `tickbrew` binary forwards the fault switches.
  - (e) The Gateway keeps orders the engine restored after a restart.
  - (f) The phase 1 verifier's regression probes become tests.
- **S12 — Inventory and docs.** `docs/progress/features.csv` rows for CLX and netting virtualization move from
  `missing` as tasks close; the Gateway, CLI and contract docs are updated with each operation.
- **S13 — Catching up after a lost link (L77).** After a cTrader reconnect the engine takes from the venue what happened while
  the link was down, orders, fills and positions, without resending anything; a panic close never reports success for an
  account that has not caught up. Contract: `docs/reconnect-reconciliation.md`. Assumption (orchestrator): events the
  adapter lost by falling behind the session (`Lagged`) are the same case.

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T1 | S2, S3 | writer `tickbrew-writer` (agy Claude quota spent until about 2026-12-25) extends `tickbrew-ctrader-probe`; orchestrator runs it on demo 49906084 with before/after state; Risk: item 2 (probe sends orders on the demo) | done: Neon 3 blockers + 2 majors + 2 minors fixed, recheck 5/5 FIXED, the recheck's new blocker fixed (L7); demo run L7: same-side add with `positionId` grows the position | `77d2ffe`, `09e8d99`, `cd90cbe` |
| T2 | S7, S9, S10 | orchestrator: Quantower comparison (research), settings design contract in `docs/`, rewrite S9/S10 with S3's results; Risk: none (docs) | done (L8): `docs/virtualization-settings.md`, S7, S9, S10 rewritten | `7c50a76` |
| T3 | S4 | writer: `tickbrew-proto` messages plus `tickbrew-engine` CLX (cancel all, then close all, per account and for all accounts; adapter and simulator paths); Risk: item 2 (CLX bypasses the single-close ownership guard) → verifier | done, verified (L16, L18) | `0b68201`, `9f7e122`, `f0e15ed`, `588e37d` |
| T4 | S5, S6 | writer after T3: `tickbrew-gateway` exec operations plus `tickbrew` CLI command and docs; Risk: item 2 (authorization of new exec operations) → verifier | done, verified (L17, L18) | `790dbf2`, `174860b`, `a183cdb`, `7f84ee7` |
| T5 | S2, S4-S6 | orchestrator: CLX on the simulator and on demo 49906084 (positions and orders opened by the run, plus one external position opened from the cTrader app by the maintainer if they choose), before/after state | done (L20): simulator and demo PASS, account clean before and after | L20 record |
| T6 | S7 | orchestrator: storage and wire contract (L25); writer units on Codex `gpt-6.1-sol`, one after another: T6a `tickbrew-proto` + `tickbrew-engine` (`account_settings`, `set_account_settings`, `--settings-file`, validation, atomic save, lock; Risk: none), T6b `tickbrew-gateway` + `tickbrew` serve/e2e (`<account>/settings` read/watch, owner-only `set` in the shared command-id registry, `--state-dir`, every existing serve test harness given its own `--state-dir`; Risk: item 2, owner-only guard → verifier), T6c `tickbrew` CLI (`exec` exit codes of a settings `set`, `clx` honors `warnings = off` for one account, help and docs; Risk: none) | contract written (L25), corrected after Neon (L27); T6a done and reviewed (L28, L29); T6b done, reviewed and rechecked (L29, L30); T6c done and reviewed (L29, L30); feature verifier: S6, S7 PASS (L31); four minors queued as follow-ups (L31) | `0d1e08c`, `0b1cd96`, `702de75`, `93f78a7`, `a5b3680`, `504240a`, `a0015a7`, `e7a1e83`, `e6b98f9` |
| T7 | S6-S10 | orchestrator: implementation contract `docs/netting-execution.md` (L33), Neon and Fable 5.2 reviews; writer units on Codex `gpt-6.1-sol`, one after another, per the contract's § Units: T7a warnings split (Risk: none), T7b cTrader adapter (Risk: item 1), T7c settings to the node and virtual position (Risk: none), T7d netting algorithm and market intents (Risk: items 1, 4), T7e pending orders (Risk: items 1, 4), T7f Gateway and CLI (Risk: item 2); T7g orchestrator simulator and demo run (Risk: item 1) | contract written (L33), Fable pass failed (L34), Neon reviewed and revised twice (L35, L37); T7a done (L36); T7b done, Neon reviewed, review batch landed (L38, L39); T7c split in T7c1 and T7c2 (L40): T7c1 done, reviewed, batch landed (L41, L42); T7c2 done, reviewed, batch landed (L42, L43, L46); T7d split in T7d1 and T7d2 (L42): T7d1 done, reviewed, batch landed (L44, L45, L47), reopened and fixed: panic close against a waiting reversal (L48, L50); T7d2 done, reviewed, batch landed (L49, L51, L62, L63); T7e split in T7e1 and T7e2 (L46): T7e1 done, reviewed, batch landed (L54, L56, L62, L63), T7e2 landed, reviewed, batch landed, last blockers fixed and rechecked (L64, L66, L68-L71); T7f split in T7f1 and T7f2 (L49): T7f1 landed, reviewed, both batches landed (L53, L55, L57, L62, L63), T7f2 landed (L65); T7g simulator PASS (L65, L71), demo PASS 9/9 (L52, L72); **T7 closed** | `c4bf657`, `2b89084`, `c171095`, `f417882`, `70414b0`, `987a013`, `5147b82`, `0054bde`, `02298dc`, `5579247`, `9c0af52`, `d05687a`, `88cb085`, `cf6d53d`, `d0aaa3b`, `248268f`, `b65765a`, `4ce444d`, `be184bc`, `e0406c0`, `6d75209`, `bc2aa9f`, `58c48b3`, `72e4b93` |
| T8 | S11 | writer: (a)-(f) in units of one or two crates; Risk: (a) item 2 (close guard) | (b)-(d) done (L15, Codex `gpt-6.2-sol`, Risk: none); (f) done (L19, L22; Codex `gpt-6.1-sol` CLI, `gpt-6.2-sol` Gateway and engine; Risk: none); (a) done, verified (L23, L26; Risk: item 2); (e) done, verified (L24, L26; Risk: item 1 escalated); follow-up tests `fa3369a` (L25), verifier follow-ups done (L67) | `114a62c`, `411bb23`, `bd94a6c`, `9f7a8f0`, `ceb0660`, `a2728c7`, `e0481b8`, `47cf183`, `8862d17`, `dbc4b7c`, `cec1ece`, `fa3369a`, `2847102` |
| T10 | S7, S9 (L58, L59) | orchestrator: design of the per-account authority setting (maximum authority by default), shown to the maintainer before any code; then writer units; Risk: items 1 and 2 | design approved (L73): `docs/account-authority.md`; T10a done (L74, L75); T10b, T10c, T10d landed and reviewed (L80, L84, L85, L86); done, verified (L96) | `9fbd55c`, `df8bdff`, `5c5e4c5`, `072b0be`, `304b594`, `eaedf7a`, `9fc97a0`, `dcc86f3`, `6fcfcea`, `3b8b492`, `16326e9` |
| T12 | S8, S9, S10 (L77) | writer on Codex: the broker's own entry price beside the weighted average (adapter, proto, engine); the Gateway shows it with T10c; Risk: none | engine side landed (L81); Neon with T10c | `27e3d8c` |
| T11 | S2, S4, S13 (L77) | orchestrator: design `docs/reconnect-reconciliation.md`, Neon review before code; writer units T11a1 (adapter), T11a2 and T11b (engine), T11c (Gateway, CLI); Risk: items 1, 2, 4 | design reviewed twice (L78, L79); T11a1 landed and corrected twice, corrected a third time (L87, L88, L90, L91); T11a2 landed, reviewed and corrected (L92, L94); T11b and T11c landed and reviewed (L94), done, verified (L95, L96); T11d, T11e, T11f1 and T11f2 landed and reviewed (L100, L102, L103); run on the demo PASS (L104) | `68d6e1a`, `ce706d0`, `6cba05c`, `7b8b510`, `3c246c3`, `5dfb87b`, `59f95cc`, `0b8c3bf`, `467dda2`, `db4fde5`, `c5bdba7`, `22912e5`, `c9e6cda`, `6ba12b8`, `5258abf`, `6a3e5e9`, `5c997b3`, `3b53312`, `e1eace6`, `413a4dc`, `61b0b58`, `7199f92` |
| T9 | S1-S13 | orchestrator: Neon cross reviews per slice, one independent verifier for the units naming a high-risk item, maintainer test session (CLI and Gateway), inventory | reviews, verifier and inventory done (L96); maintainer session done (L98); published and merged (L106); done | |

Route evidence: every code unit goes to a writer (CLAUDE.md rule 3); one Claude writer at a time on the Pro quota
(rule 9), so T3, T4, T6, T7 and T8 run one after another. Forecast: about 2000 authored changed lines (T1 about 250,
T3 about 450, T4 about 350, T6 about 300, T7 about 500, T8 about 250, docs about 150): above 400, the delivery
strategy applies when the maintainer asks to publish.

## Log

- **L1 (maintainer requests, verbatim).**
  - L1a (2026-12-18): "Excelente!  Vamos muy bien, esta fase en práctica fue la operatividad del core con el
    simulador y el primer adaptador (cTrader).   Las capacidades de los stops que habiamos platicado ya están
    aparentemente soportadas por el engine de TickBrew, la idea es que el usuario pueda seleccionar por sus propios
    settings si opera de modo "RAW" tal como el adaptador pasa y limita sus ordenes en su servidor/exchange o si
    TickBrew se encarga de "Emular" un cierto comportamiento no importando la verdaded del lado del adaptador.,
    ejemplo: La mayoriá de CFD providers bajo cTrader corren sus cuentas por default en modo Hedging, si el usuario
    de TickBrew elige que la virtualización operativa sea modo "Netting", allí es donde TickBrew hará la magia de
    mostrar o no las posiciones reales o RAW reportadas por el adaptador o simplemente esconderlas y simular en el
    gráfico la posición virtual "Netting" en función al reporte del valor en tiempo real reportado por el
    portafolio. (Lo que ya habiamos comentado y dejado claro en VISION).  Este tipo de feature le ayudaría a un
    scalping discrecional sobre el gráfico de no cargarlo con cada positioin_Id reporado por cTrader en su Hedgin
    mode y en su defecto le mostraría al usuario una sola Average Position breakeven line, emulando stops y limits
    como si fueran una "Netting" account,  si el setting del usuario permite no bloquear los stops con warnings,
    pues activariamos la función que acabamos de implementar.  Solo falta detallar en el caso de cTrader, si el
    usuario está virtualizando una netting account sobre una heading real (en el caso de nuestra demo), como
    debería tickBrew internamente tratar el position-size, si haciendo add/reduce lot sobre la primera posicion
    abierta o llevar internamente el conteo de todas las position_id' que integren la campaña.  A mi juicio usar
    add/reduce sobre la primera posicion abierta sería la opción mas limpia si se está emulando una Netting account
    sobre una Headgin Account.  Incluso de esta forma, TickBrew podria también emular a discrecionalidad selectiva
    del usuario si opera esta emulación en modo FIFO o LIFO.  En resumen:  TickBrew deberá poder virtualizar
    (emular) en su gráfico en vivo al cliente cualquier comportamiento que este le pida, mientras las limitaciones o
    extensiones del adaptador de la cuenta/exchange seleccionado lo permitan.  Si no fui explícito, por favor
    indicame en que te haría falta hacer aclaración sobre estas ideas."
  - L1b (2026-12-19): "Antes de registrar, me parece jamás platicamos sobre tener siemrpe presente en el diseño un
    CLX o cierre total de toda posición activa y/u ordenes pendientes.  El panic close en todo adaptador, sim, venue
    siempre debe estar incorporado y en el UX/UI tendrá su propia asignación, botón, etc...  Esta directiva si o si
    debe cerrar cualquier posición que este virtualizada o reportada por el broker mientras esté en linea.  Dicho
    esto, si ya no te queda duda ni exiten controversias sobre lo platicado, registra VISION y lanza el scout para el
    punto 2 o cualquier otro pendiente que tengas en cola."
- **L2 (2026-12-19, maintainer choices, verbatim).**
  - Netting location, option chosen: "Capa TickBrew sobre HEDGING (Recomendado)". Note: "Si es mas robusto que
    TickBrew desarrolle su propia implentación de "OMS NETTING", parece que es mas robusto nuestro esquema
    propuesto que el que usa actualmente NautilusTrader, no sería mala idea que tras experimentar en live con nuestro
    adaptador, propongamos lo que hicimos a los mismos desarrolladores de Nautilus en su momento con un PR para su
    propia implementación."
  - Settings location, option chosen: "Servidor, por cuenta (Recomendado)". Note: "Así es, hay que ver en que nos
    parecemos en estas settins en las que usa de forma similar terminales como QuanTower donde ellos simplemente le
    explican a su usuario el usar Brackets locales y/o las del broker., practicamente hacemos lo mismo que ellos
    aquí.."
- **L3 (2026-12-19, orchestrator).** Phase 1 PRs #45-#56 merged; merged branches (local and remote), the
  `docs/ui-radar` worktree and `/var/tmp/tickbrew-phase1` removed with the maintainer's approval. Scout (Hydrogen
  low, `/var/tmp/tickbrew-phase2/scout-a1.md`), spot-checked: `close_refusal` at
  `crates/tickbrew-engine/src/node.rs:2895` refuses `not_owned` for strategies other than `TICKBREW-001`;
  `nautilus-live-0.69.0/src/execution/manager.rs:4269` `reconcile_position_report_hedging` looks up
  `cache.position_owned(&venue_position_id)`, which a strategy OMS NETTING cache no longer holds, so the #146 idea of
  the virtual position living in NautilusTrader breaks reconciliation (hence L2). Other scout facts: the adapter
  sets `venue_position_id` only on hedged accounts (`crates/tickbrew-ctrader-adapter/src/execution.rs:265`); no
  production code sets position SL/TP at the broker; the Gateway's `exec` ops are `grant`, `revoke`, `submit`,
  `close`, `cancel`, `modify` (`crates/tickbrew-gateway/src/adapter.rs:733-757`); the engine has no close-all or
  cancel-all wrapper; the simulator is `nautilus-sandbox` per account (`node.rs:1538`). VISION § Future directions
  gains the upstream proposal (L2 note). Next: T1 writer prompt.
- **L4 (2026-12-19, orchestrator).** T1 launched on `tickbrew-writer` (prompt `/var/tmp/tickbrew-phase2/t1-prompt.md`;
  scout map of the probe `/var/tmp/tickbrew-phase2/scout-a2.md`, `positionId = 17` on `ProtoOANewOrderReq`
  confirmed in the proto). T2 research, first pass (Quantower help, "Local SL/TP",
  https://help.quantower.com/quantower/trading-panels/order-entry/order-placing-strategies/local-sl-tp): Quantower's
  local SL/TP is an order placing strategy chosen in the order entry panel before the order is placed; local orders
  are handled only on the platform side; options are stop or limit closing orders, simple SL/TP or up to 3 bracket
  tiers, closing quantity and trailing; when the platform loses the connection it deletes every local SL/TP of that
  connection permanently; Quantower recommends not mixing them with the broker's native SL/TP. Server-side brackets
  (Rithmic, CQG) are a connection capability, not documented on that page. Comparison with S7: TickBrew's emulated
  stops are NautilusTrader `OrderEmulator` orders that survive a restart through the cache database (phase 1 S5) and
  are released or kept as phase 1 measured, instead of being deleted on disconnect; the warning "act only while
  TickBrew and its venue link are up" (VISION) matches Quantower's caveat.
- **L5 (2026-12-19, orchestrator).** T1 code `77d2ffe` (`tickbrew-writer`; RED: `hedging` tests failed to compile on
  the missing option, then 1 failure for the unknown-add skip the orchestrator asked for; GREEN 1 + 8 + 22 + 7 + 11;
  clippy and fmt clean). Neon review (`/var/tmp/tickbrew-phase2/review-t1.md`): 3 blockers (error paths skip cleanup
  and the summary; an `ORDER_ACCEPTED`-only answer counts as known and lets the flow open more or close twice; an
  unknown initial reconcile still sends orders), 2 majors (cleanup treats any fill as closed; missing tests), 2
  minors (unchecked `2 * v`; `executionPrice` as f64). Spot-checked against `conn.rs` (`exchange` returns `Some` after
  the settle window with only `ORDER_ACCEPTED`; `Remote` errors propagate with `?`). One correction batch sent to the
  same writer (`/var/tmp/tickbrew-phase2/t1-fix-prompt.md`). Pre-existing (stops flow `?` after opening; `session`
  continues after an unknown reconcile) recorded, not fixed here.
- **L6 (2026-12-19, maintainer choice, verbatim).** Demo run of T1, option chosen: "Sí, corre en la demo
  (Recomendado)" for `ctrader-probe --account 49906084 --symbol BTCUSD --hedging-volume`, launched only once the Neon
  review leaves no blocker.
- **L7 (2026-12-19, orchestrator).** T1 correction batch `09e8d99` (RED 8 failures, GREEN hedging 16); Neon recheck
  (`/var/tmp/tickbrew-phase2/review-t1-recheck.md`): B1-B3, M4, M5 FIXED; one new blocker from the M4 fix: cleanup
  judged the first event of a position, so cTrader's real two-event close (`ORDER_ACCEPTED` with the position still
  open, then `ORDER_FILLED` closed) would land in `left_open` in both probe flows. Confirmed in `src/stops.rs`; fixed
  in `cd90cbe` (last event judged; RED 2 failures; GREEN 1 + 8 + 22 + 18 + 12; clippy, fmt clean; orchestrator read the
  fix). Demo run (L6 authorization): `ctrader-probe --account 49906084 --symbol BTCUSD --seconds 5 --hedging-volume`
  (`/var/tmp/tickbrew-phase2/t1-run/`), exit 0, positions and orders before and after both empty, `left_open` empty.
  S3 result: the same-side market BUY carrying `positionId` 55735306 was classified `added_to_position` (volume 1 to
  2, no new position); the partial `ProtoOAClosePositionReq(volume 1)` left it at volume 1 (closing order
  `closingOrder: true`, `MARKET`, `clientOrderId` = request `clientMsgId`); cleanup closed it (`CLOSED`). Recorded in
  `docs/ctrader-adapter-eval.md` § 15. The maintainer's "add/reduce sobre la primera posicion abierta" (L1a) is
  possible on cTrader. Next: T2 (settings contract, rewrite S9/S10).
- **L8 (2026-12-19, maintainer choices, verbatim).**
  - Entries of the virtual netting position, option chosen: "Setting: sumar o separar (Recomendado)". Note: "No
    entendí muy bien tu explicación, pero asumo que lo que me quieres decir es que si cTrader permite añadir y
    reducir lotaje sobre una misma positionID única sin necesidad de abrir otra, esto no mueve en absoluto el
    breakeven en caso de reducción como si lo haría FIFO/LIFO y no necesitamos así de hacer el recalculo del
    breakeven neto sobre el portafolio que ejecuta.  ¿Cierto..?  Si es así, sería la opción menos costosa para el
    motor de TickBrew, solo cuando tenemos multiples position_ID de las cuales derivar nuestros calculos reales PnL
    netos sobre el portafolio ejecutor, allí si TickBrew invertiría en sus propios mecanísmos."
  - Stops of the virtual position, option chosen: "Emulados ahora, broker después (Recomendado)". Note: "Recomiendo
    que TickBrew tenga una serie de settings globales para este tipo de virtualización y settings, pero que cada
    integrador tamibén cuente con settings que dependan y/o modifiquen alcances unicamente nativos al adaptador.  En
    este caso, cTrader tiene sus peculiaridades como esta, y una setting deseable podría ser que el usuario defina que
    si existe alguna desconexión, en el server viva siempre un stop de rescate para un incidente por perdida de
    comunicación.  Esto podría ir de la mano con Stops predefinidos para una campaña, sesión, día, semana, etc..
    donde el usuario predefina para cierto ticker por ejemplo, que en una campaña abierta la perdida no rebase mas
    allá de x ticks, rango o valor monetario predefinido como threshold."
  - Orchestrator answer in chat: yes for the position's own average entry price (a partial close realizes PnL and
    leaves the average unchanged, unlike FIFO/LIFO across positions; the virtual position is the real one, the
    cheapest path); the campaign breakeven (realized plus unrealized PnL at zero) still moves with each partial and
    stays the later campaign ledger. T2 closed: `docs/virtualization-settings.md` (keys, resource, behavior, Gateway
    representation, Quantower comparison); S7, S9, S10 rewritten; VISION gains "Entries" and "Settings in layers"
    (rescue stop and loss limits as cTrader-native examples). Next: T3 (CLX in the engine).
- **L9 (2026-12-19, orchestrator).** T3 launched on `tickbrew-writer` (prompt `/var/tmp/tickbrew-phase2/t3-prompt.md`;
  engine map `/var/tmp/tickbrew-phase2/scout-a3.md`). Spot-checked: `dispatch_cancel` (`node.rs:2555-2577`) routes an
  emulator-held order's cancel to the `OrderEmulator`; the engine has no link-state tracking (a cTrader connect
  failure fails startup), so `not_closed` depends on whether NautilusTrader's execution client exposes its
  connection state. Design given to the writer: `PanicClose { command_id, accounts }` with the Gateway resolving the
  accounts; per account cancel every open order, wait for terminal cancels or a deadline, then close every open
  position read fresh (no `not_owned`; no second close of one in flight); a plan message with child command ids at
  once and a summary with every outcome at the end; never resent.
- **L10 (2026-12-19, orchestrator).** T3 code `0b68201` (`tickbrew-writer`; about 1750 changed lines against a 450
  forecast: the CLX driver, plan/summary messages and 9 new tests). The writer worked in a scratch copy and needed one
  line outside its surface (`crates/tickbrew-gateway/src/config.rs`, the new `clx_deadline_ms` in an `EngineConfig`
  literal): surface extended by the orchestrator, line added by the writer. Proto RED observed; engine tests were
  written after the code, their failure shown by mutation (the writer's admission). `not_closed` comes from
  NautilusTrader's `ExecutionEngine::client_connection_status()` (cTrader disconnected path not tested). Orchestrator:
  workspace clippy clean, `cargo test --workspace` 626 passed, 0 failed. Neon review
  (`/var/tmp/tickbrew-phase2/review-t3.md`): blockers: plan/summary can exceed the 64 KiB `MAX_LINE_BYTES` frame;
  orders without a venue id or `Initialized`/`Released` not canceled before closes; a pending `stop_in_market`
  conversion can submit a market order during CLX; a netting position reopened during the cancel phase is left open;
  a `close_in_flight` race can duplicate a close or collide on `command_id`. Majors: no in-flight tracking for
  external cancels and `dispatch_cancel` signs every cancel `TICKBREW-001`; plan `child_command_id` mismatches the
  events when a client command is in flight; a vacuous test. Minor: `CancelDenied` ignored. Spot-checked
  (`MAX_LINE_BYTES` at `crates/tickbrew-proto/src/lib.rs:16`; `dispatch_cancel` strategy id). Claude quota at 26% of
  the 5-hour window; the maintainer asked to continue ("Con 26% de la cuota creo que todavía puedes seguir."): one
  correction batch on a fresh `tickbrew-writer` (`/var/tmp/tickbrew-phase2/t3-fix-prompt.md`).
- **L11 (2026-12-19, orchestrator).** T3 correction batch `9f7e122` (fresh `tickbrew-writer`, prompt
  `/var/tmp/tickbrew-phase2/t3-fix-prompt.md`): the writer confirmed and fixed all 9 Neon findings of L10; it reported
  `tickbrew-proto` 53, engine lib 52, `cache_database` 3, `ctrader` 13 and `protocol` 89 passed, clippy clean.
  Partial: finding 3 (a `Job::Canceled` already queued may still run one loop after the CLX ends); finding 8
  (`not_closed` and the connected-path CLX are not tested: the sandbox cannot hold a close in flight). Pre-existing,
  not fixed here: `Shared::forward` ignores an `encode_engine` error. The thread closed at 1% of the Claude window
  (CLAUDE.md rule 9) before the orchestrator's own checks; the next thread runs `cargo test --workspace` and clippy at
  `9f7e122`, then a Neon recheck limited to findings 1-9.
- **L12 (2026-12-19, orchestrator).** Checks at `9f7e122`: `cargo test --workspace` 638 passed, 0 failed; workspace
  clippy (`-D warnings`) clean. Neon recheck of findings 1-9 (`/var/tmp/tickbrew-phase2/review-t3-recheck.md`): 1, 2,
  4, 6, 7, 9 FIXED; 3 and 5 still failing (blockers: a `Conversion::Waiting`/`Queued` stop is not aborted when CLX
  starts and can place a market order after it ends; the `close_in_flight` check and the CLX close reservation take
  the registry lock separately, and `clx_follow_up` never checks, so duplicate closes remain); 8 partial (the
  in-flight close socket test is still vacuous; `not_closed`, reopen during cancel, `Job::Start { submit: false }`
  and `Job::Canceled` untested). New blocker from the finding 3 fix, confirmed in `node.rs`: `abort_for_panic_close`
  only marks the conversion done and leaves `record.converting = true`, so `settle` drops the CLX cancel's cause and a
  rejected CLX cancel leaves `record.cancel` stuck. Second and last correction batch for 3, 5, 8 and the new blocker on
  a fresh `tickbrew-writer` (`/var/tmp/tickbrew-phase2/t3-fix2-prompt.md`). T4 split by crate (rule 9): T4a Gateway
  plus `docs/gateway-api-v1.md` (prompt `/var/tmp/tickbrew-phase2/t4a-prompt.md`, scout map
  `/var/tmp/tickbrew-phase2/scout-t4.md`), then T4b CLI.
- **L13 (2026-12-19, maintainer proposal and choice, verbatim).** Proposal: "¿Crees que sea buena idea usar a Codex
  como escritor auxiliar en lo que se acaba su suscripción de este mes, o cambiaría mucho el estilo, sintáxis y
  capacidad del producto final si no lo hacemos con Sonnet como está definido por contrato..?  Te lo pregunto porque
  te dejaría demasiada cuota libre para orquestación y lograr mas avance, Códex no quedaría tan ocioso en un mes que
  ya se pagó y puede ser conejillo de índias para ver si cuando no lo tengamos, podamos delegarle mas tarea a algún
  modelo de Gemini.  El simil mas natural de Sonnet para execución o escritura para nuestro proyecto en Códex me
  parece sería GPT-6.2 Sol en esfuerzo "high".  Analiza mi propuesta y si es viable podemos trabjar temporalmente
  iterando entre ejecutores mientras Codex finaliza su mensualidad de pago." Option chosen: "Probar con T8 (b)-(d)
  (Recomendado)". Note: "Analiza también GPT-6.1 Sol esfuerzo high en tu test, este lo llegamos a usar antes y tenía
  muy buen rendimiento de su propia cuota.." Orchestrator: `tools/codex/write.sh` (same prompt contract as
  `tools/agy/write.sh`; `codex exec` in the workspace-write sandbox, writes confined to the worktree and the target
  directory, no network, cargo `--offline`; probe: `cargo test -p tickbrew-proto --offline` passed inside it in 22 s).
  A/B trial: T8 (b)-(d) (prompt `/var/tmp/tickbrew-phase2/codex/t8bcd-prompt.md`) written by `gpt-6.2-sol` and
  `gpt-6.1-sol` (effort high), each in its own worktree (`../tickbrew-codex62`, `../tickbrew-codex61`, sharing a
  reflink copy of the target directory), in parallel with the Sonnet T3 correction (rule 9: one writer off the Pro
  quota). Criteria: surfaces respected, honest RED/GREEN, orchestrator checks, Neon findings, report quality, time.
- **L14 (2026-12-19, maintainer, verbatim).** "Para darle libertad de sockets y accesos a codex, ¿se pueden modificar
  sus permisos..?  Si es así y tu puedes cambiarlos, te concedo el permiso para hacerlo" Trial results so far (metrics
  `/var/tmp/tickbrew-phase2/codex/metrics.md`): both Codex runs of T8 (b)-(d) stayed in their surfaces and showed RED;
  `gpt-6.2-sol` 5.6 min, 3.81 M tokens (65 k uncached input, 12.8 k output), Codex 5-hour quota +7%; `gpt-6.1-sol`
  4.75 min, 1.88 M tokens (64 k, 10.5 k), +5%; Sonnet's T3 second batch (a larger unit) 17.8 min, 4.97 M tokens
  (155 k uncached input and cache writes, 43.8 k output). The 6.2 diff is accepted (it also updated the `serve` help
  text; 6.1 wrote broader tests but missed it). Both found that the workspace-write sandbox refuses local TCP and Unix
  socket binds, so the cli, e2e and part of the gateway suites could not run. Probe: with
  `sandbox_workspace_write.network_access=true` both binds work and writes stay confined to the worktree, but outbound
  HTTPS also works (codex 0.166 cannot limit it to loopback; its `[permissions]` profiles, including a read deny list,
  are not documented for this version and a guessed schema was refused). `tools/codex/write.sh` now runs with network
  by default (`TICKBREW_CODEX_NETWORK=0` turns it off); the preamble forbids outside hosts, reading
  `~/.config/tickbrew` or credentials, broker connections and the cTrader probe. The global Codex configuration is
  unchanged.
- **L15 (2026-12-19, orchestrator).** T3 second batch `f0e15ed` (`tickbrew-writer`; RED 7 tests; engine lib 62,
  protocol 89 passed, clippy clean). Orchestrator: `cargo test --workspace` 648 passed, 0 failed; workspace clippy clean.
  Neon recheck 2 (`/var/tmp/tickbrew-phase2/review-t3-recheck2.md`): `converting` flag and duplicate closes FIXED;
  conversion abort PARTIAL: a `Job::Canceled` queued before the panic close on an offline account still places a
  market order (`clx_abort_conversions` skips `Conversion::Done`; the drain after `clx_start` uses only active runs);
  confirmed at `node.rs:2011-2016`, `3322-3326`, `3441`. Tests: `Job::Canceled` during CLX untested. The two
  correction batches are spent, so T3 is partial; the confirmed cause goes to one bounded unit T3c (new route: Codex
  `gpt-6.1-sol`, prompt `/var/tmp/tickbrew-phase2/codex/t3c-prompt.md`). T8 (b)-(d): the `gpt-6.2-sol` diff applied and
  committed `114a62c`; outside the sandbox `tickbrew-gateway` 67 + 2, `tickbrew` 8 + 47 + 47 + 21 + 11 passed,
  `cache_database` reports the Valkey test `ignored` and `--ignored` without the variable fails with its message,
  `cargo build -p tickbrew --features fault-switches` ok, clippy clean (workspace and with the feature). Risk: none
  (optional config field and an off-by-default feature).
- **L16 (2026-12-19, orchestrator).** T3c `588e37d` (Codex `gpt-6.1-sol` with network, 6.3 min; RED 4 tests:
  offline, online and finished-before-drain queued cancel steps, and a replayed step after the abort; engine lib 66
  and `protocol panic_close` 7 passed inside its sandbox): a canceled stop's queued market step is a visible
  `Conversion::MarketQueued` that `clx_abort_conversions` aborts; the drain after `clx_start` covers every account of
  the command; the abort stays `PanicAborted`. Orchestrator: `cargo test --workspace` 654 passed, 0 failed; workspace
  clippy clean. Neon recheck (`/var/tmp/tickbrew-phase2/review-t3c.md`): blocker and test gap FIXED, NO BLOCKERS. T3
  closed (code); left as recorded: the minor `PendingCancel` edge of finding 7 and the pre-existing
  `Shared::forward` issue. Inventory: engine panic close `unverified` (the verifier runs after T4). Maintainer
  (verbatim): "Excelente, si noto bastante que la cuota de Claude bajó en velocidad de consumo; nos va a ayudar mucho
  este ajuste y podemos avanzar mas con TickBrew.  En tokscale - Agentes se ve claramente que el mayor consumo
  agéntico se lo ha llevado Tickbrew Writer..   Continúa..." Next: T4a (Gateway) on Codex.
- **L17 (2026-12-19, orchestrator).** T4 split by crate (rule 9). T4a Gateway `790dbf2` (Codex `gpt-6.2-sol`, 13.5 min,
  RED 8): `exec {"op":"panic_close","command_id"}` at an account (needs `execute`) and at `adapter:/` (every account the
  caller holds `execute` on; other listing levels stay `404`); one `panic_close` to the engine; the reply waits for the
  final `clx_summary` (deadline `2 x clx_deadline_ms + 1 s`, default 21 s) and lists every action's outcome;
  `complete:false` with unanswered actions `unknown` on a missing summary or a lost link; `503` when the line was not
  queued; the serve config gained an optional `clx_deadline_ms` (used by the e2e tests). Neon
  (`/var/tmp/tickbrew-phase2/review-t4a.md`): blocker, confirmed in `orders.rs` `reserve_clx`: after the 64-reply cache
  evicted an id, a reuse by any scope ran a new panic close or poisoned the stored reply; major: `Instant + deadline`
  could panic after sending; minor: `closing_orders` leak. Fixed `174860b` (Codex `gpt-6.2-sol`, RED 8); recheck
  (`review-t4a-recheck.md`) 3/3 FIXED, NO BLOCKERS. T4b CLI `a183cdb` (Codex `gpt-6.1-sol`, 6.5 min, RED 5 plus a PTY
  check): `tickbrew clx <account>|--all [--yes]`, confirmation on a terminal, exit 7 not confirmed (nothing sent), JSON
  lines plus `clx_done`, exit 0/5/6 (5 wins), default timeout 30 s. Neon (`review-t4b.md`): blocker, confirmed in
  `commands.rs`: a stdout write error replaced exit 5 or 6 with 0 or 1; majors: help (duplicate 0, alignment, unknown
  line), missing closed-stdout and piped-yes tests; minors: docs and the query message. Fixed `7f84ee7` (Codex
  `gpt-6.1-sol`, RED 4); recheck (`review-t4b-recheck.md`) NO BLOCKERS; finding 3 partial, follow-ups (minor, test
  robustness): `clx_preserves_outcomes_when_stdout_fails` may not force `BrokenPipe` with 256 KiB pipes on 16 KiB-page
  kernels; the piped-yes test can race the child's exit 7 on `write_all`. Orchestrator: `cargo test --workspace` 684
  passed, 0 failed at `7f84ee7`; workspace clippy clean. Inventory: Gateway panic close exec and CLI `clx` added as
  `unverified`. Next: one independent verifier for T3 and T4 (Risk item 2) with executed evidence.
- **L18 (2026-12-19, orchestrator).** Independent verifier (`tools/agy/verify.sh`, Gemini Helium high, base `91c3360`,
  evidence `/var/tmp/tickbrew-phase2/verify-t3t4/`: engine lib 66, `protocol panic_close` 7, proto `clx` 4, gateway
  76 + 2, e2e `panic_close` 13, cli `clx` 7, `clx --help`, workspace summary 684 passed): S2, S4, S5, S6 and S11 (c)
  PASS, no FAIL (`/var/tmp/tickbrew-phase2/verify-t3t4.md`); S11 (b) and (d) NOT VERIFIED for missing evidence, then
  PASS on a second pass with the commands it named (`cache_database` plain and `--ignored` without the variable,
  `cargo build -p tickbrew --features fault-switches`, the feature tree, the serve unit test;
  `verify-t3t4-s11.md`). Inventory: engine panic close, Gateway panic close exec and CLI `clx` `verified`. Probes for
  writers (later units): PTY confirmation (`yes`, ` YES `, `no`, blank, EOF); anonymous and invalid-token `adapter:/`
  CLX is 401 with nothing sent; an evicted CLX id reused by `submit`/`cancel`/`modify`/`close` is 409; a
  `PendingCancel` entered between plan and send keeps the client's child id; the piped-yes test tolerates
  `BrokenPipe`; serve passes the fault-switch variables to the engine child. Maintainer choice for T5 (verbatim):
  "Sí, con posición externa (Recomendado)".
- **L19 (2026-12-20, orchestrator).** T8 (f) CLI unit (Codex `gpt-6.1-sol`, about 4 min, 1.03 M tokens, Codex 5h
  +4%; prompt and report `/var/tmp/tickbrew-phase2/codex/t8f-cli*`): tests only in `crates/tickbrew/tests/cli.rs`
  (+212 -10), inside its surfaces: PTY confirmation (`yes`, ` YES `, `no`, blank, EOF) through Python's `pty`; the
  piped-yes test tolerates only `BrokenPipe`; `clx_preserves_outcomes_when_stdout_fails` uses a preclosed pipe and
  `/dev/full` instead of a 128 KiB body, with a full-read control; `serve` passes `TICKBREW_FAULT_SWITCHES` and
  `TICKBREW_FAULT_LINK_DELAY_SECS` to the engine child (`/proc` environment, Linux, feature-gated). No RED: the
  probes passed on the base (no production defect). Orchestrator at `411bb23`: `cargo test --workspace` 685 passed,
  0 failed; `cli --features fault-switches` 56 passed; workspace clippy `-D warnings` clean
  (`/var/tmp/tickbrew-phase2/t8f-suite.log`). Neon (`/var/tmp/tickbrew-phase2/review-t8f-cli.md`): NO BLOCKERS; major, confirmed (`serve.rs` does not touch the
  child's environment): the serve test is gated on `fault-switches`, so CI never runs it; minors: the PTY test does not
  wait for the position to open, `python3` `unwrap`, `/proc` children loop can hit `NotFound`; pre-existing:
  `/dev/full` without a Linux gate, the final `clx_done` write failure is not exercised. Correction batch on Codex
  `gpt-6.1-sol` (`t8f-cli-fix-prompt.md`). `tools/codex/write.sh` fixed: without `CARGO_TARGET_DIR` the preamble's
  `$( [[ -n ... ]] && echo ...)` returned 1 under `set -e` and the script exited 1 silently; now `${VAR:+...}`.
- **L20 (2026-12-20, orchestrator).** T5 with the maintainer's choice "Sí, con posición externa (Recomendado)",
  confirmed again in this thread ("Sí, procede (Recomendado)"). Logs `/var/tmp/tickbrew-phase2/t5/sim-run.log` and
  `demo-run.log`; config outside the repository (mode 600, credentials path only). Simulator (SIM-001 hedging, SYN):
  3 market positions (2 long, 1 short), 1 venue limit, 1 local-custody limit; `tickbrew clx <account>` with stdin not a
  terminal exit 7, nothing sent; `clx --yes` exit 0, 2 `canceled` then 3 `closed`, `complete: true`; after: 3
  positions `closed` flat, both limits `canceled`, 3 closing market orders `filled`; `clx --yes --all` on the empty
  account exit 0, `counts: {}`, `complete: true`. Demo 49906084 (login 10161651, BTCUSD, 2026-12-20 15:39-15:42
  UTC): before, no open position and no order; the maintainer opened one external position from the cTrader app
  (55737103, short 0.01; asked for a buy, opened a sell, which does not change the test); through the Gateway one
  market buy 0.01 (55737104, filled) and one buy limit at 70% of the bid (guarded: abort without a bid or out of range;
  `accepted`); `clx --yes` exit 0: the limit `canceled`, then 55737103 and 55737104 `closed`, `complete: true`;
  after, no open position and no working order, equal to the state before. Engine log: 30 errors "deal ... was left
  out of the reconciliation: symbol 1 is not a configured instrument" for historical deals of earlier runs (the config
  loads only BTCUSD), no other error or warning. Observation: an `exec` submit returned exit 0 with the order still
  `submitted` (the contract follows it only until it leaves `forwarded`/`received`), and it was `filled` or `accepted`
  seconds later. Session stopped; no TickBrew process left.
- **L21 (2026-12-20, maintainer choice and note, verbatim).** Question: which Codex model is the auxiliary writer's
  default. Choice: "6.1 por defecto (Recomendado)". Note: "Usa 6.1, no hay razón de seguir evaluando 6.2 dado que
  Codex no nos servirá mas al acabar su ciclo de suscripción mensual.  Cuando este termine, lo recomendable será mas
  bien evaluar como podemos usar Gemini (agy) para intercalar trabajos de escritura/revisión.  A mi entender
  tendriamos que desarrollar un modelo en el que cuando a Claude le toque ser el escritor, Gemini sea el revisor y
  cuando Gemini escriba (tendremos que evaluar que modelo y esfuerzo nos conviene en su propio entorno agy) sea Claude
  el revisor., pero este flujo de trabajo lo evaluaremos hasta que ya no tengamos a Codex de soporte." Orchestrator:
  `tools/codex/write.sh` defaults to `gpt-6.1-sol`; `CLAUDE.md` role chain updated (6.2 only when a 6.1 unit fails).
  Figures (`/var/tmp/tickbrew-phase2/codex/metrics.md`): per changed line the two models are equal on large units;
  6.1's floor per run is about 0.8-1 M tokens against 3-5 M for 6.2, which dominates small units. The writer/reviewer
  alternation (Claude writes and Gemini reviews; Gemini writes and Claude reviews) is deferred until Codex ends.
- **L22 (2026-12-20, orchestrator).** T8 (f) closed. CLI correction batch `bd94a6c` (Codex `gpt-6.1-sol`, 0.95 M
  tokens): the serve environment test runs without `fault-switches` (RED: 0 tests listed without the feature), the
  PTY test waits for the open position, `python3` `expect`, `children_of`. Gateway and engine unit `9f7a8f0` (Codex
  `gpt-6.2-sol`, 4.99 M tokens, launched before L21): e2e `panic_close_requires_authentication_at_root_and_account`
  (401 at `adapter:/` and the account path, no token and invalid token, nothing sent) and
  `panic_close_evicted_id_conflicts_with_every_order_command` (65 CLX runs evict the id; `submit`, `cancel`,
  `modify`, `close` in other letter cases are 409, nothing sent) passed on the base; engine fix, RED "left: clx.1,
  right: client-cancel": in `clx_send_cancels` the `PendingCancel` branch now adopts the registry's recorded client
  cancel id (announced, `adopted`), and without one keeps its own child id. Risk: none (reporting of an adopted id;
  no send path changes). Orchestrator at `9f7a8f0`: workspace 690 passed, 0 failed; cli `fault-switches` 56 passed;
  clippy `-D warnings` clean (`t8f-gw-suite.log`). Neon `review-t8f-gw.md`: NO BLOCKERS, no findings; recheck
  `review-t8f-cli-recheck.md`: 4/4 FIXED, NO BLOCKERS. T8 (e) mapped (`scout-t8ae.md`): on reconnect the engine
  replays account updates, balances and positions after `hello` but no orders, and the Gateway drops order events
  whose `command_id` it does not know (`orders.rs` `apply_engine_with_close`), so restored orders are invisible:
  it needs a protocol design (orchestrator) before a writer. T8 (a) launched on Codex `gpt-6.1-sol`
  (`t8a-prompt.md`): a close is in flight while another closing order is neither terminal nor `unknown`.
- **L23 (2026-12-20, orchestrator).** T8 (a) `ceb0660` (Codex `gpt-6.1-sol`, 0.77 M tokens; RED unit "a close in
  PartiallyFilled must reserve the position", e2e `(202, None)` against `(409, Some("conflict"))`): a close is in
  flight while another closing order of the same account and position is neither terminal nor `unknown`
  (`State::is_working`); `unknown` allows a manual retry; `docs/gateway-api-v1.md` updated. Orchestrator: workspace
  692 passed, 0 failed; clippy clean (`t8a-suite.log`). Neon (`review-t8a.md`): no defect in the guard. Risk: item 2
  → the feature's independent verifier. T8 (e): contract `a2728c7` (`docs/protocol-v1.md` § Restored orders and
  § `order_snapshot`, `docs/gateway-api-v1.md` restored orders): the engine tags each order it creates with
  NautilusTrader tags (NautilusTrader 0.69's Redis cache saves `OrderInitialized` with its tags and restores the
  order from it), rebuilds its order table at startup from them, and announces open orders with `order_snapshot`
  after `hello`; the Gateway creates unknown ones. Neon on the contract: blocker (an order held by the
  `OrderEmulator` has no NautilusTrader account id) and 7 majors and minors (close by `command_id` does not exist,
  snapshot nullability, `initialized` status, released order type, Gateway conflict and update rules, `ts_init`,
  stale lines), all applied in `e0481b8` (`tickbrew.account` tag, `initialized` excluded, submitted order type).
  Engine unit e1 (Codex `gpt-6.1-sol`, 4.31 M tokens, about 25 min, +746 -41) ran on `a2728c7` and reported the same
  two gaps independently; correction batch on `e0481b8` running (`t8e1-fix-prompt.md`). The writer's sandbox cannot
  create the cTrader fixtures in `/var/tmp` (12 `ctrader.rs` tests); the orchestrator runs that suite. Risk for T8
  (e): item 1 escalated (adds content NautilusTrader persists; a new engine message) → the feature's independent
  verifier.
- **L24 (2026-12-20, orchestrator).** T8 (e) built. Engine `47cf183` (Codex `gpt-6.1-sol`, e1 plus its contract
  correction, 7.1 M tokens): tags `tickbrew.command`, `tickbrew.account`, `tickbrew.closes`,
  `tickbrew.stop_in_market`; startup rebuild (untagged, unknown-account and `initialized` orders logged and
  skipped); `order_snapshot` kept in the engine's retained state and replayed after `hello`, each live event sent with
  its updated snapshot under the replay locks. Orchestrator: workspace 701/0, `fault-switches` cli 56/0, Valkey
  restart test (`TICKBREW_TEST_VALKEY`, throwaway `valkey-server`) 1/0, clippy clean. Neon (`review-t8e1.md`): 2
  blockers confirmed in the code (a private startup registry synced late by `AttachRegistry`: a conversion could
  mint `O-<date>-000001` from sequence 0, a restored close ending before the attach left a stale reservation;
  `handle_connection` overwrote the snapshot's `ts_init` with the engine clock), a major (tests) and a minor (a
  released local `stop_limit` in the venue trigger watch); fixed `dbc4b7c` (Codex, 5.1 M tokens: one registry created
  before the node starts and seeded before ready, `AttachRegistry` removed, snapshots verbatim). Its hunk in
  `tests/protocol.rs` was rejected: it made the CLX adoption assertions of
  `panic_close_with_a_close_in_flight_never_sends_a_second_close_of_the_position` conditional; the original test
  passed 10/10 with the fix. Gateway `8862d17` (Codex, 1.37 M tokens): adoption per `docs/gateway-api-v1.md`; Neon
  (`review-t8e2.md`) NO BLOCKERS, 2 majors (a `403 | 404` assertion, `modify` of a restored order untested) and 2
  minors (a terminal snapshot did not supersede open commands; coverage), fixed `cec1ece` (RED `Forwarded` against
  `Superseded`). Orchestrator at `cec1ece`: workspace 714 passed, 0 failed (`--no-fail-fast`); Valkey test 1/0;
  clippy clean. Flaky pre-existing test, follow-up for a writer: `ctrader.rs`
  `an_order_for_the_ctrader_account_reaches_the_venue_and_its_refusal_comes_back` failed once ("left: submitted,
  right: rejected"): it waits for the first state after `received` and then expects `rejected`; 5/5 passes with
  the fixes and 5/5 on `8862d17`; it should wait for a terminal state. Neon recheck (`review-t8e-recheck.md`):
  registry FIXED, `ts_init` FIXED, released `stop_limit` FIXED, tests PARTIAL (`cause_command_id` of a cancel of a
  restored order is asserted only in the ignored Valkey test, which the orchestrator ran: 1/0; follow-up minor: an
  always-run test), Gateway fixes NO BLOCKERS. Next: the feature's independent verifier for T8 (a) and (e) (Risk items 2 and 1) with
  executed evidence, then T6, T7, T9. Claude session quota at 34%: handoff (rule 9).
- **L25 (2026-12-20, orchestrator).** New thread from handoff #85. Codex worktrees reset to `a79159d` after checking
  their diffs were landed (only the L24-rejected `tests/protocol.rs` hunk differed; patches kept in
  `/var/tmp/tickbrew-phase2/codex/`). Evidence for the feature verifier of T8 (a) and (e) generated at `a79159d`
  (`/var/tmp/tickbrew-phase2/t8v/`): Gateway 84 + 2 passed, e2e `close_` 18/0, e2e `restored` 1/0, engine `restored`
  9/0, Valkey restart 1/0. Follow-ups of L24 on Codex `gpt-6.1-sol` (tests only, Risk: none; inside `#[cfg(test)]` and
  `tests/ctrader.rs`): the cTrader refusal test now waits for a terminal state (`filled`, `canceled`, `expired`,
  `denied`, `rejected`, `refused`, `unknown`); new always-run
  `restored_modify_and_cancel_events_keep_their_cause_command_ids` (through the Unix server and the node's event
  conversion, no Valkey; RED shown as a negative control); two restored fixtures serialized (one `LiveNode` per
  process). T6 design: the scout found that `tickbrew serve` writes `engine-config.json` again at every start in the
  runtime directory, so "persisted with its account configuration" (T2 contract) would not survive a reboot. Decision
  (technical, inside S7): the engine keeps the settings in its own file, `--settings-file` (`serve --state-dir`,
  default `$XDG_STATE_HOME/tickbrew`), written atomically under an exclusive lock; an unreadable file stops the engine
  (never a silent reset to defaults); without the flag settings are in memory and say `persisted: false`. Wire:
  `account_settings` (retained, replayed after `hello`, the answer to a set) and `set_account_settings` (validated as a
  whole; new codes `unsupported_setting`, `settings_not_saved`); Gateway `<account>/settings` read/watch with `read`,
  `exec set` owner only before the body is parsed, 5000 ms answer deadline, `202 unknown` on a lost answer, never
  resent. In this version `position_mode = netting` (until T7) and `virtual_stops = venue` are `unsupported_setting`.
  The CLI's `clx` skips its confirmation only for one account whose `warnings` is `off` (a failed read asks);
  `clx --all` asks unless `--yes`. Contracts: `docs/virtualization-settings.md` § Storage and § Values accepted in this
  version, `docs/protocol-v1.md` § `account_settings`, § `set_account_settings`, § Engine command line,
  `docs/gateway-api-v1.md` § `<account>/settings`, § Process and topology.
- **L26 (2026-12-20, orchestrator).** Feature verifier for T8 (a) and (e) (`tools/agy/verify.sh`, Gemini Helium high,
  base `688d573`, `/var/tmp/tickbrew-phase2/verify-t8ae.md`) with executed evidence (`/var/tmp/tickbrew-phase2/t8v/`:
  Gateway 84 + 2, e2e `close_` 18, e2e `restored` 1, engine lib 82 and `restored` 10 at `fa3369a`, `snapshot` 5,
  `pending_cancel` 2, Valkey restart 1, cTrader 13 and the refusal test 5/5 at `fa3369a`, workspace 714 passed 0
  failed at `a79159d`): S2 PASS, S11 (a) PASS, S11 (e) PASS; other `S#` out of this run's scope. Minors, not fixed:
  (1) confirmed in `node.rs` `order_snapshot`: a released local `stop` or `stop_limit` (custody `venue` after release)
  is snapshotted with `stop_in_market: "reject"` while the Gateway's record of a local order says `null`
  (`docs/gateway-api-v1.md` § Local custody), so a reconnect changes that field; (2) a modify after release is not in
  the snapshot's `quantity`/`price` (the contract says "before any release"); (3) the Gateway accepts a terminal
  snapshot for an unknown `command_id` (unreachable from a conforming engine). Regression probes for a later tests
  unit: every working state reserves the position (`Submitted::CloseInFlight`) and every terminal state and `unknown`
  does not; a same-state snapshot adds no history and keeps `late`; a terminal snapshot for an unknown id; an
  ignored e2e restart through `tickbrew serve` with `cache_database`. Inventory: `gateway,orders,restored orders after
  engine restart` and `gateway,positions,second close refused while one is working` added as `verified`.
- **L27 (2026-12-20, orchestrator).** Neon on the T6 contract `0d1e08c` (`/var/tmp/tickbrew-phase2/review-t6-contract.md`):
  4 blockers, 4 majors, 4 minors; the load-bearing claims checked in the code (`link.rs` hands every engine `error`
  to CLX, then to orders, by `command_id` alone; tests start `serve` with `--runtime-dir` only; `exec` exits 0 on a
  `202` without `order` or `command`). All applied: (B1) a set's `command_id` joins the Gateway's shared
  case-insensitive registry and stays reserved, any reuse is `409`; (B2) the save uses `create_new` for `<path>.tmp`,
  `sync_all`, and the rename as the commit point (a directory fsync failure after it is a warning, never "nothing
  changed"); (B3) `--state-dir` follows XDG (empty or relative `XDG_STATE_HOME` ignored, neither variable is an error),
  gets the runtime directory's checks, is a usage error with `--no-spawn-engine`, and every serve test harness passes
  its own (T6b); (B4) CLI: a set's `202 unknown` exits 5, `500 settings_not_saved` exits 3, `exec` generates a missing
  set `command_id` (T6c); (M1) startup locks and loads before NautilusTrader and the socket, applies `set`'s support
  checks to configured accounts, keeps unconfigured ones verbatim, only "not found" means defaults, exit 2; (M2)
  read is `404` until announced, settings keyed by wire id, watch emits on every announcement; (M3) the lock is
  non-blocking, `0600`, close-on-exec, never removed; (M4) every other engine error on a set is `400`, an oversized
  line is `400`; minors: request and reply in `docs/virtualization-settings.md`, one replay order (`account_update`,
  `account_balance`, `position_event`, `account_settings`, `order_snapshot`), the guarantees line, UUID and validation
  order and command log, `path` instead of `account`, all-default accounts omitted and no other top-level field.
  Neon recheck (`review-t6-contract-recheck.md`): all 12 FIXED, NO BLOCKERS; its two new minors applied (the first
  invalid key in sorted key order, since `serde_json` maps are sorted here; the directory fsync before the answer).
  Pre-existing note for T6b: the Gateway's `order_snapshot` reserved-id check must include settings ids.
- **L28 (2026-12-20, orchestrator).** T6a `93f78a7` (Codex `gpt-6.1-sol`, two runs, 82 k + 76 k "tokens used"): the
  first run stopped correctly on its surfaces (the new replay line and enum variant broke five existing replay tests
  and two exhaustive matches, which the prompt said must stay unchanged); orchestrator decision: existing tests may
  change only by an arm for the new variant and by exact assertions on the `account_settings` replay lines in their
  fixed place. Changed existing tests (all reported): `restored_conversion_registers_market_before_server_commands_without_attach`,
  `restored_modify_and_cancel_events_keep_their_cause_command_ids`,
  `open_order_snapshots_follow_retained_messages_and_closed_orders_disappear`,
  `an_order_report_delivers_one_live_event_and_replays_only_its_latest_state`,
  `the_positions_a_venue_reconciled_before_any_connection_are_replayed_and_simulated_ones_are_not` (replay), and
  `a_command_id_cannot_be_reused_for_another_type_or_target`,
  `a_reused_command_id_is_invalid_value_before_any_target_or_type_refusal` (match arms). Orchestrator read of
  `settings.rs`: non-blocking `flock` retried on `EINTR`, lock `0600` never removed, leftover tmp unlinked then
  `create_new`, rename as commit point, directory fsync before the answer, validation keys/values before support
  checks in sorted order, load in `setup` before NautilusTrader. Orchestrator at `93f78a7`: workspace 729 passed, 0
  failed; clippy `-D warnings` and fmt clean (`t6a-suite.log`). Risk: none. Neon review running; T6b launched on
  Codex `gpt-6.1-sol` (`t6b-prompt.md`).
- **L29 (2026-12-20, orchestrator).** T6a Neon (`review-t6a.md`): NO BLOCKERS; major (an `error` echoing an untrusted
  key, value or account unbounded could exceed the line limit and be dropped, leaving the set without its only
  answer) and 3 minors (lock released before the node's shutdown; `--settings-file ""`; load before the read-only
  configuration checks), fixed `a5b3680` (Codex `gpt-6.1-sol` in a second worktree, in parallel with T6b; fragments cut
  at 64 characters); proto and engine 258/0, clippy clean. T6b `504240a` (Codex `gpt-6.1-sol`, 121 k "tokens used"):
  `SettingsBook` (pending sets, answers routed before CLX and orders), `exec_precheck` owner check on `/settings`
  before the body, `reserve_settings` in the shared registry, `serve --state-dir`, every serve harness on its own
  state directory; orchestrator read of the guard order in `ns_post`; workspace 746/0, clippy and fmt clean. Neon
  (`review-t6b.md`): NO BLOCKERS (guard, registry, routing, rename keying and tests verified); majors: a `503` set
  burns its id; every engine line parsed twice on the quote path; minors: `ends_with("/settings")` in `http.rs`, a
  dropped request leaks a pending entry, serve's startup error always names the settings file (and the lock test
  checks only that); pre-existing: `private_dir` follows a symlink given with a trailing `/`. All six sent to Codex
  in one batch (`t6b-fix-prompt.md`). T6c `a0015a7` (Codex `gpt-6.1-sol`, 64 k): `exec` set id generation, exit 5 on
  `202 unknown`, exit 3 on `500 settings_not_saved`, `clx` reads one account's settings and skips the question only
  on `warnings` `off` (any other answer or failure asks; `--all` asks unless `--yes`); crate `tickbrew` 178/0, clippy
  and fmt clean. Neon on T6c running.
- **L30 (2026-12-20, orchestrator).** T6b review batch `e7a1e83` (Codex `gpt-6.1-sol`, 73 k): an unqueued set releases
  its id (queued ones keep it); each engine line is decoded once (one `Value`, settings first, then the typed
  message for CLX and orders, same silent drop of undecodable lines as before); the module classifies body
  rejections (`Module` method) instead of `ends_with("/settings")`; a drop guard removes an abandoned pending set;
  serve names the settings file only when the engine failed on it, and the lock test reads the engine log;
  `private_dir` strips trailing slashes before the symlink check. Workspace 758 passed, 0 failed; clippy and fmt
  clean. Neon recheck (`review-t6b-recheck.md`): 6/6 FIXED, no new defect. T6c Neon (`review-t6c.md`): NO BLOCKERS;
  major: the `clx` settings read used the whole CLX timeout (30 s or more on a stalled Gateway); minors: help
  (resource list, set shape, `--yes` skips the read), tests (`--all`/`--yes` send no read, a non-JSON `200`, an
  end-to-end `warnings off` run on the real server); pre-existing: an unreadable `202` exited 0. Fixed `e6b98f9`
  (Codex, 64 k; read capped at 2 s: 30.0 s → 2.0 s measured; unreadable `202` exits 5); crate `tickbrew` 183/0,
  clippy and fmt clean. T7 scout (`scout-t7.md`): the cTrader adapter sends any order carrying a `position_id` as
  `ProtoOAClosePositionReq` (`execution.rs` `submit_one`) and never sets `ProtoOANewOrderReq.positionId`; the close
  path has no quantity (`CloseSpec`, `start_close` closes the whole position); `node.rs` cannot reach the server's
  settings. T7's design contract must cover an adapter rule (a `position_id` on a reduce-only order closes, on a
  same-side order adds), partial closes by id, and passing settings to the node.
- **L31 (2026-12-20, orchestrator).** T6 independent verifier (Gemini Helium high, `verify-t6.md`, base `0d1e08c^`,
  focus T6) with executed evidence (`/var/tmp/tickbrew-phase2/t6v/`: proto 56/0, engine lib 91/0, engine protocol
  settings 6/0, gateway 90/0 + 2/0, e2e settings 13/0, e2e serve 20/0, cli settings 7/0, cli clx 10/0, bin 11/0,
  workspace 761/0). Verdicts: S6 PASS (clx reads `<account>/settings` capped at 2 s; skips the question only on 200
  with `warnings = off`), S7 PASS (schema and validation order, engine storage and lock, replay order, Gateway
  owner-only guard before body parsing for Risk item 2, CLI set exit codes). Other `S#` out of scope. Four minors,
  queued with the L26 follow-up unit, none blocking: (1) `POST .../settings/child` with malformed JSON answers
  `400 invalid` before `404` (same as other unknown paths, no data leak); (2) `resolve_state_dir` accepts a relative
  `HOME` (orchestrator spot check confirmed `crates/tickbrew/src/serve.rs` 166-174); (3) engine startup logs an
  unconfigured account key from the settings file without `diagnostic_fragment` truncation; (4) Gateway
  `apply_value` drops an `account_settings` line carrying a `command_id` for an unannounced wire id, leaving the
  pending set to time out as `202 unknown` (unreachable from a conforming engine). Inventory: five T6 rows added as
  `verified`. T6 closed. Next: handoff, then T7 in a new thread starting with its design contract; the maintainer
  asked whether a more capable model should orchestrate T7 (recommendation: stay on Opus 5.5 at high or xhigh
  effort in a fresh thread, optional single Fable 5.2 read-only pass over the T7 design contract next to Neon).
- **L32 (2026-12-21, maintainer choices and notes, verbatim).** New thread from handoff #85.
  - Model for T7: "Opus 5.5 + Fable 5.2 revisa (Recomendado)" (Opus 5.5 orchestrates; one read-only Fable 5.2 pass
    over the T7 design contract next to Neon).
  - Question: with `position_mode = netting` on a hedging account, where do pending orders (limit, stop, stop-limit)
    live? Choice: "Todas locales, evaluadas al disparo (Recomendado)". Note: "Con tu recomendación está bien,
    matizando algo que no platicamos:  TickBrew debería poder configurar su estilo de warnings en sus settings: Todos
    los warnings son parte del log maestro, de usuario, de ejecución o como los lleve el diseño, pero con una setting
    estos se muestren en pop-ups, con otra frenen la ejecución pidiendo confirmación del usuario.  De esta manera
    quedan también los warnings 100% configurables por el usuario, si solo los quiere informativos pero que no le
    frenen la ejecución o si no quiere ver nada pues deshabilita ambos y todo solo se consulta viendo los logs del
    sistema.  Los defaults siempre apuntan a prendidos y algunos de estos settings podrían ser pre-configurados en la
    entrevista de instalación de TickBrew."
  - Question: an account switched to netting with TickBrew positions of one instrument on both sides; what does a
    new order of that instrument do? Choice: "Rechazar hasta cerrar un lado (Recomendado)". Note: "De acuerdo con tu
    recomendación pero mas que rechazar sin preguntar,  TickBrew podría avisar con pop-up que existe posición abierta
    mixta, que en el modo de virtualización netting el usuario deberá en ese mismo acto definir el lado de la misma
    mostrando en vivo el PnL de cada lado para hacer su elección mas clara (botón o como se diseñe) o cerrarla por
    completo (CLX)."
  - Follow-up question on the warnings note: choice "Settings ahora, log y pop-ups después (Recomendado)": in this
    feature `warnings` splits into `warnings_popup` and `warnings_confirm` (`on`/`off`, default `on`) and the CLI asks
    for confirmation by `warnings_confirm`; the master warnings log, the pop-ups (egui client) and the installation
    interview are recorded for later phases.
  - Follow-up question on the mixed-position note: choice "Soporte de servidor ahora (Recomendado)": the virtual
    position is marked `mixed` with a per-side breakdown (quantity, average price, live unrealized PnL), a new order
    is refused with `mixed_position`, an operation `keep` with the chosen side closes the other side; closing all and
    CLX still work. The pop-up with buttons waits for the egui client.
- **L33 (2026-12-21, orchestrator).** T7 design evidence. Scout maps `/var/tmp/tickbrew-phase2/scout-t7.md`,
  `scout-t7b.md` (engine ownership, submit, conversion, CLX machine, wire), `scout-t7c.md` (NautilusTrader 0.69).
  Spot checks: `crates/tickbrew-ctrader-adapter/src/execution.rs` 1485-1575 (`submit_one` routes any `position_id` to
  `close_one`, which requires a reduce-only market order and already sends its quantity as the close volume);
  `nautilus-trading-0.69.0/src/algorithm/mod.rs` 460 (`spawn_market` with `reduce_only`), 688 (`reduce_primary_order`
  publishes `OrderUpdated`), 1039 (`submit_order(order, position_id, client_id)`); `nautilus-live` `LiveNode::
  add_exec_algorithm` (`node/mod.rs` 3133). Scout claims, not yet spot-checked: the `OrderEmulator` keeps
  `reduce_only`, `exec_algorithm_id` and the command's `position_id` on release, turns a released LIMIT into a
  MARKET (`emulator.rs` 1329-1335) and routes a released order with `exec_algorithm_id` to `"{id}.execute"` instead
  of the risk engine (1594-1598); the sandbox adds a same-side non-reduce-only fill to the order's cached position id
  on a hedging account; `Position::apply` leaves `avg_px_open` unchanged on a reducing fill. No unrealized PnL exists
  on the wire today. Architecture decision: netting execution is a NautilusTrader `ExecutionAlgorithm` registered by
  the engine, so every leg is a NautilusTrader order and a local stop or limit is evaluated against the virtual
  position when it triggers (contract `docs/netting-execution.md`). No `account-settings.json` exists on this machine,
  so renaming `warnings` breaks no persisted state.
- **L34 (2026-12-21, orchestrator and maintainer choice, verbatim).** The Fable 5.2 read-only pass over the T7
  contract failed before reading anything: the API answered that Fable 5.2 requires usage credits (HTTP 429), which
  the Pro plan does not include. Question: what to do with the second reading? Choice: "Solo Neon, sin Fable
  (Recomendado)". The T7 contract is reviewed by Neon only, as T6's was.
- **L35 (2026-12-21, orchestrator).** Neon on the T7 contract `c4bf657` (`/var/tmp/tickbrew-phase2/review-t7-contract.md`):
  5 blockers, 6 majors, 4 minors, 2 pre-existing. Spot checks confirmed B2.3 (`node.rs` 865-882 `wire_status` has no
  name for `Initialized`; the order report path at 1614-1622 raises a fatal error) and M1 (`crates/tickbrew-engine/src/
  lib.rs` 129-162: the node connects cTrader and is ready before the socket is bound). All accepted; contract
  rewritten: (B1) one intent at a time per account and instrument, overlapping user commands refused `invalid_state`,
  triggered held orders queued, the reversal re-checks a flat position before its entry, close legs registered with
  `closes_position` for CLX adoption; (B2) every close is a spawned or node-built reduce-only leg, market intents and
  virtual close/keep have no primary (the node builds the legs as `start_close` does), the algorithm only plans
  released held orders, cut and stopped excess end with `deny_order` (no `reduce_primary_order`, no update in
  `Initialized`), the primary as last close only when `E = 0` and bounded by the member's open quantity; (B3) two-phase
  `set` with the node (check, save, apply and emit, then reply); (B4) membership fixed at opening or at the switch,
  `position_event.virtual_id`, `virtual_position` retained and replayed, closed cycles keep their ids; (B5)
  `netting_status` line (`unknown`, `not_sent`, `stopped`), `unknown` wins over `incomplete`, retry after `unknown`,
  lost link marks legs unknown; (M1) cTrader OMS checked at connect, exit 2 for a persisted mismatch; (M2) record
  `state` values, `netting` omitted on `raw`, balanced mixed close allowed; (M3) CLI `keep` and exit codes by
  `netting.status`, `stop_in_market: null` on held orders; (M4) idempotency keys, member close refused, cancel/modify
  after release refused, `set` `invalid_state` → `409`; (M5) closed/mixed fields, unknown when flat on the record only,
  restart order (`rebuild_orders` before quotes, also fixing pre-existing item 2), restored raw-account netting order
  stops startup; (M6) adapter cache, OMS, account, instrument and open checks; (m1) `docs/virtualization-settings.md`
  stops paragraph; (m2) `netting_plan` chunked, 200 members per cycle; (m3) timestamps; (m4) T7c/T7d guard split.
  Pre-existing item 1 (`Shared::forward` drops an oversized line) stays as recorded in L11. T7a launched on Codex
  `gpt-6.1-sol` in `../tickbrew-codex61` from `c4bf657` (its scope did not change).
- **L36 (2026-12-21, orchestrator).** T7a `f417882` (Codex `gpt-6.1-sol`, one run, prompt
  `/var/tmp/tickbrew-phase2/t7a-prompt.md`): `warnings` split into `warnings_popup` and `warnings_confirm`, `warnings`
  refused as unknown, `clx` follows `warnings_confirm`; docs `protocol-v1.md` and `gateway-api-v1.md` updated. RED
  observed by the writer in proto, engine, Gateway and CLI. Diff checked against the 12 declared surfaces. The
  writer's 12 failures were the cTrader integration harness writing under `/var/tmp`, read-only in the Codex sandbox;
  the orchestrator's run outside it: workspace 764 passed, 0 failed (38 binaries), clippy `-D warnings` and
  `cargo fmt --all --check` clean. Writer scratch removed. Inventory: "clx confirmation follows warnings_confirm
  setting" back to `unverified` (behavior changed, orchestrator checks only). Risk: none. No Neon review for this
  mechanical rename (CLAUDE.md rule 5 covers new behavior); the T7 feature verifier covers S6 and S7 again.
- **L37 (2026-12-21, orchestrator).** Neon recheck of the five contract blockers (`review-t7-contract-recheck.md`,
  commit `2b89084`): B2 and B4 FIXED; B1 PARTIAL (an intent ending `unknown` freed the instrument and a queued held
  order then ran against an uncertain position), B3 PARTIAL (the `account_settings` reply, written by the connection
  task, could overtake the node's `virtual_position` lines through the forwarder); one new blocker introduced by the
  revision: a primary reduced by `spawn_market` keeps its first quantity (and possibly its pre-release type) in
  `OrderInitialized`, which the cTrader adapter reads (`execution.rs` 1999-2000 passes `cmd.order_init`; spot check
  confirmed); majors: `link_lost` would flip finished records to `unknown`, and a no-primary market submit's
  `command_received` was unspecified; minor: `filled_quantity` name and the 200-member bound during a `set`. Second
  correction batch (the same B1 and B3 still failing earns it; the new blocker is a contract defect fixed in the same
  batch): unresolved-unknown rule (queued orders denied, triggered orders denied and market intents refused until the
  leg's outcome arrives or the cycle closes; explicit close, keep and CLX allowed); the `account_settings` reply goes
  through the node's ordered output after its lines, Gateway stores a `raw` account's `virtual_position` lines silently,
  replay order puts `virtual_position` between `position_event` and `account_settings`; the adapter takes quantity and
  type from the cached order for every order (T7b fix unit; T7e pre-flight proof added); `link_lost` wording; empty
  `client_order_id` `command_received` for every no-primary intent and the Gateway CLX book claiming only its own ids;
  `filled_quantity`; the bound checked in phase (1). No further contract recheck (correction bounds); the T7c-T7f Neon
  reviews and the feature verifier check the implementation against it.
- **L38 (2026-12-21, orchestrator).** T7b on Codex `gpt-6.1-sol`. First run (from `50ba966`): stopped before writing,
  the cTrader session fixtures create their scratch under `/var/tmp`, read-only in the sandbox. `tools/codex/write.sh`
  gained `TICKBREW_CODEX_WRITABLE` (extra writable roots; `145f4e9`); the prompt gained L37's cached quantity and type
  rule. Second run with `/var/tmp` writable: tests written (16 new, fixtures now cache their orders), then stopped
  again: the credentials loader (`crates/tickbrew-ctrader/src/credentials.rs` 100-125) fails closed when probing
  `<dir>/.git` fails other than "not found", and the sandbox masks `.git` under its writable roots, so no credential
  test can run inside it (the loader is a security guard and stays unchanged). Orchestrator RED outside the sandbox:
  `execution_client` 42 passed, 17 failed (the 16 new tests and
  `orders_ctrader_cannot_represent_are_rejected_locally_without_a_request`, which now expects the new denial). Third
  run: implementation only (`--no-run`, clippy, fmt in the sandbox; the orchestrator runs the tests). CLAUDE.md rule 6
  records the limit.
- **L39 (2026-12-21, orchestrator).** T7b third run (implementation only): GREEN outside the sandbox after one
  correction (three failures came from a test factory reusing client order ids, so the cache returned the first order;
  `new_factory()` now uses UUID ids). Workspace 781 passed, 0 failed; clippy and fmt clean; committed `70414b0`.
  The diff was checked against the two declared surfaces; `events.denied` sends on a channel (no synchronous cache
  borrow, `execution.rs` 882-916). Neon on `70414b0` (`review-t7b.md`): NO BLOCKERS; majors: the cache borrow was
  still alive while denials were emitted, and no `Short` position tests; minors: `market_order()` ids colliding in
  the cache, no opposite-side released-limit case and no reduce-only excess case. Review batch (Codex, one run plus one
  test fix: the OCO case had relied on a reused cached order; it now caches a valid order and asserts the
  "contingent" denial): the tied checks run in a closure returning `Result`, denials emitted after the borrow drops;
  Short cases and the two missing cases added. Adapter suite 68 passed, 0 failed outside the sandbox. Inventory: new
  row "orders tied to a position close by side or add" `unverified`; "close position request" and "order submit modify
  and cancel" back to `unverified` (their code changed). Writer scratch removed after each run. Next: T7c (two-phase
  `set`, netting acceptance, membership, `virtual_position`), on Codex, with the orchestrator running any cTrader
  credential tests.
- **L40 (2026-12-21, orchestrator).** New thread from handoff #85 (Opus 5.6). `../tickbrew-codex61` reset to `d4d682f`
  after checking its diff was byte-identical to `987a013`. Scout maps `/var/tmp/tickbrew-phase2/scout-t7c-server.md`
  and `scout-t7c-node.md`; spot checks against `server.rs`, `lib.rs`, `settings.rs`, `node.rs` and the Gateway's
  `link.rs`. Contract gaps closed before the code (`docs/netting-execution.md`): order of `set` refusals and the
  retained copy; engine start counts as a switch (membership is not persisted); `netting` → `raw` discards the
  account's `virtual_position` records that are not `closed`; `realized_pnl` sums the last `position_event` values;
  the last PnL change of a 500 ms window is emitted; `virtual_position` retained for simulated accounts too. T7c split
  (rule 9): T7c1 settings, OMS, guard and exit status; T7c2 virtual position and wire. Codex `gpt-6.1-sol`, one after
  the other (same files).
- **L41 (2026-12-21, orchestrator).** T7c1 `5147b82` (Codex `gpt-6.1-sol`, one run; RED observed for the proto and
  acceptance rules only, the guard, ordering and closed-channel tests were written after the code). Diff inside the 8
  declared surfaces; the orchestrator's run outside the sandbox: workspace 796 passed, 0 failed, 1 ignored, clippy
  `-D warnings` and fmt clean. Suites now run in parallel processes (`/var/tmp/tickbrew-phase2/bin/suite.sh`; the
  `protocol` tests are serialized only inside one process and share no state). Neon on `5147b82` (`review-t7c1.md`),
  T7c1 reopened: blocker, confirmed: the node acknowledges the committed settings when it queues the reply, before the
  forwarder delivered it, so a direct answer can overtake it, a half-closed client loses it and a fast reconnect
  replays the old settings; major: tests that pass without the behavior (one stub hid the blocker); minors: a stopping
  node may allow a candidate, exit 2 does not wait for the node to close. Pre-existing, confirmed by reading and not
  reproduced: `is_pure_exit` reads the cTrader placeholder OMS (`Netting`), so a hedging cTrader account can take the
  conversion route `together`, against `docs/protocol-v1.md`; fixed in the same batch. The batch
  (`t7c1-fix-prompt.md`) runs after T7c2, which edits the same files.
- **L42 (2026-12-22, orchestrator).** New thread; handoff #85 predated T7c1, so the state was rebuilt from L40, L41 and
  the Codex worktree. T7c2 (Codex `gpt-6.1-sol`, finished the night before, uncommitted): diff inside its 11 declared
  surfaces and read in full; workspace 809 passed, 0 failed, 1 ignored, clippy and fmt clean; `0054bde`. T7c1 review
  batch (`t7c1-fix-prompt.md`, RED observed: the reply overtaken with the real forwarder, plus 4 of the new unit tests):
  the acknowledgement travels with the node's report and completes after forwarding, a stopping node drops the
  candidate, exit 2 waits up to 5 s for the node, the account table holds the resolved OMS and a cTrader stop
  conversion always cancels first; workspace 818 passed, 0 failed, 1 ignored, the scripted cTrader tests run outside
  the sandbox; `02298dc`. Contract gaps closed before T7d (`docs/netting-execution.md` § Intents, § Gateway): the node
  decides what is an intent, legs built before anything is sent, progress evaluated after the position event, deadline
  per leg, late outcomes, CLX over partial legs, `child_command_id` shared by adopted legs. T7d split in T7d1 (market
  intents) and T7d2 (virtual close, `keep_side`). The full suite runs in 10 parallel processes in about 2 minutes.
- **L43 (2026-12-22, orchestrator).** Neon on `0054bde` (`review-t7c2.md`), six findings, all confirmed by reading the
  code, none reproduced yet; T7c2 reopened. Blocker: the engine's retained `position_event` lines keep `virtual_id`
  after `netting` to `raw`, so a later switch with `apart` hides a live position from a reconnecting Gateway. Majors:
  a repeated close of an earlier cycle's member enters the current cycle; the PnL throttle mixes the wall clock with a
  monotonic sleep; tests that pass without the live wiring. Minors: unchecked borrows in message-bus callbacks,
  averages not rounded like `position_event`, simulated quote sent after the line it causes. The batch
  (`t7c2-fix-prompt.md`) runs after T7d1, which edits the same files. The contract now says a receiver of `raw` also
  forgets those `virtual_id`s (the Gateway does it in T7f).
- **L44 (2026-12-22, orchestrator).** T7d1 `5579247` (Codex `gpt-6.1-sol`, one run; RED not observed for every rule, the
  in-progress refusal has node-level coverage only). Diff inside its declared surfaces, production code read in full;
  workspace 847 passed, 0 failed, 1 ignored, clippy and fmt clean. Measured on the sandbox with a hedging account: a
  same-side order tied to a position adds to it (3 to 4, one position) and a tied reduce-only order reduces it (3 to 2)
  with `avg_px_open` unchanged, two of the proofs § Architecture asks for before T7e. Orchestrator findings, added to
  the T7c2 batch: `netting_status.stopped` present when no leg was waiting (a late fill would read as `incomplete`),
  the leg deadline on the wall clock, and `unknown` computed by each intent in turn (two intents of one instrument, as
  T7d2 allows, would alternate it). Neon on `5579247` runs beside the batch. For T7e: `netting_commands` is not
  rebuilt after a restart, so a restored intent's legs could be canceled by command until `rebuild_orders` does it.
- **L45 (2026-12-22, orchestrator).** Neon on `5579247` (`review-t7d1.md`): two blockers, two majors, three minors, all
  confirmed by reading, none reproduced yet; T7d1 reopened. Blockers: an intent can send a second close to a position
  whose close is in flight; the driver reads intents before stepping them, so a valid command right after a terminal
  event is refused. Majors: an unknown entry from flat binds to a later unrelated cycle; four tests pass without the
  behavior they name. The contract now rules on closes in flight. The batch (`t7d1-fix-prompt.md`) runs after the
  T7c2 batch, then T7d2.
- **L46 (2026-12-22, orchestrator).** T7c2 batch with the three T7d1 corrections `9c0af52` (Codex `gpt-6.1-sol`; RED
  observed for items 1, 2, 5, 6, 7 and 9): diff inside its 6 declared surfaces and read; workspace 855 passed, 0
  failed, 1 ignored, scripted cTrader tests run outside the sandbox. The recheck of its blocker goes with T7d1's. T7e
  prepared from two scout maps (`scout-t7e1.md`, `scout-t7e2.md`), checked in the NautilusTrader 0.69 sources: an
  algorithm that is not running drops a released order without a word, and an unfilled spawned close gives its quantity
  back to a primary still held, which could then go out larger than planned. The contract now rules on both, and on one
  planning path (the algorithm queues, the driver plans). T7e split in T7e1 and T7e2.
- **L47 (2026-12-22, orchestrator).** T7d1 review batch `d05687a` (Codex `gpt-6.1-sol`; RED observed for findings 1 to 5;
  each rewritten test failed with its guarded line removed): diff inside its declared surfaces and read; workspace
  860 passed, 0 failed, 1 ignored, clippy and fmt clean. One leftover, sent with T7d2:
  the driver takes the registry lock on every turn even without intents. T7d2 runs on Codex; Neon rechecks only the
  three blockers of T7c2 and T7d1.
- **L48 (2026-12-22, orchestrator).** Neon recheck (`recheck-t7cd.md`): the three blockers of T7c2 and T7d1 FIXED. The
  third fix introduced a new blocker, confirmed by reading, not reproduced yet: the driver steps the intents before
  every command, so a panic close (or a shutdown) that arrives when a reversal's closes just filled sends the waiting
  entry and opens a position. T7d1 reopened; its fix (`t7d-fix3-prompt.md`) runs right after T7d2, before T7e1.
- **L49 (2026-12-22, orchestrator).** T7d2 `88cb085` (Codex `gpt-6.1-sol`; supplementary tests without an individual RED):
  diff inside its 7 declared surfaces and read; `keep_side` with `flat` is refused at decoding; workspace 883 passed, 0
  failed, 1 ignored, clippy and fmt clean. The panic close fix (L48) runs on Codex and Neon reviews T7d2. T7f split in
  T7f1 (Gateway) and T7f2 (CLI, end to end). T7f1 shares no file with the engine units, so it runs beside them on
  `tickbrew-writer` in `../tickbrew-codex62` with one cargo job (7 GiB of memory); that worktree's leftover diff was
  checked against the branch (all landed) and reset.
- **L50 (2026-12-22, orchestrator).** L48's blocker fixed in `cf6d53d` (Codex `gpt-6.1-sol`): RED observed for a queued
  panic close, a shutdown and a stopping node (3 failed), another account's reversal still progresses; only `node.rs`
  changed; workspace 887 passed, 0 failed, 1 ignored, clippy and fmt clean. T7e1 launched on Codex from there.
- **L51 (2026-12-22, orchestrator).** Neon on T7d2 (`review-t7d2.md`): one blocker, one major, three minors, confirmed
  by reading, none reproduced yet; T7d2 reopened. Blocker: the server records `closes_position` before the node
  accepts a close, so an invalid member close or `keep_side` makes a virtual close leave a member out or refuses a valid
  command. The batch (`t7d2-fix-prompt.md`) runs after T7e1. T7e1's first run stopped at the proofs, before production
  code: the cTrader tests cannot run in the Codex sandbox (the prompt had not said so); the orchestrator ran
  `execution_client` outside it, 68 passed, 0 failed, and relaunched on the proofs already written. Machine: the
  external SSD (USB hub) disconnected at least three times this morning; nothing active uses it, only the main
  checkout's `target` link points there, so builds stay in the two worktrees on the internal disk.
- **L52 (2026-12-22, maintainer).** Asked whether the T7g run on demo 49906084 may go ahead while they are away from
  about 10:00, verbatim: "Si autorizo la corrida en la demo." Scope: that run, on that demo account only, as
  `docs/netting-execution.md` § Demo run describes; positions and orders read before and after, everything the run
  opened closed at once (S2).
- **L53 (2026-12-22, orchestrator).** T7f1 `d0aaa3b` (`tickbrew-writer`; RED observed by the writer: 10 failed; one later
  test without a RED): diff inside its declared surfaces, production code read; Neon review running. Workspace: 754
  passed, 1 ignored, and 144 failures in 8 cTrader test targets, all environmental: a running Codex sandbox with
  `/var/tmp` writable puts an empty `.git` there and the credentials loader fails closed. The same targets with a private
  `/var/tmp`: all pass (268 passed, 0 failed with the other targets of those crates); clippy and fmt clean. The suite
  script now runs with a private `/var/tmp`. Accepted where the contract was silent: the virtual record names its id
  `position_id`; an unclosed virtual record becomes `unknown` on link loss; a new cycle replaces an unclosed one of the
  same id; `closes_position` is null for `keep`; a closed virtual position answers `409`. Known limits: a virtual record
  left `unknown` could hide a real position after an engine restart with `external_positions = apart` (needs a Gateway
  that reconnects to the engine, which it does not do today; settle it before adding that); after a Gateway restart the
  snapshots of several legs with one `command_id` overwrite one record (to check with T7e2).
- **L54 (2026-12-22, orchestrator).** T7e1 `248268f` (Codex `gpt-6.1-sol`; RED observed for the protocol tests, the queue
  and node regression tests were added after the code): diff inside its declared surfaces and read; workspace on top of
  T7f1 920 passed, 0 failed, 1 ignored, clippy and fmt clean; Neon review running. Seen on reading, not reproduced:
  `drive_releases` plans a released order without looking at an active panic close of its account. Neon on T7f1
  (`review-t7f1.md`): two blockers (`invalid_state` of a settings `set` answered `400`; child orders of one command
  without a plan overwrite one record), four majors, four minors; the first blocker confirmed by reading, the writer
  confirms the others before changing code. T7f1 reopened; its batch (`t7f1-fix-prompt.md`) runs on `tickbrew-writer`.
  The contract gained the rule for child orders without a plan and the mode lookup by the engine's account id.
- **L55 (2026-12-22, orchestrator).** T7f1 review batch `b65765a` (`tickbrew-writer`): the nine code findings reproduced
  (RED observed, 13 failing tests; two later tests without one), diff inside its declared surfaces and read; workspace
  935 passed, 0 failed, 1 ignored, clippy and fmt clean. The restored-snapshot fixture now uses one `client_order_id`
  for its single order, because two ids mean two child orders under the new rule. Known limit: with several closes
  adopted from a command the Gateway does not know, an event that names no position is dropped while more than one
  close is possible. Neon rechecks only the two blockers. Maintainer, verbatim: "no tengo prisa alguna por acelerar el
  desarrollo, recuerda que la prioridad primaria es la calidad de TickBrew eficientando el uso de tokens con nuestros
  agentes disponibles y sus proveedores." So the engine batch (T7e1 findings with T7d2's) waits for the Codex reset
  (about 12:25) instead of starting on the 12% left of its window.
- **L56 (2026-12-22, orchestrator).** Neon on T7e1 (`review-t7e1.md`): three blockers (a held order that triggers during
  a panic close can open a position; a failed submit leaves the primary released and an unknown nobody can resolve; a
  guard's denial is repeated and reported with a false reason), three majors, three minors, confirmed by reading, none
  reproduced yet; T7e1 reopened. One batch with T7d2's findings: `t7engine-fix-prompt.md`, on Codex after its reset.
  Decision in the contract: a held order that triggers while a CLX is active is denied; a market submit sent meanwhile is
  an explicit user action and runs, as on a `raw` account; queued orders go before commands that arrived later.
- **L57 (2026-12-22, orchestrator).** Neon recheck of T7f1 (`recheck-t7f1.md`): blocker 1 FIXED; blocker 2 fixed for
  snapshots, NOT FIXED for closes a panic close adopts from a command the Gateway does not know: only a fill names its
  position, so with several candidates the Gateway drops the event or loses the reservation (the engine still refuses a
  second close). This is the limit accepted in L55, now closed at its root instead of by more inference: `order_event`
  gains an optional `closes_position`. Part C of `t7engine-fix-prompt.md`; it is this blocker's second and last batch.
- **L58 (2026-12-22, maintainer).** On L56's decision, verbatim: "CLX es autoridad de cierre por sobre cualquier otra
  operación mietnras su registro en tiempo haya sido despues de cualquier otra orden cualesquiera que sea, dentro o
  fuera de TickBrew.  Es orden de pánico CLX por algo, su cierre y ejecución total es autoridad superior salvo que
  TickBrew esté configurado o declarado por el usuario a no ser la autoridad superior sobre la cuenta correspondiente en
  ordenes fuera de su propio dominio." Two questions followed. A new order sent through TickBrew after a CLX and before
  it ends: "Rechazarla hasta que CLX termine (Recomendado)". It replaces L56's "a market submit runs"; in the contract
  and in the engine batch. CLX scope over what is foreign: "Ajuste por cuenta, al final de la fase 2 (Recomendado)",
  with the note, verbatim: "Esto no lo habíamos discutido, pero TickBrew por si solo debe tener conocimiento sobre su
  alcance y autoridad sobre las cuentas a las que será conectado por sus disferentes adaptadores, esto debe ser setting
  completamente configurable por el usuario/cuenta.  Si TickBrew es declarado como autoridad máxima, entonces en los
  engines virtuales que estámos construyendo TickBrew asume el control total de lo que encuentre fuera de su registro
  interno y lo administrará, cuando no sea el caso, tickBrew tiene solo que reportarlo y notificarlo por los canales
  contractuales pertinentes.  ¿Que opinas al respecto..?" Consequence: a new unit after T7 (account authority), designed
  before any code: one per-account setting that decides CLX, the `not_owned` refusal of a single close and whether
  external positions join the virtual position (today `external_positions`). Its design goes to the maintainer first.
- **L59 (2026-12-22, maintainer).** On the account authority setting (L58), verbatim: "Si, autoridad máxima deberá ser el
  default y lo recomendado como setting para la entrevista de instalación al usuario." So: default maximum authority,
  asked per account in the installation interview with that value recommended. The design must say what changes for
  existing accounts, whose `external_positions` defaults to `apart` today.
- **L60 (2026-12-22, orchestrator).** Thread closed at the maintainer's request with nothing running: no writer, no
  review, no TickBrew session, no broker account touched. Both writer worktrees are clean at the branch head. Next:
  the engine batch on Codex after its reset (about 12:25), suite, Neon recheck of its blockers only, then T7e2 with the
  Valkey tests, T7f2, T7g, the follow-up tests, T10, the feature verifier and T9.
- **L61 (2026-12-22, orchestrator).** New thread from handoff #85. The engine batch (`t7engine-fix-prompt.md`) runs on
  Codex `gpt-6.1-sol`. Meanwhile, without writer quota: the T7e2 and T7f2 prompts re-read against L53-L59 (restored
  legs name `closes_position`, a CLX over restored orders, records whose plan is `null`), the L26 and L31 follow-ups
  gathered in `t8-followup2-prompt.md`, and the T10 draft written in `docs/account-authority.md` for the maintainer; no
  code follows from it before their approval. Found for T10: ownership of a position rests only on the strategy id in
  the cache (`close_refusal_for`, checked in the source), and the cTrader adapter sends no label, so an engine restart
  without the cache database sees TickBrew's own positions as external.
- **L62 (2026-12-22, orchestrator).** Engine batch `4ce444d` (Codex `gpt-6.1-sol`, two runs: the first stopped at two
  constructors of `crates/tickbrew/tests/e2e.rs`, added to its surfaces). RED observed for part of the findings; other tests
  were written after the code, those of the second run shown failing with their guarded line removed. Double denial was not
  reproducible as two events (NautilusTrader ignores a denial of a closed order); the wrong leg state and the lost reason
  were. Diff inside its surfaces and read. The orchestrator committed it before reading the suite, which had one
  failure: an e2e stub sent a panic close's child event without `closes_position`; fixed in the test (the e2e target now
  runs as its own group of the suite). Workspace now 957 passed, 0 failed, 1 ignored, clippy and fmt clean. Neon
  rechecks only the blockers, in two parallel runs; T7e2 launched on Codex.
- **L63 (2026-12-22, orchestrator).** Neon recheck (`recheck-t7engine-a.md`, `-b.md`): the blockers of T7d2, T7e1 (three)
  and T7f1 (the second) FIXED, `cf6d53d` (L48's panic close fix, never re-reviewed before) FIXED, no new blocker. T7d2,
  T7e1 and T7f1 closed. Left before the demo run: T7e2 and T7f2.
- **L64 (2026-12-22, orchestrator).** T7e2 `e0406c0` (Codex `gpt-6.1-sol`; two regressions with RED before the code, the other
  tests added with it): diff inside its surfaces and read; workspace 967 passed, 0 failed, 2 ignored, clippy and fmt clean;
  both ignored Valkey restart tests run against a temporary empty server: passed. Quotes of a cTrader account asked for
  during the emulator's own startup now wait in a wrapper of the data client until the records are rebuilt; it forwards
  the 12 operations the adapter implements (checked). Neon review running; T7f2 launched on Codex.
- **L65 (2026-12-22, orchestrator).** T7f2 `6d75209` (Codex `gpt-6.1-sol`; CLI tests with RED first, the end-to-end test after the
  code): diff inside its surfaces and read; its README section dropped (main rewrote the README in PR #57; help and
  `docs/gateway-api-v1.md` keep the examples); workspace 972 passed, 0 failed, 2 ignored, clippy and fmt clean. T7g on the
  simulator with `t7g/run.py` (guarded: aborts unless the account starts flat, always ends with a CLX and an after-state
  read): PASS in its 8 checks (entry, add to the first position with the weighted average, reduction at an unchanged
  price, reversal, a local stop that closes, `mixed_position`, `keep`, CLX with a held limit), nothing left open. The demo
  run waits for the Neon review of T7e2. The L26 and L31 follow-ups launched on Codex.
- **L66 (2026-12-22, orchestrator).** Neon on T7e2 (`review-t7e2-a.md`, `-b.md`): three blockers (a canceled connect or
  disconnect loses the inner cTrader client and panics the shutdown; the `stopped: restart` denial is dropped before any
  Gateway connects; a primary sent as the last close is restored as an entry, so a panic close would close its position
  twice), one major (the first replay lacks `unknown: true`), one minor. Confirmed by reading, not reproduced yet. T7e2
  reopened; the demo run waits. Its batch, `t7e2-fix-prompt.md`, runs after the follow-up unit, which edits the same files.
- **L67 (2026-12-22, orchestrator).** L26 and L31 follow-ups `2847102` (Codex `gpt-6.1-sol`; RED for the four fixes, each test of
  current behavior shown failing with its guard removed): diff inside its surfaces and read. `settings/<child>` with
  malformed JSON answers like every other unknown path, so only a test pins it. Workspace 979 passed, 0 failed, 3
  ignored, clippy and fmt clean; the three ignored Valkey tests (one new, through `tickbrew serve`) pass against a
  temporary server. The T7e2 batch (`t7e2-fix-prompt.md`) launched on Codex.
- **L68 (2026-12-22, orchestrator).** T7e2 batch `bc2aa9f` (Codex `gpt-6.1-sol`; RED observed for findings 1, 2, 3 and 5): diff
  inside its surfaces and read. The third blocker of L66 (a primary sent as the last close restored as an entry) was a
  false positive, checked in the 0.69 sources: `ExecutionAlgorithm::submit_order` stores the order again with its
  `position_id`, which the cache persists; L66 had accepted it from our code alone. Tests pin it, one through a Valkey
  reload. The suite caught a new test that built a `LiveNode` without the shared guard; fixed before the commit.
  Workspace 984 passed, 0 failed, 4 ignored, clippy and fmt clean; the four ignored Valkey tests pass. Neon rechecks the
  blockers only.
- **L69 (2026-12-22, orchestrator).** Neon recheck of T7e2 (`recheck-t7e2-a.md`, `-b.md`): four findings FIXED; the one L68
  called a false positive is real for another reason, confirmed in the 0.69 sources: the same `add_order` that stores the
  position erases the order's stored history but its first event, so after a reload from Valkey a submitted primary looks
  held, loses its close and its reduced quantity, and a panic close would close its position twice. L68's correction
  was incomplete, and its Valkey test did not run the rebuild. Second and last batch of this blocker:
  `t7e2-fix3-prompt.md`, on `tickbrew-writer` (Codex has 21% of its window). The repeated simulator run passed 8 of 8; the
  demo run keeps waiting.
- **L70 (2026-12-22, orchestrator).** T7e2's last blocker: `58c48b3` (`tickbrew-writer`; RED observed for the last close, the entry
  and the unsent primary; the Valkey tests were written after the code): diff inside its surfaces and read. The order handed
  to the send path has an initial event that alone tells the truth (sent quantity, last prices, intent and close tags, no
  emulation trigger), and "left the emulator" is one predicate. Suite clean, clippy and fmt clean; every ignored Valkey
  test passes, one through a real reload, `rebuild_orders` and a panic close. Known limits: Redis writes are asynchronous,
  so an order whose `submitted` was lost in a crash is denied although the venue may have it (reconciliation is the
  net); a spawned child stored and never sent stays unreported, as before. Neon rechecks this blocker only.
- **L71 (2026-12-22, orchestrator).** Neon recheck of `58c48b3` (`recheck-t7e2-c.md`): the reload paths are FIXED, one new
  blocker from that commit: with `add_to_first` a same-side entry leg also names the open position, and the send path wrote
  it as the order's close target, so a panic close after a reload adopted the entry and left the position open. The
  running engine reported it as a close too. Fixed in `72e4b93` (Codex `gpt-6.1-sol`; RED observed live and after a
  reload): only a close leg carries a target. Suite 989 passed, 0 failed, 7 ignored, clippy and fmt clean. The Valkey run
  caught a mistake in the new test (an accepted order submitted again), fixed before the commit; the 7 ignored tests
  pass. Neon: FIXED, no blockers (`recheck-t7e2-e.md`); its review of the running engine, unanswered in the previous
  round, is also clean (`recheck-t7e2-d.md`). T7e2 closed. Seen once by the writer, not reproduced: a settings-lock unit test
  failed in one of several `--lib` runs. Simulator run on the new binaries: 8 of 8, flat after.
- **L72 (2026-12-22, orchestrator).** T7g demo run on 49906084, authorized in L52, with no open blocker: 0 positions and 0
  orders before, 9 of 9 checks, 0 and 0 after. BTCUSD, at most 0.03 units open. Both assumptions of S9 hold: an add gives the
  volume-weighted average (0.02 at 46825.64 plus 0.01 at 46824.74: 46825.34) and a partial close keeps the price; the
  average read back from the broker by a restarted session, after an add and a partial close, equals the engine's (46841.14).
  Reversal, local stop, `mixed_position`, `keep` and CLX behaved as on the simulator. Results in
  `docs/ctrader-adapter-eval.md` § 16. Not covered on the demo: a rejected or lost close, and a restart with netting
  orders held (both tested on the simulator only). T7 closed. Next: T10, whose design goes to the maintainer before code.
- **L73 (2026-12-22, maintainer).** T10 design shown; four choices, verbatim: "Aprobar el diseño (Recomendado)"; for a position
  of unknown owner under `own`, "Dejarla y avisar primero (Recomendado)", with the note "De nuevo, cuando TickBrew está
  configurado para ser autoridad superior o total , CLX cierra todo, si no se cumple esta regla, se deja y se avisa primero
  como lo recomendaste."; external working orders listed and cancelable one by one, "En esta fase (Recomendado)"; and the
  label measurement on demo 49906084, "Sí, autorizo esa corrida (Recomendado)": that run and account only, minimum volume,
  state read before and after, everything opened closed at once. Units in order: T10a, T10b, T10c, T10d.
- **L74 (2026-12-22, orchestrator).** T10a measurement: `ctrader-probe --label-check` (`tickbrew-writer`, 10 of 11 tests seen RED;
  read in full before the run) on demo 49906084, authorized in L73: 0 positions and 0 orders before and after, exit 0. A
  position keeps the label of its opening order whatever is added later; a resting order carries it; results in
  `docs/ctrader-adapter-eval.md` § 17. **Correction of L72:** a partial close of a position that was added to changes cTrader's
  entry price (FIFO: what is left keeps the later fill's price, exact in this run). L72's check compared the engine with
  itself: a restarted session rebuilds the position from the deal list. Positions, volumes and total result agree; the
  entry price and breakeven shown by TickBrew and by cTrader differ in that case. To the maintainer: whether TickBrew shows
  the weighted average (today), the broker's price, or both.
- **L75 (2026-12-22, orchestrator).** T10a adapter `df8bdff` (`tickbrew-writer`; RED observed): every new order carries the label
  and `SharedOwners` tells the engine who opened each position and order before the event of that message arrives; the
  closing event carries the label too (seen in the L74 run). Suite 1006 passed, 0 failed, 7 ignored. T10b1 (this commit,
  `tickbrew-writer`; RED observed for the setting, the migration and the cTrader cases, two unit tests written after the
  code): `authority`, the migration of older files, `owner`, single close, membership and the refusals of a change. Its edit
  surfaces were extended once, for two files that stopped compiling with the new field. Suite 1016 passed, 0 failed, 7
  ignored; the 7 Valkey tests pass, two fixtures of one now name `authority`. T10b2 (the panic close under `own`) waits for
  the writers' quota, about 23:00; until it lands a panic close still closes everything under `own`.
- **L76 (2026-12-22, orchestrator).** Neon on T10a and T10b1 (`review-t10ab1.md`), accepted by reading, not reproduced: one
  blocker (a position TickBrew did not open that appears while an `authority` change is being saved is classified under the
  old value: it can end up closed under `own`), one major (the reconciliation reads the snapshot before the fills, so a
  position opened in between keeps the owner `unknown`), three minors (natively netted accounts report `unknown` at startup,
  a position closed while the engine was stopped reports `unknown`, and the log wording of `raw` accounts): documented in
  `docs/account-authority.md` or accepted. Batch: `/var/tmp/tickbrew-phase2/t10b1-fix2-prompt.md`. Seen by Neon, older than this
  feature's diff: after a cTrader reconnect nothing reconciles what happened while the link was down
  (`docs/ctrader-adapter-eval.md` § 6), which also limits what a panic close sees; to raise with the maintainer.
  Open with the maintainer: the entry price to show after a partial close (L74; both recommended). Thread closed at the
  maintainer's request to continue with fresh quotas (about 23:00). Order: the batch, suite, recheck of its two findings;
  T10b2 (`t10b2-prompt.md`), T10c, T10d; Neon; verifier on S1-S12; T9.
- **L77 (2026-12-23, maintainer).** Both open questions answered, verbatim. Entry price after a partial close (L74): "Los dos
  (Recomendado)": the broker's on each real position, the weighted one on the virtual position. What happens at the venue
  while the cTrader link is down (L76): "En esta fase (Recomendado)": reconcile positions and orders on reconnect, after T10 and before the
  maintainer's session. Plan (orchestrator): new tasks T12 (price) and T11 (`docs/reconnect-reconciliation.md`, design to Neon before code).
  T10d split in T10d1 (engine) and T10d2 (Gateway, CLI). Order, engine units first: T10b1 batch, T10b2, T12, T10d1, T10c (also shows T12's
  price), T10d2, T11a-c. Prompts in `/var/tmp/tickbrew-phase2/`. All on Codex `gpt-6.1-sol` while its weekly quota lasts (41% at the start).
- **L78 (2026-12-23, orchestrator).** T10b1 batch: `072b0be` (Codex `gpt-6.1-sol`; RED observed, 3 tests plus 1): membership settles when the
  authority change commits, answers without a label are provisional, netting close legs follow the authority. Suite 1022 passed, 0
  failed, 7 ignored; the 7 Valkey tests pass; clippy and fmt clean. Neon on the T11 design (`review-t11-design.md`): five blockers, checked in part
  against the sources (a lone fill report cannot open a position in NautilusTrader 0.69; the pump cannot read the cache; actions on
  an old picture; regressions by held events; the panic close on old volumes). Design rewritten around one report per order
  with its deals, a per-account link state that holds new exposure back while catching up, and a comparison on the node thread. Also found:
  NautilusTrader's in-flight check may invent a rejection for a cancel without an answer after about 25 s; T11a tests it.
- **L79 (2026-12-23, orchestrator).** Neon recheck of the T10b1 batch (`recheck-t10b1.md`): the major is fixed, and the batch itself brought two
  defects, confirmed by reading: the lines of an authority commit go out in an order that hides the position from the Gateway's
  watchers, and a startup position without a label turns from `unknown` to `external` by itself. Second batch on Codex. Neon's
  second reading of the T11 design (`review-t11-design2.md`): its four claims about NautilusTrader hold; five more blockers, all taken: records that
  can never be converted no longer retry for ever, the panic close plans again after the catch-up, a deal without its order asks for it, matched
  reports carry the client order id, and only what is computed from positions waits (orders of `raw` accounts do not). The second reading per
  position was cut. Prompts: `t11a1-`, `t11a2-`, `t11b-`, `t11c-prompt.md`.
- **L80 (2026-12-23, orchestrator).** T10b2 `304b594` (Codex; RED observed) and the second T10b1 batch `eaedf7a` (Codex; RED observed, the
  Gateway's watcher proved with both line orders). Suite 1029 passed, 0 failed, 7 ignored; clippy and fmt clean. **Process mistake:** both were
  committed with one of the 7 Valkey tests failing, because the checks were read in the same command as the commit. Cause found
  afterwards: the test, not the engine. It drops its connection and connects again before the engine sees the close, and
  the engine answers `busy` (35 of 100 runs under load, always at that line; also on the commit before T10b2). The fix goes with T12
  and is measured 100 times. From now on the checks are read in their own step before any commit. VISION amended: account authority, two
  entry prices, what a panic close leaves and what it could not check.
- **L81 (2026-12-23, orchestrator).** T12 `27e3d8c` (Codex, three runs). The first full check was stopped at its 30 min limit: the new
  cTrader test hung, which the writer could not see because that test does not run in its sandbox. Cause: NautilusTrader dates the synthetic
  opening of a position found at startup with the local clock and does not apply an older external fill to it; the test's
  deals were dated 2023. Fixed in the test (deals dated after the start; `read_until` has a 20 s limit). The same rule is a real
  gap in the product (local clock ahead, or a manual deal during the startup): only an error in the log says that the position is
  wrong. Contract of T11 extended ("The same comparison without a lost link", `ccf5743`; not yet reviewed by Neon), prompts T11a1 and
  T11a2 updated. Checks before the commit, read in their own step: suite 1034 passed, 0 failed, 7 ignored; 7 of 7 Valkey; clippy and fmt
  clean; the reconnect test of L80 100 of 100. T10d1 running on Codex, with the three T10b2 findings first.
- **L82 (2026-12-23, maintainer, verbatim).** "Cuando acabe la cuota de Códex, considera poner a prueba el modelo de arnés que propusimos con
  los modelos proveidos por Gemini, solo que seŕia Claude el revisor cuando Gemini escriba." With it, a proposal the maintainer asked Gemini
  for: turn A, Sonnet 5.6 writes and Neon high reviews (Carbon high on critical milestones); turn B, Neon medium or high writes and Opus or
  Sonnet 5.6 medium reviews; turn C, Hydrogen writes mechanical work and Sonnet low reviews; flip by quota, after two failed attempts, and never
  the same provider on both sides of a critical boundary. Choice on when to start: "Ya, con T10d2 (Recomendado)".
  Taken: the pairs of A and B, the flip after two failed attempts with the same cause (not for a wrong prompt or environment), the cross review at critical
  boundaries (here the panic close, authority, custody, reconnect; `tickbrew-client-core` does not exist yet). Changed: Neon
  **high** in the pilot, so that a failure says something about the model and not the effort; the reviewer is Sonnet 5.6 in a fresh context, because the orchestrator (Opus)
  reads every diff anyway and Claude's quota is the scarce one; Hydrogen gets no tests (both stops of T12 were in tests); Carbon only breaks a tie, since
  its only measurement here is lookups (8 of 8 like Hydrogen, 203 s against 33 s). No figure exists yet of Gemini writing logic here.
  Pilot: T10d2 on `TICKBREW_WRITER_MODEL=gemini-4-neon-high tools/agy/write.sh`, same prompt and checks as any writer. Measured: runs until
  the checks pass, defects found by the checks and by the review, surface respected, share of the weekly quota. It passes with at most one
  correction batch and no blocker left; then Gemini may take bounded units, and T11 stays on Codex. If it fails twice for the same cause, the unit goes to Codex.
  Handoff on a flip: the original prompt, the present diff, the failing command with its output, and the hypotheses already discarded; nothing else.
- **L83 (2026-12-23, maintainer choice).** Question: "Sonnet-5.6 en medium ya es muy capaz para generar código como el de TickBrew.  ¿Consideras
  que es mejor usarlo frente a su esfuerzo high que es el que usamos., y solo subir el esfuerzo cuando algún código complejo lo justifique..?" Choice:
  "Medium por defecto (Recomendado)". Before: `tickbrew-writer` fixed no effort and `tools/agy/write.sh` used Sonnet 5.5 high. Now both
  use medium; `CLAUDE.md` rule 6 says when to use high. A judgment, not a measurement: medium and high were never compared here. T10d1 landed as
  `9fc97a0` (Codex; suite 1045 passed, 0 failed, 7 ignored; 7 of 7 Valkey; clippy and fmt clean); T10c on Codex and Neon's review of T12 and T10d1 running.
- **L84 (2026-12-23, orchestrator).** Neon on T12 and T10d1 (`review-t12-t10d1.md`): two blockers, two majors, two minors. (1) T10d1 broke the panic close
  under `own`: after a cancel without an answer the close phase starts with its deadline already spent, sends no close and leaves TickBrew's
  positions open. Confirmed by reading. The writer's test asserted it, the suite passed, and the orchestrator read that diff and
  missed it. (2) The T11 addition of L81 was wrong: TickBrew's own orders left working across a restart also arrive as reports and can be skipped; contract and prompts
  corrected. Batch T10d3 on Codex: (1), both majors, and the order of checks of a reused command id. Left as is: an update sent just before a
  close may lack the broker's price for an instant (the closed line follows at once).
- **L85 (2026-12-23, orchestrator).** T10c `dcc86f3` (Codex, two runs: an e2e test pinned the old field list). T10d3 `6fcfcea` (Codex): the panic close under
  `own` closes after an unanswered cancel; Neon recheck (`recheck-t10d3.md`): four of four FIXED, no blockers. Suite 1058 passed, 0 failed. **Pilot, T10d2 `3b8b492`**
  (Gemini Neon high): first start denied by agy (the writer had no rule to read files; harness fixed in `d6e6d38`, not counted); second start 13 min 54 s, 3.2% of
  the weekly Gemini quota, 1845 lines added; suite 1065 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean at the first run; surfaces respected; it
  reported a rule of the prompt that matches nothing in the Gateway. Review by Sonnet 5.6 high (2 min 25 s, 161 k tokens): no blockers, one major and four minors, all confirmed.
  The major comes from the prompts, not the writer: T10d1 lets the engine refuse a second cancel and T10d2 promised one. Batch T10d4 for Gemini,
  after T11a1 so that two builds do not share the memory. T11a1 running on Codex.
- **L86 (2026-12-23, orchestrator).** T11a1 `68d6e1a` (Codex, two runs). First check: 1076 passed, 3 failed. One product defect (an order the venue does not know
  became an error instead of no fills) and two test defects: a live event dated 2023 made the catch-up page three years of deals, and a link cut before the
  close request was written. Same class as the hang of T12: fake events in catch-up tests carry the present date. Also fixed: the state stayed `current` after a
  fatal end of the session. Second check: 1080 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean. Neon review running.
  **Pilot closed: passed.** T10d4 `16326e9` (Gemini Neon high, 11 min 30 s): suite 1069 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean at the first run;
  Sonnet recheck (74 s, 104 k tokens): five of five FIXED, no blockers, one new minor (three cancels in a row with a stalled engine restore the wrong one;
  goes into T11c). One correction batch and no blocker, as L82 asked. Gemini Neon high may take bounded units (Gateway, CLI, docs), reviewed by Sonnet; T11c goes to
  it. T11a2 and T11b stay on Codex. Two units on one crate are a small sample: concurrency, custody and the engine remain untested on Gemini.
- **L87 (2026-12-23, orchestrator).** Neon on T11a1 (`review-t11a1.md`): six blockers, two majors, three minors, all confirmed by reading: the window's start came from
  the local clock; a close could be matched to an older or foreign closing order of the position; another order could take a pending close's lock; a fill whose deal was not read left its
  order open for ever; a report fill during a comparison was not compared; a silent node thread held the events without limit. The contract said "last venue time"
  but not what to do for the startup nor for missing deals: made precise. Neon's fix for the first (venue times only) was changed: the window may not start before the startup's own reads, or an old close without its opening
  would open a position. One batch on Codex (`t11a1-fix2-prompt.md`), then a recheck of these findings.
- **L88 (2026-12-23, orchestrator).** T11a1 correction `ce706d0` (Codex, 10 min): suite 1097 passed, 0 failed, 7 of 7 Valkey. Its first check had one failure in
  `tickbrew-engine --test ctrader`: a connection right after another was answered `busy`, the known race of the test helpers (22 repetitions without it); fixed in T11a2. Neon
  recheck (`recheck-t11a1.md`): ten of eleven FIXED; the match by position could still take an add; and new defects, most of them from reading `order_details` at startup, which this contract asked for without
  saying what happens with a deal older than the window (a closed position would open again). Confirmed by reading; contract made precise. Second batch on Codex
  (`t11a1-fix3-prompt.md`) after its 5-hour window resets, then a recheck limited to it. Accepted limit: an old partial fill whose position is closed leaves the account `incomplete`.
- **L89 (2026-12-23, maintainer).** "Cuando concluyan cualquier proceso que esté corriendo ahora, da mejor por concluido el thread (chat) y dejemos lo pendiente para otro
  handoff.  Voy a cerrar el equipo, lo apagaré y continuaremos cuando vuelva a encender." The second correction of T11a1 had not started (it waited for Codex's quota) and was
  stopped. Next step: run `t11a1-fix3-prompt.md` on Codex from `../tickbrew-codex61`.
- **L90 (2026-12-23, orchestrator).** Second correction of T11a1 `6cba05c` (Codex `gpt-6.1-sol`): suite 1113 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean. The writer's 14 new integration tests were run against the old
  code: 9 failed as they should, 3 pin what was already right, 1 follows a type change, and 1 proved nothing (its records were in the future, so no page was requested); rewritten, and it then failed on the old code. One test took
  a closed channel for an event; corrected. A test that already failed in 11 of 60 runs on the base commit appeared (a child process holds the settings lock between fork and exec): fixed apart in `236ba48`, 0 of 200.
  Neon recheck (`recheck2-t11a1.md`): six of six FIXED; one new blocker and one major, confirmed by reading: the next catch-up reads again a deal the startup left out and hands it over (a position that does not exist), and the
  account says `current` until the comparison after the startup ends. The contract did not cover the first: made precise. Third batch on `tickbrew-writer` at high effort in `../tickbrew-codex62`, because Codex is
  writing T11a2 and has 24% of its week left, while Claude's week resets on 2026-12-24.
- **L91 (2026-12-23, orchestrator).** Third batch of T11a1 `7b8b510` (`tickbrew-writer`, high effort, 6 min 21 s, 153 k tokens): suite 1124 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean; Neon recheck running. T11a2 written (Codex); its
  end-to-end tests ran for the first time outside the sandbox, and two failed. Defects of the tests: a fill on another position than the order asked for, a log opened twice without append, and a restart that did not wait for the new engine.
  One defect of the product, older than T11: a position opened before the startup's deal window and closed inside it comes back after a restart as an open position of the opposite side. The contract gained "Positions whose opening is
  older than the startup's window". Fixed before T11a2 lands. The writer had also changed an expected `external` to `unknown` to pass; `docs/account-authority.md` says `external`, so the change is reverted.
- **L92 (2026-12-23, orchestrator).** Fourth batch of the adapter `3c246c3` (`tickbrew-writer`, high effort): the position that came back after a restart, and two races found by Neon (`recheck3-t11a1.md`); suite 1140 passed, 0 failed. T11a2
  `5dfb87b` (Codex) over it: suite 1148 passed, 0 failed, 7 of 7 Valkey, the 23 cTrader tests three times without a failure, clippy and fmt clean. Neon on T11a2 (`review-t11a2.md`): two blockers, three majors, three minors and two older defects of the same
  kind, the ones in the product confirmed by reading: the comparison counted the empty placeholder of a pending order as a position (every account with a pending order would end `incomplete`), and any
  event of an instrument hid its real difference. Step 6 of the contract made precise. Batch on `tickbrew-writer` in `../tickbrew-codex61` while Codex writes T11b in `../tickbrew-codex62`.
- **L93 (2026-12-23, orchestrator).** T11b first part on Codex: it stopped, as asked, on two points outside its prompt. (1) `crates/tickbrew/tests/e2e.rs` was missing from its surfaces. (2) The contract asked for a second close of a position whose volume changed
  while a close was in flight, which the adapter refuses because it could not tell their events apart. Decided: one close at a time stays; when it ends and the position is still open, the panic close plans again for the rest. Reading its diff
  showed a gap there: the close phase could end in the step that receives the last result, before planning again. Contract made precise; second part on Codex (`t11b2-prompt.md`). In the T11a2 review batch the suite passed (1159, 0 failed) and one
  Valkey test failed once: it reads the keys before NautilusTrader's asynchronous write (5 of 160 under load, 0 of 40 without; older than the batch). The checks now run Valkey beside the suite, which is more load; the test is fixed, not the load. The measured
  placeholder of a pending order has volume 0 (`docs/ctrader-adapter-eval.md`), so the first blocker of L92 would have shown only with a venue that sends a volume there.
- **L94 (2026-12-23, orchestrator).** T11b `0b8c3bf` (Codex; suite 1175 passed, 0 failed, 7 of 7 Valkey). T11a2 review batch `59f95cc` and, after its recheck, `467dda2` (`tickbrew-writer`, high; suite 1178 passed): a fill of a symbol that is not
  configured restarted the comparison. T11c `db4fde5` (Gemini Neon high, second launch: the first ended without an answer because headless mode denied a read; `write.sh` now names the paths that may be read, `a21b5a3`): every check passed at its first
  run (suite 1180 passed); Sonnet found no blocker and three missing tests, given to Gemini. Neon on T11b (`review-t11b.md`): three blockers and two majors in the panic close around a catch-up, confirmed by reading: an account that was not checked could be missing from
  the summary; a position still open with the volume it had before the catch-up got no new close (side flipped, reopened, or recognized as TickBrew's own); a second loss of the link counted as recovered; an order found exactly at the cancel deadline was given up.
  Contract made precise (`32f362e`), batch on `tickbrew-writer` (high). Neon on `3c246c3` (`recheck-3c246c3.md`): after the startup leaves out a deal of an open order, the next catch-up turned `incomplete` into `current`; confirmed. Decided: it stays `incomplete`
  until the engine restarts (`462765a`), because nothing hands that deal over any more; batch prepared (`t11a1-fix6-prompt.md`). Left as they are: a repeated execution event reads one more snapshot, and events of unconfigured symbols are counted and logged as dropped.
- **L95 (2026-12-23, orchestrator).** Batches of L94 landed, each with the full check: panic close `c5bdba7` (suite 1196 passed), T11c tests `22912e5` (Gemini, 1186), adapter `c9e6cda` (1209). Neon: the six findings of T11b FIXED and one new major (new
  actions planned from a half-applied catch-up); the five of the adapter FIXED, nothing new. Contract made precise and fixed by Codex in `6ba12b8` (1211 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean). Kept as today: on the first loss of a link during a panic
  close a cancel can still be tried and fails. Maintainer, verbatim: "Esta ultima sesión ha resutado bastante eficiente en consumo de tokens, parece ser que nuestro esquema nuevo de adminsitración agéntica en el arnés ha surtido buenos efectos..."
- **L96 (2026-12-23, orchestrator).** Final verifier (`verify.sh`, Helium high, `main...17d2a93`, full test output as evidence; `verify-final.md`): S1-S10, S12 and S13 PASS, no FAIL; S11 PASS except (b) and (d), whose commands were run afterwards with the expected result (the Valkey test fails
  naming `TICKBREW_TEST_VALKEY` when it is unset; 67 CLI tests pass with `fault-switches`). Neon on `6ba12b8`: a client's close adopted by a panic close and refused during the catch-up got two actions; fixed in `5258abf`, with three findings of the verifier (an own order whose label arrives late is canceled; the `clx` question
  under `own`; `raw_positions` in the help). Neon on `5258abf`: two panic closes at once, the second ended early with `rejected`; fixed in `6a3e5e9` (suite 1216 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean; read by the orchestrator, no further Neon round). These two commits are later than the verifier's
  candidate. The catch-up after a lost link has run against the test venue only, never against the demo. The session of T9 was rehearsed on the local simulator (raw, netting, mixed, keep, cut, reversal, local orders, panic close with its question, engine down).
- **L97 (2026-12-23, maintainer, verbatim).** T9, first attempt: "Todo los comandos que mandaste me mandaron muchos errores". Cause: the orchestrator's instructions put several commands on one line separated by commas, so the commas and the next command were sent as arguments. TickBrew refused each malformed request
  with its reason and executed nothing from them; the one well-formed order (`comprar 20`) was filled. Not a product defect; the steps are given again, one command per line.
- **L98 (2026-12-23, maintainer's T9 session, local simulator, binary of `6a3e5e9`).** The maintainer pasted the whole terminal output ("Esto fue todo lo qu me salió en la terminal"), without further comments yet. Every step matched: two raw positions; one virtual `mixed` long 60 with both real ones kept; keep long; 120 after adding
  and reducing; sell 500 cut by 380 without reversal; emulated limit; panic close canceled 1 and closed 1, `complete: true`; a second one with nothing to do, `complete: true` and empty counts; engine down: position `unknown`, order and panic close refused with `engine_unavailable`. The maintainer answered `yes` to both questions, so
  the `no` answer was seen only in the orchestrator's rehearsal. Not covered by the session: `reversal`, the second account, `clx --all`, authority `own`, cTrader.
- **L99 (2026-12-23, maintainer and orchestrator).** The maintainer authorized one run on demo 49906084 for the catch-up: two minimum positions, the link cut only for that program, one of them closed from outside during the cut, everything it opened closed at the end and the account compared with its state before. Delivery: `stacked-to-main`
  (prepare the slices locally; pushing needs a new permission). Verbatim: "La idea es que todos los comandos deben ser en inglés, no español": the product has no Spanish text; the Spanish words were in a throwaway wrapper of the session kit outside the repository, now in English. Reading the session code for the run showed that a
  link lost in silence is not noticed (`serve` has no read deadline and writes keep succeeding into the socket's buffer), so positions and quotes would look current for minutes. T11 reopened with T11d (`docs/reconnect-reconciliation.md` § Noticing a silent loss), before the run. Maintainer, verbatim: "Si continúa con el trabajo pendiente si no
  hay frenos por alarmas de cuotas...". Claude session at 19%: the writer is Codex.
- **L100 (2026-12-23, orchestrator).** T11d `5c997b3` (Codex; read; suite 1219 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean; without the deadline the new test fails). Neon: NO BLOCKERS, three minors left open (a request queued exactly at the deadline ends `unknown`; a frame ready in the same poll as the deadline can lose to it; no
  test of a blocked write). The authorized demo run on 49906084 was INCONCLUSIVE and proved nothing about the catch-up: the script waited for positions to become `unknown` in the cut program, but by design they stay `open` when only the cTrader link is lost, so it stopped 60 s after the cut, before the outside close and the restore. Its cleanup
  was refused (F2), so the two positions it had opened (56370866, 56370867; 0.01 BTCUSD each) stayed open for some minutes; they were closed by id with a second start of the same tool, and the account read back flat, no working orders, as before the run (+0.22 USD in all). Found:
  F1, a lost cTrader link is not visible outside the engine log: `read positions` shows `open` and nothing says that the picture is old.
  F2, two TickBrew programs on one account on the same day give the same client order ids (`O-<date>-<sequence>`): the second one's order, close or panic close is refused by NautilusTrader ("already in the 'orders' map"), nothing is sent. A restart is not affected (it reads the used ids).
  A second demo run needs a new permission.
- **L101 (2026-12-23, maintainer, by choice of options).** A second demo run is authorized, the same as the first with the script corrected, once the fixes are in ("Sí, una más (Recomendado)"); both findings are fixed before publishing ("Los dos (Recomendado)"). T11e: the client order id gets a random part per engine start
  (`O-<date>-<sequence>-<tag>`; the sequence still follows the highest one of the day). T11f1/T11f2: the cTrader link state is shown (`docs/reconnect-reconciliation.md` § Showing it).
- **L102 (2026-12-23, orchestrator).** T11e `3b53312` (Codex, two launches: the first stopped at an assertion outside its surfaces): RED observed by the writer, diff read, suite 1221 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean; no cross review yet (together with T11f). Thread closed by the maintainer until tomorrow. Pending, in
  order: T11f1, T11f2, one Neon review of T11e and T11f, the second demo run (authorized in L101), records, publishing (`stacked-to-main`).
- **L103 (2026-12-24, orchestrator).** T11f1 `e1eace6` and T11f2 `413a4dc` (`tickbrew-writer`, Sonnet medium: the weekly Claude quota resets today; RED observed, diffs read, suites 1225 and 1232 passed, 0 failed). Neon on T11e and T11f: T11e without defects; two in T11f, both confirmed in the code: writer and reader task both declared
  the engine link lost, so a buffered line could show a dead link as live again (the double path was older and touched orders and positions too), and the first replay could lack `account_link`. Fixed in `61b0b58` (Sonnet high). Its recheck: both FIXED, and a new blocker the orchestrator had accepted while reading: a command that met the
  failed write was recorded, answered 503 and ended `unknown`, although never sent. Fixed in `7199f92`: the books refuse at once, without a record. Recheck: FIXED, NO BLOCKERS. Suite 1235 passed, 0 failed, 7 of 7 Valkey, clippy and fmt clean. The final verifier (L96) is older than T11d-T11f; for these the evidence is Neon, the suite and L104.
- **L104 (2026-12-24, orchestrator).** Second run on demo 49906084 (authorized in L101), binary of `7199f92`: PASS on every check, one run. The account was flat before. Two positions of 0.01 BTCUSD (56401523, 56401524) opened by program A; its link cut in silence, for A only; A showed `catching_up` and `connected: false` 30.4 s later (timeout 30 s);
  program B closed 56401524 meanwhile, and A kept showing its last known picture, marked as old, without guessing; 3.7 s after the link came back A had the close by itself, with the same price and result as B (49785.05, 0.05 USD), and was `current`; A then closed 56401523 (+0.38 USD). Nothing left: no positions, no working orders, read by B after the
  run. Two programs traded on one account on the same day without their order ids clashing (F2 of L100). Before the run its script was corrected: the cleanup closes only what the run can have opened, and sends a close again only after `refused`. Not covered on the demo: a panic close during a catch-up, `incomplete`, a natively netted account.
- **L105 (2026-12-24, orchestrator).** Publishing slices, stacked to main, branches `phase2/NN-<name>`: 1 `probe-hedging` (ends `91c3360`); 2 `panic-close-engine` (ends `9d52e7f`); 3 `panic-close-gateway-cli` (ends `b353de6`); 4 `restored-orders` (ends `702de75`); 5 `account-settings` (ends `2b89084`); 6 `virtual-position` (ends `0634865`); 7 `netting-execution` (ends `c0434de`); 8 `netting-gateway-orders` (ends `66aca3b`); 9 `netting-restart-cli` (ends `bb8216f`); 10 `account-authority` (ends `d773571`); 11 `external-orders` (ends `7704624`); 12 `catch-up-adapter` (ends `cb9a52b`); 13 `catch-up-engine` (ends `32f362e`); 14 `catch-up-visible` (ends `3a6d988`); 15 `link-state` (ends at the branch head). Each boundary passes clippy with `-D warnings`, fmt and the whole
  suite on its own. Every slice is over the 400-line budget (1000 to 13100 changed lines, 13 of them over 2800): one slicing pass, no smaller cohesive split, so they need the maintainer's `size:exception`. Scan of everything to be published: no emails, tokens or home paths; author and committer are the noreply address in every commit. The last three merges made
  on GitHub carry another address of the maintainer: the next ones use `gh pr merge --merge --author-email <noreply>` and the first merge is checked before the second. Nothing pushed: the maintainer decides.
- **L106 (2026-12-24, orchestrator and maintainer).** Published with the maintainer's permission: PRs #58 to #72, CI green on each, merged in order; `main` is `0c404c2`, the branch plus the README of #57. The 15 merge commits carry the noreply address. **This feature is closed; phase 2 of VISION is not:** still to build are the
  egui-charts client with its CLX control, brackets, the crossed-stop policy for users, the custody and portfolio overlays, the first workspace with time, range, tick and volume bars, and the automated control of the client.
  Second verifier run (`verify.sh`, Helium high, `17d2a93...0c404c2`, test output and the demo run as evidence): S2, S4, S11 (e) and S13 with its five parts PASS, no FAIL; S11 (b) and (d) by running the two commands it asked for. Five minors, left for a follow-up unit: a panic close that adopted another one's close after the catch-up may send one
  extra close when the venue refuses it, against `docs/reconnect-reconciliation.md` § Panic close; the write deadline of the silence probe counts from the last frame, and no test covers a blocked write; the order id tag has 24 bits, so "never share" means a chance of about 6 in 100 million for two starts on one day; no test reads `<account>/link` through the
  CLI, nor after a rename. Not run on the demo: a panic close during a catch-up (needs a permission; best after the first minor is fixed).
  Codex: its sign-in is refused ("Your access token could not be refreshed") and its quota is no longer listed; whether the subscription ended cannot be told from here. The maintainer retires it and asks to start measuring Claude and Gemini as writers. Rule 6 of `CLAUDE.md`: turns A (Claude Sonnet) and B (Gemini Neon high) within each class of unit, reviewed by the
  other provider, one row per unit in `docs/progress/writer-units.csv`. The first eight rows come from L85, L86, L94, L95 and L103; they are not a comparison yet: the units differ in class and size, and only Claude has written `delicate` ones.
