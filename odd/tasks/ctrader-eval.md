# cTrader evaluation

Objective: close the two hardening-v0 L34 follow-ups, then evaluate cTrader as the first broker adapter for
NautilusTrader (study and design; a prototype is decided afterwards). Branch: `feat/ctrader-eval` (from `df6f4d8`).
Delivery: `ask-on-risk`. Test runner: `cargo test`, Vitest and `npm run typecheck`, Playwright `npm run test:real`.

## Specs

- **S1 — Scope.** Maintainer chose "Evaluación cTrader + pendientes L34 como T1 (Recomendado)" and, for the
  evaluation, "Estudio y diseño primero; prototipo después (Recomendado)". Out of scope: Windows and macOS server
  support; any live connection to cTrader, and any credential (client id, secret, token) in the workspace.
- **S2 — No engine left behind in e2e-real (L34 item 1).** Today a timed-out `tickbrew serve` that the e2e-real
  setup kills with `SIGKILL` leaves its engine child, which exits only on stdin EOF after the scratch root is removed.
  - Requirement: after the e2e-real setup or teardown kills a serve, no process of that serve (serve or engine)
    remains, and the scratch root is removed only after they exited.
  - Architect decision: fix it in the test harness, not in the server: spawn the serve as the leader of its own
    process group and signal the whole group (`SIGTERM`, then `SIGKILL` on timeout). The server's shutdown
    behavior is unchanged.
  - AC1: a test where the serve ignores or outlives `SIGTERM` shows that after the kill no process of its group
    remains; `npm run test:real` passes 3 runs in a row and leaves no `tbr-*` scratch directory and no `tickbrew`
    process; `npm run typecheck` passes.
- **S3 — Node types match the CI runtime (L34 item 2).** `@types/node` is 26 while CI runs Node `22.23.4`.
  - Requirement: pin `@types/node` to the 22.x line in `client/package.json` and the lock file.
  - AC2: `npm ci --ignore-scripts`, `npm test` and `npm run typecheck` pass; the CI run on the pull request is green.
- **S4 — cTrader adapter evaluation.** A design contract `docs/ctrader-adapter-eval.md` that answers:
  - the cTrader Open API transport, framing, heartbeat, and `.proto` source and license;
  - application registration, the OAuth flow for account tokens, token refresh, and whether a demo account is
    enough;
  - market data, symbol metadata, and the encoding of prices and volumes against TickBrew's wire rule (decimal
    strings, integer nanoseconds);
  - order types, time in force, amend and cancel, execution events, client order ids, and hedging vs netting;
  - reconciliation after reconnect, mapped to the NautilusTrader 0.69.0 report flow;
  - the NautilusTrader 0.69.0 Rust traits and registration a custom adapter implements, and how it would plug
    into TickBrew's engine;
  - rate limits and existing Rust crates;
  - the raw position and deal data cTrader gives for VISION.md's position views and campaign breakeven (position
    ids on hedged and netted accounts, deals with close details, gross PnL, commission, swap), and whether
    NautilusTrader 0.69 positions and portfolio (OMS type, realized PnL, commissions) can serve as TickBrew's
    internal ledger to cross-check them (L6);
  - the established name of the campaign breakeven (L7), with how IBKR, TradeStation and TradingView paper
    accounts label and compute it (with or without commissions, realized PnL included), and why brokers routed
    through CQG (for example AMP) do not show it; the result names the future setting and its variants;
  - risks, open questions, a verdict (go / no-go / conditional), and the smallest prototype with what the
    maintainer must provide for it. The prototype targets a cTrader demo account at Fusion Markets or FP Markets
    (L4); the maintainer's funded live accounts are never used by this feature.
  - Every material claim cites a source URL or a `path:line`; unverified claims are marked unverified.
  - AC3: the document covers every point above, a Neon review finds no blocker, and the maintainer gets the
    prototype decision as a choice window.
- **S5 — Role chain.** As in `CLAUDE.md`: code, tests and lock files go to `tickbrew-writer` (agy Claude quota
  spent until 2026-12-11 15:27Z; agy never a gate); agy Hydrogen scouts; agy Neon reviews; the orchestrator writes
  the design contract in `docs/`.

## Tasks

Forecast: T1 ~60 authored changed lines, T2 ~250 (document). Under the ~400-line slice.

| ID | Specs | Route | Risk | Status | Evidence |
| --- | --- | --- | --- | --- | --- |
| T1 | S2, S3 | `tickbrew-writer`; Neon review | item 6 (test infrastructure), item 5 (dependency pin) | done | `9ab4e33`, `dfc021f` (L10, L12) |
| T2 | S4 | orchestrator from two Hydrogen scouts; Neon review | none (passive document) | done | `12f89cf`, `ff29a13`, closing commit (L11, L12, L14) |

Writer trigger: T1 is one unit of about 60 lines; T2 is the orchestrator's document. No parallel writers.

## Log

- **L1 (2026-12-10, maintainer request, verbatim):**
  > Retoma TickBrew en main (último commit df6f4d8, árbol limpio, sin PRs abiertos).
  > Lee CLAUDE.md, VISION.md y odd/tasks/hardening-v0.md (cerrado, log L1–L34; mira
  > sobre todo L34 con los pendientes). Recupera el contexto de Engram del proyecto
  > tickbrew: el espejo odd/hardening-v0/tasks, config/github-remote, config/ci y
  > workflow/merge-before-clear.
  >
  > Las features walking-skeleton (PRs #1–#6) y hardening-v0 (#7–#11) ya están en
  > main con merge commits, y el CI de GitHub Actions corre en cada PR y en cada push
  > a main.
  >
  > Propónme la siguiente feature con una ventana de opciones, con tu recomendación
  > primero. Candidatas: soporte de servidor para Windows/macOS (excluido de
  > hardening-v0), los pendientes de L34 (proceso del motor que sobrevive en
  > e2e-real tras SIGKILL; @types/node 26 contra Node 22 en el CI) y los siguientes
  > pasos de VISION.md (por ejemplo evaluar el adaptador de cTrader).
  >
  > Antes de lanzar writers revisa cómo va la cuota de agy; si está agotada, usa
  > tickbrew-writer directo (regla 6: agy nunca nos frena). Mantén el ciclo commit →
  > revisión de Neon → un solo lote de corrección → segunda revisión, y pídeme
  > autorización antes de hacer push o abrir PRs. Antes de cerrar el chat, lístame
  > los PRs pendientes en orden de merge.
- **L2 (2026-12-10, choices, verbatim):** feature: "Evaluación cTrader + pendientes L34 como T1 (Recomendado)";
  scope: "Estudio y diseño primero; prototipo después (Recomendado)". `agy usage`: Claude and GPT weekly 0% until
  2026-12-11T15:27Z; Gemini weekly 72%, five-hour 59%.
- **L3 (2026-12-10, quota pause, verbatim):** "La cuota en Claude tambien ya está cerca de solo un 10%, con el reset
  de 5h en 39 minutos. Evalua que puedes hacer con este restante y que dejar pendiente para cuando tengamos
  refresco en esos 40 mins." Done before the reset: this document, its mirror, two Hydrogen scouts launched in the
  background (Gemini quota, no Claude quota): NautilusTrader 0.69.0 adapter traits and TickBrew's engine
  (`scout-nautilus-adapter.md`), and the cTrader Open API (`scout-ctrader-api.md`), both in the session scratchpad.
  Deferred to after the reset: launching the T1 writer, reading the scout output and writing T2.
- **L4 (2026-12-10, maintainer input, verbatim):** "Para dato adicional a los scouts, cTrader lo podemos probar de ya
  con data y cuentas demo pues cuento con 2 cuentas abiertas, con muy poco fondeo en fussion markets y en
  FPmarkets, cualquiera de los dos puede ser valido para las pruebas en sus demos." Effect: S4's prototype targets
  a demo account at either broker. Still to confirm in T2: whether the Open API application (client id and
  secret) is registered per cTrader ID independently of the broker, and how long Spotware's approval takes.
  Credentials stay outside the workspace (`CLAUDE.md` rule 7).
- **L5 (2026-12-10, scout results):** both Hydrogen scouts exit 0 (the first Nautilus attempt was auto-denied a
  non-allow-listed command and was relaunched with "only ls/cat/head/tail/wc/grep/rg/find, no pipes"). Raw output,
  untrusted, copied to `/var/tmp/tickbrew-ctrader-eval/`. Spot check: `pub trait ExecutionClient` at
  `nautilus-common-0.69.0/src/clients/execution.rs:107` and `async fn generate_mass_status` at `:458` confirmed.
  Key findings for T2: Nautilus 0.69 has no pure-Rust live adapter to copy (only the sandbox client and PyO3
  wrappers); a custom adapter implements `DataClient` and `ExecutionClient` plus factories registered via
  `LiveNodeBuilder::add_data_client` / `add_exec_client`; `nautilus-network` offers `SocketClient` (TLS, framing,
  heartbeat, reconnect), `WebSocketClient` and a GCRA rate limiter. cTrader: protobuf over TLS TCP or WebSocket at
  `demo.ctraderapi.com:5035`, 4-byte length prefix, heartbeat every 10 s; `.proto` MIT; app registration needs
  manual Spotware approval (duration unverified); OAuth access token ~30 days, refresh token; spot prices are
  integers scaled by 10^5, order prices `double`, volumes in cents; `clientOrderId` up to 50 chars; hedged vs
  netted accounts; `ProtoOAReconcileReq` and `ProtoOADealListReq` for reconciliation; 50 req/s, 5 req/s for
  history. Rust crates: `ctrader-rs` (MIT, 0.1.2), `ctrader_connector` (LGPL-3.0, 0.3.10). The 10^5 scale, the
  order-price `double` and the tick-history encoding must be checked against the `.proto` files in T2. Next:
  fresh chat after the Claude 5h reset (L3); T1 writer, then T2 document.
- **L6 (2026-12-10, new product direction, verbatim answers):** campaign: "No, la campaña la define el trade
  abierto por si mismo con una o varias posiciones que permanezcan aún abiertas en el mismo tiempo. En una cuenta
  headging de cTrader estas se reportan separadas o aisladas, en una Netting van de la mano de una sola linea (el
  caso de futuros en CME también). La campaña se cierra hasta que no existe ningúna posicion abiertas al mismo
  tiempo, esto es discrecionalidad del trader o algoritmo, no del registro de la campaña. La campaña que Tickbrew
  debe registrar en su propia cuenta virtual y reportarla si así se elige en el gráfico solo debe calcular con
  precisión el verdadero breakeven contando todas las posiciones abiertas y parcialmetne cerradas en función al PnL
  real del portafolio. Este feauture puede ser diseñado en conjunto con la capacidad de TickBrew de copy-trading,
  donde en un determinado gráfico se realize la ejecución y en las cuentas seleccionadas se realizen las mismas
  ejecuciones, importando o no (otro setting) si es el mismo instrumento u otro (Si es otro instumento el que
  ejecuta el copy, las limit tendrían que ser reemplazadas por market orders en otros instumentos al no validarse
  el precio exacto)." Registration: "Como recomendaste en la primera seleccion: VISION.md + que T2 documente, con el
  matiz de que este feauture no solo aplica para cTrader, sino para todo aquel conector que reporte directo del
  broker posiciones aisladas a sus ID's. Me supongo Tickbrew debe llevar su propiio portafolio virtual interno que
  sirva de cotejo para los portafolios o ledgers que reporte cada conector, quizas el mismo que usemos en las sims
  de nautilustrader." Effect: VISION.md gains the position-views and campaign-breakeven principle and the copy
  trading direction; S4 gains the raw-data bullet. The views, breakeven and copy trading are later features, not
  this one. Design note for later: a NautilusTrader netting position closes at net zero, while a campaign on a
  hedging account stays open while a long and a short are both open, so the ledger must track the campaign itself.
- **L7 (2026-12-10, maintainer input, verbatim):** "Exacto, este tipo de Breakeven tiene un nombre, no lo recuerdo
  pero puedes investigarlo para las settings y clasificarlo correctamente. Las cuentas demo de TradingView así
  operan, brokers que no usan intermediarios como CQG en USA también reportan su real breakeven line por campaña
  abierta como IBKR y TradeStation, y por esto AMP u otros usando CQG no lo pueden hacer al no tener acceso directo
  al ledger oficial del portafolio del cliente menos sus comisiones contractuadas." Effect: S4 gains the naming
  bullet; researched in T2 with web sources. Claude 5h quota refreshed; the work continues in a fresh chat.
- **L8 (2026-12-10, maintainer's Google AI research):** pasted summary saved verbatim (untrusted, unverified) to
  `/var/tmp/tickbrew-ctrader-eval/google-ai-breakeven.md`. It classifies three models: isolated tickets by position
  id (cTrader, MT4/MT5 hedging: one line per ticket, no global breakeven), standard netting (CQG, Tradovate,
  NinjaTrader: one volume-weighted average line of the open position), and an "adjusted breakeven" (Sierra Chart,
  IBKR TWS: the line absorbs session or cycle realized PnL, commissions, fees and swaps, and can aggregate by
  account or strategy). It gives no single established name. Orchestrator notes for T2: the "VWAP average with
  FIFO on partials" wording mixes two lot-matching methods (FIFO changes realized PnL, not the average of an
  average-cost position); every vendor claim needs a primary source; its "session" scope differs from L6's
  campaign (open until no position remains), so the setting must name the scope.
- **L9 (2026-12-10, maintainer decision, verbatim):** "Si, sesión puede bien ser un día corriente de "corte" o
  simplemente la campaña medida como "cualquier numero de posicion o posiciones abiertas al mismo tiempo hasta que
  no exista ninguna". Creo que con esto ya dejamos claro el concepto." Effect: the breakeven scope is a setting
  with two values, campaign or daily session cut; VISION.md updated. Concept closed.
- **L10 (2026-12-10, T1 evidence):** `agy usage`: Claude and GPT weekly 0% until 2026-12-11T15:27Z, so T1 ran on
  `tickbrew-writer`. The harness spawns each serve `detached` and `killAndWait(child, ms, { group: true })` signals
  the group (SIGTERM, SIGKILL after `termMs`), `teardownGroups` removes the root after every group is gone;
  `@types/node` 22.20.8 (lock: `@types/node` and `undici-types` only). RED: the new group test timed out against
  the old SIGKILL-the-leader code (orphaned grandchild kept the pipes open). Writer checks: `npm ci
  --ignore-scripts` OK; `npm test` 65/65; `npm run typecheck` OK; `npm run test:real` 3 runs, 5/5 each, no `tbr-*`
  root and no `tickbrew` process left. Parent spot check: `vitest run tests/e2e-real-setup.test.ts` 13/13.
  Commit `9ab4e33`.
- **L11 (2026-12-10, T2 written):** `docs/ctrader-adapter-eval.md`, verdict conditional go. Verified against the
  `.proto` files at `a9676f2`: spot prices and relative SL/TP in 10^5, order and position prices `double`, volumes
  in cents, money in `10^moneyDigits`; tick history timestamps are deltas (price deltas only per Spotware staff).
  Scout error corrected: `MARKET_ON_OPEN` is a time in force, not an order type. `nautilus-network`'s
  `SocketClient` frames by suffix, so the prototype uses WebSocket. Breakeven research: no single standard name;
  Sierra Chart's "theoretical open position average price" is exactly the gross campaign breakeven, and its "flat
  to flat" is the campaign scope; IBKR's average price absorbs commissions, not realized PnL; L7's claims for IBKR,
  TradeStation, TradingView paper and CQG stay unverified. Setting proposed: `breakeven.method`
  (`broker`/`average`/`campaign`), `breakeven.scope` (`campaign`/`session`), `breakeven.costs`
  (`gross`/`net-reported`/`net-modeled`). Raw web pages and `.proto` copies in `/var/tmp/ctrader-web/` and
  `/var/tmp/ctrader-proto/`.
- **L12 (2026-12-10, reviews):** T1 Neon pass 1 (`neon-t1-r1.md`): no blockers; 3 major + 1 minor (EPERM and
  unsettled `start()`, re-signalling a reaped process group, a test that could pass without the grandchild, drain
  budget). One correction batch on `tickbrew-writer`, commit `dfc021f` (RED for the new no-re-signal test: guard
  removed → `expected [[-799296,'SIGTERM'],…] to deeply equal []`); `npm test` 66/66, typecheck OK, `test:real` 3/3
  runs green, no process or `tbr-*` left. Pass 2 (`neon-t1-r2.md`): all four fixed, NO BLOCKERS; one new minor
  (the no-re-signal test's `finally` SIGKILLs the group unconditionally) left as a follow-up, per the one-batch
  rule. T2 Neon: two attempts were cancelled by denied tools (a command, then a read outside the repository); the
  third, limited to repository files, found 2 blockers (uncited load-bearing claims, including the scout's "no
  pure-Rust adapter"; section 7 understated the Gateway and protocol changes) and 3 major (reconnect missed
  cancels and expiries, IBKR average formula, currency and sign of reported costs) plus minors. Correction batch:
  citations added; NautilusTrader does publish `nautilus-okx` and `nautilus-bybit` 0.69.0 (crates.io), so the
  claim now covers only TickBrew's dependencies; section 7 lists what must grow; reconnect adds the order list and
  order details; new worked example with four distinct lines (buy 2@100, buy 1@106, sell 2@110, buy 1@114 →
  110/108/105/100).
- **L13 (2026-12-10, maintainer, cTrader registration, verbatim):** "Estoy llenando el formato que ctrader pide para
  agilizar el registro de Tickbrew. Ayudame a llenar los campos y evalua si el URL que les publiquemos sea el propio
  de github. Para este fin, debemos hacer público el repositorio y darle de ya un README.md inical con el logo y la
  descripción de nuestro proyecto." Choice: "https://github.com/tickbrew (Recomendado)" (org profile; the code
  repository stays private because its history carries the author email). Licensing: "Sobre las licencias,
  conservemos las de legacy para nuestro actual proyecto, todo open-source..." → branch `chore/license-readme`
  (`ac2c530`): AGPL-3.0-only code and docs, CC BY-SA 4.0 logo, README. Org profile repository prepared locally
  (`../tickbrew-dotgithub`, noreply author), not yet on GitHub.
- **L14 (2026-12-10, T2 closed):** Neon pass 2 (`neon-t2-r2.md`): all ten prior findings fixed, NO BLOCKERS; the
  residual minor (scout-only retry, backoff and keyed quotas not marked) fixed in the closing commit, which also adds
  the registration guide the maintainer shared (https://help.ctrader.com/open-api/api-application/): "submitted"
  until Spotware answers by email, redirect URIs added after approval, default redirect only for the Playground.
  AC3 remaining: the prototype decision window.
- **L15 (2026-12-10, AC3 decision window, verbatim choices):** prototype: "Sí, demo en Fusion Markets
  (Recomendado)" (open the prototype feature now; credential-free parts proceed while Spotware reviews the
  application; the live connection waits for approval). Publishing: "Perfil tickbrew/.github (Recomendado)" only:
  public repository `tickbrew/.github` created and `8f60316` pushed (noreply author); `https://github.com/tickbrew`
  shows the profile. No push or PR of `feat/ctrader-eval` or `chore/license-readme` was authorized. ctrader-eval is
  closed; the prototype continues in `odd/tasks/ctrader-probe.md`.
