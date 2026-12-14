# Raw ticks and explicit throttling (former ctrader-adapter T8), with the inherited engine follow-ups

Objective: every tick an adapter delivers reaches a raw watcher in order, with `ts_event` and `ts_init`; throttling
is only the explicit `conflate_ms` a watcher asks for; plus the engine and session follow-ups carried from
`ctrader-adapter` L18-L20. Branch: `feat/raw-ticks` from `main` `69a6032`. Delivery: `ask-on-risk`. Test runner:
`cargo test` (`CARGO_BUILD_JOBS=2`); client `npx vitest run` when the client changes.

## Specs

- **S1 — Origin and scope.** Maintainer choice, verbatim: "T8 ticks crudos (Recomendado)" for the option "S10: cada
  tick llega en orden al watcher, conflate_ms explícito, cierre 1013 lagged, tamaños «—». Recomendado: es del
  servidor, no depende de qué cliente elijamos, y range bars y footprint lo necesitan en cualquier gráfico." Then,
  verbatim: "Continuemos con afinar el desarrollo de nuestro Gateway / server y estoy de acuerdo con explorar antes
  de seguir desarrollando la integración con Vela, el spike de egui-charts." The requirement is S10 of
  `odd/tasks/ctrader-adapter.md` (maintainer, verbatim, L7 there): "bars o ticks, la idea es que manejemos data a
  nivel tick.. en un futuro podriamos agregar a Vela nuestro propio plugin para orderFlow, barras de rango, etc. La
  idea de ser nuestra propia terminal de trading es que nosotros administremos que hace throttling y que no del
  datastream que nos entregue cada adaptador, exchange, etc..." Contract: `docs/namespace-v2.md` § Data streams.
  Not in scope: `trades` and `depth` streams, derived bars, recording, any client change (the client already shows
  "—" for an absent or zero size, `client/src/names.ts:43`).
- **S2 — No silent gap between the cTrader session and the data client.** Today spots travel on the session's
  `broadcast` of 1024 (`crates/tickbrew-ctrader/src/session.rs:703`); a lagging receiver loses ticks
  (`crates/tickbrew-ctrader-adapter/src/client.rs:323-331`: counted, sides cleared, resync). Spot delivery from the
  session to its data client becomes lossless and ordered (for example a dedicated unbounded `mpsc` for spots;
  other session events may stay on the broadcast). If any bounded buffer remains on the tick path, overflow must
  be visible downstream (never a silent gap). The hop from the data client into NautilusTrader
  (`try_get_data_event_sender`, `nautilus-common` 0.69.0) is audited in the cargo registry sources and its buffer
  recorded in the report; the msgbus handler (`crates/tickbrew-engine/src/node.rs:1550-1574`), the engine's
  forwarder and socket queue (unbounded, `server.rs:388`) and the Gateway link reader keep every tick in order.
- **S3 — `ts_init` on every quote.** `EngineMessage::Quote` gains `ts_init` (integer nanoseconds): NautilusTrader's
  `QuoteTick.ts_init` for cTrader; the simulated series uses its own `ts` for both. The Gateway quote JSON
  (`crates/tickbrew-gateway/src/market.rs:60-63`) carries `ts_event` and `ts_init`. Protocol stays v1 (additive);
  a Gateway that receives a quote without `ts_init` (older engine) omits it rather than failing.
- **S4 — Sizes only when the source has them.** cTrader spots carry no sizes and NautilusTrader's `QuoteTick` gets
  `0` (`client.rs:295-296`). The engine sends `bid_size`/`ask_size` only for sources that provide them (the simulated
  series does); for cTrader they are absent on the engine wire and the Gateway omits them from the quote JSON.
  Maintainer choice (ctrader-adapter L10), verbatim: "0 = sin dato, mostrar «—» (Recomendado)".
- **S5 — Explicit conflation.** `watch <instrument>/quotes?conflate_ms=N`, N an integer 10-10000 (anything else,
  including a non-integer, `400` `invalid`), delivers at most one message per interval: the last tick of the
  interval, with `"conflated":k` (k ≥ 1, the number of ticks it stands for; an interval without ticks sends
  nothing). Raw (no parameter) is the default and unchanged: every tick, in order, no `conflated` field. A raw
  watcher that falls behind is closed `1013` `lagged` (already `crates/tickbrew-gateway/src/http.rs:346-349`); a
  conflated watcher never lags (its sampler keeps only the latest). `conflate_ms` on any other path is `400`
  `invalid`. `read` of quotes is unchanged (the last quote).
  - AC (S2-S5): a test that N quotes injected at the engine (N well above the Gateway's per-topic broadcast of 256
    is not required; use N = 200) reach a raw watcher as N messages in order; a cTrader-path test that a burst of
    spots larger than 1024 from the scripted server reaches NautilusTrader without loss and in order; a conflated
    watch test (count of messages, last value and `conflated` per interval) with a controlled clock or generous
    margins (no flake); `conflate_ms` bounds and non-integer; the lagged close; `ts_init` present on both sources;
    a cTrader quote without `bid_size`/`ask_size` and a simulated quote with them.
- **S6 — Engine and session follow-ups** (ctrader-adapter L18-L20, each with a test):
  - F1: `a_non_socket_file_at_the_path_fails_fast_before_the_node_starts`
    (`crates/tickbrew-engine/tests/ctrader.rs:873-889`) writes the file before spawning the engine (race removed).
  - F2: `server::check_free` (`crates/tickbrew-engine/src/server.rs:225`) fails fast, before the node starts, when
    the socket path's parent directory is missing, as `bind` would.
  - F3: `--command-log` is opened before `server::bind` (`crates/tickbrew-engine/src/lib.rs:136-155`), so a failing
    open leaves no socket file.
  - F4: `Session::release_spots` (`crates/tickbrew-ctrader/src/session.rs:830-847`) goes through the rate limiter
    like every other request.
  - F5: Gateway user `settings.accounts.<id>` accepts the id of a configured `ctrader` entry
    (`crates/tickbrew-proto/src/config.rs:489-498`, `crates/tickbrew-gateway/src/config.rs:179-183`); the setting is
    stored, and it has no effect while cTrader trading is off.
  - F6: the engine refuses a credentials file that lies inside a git working tree (the file or any ancestor
    directory holds `.git`), with a clear error naming the rule, not the contents. Assumption: "outside any
    repository or workspace" (`docs/protocol-v1.md` § cTrader account) is enforced as "not inside a git working
    tree".
- **S7 — Docs.** `docs/gateway-api-v1.md` (quotes: `ts_init`, absent sizes, `conflate_ms`, `conflated`) and
  `docs/protocol-v1.md` (`Quote.ts_init`, optional sizes; F5, F6 rules), written by the orchestrator from the
  writers' reports and checked against the code.

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T1 | S2-S5, S6 F4 | tickbrew-writer (agy Claude quota spent until about 2026-12-18); Risk: item 4 (async ordering of the tick path, session channel) → verifier | done (verifier PASS; Neon: no blocker, one batch, recheck 5/5 FIXED) | `00a7a9a`, `670f3b2` |
| T2 | S6 F1-F3, F5, F6 | tickbrew-writer, in parallel with T1 (disjoint surfaces); Risk: item 2 (credentials location rule) → verifier | done (verifier PASS; same batch and recheck) | `d381feb`, `670f3b2` |
| T3 | S7 | orchestrator | done | `6b4c838` |

Route evidence: CLAUDE.md rule 3 sends Rust source to a writer. T1 and T2 are independent units with disjoint
surfaces (T1: `tickbrew-ctrader` session, `tickbrew-ctrader-adapter`, `tickbrew-proto/src/lib.rs`, engine
`node.rs`, Gateway market/http/adapter; T2: engine `server.rs`/`lib.rs`/`tests/ctrader.rs`, `tickbrew-proto/src/config.rs`,
Gateway `config.rs`, `tickbrew-ctrader` credentials loader), each several files with tests: Writer trigger (a).
F4 stays in T1 because it touches `session.rs`. Forecast: about 900 authored changed lines (T1 about 600, T2 about
300), above 400: the delivery strategy applies when the maintainer asks to publish.

## Log

- L1 (2026-12-14): Maintainer request, verbatim: "Listo, ya funciona, sigo probando y encuentro un funcionamiento
  normal, entiendo que TickBrew aún no tiene estilos, workspace, ni muchos elementos que lo hagan un atrminal aún
  funcional para operar el instrumento, dicho esto ya puedes cerrar el gateway y los procesos que tenga ligados y ya
  no usemos. Como dato adicional cambia el background color del azúl que me supongo es el branding instucional a un
  negro para que empate con el default de vela por el memento, si se llega a cambiar a light usaremos el blanco
  tradicional, asi se vería uniforme todo el pseudo workspace de bootstrap. Ya revisé e hice Merge de tus PR's,
  verificalo. Continuemos con afinar el desarrollo de nuestro Gateway / server y estoy de acuerdo con explorar antes
  de seguir desarrollando la integración con Vela, el spike de egui-charts. Si el desarrollador nos lo permite,
  nuestro proyecto bien puede servir como uno de sus primeros test-beds con un cliente real en vivo con un conector
  usando un exchange real (cTrader). Continúa." The background colour is a separate small branch
  (`style/client-theme`); the egui-charts spike follows this feature.
- L2 (2026-12-14): Scout (`tools/agy/scout.sh`, Gemini) mapped every hop
  (`/home/xel/Dev/TickBrew/.handoff/raw-ticks/scout-hops.md`); spot-checked: Gateway per-topic `broadcast(256)`
  (`module.rs:51`), the `1013` `lagged` close (`http.rs:346-349`), `EngineMessage::Quote` without `ts_init`
  (`proto/src/lib.rs:278-288`). The only silent gap is the session's spot broadcast (S2); the simulated generator's
  `interval` with `MissedTickBehavior::Delay` is a simulation parameter, not throttling. T1 and T2 launched in
  parallel on tickbrew-writer.
- L3 (2026-12-14): Both writers returned inside their surfaces; committed T2 `d381feb` then T1 `00a7a9a`; parent
  seam check `cargo test --workspace`: 33 suites, 479 passed, 0 failed. T1: spots move from the session broadcast
  to a lossless unbounded `SpotFeed` (`Session::subscribe_spot_feed`; `Connected`/`Disconnected` ride the same feed
  so they stay ordered with spots; `SessionEvent::Spot` and the data client's `events_lagged` removed); NautilusTrader's
  data sender is an unbounded `mpsc` (`nautilus-common` 0.69.0 `live/sender.rs:38`, created in `nautilus-live`
  `runner.rs:290`), so no bounded buffer remains between the venue socket and the Gateway hub; `EngineMessage::Quote`
  gains optional `ts_init` and optional sizes (a zero size is left off); `conflate_ms` through a new default
  `Module::watch_with_query`, parsed after authorization; the sampler in `http.rs` sends the initial quote with
  `"conflated":1` and adds lagged ticks to `conflated` instead of closing (decisions not in the spec, kept for review);
  the scripted server's push buffer was raised to 65536 and panics on overflow (it dropped pushes silently, hiding
  the S2 loss). RED: S2 burst of 5000 spots failed against the old session (loss/order), S5 tests failed before the
  sampler, S3/S4 compile-level, F4 written without an observed RED. Differential against the base (simulated SYN,
  seed 7, 6 s): only `ts_init` added. T2: F2 `check_free` checks the socket's parent (exit 1, `NotFound`), F3 command
  log opened before `bind` (RED: socket stayed on disk), F5 `UserSettings::validate` takes the `ctrader` list
  (public signature change, single caller), F6 `ConfigError::InsideGitWorkingTree` in the shared loader before
  opening the file (canonicalized, ancestors checked for `.git` file or directory; engine exit 2; the probe gets it
  too). No test for a socket parent that is a file. Docs for S7 written (`gateway-api-v1.md` quotes and settings,
  `protocol-v1.md` quote, transport, credentials). Independent verifier (items 2 and 4) and Neon running.
- L4 (2026-12-14): Neon (`neon-r1.md`): no blocker; majors — a symlink inside a git tree pointing outside is
  accepted, canonicalize-then-open-original TOCTOU, the conflated `select!` (`biased`, events first) starves the
  interval timer and client close during a burst and can send a stale pre-lag quote; minors — `.git` probe fails open
  on unexpected I/O errors, spot feeds stay open after a fatal close. Pre-existing, carried: a one-sided spot received
  during a failed reconnect handshake can pair across reconnects; `--socket ""` passes `check_free`. Independent
  verifier (items 2 and 4, black-box on a 1 ms simulated series and engine probes with fake secrets; scratch
  `/tmp/tmp.ljYnLt1V4O`): S2-S6 PASS, no blocker, workspace 479 passed; 5001 raw quotes in order; `conflate_ms`
  bounds, `403` before `400`, `1013` `lagged` confirmed; advisories A1 `read` ignores `conflate_ms` (decision: `400`
  "conflate_ms applies to watch only"), A2 `watch` of an instrument path is `404` (kept: that path is not watchable),
  A3 the command log opens after the node starts (kept: no socket is left, which is what F3 requires), A4 = Neon's
  symlink, A5 = Neon's TOCTOU. Kept decisions to show the maintainer: a conflated watch's initial message carries
  `"conflated":1`; a lagging conflated watcher folds the lost ticks into `conflated` instead of closing. One
  correction batch (`fix1.md`) sent to tickbrew-writer with all five Neon items, A1 and the verifier's probes as
  regression tests; docs updated for A1 and the symlink rule.
- L5 (2026-12-14): Correction batch committed (`fix1.md`, all five Neon items and A1; RED observed for the symlink
  row, the burst cadence (0 messages during a 122,523-tick burst before the fix), feed closure and `read` with
  `conflate_ms`; the fail-closed probe and the reconnect ordering test pin behavior that already held). Writer:
  workspace 486 passed, 0 failed; parent re-ran `namespace conflate` (6 passed) and `credentials` (11 passed). The
  burst test uses wall-clock margins (5-25 messages in 1.5 s), not stress-tested. S7 docs committed with this
  entry. Next: Neon recheck limited to the batch items.
- L6 (2026-12-14): Neon recheck (`neon-r2.md`) limited to the batch: 5/5 FIXED, `read` rule verified, no blocker.
  New, carried to the next task that touches `crates/tickbrew-ctrader/src/credentials.rs` (no second batch): a
  chained double symlink (`outside/dirlink -> repo/sub`, then `repo/sub/link-out.toml -> outside/c.toml`) loads,
  because the canonical form of each lexical parent is checked but not its ancestors (fix: extend with
  `real.ancestors()`); and `an_unprobeable_git_marker_fails_closed` cannot fail (the `0o000` directory makes
  `canonicalize` fail first, and its root check runs after restoring the mode; fix: unit test of `holds_git_entry`).
  Carried from L4: a one-sided spot during a failed reconnect handshake can pair across reconnects; `--socket ""`
  passes `check_free`; the command log opens after the node starts. All tasks done; the feature is ready to publish.
- L7 (2026-12-14): Maintainer choice, verbatim: "stacked-to-main en 2 PRs (Recomendado)". `d381feb` checked alone
  (`cargo check --workspace --tests` in a detached worktree: ok). #30 `feat/raw-ticks-1-engine` (`03c125d`..`d381feb`,
  T2, +363/-23) → `main`; #31 `feat/raw-ticks` (..this commit, T1, batch, T3, +1114/-120, size exception
  recommended) → `feat/raw-ticks-1-engine`. Next feature: the egui-charts spike.
