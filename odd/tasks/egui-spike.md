# Feature: egui-spike

Objective: measure whether egui-charts 0.3.0-alpha.2 can be TickBrew's client, with a native read-only app over
the Gateway against the cTrader demo 49906084. Branch: feat/egui-spike from main 7163415 (raw-ticks #30 and #31
merged), since the spike reads the new Quote shape. Worktree: ../tickbrew-egui-spike. Delivery: ask-on-risk.
Test runner: cargo test inside spikes/egui.

## Specs

- S1 Separate workspace: `spikes/egui/` with its own `[workspace]`, listed in the root `exclude`, so that
  egui, wgpu and egui-charts never enter the root Cargo.lock, CI or `cargo test --workspace`. Pin
  `egui-charts = "=0.3.0-alpha.2"` with `default-features = false, features = ["widget"]`. The `studies` feature
  is measured as an option. Path dependency on `crates/tickbrew-proto`. Build with `CARGO_BUILD_JOBS=2`.
- S2 `tickbrew-client` crate (in spikes/egui): a typed Gateway client. It sends the bearer token, does `read`
  over HTTP `/v1/ns/<scheme>/<segments>` and `watch` over WebSocket with the subprotocols
  `tickbrew.v1, bearer.<token>`. It uses the tickbrew-proto types. The transport sits behind a trait, so that a
  wasm transport can be added in T5. Close codes 4403, 4410 and 1013 (lagged) reach the caller as typed errors.
- S3 `tickbrew-egui` app (eframe, native): enter the server URL and token; SymbolSearch over `search:`.
  - `Datafeed::history` answers an empty page, because the Gateway has no bars yet.
  - `subscribe` opens a `watch` on the instrument's quotes, then calls `push_tick` with price = bid and size 0,
    plus `push_quote` (L1) with bid and ask. Maintainer decision: "Bid (Recomendado)".
  - Decimal strings become f64 only at the egui-charts edge, and nowhere else.
  - The only module that imports egui-charts is the adapter module.
- S4 Read-only Broker:
  - `connect` pushes account, balance, positions and orders from Gateway reads and watches.
  - `place`, `cancel` and `modify` answer an error (NotSupported). They are never sent to the Gateway.
  - An order whose TickBrew state is unknown or pending stays visible as such, through our own overlay or
    label. It is never mapped to `Working`, because OrderStatus has no Pending or Unknown.
- S5 Theme: black #151619, matching the Vela default and the web client chrome, applied with
  `theme::apply_to_egui`. Dense look: corners at 0 and tight spacing.
- S6 Measurements on Asahi (7.3 GiB RAM), written to `docs/egui-spike-report.md`:
  - clean build time and peak build RAM, with CARGO_BUILD_JOBS=2;
  - binary size;
  - runtime RSS, CPU and frame rate with the live demo feed;
  - the same numbers for the Vela web client, as the comparison.
- S7 (gated) wasm build. It needs the maintainer to install `rust-std-static-wasm32-unknown-unknown` (sudo dnf)
  and `wasm-bindgen-cli`, because the toolchain is Fedora rustc 1.100 without rustup. Report the wasm size.
- S8 (gated) A drafted message to the egui-charts developer (userFRM), offering TickBrew as a test-bed with a
  live client and a real venue connector. Nothing is published without the maintainer's explicit permission.

## Tasks

- T1 S1, S2: workspace, client crate and its tests. Route: tickbrew-writer (agy has no Claude quota until about 2026-12-18). Status: done (c9e8ffa, fix 153d6d6; Neon recheck clean).
- T2 S3, S5: app with datafeed, search and theme. Route: tickbrew-writer. Status: done (3791bc6, fix 7c9ea3a; Neon recheck clean); maintainer test of the window pending.
- T3 S4: read-only broker and unknown overlay. Route: tickbrew-writer. Status: open. Carries the T2 recheck follow-up: check `sink.is_active()` at the top of `run_watch`, before `board.reset(FeedState::Connecting)`.
- T4 S6: measurements and report. Route: orchestrator runs it, and a writer adds scripts if needed. Status: open.
- T5 S7: wasm, after the maintainer installs the target. Status: blocked on the maintainer installing `rust-std-static-wasm32-unknown-unknown` and `wasm-bindgen-cli`.
- T6 S8: draft for upstream; ask before sending. Status: open; nothing is published without explicit permission.

## Log

- L1 (2026-12-14, maintainer, verbatim): "Continuemos con afinar el desarrollo de nuestro Gateway / server y estoy de acuerdo con explorar antes de seguir desarrollando la integración con Vela, el spike de egui-charts. Si el desarrollador nos lo permite, nuestro proyecto bien puede servir como uno de sus primeros test-beds con un cliente real en vivo con un conector usando un exchange real (cTrader)."
- L2 (2026-12-14): decisions "Nativo primero, wasm después (Recomendado)", "Bid (Recomendado)", "Workspace aparte spikes/egui (Recomendado)".
- L3 (2026-12-14): external feedback from the maintainer (Google AI document), assessed in `.handoff/egui-spike/assessment.md`. It is feedback, not authority.
- L4 (2026-12-14, maintainer, verbatim): "Ya hice los merge de los PR's pendientes." Checked: #30 merged as 0a77248 and #31 (already retargeted to main) as 7163415; both heads are ancestors of origin/main. Local main fast-forwarded, worktree ../tickbrew-raw-ticks and branches feat/raw-ticks and feat/raw-ticks-1-engine removed. Rules for this feature: only demo 49906084 (the tokens cannot be revoked and include 2 live accounts; touching a live account is a security failure); read-only, no exec; tickbrew-writer directly (no agy Claude quota until about 2026-12-18), Neon for review; clippy is not installed and CI does not run it. Follow-ups inherited from raw-ticks go to the next task that touches their surface (engine, ctrader adapter, CLI): chained credentials symlinks (`dirs.extend(real.ancestors())`); a unit test for `holds_git_entry`; `--socket ""` passes `check_free`; the command log opens after the node starts; a one-sided spot can pair after a reconnect. The spike touches none of those surfaces.
- L5 (2026-12-14): S2 checked against docs: `/v1/ns/<scheme>/<segments>` (namespace-v2.md:32, gateway-api-v1.md:99), subprotocols `tickbrew.v1`, `bearer.<token>` (gateway-api-v1.md:62), close codes 4403 (:91), 4410 (:94) and 1013 lagged (:155). The CLI in `crates/tickbrew/src/client` is the existing Gateway client (hyper 1 + tokio-tungstenite 0.29); it is a binary crate, so T1 mirrors its behavior instead of depending on it. T1 launched on tickbrew-writer.
- L6 (2026-12-14): T1 written by tickbrew-writer and committed as c9e8ffa: own workspace `spikes/egui` (root `Cargo.toml` only gains `exclude`; root `Cargo.lock` unchanged), `tickbrew-client` with `read`/`watch` behind a `Transport` trait (native: hyper 1 + tokio-tungstenite 0.29), typed errors for 401/403/404/503 and closes 4403/4410/1013, no POST or exec. Reused tickbrew-proto `Side`, `OrderType`, `PositionSide`, `StopInMarket`; `AccountInfo`, `InstrumentInfo` and `OrderStatus` do not match the Gateway JSON (`OrderStatus` has no `unknown`), so the client defines its own wire structs and keeps order state as a string with `is_unknown()`. Orchestrator spot check: `cargo test` in spikes/egui passed, 5 unit and 11 integration tests. Not strict test-first (tests written after the client). `.gitignore` gains `/spikes/egui/target/`. Neon review (`.handoff/egui-spike/neon-t1.md`): 1 blocker (`next_as` decodes the `{"type":"closed"}` frame and hides 4403/4410 as `Decode`), 1 major (`Fill::trade_id` must be `Option<String>`), 3 minor (empty port and bad IPv6 accepted by `parse_base`; `TokioTransport` does not check the token when called directly; the stream is not fused after a close). All five confirmed against the code; one fix batch launched on tickbrew-writer.
- L7 (2026-12-14): Neon fix batch by tickbrew-writer: `next_as` skips the closed frame and returns the typed close; `Renamed { path }` carries the new path from the closed frame; `Fill::trade_id` is `Option<String>`; `parse_base` rejects an empty port and a non-IPv6 bracketed host; `TokioTransport::get`/`open` check the token; the stream is fused after a close. Each pinned by a test; RED observed as compile failures (findings 1 and 2) and a failing `path::tests::base_urls` (3); 4 and 5 were not observed failing first. Orchestrator spot check: `cargo test` in spikes/egui passed, 5 unit and 15 integration tests. Recheck of those five only on Neon.
- L8 (2026-12-14): Neon recheck of the five T1 findings (`.handoff/egui-spike/neon-t1-r2.md`): all five fixed, no blockers. T1 done. T2 launched on tickbrew-writer (eframe with glow preferred; first build measured with `/usr/bin/time -v`).
- L9 (2026-12-14): T2 written by tickbrew-writer and committed as 3791bc6: `tickbrew-egui` on eframe 0.37 with glow (no wgpu), a current-thread tokio worker with a `LocalSet`, `Datafeed` (empty history; quotes pushed as `Tick(bid, 0)` plus `Level1Quote`), `SymbolSearch` over `search:` (`kind=instrument`), theme #151619 with corner radii 0 and spacing 1-12. Only `src/adapter/` imports `egui_charts`. Tests written after the code (no RED); a mutation check (tick from ask, unsubscribe without abort) made 3 tests fail. Orchestrator spot check: `cargo test` in spikes/egui passed 5 + 15 + 12. Build numbers from the writer (input for T4): cold dev build of the app 1:03 wall, max RSS 1.61 GiB, 178 crates; release build 2:24 wall, max RSS 1.98 GiB (warm debug target, cold release profile); release binary 17,256,936 bytes unstripped; dev binary 74.7 MB. The writer ran `cargo fmt --all`, which reformatted `crates/`; it reverted that with `git checkout -- crates`, and the orchestrator checked that the tree held only the allowed paths. Neon review (`.handoff/egui-spike/neon-t2.md`): no blockers; 1 major (clicking the selected instrument after a failure cannot watch again, because `set_symbol` with the same symbol is a no-op; checked at src/widget/feed/mod.rs:784-794 and `reload_feed` at :1061), 4 minor (default URL 7878 instead of 7600, no repaint after a dropped quote, `offset + limit` overflow in search, status written after the sink went inactive). One fix batch launched. Live check setup: `tickbrew serve` on 127.0.0.1:7620 from this worktree with a scratch config (random token, SIM-001 plus CT-1 = demo 49906084, EURUSD); the engine authenticated only 10161651 (Fusion Markets, demo), reconciled it empty and subscribed EURUSD; `search:` lists `adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD`; a 15 s watch got 1 quote (bid = ask 1.07445).
- L10 (2026-12-14): Neon T2 fix batch by tickbrew-writer: clicking the selected instrument calls `reload_feed` (user-initiated re-watch, nothing automatic); default URL `http://127.0.0.1:7600`; repaint after a dropped quote; search with `limit == 0` or `offset >= MAX_LIMIT` answers empty without a request and `want` uses `saturating_add`; `run_watch` leaves the status untouched once the sink is inactive. RED observed for findings 3, 4 and 5 (four new tests failed before the fix); 1 and 2 are UI-only, without tests. Orchestrator spot check: `cargo test` in spikes/egui passed 5 + 15 + 16. Recheck of those five only on Neon.
- L11 (2026-12-14): Neon recheck of the five T2 findings (`.handoff/egui-spike/neon-t2-r2.md`): all five fixed, no blockers. One new minor (`run_watch` does not check `sink.is_active()` before resetting the status and opening the WebSocket) goes to T3, the next task on that surface. T2 done. Release build after the fixes: 49.6 s incremental, binary 17,255,712 bytes. App launched for the maintainer against the 7620 Gateway: RSS about 65 MB before connecting.
