# Feature: lag-followups

Objective: close the two pre-existing follow-ups that conflated-cadence L6 left (Neon review, out of that scope).
Branch: fix/lag-followups from main c22c8fe. Worktree: ../tickbrew-lag-followups. Delivery: ask-on-risk, one PR.
Test runner: cargo test (root workspace), `CARGO_BUILD_JOBS=2`.

## Specs

- S1 Engine reader fairness. The engine's link reader loop (`crates/tickbrew-engine/src/server.rs:438-460`, runtime
  `current_thread`, `crates/tickbrew-engine/src/main.rs:3`) yields to the scheduler once per line, the same way the
  Gateway's link reader does since conflated-cadence (`tokio::task::coop::consume_budget().await` at the top of the
  loop, `crates/tickbrew-gateway/src/link.rs:224-228`). Nothing read is lost or resent; behavior per line is unchanged.
- S2 Conflated watch after a lag. In `Session::run` (`crates/tickbrew-gateway/src/http.rs:335-395`), a
  `RecvError::Lagged(missed)` on a conflated watch must not leave the next tick empty while newer events already sit
  in the channel. After a lag, the session takes the events already available without waiting (bounded: no unbounded
  synchronous loop), keeps the newest as `latest`, and folds every missed and drained event into `folded`. The rule
  the existing comment states still holds: a quote that predates the gap is never sent with the newer count. A raw
  watch still closes with 1013 "lagged". Authorization is still checked before anything is sent.
- S3 Regression: a deterministic test pins S2 through the narrowest interface that reaches it (a helper over a
  `tokio::sync::broadcast` receiver is acceptable). S1 gets a test if a deterministic one is feasible; otherwise the
  writer explains why. The namespace test
  `a_conflated_watch_keeps_its_cadence_and_ends_on_a_client_close_during_a_sustained_burst` still passes pinned to 2
  cores (`taskset -c 0,1`), and `cargo test --workspace --locked` stays green.

## Tasks

- T1 S1, S2, S3: engine yield, drain after lag, tests. Route: tickbrew-writer (code goes to a writer; agy has no
  Claude quota until about 2026-12-18). Risk: item 4 (concurrency): independent verifier and Neon review.
  Status: pending.

## Log

- L1 (2026-12-15, maintainer decision, verbatim): "Seguimientos L6 (Recomendado)". Source: conflated-cadence L6
  follow-ups (a) `Lagged` clears `latest` in `Session::run`, idea `try_recv` after `Lagged`; (b) the engine's
  `BufReader` loop has the same missing yield.
- L2 (2026-12-15): before starting, PRs #34 and #35 verified merged (main c22c8fe tree equals the merge of both tips,
  CI green); worktrees conflated-cadence, egui-spike, ctrader-adapter and gateway-v1 removed; all merged local
  branches and the remote feat/egui-spike (patch-equivalent to main f95963b) deleted, at the maintainer's choice
  "Borrar todo lo sobrante (Recomendado)". egui-charts discussion #4996: no reply from upstream yet.
