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
  Status: done (L3-L6), commits 663da6a and the drain-cap test commit that records L6; verifier PASS, Neon no
  blockers.

## Log

- L1 (2026-12-15, maintainer decision, verbatim): "Seguimientos L6 (Recomendado)". Source: conflated-cadence L6
  follow-ups (a) `Lagged` clears `latest` in `Session::run`, idea `try_recv` after `Lagged`; (b) the engine's
  `BufReader` loop has the same missing yield.
- L2 (2026-12-15): before starting, PRs #34 and #35 verified merged (main c22c8fe tree equals the merge of both tips,
  CI green); worktrees conflated-cadence, egui-spike, ctrader-adapter and gateway-v1 removed; all merged local
  branches and the remote feat/egui-spike (patch-equivalent to main f95963b) deleted, at the maintainer's choice
  "Borrar todo lo sobrante (Recomendado)". egui-charts discussion #4996: no reply from upstream yet.
- L3 (2026-12-15): T1 by tickbrew-writer, committed as 663da6a. S1: `consume_budget` at the top of the engine reader
  loop (`crates/tickbrew-engine/src/server.rs:440-443`); no test, since a scheduler-fairness effect is not observable
  deterministically through the engine socket (same as conflated-cadence). S2: private `drain_after_lag` with
  `DRAIN_LIMIT = 256` (`crates/tickbrew-gateway/src/http.rs:402-431`); a nested `Lagged(n)` during the drain clears
  `latest` and folds `n`; `Closed` keeps what was drained and the next `recv` returns. S3: three unit tests in
  `http.rs` `mod tests`. RED (helper with the old `(None, missed)` semantics): 2 failed, 1 passed (the
  nothing-buffered case is already right). GREEN: `tickbrew-gateway` 58 lib + 2; `tickbrew-engine` 32 + 13 + 67;
  namespace conflated test pinned `taskset -c 0,1` 3 of 3 (1.6 s). The writer's `cargo test --workspace --locked`
  exited 101 once: `quotes_balance_and_positions_of_the_ctrader_account_are_served_to_its_owner`
  (`crates/tickbrew-engine/tests/ctrader.rs`) panicked with "engine refused the connection: Busy: another client is
  already connected"; that file then passed 9 of 9. Cause, pre-existing test race: `wait_for_socket`
  (`ctrader.rs:524-526`) opens a probe connection that takes the engine's single client slot, and the Gateway can
  connect before the engine sees the probe's EOF. The S1 yield does not widen it: the budget is reset on every poll,
  and the probe connection ends on its first loop iteration. Follow-up, out of scope.
- L4 (2026-12-15): Neon review (`tools/agy/review.sh c22c8fe`, focus concurrency on current-thread, conflation after
  `Lagged`, authorization before send, loss or resend): "No defects found in the candidate diff", NO BLOCKERS.
  Pre-existing, out of scope: if a conflated watch observes `RecvError::Closed` before the timer ticks, a pending
  `latest` is dropped without a final frame (`http.rs:395`).
- L5 (2026-12-15): full `cargo test --workspace --locked -q` on 663da6a: exit 0 (33 test binaries ok). Independent
  verifier (Claude Sonnet): S1 PASS, S2 PASS, S3 PASS, no blockers. Gateway drain tests 3 passed; namespace conflated
  test pinned `taskset -c 0,1` 5 of 5 (1.61-1.64 s); `tickbrew-gateway` 58 + 2. Checked: every event counted once
  (`recv`, drain, `missed`/`n`); `latest` never older than a gap; the cap leaves the rest buffered in order; the
  drain sends nothing and the tick still checks `allowed()`; under `biased` the revocation arm is polled first on the
  next iteration. Non-blockers: no test for the drain cap (probe returned, handed to a writer as a regression test);
  the nested-lag branch needs a concurrent producer, so it has no deterministic test (correct by inspection).
- L6 (2026-12-15): tickbrew-writer added the verifier's probe verbatim as
  `a_drain_stops_at_its_limit_and_leaves_the_rest_buffered` (`http.rs` `mod tests`, test only). Teeth: with the loop
  bound changed to `DRAIN_LIMIT + 1` it failed at `http.rs:508` ("left: 257, right: 256"); reverted. Drain tests 4
  passed (orchestrator spot check 4 of 4); `tickbrew-gateway` 59 + 2.
