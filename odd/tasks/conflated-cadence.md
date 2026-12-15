# Feature: conflated-cadence

Objective: find why `a_conflated_watch_keeps_its_cadence_and_ends_on_a_client_close_during_a_sustained_burst` fails
intermittently on CI, and fix the cause without weakening what the test protects. Branch: fix/conflated-cadence from
main af3643c. Worktree: ../tickbrew-conflated-cadence. Delivery: ask-on-risk. Test runner: cargo test (root workspace).

## Specs

- S1 Diagnose with evidence: reproduce the failure locally under CI-like conditions (2 cores) and name the cause,
  test artifact or server defect, with path:line evidence. Failure seen on CI: "messages during the burst: 3 (burst
  44393 ticks)" at `crates/tickbrew/tests/namespace.rs:753` (expected 5 to 25).
- S2 Fix the cause. If the server starves a conflated watch under a sustained burst, the Gateway must keep the
  conflation cadence (nominally one message per `conflate_ms`) while the burst lasts, and nothing is resent
  automatically. If it is the test, adjust the test without loosening the property it guards (cadence during a
  burst, prompt close).
- S3 Regression: the test passes repeatedly under the same 2-core conditions that reproduced the failure; the rest of
  the workspace suite stays green.

## Tasks

- T1 S1: reproduce and diagnose. Route: orchestrator (scout map + local reproduction). Status: done (L3): server defect, link reader starves the current-thread runtime.
- T2 S2, S3: fix and regression. Route: tickbrew-writer (agy has no Claude quota until about 2026-12-18). Risk: item 4
  (concurrency, async ordering): independent verifier and Neon review. Status: done (8f969ee; verifier S1-S3 PASS,
  Neon no blockers, L6).

## Log

- L1 (2026-12-14, maintainer decision, verbatim): "Feature corta de diagnóstico (Recomendado)" — for: "La prueba de raw-ticks a_conflated_watch_keeps_its_cadence_... (crates/tickbrew/tests/namespace.rs:753) es intermitente en CI: falló en el merge de #32 y en la PR #33, que solo trae docs, y pasó al relanzarla."
- L2 (2026-12-14): CI history: failed on main af3643c (rerun passed) and on docs-only PR #33 (rerun passed). Scout map (spot-checked): the Gateway runs on a `current_thread` tokio runtime (`crates/tickbrew/src/serve.rs:101`); the engine link reader task loops on `read_line` from a `BufReader` and calls `market.apply_engine` with no yield (`crates/tickbrew-gateway/src/link.rs:222-234`); the hub is a `broadcast::channel(256)` (`crates/tickbrew-gateway/src/module.rs:51`); `Session::run` uses a biased `select!` with the conflation timer before `rx.recv()` (`crates/tickbrew-gateway/src/http.rs:335-395`), and a `Lagged` on a conflated watch drops `latest` (`http.rs:384-388`). Hypothesis: the link reader serves lines from its buffer without touching the socket, so tokio's cooperative budget never forces it to yield; the session (and its timer) rarely runs during the burst, and each time it does the channel has lagged and the pending quote is dropped. Reproduction running.
- L3 (2026-12-14): reproduced locally (8-core Asahi, shared target dir with the egui-spike worktree): pinned with `taskset -c 0,1` the test failed 10 of 10 runs, always "messages during the burst: 3" (bursts of 33,800 to 37,500 ticks); pinned to cores 0-3 it failed 3 of 3 (3 or 4 messages); unpinned it passed 3 of 3. The failure follows how slow the Gateway thread is next to the producer, which matches the hypothesis in L2: a server fairness defect on the current-thread runtime, not a test artifact. The CI runner (2 cores) sits on the failing side intermittently. T1 done; T2 launched on tickbrew-writer with the pinned run as its RED.
- L4 (2026-12-14): T2 writer confirmed the RED (3 of 3 pinned runs) and was stopped at the maintainer's request to move to a new chat (context near auto-compaction). It left one uncommitted, unverified change in `crates/tickbrew-gateway/src/link.rs`: `tokio::task::coop::consume_budget().await;` at the top of the link reader loop (one budget unit per line, with a comment). No GREEN run, no new test, no full suite yet. Next session: relaunch T2 on tickbrew-writer from this state (keep or redo the change), with the same RED, checks and surfaces; then independent verifier (risk item 4), Neon review, PR.
- L5 (2026-12-14): T2 relaunched on tickbrew-writer from the L4 state; it kept the one-line change
  (`tokio::task::coop::consume_budget().await` per line at the top of the link reader loop,
  `crates/tickbrew-gateway/src/link.rs:224-228`). The `Lagged` drop of `latest` (`http.rs:384-388`) was left unchanged:
  it is the existing conflation semantics and the fix alone restores the cadence. No new test: the sustained-burst test
  is the RED/GREEN. Evidence: RED with the change stashed, pinned `taskset -c 0,1`: "messages during the burst: 3
  (burst 33835 ticks)"; GREEN pinned 0,1: 10 of 10 (writer) plus 3 of 3 (orchestrator spot check, about 1.6 s each);
  pinned 0-3: 5 of 5; `cargo test --workspace --locked`: all binaries ok, 0 failed. `cargo fmt --check` exits 1 on files
  the change does not touch; main has the same result (pre-existing, CI does not run it). Risk: item 4.
- L6 (2026-12-14): independent verifier (Claude Sonnet): S1, S2, S3 PASS, no blockers. Nothing is held across the
  added await (`read_line` allocates a fresh buffer, `link.rs:88`), so dropping the task there loses no line; the idle
  timeout is armed after the yield, so time spent yielded does not count; tokio 1.54.1 with `rt` provides
  `task::coop::consume_budget`; the runtime is still `current_thread`. Pinned 0,1: 5 of 5; `tickbrew-gateway` tests 55 +
  2 passed; namespace binary unpinned 21 passed. Orchestrator probe pinned to one core (`taskset -c 0`): 3 of 3.
  Neon review (`tools/agy/review.sh af3643c`, focus concurrency, cancellation, idle timeout, loss or resend): no
  defects introduced, NO BLOCKERS; no correction batch needed. Follow-ups, pre-existing and out of scope: (a) in
  `Session::run` (`http.rs:335-388`) a `Lagged` clears `latest`, and if the session's own budget runs out on that poll a
  tick can be skipped (`folded` survives); a non-blocking `try_recv` after `Lagged` would repopulate it; (b) the engine's
  `BufReader` loop (`crates/tickbrew-engine/src/server.rs:438-460`, current-thread runtime) has the same missing yield;
  low impact today because Gateway-to-engine traffic is commands and pings.
