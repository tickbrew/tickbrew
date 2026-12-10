# Hardening v0

Objective: close the walking-skeleton follow-ups consolidated in `walking-skeleton.md` L35 (except Windows) and add a
minimal CI. Branch: `feat/hardening-v0` (from `ec286cc`). Delivery: `ask-on-risk`. Test runner: `cargo test` (Rust),
Vitest and `npm run typecheck` (client), Playwright `npm run test:real` (local only).

## Specs

- **S1 — Scope.** "los pendientes consolidados en L35 (carrera del socket L23, parseo del CLI L31, enumeración 404 vs
  403 L32, infraestructura de pruebas L35, Windows)". Maintainer chose "hardening-v0 (Recomendado)": every L35
  item except Windows. Out of scope: Windows and macOS support (the server is Unix-only today; a separate feature),
  and the agy harness item from L29 (the denied command is investigated if it recurs).
- **S2 — No account enumeration (L32).** Today an unknown account id answers 404 before authorization while another
  user's account answers 403, which lets a user enumerate account ids.
  - Architect decision (invariant): a caller without rights on `/accounts/<id>` observes the same response for an
    unknown id as for another user's id: same status, same error code, and a message that differs only by the
    path it echoes. Authorization decides on the path without looking the account up; existence is checked only
    after authorization passed. Path-shape checks that run before authorization (an unknown tail, `watch` on the
    bare account) stay allowed only because they answer the same for known and unknown ids. The `exec` rule
    "`execute` checked before the body is parsed" (H1) applies to unknown ids too, so a malformed body never
    turns into a 400 that a 403 would hide for an existing account. The listing `/accounts` (read, filtered per
    caller) is unchanged. Contract: `docs/gateway-api-v0.md` (Authorization).
  - AC1: for `bob`, `read`, `watch` on `/orders`, `exec submit` and `exec` with a malformed body on
    `/accounts/NOPE-999` and on `/accounts/SIM-001` give status 403, code `forbidden`, and messages equal after
    replacing the account id; the engine receives 0 commands. For `alice`, `read` on `/accounts/NOPE-999` is 403
    too (nobody owns it), and her own account keeps working.
  - AC2: AC6a/b/c of the walking skeleton still hold (existing e2e and `test:real` stay green).
- **S3 — Socket removal race (L23).** When `--engine-socket` points outside the runtime directory (for example into
  another serve's runtime dir), the runtime-dir lock does not cover it, and shutdown can remove a socket this serve
  did not create.
  - Requirement: a `tickbrew serve` never removes a socket file it did not create, at startup or at shutdown.
  - AC3: a test runs two serves where the second points `--engine-socket` at the first's socket path; the second
    refuses or exits without removing it, and the first's engine socket still accepts connections afterwards.
- **S4 — CLI parsing and portability (L31).**
  - `parse_server` rejects malformed hosts (`[bad]`, control characters) and a `+`-prefixed port, so `read`,
    `watch` and `exec` all exit 2 (usage) for the same bad `--server`/`TICKBREW_SERVER`, where `read`/`exec` exit 4
    today.
  - A non-UTF-8 `TICKBREW_TOKEN` is a usage error (exit 2) with a message, not treated as empty.
  - `tickbrew serve --help` ends quietly on a closed stdout (`| head -0`), like the other subcommands, instead of
    panicking through `println!`.
  - Tests that read `/proc` (restart probe, older e2e helpers) are gated to Linux; the non-UTF-8 `--token-file` test
    is gated to the platforms where it can build such a path.
  - AC4: one test per rule above; the existing CLI suite stays green.
- **S5 — Test infrastructure (L35).** In `client/e2e-real/global-setup.ts` (and helpers):
  - the `listening on` line is detected even when split across stdout chunks;
  - on startup failure, the setup waits for `stderr` to drain before reporting, and awaits a timed-out child's exit
    before removing the scratch root;
  - a `runCli` spawn error is surfaced by `cliExit` instead of hanging until the timeout.
  - AC5: `npm run test:real` passes 3 runs in a row and leaves no `tbr-*` scratch directory and no `tickbrew`
    process; `npm run typecheck` passes.
- **S6 — Minimal CI.** Maintainer chose "Sí, incluir CI mínimo (Recomendado)": a GitHub Actions workflow that runs
  `cargo test`, Vitest and typecheck on every pull request (Linux). `test:real` (Playwright) stays local.
  - Architect decisions: one workflow under `.github/workflows/`, triggered on `pull_request` and pushes to `main`;
    read-only `permissions: contents: read`; third-party actions pinned by commit SHA; a Rust build cache to bound
    Actions minutes on the private repository; `CARGO_BUILD_JOBS` left to the runner default there.
  - AC6: the workflow runs green on the pull request that carries it, and a deliberately failing check (run once,
    not committed) turns it red. Pushing the branch is the maintainer's decision.
- **S7 — Role chain.** Same as `walking-skeleton.md` S11 and `CLAUDE.md`: Opus orchestrates and writes only
  orchestration artifacts; code, tests and the workflow file go to `tools/agy/write.sh` first and `tickbrew-writer`
  as fallback; agy Hydrogen scouts; agy Neon reviews before closing substantial tasks; a Claude Code Sonnet
  sub-agent verifies units that name a high-risk item.

## Tasks

Forecast: ~540 authored changed lines (T1 ~80, T2 ~120, T3 ~200, T4 ~80, T5 ~60); over the ~400-line slice, so
`ask-on-risk` asks for a chain strategy when publishing.

| ID | Specs | Route | Risk | Status | Evidence |
| --- | --- | --- | --- | --- | --- |
| T1 | S2 | `tickbrew-writer` (agy 429, L5); Neon review | item 2 (authorization) | done | contract `70266d4`, `28f5266`, fix `0dfc201`; e2e 13, Vitest 52; Neon re-check NO BLOCKERS (L9) |
| T2 | S3 | `tickbrew-writer` (agy 429); Neon review; V1 | item 4 (concurrent serves) | done | `464028c`, fixes `2216f0a`, `9cbe7a5`; e2e 21, cli 18; Neon re-check NO BLOCKERS (L13); V1 recheck resolved (L16) |
| T3 | S4 | `tickbrew-writer` (agy 429); Neon review | none (item 3 checked: exit-code change requested) | done | `44f8034`, fixes `bd641dd` and the L22 commit; cli 26, e2e 21; Neon re-check NO BLOCKERS (L21) |
| T4 | S5 | `tickbrew-writer` (agy quota spent, L24); Neon review | item 6 (test infrastructure) | done | `ae84849`, fix `95a6a0a`; Vitest 63, `test:real` 3x 5/5; Neon re-check NO BLOCKERS (L28) |
| T5 | S6 | `tickbrew-writer` (agy quota spent, L24); Neon review; proof is the workflow run | item 5 (CI) | done | `11f084a`, fix `850f9fa`; Neon re-check NO BLOCKERS (L32); AC6 green run 48586013236, red run 48587019188 (L34) |
| V1 | S2, S3 | one independent Sonnet verifier for T1 and T2 together, after both close | | done | S2 met, S3 met; 1 blocker fixed in `9cbe7a5`, recheck resolved (L14, L16) |

Writer trigger: T1-T4 are small independent units with disjoint surfaces, but each is about 100 lines or less, so
they run one after another; no parallel writers.

## Log

- **L1 (2026-12-10, request, verbatim):** "Retoma TickBrew. Lee CLAUDE.md, VISION.md, el documento
  odd/tasks/walking-skeleton.md (cerrado, log L1–L36) y el contexto de Engram (proyecto tickbrew). El walking
  skeleton está completo y publicado como 6 PRs en cadena en tickbrew/tickbrew (#1–#6, solo merge commits). Revisa en
  qué estado están los PRs y propón la siguiente feature: los pendientes consolidados en L35 (carrera del socket L23,
  parseo del CLI L31, enumeración 404 vs 403 L32, infraestructura de pruebas L35, Windows) o el siguiente hito de
  VISION.md. Pídeme autorización antes de abrir el nuevo documento de feature."
- **L2 (2026-12-10, PR state):** #1-#6 open, not merged, all `MERGEABLE`/`CLEAN`, no reviews, no comments, no
  checks (the repository had no CI). `feat/walking-skeleton` = `origin/ws/06-demo` = `ec286cc`. This branch starts
  at `ec286cc`; merging #1-#6 in order with merge commits keeps it valid.
- **L3 (2026-12-10, authorization, verbatim choices):** feature: "hardening-v0 (Recomendado)"; CI: "Sí, incluir CI
  mínimo (Recomendado)". Located (orchestrator, bounded greps): `Accounts::requirement` calls `self.parse(sub)?`
  before choosing a requirement (`crates/tickbrew-gateway/src/accounts.rs:219`); shutdown removal in
  `crates/tickbrew/src/serve.rs:316`; stale-socket removal in `crates/tickbrew-engine/src/server.rs:142`;
  `parse_server` in `crates/tickbrew/src/client/mod.rs:177`; `TICKBREW_TOKEN` read with `unwrap_or_default` at
  `crates/tickbrew/src/client/mod.rs:249`; ungated `/proc` reads in `crates/tickbrew/tests/e2e.rs` and
  `tests/common/mod.rs`. Next: T1.
- **L4 (2026-12-10, T1 launch):** maintainer chose "Sí, lanza T1 ahora (Recomendado)". S2 refined before launch
  (the 403 message echoes the path, so AC1 compares messages after replacing the id; the `exec` pre-check in
  `ns_post` only ran on owned paths, so a malformed body to an unknown id answered 400) and the contract updated in
  `docs/gateway-api-v0.md`, commit `70266d4`. T1 launched on `tools/agy/write.sh` with surfaces `accounts.rs`,
  `http.rs`, `access.rs`, `tests/e2e.rs`, `tests/common/mod.rs`.
- **L5 (2026-12-10, T1 failover):** `tools/agy/write.sh` exited 3 at once: 429 "Third-party quota reached ...
  Resets in 25h25m8s" (agy Claude weekly quota, still spent from L34), no file touched. The same prompt relaunched
  on the `tickbrew-writer` sub-agent.
- **L6 (2026-12-10, T1 evidence):** `tickbrew-writer` added `Accounts::split` (syntactic id/tail, no lookup) used by
  `requirement`; `parse` = `split` + lookup, after authorization; `ns_post` runs the `execute` pre-check also for
  any non-empty sub under `/accounts`. New e2e `unknown_account_is_indistinguishable_from_another_users_account`
  (bob: read, watch `/orders`, exec submit, `{}`, `not json`, grant, empty op on `SIM-001` vs `NOPE-999`; 0 engine
  commands; alice: unknown id 403, own account 200, unknown tail 404, `/market/XYZ/quotes` 404). RED: `left
  (403,"forbidden",...) right (404,"not_found","unknown account <ID>")`. Writer GREEN: gateway 7, e2e 13 (twice), cli
  17, `cargo build --bin tickbrew` clean, `cargo fmt --check` clean. Writer dropped a timing-dependent `/market/SYN`
  200 assertion. Diff inside surfaces (accounts.rs, http.rs, e2e.rs; ~25 source + ~70 test lines). Orchestrator
  spot check: the new e2e test passed. Orchestrator finding for the review: `ns_post` hard-codes `"/accounts"` in the
  generic router (S5). Commit `28f5266`; Neon review launched on `dca0e61..HEAD`.
- **L7 (2026-12-10, T1 Neon review):** S2 invariant holds (status, code, message, listing; `authorize` does the same
  work for unknown and foreign ids); no change beyond S2 for owner paths, grant/revoke, `/market`, listing. Findings,
  all accepted for one correction batch: (blocker, S5) `ns_post` hard-codes `"/accounts"` and its sub grammar in the
  generic router, so a future owned module (`/stream/<id>`) would reintroduce the oracle; fix: required
  `Module::exec_precheck(&self, sub) -> Option<Requirement>` (`Accounts`: `Execute` for a non-empty sub; `Market`:
  `None`) checked with `Access::authorize` before the body. (minor) parity test misses `GET /orders`, the
  pre-authorization 404s (`WS` bare account, unknown tail) and no-regression `POST` 400s on the listing and
  `/market/SYN/quotes`. (pre-existing, accepted as contract alignment) `client/mock/gateway.ts` answers 404 before
  rights on HTTP and WS. Orchestrator spot check: trait has no default methods (`module.rs`), mock 404 at lines
  161/339 confirmed, no client test depends on it. agy quota still spent; the correction went to the same
  `tickbrew-writer` (resumed) with surfaces `module.rs`, `accounts.rs`, `market.rs`, `http.rs`, `tests/e2e.rs`,
  `client/mock/gateway.ts`.
- **L8 (2026-12-10, T1 correction evidence):** writer added the required `Module::exec_precheck` (`Accounts`:
  `Execute` for a non-empty sub; `Market`: `None`); `ns_post` calls `Access::authorize` with it before the body
  (no prefix hard-code, no duplicated `forbidden` formatting). Parity test extended (`GET /orders` 403; bare `WS`
  and unknown tail equal 404; `POST /accounts` and `POST /market/SYN/quotes` with `not json` stay 400; these pin
  behavior, no RED). Mock: rights before existence on GET, POST and WS upgrade; the case in
  `client/tests/mock.test.ts` (added to the surfaces by the orchestrator: it pins item 3) went RED `NOPE-999, 404,
  not_found` then GREEN. Writer checks: gateway 7, e2e 13, cli 17, `cargo build --bin tickbrew` clean, fmt clean,
  typecheck ok, Vitest 52, Playwright mock 8. Orchestrator: diff inside surfaces; spot check `vitest
  tests/mock.test.ts` 5 passed; scratch patch removed.
- **L9 (2026-12-10, T1 close):** commit `0dfc201`. Neon re-check of the three L7 findings: all resolved, no
  regression, NO BLOCKERS. New minor (not corrected per the one-batch rule; folded into T2, which edits the same
  test file): the parity test discards the unknown-tail GET status and does not assert the bare `WS` error code.
  V1 (independent verifier for T1 and T2) runs after T2 closes. Next: T2, launched on `tickbrew-writer` (agy Claude
  quota spent until about 2026-12-11 09:30).
- **L10 (2026-12-10, T2 evidence):** `tickbrew-writer` generalized `lock_runtime_dir` into `lock_file` and added
  `lock_engine_socket` (`<socket>.lock`, taken after the runtime-dir lock, before the probe and spawn; error "another
  tickbrew serve uses the engine socket <path>"); identity recorded after the Gateway read `hello` and the child is
  alive, and the socket removed at shutdown only if unchanged. Identity is (dev, ino, ctime, ctime_nsec): dev+ino
  alone failed AC3b because the hand-started engine's socket reused the stale inode (58/19027). New Linux-gated
  e2e: `second_serve_on_the_same_engine_socket_refuses_and_leaves_it`,
  `stopping_a_serve_leaves_a_socket_another_engine_took_over`, `engine_child_does_not_inherit_socket_lock`; T1
  parity test now asserts 404 `not_found` status and code. RED: 3 failed ("serve holds the socket lock"; "the
  hand-started engine's socket survives A's shutdown"; B started on a stale socket and exited 0, which hung the
  first run for 1376 s until the writer killed it and added a 60 s cap). `kill_engine_of` waits until connecting
  fails (SIGKILL delivery is asynchronous; one run in five raced before). Changed assertion: the existing
  supervisor test now expects the socket-lock message instead of "already listening". Writer GREEN: e2e 16, unit
  17, cli 17, build clean, fmt clean; 20/20 repeated T2 runs. Orchestrator: diff inside surfaces, spot check 3
  passed, no `tickbrew` process left, writer backup `/tmp/serve.rs.bak` removed. Commit `464028c`.
- **L11 (2026-12-10, T2 Neon review):** NO BLOCKERS. Safe: the `ctime` identity (the engine unlinks its temp name
  before `bind` returns; identity is read after `hello`); normal-shutdown removal still covered. Accepted for one
  correction batch: (major) the 60 s cap makes a hung serve pass AC3a's live half; (minor) "already listening" probe
  left untested by the changed assertion; (minor, S3) `drop(child)` before the identity check opens a window for a
  hand-started engine (confirmed by the orchestrator at `serve.rs:360`); (minor) the socket-lock inheritance test
  can pass on an empty child list; (minor) `--engine-socket <runtime-dir>/serve` locks `serve.lock` twice and
  refuses itself; plus gating the Linux-only helpers. Deferred (pre-existing, not worsened by T2): at startup a
  hand-started engine that binds between the probe and the child's bind could answer `hello`, and the serve would
  record its identity; a strict fix checks the peer PID (`SO_PEERCRED`) in the Gateway link, a cross-crate change
  left for a later feature.
- **L12 (2026-12-10, T2 correction evidence):** all five L11 items fixed by the same writer: `serve_on_socket`
  asserts it did not time out, and AC3a's live half checks stderr and no `engine.log`; new
  `serve_refuses_a_socket_an_unlocked_engine_listens_on` ("already listening", passed at once: the probe existed);
  identity check and removal now run before `drop(child)` (no deterministic RED); the inheritance test asserts a
  non-empty child list; `lock_engine_socket` skips the socket lock when `<socket>.lock` is the runtime-dir
  `serve.lock` (new `engine_socket_named_serve_in_the_runtime_dir_does_not_clash_with_its_lock`, RED "serve never
  reported its address"); Linux-only helpers gated. Writer GREEN: T2 tests 5/5 runs, e2e 18, unit 17, cli 17,
  build and fmt clean. Orchestrator: diff inside surfaces (+80/-14), spot check 2 passed, no process left.
- **L13 (2026-12-10, T2 Neon re-check):** commit `2216f0a`. All five L11 findings and the Linux gating resolved, no
  regression, NO BLOCKERS. New minor (not corrected per the one-batch rule; folded into T3, which edits
  `serve.rs` for `--help`): with a bare `--engine-socket serve` and `--runtime-dir .`, `Path::new("serve.lock")`
  has an empty parent, `canonicalize("")` fails, and the same-file comparison misses, so the serve refuses itself;
  map an empty parent to `.` as the engine's `bind` does. V1 running.
- **L14 (2026-12-10, V1 verdict):** independent Sonnet verifier, own probes against change and baseline `ec286cc`
  (scratch on `/var/tmp`, removed by the orchestrator). S1 met (no file outside S2/S3). S2 met: ~2,190 requests,
  1,530 unknown-vs-foreign pairs for bob with 0 mismatches at the change and 346 at the baseline (the probe sees
  the oracle); owners, listing, `/market`, whoami and 401 unchanged; CLI `read`/`watch`/`exec` exit 3 for both ids;
  contract rewrite loses no qualifier. S3 met: AC3a live and stale, AC3b (the baseline removes the hand-started
  engine's socket, the change keeps it), `--no-spawn-engine`, normal stop, `<runtime-dir>/serve`, relative and
  symlinked paths. S4-S6 not implemented yet. Blocker (change-caused): with `--engine-socket` in a missing
  directory, the baseline's "the engine exited during startup; see engine.log" became "opening <dir>/x.sock.lock: No
  such file or directory". Advisories: `<socket>.lock` residue by design; `engine.sock` left after a failed TCP
  bind (pre-existing). Correction batch (same writer): skip the socket lock when the socket's parent directory does
  not exist (no serve can use a socket there), the L13 bare-name fix (moved here from T3: same function), and V1's
  durable probes (missing-dir error text, symlinked dir, CLI exit parity for unknown vs foreign ids).
- **L15 (2026-12-10, V1 correction evidence):** `lock_engine_socket` returns no lock when the socket's parent
  directory is missing (the engine then fails as at the baseline); a `parent_of` helper maps an empty parent to
  `.`. New tests: `serve_with_a_missing_engine_socket_dir_keeps_the_engine_start_error` (RED: "opening
  <dir>/rt/nodir/x.sock.lock: No such file or directory"), `relative_engine_socket_named_serve_does_not_clash_with_the_runtime_dir_lock`
  (RED: "another tickbrew serve uses the engine socket serve"), `serve_refuses_a_socket_reached_through_a_symlinked_dir`
  and `cli_read_exec_watch_same_exit_for_unknown_and_foreign_account` (regression probes, green at once). Writer
  GREEN: e2e 21, cli 18, build and fmt clean. Orchestrator: diff inside surfaces (+150/-4), spot check of the two
  RED tests passed, no process left.
- **L16 (2026-12-10, T2 and V1 close):** commit `9cbe7a5`. V1 recheck: the missing-directory case prints the
  baseline text ("the engine exited during startup ... see engine.log", exit 1, `engine.log` created); no direct
  regression (second serve refused with the lock message and A's socket still connects; normal stop removes its
  socket; `--runtime-dir . --engine-socket serve` starts and stops cleanly); workspace untouched, no process left,
  scratch removed by the orchestrator. T1, T2 and V1 done. Next: T3 (S4).
- **L17 (2026-12-10, T3 launch):** maintainer chose "Sigue con T3 ahora (Recomendado)": T3 now on
  `tickbrew-writer` (agy Claude quota still spent); T4 and T5 wait for the agy quota. Surfaces: `client/mod.rs`,
  `client/commands.rs`, `serve.rs`, `main.rs`, `tests/cli.rs`, `tests/e2e.rs`, `tests/common/mod.rs`. The writer
  reports, without changing it, whether `serve`'s `listening on` `println!` can panic on a closed stdout.
- **L18 (2026-12-10, T3 evidence):** RED exit codes before the fix (read/watch/exec): `http://[bad]` 4/4/4,
  `http://[bad]:7600` 4/4/4, control char or DEL or non-ASCII in the host 4/2/4, `http://127.0.0.1:+7600` 4/4/4
  (`http://[::1` and `http://host:` were already 2); non-UTF-8 `TICKBREW_TOKEN` exit 4; `serve --help` on a closed
  stdout exit 101 with "failed printing to stdout: Broken pipe". Fix: `parse_server` rejects a bracketed non-IPv6
  host, control or non-ASCII host bytes and a non-digit port, so all three commands exit 2 with the same message;
  `TICKBREW_TOKEN is not valid UTF-8` (exit 2, token never printed); `serve --help` uses `client::out_line`; `/proc`
  helpers and their tests gated to Linux (only the `/proc` statements inside the auth-table test); token-file test
  split (`a_non_utf8_token_file_path_is_accepted` Linux-only). New cli tests: malformed servers, well-formed servers
  (passed before and after), non-UTF-8 token, `serve --help` closed stdout. Writer GREEN: cli 23, e2e 21, build and
  fmt clean; macOS `cargo check` not run (no rustup). Finding (follow-up): `serve`'s `listening on` `println!`
  (`serve.rs:375`) can panic on a closed stdout too. Orchestrator: diff inside surfaces (+167/-19), spot check cli
  23 passed, no process left.
- **L19 (2026-12-10, T3 Neon review):** commit `44f8034`. Clean: uppercase hosts, ports 0 and 65535, trailing
  slash, `+7600`, empty port, `[bad]`, control/DEL/non-ASCII hosts; non-UTF-8 token; `serve --help`; no ungated
  `/proc` read left; token-file split loses no coverage. Accepted for one correction batch: (blocker) authorities
  that `http::Uri` rejects (`a[b]`, `bad]`, `"<>\^`{|}`) still pass `parse_server`, so `read`/`exec` exit 4 and
  `watch` 2; fix by validating `http://{host:port}/` with `hyper::Uri`. (major, regression) `[fe80::1%1]` (numeric
  zone) parsed before and is now rejected; accept numeric zones only. (major) the whole supervisor test was gated to
  Linux, dropping its portable mode and live-socket assertions; gate only its `/proc` block. (minor) non-UTF-8
  `TICKBREW_SERVER` silently ignored: exit 2. (minor) three T2 tests gated to Linux without reading `/proc`.
  (minor, L18 finding) `listening on` `println!` panics on a closed stdout: write it with `client::out_line` and
  keep serving. Same writer.
- **L20 (2026-12-10, T3 correction evidence):** `parse_server` validates `http://{host:port}/` with `hyper::Uri`
  and, because `hyper::Uri` accepted `a[b]`, rejects ``[ ] " < > \ ^ ` { | }`` in a non-IPv6 host (RED: `read
  http://a[b]:7600` exit 4); numeric IPv6 zones accepted again, named/empty/out-of-range zones rejected (RED:
  `[fe80::1%1]` exit 2); supervisor test ungated except its `/proc` block; `TICKBREW_SERVER is not valid UTF-8` exit
  2 (RED: exit 4); three T2 tests ungated (`kill_engine_of` stays gated); `listening on` written with
  `client::out_line`, serve keeps running on a closed stdout (new `serve_keeps_running_when_stdout_is_closed`, RED:
  exit 101; bind-then-drop port, rare flake possible). Writer GREEN: cli 25, e2e 21, build and fmt clean; macOS
  check not run (no rustup). Orchestrator: diff inside surfaces (+152/-33), spot check cli 25 passed, no process
  left.
- **L21 (2026-12-10, T3 Neon re-check):** commit `bd641dd`. All six L19 findings resolved, NO BLOCKERS. New minors:
  (1) regression from `bd641dd`: a non-UTF-8 `TICKBREW_SERVER` now overrides an explicit `--server` (the variable
  is read eagerly); (2) `serve_keeps_running_when_stdout_is_closed` runs a real engine without `SERIAL`. Maintainer
  chose "Corrige los dos ahora (Recomendado)" (an exception to the one-batch rule, because (1) is a known
  regression of the `--server` flag): minimal fix on the same writer, orchestrator diff check and CLI suite, no
  further Neon round.
- **L22 (2026-12-10, T3 close):** `setup` matches `--server` first and reads `TICKBREW_SERVER` only without it
  (RED: `read` exit 2 "TICKBREW_SERVER is not valid UTF-8" with an explicit `--server`); `--token-file` already
  won over `TICKBREW_TOKEN` without reading it, now pinned; new
  `an_explicit_server_or_token_file_wins_over_a_non_utf8_environment_variable`;
  `serve_keeps_running_when_stdout_is_closed` holds `SERIAL`. Orchestrator: diff inside surfaces (+46/-8), cli 26
  passed, no process left. T3 done. Next: T4 and T5 wait for the agy Claude quota (L17).
- **L23 (2026-12-10, maintainer correction, verbatim):** "'agy' no nos debe frenar, aunque fué declarado como el
  ejecutor primario con claude-sonnet, esto es únicamente para ahorrar la cuota de calidad con la que contamos en
  Claude Pro. La cuota en extremo reducida que nos "regala" Google vía 'agy' es solo para sacarle provecho y no
  dejarla ociosa en dicho plan, por el momento todavía tenemos poco menos del 20% de cuota de 5h y 25% en la
  semanal que vence hoy a las 5pm. Aprovechemos esa "gasolina" que aún nos queda." This supersedes L17's "T4 and T5
  wait for the agy quota": T4 and T5 run now on `tickbrew-writer`; `CLAUDE.md` rule 6 now says agy is never a gate.
  The work continues in a fresh session (context size).
- **L24 (2026-12-10, T4 launch):** maintainer, new session: "La cuota de Claude en agy está agotada hasta mañana,
  así que lanza los writers directo en tickbrew-writer, sin esperar a agy. [...] Usa los mismos ciclos del chat
  anterior: commit → revisión de Neon → un solo lote de corrección → segunda revisión. Empieza por T4 sin pedirme
  permiso. Para T5, prepara el workflow y pídeme autorización antes de hacer push o de abrir el PR que corre el CI."
  Orchestrator reading of S5 in the current code: `start` tests every line of the buffer including the trailing
  partial one, so a chunk ending inside the `listening on` line resolves a truncated URL; `fail` reports `stderr`
  at once and rejects right after `SIGKILL` without awaiting the exit, and `teardown` only stops fulfilled
  instances before removing the scratch root; a `runCli` spawn error resolves `exited` with `null`, which `cliExit`
  returns like a signal death. T4 on `tickbrew-writer`. Item 6 is mitigated by Vitest unit tests of the extracted
  pure helpers; proof is AC5 plus the Neon cycle (no separate Sonnet verifier, quota).
- **L25 (2026-12-10, T4 evidence):** new pure `client/e2e-real/setup-util.ts` (`completeLineAfter` reads only
  `\n`-terminated lines; `closedOrTimeout`/`killAndWait` await `close`, bounded; `watchChild`/`awaitExit` reject a
  spawn error with "CLI failed to spawn: <message>"); `start()` records every child and `teardown` kills and awaits
  all of them before removing the scratch root; `cliExit` delegates to `awaitExit` (only caller
  `02-permissions.spec.ts:128`, unchanged). 9 Vitest tests in `client/tests/e2e-real-setup.test.ts`. RED observed
  only for the spawn error (first version resolved `-2`: `close` beat the error handler); the split-chunk case has
  no RED against the old inline loop; `start()` failure paths have no unit test (they need a spawned binary).
  Writer GREEN: Vitest 61, typecheck clean, `test:real` 3 runs 5/5 each (~12.6 s), no `/tmp/tbr-*`, no
  `tickbrew` process. Orchestrator: diff inside surfaces (+49/-30 plus 127 new), spot check Vitest 61 passed.
- **L26 (2026-12-10, T4 Neon review):** commit `ae84849`, NO BLOCKERS. Accepted for one correction batch: (major)
  `fail()` and the `exit` handler reject only after awaiting the child's close while the stdout listener stays
  active, so a `listening on` line drained in that window resolves `start()` with a dead child; add a `settled`
  guard that detaches the listener and keeps stdout draining. (minor) `watchChild` resolves `exited` only on
  `close`; resolve it on `error` too. (minor) tests: `sleep 30` child not reaped on a failing assertion; spawn-error
  test with piped stdio; prompt `killAndWait` on an exited child; a `closedOrTimeout` stderr-drain test.
  (pre-existing, accepted) `Scope.cli` cleanup does not await the killed CLI child. Follow-up, out of scope: a
  `SIGKILL`ed timed-out serve leaves its engine child to exit on stdin EOF after the scratch root is removed. Same
  writer.
- **L27 (2026-12-10, T4 correction evidence):** `start()` commits through one `settled` guard (`commit()` clears the
  timer, detaches the named stdout listener, keeps stdout draining, drops `exit`/`error`); `watchChild` resolves
  `exited` on `error` too (RED: a fake emitter with `error` and no `close` hung until the timeout); tests reap
  `sleep 30` in `finally`, use piped stdio for the spawn error, bound `killAndWait` on an exited child under 500 ms,
  and check `closedOrTimeout` captures all stderr; `Scope.cli` cleanup awaits `killAndWait`. No unit test for the
  late stdout line in `start()` (needs a spawned binary). Writer GREEN: Vitest 63, typecheck clean, `test:real`
  5/5, no `/tmp/tbr-*`, no process. Orchestrator: diff inside surfaces (+63/-31), spot check Vitest 63 passed.
- **L28 (2026-12-10, T4 Neon re-check and close):** commit `95a6a0a`. All four L26 findings resolved, no regression,
  NO BLOCKERS. T4 done. Next: T5 (S6) on `tickbrew-writer`; push and the pull request wait for the maintainer (L24).
- **L29 (2026-12-10, T5 evidence):** `.github/workflows/ci.yml` (46 lines): `pull_request` and pushes to `main`,
  `contents: read`, concurrency cancels superseded runs; job `rust` (45 min): `rustup` stable (no toolchain action),
  `Swatinem/rust-cache` v2.9.3, `cargo test --workspace --locked`; job `client` (15 min): Node 22 with npm cache on
  `client/package-lock.json`, `npm ci`, `npm test`, `npm run typecheck`. Actions pinned by SHA (`actions/checkout`
  v7.0.1, `actions/setup-node` v7.2.0, rust-cache peeled tag), resolved with anonymous `git ls-remote`. No system
  packages: `nautilus-*` 0.69.0 build scripts only emit env lines, no pyo3 in the graph, `aws-lc-sys` needs the
  preinstalled C compiler and cmake. Tests need Linux `/proc` (present) and build their own binaries; no fixed
  ports or display. Writer: YAML parses, `cargo metadata --locked` ok, Vitest 63, typecheck clean. Open: the
  workspace was never built on x86_64; the first run is the real check (AC6 pending push authorization).
- **L30 (2026-12-10, T5 Neon review):** commit `11f084a`, NO BLOCKERS. Accepted for one correction batch: (major)
  `actions/checkout` persists `GITHUB_TOKEN` in `.git/config` while dependency code runs: `persist-credentials:
  false`; (major) floating `stable` toolchain churns the rust-cache key and drifts: pin `1.100.0` in the workflow
  (no `rust-toolchain.toml`: the reference machine uses the distro rustc); (minor) `cancel-in-progress` also cancels
  runs on `main`: only for pull requests; (minor) `npm ci --ignore-scripts` (only macOS `fsevents` has an install
  script); (minor) pin Node `22.23.4`. Follow-up, pre-existing: `@types/node` 26 ahead of the Node 22 runtime.
  Same writer.
- **L31 (2026-12-10, T5 correction evidence):** all five L30 items applied (`persist-credentials: false` on both
  checkouts, `rustup` 1.100.0, `group: ci-${{ github.ref }}` with cancel only for pull requests, `npm ci
  --ignore-scripts`, Node `22.23.4`). Only `node_modules/fsevents` has `hasInstallScript` in the lock file, so
  `--ignore-scripts` changes nothing on Linux. YAML parses. Orchestrator: diff inside the surface.
- **L32 (2026-12-10, T5 Neon re-check):** commit `850f9fa`. All five L30 findings resolved, no regression, NO
  BLOCKERS. AC6 needs a push. Delivery (`ask-on-risk`): actual authored lines from `ec286cc`, `odd/` excluded,
  are about 1,460 (forecast 540; tests dominate), so a chain is due. Proposal: stacked chain by task on top of
  `ws/06-demo` (#6), no history rewrite, each branch at an existing commit: `hv/01-authz` (`dca0e61`..`0334984`,
  ~190), `hv/02-socket` (..`e10614d`, ~490), `hv/03-cli` (..`22c2c6a`, ~430), `hv/04-e2e-real` (..`206f4ca`, ~290),
  `hv/05-ci` (..T5 close, ~60). The CI runs on the last PR, whose merge ref is the whole feature tip; AC6's red run
  uses a throwaway draft PR on top of `hv/05-ci`, closed and deleted afterwards.
- **L33 (2026-12-10, delivery authorization, verbatim choices):** chain: "Stacked por tarea sobre #6 (Recomendado)";
  push: "Sí: push de ramas hv/*, PRs y prueba roja (Recomendado)". Branches `hv/01-authz`..`hv/05-ci` as in L32,
  `hv/05-ci` at the feature tip; the red probe is a throwaway draft PR on top of `hv/05-ci`, closed and deleted.
- **L34 (2026-12-10, T5 AC6 and feature close):** pushed `hv/01-authz`..`hv/05-ci`; PRs #7 (base `ws/06-demo`),
  #8, #9, #10, #11, stacked. CI on #11 (whole feature tip, first x86_64 build): run 48586013236 green, `rust` 3 min
  35 s cold, `client` 20 s. Red probe: throwaway draft #12 on `hv/05-ci` with one failing Vitest test (written by
  `tickbrew-writer` in a `/var/tmp` worktree); run 48587019188 red in `npm test` ("expected 2 to be 3"), `rust`
  green; #12 closed, its branch deleted locally and on the remote, worktree removed. T5 done; every task of
  hardening-v0 is done. Follow-ups: (1) a `SIGKILL`ed timed-out serve leaves its engine child to exit after the
  e2e-real scratch root is removed (L26); (2) `@types/node` 26 ahead of the Node 22 CI runtime (L30); (3) PRs #1-#6
  have no CI run (they predate the workflow); merging them and then #7-#11 in order runs CI on each push to `main`.
  Merge order: #1..#6, then #7..#11, merge commits only. This close commit goes to `hv/05-ci` (#11).
