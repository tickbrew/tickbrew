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
| T2 | S3 | writer (agy first, `tickbrew-writer` fallback); Neon review | item 4 (concurrent serves) | open | |
| T3 | S4 | writer (agy first, `tickbrew-writer` fallback) | none expected (item 3 checked: exit-code change requested) | open | |
| T4 | S5 | writer (agy first, `tickbrew-writer` fallback) | item 6 (test infrastructure) | open | |
| T5 | S6 | writer (agy first, `tickbrew-writer` fallback); proof is the workflow run | item 5 (CI) | open | |
| V1 | S2, S3 | one independent Sonnet verifier for T1 and T2 together, after both close | | open | |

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
