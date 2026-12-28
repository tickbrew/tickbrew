# Phase 2: reconnection of the Gateway to its engine

Objective: when the engine link is lost, the Gateway takes it back by itself, tells the real outcome of what was unknown, and `serve` starts a dead engine again with a limit.
Branch: `feat/phase2-engine-reconnect`, on `feat/phase2-client`. Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`), in the build worktrees.

## Specs

- **S1 - Origin and design.** L37 of `odd/tasks/phase2-client.md` ("Entrega propia, enseguida (Recomendado)") and the decisions of L2 below. Contract: `docs/engine-reconnect.md`; its § Not in this feature is out of scope.
- **S2 - Engine.** `run_id`, `replay_done` behind a barrier, every open position replayed, `query_command` answered from what the engine remembers, `expires_at` checked by the node before it starts a command, `expired`. Cancels never expire.
- **S3 - Link of the Gateway.** One task connects, replays and reconnects for the life of the Gateway. Ordinary commands are refused until the replay and the queries end; a panic close waits only for `replay_done`; a link lost before it settles nothing. Nothing is ever sent again.
- **S4 - Outcomes.** Each `unknown` record ends as the table "What an absence means" says. What cannot be established stays `unknown` and listed. In simulated accounts of a new engine, positions and orders leave the lists with a last state "unknown" and the cause "engine restarted"; orders are still read by id.
- **S5 - The loss is taken back** on open watches of every account, simulated ones included.
- **S6 - Starting the engine.** After 1, 5 and 30 s; it stops at the fourth exit in 10 minutes (L21), shows it, and waits for a named operation (client, CLI or agent).
- **S7 - Client.** The marks of the loss go away by themselves, with the arrangement, bars and zoom kept; engine stopped and "Start engine"; records lost by a restart are told once.
- **S8 - Proof.** The cases of § How it is proven of the contract.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| R0 | S1 | design: cross review of the contract by the other provider | none | done: reviewed, revised, rechecked (L4, L5) |
| R1a | S2 | engine and protocol crate: `run_id`, barrier and `replay_done`, open positions | items 3, 4 | done: `dea244d`, `43b2109` |
| R1b | S2 | engine: what it remembers, `query_command`, `command_status` | items 3, 4 | written `999275e` (Gemini), reviewed (L11); corrections `478cfb1` (R1b2, L16), `00bc732` (R1b3, L19) |
| R2a | S2 | protocol crate and engine: the clock, `expires_at`, `expired`, the freeze in the middle of a netting plan | items 3, 4 | written `ebc26e7` (Sonnet), suite clean (L22); review by Gemini after 16:11 |
| R2b | S2 | Gateway: it sets `expires_at`, takes `expired`; the deadline of a panic close that waited (L14); the real engine frozen | items 3, 4 | in progress: Sonnet, high |
| R3 | S3, S5 | Gateway: the link task and its states, the loss taken back | item 4 | written `ab8a691` (Gemini), reviewed (L10); corrections `c22da0f` (R3b, L13) |
| R4 | S4 | Gateway: settlement of records and queries | items 3, 4 | written `3c94871` (Gemini), reviewed (L16); corrections `098f79f`, `8de99c6`, rechecked (L18) |
| R5a | S6 | `serve`: one task owns the engine process, starts it again with the limit | item 4 | written (Gemini), taken before R3 because their files do not meet; `f3321cc`, `8428969`; rechecked |
| R5b | S6 | Gateway and CLI: `engine:/` and the requirement of administration; the link accepts only the process that `serve` started (L9) | item 2 | written `d93d3dd` (Gemini), reviewed (L15); corrections `bbf574f` |
| R5c | S6 | `serve`: the limit is the fourth exit (L21) | none | pending, with R2b |
| R6 | S7 | client core and client | item 4 | pending R4, R5b |
| R7 | S8 | tests of the whole: the cases of § How it is proven that cross crates | none | pending R2b, R5c, R6 |
| R8 | S1-S8 | cross reviews, verifier, session for the maintainer | none | pending |

## Log

- **L1 (2026-12-27, maintainer, verbatim), the request.** "Después continúa con lo que autorice y con el diseño de la reconexión del Gateway con el motor. Revisa las cuotas antes de lanzar escritores. No publiques ni cambies VISION.md sin mi decisión."
- **L2 (2026-12-27, maintainer), decisions in an options window.**
  - A dead engine: "Gateway, con límite (Recomendado)": started again after 1, 5 and 30 s; at 3 exits in 10 minutes it stops, shows it on every account and waits for a named operation. No order is sent again.
  - Records of a simulated account that a new engine does not know: "Retirarlos con aviso (Recomendado)".
  - Commands left in the queue of a frozen engine: "Caducan, salvo cancelar (Recomendado)": submit, modify, close and panic close carry a time limit equal to the one after which they are shown as unknown; a late one is refused with "expired".
- **L3 (2026-12-27), facts under the design**, from two scouts and read in the source at `7ab4073`: `Handshake::run` is called once (`link.rs:247`); the engine keeps running and accepts again (`server.rs:464`); no end of replay, no run id;
  live lines without a client are dropped, `NettingStatus` is not retained; closed orders stay in the registry and in NautilusTrader's cache (no purge); the socket is bound only after the node is ready, with the venue reconciled (`lib.rs:178`); the child is watched only during startup (`serve.rs:416`).
  - Decided by the orchestrator, to be looked at in R0: `engine:/`, who may start the engine ("administrators" in the configuration, nobody by default), and the reasons `not_received` and `engine_restarted`.
- **L4 (2026-12-27), R0, review of the design by Neon.** 8 blockers, 4 majors, 2 minors; all taken, the load-bearing ones read in the source first. The design was wrong in: "not known" as proof that a command never arrived (refusals are deleted, conversions and queued commands
  not seen); positions restored from `cache_database` give no event, so an absence did not mean closed; finished netting intents could not be answered; reading positions by id does not exist; the message of the link is `link`, not `link_update`; the lock of the socket does not keep out an engine started by hand; no task owned S8.
  - Decided by the orchestrator within L2: the time limit of a panic close is the earlier of its deadline and the idle timeout; settings expire too (5 s); after a freeze a netting plan does not send the legs that open exposure, but a stop being converted does place its market order.
- **L5 (2026-12-28), recheck of R0 by Neon.** 6 of 8 blockers and the one of two engines fixed; 3 left, all in the text of the contract, corrected after it: the answer to `query_command` carries the plan and status of a netting intent and the conversions of a stop, applied as a whole; the reading and the watch of `<account>/link` of a simulated account stay as today.
  These last corrections were not reviewed again: the reviews of R1b and R4 look at them in the code.
  - To ask the maintainer before R5a: L2 says waits of 1, 5 and 30 s and a stop at the third exit, and with that limit the wait of 30 s never happens. Written as the stricter one: stop at the third exit. The other reading is to stop at the fourth.
- **L6 (2026-12-28, maintainer, verbatim), development authorized.** "Está bien, fusiona tú los PRs, no es necesario que pasen por mis ojos, ya quedó todo decidido.  También lo que requieras programar, adelante.  No te frenes si ya no hay decisiones que necesites de mi parte.  La idea es aprovechar al máximo la cuota de Gemini para poder descansar de desarrollo hasta que las cuotas se emparejen.."
  - Read as: merge the pull requests of the client (#75 on, L47 of `odd/tasks/phase2-client.md`); write this feature with Gemini as the writer until its week ends (12-28 16:11), so the turns of rule 6 are skipped for quota; Claude reviews. The pull requests of this feature are not open and wait for a word of the maintainer.
- **L7 (2026-12-28), first runs of R1a and R5a.** R1a (`dea244d`): suite 1563 passed, 1 failed: `a_driver_panic_ends_the_engine_with_a_nonzero_status`, because the injected fault fires on any command and the barrier is one now. Review (Sonnet): 0 blockers, 1 major, 3 minors.
  The major: the barrier covers what the node processed, not what NautilusTrader or a venue still has pending; the text of the protocol and of the contract says so now. Minors: a read error in the wait drops the lines already read; the wiring of the restored positions is proved only by a test that needs Valkey (it runs in every suite of the orchestrator, not in CI); order of the restored positions.
  - R5a: suite 1569 passed, 0 failed. Review (Sonnet): 0 blockers, 1 major (blocking calls in the only thread of `serve`), 7 minors. Batch R5a2. It is integrated into this branch with its corrections.
- **L8 (2026-12-28), R1a closed.** `43b2109`: suite 1565 passed, 0 failed; the 8 tests with Valkey pass. Corrections read against the findings by the orchestrator; no blocker had to be rechecked.
- **L9 (2026-12-28), recheck of R5a by Sonnet.** The major and the minors it was asked about are fixed; no new blocker or major (read, not run). Taken into R5b:
  - no task owned a rule of the contract: with `serve`, the Gateway accepts only a socket whose peer is the process that `serve` started. `link.rs` connects to whoever listens, so an engine started by hand during a wait would be taken;
  - a probe of the child's own socket that finds it busy is not repeated and the state stays `starting`: it is repeated, slowly.
  - Not taken: `--config` or `--engine-log` pointing to a FIFO without the other end; it only hurts who does it.
- **L10 (2026-12-28), R1b and R3 written; suite of R5a on this branch.** 1584 passed, 11 failed: 9 because `children_of` of the tests sees only what the main thread started, and the supervisor starts the engine from another; 1 was the injected fault, fixed in `43b2109`, which that run did not have;
  1 asked that an order sent just before a reconnection be always in the replay, which L7 says is not so. Task T1 (tests only) fixes both; the second now asks for what holds: `query_command` never answers `not_received` for it, 20 times.
  - Review of R3 (Sonnet): 0 blockers, 0 majors, 5 minors; all go to R3b. Decided by the orchestrator: a panic close that waits for the replay is sent although its HTTP client left, like one already sent.
- **L11 (2026-12-28), review of R1b by Sonnet.** 0 blockers, 1 major, 4 minors; all go to R1b2. In the same process no window was found where a command that was read answers `not_received`.
  The major: with `cache_database`, a reversal whose second leg was never sent answers `done` after a restart. Decided by the orchestrator: a tag with the number of legs, saved with each leg, so that the answer says that the plan was stopped by the restart. It is a new tag, not a change of one: older orders answer as before.
- **L12 (2026-12-28), suite of R1a, R1b, R3, R5a and T1 together (`d22ccaa`).** 1623 passed, 0 failed; the 9 tests with Valkey pass. A test of R3 needed one line to compile with the field `reason` of R1b (`crates/tickbrew-gateway/tests/engine_reconnect.rs:400`): it was added only in the worktree of the run and comes to the branch with R3b.
  T1: 20 reconnections right behind a submit, never `not_received`.
  - The 5 h window of Gemini ended at 02:04 and opens again at 05:41. Next, in this order: R3b (cut, partly written) and R1b2; R2 and R5b at the same time; R4; R6; R7; R8. The prompts are written.
- **L13 (2026-12-28), R3b closed.** `c22da0f`: the run of Gemini was cut by the quota at 02:04 with the five items written; the orchestrator only applied `cargo fmt`. Suite: 1627 passed, 0 failed; the 9 tests with Valkey pass. There is no report of the writer, so the messages of the tests that failed first are not known.
  A `send_line` that fails after a command was recorded cannot happen now: recording and queueing hold a gate that every transition of the link takes. The prompt of R4 is written.
- **L14 (2026-12-28), review of R3b by Sonnet (read, not run).** 0 blockers, 0 majors, 4 minors: a panic close that becomes free to go at the very instant of its deadline is sent although its caller is told it expired (to R2); two startup errors that can name the wrong cause, and pending commands left without an answer by `shutdown`, not reachable today (to R4). Locks, single send, release of the id and "202 without a line" were found right.
- **L15 (2026-12-28), R5b written and reviewed.** `d93d3dd`: suite 1646 passed, 0 failed; the 9 tests with Valkey pass. Review (Sonnet, read): 0 blockers, 1 major, 1 minor. The permission has no way around it and gives no right over accounts; nothing of the process leaks; a foreign engine gets no byte.
  The major: a new watch of `engine:/` could put an old state back and spread it to every watch until the next change (`engine.rs`, `Module::watch`). Batch R5b2.
- **L16 (2026-12-28), R5b2 and R1b2 taken; R4 written and reviewed.** R5b2 `bbf574f`: read by the orchestrator. R1b2 `478cfb1`: the run hung 43 minutes in a test of its own that held a std lock across an `.await` and stopped the clock of the runtime; the orchestrator stopped that process and the writer corrected the test. The engine code was not the cause.
  - R4: suite 1667 passed, 1 failed (`commands_in_flight_refuse_a_second_one_of_the_same_kind_and_an_unanswered_one_is_unknown`: an unknown modify is now settled when its order ends, as the contract says; the expectation changes). Taken before R2 because both change the same files and without R4 a reconnection leaves its records unknown.
  - Review of R4 (Sonnet, read): 1 blocker, 1 major, 6 minors. Blocker: at the 3 s of asking a line half read was lost. Major: `stopped` without a plan was dropped and a cut reversal ended `filled`. Both checked in the code. Batch R4b.
  - Not taken: live events held while asking are lost if the link drops before the answer (the next connection asks again; with a new engine a cTrader order stays `unknown`, which is the safe side); an external order of a simulated account absent from the replay in the same run leaves the list, as before.
- **L17 (2026-12-28), branch with R5b, R5b2 and R1b2.** Suite: 1652 passed, 0 failed. With Valkey 9 pass and 1 fails, new and never run by its writer: `query_command_reports_stopped_netting_status_after_restart_when_legs_missing` (`cache_database.rs:1143`). Its premise is wrong (the simulator has a price at once and both legs fill); the engine is right and the case is covered without a real restart by the test of `node.rs`.
  - Recheck of the major of R1b (Sonnet): fixed for market orders; not when the reversal comes from a held stop, whose primary is in the cache since the submit and is counted as a leg sent. Same defect, so a second correction: item 0 of R2, with the test above.
- **L18 (2026-12-28), R4 taken with its corrections.** R4b (`098f79f`): suite 1678 passed, 0 failed. Limited recheck (Sonnet, read): the blocker is fixed; of the major one variant was left (a cut plan whose first leg is still open when the engine answers ended `unknown`), so a second correction R4c (`8de99c6`), read by the orchestrator against that finding.
  - R2 was not started: the week of Gemini had 2.8% left. Its item on the reversal of a held stop went apart as R1b3.
- **L19 (2026-12-28), R1b3 closed; the week of Gemini is spent.** `00bc732`: the quota ended at 07:14 with the work written and no report. Review (Sonnet, read): the count is right in every case asked; 1 major and 3 minors.
  The major was in a line that nobody asked for, `node.dispose()` after the run of the node: with a database that hangs, a fatal error would never let the process end. The orchestrator took the line out. Suite of the branch after it: 1683 passed, 0 failed; the 10 tests with Valkey pass, and the one that depends on what was saved passes 8 more times.
  - Follow-up, not of this feature: closing the cache database at shutdown (it writes what is still queued; without it nothing guarantees the last writes), with a limit of time on the fatal exit and a test with a Valkey that hangs.
  - Minors not taken: `step_intent` reads the injected fault again instead of using the value already read; after a restart the reason says "engine restarted before every leg was sent" also when the close had been rejected before.
  - State: R1a, R1b, R3, R4, R5a and R5b are on the local branch. Next, when the quotas renew (12-31 17:00): R2 (prompt written: `/var/tmp/tickbrew-client/k9/r2.md`; if it is gone, S2 and § Clock have it all), R6, R7, R8. Nothing is pushed; the pull requests wait for the maintainer.
- **L20 (2026-12-28, maintainer, verbatim), no pause; quotas staggered.** "Si acepto tu recomendación, tener las cuotas escalonadas me parece mucho mas conveniente por si algun agente se queda sin nada, siempre habrá otro que pueda cerrar sesiones, guardar memoria (engram) o realizar algún pendiente que deje el arbol limpio y sin complicaciones.  Es mas prudente que tu como orquestador coordines que trabajo le cargas mas a cada agente en lugar de apegarnos estrictos al porcentaje y fechas de vencimiento."
  - It replaces the wait until 12-31 17:00 of L19; rule 9 of `CLAUDE.md` changed. Recommended and accepted: today, in a new chat, Claude (Sonnet, `tickbrew-writer`) writes R2, because its week expires first; from 16:11 Gemini reviews R2 and writes R6; then R7, R8 and the session of the maintainer; the pull requests with the maintainer's word.
  - Still to ask: stop at the third exit or at the fourth; publish after R2 or before.
- **L21 (2026-12-28, maintainer), decisions in an options window.**
  - The limit of the restarts: "A la cuarta caída (Recomendado)": started again after 1, 5 and 30 s; the fourth exit in 10 minutes stops it. It replaces the third exit of L2 and L5. Why: with 6 s of waits in all, a fault that lasts a little longer leaves the engine off, with nobody looking after the stops it holds. Task R5c.
  - The pull requests: "Después de R2 (Recomendado)": without the expiry, an engine that wakes from a freeze could run late orders behind a Gateway that now reconnects by itself. The push still needs its own permission.
  - Decided by the orchestrator: R2 is split in two units, each with its commit (rule 9): R2a and R2b. The old prompt left out `link.rs` and `lib.rs`, where the idle timeout lives, and did not say that the driver only turns every 10 ms while a netting intent is active: without that, plain idleness would count as a freeze.
  - Quotas at 08:00: Claude 63% of the 5 h window and 81% of the week; Gemini 0% of the week until 16:11. So R2 is written by Sonnet and reviewed by Gemini after 16:11.
- **L22 (2026-12-28), R2a written.** `ebc26e7`: suite 1695 passed, 0 failed; the 10 tests with Valkey pass; clippy and fmt clean. The orchestrator read the code against the prompt; the review by the other provider waits for the week of Gemini.
  - As written: settings are checked by the server right before it saves them, because the file is their first effect; `query_command` keeps to submit, close and keep, as the contract says; an expired repeat of settings already applied gets `expired`, because settings never had an answer for duplicates.
  - Known limit, not changed: a held order whose trigger fired and that waits behind another plan has no plan of its own yet, so after a freeze it still starts one, like a held stop that was crossed while the engine was down.
  - Not proven yet: the real driver through a freeze (R2b and R7).
  - Prompts written: `r2b.md` (with R5c, which goes apart after it), `r6.md`, `r7.md` in `/var/tmp/tickbrew-client/k9/`.
