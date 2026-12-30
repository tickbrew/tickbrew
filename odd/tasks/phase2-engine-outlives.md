# Phase 2: an engine that outlives its Gateway

Objective: a Gateway that dies or freezes is replaced without stopping the engine, which goes on with its orders and held stops.
Branch: `feat/phase2-engine-outlives`, on `main` (`0a2a228`). Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`) with Valkey, in the build worktrees.

## Specs

- **S1 - Origin and design.** Step 2 of `docs/gateway-recovery.md` and the decisions of L1. Contract: `docs/engine-outlives-gateway.md`; its § Not in this feature is out of scope.
- **S2 - Engine.** Own session, lifeline only until it is ready, orderly stop by signal, `config_digest` and `outlives` in `hello`.
- **S3 - Taken back.** `serve` finds a living engine and takes it back, or does what § The Gateway says for each other case; never two engines.
- **S4 - Stop.** A requested stop ends both in order; `tickbrew engine-stop` ends an engine that is alone.
- **S8 - Order of the previous server.** A new server tells how a command of the previous one ended, by its command, asking the engine.
- **S5 - Frozen.** The guard tells at 30 s and kills at 60 s, only a server whose engine outlives it.
- **S6 - Replaceable.** `tickbrew engine-config`; the systemd and container examples keep the engine alive without the guard being needed by anything.
- **S7 - Proof.** The cases of § How it is proven of the contract.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| V0 | S1 | design: cross review of the contract by the other provider | none | reviewed and corrected (L2, L3) |
| V1 | S2 | engine: lifeline, signals, `hello`; the shared digest | items 3, 4 | done, Gemini (`c0f1066`) |
| V2 | S2-S4 | `serve`: engine in a session of its own, stopped in order; find, take back and watch an engine that is not its child | items 3, 4 | done, Sonnet (`258993c`, `2181da0`) |
| V3 | S4 | `tickbrew engine-stop` | items 3, 4 | done, Sonnet (`9f077ce`, `909780e`) |
| V3b | S8 | Gateway: read an order of the previous server by its command | item 3 | done, Gemini (`d79f01c`, `379ff1e`, `6c0b49d`) |
| V4 | S5 | `tickbrew guard`: end a frozen server | item 4 | done, Sonnet (`1a03459`, `7bff0c6`) |
| V5a | S6 | `tickbrew engine-config` and the examples | item 5 | done, Sonnet (`32b5c87`, `7bff0c6`) |
| V5b | S7 | proofs of the whole with the real programs | none | done, Gemini (`ecdc885`, `d96910d`) |
| V6 | S1-S8 | cross reviews, verifier, session of the maintainer | items 3, 4 | done: verified (L13, L19) and seen by the maintainer on the demo account (L18, L19); merged (L22) |

## Log

- **L1 (2026-12-29), decisions of the maintainer.** Request, verbatim: "Después, propónme el diseño del paso 2 (que el motor sobreviva al servidor) antes de escribir código." By choice of options:
  - Stop: "Se detienen los dos (Recomendado)". Engine alone: "Sin límite (Recomendado)". Frozen: "Avisa a 30 s, mata a 60 s (Recomendado)".
- **L2 (2026-12-29), V0: review of the design by Neon.** 4 blockers, 4 majors, 3 minors, all taken. The first was read in the source by the orchestrator (`adapter.rs`, `link.rs`, `server.rs` of the engine): a new server answers `404` for a command of the previous one, so the promise that the engine settles an `unknown`
  did not hold for an order that had ended; it became S8. The others: the digest did not cover the state directory; a signal to a number of process given to another program; `engine-stop` without the state directory or the locks of `serve`; cases missing in the table of the Gateway; a foreign engine in the place of one taken back;
  a guard that could not kill its own child with the queue of the health socket full, or that would restart a server asked to stop; and the systemd example without its command nor its way to stop both.
- **L3 (2026-12-29), recheck of V0 by Neon.** 9 of 11 fixed. The other two and what the correction had brought (2 blockers, 2 majors, 1 minor in all) are corrected in the contract: the guard takes the handle of a watched server while it answers, not when its socket may be full; a refused command has no order to show, so the answer has a
  shape of its own; a foreign engine in the same state directory; the clock of `started_at` and the shape of `not_received`; the end of the guard when its server did not end well. This last correction was read by the orchestrator, without a third review: each unit of code has its own.
- **L4 (2026-12-29), permission to write code.** By choice of options: "Sí, construir todo (Recomendado)": V1 to V5 in local commits, the other provider reviews, suites with Valkey; it stops before publishing, merging or the demo account.
- **L5 (2026-12-29), V1 written and reviewed** (`c0f1066`, Gemini; review by a Sonnet sub-agent: 0 blockers, 1 major, 8 minors, all taken). The major: the digest now fails to compile when a field is added and nobody decides about it.
  - The correction made a stop during the reading of the files end with `0` even with a wrong configuration, because its prompt asked for "at once"; two older tests showed it in the suite. Now the engine waits 1 s at most for that reading: an error keeps its status, a blocked one ends with `0`.
  - The two correction batches were read by the orchestrator and run, without another cross review. Suite: passed 1843 failed 0, Valkey 11 of 11, clippy and fmt clean.
  - Accepted limit: that the settings lock is held between the return of `run` and the end of the process is proven inside the process, not from outside.
- **L6 (2026-12-29), V2 written and reviewed** (`258993c`, Sonnet high). Suite: 1865 passed, 0 failed, Valkey 11 of 11, clippy and fmt clean, and no engine left behind. Review by Neon: 1 blocker, 2 majors, 4 minors, all accepted and back with the writer in one batch: a stop before `ready` could hang when the engine did not die;
  a restart did not look at the lock of the settings file; the digest compared raw paths; and the rest in tests and messages. With them goes an older race of the engine, which said `busy` for an instant after a client had left.
  - A stop asked while the server still looks for an engine leaves that engine as it was, because it was not taken back yet, and says how to end it.
  - The surfaces of the prompt lacked `crates/tickbrew/src/lib.rs` and `tests/cli.rs`; added by the orchestrator. V3b goes at the same time on Gemini, in files that V2 does not touch; its first launch stopped, writing nothing, because `settings.rs` of the Gateway was missing in its surfaces.
- **L7 (2026-12-29), V2 corrected** (`2181da0`, Sonnet high, 24 min). Suite: 1872 passed, 0 failed, Valkey 11 of 11, clippy and fmt clean, no engine left. Recheck by Neon of the blocker and the 2 majors only: the three fixed; 1 new minor (a symbolic link to `engine-config.json` is
  compared by its own name), given to the writer of V3, who works in the same file.
  - Without a test of its own, said by the writer: a child that survives SIGKILL, a passing I/O error of the path of the settings file, and a process that ends right before the kill.
  - The tests of `crates/tickbrew` that start processes take turns (`FORKS`): `--lib` failed 41 of 200 runs before and 0 of 400 after.
- **L8 (2026-12-29), V3b written and reviewed** (`d79f01c`, Gemini; review by a Sonnet sub-agent: 0 blockers, 2 majors, 3 minors, all taken in `379ff1e`). The first major: the code of the answer told that a command existed in another account. The Gateway answered by itself for the ids it knew; now it asks the engine, which already answers
  `not_received` for another account. The recheck of the majors found one that this correction had brought: a waiting read could take the refusal of a panic close, of the cancel of an external order or of a change of settings with the same id. Corrected in `6c0b49d`, by a rule: an error answers a read only when this server does not know the id in
  any form, and an own command that is not an order is `not_found` without asking. This last batch was read by the orchestrator, without a third review.
  - Four older tests of `e2e.rs` read an unknown id against an engine that did not answer; they answer now.
- **L9 (2026-12-29), V3 written and reviewed** (`9f077ce`, Sonnet high). Suite: 1887 passed, 0 failed, Valkey 12 of 12. Review by Neon: 1 blocker, 2 majors, 4 minors, all accepted. The blocker came from the prompt of the orchestrator: a listener that did not say `hello` got SIGTERM when the settings file was held, which proves neither that it is
  that engine nor that it has no server with `--no-spawn-engine`. Now only what said `hello` is signaled (contract, § The Gateway); a frozen engine is named and left to a person.
- **L10 (2026-12-29), corrections of V3 and V5a** (`909780e`, `32b5c87`, Sonnet high). Suite of both: 1934 passed, 1 failed, Valkey 12 of 12. The failure was an older test of `namespace.rs` that read the order of another account against an engine that did not answer, a change of V3b that was asked for; corrected with V4. Neon: the six corrections of
  `engine-stop` fixed; of V5a 0 blockers, 2 majors (tests that did not protect the examples) and 3 minors.
  - The systemd example, run for real by the orchestrator with units of another name: server killed, back in 5 s with the same engine; engine killed, server untouched; both stopped in 112 ms with no process left. systemd tries again every 5 s a configuration that `engine-config` refuses, because its rule for status 2 does not cover `ExecStartPre`: documented there.
- **L11 (2026-12-29), V4 written** (`1a03459`, Sonnet high, 30 min; Gemini's turn skipped, its window was spent). Suite: 1966 passed, 0 failed, Valkey 12 of 12.
  - Accepted limit: a server that freezes in the first 5 s after it is ready, before the next question of the guard, is told and not killed, because its last line did not say yet that its engine outlives it.
- **L12 (2026-12-29), V4 reviewed, V5b written and reviewed** (`ecdc885`, Gemini; corrections `7bff0c6`, Sonnet, and `d96910d`, Gemini).
  - V4, by Neon: 0 blockers, 1 major, 2 minors. The major: the guard could keep the handle of a server that had ended, and the one after it was then not killed. Rechecked: fixed. The 30 s notice counts now as the kill does, so a suspended machine adds no silence.
  - The recheck found 2 minors, accepted as limits because no signal can reach another process: a server that ended while something else holds its socket without answering is still told as silent; and a new server that takes the same process number during one question is not killed if it freezes before the next one, 5 s later.
  - V5b, by a Sonnet sub-agent: 0 blockers, 1 major (a proof that raced the clock), 5 minors. The corrections were read by the orchestrator, without another review.
  - Limit of the proof of the panic close: it covers one that the engine had not begun when the server died.
  - The container example, run for real by the orchestrator (all removed): the same engine after the server was killed and after it was frozen (killed at 60 s, a new one at 68 s), no zombies, and a stop in 100 ms with status 0.
- **L13 (2026-12-29), V6: suite and independent verifiers.** Suite at `d96910d`: 1973 passed, 0 failed, Valkey 12 of 12, format and clippy clean.
  - Gemini Helium over S1-S8: S1 to S6 and S8 PASS. S7 NOT VERIFIED, for lack of evidence and not for a failure: the output of the two examples run by the orchestrator was not kept, and the run on the demo account waits for the permission of the maintainer.
  - Sonnet sub-agent over S2 and S8, high risk and written by Gemini: both PASS, 0 blockers, 0 majors, 3 minors. The first: a signal before the engine is ready does not close the cache database; the contract said "at any moment" and says now what the code does.
  - Known limits, not corrected: a command sent again with the id that is being read at that instant can take the refusal of that reading, so a cancel can read `refused` when the one of the previous server was applied (the state of the order itself stays the one of the engine); and a `done` without any order would read as `not_found`, which no real engine was seen to answer.
- **L14 (2026-12-29), the session of the maintainer is ready.** `/var/tmp/tickbrew-client/session-v6/GUIA.md`, release programs built at `fe394b4`, simulator only. The orchestrator tried every step but the ones seen in the window of the client: the server killed (back in 1 s, same engine); a held stop released 3 s after the server froze and closed the position once, with the server
  killed at 60 s and replaced; a freeze of 40 s told and not killed; the engine alone, refused to another configuration with status 2 and taken back by the right one; `engine-stop`, twice; and the ordinary stop of both in 0.16 s.
- **L15 (2026-12-29), the maintainer on the simulated session** (not tested; closed by the orchestrator), verbatim: "Está muy complicado este esquma de simulación que me das, sobre todo porque me quieres poner a leer un archivo markdown (GUIA.md) que vuelve confuso el proceso para mi.  Si puedes realizar tu la simulación y yo verla en vivo por mi está mejor a tener que hacer N pasos en distintas terminales, leer una guia ajena a esta ventana en otra
  y aparte intuir encontrar lo que realmetne quieres que muestre.   Para mi la mejor simulación sería cuando pruebe en una demo real el comportamiento del servidor.  ¿Que opinas..?"
- **L16 (2026-12-29), decisions of the maintainer.** One run on the demo account 49906084 is authorized, operated by the orchestrator and watched live: BTCUSD 0.01, only from a flat account, everything closed and read back at the end; rehearsed first in the simulator. The rule of `CLAUDE.md` § Maintainer testing changes with the text that was proposed, and with this note, verbatim: "Todas las simulaciones correlas tú, mi verdadera prueba será usando con las cuentas demo funcionalidades o features ya producidos de TickBrew.."
- **L17 (2026-12-29), the demo run is written and rehearsed** (`gwdemo/run2.py` of the phase 2 scratch directory, with a pause before each step). In the simulator: PASS in 113 s, the order on its way read by its command from the new server included. The first rehearsal hit the limit of L11: the server was frozen 1 s after it was ready, was told and not killed, and held its port until it was killed by hand. The limit is real for a server that hangs right after it starts: a candidate for a small correction, the guard asking sooner after a start.
- **L18 (2026-12-29), the run on the demo account, watched by the maintainer** (49906084, BTCUSD 0.01, 192 s, `gwdemo/demo2.txt`). A second server on the same account, never touched, was the witness.
  - Server killed: back and current in 1.2 s with the same engine (10.6 s in the run of `phase2-gateway-recovery.md` L8, when the engine ended with it).
  - Server frozen with a buy stop held by the engine: the stop crossed at once: released 0.13 s after it was placed and about 0.02 s after the freeze, filled by the venue 0.25 s later (times of `engine.log`; the moment of the freeze is inferred from the commands around it, not recorded). The "5.0 s" of the output is when the script looked, not when it crossed. The server was told at 30 s, killed at 60 s, replaced and current at 67.3 s; the stop filled once.
  - Server killed with an order on its way: the client was told `unknown`; the new server, asked by the command, told `accepted` with the number of the venue, and the venue had it once.
  - Engine killed: the server went on, a new engine was current in 5.6 s, nothing lost or doubled.
  - The recovered server closed both positions and canceled both orders. Read back flat by the witness and by a new server; result of the two positions: -0.35 and -0.34 USD.
  - The script ended with FAIL in this last step by its own error: it asked to cancel the closing order too, already filled, and TickBrew refused it, as it must. The trace of the commands shows that the witness had nothing left to clean. Corrected in the script; not run again.
- **L19 (2026-12-29), what the maintainer saw**, verbatim: "No, cTrader mostró las posiciones y tus ejecuciones, lo único que no llegué a ver nunca fue un stop, no se si esté fue marcado en el servidor del broker o solo lo ejecutó el lado virtual de TickBrew...". It was only on the side of TickBrew, as asked (`custody` `local`): the venue received a market order when the price crossed. The maintainer watched the server and the engine
  recover on the demo account: `verified` for those rows. S7 again, by Helium with the outputs of the examples and of the demo run: every case PASS but the stop of the systemd example, whose output was read before the units ended; run again and read when both were inactive.
- **L20 (2026-12-29), decisions of the maintainer, by options**: "Sí, corregirlo antes (Recomendado)": the guard asks sooner after a start, so that a server frozen in its first 5 s is replaced too (Gemini writes, Sonnet reviews, suite with Valkey). "Publicar en cadena, sin fusionar (Recomendado)": 3 or 4 stacked pull requests, each with its tests green; the merge is asked later.
- **L21 (2026-12-29), the first seconds of the guard corrected, and the publication.** `1647c4d` (Gemini): after a start of its own the guard asks every 500 ms until the first `ready` line, so the limit of L11 and L17 is now of about half a second. Review by a Sonnet sub-agent: 0 blockers, 0 majors, 2 minors (tests with little room on a slow machine), taken in `671f00b`. Suite at `1647c4d`: 1978 passed, 0 failed, Valkey 12 of 12.
  - Published as four stacked pull requests, not merged: #93 (engine, `2e993fc`), #94 (serve, `5133d9d`), the orders of the previous server with `engine-stop` (`989dc16`, which is `1eb5808` plus the change of `namespace.rs` that `1a03459` also brings, so that the slice is green by itself), and the guard with `engine-config`, the examples and the proofs.
- **L22 (2026-12-30), merged.** By choice of the maintainer: "Sí, los cuatro en orden (Recomendado)": #93 (`7c3240d`), #94 (`2741302`), #95 (`fc14915`) and #96 (`67f6a29`), each with its CI green, pointed at `main` before its merge, and its merge with the same tree as the reviewed commit. The published branches were deleted by GitHub; the feature is closed.
