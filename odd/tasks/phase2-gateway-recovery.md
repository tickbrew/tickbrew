# Phase 2: recovery of the Gateway

Objective: a server that died is started again by itself, and one that is starting or frozen is told from a dead one, by a small guard that can be replaced.
Branch: `feat/phase2-gateway-recovery`, on `main` (`7f40fd8`). Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`), in the build worktrees.

## Specs

- **S1 - Origin and design.** L24 and L26 of `odd/tasks/phase2-engine-reconnect.md` and the decisions of L1 below. Contract: `docs/gateway-recovery.md`; its § Not in this feature is out of scope.
- **S2 - Exit status.** `0` asked to stop, `2` only a person can correct it, any other can be tried again.
- **S3 - Health.** A private local socket answers `starting`, `ready` or `stopping` from the first moment, before the port is open; `tickbrew health` reads it.
- **S4 - Guard.** `tickbrew guard` starts the server again after 1, 5 and 30 s and then every 60 s with no limit; nothing is sent again. A server that already answers is watched and not duplicated.
- **S5 - Frozen.** A server that does not answer is told and not killed.
- **S6 - Replaceable.** Nothing depends on the guard; systemd and a container fulfil the same contract, with an example.
- **S7 - Proof.** The cases of § How it is proven of the contract.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| G0 | S1 | design: cross review of the contract by the other provider | none | reviewed and corrected (L2) |
| G1a | S2 | engine: status `1` for a settings file in use; the end of the standard input attended from the start | items 3, 4 | done, Sonnet (`510c866`, `9258d97`) |
| G1b | S2, S3 | `serve`: exit status, health socket and its lock; `tickbrew health` | item 3 | done, Gemini (`48c13cf`, `9b0f20e`, `b9746c6`) |
| G2 | S4, S5 | `tickbrew guard`, with the waits shared with the engine | items 3, 4 | done, Sonnet (`f79de3d`, `abd0ce8`, `bf764bf`) |
| G3 | S6, S7 | proofs of the whole with the real server; documents and examples | none | done, Gemini (`6ff5b41`, `bea069d`) |
| G4 | S1-S7 | cross reviews, verifier, session of the maintainer | items 3, 4 | done: verified (`91775b2`, `32103a0`) and tested by the maintainer on the simulator (L7) |

## Log

- **L1 (2026-12-28), decisions of the maintainer.** Request, verbatim: "Al cerrar R8, propónme el diseño de la recuperación del Gateway (vigilante modular, L24, con el dato de L26) antes de escribir código."
  - Base: "Aprobar la base (Recomendado)": a small guard in a process of its own (`tickbrew guard`), replaceable by systemd or another, over a contract of three parts: exit codes, a local health query from the first moment, and restarts after 1, 5 and 30 s and then every 60 s without sending orders again.
  - Engine: "Dos pasos, motor vivo (Recomendado)": step 1, a dead Gateway is started again with its engine and a frozen one is only told, without killing it; step 2, the engine outlives the Gateway and then a frozen one is started again.
- **L2 (2026-12-28), G0: review of the design by Neon.** 4 blockers, 3 majors, 2 minors; all taken in the contract. The first was read in the source by the orchestrator (`settings.rs`, `lib.rs` of the engine): a new engine that starts while the old one closes finds the settings file locked and ends with `2`, which would have stopped the guard for good in the very case it exists for. The others: the health socket had no lock of its own, the guard and the server could look at different sockets, races between guards or with a server started by hand, Ctrl-C reaching the engine behind a frozen server, and a stop with no limit.
  - Not taken: the engine still ends with `1` for some permanent mistakes (a script, an unknown symbol of cTrader); the guard tries them again every 60 s, as the contract accepts.
  - Recheck: the 9 fixed. The correction had added a contradiction in a proof (Ctrl-C on a frozen server and a held stop that survives), a guard without its directory on a new machine and a health socket on the socket of the engine; the three corrected in the contract.
- **L3 (2026-12-28), G1a and G1b written and reviewed.**
  - G1a (Sonnet), reviewed by Gemini: 0 blockers, 3 majors (the end of the standard input during the startup), fixed and rechecked.
  - G1b (Gemini), reviewed by Sonnet: 0 blockers, 3 majors, 3 minors, all taken. A passing I/O failure (a full disk) gave status `2` and would have stopped a guard for good; the health socket was built in a temporary directory longer than its path; only a refused or missing socket means that nobody listens. The recheck left two of them half done: four startup calls still gave `1` for a directory without permission, and the test of the real server never proved `starting`. Fixed in `b9746c6`; that last diff was read whole by the orchestrator, without another cross review.
  - Suite at `9b0f20e`: 1779 passed, 0 failed, Valkey 11 of 11, clippy and fmt clean. At `b9746c6`: 1782 passed, 0 failed, Valkey 11 of 11, clippy and fmt clean.
  - Accepted limits: `stopping` is proven with `tickbrew health` over the health server of the test, because the real `serve` closes too fast to see it every time. A second `serve --no-spawn-engine` in the same runtime directory needs its own `--health-socket` (documented).
- **L4 (2026-12-28), change of chat before G2.** The writer of G2 was stopped by the orchestrator while it was still reading, with nothing written, to continue in a fresh chat. It is launched again from the start with the same prompt (Sonnet, high effort); this does not count as a failed attempt.
- **L5 (2026-12-29), G2 and G3 written, reviewed and run for real.**
  - G2 (Sonnet, high). Deviation taken: the server runs in a session of its own, not only in a process group. With the group alone the kernel sent SIGHUP to a frozen server when its guard went away, and ended it with its engine; the contract says so now.
  - Review of G2 by Neon: 0 blockers, 2 majors, 2 minors, all taken: a false silence told just before asking, a `--health-socket` that is not a socket retried for ever, a weak test and a silent first end after a watch. The fix proposed for the first kept the defect; the silence is judged only when a question ends.
    With them, the open point of the writer: a program replaced on disk during the start gave status `2`. The recheck called that one not fixed (the disk was looked at again after the failure); `bf764bf` marks the failure where it happens. That last diff was read whole by the orchestrator, without another cross review.
  - G3 (Gemini), reviewed by a Sonnet sub-agent: 0 blockers, 3 majors, 2 minors, all taken in `bea069d`; the corrections were read by the orchestrator and run, without a recheck by the reviewer.
  - Run by the orchestrator with the release program and simulated accounts. systemd (user unit, temporary copy of the example with other paths): back 6 s after SIGKILL, stop at once with no process left, a wrong configuration ends in `failed` with status 2 and 0 restarts. Rootless podman 6.2.1: the first example could not read
    a configuration of mode 0600 and podman started it 53 times in 4 s; without a configuration it served the development users. As corrected, with the documented command: healthy with the file at 0600, healthy again after SIGKILL, `unhealthy` while frozen and not killed, stop in 0.1 s with status 0, and without a file it stays stopped with status 2 after 10 tries.
  - Suite at `f79de3d`: 1811 passed, 0 failed, Valkey 11 of 11. At `6ff5b41`: 1821 passed, 0 failed, Valkey 11 of 11; clippy and fmt clean.
  - Accepted limits: with systemd and after a crash of `serve`, the engine is ended at once with the rest of the group; what it keeps only in memory is lost, as in the contract. The second stop signal and a repeated failure to create the server were proven only by the tests of the decision, not of the loop nor with the real program (corrected in L6).
- **L6 (2026-12-29), G4: verified, with one defect of the product found and corrected.**
  - Verifiers: Gemini (Helium) for S4, S5 and S7: pass, with a list of proofs that were missing. Sonnet for S2, S3 and S6, with its own probes: S3 pass; S2 failed, because a passing I/O failure (a full disk) on the settings file of the engine ended with `2` and a guard stopped for good; S6 failed, because systemd counts SIGHUP as a clean end and did not start again.
  - G4a (Sonnet, `91775b2`): the engine uses the rule the server had (`is_permanent_io_error`, now in the engine crate) for the settings and `--config`; `RestartForceExitStatus=SIGHUP` in the example. Review by Neon: 0 blockers, 1 minor, taken. Verified again: S2 pass (full tmpfs: status 1, and the guard tries again; permanent errors stay `2`), S6 pass (temporary unit: back with another process after SIGHUP).
    A test of the health socket failed once in a run of the writer. The race was shown with a temporary probe: a child forked by another test holds the socket for an instant (old assertion 20 of 20 failures, new one 0 of 20). Only the test changed.
  - G4b (Gemini, `32103a0`): the seven missing proofs, each seen failing with its behavior broken, among them the settings file held by an old engine, the case this design started from. Review by Sonnet: two minor findings in tests, taken in G4c (Gemini, `cae2a68`; 20 runs in a row; diff read by the orchestrator, without another cross review). The suite of the published head is told in its pull request.
  - The contract was made exact in three sentences: an engine that reads a file that never answers holds its lock until it does; a run that ends with `2` for what is found later can have said `starting`; `tickbrew health` gives `1` also when the connection fails for another reason.
  - Not taken, from before this feature: a passing I/O failure while the credentials file of cTrader is read still ends with `2`. It is in the queue.
  - Suite at `32103a0`: 1829 passed, 0 failed, Valkey 11 of 11; clippy and fmt clean.
  - The session of the maintainer was rehearsed by command line on the simulator with a private Valkey: killed, the server is back in about 2 s with the same positions and the resting order; frozen 41 s, told once and once when it woke up; stopped with status 0 and no process left; a broken configuration stops the guard with 2.
  - Maintainer, asked about publishing while away: "Publicar sin fusionar (Recomendado)": push and stacked pull requests, only with a clean suite with Valkey, no serious finding open and S2 and S6 verified. The merge is asked after the session.
- **L7 (2026-12-29), published, and the session of the maintainer.**
  - Publication: three stacked pull requests, #90 (`36f5f3e`), #91 (`bf764bf`) and #92 (`cf09ce8`), with green CI. #89 (`9258d97`) was closed: that slice was cut before the commit that updates the end-to-end test `serve_settings_survive_restart_and_state_lock_names_the_file` (`48c13cf`), so its CI failed on an old text.
    #90 holds its commits and goes to `main`. No code changed for it. A slice is cut only where the suite is clean.
  - Session, on the simulator with a private Valkey, from the output of the terminals of the maintainer and the log of the guard: orders sent; killed, back after 1 s with another process; frozen, told once and `status 5`; awake, told once, same process; killed again, back after 5 s; SIGTERM to the guard, end with `0` and `status 4`; a broken configuration, end with `2` and no new try.
    Not seen in the session: the waits of 30 and 60 s, because the server was killed twice and not five times; the tests cover them. What the client showed was not described step by step.
  - Feedback, verbatim: "A mi parecer todo corrió como lo diseñaste, ten en consideración que a mi se me puede escapar algún detalle de diseño porque yo no fuí el autor de estas recurrencias, pero no vi nada que me incomodara hasta el momento, el motor parece reinicarse solo cuando se muere o se detiene.  Faltarian las pruebas con las cuentas demo para ver comoportamientos reales ante situaciones críticas de interrupción y como tus mecanismos diseñados recuperan el estado de TickBrew."
  - Outcome: no defect to correct. The recovery has not been proven against a broker; a run on the demo account waits for the decision of the maintainer about its scope and moment.
- **L8 (2026-12-29), merged, and proven against a broker.**
  - Merge, by choice of the maintainer: "Fusionar en orden (Recomendado)": #90, #91 and #92, each with green CI; `main` is `0a2a228`, the same tree as the branch.
  - Run on demo 49906084, by choice of the maintainer: "Antes del paso 2 (Recomendado)" and "Sí, una corrida (Recomendado)". One run, PASS on every check, after three rehearsals on the simulator that corrected only the script. A second server on the account, never touched, told what the broker had. Two positions of 0.01 BTCUSD (56881513, 56881514) and a limit order far away:
    engine killed: current again after 5.6 s, nothing lost or doubled; server killed: the same, after 10.6 s; server killed and a position closed from outside meanwhile: the close is seen, once and with the same result; server killed with an order on its way: the client was told `unknown`, the order had reached the broker, is listed once and was not sent again;
    frozen 40 s with an order canceled from outside: told once, not killed, the cancel is seen on return; the recovered server closed the position opened before the failures.
  - The account was flat before and after. The maintainer, watching it, verbatim: "Vi las 2 ordenes long que ejecutaste con 0.01 lotes, te comento que se quedó una de las 2 abiertas, no se si esto haya sido a proposito en el esquema de tu prueba...". It was on purpose, for the last step, and was closed at 15:02:10; a fresh server read the account flat at 15:02:40. Result of the run: +0.10 USD.
  - Found, for step 2: with a broker the old engine takes seconds to close and holds its settings file, so the first start after a crash can fail with `1` and use up one more wait. Three crashes in a row cost 10, 34 and 65 s, all that time without an engine. It is what the contract accepts, and the main reason for an engine that outlives its Gateway.
  - Not covered on the demo: held stops, a panic close during a failure, the machine or the network going down.
