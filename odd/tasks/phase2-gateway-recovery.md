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
| G2 | S4, S5 | `tickbrew guard`, with the waits shared with the engine | item 4 | pending |
| G3 | S6, S7 | proofs of the whole with the real server; documents and examples | none | pending |
| G4 | S1-S7 | cross reviews, verifier, session of the maintainer | items 3, 4 | pending |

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
