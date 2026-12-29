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
| G0 | S1 | design: cross review of the contract by the other provider | none | in progress |
| G1 | S2, S3 | `serve`: exit status and health socket; `tickbrew health` | item 3 | pending |
| G2 | S4, S5 | `tickbrew guard`, with the waits shared with the engine | item 4 | pending |
| G3 | S6, S7 | proofs of the whole with the real server; documents and examples | none | pending |
| G4 | S1-S7 | cross reviews, verifier, session of the maintainer | items 3, 4 | pending |

## Log

- **L1 (2026-12-28), decisions of the maintainer.** Request, verbatim: "Al cerrar R8, propónme el diseño de la recuperación del Gateway (vigilante modular, L24, con el dato de L26) antes de escribir código."
  - Base: "Aprobar la base (Recomendado)": a small guard in a process of its own (`tickbrew guard`), replaceable by systemd or another, over a contract of three parts: exit codes, a local health query from the first moment, and restarts after 1, 5 and 30 s and then every 60 s without sending orders again.
  - Engine: "Dos pasos, motor vivo (Recomendado)": step 1, a dead Gateway is started again with its engine and a frozen one is only told, without killing it; step 2, the engine outlives the Gateway and then a frozen one is started again.
