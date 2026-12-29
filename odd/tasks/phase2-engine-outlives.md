# Phase 2: an engine that outlives its Gateway

Objective: a Gateway that dies or freezes is replaced without stopping the engine, which goes on with its orders and held stops.
Branch: `feat/phase2-engine-outlives`, on `main` (`0a2a228`). Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`) with Valkey, in the build worktrees.

## Specs

- **S1 - Origin and design.** Step 2 of `docs/gateway-recovery.md` and the decisions of L1. Contract: `docs/engine-outlives-gateway.md`; its § Not in this feature is out of scope.
- **S2 - Engine.** Own session, lifeline only until it is ready, orderly stop by signal, `config_digest` and `outlives` in `hello`.
- **S3 - Taken back.** `serve` finds a living engine and takes it back, or does what § The Gateway says for each other case; never two engines.
- **S4 - Stop.** A requested stop ends both in order; `tickbrew engine-stop` ends an engine that is alone.
- **S5 - Frozen.** The guard tells at 30 s and kills at 60 s, only a server whose engine outlives it.
- **S6 - Replaceable.** The systemd and container examples keep the engine alive without the guard being needed by anything.
- **S7 - Proof.** The cases of § How it is proven of the contract.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| V0 | S1 | design: cross review of the contract by the other provider | none | in progress |
| V1 | S2 | engine: session, lifeline, signals, `hello` | items 3, 4 | pending |
| V2 | S3 | `serve`: find, take back and watch an engine that is not its child | items 3, 4 | pending |
| V3 | S4 | stop in order; `tickbrew engine-stop` | items 3, 4 | pending |
| V4 | S5 | `tickbrew guard`: end a frozen server | item 4 | pending |
| V5 | S6, S7 | examples and proofs of the whole | none | pending |
| V6 | S1-S7 | cross reviews, verifier, session of the maintainer | items 3, 4 | pending |

## Log

- **L1 (2026-12-29), decisions of the maintainer.** Request, verbatim: "Después, propónme el diseño del paso 2 (que el motor sobreviva al servidor) antes de escribir código." By choice of options:
  - Stop: "Se detienen los dos (Recomendado)". Engine alone: "Sin límite (Recomendado)". Frozen: "Avisa a 30 s, mata a 60 s (Recomendado)".
