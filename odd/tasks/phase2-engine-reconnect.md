# Phase 2: reconnection of the Gateway to its engine

Objective: when the engine link is lost, the Gateway takes it back by itself, tells the real outcome of what was unknown, and `serve` starts a dead engine again with a limit.
Branch: `feat/phase2-engine-reconnect`, on `feat/phase2-client`. Delivery: `ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`), in the build worktrees.

## Specs

- **S1 - Origin and design.** L37 of `odd/tasks/phase2-client.md` ("Entrega propia, enseguida (Recomendado)") and the decisions of L2 below. Contract: `docs/engine-reconnect.md`; its § Not in this feature is out of scope.
- **S2 - Engine.** `run_id`, `replay_done`, positions of simulated accounts replayed, `query_command` answered from memory, `expires_at` checked by the node before it starts a command, `expired`. Cancels never expire.
- **S3 - Link of the Gateway.** One task connects, replays and reconnects for the life of the Gateway. Commands are refused until `replay_done`; a link lost before it settles nothing. Nothing is ever sent again.
- **S4 - Outcomes.** Each `unknown` record ends as the table "What an absence means" says. What cannot be established stays `unknown` and listed. In simulated accounts of a new engine, positions and orders leave the lists with a last state "unknown" and the cause "engine restarted", and are still read by id.
- **S5 - The loss is taken back** on open watches of every account, simulated ones included.
- **S6 - Starting the engine.** After 1, 5 and 30 s; it stops at 3 exits in 10 minutes, shows it, and waits for a named operation (client, CLI or agent).
- **S7 - Client.** The marks of the loss go away by themselves, with the arrangement, bars and zoom kept; engine stopped and "Start engine"; records lost by a restart are told once.
- **S8 - Proof.** The cases of § How it is proven of the contract.

## Tasks

| Task | Specs | Route | Risk | Status |
| --- | --- | --- | --- | --- |
| R0 | S1 | design: cross review of the contract by the other provider | none | in progress |
| R1 | S2 | engine and protocol crate: `run_id`, `replay_done`, positions, `query_command` | items 3, 4 | pending R0 |
| R2 | S2 | engine and Gateway: `expires_at` and `expired` | items 3, 4 | pending R1 |
| R3 | S3, S5 | Gateway: the link task and its states | item 4 | pending R1 |
| R4 | S4 | Gateway: settlement of records and queries | items 3, 4 | pending R3 |
| R5 | S6 | `serve`: starts the engine again; `engine:/` and the CLI | items 2, 4 | pending R3 |
| R6 | S7 | client core and client | item 4 | pending R4, R5 |
| R7 | S1-S8 | cross reviews, verifier, session for the maintainer | none | pending |

## Log

- **L1 (2026-12-27, maintainer, verbatim), the request.** "Después continúa con lo que autorice y con el diseño de la reconexión del Gateway con el motor. Revisa las cuotas antes de lanzar escritores. No publiques ni cambies VISION.md sin mi decisión."
- **L2 (2026-12-27, maintainer), decisions in an options window.**
  - A dead engine: "Gateway, con límite (Recomendado)": started again after 1, 5 and 30 s; at 3 exits in 10 minutes it stops, shows it on every account and waits for a named operation. No order is sent again.
  - Records of a simulated account that a new engine does not know: "Retirarlos con aviso (Recomendado)".
  - Commands left in the queue of a frozen engine: "Caducan, salvo cancelar (Recomendado)": submit, modify, close and panic close carry a time limit equal to the one after which they are shown as unknown; a late one is refused with "expired".
- **L3 (2026-12-27), facts under the design**, from two scouts and read in the source at `7ab4073`: `Handshake::run` is called once (`link.rs:247`); the engine keeps running and accepts again (`server.rs:464`); no end of replay, no run id;
  live lines without a client are dropped, `NettingStatus` is not retained; closed orders stay in the registry and in NautilusTrader's cache (no purge); the socket is bound only after the node is ready, with the venue reconciled (`lib.rs:178`); the child is watched only during startup (`serve.rs:416`).
  - Decided by the orchestrator, to be looked at in R0: `engine:/`, who may start the engine ("administrators" in the configuration, nobody by default), and the reasons `not_received` and `engine_restarted`.
