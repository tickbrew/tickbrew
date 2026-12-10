# Feature: gateway-v1

Objective: Gateway, engine protocol and CLI v1 in simulation: configured accounts and instruments, market, stop and
stop-limit orders, cancel and modify, non-terminal partial fills, and a positions resource with ids.
Branch: `feat/gateway-v1` (from `main` at df6f4d8). Delivery: `ask-on-risk`. Runner: `cargo test --workspace`
(`CARGO_BUILD_JOBS=2`), `npm test` in `client/`.

## Specs

**S1. Scope (user, verbatim).**
- Choice: "Gateway v1 para cuentas reales (Recomendado)": "En simulación: cuentas e instrumentos desde configuración,
  cancel y modificar, órdenes market/stop, fills parciales no terminales y un recurso de posiciones con ids. Por qué:
  es la ruta crítica; sin esto el conector cTrader no tendría dónde mostrar sus órdenes, y no necesita credenciales."
- Question: "Gateway v1 (cancel, modificar, órdenes market/stop/stop-limit, fills parciales no terminales, cuentas e
  instrumentos desde configuración, recurso de posiciones con ids): ¿qué alcance de cliente incluye?"
- Choice: "API, motor y CLI; gráfico después (Recomendado)": "Protocolo v1, Gateway, motor y subcomandos de la CLI con
  sus tests; el cliente solo muestra fills parciales y estados nuevos sin romperse. Los gestos en el gráfico (arrastrar
  para modificar, cancelar desde la línea) van en la feature siguiente. Por qué: mantiene la feature revisable y prueba
  el contrato antes de la UI."
- Simulation only (NautilusTrader sandbox, synthetic quotes). No broker connection and no credentials.

**S2. Versioning.** The contract is `docs/protocol-v1.md` and `docs/gateway-api-v1.md`, written first by the
orchestrator (T0). v1 replaces v0: engine messages carry `"v":1`, HTTP paths are `/v1/...`, the WebSocket subprotocol is
`tickbrew.v1`. v0 is removed (L3).

**S3. Accounts and instruments from configuration.** `tickbrew serve --config <file>` (JSON) declares users, accounts
and instruments; the static `ACCOUNTS` and `SYN` tables of the engine go away. Without `--config` the current dev
setup (alice, bob, SIM-001, SIM-002, SYN) stays the default. The engine receives only accounts and instruments (never
user tokens). `hello` reports them; the Gateway refuses an engine whose `hello` does not match its configuration.
Each configured instrument gets its own synthetic series and `/market/<symbol>/quotes`.

**S4. Order types.** `order_type` is `market`, `limit`, `stop` (stop-market, `trigger_price`) or `stop_limit`
(`price` and `trigger_price`). Field presence and tick alignment are validated by the Gateway (`invalid`) and again by
the engine (`invalid_value`).

**S5. Non-terminal partial fills.** A fill that leaves quantity open puts the order in `partially_filled`, which is
not terminal. The order carries every fill (price, quantity, `ts_event`), `filled_quantity` and `avg_px`. Tests must
produce a partial fill deterministically in the sandbox; if the sandbox cannot, the writer reports it and stops.

**S6. Cancel.** `exec {"op":"cancel","command_id":…}` on `/accounts/<id>/orders/<order command_id>`. Pending and
result states come from NautilusTrader (`pending_cancel`, `canceled`, cancel rejected). A cancel without an
authoritative answer within the deadline is `unknown` as a command; the order keeps its last authoritative state.
Nothing is resent; a repeated `command_id` is idempotent.

**S7. Modify.** `exec {"op":"modify","command_id":…,"quantity"?,"price"?,"trigger_price"?}` on the same path, with at
least one field. States from NautilusTrader (`pending_update`, updated, modify rejected). Same deadline, `unknown` and
idempotency rules as S6. A market order cannot be modified. Cancel and modify of a terminal order are `conflict` and
are not forwarded. On an `unknown` order, cancel is forwarded and modify is refused (`conflict`) (L3).

**S8. Positions with ids.** `/accounts/<id>/positions` supports read and watch (snapshot, then updates) with the
NautilusTrader `position_id`, symbol, side, quantity, average open price, realized PnL and timestamps, from engine
position events (opened, changed, closed). Fills carry their `position_id`. The OMS type is per account in the
configuration: `netting` (default) or `hedging`. Rights: `read`, as for orders.

**S9. CLI.** `tickbrew exec` follows a cancel or modify until its command leaves `forwarded`/`received`, with the same
exit codes as submit (`5` unknown, `6` rejected). `read`/`watch` work on the new paths. Help text and docs updated.

**S10. Client.** The web client moves to `/v1` and displays `partially_filled`, `pending_cancel`, `pending_update`
and the new order types without breaking. No new chart gestures.

**S11. Invariants.** NautilusTrader owns orders, executions and positions; the Gateway never fabricates an order or
position state. Unknown outcomes stay visible; nothing is resent. Prices and quantities are decimal strings;
timestamps are integer nanoseconds. Authorization happens before dispatch.

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T0 | S2-S9 | inline (orchestrator: docs contract) | done | this commit |
| T1 | S3 | tickbrew-writer (agy Claude quota 0%) | todo | |
| T2 | S4, S5 | tickbrew-writer | todo | |
| T3 | S6, S7, S9 | tickbrew-writer | todo | |
| T4 | S8 | tickbrew-writer | todo | |
| T5 | S10 | tickbrew-writer | todo | |

Writers run one at a time: each task changes `tickbrew-proto`, the engine and the Gateway, so the units are not
independent. Each Rust task is a high-risk item 3 (public API and CLI contract) and gets Neon review plus the
independent verifier at the end of the feature. Forecast: about 2,500 authored lines; delivery needs a chain decision
before publishing.

## Log

**L1 (2026-12-10, user):** "API, motor y CLI; gráfico después (Recomendado)" (scope of S1), chosen after "Gateway v1
para cuentas reales (Recomendado)". Order agreed: "Sí, T2 primero y luego Gateway v1 (Recomendado)".

**L2 (2026-12-10):** ctrader-probe T2 is committed (096a4a1) and under review; its live run waits for the cTrader
app to become Active. Gateway v1 starts from `main` in the worktree `../tickbrew-gateway-v1`. Map of v0: static
`ACCOUNTS`/`SYN` in `crates/tickbrew-engine/src/node.rs:51-80`; `OmsType::Netting`, `AccountType::Cash` at
node.rs:160-161; Gateway users and accounts from JSON in `crates/tickbrew-gateway/src/config.rs`; only `submit` on
orders; `filled` terminal. Contract today: `docs/protocol-v0.md`, `docs/gateway-api-v0.md`.

**L3 (2026-12-10, user):** "v1 reemplaza a v0 (Recomendado)"; for an `unknown` order: "Cancel sí, modify no
(Recomendado)". S2 and S7 updated.
