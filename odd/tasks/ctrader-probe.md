# cTrader probe (prototype)

Objective: the smallest cTrader Open API prototype of `docs/ctrader-adapter-eval.md` §13, on a Fusion Markets demo
account. Branch: `feat/ctrader-probe`, stacked on `feat/ctrader-eval` (`83c0c5f`, not merged yet). Delivery:
`ask-on-risk`. Test runner: `cargo test` (`CARGO_BUILD_JOBS=2`).

## Specs

- **S1 — Scope.** Maintainer choice, verbatim: "Sí, demo en Fusion Markets (Recomendado)" for the option
  "Abrimos la feature del prototipo ya: lo que no necesita credenciales (prost, framing, conversiones, fórmula del
  breakeven con el ejemplo) avanza mientras Spotware aprueba la app; la conexión real espera la aprobación."
  - Demo account only, at Fusion Markets. No funded account, no market orders.
  - No credential (client id, secret, access or refresh token) in the workspace, in tests, in logs or in commits.
  - Not in scope: the NautilusTrader `DataClient` / `ExecutionClient` (a later feature), Gateway or client changes.
- **S2 — Protocol crate.** New workspace crate `crates/tickbrew-ctrader`.
  - The official `.proto` files are vendored byte-identical from spotware/openapi-proto-messages at commit
    `a9676f2` (MIT), with their LICENSE, under `crates/tickbrew-ctrader/proto/`.
  - Rust messages are generated at build time with `prost-build` from a descriptor set compiled by `protox`
    (pure Rust; no system `protoc` is installed or required).
  - Framing: encode and decode the TCP frame (4-byte big-endian length, then the serialized `ProtoMessage`), with a
    maximum frame size that rejects a corrupt length; a WebSocket helper that wraps and unwraps one `ProtoMessage`
    per message (no prefix).
  - AC: round-trip tests of a `ProtoHeartbeatEvent` and a `ProtoOAApplicationAuthReq` envelope through both
    framings; a truncated frame waits for more bytes; an oversized length is an error.
- **S3 — Wire conversions** to TickBrew's rule (prices are decimal strings, timestamps integer nanoseconds), per
  `docs/ctrader-adapter-eval.md` §4:
  - integer prices in 1/100000 → decimal rounded to the symbol's `digits` (examples from the schema: `123000` →
    `1.23`, `53423782` → `534.23782`);
  - `f64` prices from the venue → decimal rounded to `digits`; decimal → `f64` for orders only after rounding to
    `digits`;
  - volumes in cents → units (`1000` → `10.00`); money values with `moneyDigits` (`10053099944` with 8 →
    `100.53099944`);
  - milliseconds → nanoseconds; trend bar minutes → nanoseconds; historical tick deltas (first absolute, then
    differences from the previous element) → absolute prices and nanosecond times.
  - AC: a unit test per rule with the examples above.
- **S4 — Campaign breakeven formula**, `docs/ctrader-adapter-eval.md` §10: from signed fills `(q, p)`, multiplier
  `m` and costs `c` (quote currency, positive for a cost), `P* = (Σq·p + c/m) / Q`, absent while `Q = 0`. Exact
  decimal arithmetic.
  - AC: buy 2 @ 100, buy 1 @ 106, sell 2 @ 110 → 86; adding buy 1 @ 114 → 100; a short campaign; a cost that
    raises a long's breakeven; equal long and short open → no breakeven.
- **S5 — Probe binary** `ctrader-probe` (blocked until Spotware approves the application and the maintainer has a
  token from the Playground): credentials read from a file outside the workspace (for example
  `~/.config/tickbrew/ctrader-demo.toml`, mode 600, refused otherwise); application and account auth over
  WebSocket to `demo.ctraderapi.com:5035`; heartbeat every 10 s; account type, one symbol, 60 s of spots, reconcile,
  deals and deal offsets dumped as JSON lines; with an explicit flag, one minimum-volume limit order far from the
  market placed, amended and cancelled, recording every execution event.

## Tasks

Forecast: T1 ~350 authored lines plus the vendored `.proto` files (not authored), T2 ~200 (later).

| ID | Specs | Route | Risk | Status | Evidence |
| --- | --- | --- | --- | --- | --- |
| T1 | S2, S3, S4 | `tickbrew-writer` (agy Claude quota 0% until 2026-12-11T15:27Z); Neon review | item 5 (new dependencies: `prost`, `prost-build`, `protox`) → independent verifier | in progress | |
| T2 | S5 | `tickbrew-writer`; Neon review; independent verifier | item 2 (credential handling), item 5 | blocked: Spotware approval and demo token | |

Writer trigger: none (one unit); T1 is delegated because the orchestrator writes no source code (`CLAUDE.md`).

## Log

- **L1 (2026-12-10, maintainer decision, verbatim):** "Sí, demo en Fusion Markets (Recomendado)" in the
  ctrader-eval AC3 window (`odd/tasks/ctrader-eval.md` L15). Registration of the Open API application is in
  progress (ctrader-eval L13); website `https://github.com/tickbrew`.
- **L2 (2026-12-10, design):** no `protoc` on the machine (`which protoc` fails), so code generation uses
  `protox` + `prost-build`. The vendored `.proto` files keep their MIT license; TickBrew code is AGPL-3.0-only once
  `chore/license-readme` merges.
