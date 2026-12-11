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
- **S5 — Probe binary** `ctrader-probe`, a new crate `crates/tickbrew-ctrader-probe` (keeps the protocol crate
  free of network and config dependencies). Written and tested now; run against the demo once the maintainer has a
  token (L4).
  - Credentials file, default `~/.config/tickbrew/ctrader-demo.toml` (`--config` overrides): `environment = "demo"`,
    `client_id`, `client_secret`, `access_token`, `refresh_token`. Refused when the file is readable or writable by
    group or others, or when `environment` is not `demo`. Secrets never appear in output, logs, errors or `Debug`.
  - Transport: WebSocket over TLS to `wss://demo.ctraderapi.com:5035`, one Protobuf `ProtoMessage` per binary
    WebSocket message (`tickbrew-ctrader` framing); `ProtoHeartbeatEvent` every 10 s; `clientMsgId` correlates
    requests and responses; a request with no response before its timeout is reported as an unknown outcome and is
    never resent.
  - Flow: application auth; account list by access token; accounts with `isLive = true` are never used (listed
    as refused). Without `--account`, print the demo accounts and exit. With `--account <ctidTraderAccountId>`:
    account auth; trader info (account type, deposit asset, money digits); the symbol `--symbol` (default
    `EURUSD`) with its digits, lot and volume limits; `--seconds` (default 60) of spots; reconcile; deals of the
    last 7 days and the offsets of up to 20 of them.
  - Trading only with `--trade`: one LIMIT order of the symbol's minimum volume, priced at least 10% away from the
    market on the side that cannot fill (a buy below the bid), with a `clientOrderId`; once accepted, amend its
    price by one tick away from the market; then cancel it. Every execution and order error event is recorded. No
    market orders, ever.
  - Output: JSON lines on stdout, one per event, with prices as decimal strings and times in integer nanoseconds
    (`tickbrew-ctrader` conversions); diagnostics on stderr.
  - Token expiry or invalidation (`ProtoOAAccountsTokenInvalidatedEvent`, an access-token error) stops the probe
    with a message to refresh the token; the probe does not rewrite the credentials file.
  - AC: tests run without network against a local WebSocket server on `127.0.0.1` that scripts the cTrader
    responses: the handshake, a live account refused, spots converted, the trade sequence with an amend and a
    cancel, a missing response reported as unknown, the token-invalidated stop. Config tests: permissions, a
    non-demo environment, and `Debug` redaction. The live run against the demo is the maintainer's step.

## Tasks

Forecast: T1 ~350 authored lines plus the vendored `.proto` files (not authored), T2 ~200 (later).

| ID | Specs | Route | Risk | Status | Evidence |
| --- | --- | --- | --- | --- | --- |
| T1 | S2, S3, S4 | `tickbrew-writer` (agy Claude quota 0% until 2026-12-11T15:27Z); Neon review | item 5 (new dependencies: `prost`, `prost-build`, `protox`) → independent verifier | done | `cc001b8`, `9d91d4c` (L3) |
| T2 | S5 | `tickbrew-writer`; Neon review; independent verifier | item 2 (credential handling), item 5 (new dependencies) | done; live demo run passed (L6) | `096a4a1`, `32f2871` (L5); live run L6 |

Writer trigger: none (one unit); T1 is delegated because the orchestrator writes no source code (`CLAUDE.md`).

## Log

- **L1 (2026-12-10, maintainer decision, verbatim):** "Sí, demo en Fusion Markets (Recomendado)" in the
  ctrader-eval AC3 window (`odd/tasks/ctrader-eval.md` L15). Registration of the Open API application is in
  progress (ctrader-eval L13); website `https://github.com/tickbrew`.
- **L2 (2026-12-10, design):** no `protoc` on the machine (`which protoc` fails), so code generation uses
  `protox` + `prost-build`. The vendored `.proto` files keep their MIT license; TickBrew code is AGPL-3.0-only once
  `chore/license-readme` merges.
- **L3 (2026-12-10, T1 evidence):** `tickbrew-writer` built the crate (`cc001b8`): vendored `.proto` files
  byte-identical (`cmp`), `protox` 0.10 + `prost-build` 0.14 in `build.rs` (reads only `proto/`, no network),
  `rust_decimal` (already used by the engine), rounding half away from zero, prices padded to `digits` (`123000` at
  5 digits → `1.23000`). RED: stubs failed to compile (20 unresolved items); GREEN 22 tests; `cargo test --workspace`
  green; clippy not installed. Independent verifier (Sonnet): S1-S4 pass, S5 absent, own probes (byte-by-byte
  frames, max size, float noise, negative deltas, short and multiplier breakevens) all correct; 66 crates, all
  permissive licenses. Neon pass 1: no blockers; 2 major (`minutes_to_ns` overflow, `Decimal::new` panic for a scale
  above 28 on untrusted input) and 3 minor (empty frame and payload type 0, negative multiplier, rounding test that
  did not tell banker's rounding apart). One batch `9d91d4c` (RED: negative multiplier `Some(99)` vs `None`; new
  `Option` signatures failed to compile in the old tests); tests 8/10/10 green, workspace green. Neon pass 2: all
  five fixed, NO BLOCKERS. Next: T2 waits for Spotware's approval email and a demo token from the Playground.
- **L4 (2026-12-10, maintainer, verbatim):** "En mi página de cTrader de usuario ya tengo esto , en Credentials ya
  cadenas de ClientID y Secret. En Sandbox me sale lo del segundo screenshot, me supongo debo pedirle por "Account
  info & Trading" Token.." Application status: Submitted. Advice given: scope "Account info and trading", grant
  only the Fusion Markets demo account, store the credentials in `~/.config/tickbrew/ctrader-demo.toml` (mode 600),
  never in chat. Choices: "Sí, T2 primero y luego Gateway v1 (Recomendado)"; Gateway v1 client scope "API, motor y
  CLI; gráfico después (Recomendado)". Whether the Playground token works before approval is unverified; the probe
  will show it. T2 goes on branch `feat/ctrader-probe-run`, stacked on `feat/ctrader-probe` (PR #15).

**L5 (2026-12-10):** T2 code done. `096a4a1` adds `crates/tickbrew-ctrader-probe` (library + `ctrader-probe` binary,
tokio-tungstenite 0.30 with rustls/ring and webpki roots; no openssl). Independent verifier: no blockers (S1, S5 PASS;
credentials refused at modes 640/604/644/660 and non-demo environment; no secret in any output; only LIMIT orders; no
resend). Neon pass 1 (`/var/tmp/tickbrew-ctrader-eval/neon-probe-t2-r1.md`): 1 blocker (proxy `ProtoErrorRes` type 50
unhandled, response type unchecked; confirmed against the source), 3 major (`--url` allowed plaintext and the live
host; order events not correlated with the probe's order; one-sided spots dropped), 4 minor. One correction batch
`32f2871` fixed them plus verifier F2 (a rejected amend still cancels) and a binary no-secret test; 29 tests pass.
Neon pass 2 (`neon-probe-t2-r2.md`): all 8 fixed, NO BLOCKERS. Verifier F1 kept as specified: `isLive` absent is listed
and may be authenticated, but `--trade` requires an explicit `false`. Live demo run blocked: the cTrader app status is
"Submitted" and the Sandbox token with "Account info and trading" is available only when it is "Active" (KYC up to 3
business days).

**L6 (2026-12-11):** Live run against `wss://demo.ctraderapi.com:5035` from `main` at `3611030`, credentials in
`~/.config/tickbrew/ctrader-demo.toml` (mode 600, directory 700; never read by the agent), all three runs exit 0 with
an empty stderr. (1) Without `--account`: application authenticated; Fusion Markets demo `49906084` (traderLogin
10161651) listed; two live accounts (Fusion Markets 42642909, fpmarketssc 46518233) listed as `account_refused`, never
authenticated. They appear because the token's grant includes them; re-granting the token to the demo account only
is recommended. (2) `--account 49906084`: account `HEDGED`, balance `1000.00`, deposit asset 15, money digits 2;
EURUSD symbol 1, digits 5, lot `100000.00`, volume min `1000.00`, step `1000.00`, max `10000000.00`; 35 spots in 60
s, every one with bid equal to ask (zero-spread demo feed; the probe reads both fields separately, `conn.rs:153-167`);
reconcile empty. (3) With the maintainer's confirmation ("Sí, corre --trade en la demo (Recomendado)"): LIMIT buy of
the minimum volume at `0.96993` → `ORDER_ACCEPTED` (orderId 35999899; cTrader already assigns `positionId` 53572511
to the pending order on a hedged account), amend to `0.96992` → `ORDER_REPLACED`, cancel → `ORDER_CANCELLED`; no
error events. A read-only reconcile afterwards: no orders, no positions, balance unchanged. T2 done.
