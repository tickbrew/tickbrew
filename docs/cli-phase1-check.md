# CLI check at the close of phase 1

The maintainer rarely uses the `tickbrew` CLI, so the orchestrator ran it as a user and records here what each command
does, how it does it and whether it works (maintainer instruction, `odd/tasks/phase1-emulator.md` L23). Contract:
`docs/gateway-api-v1.md` § CLI.

- **When and what:** 2026-12-19, branch `feat/phase1-emulator` at `477084e`, Rust 1.100.1.
- **Setup:** `tickbrew serve --listen 127.0.0.1:7650` with the built-in development setup. In that setup `alice`
  (token `dev-alice`) owns `SIM-001` and `bob` (token `dev-bob`) owns `SIM-002`; both trade `SYN` (tick 0.25,
  size 1). Only the local simulator was used.
- **Demo account:** the same `read` and `exec` commands also drive the cTrader demo. T9 run 2 used them through
  `/var/tmp/tickbrew-phase1/t9/run.py` (L27): local orders, held orders, crossed stops, fault switches, an engine
  restart and closing positions.

## How the CLI works

- **The commands:** `read`, `watch` and `exec` are thin clients of the Gateway over plain HTTP.
  - `read` is a `GET /v1/ns/<path>`.
  - `watch` is the same `GET` upgraded to a WebSocket and prints one JSON line per message.
  - `exec` is a `POST` with a JSON body.
- **Token:** it comes from `$TICKBREW_TOKEN` or `--token-file`, never from an argument.
- **Paths:** a path is canonical (`adapter:/sim/TickBrew/sim/SIM-001`) or in HTTP form (`adapter/...`, `/users/me`).
- **Command ids:** `exec` adds a UUID v4 `command_id` when the body has none.
- **Following an operation:** after the `202`, `exec` keeps reading until the operation settles.
  - Submit and close: it reads the order until it leaves `forwarded` or `received`, then prints the final order.
  - Cancel and modify: it follows the command until it leaves `forwarded`, `received` or `pending`.
- **Exit codes:**

  | Code | Meaning |
  | --- | --- |
  | 0 | Success |
  | 1 | Transport failure |
  | 2 | Usage error |
  | 3 | Refused by the Gateway; the error JSON is printed on stderr |
  | 4 | Engine unavailable or Gateway unreachable |
  | 5 | Unknown outcome |
  | 6 | Denied, rejected or refused outcome |

## Results

The 34 checks below all behaved as the contract says. `<A>` stands for `adapter:/sim/TickBrew/sim/SIM-001`.

### Reading the namespace

| Check | Command | Exit | Observed |
| --- | --- | --- | --- |
| Identity | `read users:/me` | 0 | `{"user":"alice"}` |
| HTTP path form | `read /users/me` | 0 | Same answer as the canonical form |
| Adapter tree | `read adapter:/` | 0 | One level per call, each listing its children: `adapter:/sim` → `.../TickBrew` → `.../sim` → `<A>` |
| Account | `read <A>` | 0 | `SIM-001`, owner `alice`, `netting`, `USD`, no grants |
| Balance | `read <A>/balance` | 0 | `1000000.00 USD` as NautilusTrader reported it, with `ts_event` in nanoseconds |
| Instruments | `read <A>/instruments`, `.../cfd/SYN` | 0 | `SYN` with its precision, tick and size increment |
| Last quote | `read <A>/instruments/cfd/SYN/quotes` | 0 | `bid 99.50`, `ask 99.75`, decimal strings |
| Search | `read "search:?q=syn&kind=instrument&limit=5"` | 0 | `SYN` with its adapter, broker, environment and path |

### Watching

| Check | Command | Exit | Observed |
| --- | --- | --- | --- |
| Quotes | `watch <A>/instruments/cfd/SYN/quotes` for 3 s | 124 | 13 lines, one quote per line. It starts with the last quote and does not end by itself; 124 is the exit status of `timeout` |
| One order | `watch <A>/orders/<id>` for 2 s | 124 | First line `{"type":"snapshot","order":...}`. The Gateway serves it, but the CLI help said "read only"; fixed in `d6db324` |

### Orders and positions

| Check | Command | Exit | Observed |
| --- | --- | --- | --- |
| Market order | `exec <A>/orders '{"op":"submit",...,"order_type":"market","quantity":"2"}'` | 0 | Printed once filled: `filled 2 @ 101`, custody `venue` |
| Positions | `read <A>/positions` | 0 | `SYN.SIM1-TICKBREW-001 long 2 open` |
| Limit order | `exec <A>/orders '{"op":"submit",...,"order_type":"limit","price":"89.50"}'` | 0 | `accepted`, resting at the venue |
| Modify | `exec <A>/orders/<id> '{"op":"modify","price":"88.50"}'` | 0 | Command `applied` with requested price `88.50` |
| Cancel | `exec <A>/orders/<id> '{"op":"cancel"}'` | 0 | Command `applied` |
| Local stop | `exec <A>/orders '{"op":"submit",...,"order_type":"stop","custody":"local"}'` | 0 | `emulated`, custody `local`: the engine's `OrderEmulator` holds it and the venue does not see it |
| Cancel local stop | `exec <A>/orders/<id> '{"op":"cancel"}'` | 0 | Command `applied` by the emulator |
| Close position | `exec <A>/positions/SYN.SIM1-TICKBREW-001 '{"op":"close"}'` | 0 | The CLI generated the `command_id` and followed the closing order: market sell 2, `filled @ 99.75`, `closes_position` set |
| After the close | `read <A>/positions` | 0 | `flat 0 closed`, with `ts_closed` and `avg_px_close` |
| Order list | `read <A>/orders` | 0 | Every order of the session with its states, fills and commands |

### Failure paths

| Check | Command | Exit | Observed |
| --- | --- | --- | --- |
| No token | `read users:/me` without a token | 3 | `{"error":{"code":"unauthenticated","message":"missing bearer token"}}` |
| Another user's account | `bob` runs `read <A>` | 3 | `forbidden`: "bob may not access /adapter/sim/TickBrew/sim/SIM-001" |
| Trading without rights | `bob` runs `exec <A>/orders` with a submit | 3 | `forbidden`; nothing reaches the engine |
| Unknown path | `read <A>/nothing` | 3 | `not_found`: "unknown adapter path" |
| Unknown order | `read <A>/orders/<random uuid>` | 3 | `not_found`: "unknown order ..." |
| Unknown position | `exec <A>/positions/NOPE '{"op":"close"}'` | 3 | `not_found`: "unknown position NOPE" |
| Invalid quantity | submit with `"quantity":"0"` | 3 | `invalid`: "quantity 0 is not a positive multiple of size_increment 1" |
| Price off the tick | limit at `89.55` (first, mistaken run) | 3 | `invalid`: "price 89.55 is not a positive multiple of tick_size 0.25" |
| Invalid JSON | `exec <A>/orders '{not json'` | 2 | Refused by the CLI before sending: "the body is not valid JSON" |
| Unknown command | `tickbrew frobnicate` | 2 | `unknown command "frobnicate"` |
| Gateway down | `read users:/me --server http://127.0.0.1:7659` | 4 | "cannot connect to 127.0.0.1:7659: Connection refused"; nothing was sent |

## Gaps found

1. **CLI help for one order.** The help said "one order (read only)" although the Gateway also serves `watch` there.
   Fixed in `d6db324` (T10c).
2. **Not covered here.** Exit codes 5 (unknown outcome) and 6 (denied or refused) need an engine that loses an answer
   or refuses an order; `crates/tickbrew/tests/cli.rs` covers them against a scripted server.

The run is reproducible with `/var/tmp/tickbrew-phase1/cli-test/run.sh REPO OUT` (scratch, outside the repository).
