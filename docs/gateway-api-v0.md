# Gateway API v0

Status: draft for the walking skeleton (T2 implements it, T3 consumes it). Owner: architect.

The Gateway is the only boundary clients reach. It authenticates the caller, authorizes the operation centrally,
and dispatches to a module by path prefix. Modules never see an unauthorized request. NautilusTrader (through the
engine, `docs/protocol-v0.md`) is the only authority for order state; the Gateway only tracks what it forwarded and
what the engine reported.

## Process and topology

- `tickbrew serve` runs the Gateway. Defaults: `--listen 127.0.0.1:7600`, engine socket in a private runtime
  directory. It spawns `tickbrew engine --socket <path> [engine args]` as a child process, captures the child's
  stdout/stderr into a log file, and connects to the socket. `--engine-arg <arg>` (repeatable) passes extra engine
  arguments (for example `--script`, `--fault exit-after-receive`). `--engine-socket <path> --no-spawn-engine`
  connects to an engine started elsewhere.
- `--static-dir <dir>` serves the built web client at `/`, so the browser talks to the same origin (no CORS).
- A `tickbrew serve` that spawns the engine holds an exclusive advisory lock (`flock`) on
  `<runtime-dir>/serve.lock` for its whole life. A second spawning `serve` on the same runtime directory exits
  immediately with a nonzero code before touching the socket or spawning an engine. The lock file is never removed;
  the socket is removed only while the lock is held. A `serve` started with `--no-spawn-engine` takes no lock.
- The client only knows `server_url` and a token.

## Authentication

- Every HTTP request: `Authorization: Bearer <token>`. Missing or unknown token: `401` `unauthenticated`.
- WebSocket (browsers cannot set headers): subprotocols `["tickbrew.v0", "bearer.<token>"]`; the server selects
  `tickbrew.v0`. A `?token=` query parameter is **not** accepted.
- Development identities (built in, or from `--dev-users <file>`): `alice` token `dev-alice`, `bob` token `dev-bob`.
  Account owners: `SIM-001` → `alice`, `SIM-002` → `bob`.

## Authorization

- Rights: `read` (allows `read` and `watch`) and `execute` (allows `exec`). Grants apply to a path and its children.
- The owner of an account holds both rights on `/accounts/<id>` and is the only one who can grant or revoke there.
  Grantees cannot re-grant. In v0 only `read` can be granted on accounts (`execute` grants are refused with `400`
  `grant_not_supported`).
- `/market/**` is readable by every authenticated user.
- Denial: `403` `forbidden`. Authorization runs before dispatch: a denied `exec` never reaches the engine.
- For an `exec` under `/accounts/<id>`, the `execute` right is checked before the body is parsed or validated: a
  caller without it gets `403` `forbidden` regardless of the body; only callers holding the right see `400`
  `invalid`.
- Account ids cannot be enumerated: authorization decides on the path without looking the account up, so a caller
  without rights gets the same `403` `forbidden` for an unknown id as for another user's id (the message differs
  only by the path it echoes). Nobody owns an unknown id, so it is `403` for every user. Existence is checked only
  after authorization passed.
- Revoking a grant closes that grantee's open watches on the path with a final message
  `{"type":"closed","reason":"grant_revoked"}` and WebSocket close code `4403`, within 1 s.

## Operations

`<path>` is a namespace path without the leading slash in the URL: `GET /v0/ns/accounts/SIM-001/orders`.

| Operation | HTTP | Right |
| --- | --- | --- |
| read | `GET /v0/ns/<path>` → `200` JSON snapshot | read |
| watch | `GET /v0/ns/<path>` with WebSocket upgrade → one JSON message per text frame | read |
| exec | `POST /v0/ns/<path>` with JSON body `{"op": ...}` | execute (owner-only ops say so) |

Also `GET /v0/whoami` → `{"user":"alice"}`.

Errors are `{"error":{"code":"...","message":"..."}}` with codes `unauthenticated` (401), `forbidden` (403),
`not_found` (404), `invalid` (400), `grant_not_supported` (400), `conflict` (409), `engine_unavailable` (503: not
forwarded, known not to have reached the engine).

## Namespace

### `/accounts`
- read → `{"accounts":[{"account":"SIM-001","owner":"alice","rights":["read","execute"]}]}` — only accounts the
  caller can read.

### `/accounts/<id>`
- read → `{"account":"SIM-001","owner":"alice","grants":[{"user":"bob","rights":["read"]}]}` (`grants` only for the
  owner).
- exec `{"op":"grant","user":"bob","rights":["read"]}` → `200` (owner only).
- exec `{"op":"revoke","user":"bob"}` → `200` (owner only).

### `/accounts/<id>/orders`
- read → `{"orders":[<order>...]}` in submission order.
- watch → first `{"type":"snapshot","orders":[...]}`, then `{"type":"order_update","order":<order>}` on every
  change.
- exec `{"op":"submit","command_id":"<uuid>","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1",
  "price":"99.75"}` → `202 {"order":<order>}`. A repeated `command_id` (case-insensitive) on the **same account**
  returns the existing order with `200` and is not forwarded again. A `command_id` already used on a **different
  account** is refused with `409` `conflict`, carries no data about the other order, and is not forwarded.

`<order>`:

```json
{"command_id":"…","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1",
 "price":"99.75","state":"accepted","client_order_id":"O-20261209-000001","venue_order_id":"SIM1-1",
 "fill":{"price":"99.75","quantity":"1","ts_event":1765000000250000000},
 "reason":null,"unknown_reason":null,"late":false,
 "history":[{"state":"forwarded","ts_gateway":1765000000000000000},
            {"state":"submitted","ts_event":1765000000100000000}]}
```

`state` values:

| State | Source | Meaning |
| --- | --- | --- |
| `forwarded` | Gateway | Written to the engine socket; no engine reply yet. |
| `received` | engine `command_received` | The engine handed it to NautilusTrader. Not an order state. |
| `submitted`, `accepted`, `filled`, `canceled`, `expired` | engine `order_event` | Authoritative NautilusTrader state. |
| `denied` | engine `order_event` | NautilusTrader risk denied it; `reason` has its text. |
| `rejected` | engine `order_event` | The venue rejected it; `reason` has its text. |
| `refused` | Gateway or engine `error` | Never reached NautilusTrader; `reason` has the code and message. |
| `unknown` | Gateway | Outcome cannot be established; `unknown_reason` is `engine_link_lost` or `deadline_expired`. |

- `deadline_expired`: no `submitted`, `denied`, `rejected` or `refused` within 3 s of `forwarded`.
- `engine_link_lost`: the engine connection closed while the order was not terminal (`filled`, `canceled`,
  `expired`, `denied`, `rejected`, `refused`). Accepted working orders become `unknown` too.
- Nothing is resent. If an authoritative event arrives after `unknown`, the order takes that state and `late`
  becomes `true`.

### `/market/SYN/quotes`
- read → last quote `{"symbol":"SYN","bid":"…","ask":"…","bid_size":"…","ask_size":"…","ts_event":…}` (or `404`
  before the first quote).
- watch → `{"type":"quote", ...}` per quote.

## CLI

`tickbrew read|watch|exec` are thin clients of this API (plain `http://` only; TLS is not supported in v0; an
`https://` URL is a usage error).

- `tickbrew read <path>`: `GET /v0/ns/<path>`; prints the JSON snapshot as one line.
- `tickbrew watch <path>`: WebSocket with subprotocols `tickbrew.v0, bearer.<token>`; prints one JSON line per
  message, flushed per line; prints the final `{"type":"closed",...}` message and exits.
- `tickbrew exec <path> [<json>|-]`: `POST /v0/ns/<path>`; the body is the argument, or stdin for `-` or no argument.
  A `{"op":"submit"}` without `command_id` gets a generated UUID v4. A submit is followed (by reading the order
  list) until the order leaves `forwarded`/`received`; the final `{"order":...}` is printed.
- `<path>` may start with or without `/`.
- Server: `--server <url>` or `TICKBREW_SERVER`, default `http://127.0.0.1:7600`.
- Token: `TICKBREW_TOKEN` or `--token-file <path>` (one trailing newline trimmed). A token is never accepted as an
  argument: `--token` is a usage error. Without a token the request is sent anonymously and the Gateway answers 401.
  An empty token (empty `TICKBREW_TOKEN`, or an empty `--token-file` after trimming one trailing newline) means no
  token. A token with characters outside RFC 7230 `tchar` is a usage error (exit 2).
- `exec --timeout <secs>`: client deadline, default 10 (the Gateway's own order deadline is 3 s).

Exit codes: `0` success; `1` transport failure of `read`/`watch` (connection lost mid-stream, unexpected reply);
`2` usage error; `3` refused (HTTP 400/401/403/404/409; the contract error JSON is printed on stderr as one line and
nothing goes to stdout; also `watch` ending with `closed` reason `grant_revoked`, whose line is still printed on
stdout); `4` `engine_unavailable` (503, known not forwarded) or the Gateway could not be reached (connection
failure before the request was written); `5` unknown outcome of `exec` (the request was sent and the reply was
lost, the client deadline expired, or the order is `unknown`); `6` the order was denied (engine risk) or rejected
(venue): an authoritative outcome, printed with its reason.

`2` also covers an invalid `--server` URL (empty host, or a port that is not a u16), an invalid path, or an invalid
token, all detected before any connection is opened. A `watch` handshake failure after the TCP connection exists,
including a missing `tickbrew.v0` subprotocol in the 101 reply, is exit `1`. A 503 is `engine_unavailable` (4) only
with that contract error body; any other 503 is an unexpected reply (`1` for `read` and `watch`, `5` for `exec`).

On exit `5` the CLI prints `{"state":"unknown","command_id":"<id>","path":"<path>"}` on stdout (`command_id`
omitted when the body has none). It never resends: query the order, or retry by hand with the same `command_id`
(a repeated `command_id` never creates a second order). Writing to a closed stdout pipe (for example
`tickbrew watch ... | head -1`) ends quietly with exit 0.

## Non-goals in v0

TLS, real identities, persistence, Gateway restart recovery, CORS, `execute` grants on accounts.
