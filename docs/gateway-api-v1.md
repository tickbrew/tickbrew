# Gateway API v1

Status: contract for feature `gateway-v1` (replaces v0); its namespace is v2 since feature `ctrader-adapter`
(`docs/namespace-v2.md`). Owner: architect.

The Gateway is the only boundary clients reach. It authenticates the caller, authorizes the operation centrally,
and dispatches to a module by path prefix. Modules never see an unauthorized request. NautilusTrader (through the
engine, `docs/protocol-v1.md`) is the only authority for order and position state; the Gateway only tracks what it forwarded and
what the engine reported.

## Process and topology

- `tickbrew serve` runs the Gateway. Defaults: `--listen 127.0.0.1:7600`, engine socket in a private runtime
  directory. It starts `tickbrew engine --socket <path> [engine args]` as a child process in a session of its own,
  with `--exit-on-stdin-eof --outlive-parent`, captures its stdout/stderr into a log file, and connects to the
  socket. `--engine-arg <arg>` (repeatable) passes extra engine arguments (for example `--script`,
  `--fault exit-after-receive`). `--engine-socket <path> --no-spawn-engine` connects to an engine started
  elsewhere.
- The engine outlives a `serve` that dies or freezes (once its socket is open), and the next `serve` takes it back:
  `docs/engine-outlives-gateway.md` § The Gateway. With its locks held and its health line `starting` (`doing`
  `"looking for an engine"`), and before it writes `engine-config.json` or rotates the engine log, a spawning
  `serve` looks at the engine socket and the lock of the settings file:

  | What it finds | What it does |
  | --- | --- |
  | nobody listens, settings file free | starts an engine |
  | nobody listens, settings file taken; connection closed before `hello`; `error` `busy` | waits up to 15 s, then exits `1` |
  | an engine of the same version and `config_digest`, with `outlives` | takes it back: same `run_id`, nothing sent again |
  | another version or digest, or without `outlives` | exits `2`, names what differs (never a value) and `tickbrew engine-stop` |
  | no `hello` within 5 s | exits `1`; the engine is neither ended nor replaced |
  | a process of another user, or anything that is not a `hello` | exits `2` |

  Users, owners and administrators are the Gateway's own: a change of them takes the engine back. `serve` logs the
  `run_id` it connects to and whether the engine was started or taken back. An engine that is not a child is
  signaled through a handle of its process (`pidfd`); where there is none, it is sent SIGTERM only after the socket
  is asked again who listens, and never SIGKILL.
- SIGTERM or SIGINT stops `serve` and its engine, whether started or taken back: the engine is sent SIGTERM,
  waited for up to 15 s and then killed, which is logged. `serve` exits `0`, or `1` naming a process that is left.
  When `serve` fails by itself before it is ready (a port in use, for instance) it stops in order the engine it had
  started and leaves alive one it took back; after that it leaves the engine alive.
- `--state-dir <dir>`: state that survives a reboot. A spawned engine gets
  `--settings-file <state-dir>/account-settings.json` (`docs/virtualization-settings.md` § Storage). Default:
  `$XDG_STATE_HOME/tickbrew` when `XDG_STATE_HOME` is set to an absolute path (an empty or relative value is
  ignored, per the XDG specification), else `$HOME/.local/state/tickbrew`; with neither, a spawning `serve` exits
  nonzero naming `--state-dir`. A relative `HOME` is refused with an error naming `HOME` and `--state-dir`.
  It is created or checked like the runtime directory (mode `0700`, owned by the caller,
  not a symlink). `--state-dir` with `--no-spawn-engine` is a usage error (that engine has its own command line).
  Two spawning `serve` processes need distinct state directories as well as distinct runtime directories: the second
  one waits for whoever holds the settings file's lock and exits `1` naming the file. Tests and isolated sessions
  pass their own `--state-dir`.
- `--static-dir <dir>` serves the built web client at `/`, so the browser talks to the same origin (no CORS).
- `--health-socket <path>` (default `<runtime-dir>/health.sock`, mode `0600`) answers one JSON health line
  (`starting`, `ready` or `stopping`) per connection from the Gateway's own runtime and closes; `tickbrew health`
  queries it. `serve` holds an exclusive advisory lock (`flock`) on `<path>.lock` for its whole life, including
  with `--no-spawn-engine` (which takes no other lock), and removes the socket on exit only if it is still its own.
  A `--no-spawn-engine` `serve` running beside another `serve` in the same runtime directory therefore needs its
  own `--health-socket`. The line carries `"engine_outlives": true` while the server is `ready` with an engine that
  is `running` and would go on without it; never while `stopping`, nor with `--no-spawn-engine`. Absent means `false`;
  a line where it is not a boolean is not a health line.
- A `tickbrew serve` that spawns the engine also holds an exclusive advisory lock (`flock`) on
  `<runtime-dir>/serve.lock` (and `<engine-socket>.lock`) for its whole life. A second spawning `serve` on the
  same runtime directory exits immediately with status `1` before touching the socket or spawning an engine. The
  lock files are never removed; the socket is removed only while the lock is held.
- Exit statuses of `serve`: `0` when asked to stop (SIGTERM/SIGINT), `2` when a person must change something
  (arguments, `--config`, runtime/state directories, invalid `--health-socket`, or an engine that exited with `2`
  during startup, or an engine that is there and is not the one configured), and `1` for anything else (locks
  taken, port in use, an engine that cannot be taken back or ended, engine failure). See
  `docs/gateway-recovery.md` § The contract of a server that can be watched for the full health and exit contract.
- `tickbrew engine-config --config <file> --output <path>` writes the part of the engine of a configuration, for an
  engine that no server starts (`docs/engine-outlives-gateway.md` § Without the guard): the bytes that `serve` writes
  to `engine-config.json`, never users, tokens, administrators or owners. Both options are required. The file has
  mode `0600` and is replaced as a whole; an output that is a symbolic link is replaced, not followed, and one that
  is a directory is refused. An output that opens the same file as `--config` (through a relative path, a symbolic
  link in either path, or a hard link) is refused with `2`, leaving the file untouched. Exit statuses: `0` written
  (one line on stdout says where); `1` a passing failure (no space left, an I/O error); `2` wrong arguments or
  configuration, or a directory that is missing or not writable. With `1` and `2` the reason goes to stderr, without
  any value of the configuration, and nothing is left behind.
- `tickbrew engine-stop [--runtime-dir <dir>] [--state-dir <dir>] [--engine-socket <path>]`, with the defaults of
  `serve`, stops in order an engine that was left without a server (`docs/engine-outlives-gateway.md` § The
  Gateway). It takes the locks of `serve` and holds them until it ends, so no server starts or takes the engine
  back meanwhile. It creates no state directory, sends SIGTERM only and never kills. It signals only what said
  `hello`: a frozen engine is named and left to a person. Exit statuses: `0` the engine ended, or there was none
  (one line on stdout); `1` a server runs there or is frozen (stop that one: SIGTERM stops both), another program is
  using the engine, what listens did not answer in 5 s or cannot be signaled, or it did not end within 15 s of
  SIGTERM; `2` wrong arguments (an empty path is one), or a directory that `serve` refuses. With `1` and `2` the
  reason goes to stderr.
- `tickbrew guard [-- <serve arguments>]` keeps one `serve` running by those statuses and that health socket; nothing
  depends on it. A server that does not answer is told at 30 s. At 60 s it is killed with SIGKILL and started again,
  only if its last health line said `engine_outlives` and the process is proven to be the one of that line; any other
  is told and not killed. Asked to stop, the guard exits `0`, or `1` when its server did not end with `0`, was left
  running, or left an engine alive. As process 1 it collects the ended processes it did not start. See
  `docs/gateway-recovery.md` § The guard.
- The client only knows `server_url` and a token.

## Configuration

`tickbrew serve --config <file>` (JSON) replaces v0's `--dev-users`:

```json
{"users":[{"name":"alice","token":"dev-alice",
           "settings":{"stop_in_market":"market","accounts":{"SIM-002":{"stop_in_market":"reject"}}}}],
 "accounts":[{"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}],
 "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                 "start_price":"100.00","top_size":"10"}]}
```

- `users`, account `id` and `owner` are validated as in v0 (non-empty, unique names, ids and tokens; known owners).
  Account and instrument fields follow `docs/protocol-v1.md` § Engine configuration (instruments may add
  `description`, `asset_class` and `category`). A configured account is simulated: its canonical name is
  `adapter:/sim/TickBrew/sim/<id>`, and its owner holds it from startup.
- `settings` is optional per user. `stop_in_market` (`"reject"` or `"market"`) is the user's global choice for a stop
  or stop-limit submitted or modified with its trigger in the market; `settings.accounts.<id>.stop_in_market`
  overrides it for one account, which must be a configured account (simulated or `ctrader`; the setting has no
  effect on a cTrader account while its trading is off). Unknown keys and values are a configuration
  error. See § Stop moved or placed into the market.
- An optional `ctrader` list adds a cTrader demo account; its entries and credentials rules are those of
  `docs/protocol-v1.md` § cTrader account. Its owner is given by an `accounts` entry with the same `id` that holds
  only `id` and `owner` (`{"id":"CT-1","owner":"alice"}`); a `ctrader` entry without one is a configuration error.
  The Gateway never reads the credentials file. The account's name comes from the venue when the engine announces
  it. Since phase 1 its orders follow the minimal cTrader order path of `docs/protocol-v1.md` § cTrader account
  (demo only).
- An optional top-level `cache_database` object configures NautilusTrader's cache for the engine, for example
  `{"type":"redis","host":"127.0.0.1","port":6390}` for a local Valkey or Redis server. It follows
  `docs/protocol-v1.md` § Cache database: only type `redis`, a loopback host and a nonzero port are supported.
  The defaults are host `127.0.0.1` and port `6379`. Omitting the object keeps the cache in memory only.
  Invalid values and unknown fields are configuration errors at startup.
- Optional top-level `administrators` (list of user names, for example `["alice"]`) names who may perform
  installation administration (`exec {"op":"start"}` on `engine:/`). Every entry must be a non-empty, unique name
  from `users` (an unknown, empty or duplicate entry is a configuration error). When absent or empty, nobody holds
  the permission (`403` `forbidden`). `administrators` is never written to `<runtime-dir>/engine-config.json` and
  grants no right over accounts.
- Optional top-level `clx_deadline_ms` (positive integer, default 10000) sets the engine's wait per panic-close
  phase. The Gateway uses the same value to compute its reply deadline (§ Panic close).
- A spawning `serve` writes the engine's part (accounts without `owner`, instruments, optional `ctrader`,
  `cache_database` and `clx_deadline_ms`; never users, tokens or `administrators`) to
  `<runtime-dir>/engine-config.json` with mode `0600` and passes `--config` to the engine. After a good
  startup, one supervisor task looks after the engine for the life of `serve`: if it exits, `serve` starts it
  again with the same configuration, settings file and arguments, keeping the previous
  process's log as `<engine log>.1` (mode `0600`; replaced only by a non-empty log, so the exit cause survives
  a failed restart). The first exit restarts after 1 s, the second after 5 s,
  the third after 30 s and every later one after 60 s, with no limit (exits older than 10 minutes do not count);
  exit status 2 (a configuration error) stops automatic restarts at once. While another process listens on the
  engine socket, while the lock of the settings file is held (an engine that is still closing, or another one), or when
  the child cannot be created, nothing is started: the state is `stopped` with its `cause`
  and `next_start_at`, and it is tried again every 60 s. An exit during initial startup ends `serve`, and a frozen or slow engine is never killed
  by the supervisor; if a restarted engine has not opened its socket after 30 s, its state stays `starting`
  with `cause` `"the engine has not opened its socket after 30 s"` and one line is printed to stderr. With a
  supervised engine, the Gateway's link accepts only a socket whose peer process id matches the engine `serve`
  looks after (an unknown or foreign peer is logged once and receives no bytes); `--no-spawn-engine` accepts any
  engine on the socket. The exit status of an engine that was taken back cannot be known: it is told as `unknown`
  and restarted as after any exit other than `2`.
- The Gateway compares the engine's `hello` with its configuration (account ids, `oms`, `currency`; instrument symbols,
  `tick_size`, `size_increment`, `quote_currency`); only these fields are compared, sets without regard to order and
  decimals by value (`0.250` equals `0.25`). On a mismatch it logs both, closes the link and keeps the engine
  unavailable (`503` `engine_unavailable` on `exec`) until an engine with a matching `hello` connects
  (it retries the socket every 500 ms). When a link is lost, the Gateway keeps retrying the socket every 500 ms;
  ordinary commands stay `503` `engine_unavailable` during replay and while `asking` (after `replay_done`, the
  Gateway sends one read-only `query_command` per still-`unknown` submit, close or keep and waits up to 3 s for
  every `command_status`; panic close is accepted from the start of `asking`), and nothing is resent automatically.

## Authentication

- Every HTTP request: `Authorization: Bearer <token>`. Missing or unknown token: `401` `unauthenticated`.
- WebSocket (browsers cannot set headers): subprotocols `["tickbrew.v1", "bearer.<token>"]`; the server selects
  `tickbrew.v1`. A `?token=` query parameter is **not** accepted.
- Identities, accounts and instruments come from `tickbrew serve --config <file>` (see Configuration). Without it,
  the development configuration applies: `alice` token `dev-alice`, `bob` token `dev-bob`; `SIM-001` → `alice`,
  `SIM-002` → `bob`; instrument `SYN`.

## Authorization

- Rights: `read` (allows `read` and `watch`) and `execute` (allows `exec`). Grants apply to a path and its children.
- The owner of an account holds both rights on the account's canonical name
  (`adapter:/<adapter>/<broker>/<environment>/<account>`) and everything below it, and is the only one who can grant
  or revoke there. Grantees cannot re-grant. Only `read` can be granted on accounts (`execute` grants are refused
  with `400` `grant_not_supported`).
- An account gets its owner when the engine announces it (`hello` or `account_update`); the owner comes from the
  Gateway configuration, keyed by the account's wire id. An announced account without a configured owner is not
  published.
- There is no public market data: an instrument and its quotes are readable by whoever can read its account.
- The listing levels above an account (`adapter:/`, `adapter:/<adapter>`, `adapter:/<adapter>/<broker>`,
  `adapter:/<adapter>/<broker>/<environment>`), `search:` and `users:/me` are readable by every authenticated user;
  listings and search show only what the caller can read.
- Denial: `403` `forbidden`. Authorization runs before dispatch: a denied `exec` never reaches the engine.
- For an `exec` at an account or below, the `execute` right is checked before the body is parsed or validated: a
  caller without it gets `403` `forbidden` regardless of the body; only callers holding the right see `400`
  `invalid`.
- Account names cannot be enumerated: authorization decides on the path without looking the account up, so a caller
  without rights gets the same `403` `forbidden` for an unknown account as for another user's account (the message
  differs only by the path it echoes). Nobody owns an unknown name, so it is `403` for every user, and a grant gives
  no right on a name that has no owner. Existence is checked only after authorization passed.
- Revoking a grant closes that grantee's open watches on the path with a final message
  `{"type":"closed","reason":"grant_revoked"}` and WebSocket close code `4403`, within 1 s.
- When an `account_update` changes an account's name, the owner and every grant move to the new name, and every
  open watch under the old name is closed with `{"type":"closed","reason":"renamed","path":"<new account name>"}`
  and WebSocket close code `4410`. Records filed under the old name are not carried over.

## Operations

`<path>` is the HTTP form of a canonical name (`docs/namespace-v2.md` § Syntax): `<scheme>:/<segments>` becomes
`/v1/ns/<scheme>/<segments>`, for example `GET /v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders`. Segments are
percent-encoded (RFC 3986); the Gateway decodes each one and re-encodes it canonically, so `Fusion%20Markets` and
`Fusion Markets` name the same object while `BTC%2FUSD` stays one segment. An empty segment or a malformed escape is
`400` `invalid`; a `.` or `..` segment is `404` `not_found`. Only `adapter:/` tolerates a trailing slash. Query
parameters follow the path.

| Operation | HTTP | Right |
| --- | --- | --- |
| read | `GET /v1/ns/<path>` → `200` JSON snapshot | read |
| watch | `GET /v1/ns/<path>` with WebSocket upgrade → one JSON message per text frame | read |
| exec | `POST /v1/ns/<path>` with JSON body `{"op": ...}` | execute (owner-only ops say so) |

Also `GET /v1/whoami` → `{"user":"alice"}` (the same as reading `users:/me`).

Errors are `{"error":{"code":"...","message":"..."}}` with codes `unauthenticated` (401), `forbidden` (403),
`not_found` (404), `not_received` (404: the engine does not know of the queried order command on that account; carries
optional integer nanoseconds `started_at` only for this code when the engine reported when it started — conclusive only
for a command sent after that moment), `invalid` (400), `grant_not_supported` (400), `conflict` (409), `expired` (409: the engine did
not start an account's settings change in time; § Expiry), `settings_not_saved` (500:
the engine could not save an account's settings; nothing changed), `engine_unavailable` (503: not forwarded, known not to
have reached the engine, or an on-demand order read could not get an answer from the engine).

## Namespace

The names, levels and search are specified in `docs/namespace-v2.md`; this section gives the bodies. Modules:
`adapter` (`adapter:`), `search` (`search:`), `users` (`users:`). The v1 paths `/accounts/...` and `/market/...` are
gone (`404`), without aliases. Every record carries `path`, the canonical name of its object or of its account.

### Listing levels
- read `adapter:/`, `adapter:/sim`, `adapter:/sim/TickBrew`, `adapter:/sim/TickBrew/sim` →
  `{"path":"adapter:/sim","children":[{"name":"TickBrew","path":"adapter:/sim/TickBrew"}]}`, children sorted by name
  and limited to those leading to an account the caller can read. An unknown level lists `[]`.
- exec `{"op":"panic_close","command_id":"<uuid>"}` at `adapter:/` closes all accounts the caller may trade
  (§ Panic close). Every other listing-level exec is `404`.

### Account `adapter:/<adapter>/<broker>/<environment>/<account>`
- read → `{"path":"adapter:/sim/TickBrew/sim/SIM-001","adapter":"sim","broker":"TickBrew","environment":"sim",
  "account":"SIM-001","owner":"alice","oms":"netting","currency":"USD","grants":[{"user":"bob","rights":["read"]}]}`
  (`account` is the number the broker shows; `grants` only for the owner). When the account has a link, `"link"`
  too (§ `<account>/link`).
- exec `{"op":"grant","user":"bob","rights":["read"]}` → `200 {"path":...,"grants":[...]}` (owner only).
- exec `{"op":"revoke","user":"bob"}` → `200 {"path":...,"grants":[...]}` (owner only).
- exec `{"op":"panic_close","command_id":"<uuid>"}` → `200` with the actions and their outcomes (§ Panic close).
  Requires `execute` on the account.

### `<account>/balance`
- read → `{"path":<account name>,"currency":"USD","balance":"1000000.00","ts_event":…}` from NautilusTrader's
  account state; `404` `not_found` until the engine reported one.
- watch → the last balance first (when known), then `{"type":"balance", ...}` on every change.

### `<account>/link`
The engine's link to the broker, so that a reader knows how old the account's picture can be. The engine reports it
only for an account with a venue link; a simulated account has none until the Gateway loses its engine (below).
- read → `{"path":<account name>,"state":"current","connected":true,"ts_event":…}`; `404` `not_found` until the
  account has one. `state`: `current` (the engine knows what the venue knows), `catching_up` (something may be
  missing), `incomplete` (a difference is known and retrying cannot fix it) or `unknown` (below). `connected`: whether
  the venue link is up. The two are reported as the engine says them. `ts_event`: when the engine saw the change.
- watch → the last value first (when known), then `{"type":"link", ...}` with the same fields on every change.
- With the engine link lost the Gateway knows nothing: every account reports `state` `unknown` and `connected`
  `false`. Only the Gateway reports `unknown`, and only for the loss of its engine.
  - A venue link keeps its last `ts_event`.
  - An account without a venue link gets one, with the time of the loss as `ts_event`.
  - It lasts until the Gateway reconnects, finishes the replay (`replay_done`), and finishes `asking` (every
    `command_status` received, or 3 s elapsed; immediate when nothing needs asking). While `asking`, ordinary
    commands still return `503` `engine_unavailable` and `<account>/link` stays `unknown`, while `panic_close` is
    accepted. Once live, open watches take back the loss: accounts with a venue link publish what the engine
    reported, and an account without a venue link (a simulated account) publishes
    `{"type":"link","path":<account name>,"state":null,"connected":null,"ts_event":null}` (a read answers `404`
    again and a new watch starts with no message).
- Right: `read` on the account, like `<account>/balance`.
- When the account has a link, the read bodies of the account, `<account>/orders`, `<account>/positions` and
  `<account>/raw_positions` carry `"link":{"state","connected","ts_event"}`; they omit it otherwise. Their watch
  messages do not.
- It is information only: no operation is refused or allowed because of it.

### `<account>/instruments`
- read → `{"instruments":[<entry>...]}` in the order the engine announced them.
- `<account>/instruments/<kind>/<symbol>`: read → `<entry>`.
- `<entry>`: `{"path":"adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN","symbol":"SYN","kind":"cfd",
  "description":"…","quote_currency":"USD","price_precision":2,"tick_size":"0.25","size_increment":"1",
  "lot_size":"…","attributes":{"asset_class":"…","category":"…"}}`. `description`, `lot_size` and `attributes` appear
  only when the adapter reports them.

### `<account>/instruments/<kind>/<symbol>/quotes`
- read → last quote `{"path":<instrument name>,"bid":"…","ask":"…","bid_size":"…","ask_size":"…","ts_event":…,"ts_init":…}`
  (`404` `not_found` before the first quote). `ts_event` is the venue's time and `ts_init` when TickBrew received
  the tick, both integer nanoseconds. `bid_size` and `ask_size` appear only when the source provides sizes (the
  simulated series does; cTrader spots carry none); a client shows "—" for an absent size. A quote from an engine
  older than this field has no `ts_init`.
- watch (raw, the default) → `{"type":"quote", ...}` for every tick, in order, starting with the last quote. Zero
  spread is valid. A raw watcher that falls behind the stream is closed with WebSocket code `1013` and reason
  `lagged`; it never receives a silently thinned stream, and it may watch again.
- watch `?conflate_ms=N`, `N` an integer from 10 to 10000 given once (anything else: `400` `invalid`; on any path
  other than `quotes`: `400` `invalid`) → at most one message per interval: the last tick of the interval with
  `"conflated":k`, the number of ticks it stands for (an interval without ticks sends nothing; the initial last
  quote carries `"conflated":1`). A conflated watcher is never closed for lagging: ticks it could not keep up with
  are counted in `conflated`. The parameter is checked after authorization, so a caller without `read` gets `403`.
  `read` with `conflate_ms` is `400` `invalid` ("conflate_ms applies to watch only").

### `<account>/orders`
- read → `{"orders":[<order>...]}` in submission order, plus `"link"` when the account has one
  (§ `<account>/link`).
- watch → first `{"type":"snapshot","orders":[...]}`, then `{"type":"order_update","order":<order>}` on every
  change of an order or of one of its commands.
- exec `{"op":"submit","command_id":"<uuid>","instrument":"cfd/SYN","side":"buy","order_type":"stop_limit",
  "quantity":"10","price":"101.00","trigger_price":"100.75","stop_in_market":"market"}` → `202 {"order":<order>}`.
  `instrument` is `<kind>/<symbol>` relative to the account, the symbol one percent-encoded segment
  (`"cfd/BTC%2FUSD"`); a v1 `symbol` field is `400` `invalid`, and so is an instrument the account does not trade.
  `stop_in_market` is optional (§ Stop moved or placed into the market). Field rules per `order_type` are those of
  `docs/protocol-v1.md` § Value rules, checked against the announced instrument (`400` `invalid`).
  An optional `custody` is `"venue"` (the default) or `"local"` (§ Local custody); another value is `400` `invalid`.

### Local custody

`"custody":"local"` asks the engine to hold the order in NautilusTrader's `OrderEmulator` and send it to the venue
only when the bid/ask reaches its price or trigger (`docs/client-core-contract.md` § Order custody).

- Only `limit`, `stop` and `stop_limit` orders: a local `market` order is `400` `invalid` ("a market order cannot be
  held locally").
- A local submit with `stop_in_market` is `400` `invalid` ("stop_in_market does not apply to local custody"): the
  emulator decides when a crossed trigger releases (phase 1 verifies it). The order record's `stop_in_market` is
  `null`, including after release, and a modify's `stop_in_market` is ignored while the engine holds the order.
- Cancel and modify use the same paths and rules as for any order; the engine routes them to the emulator while it
  holds the order.
- When the emulator releases the order, NautilusTrader sends it as a market order (from `stop`, and from `limit`:
  0.69 releases a touched local limit at market, `nautilus-execution-0.69.0/src/order_emulator/emulator.rs`
  `release_order`) or a limit order (from `stop_limit`) under the same `client_order_id`; the record keeps the
  submitted `order_type`. A local limit therefore behaves as market-if-touched and can fill beyond its price.

### `<account>/orders/<order command_id>`
- read → `{"order":<order>}` when this server already has the order. Otherwise, if `<order command_id>` is a valid
  order command id (a UUID or `<uuid>.m`), the Gateway sends one read-only `query_command` over the live engine link
  and waits at most 3 s (concurrent readers of the same id on the same account share one question; unanswered read
  queries are bounded in flight):
  - Engine answers with the order's snapshots → `200 {"order":<order>}`; from then on the order is listed, watchable,
    cancelable and modifiable like any order that came by replay.
  - Engine answers with no order (`refused` or `in_progress`) →
    `200 {"command":{"command_id":"…","state":"refused","code":"…","message":"…"}}` or
    `200 {"command":{"command_id":"…","state":"in_progress"}}`; nothing is invented or listed.
  - Engine answers `not_received` (including for a command belonging to another account, which is answered exactly as
    one that was not received) → `404 {"error":{"code":"not_received","message":"…","started_at":<u64>}}`
    (`started_at` is omitted when the engine did not report it; conclusive only for a command sent after that moment).
  - Non-command id or non-order command of this account known by this server (without asking), non-order command of
    this account reported by the engine (`invalid_state`), or an answer naming another account → `404` `not_found`.
  - Engine link down, query bound reached, or no answer in 3 s → `503` `engine_unavailable` (the command stays
    `unknown` for the caller, never "not found").
- watch → first `{"type":"snapshot","order":<order>}`, then `{"type":"order_update","order":<order>}` on every
  change of the order; `404` `not_found` when this server does not have the order (never queries the engine).
- exec `{"op":"cancel","command_id":"<uuid>"}` → `202 {"order":<order>,"command":<command>}`.
- exec `{"op":"modify","command_id":"<uuid>","quantity":"5","price":"99.50"}` → `202 {"order":<order>,"command":<command>}`.
  An optional `stop_in_market` applies to this modify only.
  At least one of `quantity`, `price`, `trigger_price`, each valid for the order's type and instrument (`400`
  `invalid`). A market order cannot be modified (`400` `invalid`).
- Refused with `409` `conflict` and not forwarded: cancel or modify of an order in a terminal state (`filled`,
  `canceled`, `expired`, `denied`, `rejected`, `refused`) or an order that left `<account>/orders`
  (`engine_restarted`); modify of an `unknown` order; a cancel while another cancel
  of the same order is `forwarded` or `received`, and likewise for modify. A cancel of an `unknown` order that is
  still listed is forwarded: cancelling never adds exposure.

### Stop moved or placed into the market

The choice that applies to a submit or modify is, in order: the request's optional `stop_in_market` field, the
acting user's `settings.accounts.<id>.stop_in_market`, the user's `settings.stop_in_market`, then `"reject"`. The
acting user is the authenticated caller, also when acting on another owner's account through a grant. The Gateway
sends the resolved value to the engine, which converts the order as `docs/protocol-v1.md` § Stop moved or placed
into the market describes. The Gateway never checks a trigger against quotes.

- On `conversion` `started` (`direct`, `together`) or `market_submitted` (`cancel_first`) the Gateway creates the
  market order at `<account>/orders/<market_command_id>` in state `received`, with `converted_from` set to the
  stopped order's `command_id`, and sets that order's `converted_to`. The market order gets the same 3 s
  `deadline_expired` rule as a submit, counted from its creation. From then on the market order follows its own
  engine events like any order, and it can be read, watched and cancelled at its path.
- A converted submit leaves the stop order `rejected` (NautilusTrader's answer) with `converted_to` set.
- A converted modify sets the modify command to `converted` (it may follow `rejected`, which NautilusTrader's
  `modify_rejected` set first); its `reason` becomes `null`, and the refusal text stays in the command's history. The stop order then follows the engine's cancel: `canceled` for `together` and
  `cancel_first`, or its fill if it filled first.
- `aborted` leaves the modify command `converted` with `reason` from the engine and no `converted_to` on the order.

### `<account>/external_orders`
- read → `{"external_orders":[<external_order>...]}`, the working orders of the account not placed through this
  Gateway's engine flow, in `ts_event` order of first appearance. Right: `read`.
- watch → first `{"type":"snapshot","external_orders":[...]}`, then
  `{"type":"external_order_update","external_order":<external_order>}` on every change. An order that ends
  (`canceled`, `filled`, `expired`, `rejected`) is sent once with its final state and leaves the list. Right: `read`.
- An ended order can still fill (NautilusTrader allows `Canceled -> Filled` and `Expired -> Filled`): a `canceled` or
  `expired` record accepts a later line with `state: "filled"` or a larger `filled_qty`, publishing
  `external_order_update` on both `<account>/external_orders` and `<account>/external_orders/<order_id>`, without
  returning to the list. Any other later line for an ended order is ignored.
- Record: the engine's `external_order` fields (`docs/protocol-v1.md` § `external_order`) with `path` as the
  account's canonical name (replacing `account`): `path`, `symbol`, `order_id`, `venue_order_id`, `owner`, `side`,
  `order_type`, `quantity`, `filled_qty`, `price`, `trigger_price`, `state`, `reduce_only`, `cancel`, `ts_event`, and
  optional `unknown_reason` (omitted when not `unknown`).
- `<account>/orders` does not list external orders and is unchanged.
- When the engine link is lost, listed records become `state: "unknown"` with `unknown_reason: "engine_link_lost"`
  (and any `pending` cancel becomes `cancel.state: "unknown"`). A record first seen with `cancel.state = "pending"`
  (for example after a Gateway restart) has no deadline timer in this Gateway and is shown as
  `cancel.state = "unknown"` at once. When the Gateway reconnects and the engine finishes its replay (`replay_done`),
  a replayed order returns to its reported state (clearing `unknown_reason`). An order absent from the replay on a
  simulated account leaves the list (with `unknown_reason: "engine_restarted"` on a new engine `run_id`): list
  watchers receive a fresh `snapshot`, and the dropped order's own watchers receive one last `external_order_update`
  with `state: "unknown"`, then nothing. On a cTrader account, an absent order stays listed as `unknown` until the
  account's link is reported `current` and connected, and leaves the list then. A link lost before `replay_done`
  settles nothing.

### `<account>/external_orders/<order_id>`
- read → `{"external_order":<external_order>}`; `404` `not_found` for an unknown order. Right: `read`.
- watch → first `{"type":"snapshot","external_order":<external_order>}`, then
  `{"type":"external_order_update","external_order":<external_order>}` on every change; `404` `not_found` for an
  unknown order. Right: `read`.
- exec `{"op":"cancel","command_id":"<uuid>"}` → `202 {"external_order":<external_order>}` with
  `cancel: {"command_id":"<uuid>","state":"pending","reason":null}`. Right: `execute`, checked by the central
  policy before dispatch (and before body parsing).
- Refused and not forwarded: `404` `not_found` for an unknown order; `409` `conflict` for an order that ended or
  whose cancel is already `pending`; `400` `invalid` for another `op` or a missing/malformed `command_id`; `503`
  `engine_unavailable` when the engine link is down.
- An engine `error` (such as `not_owned` under `authority = own` or `invalid_state`) leaves `cancel.state = "refused"`
  with `<code>: <message>` in `cancel.reason`, except for a second cancel after an `unknown` cancel below.
- If no terminal answer arrives within the 3 s deadline (neither a terminal order state nor `rejected`/`refused`),
  `cancel.state` becomes `"unknown"`. Nothing is resent automatically; a second cancel B with a fresh `command_id` is
  then allowed by hand. While the first cancel A still has no answer, the engine never sends a second cancel and
  refuses B with `invalid_state`: the Gateway then restores `cancel` to A (`command_id` of A, `state: "unknown"`,
  `reason` with the engine's `<code>: <message>` text). Any other refusal of B stays `cancel.state = "refused"`. If
  the venue answers A later, that answer wins. A CLI that sent B exits `5` (unknown), never `6`.

### Command ids

A `command_id` names one command: a submit, a cancel, a modify, an external-order cancel, a close or keep of a
position, a settings `set`, or a CLX. A repeated `command_id` (case-insensitive) for the
**same operation on the same target** returns the existing order (and command), or the existing external order
(`200 {"external_order":...}`), with `200` and is not forwarded
again. A `command_id` already used for anything else, on any account, is refused with `409` `conflict`, carries no
data about the other command, and is not forwarded.

### `<order>`

```json
{"command_id":"…","path":"adapter:/sim/TickBrew/sim/SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"10",
 "price":"99.75","trigger_price":null,"state":"partially_filled","client_order_id":"O-20261209-000001",
 "venue_order_id":"SIM1-0-1","filled_quantity":"4","avg_px":"99.75",
 "fills":[{"price":"99.75","quantity":"4","trade_id":"SIM1-0-1-001","position_id":"SYN.SIM1-TICKBREW-001",
           "ts_event":1765000000250000000}],
 "reason":null,"unknown_reason":null,"late":false,"stop_in_market":"reject","reduce_only":false,
 "converted_from":null,"converted_to":null,"custody":"venue",
 "commands":[<command>...],
 "history":[{"state":"forwarded","ts_gateway":1765000000000000000},
            {"state":"submitted","ts_event":1765000000100000000}]}
```

- `path` is the account's canonical name; `symbol` is the venue's symbol.
- `side` is `null` only on a `close` of both sides of a mixed virtual position, and `netting` is present only on a
  netting intent once its plan arrived, or on a record with several child orders and no plan (§ Netting intents).
- `quantity`, `price` and `trigger_price` are the current values: an `updated` event replaces them.
- `stop_in_market` is the value resolved for the submit; `reduce_only` is `true` only for a market order created by a
  `together` conversion, by a position close (`closes_position` set; its `stop_in_market` is `null`) or by a `keep`
  (its `closes_position` is `null`); `converted_from` and `converted_to` link a stop order and the market order it became.
- `fills` keeps every fill in order; `filled_quantity` and `avg_px` are NautilusTrader's values from the last event.
- `custody` is `"local"` while the engine holds the order and `"venue"` otherwise; it starts as the submit's value
  and then follows the `custody` of the engine's last `order_event`. It keeps its last value when the order becomes
  `unknown`.

`state` values:

| State | Source | Meaning |
| --- | --- | --- |
| `forwarded` | Gateway | Written to the engine socket; no engine reply yet. |
| `received` | engine `command_received` | The engine handed it to NautilusTrader. Not an order state. |
| `submitted`, `accepted`, `triggered`, `pending_update`, `pending_cancel`, `partially_filled` | engine `order_event` `status` | Authoritative NautilusTrader state; the order is working. |
| `emulated` | engine `order_event` `status` | Held by the engine's `OrderEmulator` (`custody` `local`); working, not at the venue. |
| `released` | engine `order_event` `status` | The emulator released it to the venue; working, the venue's answer follows. |
| `filled`, `canceled`, `expired` | engine `order_event` `status` | Authoritative NautilusTrader state; terminal. |
| `denied` | engine `order_event` | NautilusTrader risk denied it; `reason` has its text. |
| `rejected` | engine `order_event` | The venue rejected it; `reason` has its text. |
| `refused` | Gateway or engine `error` / `command_status` | Never reached NautilusTrader; `reason` has `<code>: <message>` (`expired`: § Expiry), or `"not_received"` when the same engine run reported `not_received` to `query_command`. |
| `unknown` | Gateway | Outcome cannot be established; `unknown_reason` is `engine_link_lost`, `deadline_expired`, or `engine_restarted` (simulated account on a new engine `run_id` whose record left `<account>/orders`, still readable by id). |
| `working`, `incomplete` | Gateway, from the legs | Only on records with `netting` (§ Netting intents). |

- The Gateway copies the engine's `status`; it computes no order transitions of its own.
- `triggered` occurs only for `stop_limit` orders; a `stop` order goes from `accepted` to its fills. A stop order
  whose trigger is already in the market when it reaches NautilusTrader ends `rejected` with NautilusTrader's
  `reason`; the Gateway does not check triggers against quotes (`docs/protocol-v1.md` § Stop orders).
- `deadline_expired`: no `submitted`, `emulated`, `denied`, `rejected` or `refused` within 3 s of `forwarded`.
- `engine_link_lost`: the engine connection closed while the order was not terminal. Working orders become
  `unknown` too. Netting intents follow § Netting intents.
- `not_received` and `engine_restarted`: after `replay_done`, the Gateway queries every still-`unknown` submit,
  close or keep with `query_command` and applies each answer (`netting_plan`, `conversion`, `order_snapshot`,
  `netting_status`) atomically at `command_status`. `in_progress` and `done` take the state of their snapshots;
  `refused` becomes `refused` with the engine's `code` and `message`; `not_received` in the same engine run becomes
  `refused` with `reason` `"not_received"`; `not_received` in a new run keeps a cTrader order listed as `unknown`,
  and removes a simulated order from `<account>/orders` after one last `order_update` with `state: "unknown"` and
  `unknown_reason: "engine_restarted"` (followed by a fresh list `snapshot`), releasing any position reservation
  while keeping the record readable by id and its `command_id` reserved. Answers arriving after the 3 s `asking`
  limit on the same connection are still applied; a half answer is dropped on link loss.
- Nothing is resent. If an authoritative event arrives after `unknown`, the order takes that state and `late`
  becomes `true`.

#### Expiry

Every command but a cancel carries the instant past which the engine does not start it (`expires_at` of
`docs/engine-reconnect.md` § Clock), so a command left in the socket of a frozen engine does not act after the user
was told `unknown`. The limit is the time after which the Gateway shows the command as `unknown`, counted from when
it is sent: 3 s for submit, modify, `close` and `keep`; 5 s for a settings change; for `panic_close` the earlier of
its reply deadline and the engine link's idle timeout (10 s). `cancel` of an order or of an external order never
expires: a late cancel opens no risk.

An engine that finds the limit passed answers `expired`, with message `the command expired before the engine
started it`. It is a refusal: nothing was started, and sending the command again, with a new `command_id`, is safe.

| Command | Where `expired` shows |
| --- | --- |
| submit, `close`, `keep` | the order is `refused` with `reason` `expired: <message>`; a `close` of the position is allowed again |
| modify | the command is `refused` with that `reason`; the order stays as it was |
| settings `set` | `409` `expired` with the message |
| `panic_close` | `200` with `complete: false` and `reason` `expired: <message>` |

So `unknown` with `deadline_expired` means that no answer arrived in time, not that the command will still be
started later: the engine either started it within the limit, and its events will say what became of it, or it
never will. An `expired` answer that arrives after `unknown` settles the record as `refused` (with `late: true` on
an order), also when it is the answer to `query_command`, and it replaces the `reason` of a `panic_close` reply kept
for retries. A settings change already answered `202` `unknown` keeps no record: read the settings.

A panic close that already started goes on. A link that was idle for a while before the engine froze may be
declared lost, and the panic close shown as such, some seconds before it expires.
- Restored orders: an engine started with `cache_database` announces the orders it restored with `order_snapshot`
  (`docs/protocol-v1.md` § `order_snapshot`). Logged and ignored: a snapshot whose `account` is not an account of
  this Gateway's configuration, or whose `command_id` is already used by a cancel or modify command, by a panic
  close, or by an order of another account. For a `command_id` the Gateway does not know, it creates the order at
  its account's path, owned like any order of that account, with the snapshot's fields, `fills` empty,
  `filled_quantity` and `avg_px` from the snapshot, no `commands`, `late` `false`, and one history entry with the
  snapshot's state and `ts_event`; from then on it follows its `order_event` lines, it can be canceled or modified by
  that `command_id`, and a restored close reserves its position like any working close. For a `command_id` the
  Gateway knows on the same account: a terminal order ignores the snapshot; otherwise every field the snapshot
  carries replaces the record's, a history entry is added only when the state changes, and `late` becomes `true`
  when the order was `unknown`. A whole `serve` restart therefore shows the working orders the engine restored.

### Netting intents

On an account with `position_mode = netting` a market submit, a `close` of a virtual position and a `keep` are
intents: the engine plans them into real orders, the legs (`docs/protocol-v1.md` § `netting_plan` and
`netting_status`). A held `limit` or `stop` order becomes an intent when it triggers; until its plan arrives its
record follows its own events.

- A market submit, `close` and `keep` name no order of their own: the record goes `forwarded` → `received`
  (`client_order_id` stays `null`) → the state of its plan.
- A `close` or `keep` record starts with `order_type` `market`, `reduce_only` `true`, the closing `side` and the
  quantity to close, as far as the virtual record reports them: a `close` of a `mixed` position has `side` `null` and
  `quantity` `""` until the plan. `closes_position` is the virtual id on a `close` and `null` on a `keep`.
- Once the plan arrived (all its lines) the record gains:

```json
"netting":{"plan":{"command_id":"…","account":"SIM-001","symbol":"SYN","virtual_id":"virtual-SYN",
    "origin":"submit","side":"sell","quantity":"3",
    "legs":[{"client_order_id":"O-1","kind":"close","side":"sell","position_id":"P-1","quantity":"2",
             "after_closes":false}],
    "cut":null,"ts_event":1765000001000000000},
  "legs":[{"client_order_id":"O-1","kind":"close","side":"sell","position_id":"P-1","quantity":"2",
           "status":"filled","filled_quantity":"2","avg_px":"99.75","reason":null}],
  "status":"filled"}
```

- `netting` is omitted before the plan and on `raw` accounts, except as below. `plan` is the engine's `netting_plan` with its values
  unchanged (`account` is the engine's account id); it gains `stopped` with the reason when the plan stopped. When a
  record has no `plan` (`"plan": null`) and receives a `netting_status` with `stopped`, no plan is made up and
  `netting` itself carries `"stopped": "<reason>"` (omitted otherwise).
- A leg's `status` is `null` until the engine reports it, then its order's status, `unknown` (no outcome by the CLX
  deadline, or the link was lost) or `not_sent` (a stopped entry leg). An ended leg never changes again; a later
  event of an `unknown` leg updates it. When the Gateway already had the plan and a `query_command` answer reports
  `stopped` with no `netting_plan` and `command_status` `state` `"in_progress"` or `"done"` (for example after an
  engine restart with `cache_database` when later legs were never sent), any leg of the plan absent from the answer
  that had not already ended becomes `not_sent`. In an `in_progress` answer with a plan the record already had, any
  leg absent from the answer that link loss had marked `unknown` returns to `null` (waiting to be sent).
- `status` is `working` until every leg is `filled`, `canceled`, `expired`, `denied`, `rejected`, `unknown` or
  `not_sent`; then `unknown` if any leg is `unknown` (it wins), else `incomplete` if a `close` or `entry` leg is not
  `filled` or `stopped` is set (on `plan` or `netting`), else `filled`. A `cut` leg never counts.
- From the plan on, the record's `state` equals `netting.status`, `side` is the plan's (`null` for a close of both
  sides), `quantity` the plan's, and `filled_quantity` the sum of the filled quantities of the `close` and `entry`
  legs. `fills` holds the fills of every leg.
- A record takes one plan: another `netting_plan` for it, or a plan for a record that already ended, changes
  nothing. Order events and `netting_status` lines that arrive before a plan's last line are applied when the plan
  completes; if the link is lost first, the events apply to the record as they came.
- Every event of a closing order carries `closes_position`, its acceptance before a fill included. The Gateway uses
  that field to identify each adopted close leg and reserve its position, even when several legs share a command id.
  An event without that field for an unknown order is ignored.
- Several child orders without a plan (the engine does not replay plans, so after a Gateway or engine restart, or
  for closes a panic close adopted from a command the Gateway does not know), or even a single child order whose
  `query_command` answer carries a `netting_status` with `stopped` and no `netting_plan` (after a restart with
  `cache_database` when fewer legs than `tickbrew.legs` were sent): the record carries
  `"netting":{"plan":null,"legs":[...],"status":<s>}` (plus `"stopped":"<reason>"` when stopped; no plan is made up)
  with one leg per child order, `close` when the engine names the position it closes, else `entry`. `state` and
  `filled_quantity` follow the rules above, even if the first child had already ended, ending `incomplete` once the
  known orders end when `stopped` is set. `side` is the legs' common
  side, else `null`; `quantity` is their sum, or `""` while a leg's quantity is not known; `avg_px` is `null` (each
  leg has its own). A leg's `side` is `null` when no line named it.
- While a `close` leg of a record is open (not ended, `unknown` or `not_sent`), a `close` of that real position is
  `409` `conflict`.
- A record left `unknown` that a later event resolves gets `late: true`. Its `unknown_reason` is `engine_link_lost`
  while any `unknown` `close` or `entry` leg was lost with the link, else `deadline_expired`.
- A lost engine link marks every leg that has not ended `unknown` (`not_sent` legs stay), and the record `unknown`
  when a `close` or `entry` leg was such a leg or the record had not finished. A finished record whose legs had all
  ended keeps its state.
- A refusal by the engine leaves the record `refused` with its code, as for any submit (`mixed_position`,
  `invalid_state`, `unsupported_order`, ...). `cancel` and `modify` of an intent's command are refused by the engine.

### `<command>`

```json
{"command_id":"7f1e…","op":"cancel","requested":null,"state":"applied","reason":null,"unknown_reason":null,
 "late":false,"history":[{"state":"forwarded","ts_gateway":1765000001000000000},
                         {"state":"received","ts_gateway":1765000001010000000},
                         {"state":"applied","ts_event":1765000001020000000}]}
```

`requested` holds a modify's `quantity`, `price` and `trigger_price` (absent ones `null`) and its resolved
`stop_in_market`; `null` for a cancel.

| Command state | Source | Meaning |
| --- | --- | --- |
| `forwarded` | Gateway | Written to the engine socket; no engine reply yet. |
| `received` | engine `command_received` | Handed to NautilusTrader. |
| `pending` | engine `pending_cancel` / `pending_update` with this `cause_command_id` | NautilusTrader sent it to the venue. |
| `applied` | engine `canceled` / `updated` with this `cause_command_id` | Authoritative: the order was canceled or updated. |
| `rejected` | engine `cancel_rejected` / `modify_rejected` | Authoritative refusal; `reason` has NautilusTrader's text. |
| `refused` | Gateway or engine `error` | Never reached NautilusTrader; `reason` has the code and message (a modify may be `expired`, § Expiry; a cancel never). |
| `converted` | engine `conversion` with this `cause_command_id` | The modify moved the trigger into the market and, per `stop_in_market`, the engine began converting the order to market; the order's `converted_to` names the market order, or `reason` says why the conversion was `aborted`. Terminal. |
| `superseded` | Gateway | The order reached a terminal state from another cause while the command was `forwarded`, `received`, `pending` or `unknown`; the command had no effect the Gateway can observe. After a reconnection to the engine this includes a cancel that did act: its `canceled` event went to the lost connection, and the replay tells how the order ended but not which command ended it. The state of the order is the outcome. While the order stays working, an `unknown` cancel or modify stays `unknown`. |
| `unknown` | Gateway | `unknown_reason` is `deadline_expired` (no `pending`, `applied`, `rejected` or `refused` within 3 s of `forwarded`) or `engine_link_lost`. |

- Nothing is resent. A later authoritative event for the command sets its state and `late: true`.

### `<account>/positions`
- read → `{"positions":[<position>...]}`, one record per position cycle, open and closed, in opening order, plus
  `"link"` when the account has one (§ `<account>/link`).
- watch → first `{"type":"snapshot","positions":[...]}`, then `{"type":"position_update","position":<position>}` on
  every change.
- Right: `read` on the account, like orders.
- This section describes an account with `position_mode = raw` (the default). With `netting` the list changes as
  § Virtual positions says.

`<position>`:

```json
{"position_id":"SYN.SIM1-TICKBREW-001","path":"adapter:/sim/TickBrew/sim/SIM-001","symbol":"SYN","state":"open","side":"long",
 "quantity":"4","avg_px_open":"99.75","venue_avg_px_open":null,"owner":"tickbrew","avg_px_close":null,"realized_pnl":"0.00","currency":"USD",
 "ts_opened":1765000000250000000,"ts_closed":null,"ts_event":1765000000250000000}
```

- Values come only from the engine's `position_event`; the Gateway computes none.
- Every real record (raw mode, `raw_positions`, and positions kept apart) includes `owner`: `tickbrew`,
  `external` or `unknown`, from the latest event (`docs/account-authority.md`).
- `venue_avg_px_open` is the broker's own average entry price as a decimal string. It is explicit `null`
  when the engine reported none and on closed records. `avg_px_open` keeps NautilusTrader's weighted average.
  Snapshots and watch updates carry both fields.
- A record is one cycle of a position, identified by (`position_id`, `ts_opened`). On a `netting` account
  NautilusTrader reuses one `position_id` for every cycle of an instrument (a close then a reopen, or a flip, which
  arrives as `closed` then `opened`), and each cycle's `realized_pnl` starts from zero. An `opened` event starts a
  new record; `changed` and `closed` update the record of the same `position_id` and `ts_opened`. Closed cycles stay
  listed with their own realized PnL. Clients key records by `position_id` and `ts_opened`, never by `position_id`
  alone. Across a restart of the engine on a non-simulated account (such as cTrader), a new engine process may rebuild
  the same venue position with another `ts_opened`: a cycle of the new run with the same `position_id` replaces the
  previous run's `unknown` record at `replay_done` (or when it arrives live while waiting for `current`) only if the
  new cycle is not `closed`, or is `closed` with a later `ts_opened` than the old one (otherwise the old record waits
  for `current` as an absent position). When it replaces the old record, the old record leaves the list and raw list
  with a `snapshot` and without `engine_restarted`. On a simulated account the same `position_id` with another
  `ts_opened` in a new run is a distinct position, and the old `unknown` record leaves with `engine_restarted`.
- `position_id` format is NautilusTrader's: `<symbol>.<venue>-<strategy>` on `netting` accounts (as above), a
  per-opening-fill id generated by NautilusTrader on `hedging` accounts (in the 0.69 sandbox, for example
  `P-20261211-171346-001-001-1`). Treat it as opaque.
- `state` is `open` or `closed` from the engine, or `unknown` (Gateway) when the engine link was lost while the
  position was open (`unknown_reason` is `"engine_link_lost"`, omitted when not unknown). A later engine event
  restores the engine's state. A position absent from a reconnect replay stays `unknown` (logged once) in the same
  engine run; in a new run on a simulated account it leaves the list after a last `position_update` with
  `state: "unknown"` and `unknown_reason: "engine_restarted"` followed by a `snapshot`; in a new run on a cTrader
  account it stays `unknown` until the account's link is reported `current` and connected, then leaves the list
  with a `snapshot`. Virtual positions follow the same rules.

### `<account>/raw_positions`
- read and watch, as `<account>/positions` on a `raw` account: the real positions in that form, in both
  `position_mode` values. The read body carries `"link"` when the account has one (§ `<account>/link`). Right: `read`.

### Virtual positions

With `position_mode = netting` (the account's `account_settings`), `<account>/positions` lists every virtual record
plus every real position that belongs to none (its events carry no `virtual_id` and no virtual record lists it), in
opening order. A real record gains `"virtual":false`. A virtual record is the engine's `virtual_position`
(`docs/protocol-v1.md`) with `virtual_id` as `position_id` and the account's `path`:

```json
{"virtual":true,"position_id":"virtual-SYN","path":"adapter:/sim/TickBrew/sim/SIM-001","symbol":"SYN",
 "state":"open","side":"long","quantity":"4","avg_px_open":"99.75","realized_pnl":"0.00",
 "unrealized_pnl":"0.45","currency":"USD","position_ids":["P-1","P-2"],
 "owners":{"P-1":"tickbrew","P-2":"unknown"},"unknown":false,
 "ts_opened":1765000000250000000,"ts_closed":null,"ts_event":1765000000900000000}
```

- `state` is `open`, `mixed` (then `sides` has `long` and `short`) or `closed` from the engine, or `unknown`
  (Gateway) when the engine link was lost before the cycle closed. Records are keyed by `position_id` and
  `ts_opened`. An open cycle replaces any other unclosed one of its id that the engine no longer reports.
- `owners` has exactly one entry per `position_ids` member, from its latest `position_event`, or `unknown`
  when none has arrived. New ownership evidence updates snapshots and emits a virtual `position_update`,
  including when a previously unknown owner is resolved.
- A `position_mode` change sends `positions` watchers a new `snapshot`, and so does any change that takes a record
  off the list. Other changes of member positions are seen at `raw_positions` only.
- A `closed` cycle also takes off the list the older unclosed ones of its id.
- A real position that a virtual record lists is a member from then on, even after a newer cycle replaces that
  record.
- Switching to `raw` discards the virtual records that are not `closed` and forgets which positions were members.
- The mode follows the engine's account across a rename: under the new name `positions`, `close` and `keep` behave as
  `netting` with the records the engine reports from then on. Records filed under the old name are not moved, as for
  real positions.

### `<account>/positions/<virtual id>`
Right: `execute`. Both reply `202 {"order":<order>}`, an intent (§ Netting intents) with the 3 s `deadline_expired`
rule.
- exec `{"op":"close","command_id":"<uuid>"}` closes every open member.
- exec `{"op":"keep","command_id":"<uuid>","side":"long"}` (or `"short"`) keeps that side of a `mixed` position and
  closes the other.
- `404` `not_found` on a `raw` account or for an unknown virtual id. `400` `invalid` for another `side`, and for a
  `keep` on a real position. `409` `conflict`, not forwarded, when the position is closed, or while another `close`
  or `keep` of the same virtual position is in a state other than terminal or `unknown` (a retry after `unknown` is
  allowed). A repeated `command_id` of the same operation (and side) returns the existing order with `200`. The
  engine refuses the rest (`keep` of a position that is not `mixed`: `invalid_state`), which leaves the order
  `refused`.
- `close` of a member's own `position_id` is forwarded and refused by the engine (`invalid_state`).

### `<account>/positions/<position_id>`
- exec `{"op":"close","command_id":"<uuid>"}` → `202 {"order":<order>}`. Right: `execute` on the account, like a
  submit. `position_id` is one percent-encoded segment.
- Closes the whole open quantity of a position TickBrew opened (`docs/protocol-v1.md` § `close_position`). The
  Gateway creates the closing order at `<account>/orders/<command_id>` in state `forwarded`, `order_type` `market`,
  the opposite side, the position's open quantity, and `"closes_position":"<position_id>"` (absent or `null` on
  other orders). From then on it follows its engine events like a submit, with the same 3 s `deadline_expired`
  rule, and can be read and watched at its path.
- `404` `not_found` for a position the account does not have. `409` `conflict`, not forwarded, when the position
  is closed or another close of the same position in the same account is in any state other than terminal
  (`filled`, `canceled`, `expired`, `denied`, `rejected`, `refused`) or `unknown`. An `unknown` close remains visible
  and allows a manual retry; nothing is resent automatically. An engine `error`
  (`not_owned`, `unknown_position`, `invalid_state`) leaves the order `refused` with that code in its `reason`, as
  for a submit.

### `<account>/settings`

The account's position virtualization settings (`docs/virtualization-settings.md`), as the engine announces them
(`docs/protocol-v1.md` § `account_settings`). The Gateway keeps the last announcement per account wire id, so it
follows the account across an `account_update` rename; it never computes or defaults a value itself.

- read → `200`:

  ```json
  {"path":"adapter:/sim/TickBrew/sim/SIM-001","persisted":true,"settings":{
    "position_mode":{"value":"raw","default":true},"warnings_popup":{"value":"on","default":true},
    "warnings_confirm":{"value":"off","default":false},...}}
  ```

  `path` is the account's current canonical name. Every key the engine announced, with its value and whether it is
  the key's default (the defaults table of `docs/virtualization-settings.md`; a key the Gateway does not know is
  listed with `"default":null`). `persisted` is the engine's flag unchanged. `404` `not_found` until the engine has
  announced the account's settings, like `<account>/balance`. Right: `read` on the account.
- watch → `{"type":"settings",...}` with the read body when known, then the full body again, with
  `"type":"settings"`, on every `account_settings` line the engine sends for the account (a set that changes no
  value still produces one). Right: `read`.
- exec `{"op":"set","command_id":"<uuid>","settings":{"<key>":"<value>",...}}`: owner only. The owner check runs
  before the body is parsed: anyone else, a grantee with `read` included, gets `403` `forbidden`. A missing or
  malformed UUID, a missing, empty or non-object `settings`, a value that is not a string, or a line over the
  engine protocol's size limit is `400` `invalid`, not forwarded; keys and values are validated by the engine, so one
  invalid key refuses the whole set and nothing changes. Another `op` is `400` `invalid`.
  - Command ids: a set's `command_id` joins the Gateway's case-insensitive command-id registry shared with orders,
    cancels, modifies, closes and CLX (§ Command ids, § Panic close (CLX)) and stays reserved for the registry's
    lifetime. An id already known there, for anything (another set included, finished or not, on any account), is
    `409` `conflict`, carries no data about the other command, and is not forwarded. A set is idempotent by value:
    to repeat one, use a new `command_id`.
  - The Gateway sends one `set_account_settings` and waits up to 5000 ms for its answer. `account_settings` with the
    `command_id` → `200` with the read body plus `"command_id"`. Engine `unknown_account` → `404` `not_found`;
    `settings_not_saved` → `500` `settings_not_saved` (nothing changed); `invalid_state` (an intent or netting order
    in progress forbids the change) → `409` `conflict`; any other engine `error` for the command
    (`invalid_value`, `unsupported_setting`, or a code this version does not expect) → `400` `invalid` with the
    engine's message unchanged. `expired` (§ Expiry) → `409` `expired` (nothing changed).
  - No answer by the deadline, or the link lost after the line was queued → `202`
    `{"command_id":"<uuid>","state":"unknown","path":"<account>","reason":"no answer from the engine; nothing was
    resent"}`: read the settings to see whether it applied. Not queued → `503` `engine_unavailable`.
- `<account>/settings` has no children; deeper paths are `404` `not_found`.

### Panic close (CLX)

`exec` at an account path or at `adapter:/` with
`{"op":"panic_close","command_id":"<uuid>"}` cancels the working orders, then closes the open positions of the
selected accounts. With `authority = full` (default) this includes orders and positions opened elsewhere.
With `authority = own`, only what TickBrew opened is closed or canceled; every external item is reported as
`left_external`, and every item of unknown owner as `left_unknown_owner`, untouched. The account path requires `execute`;
the root selects every account on which the authenticated caller holds `execute`, in directory order.
With no eligible account, the root returns `200` with empty `accounts` and `results` and sends no engine command.
A malformed UUID is `400 invalid`. On an order or position path the operation is `400 invalid`.

The Gateway waits for the engine's final `clx_summary` (`docs/protocol-v1.md` § `panic_close`). Reply `200`:

```json
{"command_id":"<uuid>","accounts":["adapter:/sim/TickBrew/sim/SIM-001"],"complete":true,"results":[
  {"account":"adapter:/sim/TickBrew/sim/SIM-001","target":"order","target_id":"O-1","symbol":"SYN",
   "child_command_id":"<uuid>.1","order_command_id":"<order uuid>","outcome":"canceled"},
  {"account":"adapter:/sim/TickBrew/sim/SIM-001","target":"position","target_id":"P-1","symbol":"SYN",
   "child_command_id":"<uuid>.2","outcome":"unknown","reason":"no terminal answer by the deadline"}]}
```

- `accounts` and result `account` are canonical account paths. Results follow the order of the engine's summary
  lines, with `left_unknown_owner` first across all accounts and chunks. `target` is `order` (its client order id) or `position` (its position id).
- `outcome` is `canceled`, `closed`, `rejected`, `filled`, `unknown`, `not_closed`, `left_external` or `left_unknown_owner`. Left entries have an empty
  `child_command_id`: no execution was sent. `complete: true`
  means the final summary arrived with no `incomplete_accounts`, or there were no eligible accounts. Some actions can still be unknown or
  refused. `reason` and `order_command_id` in an engine result are present only when the engine sent them,
  with their values unchanged.
- When the engine's final `clx_summary` carries `incomplete_accounts` (`docs/protocol-v1.md` § `clx_summary`,
  accounts that were not `current` when the panic close ended), the Gateway translates each `account` to its
  canonical path, includes `incomplete_accounts: [{"account":"<path>","reason":"<reason>"}]` in the reply
  (absent when empty), and answers `complete: false` with a top-level `reason` naming those accounts. A replayed
  reply from the cache keeps `incomplete_accounts`, `complete: false`, and `reason`.
- The reply deadline is twice the engine's `clx_deadline_ms` (cancel and close phases) plus 1000 ms, normally
  21000 ms. If it expires or the link is lost after the command was queued, the reply is `200` with
  `complete: false`, a top-level `reason`, the received results and each still-unanswered planned action as
  `unknown`. A re-announced plan replaces the earlier announcement of that target. The action's reason says
  nothing was resent. A protocol-level engine refusal also returns `complete: false` with the engine's code
  and message in `reason`. If the engine link is lost, the reply is `503 engine_unavailable` at once. If a panic
  close arrives while the link is replaying, it waits for `replay_done` within its own reply deadline and is then
  sent once (it is accepted immediately from the start of `asking` without waiting for `query_command` answers); if
  the link is lost or the deadline expires while it waits, the reply is `503 engine_unavailable` and
  nothing was sent. That wait and send continue even if the HTTP client disconnects; its `command_id` stays reserved
  while it waits and is released when the wait ends without sending. If the line could not be queued, the reply is `503 engine_unavailable`.
- The line carries `expires_at` (§ Expiry), built when it is sent: the earlier of what is left of the reply
  deadline and the link's idle timeout. An engine that wakes after it refuses the whole panic close with `expired`
  and starts nothing.
- Command ids are case-insensitive and shared with order commands. For the lifetime of the Gateway's command
  registry, every reserved CLX id keeps its original caller and account selection. An in-flight id or a conflicting
  reuse (including a different caller or account selection) returns `409 conflict` without sending a command or
  changing a stored reply. The last 64 finished replies are replayed for the same caller and account selection.
  If a reply was evicted, a repeat returns `200` with the original `command_id` and `accounts`, `complete: false`,
  empty `results` and the reason `the reply is no longer kept; nothing was resent` without contacting the engine.
  Empty-account root calls reserve the id and scope and always return the deterministic empty reply for that scope,
  without occupying a slot in the reply cache. The Gateway never resends any action automatically.
- The CLX acknowledgement, plan and summary are not order events. Order and position watches continue to
  receive the engine's events. A CLX-created closing order appears on its first order event under its
  `child_command_id`, with the position id from the plan, type `market` and `reduce_only: true`.
  Side and quantity are empty strings when the Gateway has no corresponding reported value.

### `search:`
- read `search:?q=syn&kind=instrument&adapter=sim&environment=sim&instrument_kind=cfd&limit=20` →
  `{"results":[{"path":"adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN","kind":"instrument",
  "title":"SYN — …","adapter":"sim","broker":"TickBrew","environment":"sim"}],"truncated":false}`.
- Parameters, all optional: `q` (case-insensitive; exact match on the last segment or the title first, then prefix,
  then substring; ties by path; empty lists everything), `kind` (`account` or `instrument`; another value is `400`
  `invalid`), `adapter`, `environment`, `instrument_kind` (exact filters), `limit` (1-200, default 50; otherwise
  `400` `invalid`). Unknown parameters are ignored. `truncated` is `true` when more results matched than `limit`.
- An account's `title` is its number; an instrument's is `"<symbol> — <description>"` (the symbol alone without a
  description). Results include only objects the caller can read.

### `users:/me`
- read → `{"user":"alice"}`. Other `users:` paths are `404` `not_found`.

### `engine:/`
Supervised engine process status and manual start.
- read → `200`:
  `{"path":"engine:/","state":"running|starting|stopped|external","cause":"…","exits":[{"at":…,"status":"…"}],"next_start_at":…,"can_start":true|false}`.
  Allowed for every authenticated user, without any right on accounts. `cause` is omitted when there is none;
  `next_start_at` is integer nanoseconds or `null`; `exits` lists the exits still within the restart window
  (`at` in integer nanoseconds, `status` such as `"exit 2"` or `"signal 9"`, or `"unknown"` for an engine that was
  taken back); `can_start` says whether the caller
  is a configured administrator. No filesystem path, argument, pid or line of the engine's log ever appears in any
  response.
- watch → allowed for every authenticated user; sends the present state first and then each visible change, with
  each caller's own `can_start`.
- exec `{"op":"start"}` → starts a `stopped` supervised engine and clears its exit count, answering `200` with the
  updated `engine:/` snapshot (`state: "starting"`). Requires an installation administrator (`administrators` in
  § Configuration), checked centrally before the body is read: any other user (including an account owner holding
  `execute`) gets `403` `forbidden` regardless of the body. When the engine is `running`, `starting` or `external`,
  or another engine listens on the socket or holds the settings file, answers `409` `conflict` with a named reason
  (carrying no path) and does nothing. Grants on `engine:/` cannot be created by anybody (`400` `grant_not_supported` for an administrator,
  `403` for anyone else); any other `op` or extra field is `400` `invalid`. Subpaths under `engine:/` are `404`
  `not_found`.

## CLI

`tickbrew read|watch|exec|clx|engine-status|engine-start` are thin clients of this API (plain `http://` only; TLS
is not supported in v1; an `https://` URL is a usage error).

- `tickbrew engine-status [--json] [options]`: `GET /v1/ns/engine`; prints the JSON snapshot as one line (`--json`
  is accepted like other reads; output is always one JSON line). Exit codes follow `read` (`0`/`1`/`2`/`3`/`4`).
- `tickbrew engine-start [options]`: `POST /v1/ns/engine` with `{"op":"start"}`; prints the JSON snapshot on `200`
  and exits `0`. Refusals (`401`/`403`/`409`) print the contract error JSON on stderr with empty stdout and exit
  `3`; unreachable server or `503` `engine_unavailable` exits `4`; a lost reply or expired `--timeout` (default 10 s)
  after connecting prints `{"state":"unknown","path":"engine:/"}` on stdout and exits `5`.

- `tickbrew read <path>`: `GET /v1/ns/<path>`; prints the JSON snapshot as one line on stdout and exits `0`. For
  `<account>/orders/<command_id>`: `200` (`{"order":…}` or `{"command":…}`) prints that JSON line on stdout and exits
  `0`; `404` (`not_received` with optional `started_at`, or `not_found`) prints the contract error JSON on stderr with
  empty stdout and exits `3`; `503` (`engine_unavailable`) prints the contract error JSON on stderr with empty stdout
  and exits `4`.
- `tickbrew watch <path>`: WebSocket with subprotocols `tickbrew.v1, bearer.<token>`; prints one JSON line per
  message, flushed per line; prints the final `{"type":"closed",...}` message and exits.
- `tickbrew exec <path> [<json>|-]`: `POST /v1/ns/<path>`; the body is the argument, or stdin for `-` or no argument.
  A `submit`, `cancel`, `modify`, `close`, `keep` or settings `set` without `command_id` gets a generated UUID v4.
  A submit is followed (by reading the order) until the order leaves `forwarded`/`received`; the final `{"order":...}` is printed. A close is
  followed the same way, by reading its closing order at `<account>/orders/<command_id>`; a closing order that ends
  `refused` exits `6`. A `keep` follows its order at the same order path as a close. When the order has `netting`,
  follow `netting.status` until `filled` (exit `0`), `incomplete` (exit `6`) or `unknown` (exit `5`), including restored
  records with `netting.plan: null`. A `submit` refused with `invalid_state` while a panic close is active remains a
  refused order (exit `6`). A cancel or modify is followed until its command leaves `forwarded`/`received`/`pending`; the final
  `{"order":...,"command":...}` is printed. An external-order cancel
  (`exec <account>/external_orders/<order_id> '{"op":"cancel"}'`) gets a generated UUID v4 `command_id` when
  omitted and follows the record at that path until the cancel ends: `canceled` prints `{"external_order":...}` and
  exits `0`; `rejected`, `refused` or `filled` (or `expired`) first prints `{"external_order":...}` and exits `6`;
  `unknown` (deadline expired, link lost or unreadable) prints the unknown line and exits `5`. When the submit's order or the modify's command ends converted (the order
  has `converted_to`), the CLI follows the market order instead until it leaves `forwarded`/`received` and prints
  `{"order":<stop order>,"market_order":<market order>}` (plus `"command"` for a modify); the exit code is that of
  the market order. A modify whose conversion was `aborted` exits `6`. Because NautilusTrader's refusal and the
  engine's `conversion` arrive as separate updates, after a `rejected` stop submit, or a `rejected` modify of a
  `stop`/`stop_limit`, resolved `"market"`, the CLI waits up to 1 s for the conversion before printing the refusal
  (exit `6`). A read failure during that wait is exit `5`; a stop that becomes `unknown` ends the wait with exit `5`.

Examples for a hedging simulated account with `position_mode = netting` (use the virtual id returned by `read`):

```sh
tickbrew read adapter:/sim/TickBrew/sim/SIM-001/positions
tickbrew exec adapter:/sim/TickBrew/sim/SIM-001/positions/virtual-SYN '{"op":"close"}'
tickbrew exec adapter:/sim/TickBrew/sim/SIM-001/positions/virtual-SYN '{"op":"keep","side":"long"}'
```

- `tickbrew clx [options] <account path>` or `tickbrew clx [options] --all`: cancel every working order,
  then close every position of one account or every account the caller may trade. With `authority = own`,
  the help and confirmation text explain that only what TickBrew opened is closed and canceled. Exactly one account path or
  `--all` is required (otherwise exit 2). Uses the same server and token options as `exec`.
  Without `--yes`, confirmation requires terminal stdin: stderr describes the scope and actions, and only a line
  containing `yes` (trimmed, case-insensitive) proceeds. Other answers or nonterminal stdin exit 7 with a message
  to pass `--yes`; nothing is sent. For one account the CLI first reads `<account path>/settings`: when `warnings_confirm`
  is `off` (`docs/virtualization-settings.md`) it proceeds without asking. When that same read reports
  `authority = full`, the confirmation keeps its original text. An own, missing or unrecognized authority
  includes the own-scope explanation. Any failure of that read asks as above.
  `warnings_popup` has no effect in the CLI. `--all` asks unless `--yes`, since warnings are set per account.
  Sends one POST to the account path or `adapter:/`, with
  `{"op":"panic_close","command_id":"<new UUID v4>"}`. Nothing is resent automatically.
  Stdout is JSON lines, flushed per line: every `results` entry unchanged, followed by
  `{"type":"clx_done","command_id":"…","accounts":[…],"complete":true,"counts":{"canceled":1,"closed":1}}`
  (counts include only outcomes present; `complete` can be false; `reason` is included when the Gateway sent it;
  `incomplete_accounts` is copied from the Gateway reply when non-empty and omitted otherwise).
  Exit 0 requires `complete: true`, no `incomplete_accounts`, and all results `canceled`, `closed`, `filled` or `left_external` (empty results succeed).
  Any `unknown` result, `incomplete_accounts`, or `complete: false` exits 5, taking precedence over exit 6 for `rejected`, `not_closed` or `left_unknown_owner`.
  Unrecognized outcomes never count as success and exit 5. When items are left, stderr reports the number of
  positions and orders of each kind still open, `left_unknown_owner` first; when `incomplete_accounts` is present,
  stderr names each account that could not be checked and its reason; stdout remains JSON lines.
  On exit 5 an `{"state":"unknown","command_id":"…","path":"…"}` line precedes the results and final summary; a lost reply
  prints only that unknown line. Refusal and transport codes follow `exec` (1/3/4/5).
  `--timeout <secs>` defaults to 30 seconds: the Gateway's default 21-second wait
  (two 10-second engine phases plus 1 second) plus a 9-second client allowance. If the server configures a longer
  `clx_deadline_ms`, set the client timeout above `2 * clx_deadline_ms / 1000 + 1` seconds.
- `<path>` is the canonical form (`adapter:/sim/TickBrew/sim/SIM-001/orders`, `search:?q=syn`, `users:/me`,
  `engine:/`) or
  the HTTP form (`adapter/sim/TickBrew/sim/SIM-001/orders`, with or without a leading `/`); both are sent as the
  HTTP form, segments as given. `read` and `watch` accept a query (`?...`); `exec` and `clx` do not. A path with
  whitespace, a control character or `#`, or an empty path is a usage error (exit 2). Only a lowercase scheme
  followed by `:/`, `:?` or nothing (`adapter:`) is rewritten; any other text with a colon is sent as given. The follow-up reads of an `exec` use the order's path under the same account.
- Server: `--server <url>` or `TICKBREW_SERVER`, default `http://127.0.0.1:7600`.
- Token: `TICKBREW_TOKEN` or `--token-file <path>` (one trailing newline trimmed). A token is never accepted as an
  argument: `--token` is a usage error. Without a token the request is sent anonymously and the Gateway answers 401.
  An empty token (empty `TICKBREW_TOKEN`, or an empty `--token-file` after trimming one trailing newline) means no
  token. A token with characters outside RFC 7230 `tchar` is a usage error (exit 2).
- `exec --timeout <secs>`: client deadline, default 10 (the Gateway's own order deadline is 3 s).

Exit codes: `0` success; `1` transport failure of `read`/`watch`/`engine-status` (connection lost mid-stream, unexpected reply);
`2` usage error; `3` refused (HTTP 400/401/403/404/409, and `500` `settings_not_saved`; the contract error JSON is printed on stderr as one line and
nothing goes to stdout; also `watch` ending with `closed` reason `grant_revoked`, whose line is still printed on
stdout); `4` `engine_unavailable` (503, known not forwarded) or the Gateway could not be reached (connection
failure before the request was written); `5` unknown outcome of `exec`, `clx` or `engine-start` (the request was sent and the reply was
lost, the client deadline expired, the order or command is `unknown`, a settings `set` answered `202` with
`"state":"unknown"`, or CLX has an `unknown` result, `incomplete_accounts`, or `complete: false`); `6` the order was denied (engine risk) or
rejected (venue), or a cancel or modify was `rejected`, `superseded` or `refused` by the engine after the `202`:
an outcome printed with its reason; also a CLX `rejected`, `not_closed` or `left_unknown_owner` result when no outcome is unknown.
`7` CLX not confirmed; nothing was sent (pass `--yes`).

`2` also covers an invalid `--server` URL (empty host, or a port that is not a u16), an invalid path, or an invalid
token, all detected before any connection is opened. A `watch` handshake failure after the TCP connection exists,
including a missing `tickbrew.v1` subprotocol in the 101 reply, is exit `1`. A 503 is `engine_unavailable` (4) only
with that contract error body; any other 503 is an unexpected reply (`1` for `read`, `watch` and `engine-status`, `5` for `exec`, `clx` and `engine-start`).

On exit `5` the CLI prints `{"state":"unknown","command_id":"<id>","path":"<path>"}` on stdout (`command_id`
omitted when the body has none). It never resends: query the order, or retry by hand with the same `command_id`
(a repeated `command_id` never creates a second order or command). Writing to a closed stdout pipe (for example
`tickbrew watch ... | head -1`) ends quietly with exit 0.

## Non-goals in v1

TLS, real identities, persistence (beyond the orders an engine restores, § `<order>`), Gateway restart recovery of anything else, CORS, `execute` grants on accounts, chart gestures
for cancel and modify. Namespace v2 non-goals: `docs/namespace-v2.md` § Non-goals in v2.
