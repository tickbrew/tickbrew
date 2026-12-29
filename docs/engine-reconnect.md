# Reconnection of the Gateway to its engine

Status: design, revised after a Neon review (L4 of the feature document). Source: L37 and L38 of `odd/tasks/phase2-client.md`; decisions of the maintainer in L2 of
`odd/tasks/phase2-engine-reconnect.md`.

## Problem

After a matching `hello` the Gateway connects once (`Handshake::run`, `crates/tickbrew-gateway/src/link.rs`). When that link ends every
open order and position turns `unknown`, each command answers `503`, and only a restart of `tickbrew serve` brings the accounts back.
The engine is ready for a second connection today (it accepts one client at a time and replays its state), but:

- nothing marks the end of the replay, so the Gateway cannot tell "not reported yet" from "gone";
- an order or netting intent that ended while nobody listened is not replayed; simulated accounts replay no position at all;
- nothing tells the same engine from a new one, and that changes what an absence means;
- when the engine process dies nobody starts it again;
- an engine that was frozen runs the commands left in its socket when it wakes, after the user was told `unknown`.

## Rules

1. The engine is the only source. A record leaves `unknown` because the engine said so, never because time passed.
2. Reads only. Reconnecting sends no order, cancel or close, and resends none.
3. Until the replay ends the account is still "engine link lost" and commands are refused. No picture is half old and half new.
4. An outcome that cannot be established stays visible as `unknown`.
5. Each thing the user can do here is a named operation with its right and its author, so an agent does the same (L39 of the client).

## Protocol changes (engine protocol v1, both sides ship together)

| Message | Change |
| --- | --- |
| `hello` | new `run_id`: a UUID made at the start of each engine process. Required: a `hello` without it is a mismatch, told in the log |
| `replay_done` (new) | `{"v":1,"type":"replay_done"}`, after the last replayed line of every connection (the startup denials included) and before any live line |
| `position_event` | replayed for simulated accounts too. At startup the engine fills what it replays with every open position of NautilusTrader's cache, and not only from events: a position restored from `cache_database` that matches the venue produces no event |
| `query_command` (new, Gateway → engine) | `{"command_id","account"}`: what the engine knows of a submit, close or keep. Read only |
| `command_status` (new, engine → Gateway) | ends the answer (its lines are below). `state`: `in_progress`, `done`, `refused` (with the `code` and `message` of the refusal) or `not_received` |
| `order_snapshot` | optional `reason` (denied, rejected). A terminal status is allowed as an answer to `query_command` |
| `submit_order`, `modify_order`, `close_position`, `keep_side`, `panic_close`, `set_account_settings` | new `expires_at`, integer nanoseconds of the clock below |
| `error` | new code `expired`: the command was not started because `expires_at` had passed |

**The end of the replay is a barrier.** A new connection is registered, and `replay_done` sent, only after the engine has passed a mark through the commands already read, the
node and its output. What an old connection had delivered is then either in the replay or refused. The answers to `query_command` go the same way, through the node and
its output, so they keep their order with the live events.

The barrier covers what the node has processed, not what NautilusTrader still has queued or a venue has not answered: the events of a command processed just before it can
arrive live after `replay_done`. The Gateway therefore never reads absence from the replay as proof; it asks with `query_command`, which knows the command since it was read.

**What the engine remembers**, for the life of the process, so that `query_command` never guesses:

- refusals (`command_id`, code, message): today a refusal deletes the reservation, and the command would look as if it had never arrived;
- the plan and the last status of each finished netting intent, legs that were not sent included: today it is dropped with the intent;
- a conversion that has started counts as `in_progress` for its market order `<command_id>.m`, before that order exists.

- the conversion lines of each stop: a stop converted while nobody listened created an order that the Gateway never heard of.

**The answer to `query_command`**, in this order: the `netting_plan` lines of an intent, active or finished; the `conversion` lines of a stop; one `order_snapshot` per order of the command, closed ones and `<command_id>.m`
included; the `netting_status` when a leg is unknown or was not sent, or the plan stopped; `command_status`. It is `in_progress` while a leg, a conversion or the order it created has not ended. The Gateway applies
the answer as a whole at `command_status`: a first leg `filled` never ends the record before its plan is known.

After a restart with `cache_database`, closed orders that carry the tag `tickbrew.command` answer from NautilusTrader's cache. A plan is not remembered then: each leg is saved with the number of legs of its plan,
and when some were never sent the answer says so, with `stopped`.

**Clock.** `expires_at` uses a clock of the host that nobody adjusts and that goes on while the machine is suspended (`CLOCK_BOOTTIME` on Linux, the continuous clock on macOS). The socket is
local, so both sides read the same one. A machine that sleeps with an order in the socket refuses it when it wakes; the answer is certain, and the user can send it again.

**When a command expires.** At the instant at which the Gateway would show it as `unknown`: `order_deadline` (3 s) for orders, 5 s for settings, and for `panic_close` the earlier of its reply deadline (21 s) and
the idle timeout of the link (10 s). `cancel_order` and `cancel_external_order` never expire: a late cancel opens no risk.

- The node checks it immediately before it starts the command, and not only when the line is read; `set_account_settings` is checked by the server right before it saves the settings file.
- A netting plan or a panic close that started goes on. But if the node finds that it was itself stopped for longer than `order_deadline`, the legs of a netting plan that open exposure and were not sent yet are not sent: the plan stops, with the
  existing "not sent" state and the reason `expired`. A stop being converted to a market order does place it: its stop is already canceled, and without it the position would be left unprotected.
- Not covered: the idle timeout counts from the last line received, so a panic close sent just before a freeze can be shown as `unknown` some seconds before it expires.

## Gateway

One task owns the link for the life of the Gateway: connect, `hello`, replay, live, lost, and again. It replaces the one-time call and the
separate loop for a mismatch, and retries every 500 ms. A `busy` answer or a silent `hello` is one more failed attempt.

| State | Commands | Panic close | `<account>/link` |
| --- | --- | --- | --- |
| lost or connecting | `503 engine_unavailable` | `503` | `unknown` |
| replaying | `503` | waits for `replay_done` within its own deadline, then is sent, also when its HTTP client has left | `unknown` |
| asking | `503`, 3 s at most | accepted | `unknown` |
| live | accepted | accepted | what the engine reports; none for a simulated account |

What the replay reports is applied as it arrives, also to a record that was `unknown`: it is the word of the engine. What the replay does not report is settled only at `replay_done`, and then one `query_command` is sent for each command still `unknown`. With the answers, or after 3 s, ordinary commands are accepted and the
links are published: nobody closes a position twice because the first close was still unknown. A link lost before `replay_done` settles nothing. `replay_done` replaces the
guess of `ExternalOrderBook::note_other_message`, which today ends its replay at the first line that looks live.

**What each record ends as**

| Record `unknown` | Same `run_id` | New `run_id`, cTrader | New `run_id`, simulated |
| --- | --- | --- | --- |
| position in the replay | takes its state, closed included | takes its state, closed included, matched by `position_id` even when the new engine gave it another `ts_opened`, provided the new cycle is not `closed` or is `closed` with a later `ts_opened` than the old one (the old `unknown` record leaves with a `snapshot`, without `engine_restarted`; the same if it arrives live while waiting for `current`; otherwise the old record waits for `current` as an absent position) | the same (matched by `position_id` and `ts_opened`; another `ts_opened` is a new position and the old `unknown` record leaves with `engine_restarted`) |
| position not in the replay | stays `unknown` (it should not happen; logged) | leaves the list only with the account's link `current` and connected; until then it stays `unknown` | leaves the list, cause `engine_restarted` |
| order: `in_progress` or `done` | takes the state of its snapshots | the same | the same |
| order: `refused` | refused, with its code and message | does not occur | does not occur |
| order: `not_received` | refused, cause `not_received` | stays listed as `unknown` | leaves the list, last update `unknown`, cause `engine_restarted` |

- `not_received` in the same run is conclusive only because of the barrier and of the refusals that the engine remembers.
- When the link is lost in the middle of the replay of a new engine, both records of a position can be listed as `unknown` until a replay ends, because a link lost before `replay_done` settles nothing.
- An order that left the list is still read by its id. Positions have no reading by id today and get none here: their watchers receive the last update with its cause.
- An `unknown` cancel or modify is settled when its order ends; while the order is still working it stays `unknown`, next to the order's real price and state.
- The answer already given by a `panic_close` or a settings change is not rewritten: its caller got `unknown`. The positions, orders and settings show the result.
- **The loss is taken back** on open watches with the existing message: `{"type":"link","path":"<account>","state":...}`. For a simulated account `state`, `connected` and `ts_event` are `null`: it has no link. As today, a read gets `404` and a new watch starts with no message. The client
  core must take the frame with nulls as "no link", and not as a failed stream.

## Starting the engine again

`tickbrew serve` watches the engine it started, in one task that owns every start and stop of it. When it exits after a good start:

- it is started again with the same configuration, settings and arguments, after 1 s the first time, 5 s the second, 30 s the third, and 60 s from then on, with no limit and without asking anything (L30). Exits older than 10 minutes do not count, so an engine that worked for a while begins again at 1 s. Only exit status 2 (a configuration error) stops it, and at once;
- an exit during the first startup ends `serve`, as today;
- the log of the previous process is kept as `<engine log>.1`, mode `0600`: the cause of the exit is in it;
- nothing is sent again. The new engine does what a start by hand does: it restores its orders, reconciles with the venue, and a held stop that was crossed meanwhile follows the policy of its order;
- a child is replaced only after it was waited for, and only if nobody listens on the socket. The Gateway accepts only its own child there (the peer's process id): the lock of the socket keeps out another `serve`, not an engine started by
  hand. While a foreign engine listens there nothing is started: it is told, and looked at again every 60 s. A child that could not be created is told and tried again the same way;
- an engine that is frozen is not killed: it may be holding orders at work. It is told as a lost link;
- with `--no-spawn-engine` the Gateway only reconnects.

`engine:/` is the resource. `read` and `watch` give every authenticated user `{"path":"engine:/","state":"running|starting|stopped|external","cause","exits":[{"at","status"}],"next_start_at","can_start"}` (`cause` is optional and omitted when absent), with no path or argument of the process;
`can_start` says whether the caller may start it. `exec {"op":"start"}` starts a stopped engine and clears the count.

Starting it is an act of administration of the installation, not of trading, so it is a requirement of its own in `AccessControl`, checked before the body is read, and `execute` on an account never implies it. There is no administrator role yet: the
configuration names who may do it (`"administrators": ["alice"]`, users that exist; never written to the engine's configuration); without it nobody can, and the answer is `403`. CLI: `tickbrew engine-status` and `tickbrew engine-start`.

## Client

"Engine link lost" goes away by itself when the link comes back, without a retry by hand and without losing the arrangement, the bars or the
zoom. It is the only notice, whatever happens to the engine (frozen, starting, stopped), and the data stays marked as last known. The state of the process and its start by hand belong to the administration of the
server, not to the main canvas (L30): until it has a panel of its own they are read and done with the CLI. A record that left with
`engine_restarted` is told once ("The simulated engine restarted: 2 positions and 1 order are gone"). The bars show the gap: no candle is invented.

## Not in this feature

Resuming a netting plan across engine processes; more than one engine per Gateway; a bound on the engine's outgoing queue (unbounded today); a full administration role.

## How it is proven

With the real engine and the simulator: the link cut and restored; the engine frozen with `SIGSTOP` longer than the idle timeout, with a
submit, a cancel, a settings change and a panic close in its socket, then `SIGCONT`; the same in the middle of a netting reversal; an order that fills and a position that closes while nobody listens; the engine
killed with and without `cache_database`; more than four exits in a row, which never stop it; a configuration error, which does, and a start by operation, by an administrator and by another user; a foreign engine on the socket; the link cut in the middle of the replay; two Gateways
on one engine. Each case reads the lists, the record by id, the open watch and the engine's command log: no command appears twice. cTrader paths run against
the test venue; a demo run only with permission.
