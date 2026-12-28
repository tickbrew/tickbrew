# Reconnection of the Gateway to its engine

Status: design, before its cross review. Source: L37 and L38 of `odd/tasks/phase2-client.md`; decisions of the maintainer in L2 of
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
| `replay_done` (new) | `{"v":1,"type":"replay_done"}`, after the last replayed line of every connection and before any live line |
| `position_event` | replayed for simulated accounts too, as for cTrader ones today |
| `query_command` (new, Gateway → engine) | `{"command_id","account"}`: what the engine knows of that command. Read only, answered from memory |
| `command_status` (new, engine → Gateway) | after the `order_snapshot` lines of each order of that command, closed ones included: `known: true` or `known: false` |
| `submit_order`, `modify_order`, `close_position`, `keep_side`, `panic_close` | new `expires_at` (integer nanoseconds, the clock of the host: the socket is local) |
| `error` | new code `expired`: the command was not started because `expires_at` had passed |

- `order_snapshot` may carry a terminal status, only as an answer to `query_command`.
- A finished netting intent is dropped from the engine's memory (`node.rs`, `intents.retain`), but its orders stay in the registry and in
  NautilusTrader's cache. The answer is the snapshot of each leg; the Gateway groups them under the command as it does after a restart.
- **Where `expires_at` is checked:** by the node, immediately before it starts the command, and not only when the line is read: the process
  can freeze between both. A command that started is not stopped by it: a netting plan or a panic close under way ends as today.
- `cancel_order` and `cancel_external_order` never expire: a late cancel opens no risk.
- `expires_at` is the instant at which the Gateway would show the command as `unknown` (`order_deadline`; for `panic_close`, its reply deadline).

## Gateway

One task owns the link for the life of the Gateway: connect, `hello`, replay, live, lost, and again. It replaces the one-time call and the
separate loop for a mismatch, and retries every 500 ms. A `busy` answer or a silent `hello` is one more failed attempt.

| State | Commands | `<account>/link` |
| --- | --- | --- |
| lost or connecting | `503 engine_unavailable` | `unknown` |
| replaying | `503 engine_unavailable` | `unknown` |
| live | accepted | what the engine reports; none for a simulated account |

At `replay_done`, in this order: positions, virtual positions and external orders are settled; commands are accepted; the links are published; then one `query_command` is sent
for each command that is still `unknown`. A panic close never waits for those queries. A link lost before `replay_done` settles nothing.

**What an absence means**

| Record `unknown` and not replayed | Same `run_id` | New `run_id`, cTrader | New `run_id`, simulated |
| --- | --- | --- | --- |
| position | closed: the replay carries its closing event | not open at the venue (the engine reconciles before it opens its socket): leaves the list, last update `unknown` | leaves the list, last update `unknown`, cause `engine_restarted` |
| order, `known: true` | takes the state of its snapshots | the same | the same (with `cache_database`) |
| order, `known: false` | never reached the engine: `refused`, cause `not_received` | stays listed as `unknown` | leaves the list, last update `unknown`, cause `engine_restarted` |

- `known: false` in the same run is conclusive: the engine serves one connection at a time, so it has read or dropped every line of the
  old one before it accepts the new one.
- A record that left a list is still read by its id.
- The answer already given by a `panic_close` or a settings change is not rewritten: its caller got `unknown`. The positions, orders and settings show the result.
- **The loss is taken back** on open watches: a simulated account publishes `link_update` with `"link": null`; the other accounts publish the link that the engine reported.

## Starting the engine again

`tickbrew serve` watches the engine it started. When it exits:

- it is started again after 1 s, 5 s and 30 s, with the same configuration, settings and arguments. The third exit within 10 minutes stops it;
- the log of the previous process is kept (`engine.log.1`): the cause of the exit is in it;
- nothing is sent again. The new engine does what a start by hand does: it restores its orders, reconciles with the venue, and a held stop
  that was crossed meanwhile follows the policy of its order;
- a child is replaced only after it was waited for, and the lock of the socket is held all the time, so two engines never run at once;
- an engine that is frozen is not killed: it may be holding orders at work. It is told as a lost link;
- with `--no-spawn-engine` the Gateway only reconnects.

`engine:/` is the resource: `read` and `watch` give `{"state":"running|starting|stopped|external","exits":[{"at","status"}],"next_start_at"}` to every
authenticated user, with no path or argument of the process. `exec {"op":"start"}` starts a stopped engine and clears the count; it is an act of
administration of the installation, not of trading. There is no administrator role yet: the configuration names who may do it (`"administrators": ["alice"]`); without
it nobody can, and the answer is `403`. CLI: `tickbrew engine-status` and `tickbrew engine-start`.

## Client

"Engine link lost" goes away by itself when the link comes back, without a retry by hand and without losing the arrangement, the bars or the
zoom. While the engine is stopped the bar says "Engine stopped" and, for an administrator, offers "Start engine". A record that left with
`engine_restarted` is told once ("The simulated engine restarted: 2 positions and 1 order are gone"). The bars show the gap: no candle is invented.

## Not in this feature

Resuming a netting plan across engine processes; more than one engine per Gateway; a bound on the engine's outgoing queue (unbounded today); a full administration role.

## How it is proven

With the real engine and the simulator: the link cut and restored; the engine frozen with `SIGSTOP` longer than the idle timeout, with a
submit, a cancel and a panic close in its socket, then `SIGCONT`; an order that fills and a position that closes while nobody listens; the engine
killed with and without `cache_database`; three exits in a row and a start by operation; the link cut in the middle of the replay; two Gateways
on one engine. Each case reads the lists, the record by id, the open watch and the engine's command log: no command appears twice. cTrader paths run against
the test venue; a demo run only with permission.
