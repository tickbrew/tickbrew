# An engine that outlives its Gateway

Design contract, step 2 of `docs/gateway-recovery.md`. Specification and log: `odd/tasks/phase2-engine-outlives.md`. What this contract does not change there or in
`docs/engine-reconnect.md` stays as it is.

## Problem

The engine ends with its Gateway. Measured on a demo account (L8 of `odd/tasks/phase2-gateway-recovery.md`), three crashes in a row left 10, 34 and 65 s without an engine: the old one takes seconds to close, holds its settings
file meanwhile, and a start that fails for it uses up one more wait. In that time nobody watches the stops that the engine holds, and without `cache_database` every simulated order and position is lost. For the same reason a frozen Gateway cannot be ended.

## Decisions of the maintainer

- A requested stop ends both, the engine in order. Only a death or a freeze of the Gateway leaves the engine alive.
- An engine without a Gateway goes on with no limit of time, and says so in its log.
- A frozen server is told at 30 s and killed at 60 s. Its engine is not touched.

## Rules

1. One engine for one state directory. The lock of its settings file, held for its whole life, is the proof: taken, an engine lives; free, none does.
2. A Gateway never starts a second engine next to a living one, and never ends one that it was not asked to stop.
3. Taking an engine back is a reconnection: the same `run_id`, reads only, nothing sent again. What a client was told as `unknown` is settled by the word of the engine, which remembers (§ An order of the previous server).
4. An engine that is not the one configured is not used.

## The engine

- `serve` starts it in a session of its own, so no signal of the terminal, of the guard or of an orphaned group reaches it. Its log is a file already.
- **Until it is ready its standard input is its lifeline, as today**: a Gateway that dies during the startup takes the engine with it, because one with no socket yet cannot be found. From the moment its socket is open, the end of that input is written
  in the log and changes nothing. A new option of the engine asks for this; `--exit-on-stdin-eof` alone keeps its meaning.
- SIGTERM and SIGINT are the orderly stop, at any moment: no order, cancel or close is sent, the cache database is closed, the socket is removed if it is its own, the settings file is freed last and by the end of the process. Limit of 10 s, as today. This does not go through the socket, which a frozen Gateway may be holding. Before the engine is ready it ends at once, without closing the cache database, as a kill does: it has received nothing, and starting again after a kill is already proven.
- `hello` gains three optional fields: `outlives`, true with the new option; `started_at`, the hour of its start in nanoseconds of the Unix epoch (not of the monotonic clock); and `config_digest`, over one canonical form, made by one function that `serve` and the engine share: the configuration as the engine reads it, the
  resolved path of its settings file, and every option of the engine that changes what it does, as parsed and with its default. The path of the socket and the log are not in it. Neither is the content of a credentials file, so a credential that changed is not noticed.
- It writes its `run_id` in its log when it starts, and `serve` writes the one it connects to.

## The Gateway

With its own locks in hand and its health socket open (`starting`, "looking for an engine"), and before it writes `engine-config.json` or rotates the log, `serve` looks for an engine. It writes that file once it knows that it goes on, also when it takes an engine back:
a later start of the engine needs it.

| What it finds | What it does |
| --- | --- |
| nobody listens, settings file free | starts one, as today |
| nobody listens, settings file taken | an engine is starting or closing: waits up to 15 s for either, then ends with `1` |
| the connection closes before `hello` | an engine that is closing: the same wait, then `1` |
| an engine with the same version and digest | takes it back |
| an engine with another version or digest, or without `outlives` | ends with `2`, says what differs (never a value of the configuration) and names `tickbrew engine-stop` |
| `busy` | somebody else is its client: the same wait, then `1` |
| no answer in 5 s | a frozen engine: `1`. It is not ended nor replaced |
| a process of another user, or whose user cannot be known | `2`; nothing is read from it |
| anything that is not a `hello` | `2`: that is not an engine |

- A user, an owner or an administrator that changed is of the Gateway only, and takes the engine back.
- **Which process.** The kernel says who listens on the socket. An engine that is not a child is held by a handle of the process and not by its number (`pidfd`, opened first and the listener asked again after): a number can be given to another process, a handle cannot. Signals go
  only through it. Where there is no such handle, the listener is asked again right before SIGTERM, and SIGKILL is never sent.
- **Its end.** It has ended when its handle says so. Without a handle: when nobody listens and the settings file is free, or when another process listens there. Its exit status cannot be known, and `engine:/` tells it as unknown. Then the rules of today apply: a new start with the usual
  waits, or `stopped` with its cause when a foreign engine listens there.
- **Stop.** SIGTERM or SIGINT to `serve`: it stops serving, sends SIGTERM to its engine and waits up to 15 s; after that it kills it, if it can prove which one it is, and says so. It ends with `0`, or with `1` naming the process that is left.
- **A failure of `serve` by itself**: before it is `ready`, a port in use for instance, it stops in order the engine it had just started and leaves alive one it took back. After that it leaves the engine alive in both cases: nobody asked it to stop.
- `tickbrew engine-stop [--runtime-dir <dir>] [--state-dir <dir>] [--engine-socket <path>]`, with the defaults of `serve`, stops in order an engine that has no Gateway. It takes the locks of `serve` and holds them to the end, so no server can start or take the engine back meanwhile; taken, a server
  runs or is frozen, and that one is to be stopped. It waits up to 15 s until nobody listens and the settings file is free, also when the engine was already closing. `0`: it ended, or there was none; `1`: a server is there, it is the engine of another client, or it did not end in time; `2`: wrong arguments. It kills nothing, and signals only what said `hello`: a frozen engine is named and left to a person.
- The health line gains `"engine_outlives": true` once its engine is one that does, and never while it says `stopping`. `--no-spawn-engine` neither takes back nor stops: it works as today and does not say it.

### An order of the previous server

A server that starts knows nothing of the commands that the previous one sent, and the replay of the engine brings only the orders at work. So a client that was told `unknown` could not learn how a filled, refused or lost order ended.

- `read` of `<account>/orders/<command_id>`, for a command that this server does not have, asks the engine with the `query_command` of today. It is a read: the same right, the same account, nothing sent to the venue. A command of another account is answered exactly as one that was not received.
- The engine answers with the state of the order: `{"order":…}` as today, and it is listed from then on as if this server had sent it.
- It answers with no order, because it refused the command or has not made the order yet: `{"command":{"command_id","state","code","message"}}`, with `state` `refused` or `in_progress`. The engine does not keep the fields of that order, so none is invented and nothing is listed.
- Not received: `404`, `{"error":{"code":"not_received","message","started_at"}}` with the `started_at` of the engine. It is conclusive only for a command sent after that moment; an older engine may have received it. An engine that did not say when it started: the field is absent and nothing is conclusive.
- An id that is not one of a command is `404` `not_found` without asking. So is one of a command that is not of an order (a cancel, a panic close, a setting).
- The engine link down, or no answer in 3 s: `503`. The command stays `unknown` for whoever asks, never "not found".

## The guard

- A server that does not answer is told at 30 s, as today. At 60 s of silence it is killed with SIGKILL and started again with the usual waits, **only if its last health line said `engine_outlives`**. Any other is told and not killed: one that has
  not opened its socket, one that froze before the guard could read a `ready` line (about half a second), one whose engine would die with it, one that was already frozen when this guard began.
- **Which process.** Its own child, not yet collected, needs no other proof than to be the one that the last health line named: its number cannot be given to another. One that it only watches is held by a handle, taken while that server answers: same user,
  and the listener asked again after the handle is open. The kill goes through that handle and asks nothing more, because the queue of a frozen socket can be full. Without a handle a watched server is not killed.
- One kill for each silence. The end of a watched server that it killed takes the usual waits, and not an immediate start.
- A server whose last line said `stopping` is never killed: it was asked to stop.
- Asked to stop, it ends with `1` when its server did not end with `0`: a process may be left.
- The silence is counted only with questions of this guard that ended without an answer, so a machine that was suspended does not count its sleep.
- Its stop, SIGTERM, still ends everything through the server. When that server is frozen the guard waits 30 s and ends with `1`, as today: it was asked to stop, not to recover.
- As the first process of a container it collects the ended processes it did not start.

## Without the guard

- systemd ends the whole group of a unit when its main process dies, so the engine needs a unit of its own. The example has `tickbrew.target` with two services that belong to it (`PartOf=`) and are not tied to each other: stopping the target stops both, and the end of one does
  not touch the other. The service of the server runs `serve --no-spawn-engine`.
- `tickbrew engine-config --config <file> --output <path>` writes the part of the engine, without users, tokens, administrators or owners, mode `0600`, replacing the file as a whole. `0` written, `1` a passing failure, `2` a wrong configuration or argument. The service of the engine runs it before each start.
- A container ends with its first process: the engine outlives the Gateway only when that process is the guard. The example changes its entry point.

## Not in this feature

The end of the machine or of the network; replacing the engine without stopping it (a new version, a new configuration); watching for a frozen engine; keeping in the Gateway what it forgets at every start today (grants given at run time, the list of
finished orders: one is read by its command, § An order of the previous server); a panel for the server in the client.

## How it is proven

With the real server and engine, and Valkey:

- the server killed with SIGKILL: back in about a second with the same `run_id`, positions, orders, and a stop held by the engine that is crossed while there is no server is sent once, by the engine;
- three crashes in a row: no wait is used up by an engine that is closing;
- killed during the startup of the engine, before and after its socket opens: never two engines, never one that cannot be found;
- killed with an order on its way: once or not at all, and the new server says which by its command: filled, at work, refused by the engine, never received;
- killed during a panic close: the engine finishes it;
- another version, another configuration, another state directory, another user list; a process that is not an engine; an engine that closes at that moment; a frozen engine; an engine busy with another client: as in the table;
- stopped with SIGTERM: the working orders stay at the venue, the cache database is closed, no process is left; the same with an engine taken back, and with one that does not end in time;
- frozen 45 s: told, not killed; frozen for good: killed at 60 s and back, with the same engine; a server without `engine_outlives`, or `stopping`: never killed; one that a new guard only watches; a health socket whose queue is full;
- the engine killed after it was taken back: started again, and nothing doubled;
- a number of process that belongs to another program by then: never signaled;
- `engine-stop` with an engine alone, one that is closing, none, a server running, a server frozen, and a server that starts at the same time;
- the two examples, run for real; and the run of L8 again on the demo account, with permission.
