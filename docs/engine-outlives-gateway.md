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
3. Taking an engine back is a reconnection: the same `run_id`, reads only, nothing sent again. An `unknown` record is settled by the engine, which remembers.
4. An engine that is not the one configured is not used.

## The engine

- `serve` starts it in a session of its own, so no signal of the terminal, of the guard or of an orphaned group reaches it. Its log is a file already.
- **Until it is ready its standard input is its lifeline, as today**: a Gateway that dies during the startup takes the engine with it, because one with no socket yet cannot be found. From the moment its socket is open, the end of that input is written
  in the log and changes nothing. A new option of the engine asks for this; `--exit-on-stdin-eof` alone keeps its meaning.
- SIGTERM and SIGINT are the orderly stop, at any moment: no order, cancel or close is sent, the cache database is closed, the socket is removed if it is its own, the settings file is freed last. Limit of 10 s, as today. This does not go through the socket, which a frozen Gateway may be holding.
- `hello` gains two optional fields: `config_digest`, over the part of the configuration that the engine reads and the extra arguments of the engine, and `outlives`, true with the new option. The digest never covers the content of a credentials file, and
  so a credential that changed is not noticed.

## The Gateway

With its own locks in hand, and before it writes `engine-config.json` or rotates the log, `serve` looks for an engine:

| What it finds | What it does |
| --- | --- |
| nobody listens, settings file free | starts one, as today |
| nobody listens, settings file taken | an engine is starting or closing: waits up to 15 s for either, then ends with `1` |
| an engine with the same version and digest | takes it back |
| an engine with another version or digest, or without `outlives` | ends with `2`, says what differs (never a value of the configuration) and names `tickbrew engine-stop` |
| `busy` | somebody else is its client: the same wait, then `1` |
| no answer | a frozen engine: `1`. It is not ended nor replaced |

- A user, an owner or an administrator that changed is of the Gateway only, and takes the engine back.
- The process at the other end of the socket, asked to the kernel, must be of the same user. Its id replaces that of the child in the checks of today.
- An engine taken back is not a child, so its exit status cannot be known. It has ended when its socket is closed and its settings file is free; then it is started again with the waits of today, and `engine:/` tells the status of that end as unknown.
- **Stop.** SIGTERM or SIGINT to `serve`: it stops serving, sends SIGTERM to its engine and waits up to 15 s; after that it kills it and says so. It ends with `0`. A failure of `serve` by itself, such as a port in use, leaves an engine it took back alive, and
  stops one that it had just started.
- `tickbrew engine-stop [--runtime-dir <dir>] [--engine-socket <path>]` stops in order an engine that has no Gateway: `0` when it ended or there was none, `1` when it did not end in 15 s or a server is running (that one is stopped instead). It kills nothing.
- The health line gains `"engine_outlives": true` once its engine is one that does. `--no-spawn-engine` neither takes back nor stops: it works as today and does not say it.

## The guard

- A server that does not answer is told at 30 s, as today. At 60 s of silence it is killed with SIGKILL and started again with the usual waits, **only if its last health line said `engine_outlives`**. Any other is told and not killed: one that has
  not opened its socket, one whose engine would die with it, one that was already frozen when this guard began.
- The process is the one that listens on the health socket, asked to the kernel right before the signal, and the same that the last health line named. If they differ, nothing is killed.
- The silence is counted only with questions of this guard that ended without an answer, so a machine that was suspended does not count its sleep.
- Its stop, SIGTERM, still ends everything through the server. When that server is frozen the guard waits 30 s and ends with `1`, as today: it was asked to stop, not to recover.
- As the first process of a container it collects the ended processes it did not start.

## Without the guard

- systemd ends the whole group of a unit when its main process dies, so the engine needs a unit of its own: the example has two, the engine and `serve --no-spawn-engine`. The configuration of the engine is then written by a command, not by hand.
- A container ends with its first process: the engine outlives the Gateway only when that process is the guard. The example changes its entry point.

## Not in this feature

The end of the machine or of the network; replacing the engine without stopping it (a new version, a new configuration); watching for a frozen engine; keeping in the Gateway what it forgets at every start today (grants given at run time, the history of
finished orders); a panel for the server in the client.

## How it is proven

With the real server and engine, and Valkey:

- the server killed with SIGKILL: back in about a second with the same `run_id`, positions, orders, and a stop held by the engine that is crossed while there is no server is sent once, by the engine;
- three crashes in a row: no wait is used up by an engine that is closing;
- killed during the startup of the engine, before and after its socket opens: never two engines, never one that cannot be found;
- killed with an order on its way: once or not at all, and its record leaves `unknown` by the word of the same engine;
- killed during a panic close: the engine finishes it;
- another version, another configuration, another user list; a frozen engine; an engine busy with another client: as in the table;
- stopped with SIGTERM: the working orders stay at the venue, the cache database is closed, no process is left; the same with an engine taken back, and with one that does not end in time;
- frozen 45 s: told, not killed; frozen for good: killed at 60 s and back, with the same engine; a server without `engine_outlives`: never killed;
- the engine killed after it was taken back: started again, and nothing doubled;
- `engine-stop` with an engine alone, with none and with a server running;
- the two examples, run for real; and the run of L8 again on the demo account, with permission.
