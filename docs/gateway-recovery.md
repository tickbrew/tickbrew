# Recovery of the Gateway

Design contract. Specification and log: `odd/tasks/phase2-gateway-recovery.md`. The reconnection of a living Gateway to its engine is another
contract, `docs/engine-reconnect.md`.

## Problem

`tickbrew serve` starts its engine again, but nobody starts `serve`. When it dies, its engine ends with it (its standard input closes), and both stay down. When it freezes, nobody notices. And whoever would start it again cannot know enough:

- it ends with status `2` for a wrong argument and `1` for everything else, so a wrong configuration file looks like a port in use;
- it opens its port only after the first replay of the engine, which can take up to 180 s, so "still starting" looks like "dead".

## Two steps

1. **This feature.** A Gateway that died is started again, with its engine. A frozen one is told and **not killed**: its engine is still working, and ending it could lose what only the engine keeps. Without
   `cache_database` that is the held stops and every simulated order and position.
2. **Later, its own design.** The engine outlives the Gateway and the next one takes it back. Only then is a frozen Gateway killed and started again.

## The contract of a server that can be watched

`serve` fulfils it whoever watches: the guard below, systemd, launchd, a container or a module of somebody else. The kernel knows nothing about who watches it.

### Exit status

| Status | Meaning | What a watcher does |
| --- | --- | --- |
| `0` | it was asked to stop (SIGTERM, SIGINT) | nothing |
| `2` | it cannot work until a person changes something: arguments, configuration file, directories, or an engine that ended with `2` during the startup | nothing; it tells it |
| any other, or a signal | anything else: port or directory in use, engine that failed or did not answer, a crash | start it again |

A doubtful case is "any other": trying again in vain costs little, and stopping wrongly leaves the user without a server.

### Health

A Unix socket, `--health-socket <path>`, by default `<runtime-dir>/health.sock`, mode `0600`. It is opened first of all, after the arguments are read and the directory is locked, and before the engine is started. To each connection it writes
one line and closes:

    {"state":"starting","pid":4242,"since":1767000000000000000,"doing":"waiting for the engine"}

- `state`: `starting`, `ready` (the port is open) or `stopping`. `since`: when it entered that state, integer nanoseconds. `doing` is optional, for people, and carries no path, user, account or argument.
- It is answered by the same runtime that serves the requests: when that is frozen, there is no answer. That is the whole test of life.
- `ready` speaks of the Gateway and not of its engine: a server whose engine is starting again is `ready`. The engine has its own resource, `engine:/`.
- It reads nothing from the connection, gives no control and is not part of the namespace: it is of the process, for its own user. A client that does not read never holds up the server.
- A path where somebody listens is never taken away: `serve` says so and ends with `1`. A socket nobody listens on is replaced. On a stop it is removed only if it is still its own.

`tickbrew health [--health-socket <path>]` prints that line. Its status is `0` for `ready`, `3` for `starting` or `stopping`, `4` when nobody listens and `5` when nobody answers within 5 s. A container uses it as its check.

## The guard

`tickbrew guard [--health-socket <path>] [-- <arguments of serve>]`: a small process that keeps one server running. It is a module: nothing depends on it, and `tickbrew serve` alone works as today.

- It runs `tickbrew serve --health-socket <path> <arguments>` with the same program, does not interpret those arguments, and lets the server write on its own standard output and error.
- **It ended.** `0`: the guard ends with `0`. `2`: it says why it stops and ends with `2`. Anything else: it starts it again after 1, 5 and 30 s, and then every 60 s with no limit; ends older than 10 minutes do not count. The same waits as the
  engine, and one implementation for both. This holds from the first start: at boot a dependency can be late.
- **It does not answer.** It asks for the health every 5 s and waits 5 s for the answer. After 30 s without one it says so once, and once more when the answers return. It kills nothing (step 1). `starting` has no limit here: the server has its own.
- **A server already there.** If at the start somebody answers on the health socket, the guard starts nothing: it says so, watches it, and starts its own when that one is gone. So a guard that died and came back takes its server again, which kept
  working meanwhile.
- **Its own stop.** SIGTERM or SIGINT: it passes SIGTERM to the server it started, waits for its end and ends with `0`, also during a wait. A second signal ends the guard without waiting. A server it only watches is left running, and it says so.
- **Its own death** does not touch the server: the guard holds no pipe the server needs.
- It never speaks to the Gateway or to the engine, holds no token and sends nothing. What a client had sent before the end and was not answered is unknown to that client, and stays so until it reads the records again.

### Without the guard

- systemd: `Restart=on-failure`, `RestartPreventExitStatus=2`, `RestartSec=5`, `KillMode=mixed`.
- A container: its restart policy, and `tickbrew health` as its check.

## Not in this feature

An engine that outlives its Gateway; killing a frozen server; a watcher on another machine; installing the guard as a service of the system (that belongs to the installation interview); its state in the client (that belongs to the panel of the server).

## How it is proven

With the real server and engine:

- killed with SIGKILL: it comes back with another process and a new engine, a client that was open recovers by itself, and no command appears twice in the log of the engine;
- a configuration file that is wrong and an engine that ends with `2` at the start: the guard stops with `2`; a port in use: it tries again, and starts when the port is free;
- the health says `starting` while the engine does not answer and the port is closed, then `ready`, and after SIGTERM `stopping` or nobody;
- frozen with SIGSTOP longer than 30 s and then SIGCONT: told once, nothing killed, the engine alive and the held stop still held;
- the guard killed with SIGKILL: the server goes on, a second guard watches it, and starts another when it ends;
- SIGTERM to the guard while the server runs, starts and during a wait: no process is left;
- a client that connects to the health socket and never reads does not delay the server.
