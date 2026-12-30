# Recovery of the Gateway

Design contract. Specification and log: `odd/tasks/phase2-gateway-recovery.md`. The reconnection of a living Gateway to its engine is another
contract, `docs/engine-reconnect.md`.

## Problem

`tickbrew serve` starts its engine again, but nobody starts `serve`. When it dies, its engine ends with it (its standard input closes), and both stay down. When it freezes, nobody notices. And whoever would start it again cannot know enough:

- it ends with status `2` for a wrong argument and `1` for everything else, so a wrong configuration file looks like a port in use;
- a new engine that starts while the previous one is still closing (up to 10 s) finds the settings file locked and ends with `2`, as if the configuration were wrong;
- it opens its port only after the first replay of the engine, which can take up to 180 s, so "still starting" looks like "dead".

## Two steps

1. **This feature.** A Gateway that died is started again, with its engine. A frozen one is told and **not killed**: its engine is still working, and ending it could lose what only the engine keeps. Without
   `cache_database` that is the held stops and every simulated order and position.
2. **Later, its own design.** The engine outlives the Gateway and the next one takes it back. Only then is a frozen Gateway killed and started again
   ([`engine-outlives-gateway.md`](engine-outlives-gateway.md)). § The guard below is as it is with that second step.

## The contract of a server that can be watched

`serve` fulfils it whoever watches: the guard below, systemd, launchd, a container or a module of somebody else. The kernel knows nothing about who watches it.

### Exit status

| Status | Meaning | What a watcher does |
| --- | --- | --- |
| `0` | it was asked to stop (SIGTERM, SIGINT) | nothing |
| `2` | it cannot work until a person changes something: arguments, configuration file, directories, or an engine that ended with `2` during the startup | nothing; it tells it |
| any other, or a signal | anything else: port or directory in use, engine that failed or did not answer, a crash | start it again |

- `serve` ends with `2` when its engine ended with `2` at any point of the startup, `confirm_started` included.
- The engine ends with `1`, and not `2`, when another process holds its settings file: that passes by itself. It also attends the end of its standard input from the first moment, so an engine whose `serve` died during the
  startup ends and does not hold that lock. While it reads its own files it ends after that read: a file that never answers (a pipe given as a script) holds it, and with it the lock, until it does.
- `--health-socket` on something that is not a socket, in a directory that does not exist, or on the socket of the engine, is `2`. Somebody listening there, or its lock taken, is `1`.

A doubtful case is "any other": trying again in vain costs little, and stopping wrongly leaves the user without a server.

### Health

A Unix socket, `--health-socket <path>`, by default `<runtime-dir>/health.sock`, mode `0600`. It is opened once the configuration and the directories are known to be good, and right before the engine is looked for or started, so a run that
ends with `2` for them never says `starting`. One that ends with `2` for what is found later, in the engine or its log, can have said it. To each connection it writes one line and closes:

    {"state":"starting","pid":4242,"since":1767000000000000000,"doing":"waiting for the engine"}

- `state`: `starting`, `ready` (the port is open) or `stopping`. `since`: when it entered that state, integer nanoseconds. `doing` is optional, for people, and carries no path, user, account or argument.
- It is answered by the same runtime that serves the requests: when that is frozen, there is no answer. That is the whole test of life.
- `ready` speaks of the Gateway and not of its engine: a server whose engine is starting again is `ready`. The engine has its own resource, `engine:/`.
- `engine_outlives`: `true`, and there only while the engine of this server is `running` and would go on if the server died or froze, so that one started again takes it back; never while `stopping`, and absent otherwise (see [engine-outlives-gateway.md](engine-outlives-gateway.md)).
- It reads nothing from the connection, gives no control and is not part of the namespace: it is of the process, for its own user. A client that does not read never holds up the server: the line is
  written without waiting, and the connection is closed.
- Whoever serves it holds `<path>.lock` for its whole life, also with `--no-spawn-engine`, which takes no other lock (when that file is the `serve.lock` it already holds, that one is enough). Only with the lock in hand is an old socket replaced, and
  only if nobody listens: the question has a time limit, and "no answer" counts as somebody. On a stop it is removed only if it is still its own.

`tickbrew health [--runtime-dir <dir>] [--health-socket <path>]` prints that line, with the same defaults as `serve`. A container uses it as its check.

| Status | Meaning |
| --- | --- |
| `0` | `ready` |
| `1` | what answered is not a health line, which is not printed, or the connection failed for another reason, such as a permission |
| `2` | wrong arguments |
| `3` | `starting` or `stopping` |
| `4` | nobody listens |
| `5` | somebody listens and does not answer within 5 s, the connection included |

## The guard

`tickbrew guard [--runtime-dir <dir>] [--health-socket <path>] [-- <arguments of serve>]`: a small process that keeps one server running. It is a module: nothing depends on it, and `tickbrew serve` alone works as today.

- It runs `tickbrew serve` with those two options, always written out, and the arguments. Either of the two after `--` is refused with `2`, naming the place where it goes: otherwise the guard and the server could look at different sockets. (The value of
  an `--engine-arg` is not looked at.) The server writes on the standard output and error of the guard: no pipe is between them.
- **One guard.** It holds `<health-socket>.guard.lock`; a second one says so and ends with `1`. When the path is the default one, the guard first creates the private runtime directory as `serve` does; a path that was given in a directory
  that does not exist is `2`.
- **Its own session.** The server is started in a session, and so in a process group, of its own. Ctrl-C in the terminal reaches only the guard: otherwise it would reach the engine behind a frozen server and end it. A group alone is
  not enough: when the guard goes away while the server is frozen, that group is orphaned with a stopped process and the kernel sends it SIGHUP, which ends the server and its engine.
- **It ended.** `0`: the guard ends with `0`. `2`: it says why it stops and ends with `2`. Anything else: it starts it again after 1, 5 and 30 s, and then every 60 s with no limit; ends older than 10 minutes do not count. The same waits as the
  engine: both share only the calculation of the wait. This holds from the first start: at boot a dependency can be late. The end is attended at any moment, also while a health question is open.
- **It does not answer.** After a start of its own it asks for the health every 500 ms until it reads the first `ready` line of that server (a question that ran into its limit still waits 5 s); from then on, and for a watched server, it asks every 5 s, counted from the start of the question, with 5 s as the limit of the whole question. After 30 s without an answer it says so once, and once more when the answers return. The line ends
  with `it is not killed`, or says that the server is killed after 60 s without an answer. A server of its own that is alive and has not opened the socket after 30 s is told the same way. `starting` has no limit here: the server has its own.
  Those 30 s are counted from one question to the next, each step for 5 s at most: a guard or a machine that was suspended tells no silence that did not happen.
- **Frozen.** At 60 s of silence it kills the server with SIGKILL, once for each silence, **only if its last health line said `engine_outlives`** and was not `stopping`: its engine goes on, and the next server takes it back. It says which
  process, after how long and that its engine goes on; or that the process had ended, or that it could not be killed. Every other one is told and not killed: one that has not opened its socket, one that froze before the guard could read a `ready` line (about half a second), one whose engine would die with it, one that
  was already frozen when this guard began.
  - The silence that kills is counted by the questions of this guard that ran into their time limit (a connection taken and not answered, or a full queue), each for 5 s at most: a guard or a machine that was suspended for minutes counts
    one question and not those minutes. An invalid line, a connection error or nobody listening is told and kills nothing. A valid line ends the count.
  - **Which process.** Its own server, not yet collected, has to be the one that the last health line named. One that it only watches is held by a handle of the process (`pidfd`), taken while that server answered: same user, and the
    listener asked again once the handle is open. The kill goes through that handle and asks nothing more. Without a handle a watched server is not killed. The engine is never signaled.
    The handle is let go when nobody listens, when the guard starts a server of its own, and when a valid line comes and the process held has ended: another process may have its number.
  - The end of a server of its own that it killed is like any other end. When nobody listens where a watched one that it killed was, it waits as after any end, and counts it, instead of starting one at once.
- **A server already there.** Before every start, the first included, it asks whether somebody listens. If so, it starts nothing, frozen or not: it says so and watches it. When nobody listens there any more, that server is gone and the guard starts its
  own. So a guard that died and came back takes its server again, which kept working meanwhile, and one that loses a race with a server started by hand watches the winner. The status with which a server it only watched ended cannot be known: it is
  started again. Whoever wants everything stopped stops the guard first.
- **Its own stop.** SIGTERM or SIGINT: it passes SIGTERM to the server it started, waits for its end and ends with `0` when that end is status `0`. Any other end is `1`, saying that an engine may be left and that `tickbrew engine-stop` ends it.
  After 30 s without that end, or with a second signal, it ends with `1` and says the process id that is left: it does not kill it, frozen or not, because it was asked to stop. A frozen server attends that SIGTERM when it wakes up.
  A server it only watches is left running, it says so, and ends with `0`.
  With no server (a wait, or the question before a start) it ends with `0`, unless the last server that spoke of its engine said `engine_outlives` and did not end by a stop: that engine is alive, so it ends with `1` with the same words.
- **First process of a container.** When its process number is 1 it collects the ended processes that it did not start, which are given to it; the end of its own server is taken as always. With any other number it collects nothing of
  others.
- **Its own death** does not touch the server.
- It never speaks to the Gateway or to the engine, holds no token and sends nothing. What a client had sent before the end and was not answered is unknown to that client, and stays so until it reads the records again.

### Without the guard

- systemd ends every process of a unit when its main one dies, so the engine has a unit of its own. The example is [`tickbrew.target`](../examples/systemd/tickbrew.target) (it says how to install it, start, stop, read the log and change the configuration) with
  [`tickbrew-engine.service`](../examples/systemd/tickbrew-engine.service) and [`tickbrew-server.service`](../examples/systemd/tickbrew-server.service). Both are `PartOf=` the target and nothing else ties them: stopping the target stops both, and the end of one does not touch the other. The service of the server runs
  `serve --no-spawn-engine`; the one of the engine runs `tickbrew engine-config` before each start and then `tickbrew engine`.
- Each has `Restart=on-failure`, `RestartPreventExitStatus=2`, `RestartSec=5`, `KillMode=mixed`, `StartLimitIntervalSec=0`, and `RestartForceExitStatus=SIGHUP`, because systemd counts that signal as a clean end. `RestartPreventExitStatus=` is about the main process only: a configuration that `engine-config` refuses
  is tried again every 5 s, and no engine starts until it is fixed. systemd neither ends nor reports a frozen server: only the guard does.
- A new engine configuration needs the engine started again: what it keeps only in memory is lost with it, unless `cache_database` is configured.
- A container ends with its first process, so the engine outlives the Gateway only when that process is the guard: the example's entry point runs it (see [`examples/container/Containerfile`](../examples/container/Containerfile)). A stop of the container has to wait for the guard (`podman stop --time 40` or more).
  Its restart policy covers the guard itself, with `tickbrew health` as its check. A container policy does not tell status `2` apart, and podman does not wait between tries.

## Not in this feature

A watcher on another machine; installing the guard as a service of the system (that belongs to the installation interview); its state in the client (that belongs to the panel of the server). Watching for a frozen engine is not there either.

## How it is proven

With the real server and engine:

- killed with SIGKILL: it comes back with another process that takes back the same engine, a client that was open recovers by itself, and no command appears twice in the log of the engine;
- the same while the old engine is still closing: the new one waits its turn by tries, and the guard never stops with `2`;
- a configuration file that is wrong and an engine that ends with `2` at the start: the guard stops with `2`; a port in use: it tries again, and starts when the port is free;
- the health says `starting` while the engine does not answer and the port is closed, then `ready`, and after SIGTERM `stopping` or nobody;
- frozen with SIGSTOP for 45 s and then SIGCONT: told once, nothing killed, the same server, the engine alive and the held stop still held;
- frozen for good, a server of the guard and one that it only watches: killed at about 60 s, a new server takes back the same engine (process and `run_id`), and its working order is still there;
- frozen before the guard began: told, never killed;
- with small processes and short times: the handle of a watched server is taken while it answers and the kill goes through it, also with the queue of its socket full; without that handle nothing is killed;
- as process 1 of its own process namespace (`unshare`; the test says so when the machine does not allow it) it collects what it did not start and still sees the end of its server; with another number it collects nothing;
- frozen and then Ctrl-C to the group of the guard: the engine does not receive it and goes on; the guard ends with `1` after its limit and kills nothing; the server ends, with its engine, when it wakes up, because that stop was asked for;
- the guard killed with SIGKILL: the server goes on, a second guard watches it, and starts another when it ends; the same when that server is frozen at the start of the guard;
- two guards at once, and a server started by hand during a wait: one server, one guard, no endless tries;
- SIGTERM to the guard while the server runs, starts and during a wait with no engine left: status `0`, no process is left;
- a client that connects to the health socket and never reads does not delay the server.
