# Control of a running client

Design contract of feature `phase2-control-channel` (`odd/tasks/phase2-control-channel.md`). Status: proposed, not built.

An agent, a script or a test reads and drives a running `tickbrew-client` through the same named operations as the
window. The user decides which agent may do what, module by module, as with files in UNIX.

## What is final and what is temporary

The destination is the one of VISION.md: every view is an object of the Gateway at its own `scheme:/path`, as in
Plan 9 and Redox. Until the Gateway serves `workspaces:` (delivery 7 of phase 2), the client answers on a local socket.

| Part | Now | When the Gateway serves the views |
| --- | --- | --- |
| Names, operations, errors | the ones of `docs/client-core-contract.md` | the same |
| Modules and their `rwx` grants, agents, author of each change | this contract, enforced by the client | the same model, enforced by the Gateway |
| Transport | a Unix socket of the client | the Gateway |
| What only a screen has (its frame, its accessibility tree, the focus) | the client answers | the client still produces it; the Gateway carries the request |

## Turning it on

| Option of `tickbrew-client` | Effect |
| --- | --- |
| none | no socket exists |
| `--control` | opens the socket; the window shows a mark while it is open |
| `--control --control-clx` | also lets an agent with `x` on `clx` confirm the panic close, in this run only |

`--control-clx` without `--control` is a usage error. Both options are in the ordinary program.

Socket: `$XDG_RUNTIME_DIR/tickbrew/client-<pid>.sock`, mode `0600` in a directory of mode `0700`, bound as the engine
binds its own. Without `XDG_RUNTIME_DIR` the client starts without the channel and says why. The peer must have the
same system user. The socket is removed at the end; a stale one is never followed.

## Permissions

Every module has three rights per agent, given only by the user:

| Right | Allows | Examples |
| --- | --- | --- |
| `r` read | `read` and `watch` | the rows of `positions`, the state of `clx` |
| `w` write | changing the state of the module itself; nothing leaves TickBrew | interval of a `chart`, arranging the `workspace`, opening or canceling `clx` |
| `x` execute | an action with an effect outside the client | confirming `clx`; later, orders and alerts |

Modules: `workspace`, `chart`, `watchlist`, `positions`, `orders`, `account`, `clx`, `session` (connection state and
selected account) and `screen` (frame and accessibility tree). A module declares its operations and the right each one
needs; an operation without a declared right does not exist for an agent.

- Nothing is granted by default: a new agent has `---` everywhere, and a module added later starts at `---`.
- No right implies another one. `x` without `r` is valid.
- An operation that touches several modules needs the right on each. `screen` shows all of them, so its frame and its
  tree need `r` on `screen` and on every module that is visible at that moment.
- An agent cannot read or change permissions, turn the channel on, or add `--control-clx`.
- A right here never widens the rights of the user in the Gateway: orders and the panic close are authorized there too.

### Settings file

`$XDG_CONFIG_HOME/tickbrew/control.json` (default `~/.config`), mode `0600`. It is the only source, so the future
control panel edits these same settings and adds no other rule.

```json
{"schema":1,"agents":{"helper":{"token_sha256":"<hex>","modules":{"workspace":"rw-","chart":"rw-","clx":"r--"}}}}
```

- Another owner, a wider mode, an unknown schema, an unknown key or a malformed right: every request is refused and
  the window says so. It is never read in part.
- It is read again when it changes: a revoked right applies to the next request and closes the watches that need it.

`tickbrew control` administers it: `agent add NAME` (prints the token once), `agent remove NAME`, `agent list`,
`grant NAME MODULE RIGHTS` and `revoke NAME [MODULE]`. An agent gives its token in `TICKBREW_AGENT_TOKEN`, never as an argument.

### What this protects from, and what it does not

It limits an agent that uses the channel, and records it. It does not contain a hostile program that runs as the same
system user: that one can change the settings file, or start another client. Containing it needs the Gateway and an
agent that runs as another system user or in a sandbox.

## Requests

One JSON object per line, both ways. The first line is `{"hello":1,"token":"..."}`. After it, each request is
`{"id":n,"op":"read"|"watch"|"exec","path":"...","body":{...}}`, answered with `{"id":n,"ok":{...}}` or
`{"id":n,"error":{"code":"...","message":"..."}}`. A line has at most 1 MiB, a connection at most 16 requests in flight.

| Path | Module | read and watch | exec |
| --- | --- | --- | --- |
| `workspaces:/<user>/<workspace>` | `workspace` | the document | `apply` with the ops of the contract |
| `workspaces:/<user>/<workspace>/views/<id>` | the kind of the view | what the view shows, as data | the view's own settings |
| `client:/session` | `session` | server, user, link and engine state, selected account | `select_account`, `retry` |
| `client:/clx` | `clx` | phase, target account, last results | `open`, `cancel` (`w`); `confirm` (`x`) |
| `client:/screen/tree`, `client:/screen/frame` | `screen` | accessibility tree; PNG of the window | nothing |
| `client:/` | none | the operations this agent may use now | nothing |

- `apply` needs `w` on `workspace`, and `w` on the kind of the view for `set_view`, `set_live` and `bind`.
- A path that does not exist and one without rights are the same `forbidden`.
- The server address and the token of the Gateway are never read or written here.
- **No raw input.** The channel takes no clicks, keys or coordinates: they would reach any button and go around the
  permissions. A gesture without a named operation is a gap of the module, and is corrected there.

## Panic close

- `open` by an agent always stops at the confirmation, also when the settings of the account ask for none. The answer
  names the account and carries a `confirmation` value of that attempt.
- `confirm` needs `x` on `clx`, `--control-clx`, and that `confirmation`. A value of another attempt, account or
  session is `conflict`, and nothing is sent.
- The confirmation is on the screen as if a person had opened it, with the name of the agent; the person can cancel it.
- An unknown outcome is told as unknown, and nothing is sent again.

## Order and lost requests

- The socket runs outside the UI thread. Requests enter one queue and are applied by the UI thread, in order, between
  frames, through the function the window uses. The author is `user` or `agent:<name>`.
- A request that the UI thread has not taken within 5 s is withdrawn and answered `unavailable`: it is never applied later.
- A request that was taken and whose connection ended is applied once; its result is in the record.
- A window that is hidden or minimized must still answer; the operation wakes the UI.

## Record

`$XDG_STATE_HOME/tickbrew/control.jsonl` (default `~/.local/state`), mode `0600`: one line per `exec`, per refusal and
per connection, with time, agent, path, operation, right used and result. It has no token, and no content of a
`read`. An `exec` that cannot be recorded is refused; the panic close included, which stays available in the window.

## Not in this feature

Agents over MCP, a conversation pane and execution with limits (delivery 6); orders; views served by the Gateway and
control from another machine (delivery 7); the panel that edits the permissions; the channel on Windows.
Adding `write` to the rights of the Gateway, which has `read` and `execute` today, is decided with `workspaces:`.
