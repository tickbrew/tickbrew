# Control of a running client

Design contract of feature `phase2-control-channel` (`odd/tasks/phase2-control-channel.md`). Status: built, tested by the maintainer and merged (#98 to #103).

An agent, a script or a test reads and drives a running `tickbrew-client` through the same named operations as the
window. The user decides which agent may do what, module by module, as with files in UNIX.

## What is final and what is temporary

The destination is the one of VISION.md: every view is an object of the Gateway at its own `scheme:/path`, as in
Plan 9 and Redox. Until the Gateway serves `workspaces:` (delivery 7 of phase 2), the client answers on a local socket.

| Part | Now | When the Gateway serves the views |
| --- | --- | --- |
| `workspaces:` names, operations and content | the ones of `docs/client-core-contract.md`; an unknown path is `forbidden` | the same; the errors of that contract |
| Modules and their `rwx` grants, agents, author of each change | this contract, enforced by the client | the same model, enforced by the Gateway |
| Transport | a Unix socket of the client | the Gateway |
| `client:`, what only a running window has (its focus, what its views show, its frame) | the client answers | the client still produces it; the Gateway carries the request |

## Turning it on

| Option of `tickbrew-client` | Effect |
| --- | --- |
| none | no socket exists |
| `--control` | opens the socket; the window shows a mark while it is open |
| `--control --control-clx` | also lets an agent with `x` on `clx` confirm the panic close, in this run only |

`--control-clx` without `--control` is a usage error. Both options are in the ordinary program.

Socket: `$XDG_RUNTIME_DIR/tickbrew/client-<pid>.sock`, mode `0600` in a directory of mode `0700`, bound as the engine
binds its own. Without `XDG_RUNTIME_DIR` the client starts without the channel and says why. The peer must have the
same system user. The socket is removed when the window closes; one left by a client that was killed is ignored.

## Permissions

Every module has three rights per agent, given only by the user:

| Right | Allows | Examples |
| --- | --- | --- |
| `r` read | `read` and `watch` | the rows of `positions`, the state of `clx` |
| `w` write | changing the state of the module itself; nothing leaves TickBrew | interval of a `chart`, arranging the `workspace`, opening or canceling `clx` |
| `x` execute | an action with an effect outside the client | confirming `clx`; later, orders and alerts |

Modules: `workspace`, `chart`, `watchlist`, `positions`, `orders`, `account`, `clx`, `session` (connection and selected
account) and `screen` (frame and accessibility tree). A module declares its operations and the right each one needs; an
operation without a declared right does not exist for an agent.

- Nothing is granted by default: a new agent has `---` everywhere, and a module added later starts at `---`.
- No right implies another one. `x` without `r` is valid.
- An operation that touches several modules needs the right on each (§ Requests).
- Rights are checked in the UI thread, against the settings of that moment, right before a request is applied and before
  each message of a watch. A request that waited in the queue has no older right.
- An agent sees only which operations it may use itself. It cannot read the settings or the rights of another agent,
  change any right, turn the channel on, or add `--control-clx`.
- A right here never widens the rights of the user in the Gateway: the panic close, and orders later, are authorized there too.

### Settings file

`$XDG_CONFIG_HOME/tickbrew/control.json` (default `~/.config`), mode `0600`. It is the only source, so the future
control panel edits these same settings and adds no other rule.

```json
{"schema":1,"agents":{"helper":{"token_sha256":"<hex>","modules":{"workspace":"rw-","chart":"rw-","clx":"r--"}}}}
```

- It must be a regular file of the user, never a link, in a directory of the user that others cannot write. Another
  owner, a wider mode, an unknown schema, key or module, a malformed right, or two agents with the same token make it
  invalid. It is never read in part: while it is invalid or missing, every request is refused, every connection is
  closed, and the window says why.
- It is read again when it changes. A revoked right closes the watches that need it; a removed agent or a new token
  closes the connections of that agent and discards its requests in the queue.
- It is written whole: a temporary file of mode `0600`, synced and renamed.

`tickbrew control` administers it: `agent add NAME` (prints once a token of 256 random bits), `agent remove NAME`, `agent list`,
`grant NAME MODULE RIGHTS` and `revoke NAME [MODULE]`. An agent gives its token in `TICKBREW_AGENT_TOKEN`, never as an argument.

`tickbrew control read PATH`, `watch PATH` and `exec PATH JSON` use a running client; with several, `--client PID` chooses.
`exec PATH -` takes one body per line of stdin and sends all of them on one connection: the panic close needs it, because its
confirmation is of the connection that opened it. `read client:/screen/frame --output FILE` writes the PNG to a new file of
mode `0600`, never over another, and prints the rest. An `exec` without an answer exits 5 and says `unknown`; it is never sent again.

### What this protects from, and what it does not

It limits an agent that uses the channel, and records it. It does not contain a hostile program that runs as the same
system user: that one can change the settings file, or start another client. Containing it needs the Gateway and an
agent that runs as another system user or in a sandbox.

## Requests

One JSON object per line, both ways. The first line is `{"hello":1,"token":"..."}`, within 5 s and only once; anything
else closes the connection. After it, each request is `{"id":n,"op":"read"|"watch"|"exec","path":"...","body":{...}}`,
answered with `{"id":n,"ok":{...}}` or `{"id":n,"error":{"code":"...","message":"..."}}`. The operation of an `exec` is
`body.op`, next to its fields. A watch has no `ok`: its first message is the present state. It sends
`{"id":n,"event":{...}}`, one for all the changes of a frame, and ends with `{"id":n,"closed":"<reason>"}` (`grant_revoked`, `view_removed`,
`workspace_changed`, `lagged`). Limits: 1 MiB per line of the agent, 16 requests and 16 watches per connection, 8 connections.

Errors: `invalid`, `forbidden`, `conflict`, `unsupported`, `rate_limited`, `unavailable`. A line that is not a request
with an `id` closes the connection, because nothing can answer it.

| Path | read (`r`) | watch | exec |
| --- | --- | --- | --- |
| `client:/` | the operations this agent may use now | no | none |
| `client:/session` | server address, user, state of the link and the engine, selected account, path and save state of the workspace | yes | `select_account`, `retry` |
| `client:/window` | focus, active tabs, active link group, theme, interval, filters, and which notice or form is open | yes | `focus_view`, `select_link_group`, `set_theme`, `set_interval`, `set_order_filter`, `set_show_closed`, `dismiss_restart_notice`, `close_symbol_search`, `close_connect_form` |
| `workspaces:/<user>/<workspace>` | the document, as in its contract | yes | `apply`, as in its contract |
| `workspaces:/<user>/<workspace>/views/<id>` | the entry of the view, as in its contract | yes | none |
| `client:/views/<id>` | what the view shows, as data: bars, quotes, rows | yes | `set_range`, `follow_latest` (charts) |
| `client:/clx` | phase, target account, results | yes | `open`, `cancel`, `confirm`, `dismiss` |
| `client:/screen/tree`, `client:/screen/frame` | accessibility tree; PNG of the window | no | none |

Rights of each operation, all `w` unless said:

| Operation | Modules |
| --- | --- |
| `apply` | `workspace`; and the kind of the view for `add_view`, `remove_view`, `set_view`, `set_live` and `bind` of a view; and the kind of every view of the group for `bind` of a group and `set_link_group` with `null` |
| `focus_view`, `select_link_group`, `set_theme`, `dismiss_restart_notice`, `close_symbol_search` | `workspace` |
| `set_interval`; `set_order_filter`; `set_show_closed` | `chart` and `workspace`, because it changes the document; `orders`; `positions` |
| `set_range`, `follow_latest` | `chart` |
| `select_account` | `session` and `workspace`: every view follows the account, as when a person selects it |
| `close_connect_form` | `session` |
| `retry` | `x` on `session`: it connects again to the same server with the token the client already has |
| `open`, `cancel`, `dismiss` | `clx` |
| `confirm` | `x` on `clx`, with `--control-clx` |
| read of `client:/`; `client:/session`; `client:/clx` | none; `r` on `session`; `r` on `clx` |
| read of `workspaces:`, the document or one view, and of `client:/window` | `r` on `workspace`: the arrangement and the settings of every view belong to it |
| read of `client:/views/<id>` | `r` on the kind of the view; a chart gives its bars and quotes, and its orders and positions are read in their own modules |
| read of `client:/screen/...` | `r` on every module: a window can show any of them, in a chart, a notice or a dialog |

- The rights of an `apply` are those of its operations in order, on a copy: a view added or linked by one counts for
  the next. One refusal refuses all, and nothing changes.
- `client:/views/<id>` says with `status` how fresh its data is. `rows` is `[]` only when there are none, known now;
  without rows and without being current it is `null`. Orders are `current` only when both of their streams are.
- A chart gives its last 500 bars, with `bars_total` and `bars_truncated`. Its watch begins with
  `"update":"snapshot"` and `bars`; then `"update":"delta"` with `bars_upserted`, the new and changed bars at the end.
  What a delta cannot tell exactly (another instrument or interval, a corrected old bar, a moved window) is a new snapshot.
- `set_range` takes `from` and `to` in nanoseconds and, like `follow_latest`, does not change the document. A range that the chart refuses
  is `invalid`; without bars it is `conflict`.
- An unknown view or link group in `focus_view` or `select_link_group` is `conflict`, and `forbidden` to an agent without
  `r` on `workspace`, who does not learn which ones exist.
- `set_window` is `unsupported` in this delivery. `set_privacy` is always `forbidden`: it belongs to the user.
- A change of a workspace that is read-only or cannot be saved is `conflict`, and nothing changes. An accepted one is
  saved with the ordinary delay; `client:/session` says whether it was, and why not.
- A path that does not exist and one without rights are the same `forbidden`.
- The token of the Gateway is never read or written here. The server address is read with `r` on `session` (it is on the
  status bar), only once it is a valid address, which cannot carry a credential, and never written: an agent cannot send the token to another server.
- `frame` and `tree` are what the user sees, unmasked. They are `forbidden` while the connect form is open, and
  `unavailable` with the window hidden or minimized, or when no frame comes within 5 s. They have no limit of 1 MiB, but a
  connection has one of them waiting at most, until it is written; a second is `rate_limited`.
- `frame` answers `width` and `height` in pixels, `pixels_per_point`, `taken_ns` and `png` in base64. `tree` answers
  `taken_ns`, `focus`, `root` and `nodes`, parents first. Each node has `id` (a decimal string), `role` (of AccessKit, in
  snake case), `name`, `value` (the text of a plain label is its value), `state` (`disabled`, `selected`, `toggled`,
  `expanded`), `bounds` in points from the top left of the window, and `children`. A tooltip is in it only while it
  is shown.
- Where the system does not tell that a window is hidden, a frame that is not drawn does. A hidden one is never painted for a picture.
- **No raw input.** The channel takes no clicks, keys or coordinates: they would reach any button and go around the
  permissions. A gesture without a named operation is a gap of the module, and is corrected there. Two have none on purpose:
  opening the connect form, which is where the person gives the token, and opening the symbol search, whose result is an `apply`.

## Panic close

- `open {"account":"..."}` names the selected account, or it is `conflict`. It needs the panic close idle. It reads the
  settings of the account and answers when the confirmation is up, also when those settings ask for none. With the
  window hidden it works the same, `confirm` included (the maintainer, 2026-12-30): the confirmation is drawn when the
  window is shown.
- Its answer carries `confirmation`: 128 random bits, for one use within 30 s, of that agent, attempt, account and
  session, written as 32 hexadecimal digits, with `account` and `expires_ns`. It is in no read, watch, frame, tree or record.
- `confirm {"account":"...","confirmation":"..."}` checks everything again right before sending: `x`, `--control-clx`,
  the account and the value. Any difference is `conflict` or `forbidden`, nothing is sent, and the confirmation closes.
  Another agent or connection changes nothing, and neither does an `invalid` body. It answers with the outcome as the window shows it, which can take 30 s.
- What a person opened, an agent can neither confirm nor cancel; the same between two agents. A person can cancel or
  confirm what an agent opened, and the dialog names the agent. A person who presses CLX always takes the place of an
  agent's confirmation.
- A tie is of the person: a `confirm` that meets a click, a key or an accessibility action in the same frame waits, once,
  until that took effect. One served between the press and the release of a click is not a tie, and goes first.
- The confirmation of an agent appears without a gesture of the person. Its button that sends is disabled for 500 ms, and
  the keyboard stays where it was; canceling works at once.
- The confirmation of an agent closes by itself after 30 s, and at once if the agent disconnects or loses the right: `w`, or
  `x` when it could confirm as it opened. An agent with `w` and no `x` may open one, for a person to confirm.
- An agent dismisses only the result of what it opened.
- After an agent selects an account, the next CLX of a person asks for confirmation, whatever the settings of the account say.
- `select_account`, `retry` and an `apply` that touches bindings are `conflict` while the panic close is not idle.
- An unknown outcome is told as unknown, and nothing is sent again.
- The record says `ok` when it closed what it had to, `unknown`, `unavailable` when nothing was sent, `conflict` when
  something stayed open, and the code of the Gateway when that refused it.

## Order and lost requests

- The socket runs outside the UI thread. Requests enter one queue, which the UI thread empties in order in
  `eframe::App::logic`: it also runs with the window hidden, when `request_repaint` asks for it. Measured on
  Wayland (niri): a hidden window answers in 0.15 to 0.19 s.
- Window and agent change the state through one function, with the author (`user` or `agent:<name>`): the panic close
  and the active tab, which go apart today, move there. The automatic save, the events of the Gateway and the
  answers of the panic close are taken in `logic` too. Where a desktop does not run it, requests end as `unavailable`.
- While the user drags or resizes a module, an `apply` or a `focus_view` is `conflict`: the drag of a person is never undone.
- A request that the UI thread has not taken within 5 s is withdrawn and answered `unavailable`: it is never applied later.
- A request that was taken and whose connection ended is applied once; its result is in the record. One still in the queue
  is discarded, and recorded as `unavailable`.

## Record

`$XDG_STATE_HOME/tickbrew/control.jsonl` (default `~/.local/state`), with the same demands on owner, mode and links as
the settings. Several clients add whole lines under a lock. Each line has time, client, agent, path, operation, rights
used and result. It has no token, no body and no content.

There is one line per connection, one per refusal and one per picture or tree given; other reads have none. An `exec` has two: `dispatched`, written before it acts, and its
outcome. It is refused if the first cannot be written within 1 s, and then that line is never written later;
`dispatched` without outcome reads as unknown. The panic close of the window never depends on the record.

Only `dispatched` is waited for. When the other lines come faster than they can be written, the lost ones are counted in
a line of their own (`"event":"lost"`, `"lost":n`); an outcome is never lost that way. A line can still be lost without a
count when the disk refuses it, or when the client ends while another program holds the record.

## Not in this feature

Agents over MCP, a conversation pane and execution with limits (delivery 6); orders; views served by the Gateway and
control from another machine (delivery 7); the panel that edits the permissions; the channel on Windows.
Adding `write` to the rights of the Gateway, which has `read` and `execute` today, is decided with `workspaces:`.
