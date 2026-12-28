# tickbrew-client-core contract

Status: contract for feature `phase0-contracts` (S2-S7). Owner: architect. The first delivery of phase 2
(`odd/tasks/phase2-client.md`) builds in `tickbrew-client-core` and `tickbrew-client` the transport lanes for quotes
and account data, the workspace document in a local file, and the custody and outcome labels of the orders table.
Not built yet: the `workspaces:` scheme with its rights and concurrent edits, privacy masking, `trades` and `depth`,
the order book, and trading intents from the chart. Behaviors that phase 1 had to verify are marked **open**.

`tickbrew-client-core` is the client's egui-free core (VISION § Client decision): the Gateway transport, the reactive
stores (market data, order book, orders, positions, portfolio), the workspace document, and the translation of chart
gestures into trading intents. It does not depend on egui. A thin adapter is the only code that imports egui-charts;
it converts decimal strings to `f64` for rendering only, and never sends an `f64` back. Every other rule here
(addressing, rights, lanes, custody) is enforced by the Gateway or the core, never by the adapter.

Value rules are those of the Gateway: prices and quantities are decimal strings, timestamps are integer nanoseconds,
names are canonical namespace names (`docs/namespace-v2.md`).

## Workspace document

A workspace has two parts with different owners of meaning:

- **Layout**: the arrangement of the user interface. Which views exist, their kind, where they sit, their
  instrument-independent settings (bar type and size, panes), and which link group each view follows. A layout
  carries no account and no instrument, so it can be shared and reused by any user in their own domain.
- **Live state**: what the owner is showing now. Which instrument each link group (or unlinked view) is bound to,
  the visible range of each chart, and the owner's privacy choices. It binds the layout to the owner's accounts.

```json
{
  "path": "workspaces:/alice/main",
  "schema": 1,
  "revision": 42,
  "layout": {
    "windows": [
      {"id": "w-main", "arrangement":
        {"split": "horizontal", "children": [
          {"weight": "0.7", "tabs": ["v-01"]},
          {"split": "vertical", "weight": "0.3", "children": [
            {"weight": "0.5", "tabs": ["v-02"]},
            {"weight": "0.5", "tabs": ["v-03", "v-04"]}]}]}}
    ],
    "views": [
      {"id": "v-01", "kind": "chart", "link_group": "A", "settings": {"bars": {"type": "range", "size": "10"}}},
      {"id": "v-02", "kind": "chart", "link_group": "A", "settings": {"bars": {"type": "time", "size": "1m"}}},
      {"id": "v-03", "kind": "orders"},
      {"id": "v-04", "kind": "positions"}
    ],
    "link_groups": [{"id": "A", "color": "#3b82f6"}]
  },
  "live": {
    "bindings": {"A": "adapter:/cTrader/Fusion%20Markets/demo/10161651/instruments/cfd/EURUSD"},
    "views": {"v-01": {"visible_range": {"from": 1765000000000000000, "to": 1765003600000000000}}},
    "privacy": {"masked": ["account_number", "currency_pnl"]}
  }
}
```

- **Versioned.** `schema` is the document format version (integer, starts at 1). `revision` counts applied changes
  (§ Concurrent edits). The core migrates an older `schema` on load; a document with a newer `schema` than the core
  knows is opened read-only and never written back.
- **View instances.** Every view has an `id` unique within the workspace: 1-64 characters of `A-Z a-z 0-9 _ -`,
  chosen by the client that creates it (a UUIDv7 string is recommended), stable for the view's life and never reused
  after the view is removed. Every other part of the document (arrangement, bindings, live view state, events) refers
  to a view by this id.
- **Link groups by instrument.** A view with `link_group` follows the group's instrument: changing the binding of the
  group changes every view in it; `live.bindings` is keyed by link group id only. A view without `link_group` has
  its own binding in `live.views.<id>.instrument`. Bindings are canonical instrument names
  (`adapter:/.../instruments/<kind>/<symbol>`).
- **Docking-ready.** `layout.windows[].arrangement` is a tree of splits (`horizontal`, `vertical`, children with a
  decimal-string `weight`) whose leaves are tab stacks of view ids. It maps onto `egui_dock` or `egui_tiles` when a
  docking container is adopted, and onto extra OS windows (another monitor) through more entries in `windows`. The
  first client may render a fixed arrangement; it still stores and round-trips the tree.
- **Watchlist symbols.** A `watchlist` view keeps its list in its layout settings as `{"symbols":["cfd/EURUSD"]}`: `<kind>/<symbol>` with the symbol percent-encoded, relative to the account the user has selected,
  so that the layout still carries no account. Without `symbols` the view shows the account's first instruments.
- **Selected account.** It is not stored: a client that opens takes the account of its link groups' bindings, else the first one it can read. Choosing another account binds each group to the same `<kind>/<symbol>` there, or to
  nothing when that account does not have it.
- **View kinds.** `chart` now; `orders`, `positions`, `dom`, `watchlist` and others are reserved names. A client that
  does not know a kind keeps the view, shows a placeholder, and round-trips it unchanged.
- **Forward compatible.** Unknown fields are preserved on read-modify-write by the core.
- **Chart content** (drawings, zones, indicators with their parameters, VISION "every view is a readable resource")
  hangs under the view's name later (`views/<id>/drawings`, `views/<id>/indicators`); not in `schema` 1.
- **Serializable and a Gateway resource.** The document is JSON and lives in the Gateway (§ Namespace address); the
  client keeps no authoritative copy. The Gateway persists it from phase 2 (today it persists nothing); that storage
  format is this JSON.

## Namespace address

```text
workspaces:/<user>/<workspace>
    layout
    views/<id>
```

- New scheme `workspaces:`, served by the Gateway. `<user>` is the owner's user name (as in `users:/me`);
  `<workspace>` is the name the owner gives it, one percent-encoded segment. HTTP: `/v1/ns/workspaces/<user>/...`.
- `workspaces:/` and `workspaces:/<user>` are listing levels: read lists only the users and workspaces the caller can
  read (namespace v2 listing rule). Below them, an unknown workspace and another user's workspace the caller cannot
  read are the same `403` `forbidden` (names cannot be enumerated).

Read and watch (every payload is redacted for its reader, § Rights):

| Path | read | watch |
| --- | --- | --- |
| `workspaces:/<user>/<workspace>` | the whole document | `snapshot` (the document), then one `workspace_update` per change |
| `.../layout` | `{"path","schema","revision","layout"}` | `snapshot`, then `{"type":"layout_update","revision":n,"layout":{...}}` with the full layout after each change that touches it; live-only changes send nothing |
| `.../views/<id>` | `{"path","schema","revision","view":<layout entry>,"instrument":<effective binding>,"live":<live.views entry>,"privacy":<live.privacy>}`; `404` `not_found` for an id the workspace does not have | `snapshot`, then `{"type":"view_update","revision":n,...same fields}` after each change to that view, its link group's binding, or `privacy`; `{"type":"closed","reason":"view_removed"}` and code `4404` when the view is removed |

`instrument` is the effective binding: the link group's binding for a linked view, else the view's own.

Exec:

| Path | Body | Who | Success |
| --- | --- | --- | --- |
| `workspaces:/<user>` | `{"op":"create","name":"main","layout":{...}}` | owner | `201 {"path","revision":1}` |
| `workspaces:/<user>` | `{"op":"create","name":"copy","from":"workspaces:/bob/main/layout"}` | owner, with `read` on the source | `201 {"path","revision":1}` |
| workspace | `{"op":"apply","ops":[...]}` (§ Concurrent edits) | owner or `execute` grantee | `200 {"path","revision"}` |
| workspace | `{"op":"replace","base_revision":n,"document":{"layout":{...},"live":{...}}}` | owner | `200 {"path","revision"}` |
| `.../layout` | `{"op":"replace","base_revision":n,"layout":{...}}` | owner | `200 {"path","revision"}` |
| workspace | `{"op":"delete"}` | owner | `200 {"path"}` |
| workspace, `.../layout` | `{"op":"grant","user":"bob","rights":["read"]}`, `{"op":"revoke","user":"bob"}` | owner | `200 {"path","grants":[...]}` (Gateway v1 shape) |

- Errors use the Gateway envelope `{"error":{"code":...,"message":...}}`. A `409` `conflict` from `replace` adds the
  current revision: `{"error":{"code":"conflict","message":"...","revision":43}}`. `create` on an existing name is
  `409` `conflict`.
- `from` accepts only a `.../layout` path. A source that does not exist and a source the caller cannot read are the
  same `403` `forbidden`. The copy keeps no link to its source.
- `apply` and `replace` return only the path and the new revision, never document content: `execute` does not
  imply `read`.
- **Delete** removes the workspace, every grant on it and on its children, atomically, and closes every watch on it
  and its children with `{"type":"closed","reason":"deleted"}` and code `4404`. A later workspace with the same name
  starts with no grants.
- Publishing a layout to every user (a catalog) is reserved for later.

## Rights

Gateway rules apply unchanged: rights are `read` (allows `read`, `watch`) and `execute` (allows `exec`), granted by
the owner on a path and its children; grantees cannot re-grant; authorization is central and runs before dispatch.

- The owner of `workspaces:/<user>/...` is `<user>`, with `read` and `execute` on the whole subtree, and alone
  creates, replaces, deletes, grants and revokes.
- Grants exist at two places only:
  - on the workspace: `read` (watch it live; exporting video or screenshots is a client feature over what that
    client already shows and adds no right) and `execute` (remote control through `apply`);
  - on `.../layout`: `read` only, to share the arrangement for copying; nothing live is visible from there.
    `execute` on `.../layout` and any grant on `.../views/<id>` are `400` `grant_not_supported`.
- `execute` on a workspace never grants trading rights: an order intent from any view goes to the account's
  `orders` and is authorized with the acting user's own rights on that account. Account `execute` stays not
  grantable (Gateway rule).
- **A workspace grant gives no account data.** A grantee's client fetches every account-bound stream (quotes,
  orders, positions, balance) with its own rights; without them the view shows `forbidden` for that data.
- **Redaction.** For every reader other than the owner, the Gateway redacts each binding whose account the reader
  cannot read at send time: in `read` responses, in every `snapshot`, and in every `workspace_update`, `layout_update`
  and `view_update` (so one shared payload is never fanned out to watchers with different rights). A redacted binding
  keeps `kind` and `symbol` and drops the account part: `{"kind":"cfd","symbol":"EURUSD","redacted":true}`. A
  shared workspace therefore never reveals an account name (namespace v2: names cannot be enumerated). Redaction
  follows the reader's current rights: a revoked account grant redacts the next message.
- The owner's own document is never redacted for the owner, also while an account is not connected yet and its name
  is not readable; the binding is shown as stored and its data as unavailable.
- **Bindings.** Among `apply` ops only `bind` writes instrument names (never `set_live`), and only canonical
  `adapter:` instrument names. The
  actor must be able to read the target and so must the workspace owner; otherwise `403` `forbidden`, the same for
  an unknown account and a foreign one. A grantee therefore cannot bind the owner's workspace to the grantee's own
  account. `replace` is owner-only, so a redacted binding never comes back to the Gateway; a `replace` whose
  bindings are not canonical instrument names is `400` `invalid`, and it may keep a binding to one of the owner's
  accounts that is not connected yet.
- **Share prompt.** When the owner grants on a workspace, the client lists the accounts its live views reference
  that the grantee cannot read and offers to grant `read` on each, as separate explicit account grants. The Gateway
  never adds an account right implicitly.
- Revoking a workspace grant closes the grantee's watches on it with `{"type":"closed","reason":"grant_revoked"}`
  and code `4403` (Gateway rule).

## Privacy masking

- `live.privacy.masked` lists field classes the owner hides from others: `account_number`, `currency_pnl` (PnL in
  money), `buying_power`, `portfolio_value`. The list is extendable; unknown classes are kept.
- Masked fields are replaced, not blanked, by the text "Hidden by owner" in a grantee's client, and in video and
  screenshots the owner's client exports (applied before pixels are produced). The owner's own screen is unmasked.
- Masking is a display preference, not an authorization boundary: a grantee with `read` on the account can still
  read those values through the Gateway. Confidentiality comes only from grants (§ Rights).
- A per-user default for new workspaces belongs to `settings:` later.


## Concurrent edits

- `revision` is a single counter per workspace, raised by 1 by every accepted change (an `apply` or a `replace`).
- **Live operations.** exec `{"op":"apply","ops":[...]}`. The Gateway applies concurrent `apply` requests one at a
  time in arrival order, each atomically (all ops or none). No base revision is needed. Any invalid op fails the
  whole `apply` and nothing changes: `400` `invalid` for a malformed op, `409` `conflict` for an op on a view, link
  group or window that does not exist (or, for `add_*`, already exists).

| Op | Fields | Effect |
| --- | --- | --- |
| `add_view` | `view` (a layout view entry), `window`, `path` (index path of the target tab stack in that window's arrangement) | adds the view and appends its id to that tab stack |
| `remove_view` | `id` | removes the view, its id from every arrangement, its `live.views` entry and its own binding |
| `set_view` | `id`, `settings` | replaces that view's `settings` and, if given, its `link_group` (`null` unlinks) |
| `arrange` | `window`, `arrangement` | replaces one window's arrangement; it must contain exactly that window's view ids |
| `set_window` | `window`, `arrangement` or `null` | adds a window, or removes an empty one with `null` |
| `set_link_group` | `id`, `color` or `null` | adds or updates a link group; `null` removes it, unlinks its views and drops its binding |
| `bind` | `group` or `view`, `instrument` (canonical name) or `null` | binds a link group, or an unlinked view, to an instrument (§ Rights, Bindings); `null` unbinds |
| `set_live` | `id`, `live` | replaces one view's live state (`visible_range` and later chart state); never an instrument |
| `set_privacy` | `masked` | replaces `live.privacy.masked` (owner only) |

- Every accepted change reaches every watcher of the workspace in revision order:
  `{"type":"workspace_update","revision":43,"author":"alice","ops":[...]}`. `author` is the acting principal (a user,
  or an agent with its own grants), so every change to a view is recorded with its author (VISION).
- **Whole replace.** `replace` on the workspace or on `.../layout`, owner only, with `base_revision`. A
  `base_revision` other than the current one is `409` `conflict` (§ Namespace address); the client reloads and
  reapplies. Watchers receive a new `snapshot`.

## Transport lanes

The core keeps two lanes with different delivery rules. Neither lane ever resends a command.

### Market-data lane

- Streams: `quotes` now; `trades`, `depth` and derived `bars` later (`docs/namespace-v2.md` § Data streams).
- The core watches raw by default and applies every message to its stores in order; the UI reads the stores once
  per frame. For `quotes` that read is the conflation: the last quote, with the count of quotes folded into it since
  the previous frame. `trades` and `depth` are never conflated: every print reaches the tape and every book change
  the book, and the UI reads the accumulated tape and book once per frame.
- Over a slow link (for example a browser client across a WAN) the core may ask the Gateway for `conflate_ms` on
  `quotes` only (Gateway rule); the `conflated` count is then shown, never hidden.

### Strict lane

- Streams: an account's `orders`, `positions` and `balance`, order custody (part of the order record), and
  workspace documents.
- Never conflated or thinned: a snapshot, then every update in order. If the Gateway cannot deliver an update, it
  closes the watch (`1013` `lagged`) instead of dropping it.
- Records are full state: an order carries its `fills` in order and its command `history`
  (`docs/gateway-api-v1.md`), so the snapshot after any reconnect restores every execution and state. No delivered
  fact is lost, and no missed fact is unrecoverable.
- **Never resent.** The core never resends a submit, cancel or modify. A command whose outcome cannot be established
  is shown `unknown`; the user may retry by hand with the same `command_id`, which the Gateway treats idempotently.

### Closes and reconnects (both lanes)

| Close | Core behavior |
| --- | --- |
| transport drop, `1013` `lagged` | the stream is marked resyncing on its views; the core watches again; strict-lane records stay displayed with a "link lost" marker until the new snapshot replaces them; nothing is deleted and gaps are never filled silently |
| `4410` `renamed` | the core follows the new `path` from the closing message and watches it; it never reconnects to the old name |
| `4403` `grant_revoked` | the core stops watching that path, drops its data, and shows `forbidden`; it does not reconnect |
| `4404` `deleted`, `view_removed` | the core drops that workspace or view and does not reconnect |
| normal close (`1000`, `1001`, none), any other code | as a transport drop: a server that ends is watched again |

A watch that is refused before it opens has no close code. The core acts by the answer:

| Refusal | Core behavior |
| --- | --- |
| `403` `forbidden`, `404` `not_found` | shown as "not available", records already received stay marked "link lost"; the core asks again at the longest wait. After a Gateway restart an account that the engine has not announced yet answers `403` to its own owner, so a refusal is not proof of a revoked grant: only `4403` is |
| `401`, `400`, a missing `tickbrew.v1`, a frame that is not JSON | final: the stream ends with its error, since asking again cannot change it |
| `503`, any other status, no connection, no answer in time | as a transport drop |

- The wait before watching again starts at 250 ms, doubles up to 10 s, and returns to the start after a stream has delivered a message. Asking to watch is a read: nothing here sends a command.
- The Gateway sends no pings to a watcher. The core pings a stream that has been silent for 5 s, and takes one with no frame at all for 15 s as dropped, so a dead link is never shown as a quiet market.
- After `4410` the closing message carries the account's new name; the core puts it in the place of the old account name in the watched path.

## Order custody

Custody and command outcome are two separate things the view shows together. The client never holds orders and never
infers either from prices.

**Custody** is where a working order lives. It is reported by the engine and carried on the order record as
`"custody"` (absent means `venue`, so records from today's engine read as venue orders):

| `custody` | Meaning | Label |
| --- | --- | --- |
| `venue` | The order rests at the broker or exchange (the default). | none, or the venue name |
| `local` | Held by NautilusTrader's `OrderEmulator` in TickBrew's engine; it is sent to the venue when it triggers. | "Local" |
| `local_inactive` | Held by the engine but unable to act, because market data for its trigger or the venue link is missing. Never deleted for that reason. | "Local inactive" |

`custody` keeps its last reported value when the order's `state` becomes `unknown` (for example `engine_link_lost`).

**Command outcome** is derived by the core from the Gateway order record (`docs/gateway-api-v1.md` § states) and the
core's own unanswered `exec` requests:

| Overlay | When | Label |
| --- | --- | --- |
| Pending | the order's `state` is `forwarded`, `received`, `pending_update` or `pending_cancel`, or one of its commands is `forwarded`, `received` or `pending`, or an `exec` the core sent has no response yet | "Pending" |
| Unknown | the order's `state` or one of its commands is `unknown`, or an `exec` the core sent lost its response (link closed before an answer) | "Unknown" |

A `local` order whose cancel is pending shows "Local" and "Pending" together. An `exec` whose response was lost is
never resent (§ Strict lane); the core queries the order to settle it.

### Phase 1 findings (demo 49906084, 2026-12-18)

Measured with the cTrader adapter, NautilusTrader 0.69 and the engine's fault switches (`odd/tasks/phase1-emulator.md`
L18; cTrader's answers to stops beyond the market are in `docs/ctrader-adapter-eval.md` § 14):

- The `OrderEmulator` runs with the cTrader adapter. Local orders are held by the engine (nothing reaches cTrader)
  and are released when the bid/ask touches them: a local `stop` and a local `limit` go to cTrader as market orders
  and fill; a local `stop_limit` goes as a limit order and rests at cTrader until it fills or is canceled. On the
  Gateway the record goes `emulated`/`local`, `released`/`venue`, then cTrader's `submitted`, `accepted`, `filled`.
- An already-crossed local stop submitted while a quote exists is released at once and is never `emulated`.
- The emulator itself never deactivates a held order. When the instrument's quotes stop (link up) or the venue link
  drops, held orders stay `emulated`, with no event, and resume by themselves when quotes come back.
- During a quote outage the emulator still triggers on the last cached quote: a crossed local stop submitted during
  the outage was released on the stale price and filled at the real market price.
- During a venue link outage an order the emulator releases is refused locally (`denied`, "the cTrader execution
  client is not connected"): it is lost, not resent and not held again.
- Quote age alone cannot tell lost data from a quiet market: a 39 s gap with the link up was observed on a Friday
  evening, longer than the 30 s link-cut outage.
- Engine restart: with a cache database (Valkey) the held orders are held again after the restart and still release
  on their trigger; without one they are lost (they never reached the venue). On engine link loss the Gateway reports
  held orders `unknown`, keeping `custody` `local`.

### How the engine detects `local_inactive` (phase 2)

The emulator gives no signal, so the engine derives `local_inactive` from state it owns, never from quote age:

- **Venue link:** every held order of an account is `local_inactive` while that account's venue session is not
  connected and authorized (the cTrader session's connection state), and `local` again once it is connected and its
  spot subscriptions are restored. A release during this window is refused (`denied`), so `local_inactive` warns
  the user that a trigger now would lose the order.
- **Market data:** every held order of an instrument is `local_inactive` while the engine has no active quote
  subscription for it (unsubscribed, refused, or not yet restored after a reconnect), and `local` again when the
  subscription is confirmed. Quote age may be shown as information but never changes `custody`.
- **Engine restart:** orders restored from the cache database are held again as `local`. Held orders lost because
  no cache database is configured stay `unknown` on the Gateway today.
- **Open for phase 2 (product decisions):** whether a local submit or release while `local_inactive` is refused
  instead of triggering on a stale quote; how the Gateway represents orders restored after an engine restart and
  settles held orders lost by one (phase 1 S1 out of scope).

## Supervised engine (`engine:/`)

One session-wide store and feed (`EngineStore`, `EngineFeed`) follow `watch engine:/` for the life of a Gateway
connection (one per connection, not per account).

- **Typed snapshot (`EngineStatus`)**: `state` (`EngineState`: `Running`, `Starting`, `Stopped`, `External`, or
  `Other(String)` for any unrecognized state, kept verbatim and never treated as `Running`), `cause`, `exits`
  (`EngineExit { at, status }`), `next_start_at` (integer nanoseconds or `None`), and `can_start`.
- **Gateway without `engine:/` (`404`)**: clears any cached engine state and means "not known"; `EngineView::current`
  returns `None` and the UI shows nothing about `engine:/`.
- **Manual start (`Client::start_engine`, `Client::start_engine_with_limit`)**: sends a single
  `POST /v1/ns/engine` with `{"op":"start"}` (default timeout 10 s, matching `tickbrew engine-start`), never retried
  or redirected automatically. Returns a typed `StartEngineOutcome`:
  - `Started(EngineStatus)` on `200` with a valid `engine:/` snapshot;
  - `Refused { code, message }` on contract error refusals (`400`, `401`, `403`, `404`, `409`, or `503`
    `engine_unavailable`);
  - `Unknown { cause }` when no conclusive answer arrives (timeout, connection drop, unreachable server, or a
    non-contract reply).

## Engine link gaps and restart loss

- **Quote bar gaps (`QuoteStore::link_lost`, `QuoteFeed::link_lost`)**: when only the engine link is lost the quote
  watch stays open (`StreamStatus::Current`). Calling `link_lost()` marks the bar in progress and the next bar after
  quotes resume as `partial` without inventing candles or joining across the outage.
- **Simulated restart loss (`AccountView::restart_loss`, `EngineRestartLoss`)**: `AccountStore` tracks distinct
  positions (`(position_id, ts_opened)`) and orders (`command_id`) that arrive in `position_update` / `order_update`
  with `state == "unknown"` and `unknown_reason == "engine_restarted"`. External orders and plain `unknown` records
  are not counted. A new restart episode begins only when the last known `<account>/link` value was not `unknown`
  (whatever the stream status, so a link-watch reconnect during an ongoing `unknown` loss stays in the same episode),
  and allocates a `restart_id` unique in the process so recreating an `AccountStore` never collides with an earlier
  dismissal. Updates arriving while the last known `<account>/link` value is `unknown` are grouped without a timer and
  published as one `EngineRestartLoss` when the loss ends (or updated in place if a late update for the same restart
  arrives). List snapshots on Gateway reconnect never trigger or repeat it. The restart notice exists only for the
  account whose `AccountFeed` is open: other accounts are not watched, and changing the account drops any notice that
  was not dismissed.

## Not in this contract

Storage engine and file layout of workspace documents, the catalog of public layouts, chart content resources
(drawings, indicators), the DOM and other view kinds, and the per-user privacy default.
