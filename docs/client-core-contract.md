# tickbrew-client-core contract

Status: contract for feature `phase0-contracts` (S2-S7). Owner: architect. Implemented in phase 2 by the
`tickbrew-client-core` crate, the Gateway (`workspaces:` scheme and storage) and the egui-charts adapter. Nothing in
this document is built yet; behaviors that phase 1 must verify are marked **open**.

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
  read (namespace v2 listing rule).
- `workspaces:/<user>/<workspace>`: read → the whole document; watch → `{"type":"snapshot", ...document}` then
  `{"type":"workspace_update", ...}` per change (§ Concurrent edits).
- `.../layout`: read/watch → `{"path":..., "schema":1, "revision":n, "layout":{...}}`, the shareable part alone.
- `.../views/<id>`: read/watch → that view's layout entry and live state together; `404` `not_found` for an id the
  workspace does not have.
- exec on `workspaces:/<user>` (owner only):
  - `{"op":"create","name":"main","layout":{...}}` → `201` with the new document at `revision` 1;
  - `{"op":"create","name":"copy","from":"workspaces:/bob/main/layout"}` copies another user's layout into a new
    workspace of the caller; the caller needs `read` on the source. Nothing links the copy to its source.
  - `409` `conflict` when the name exists.
- exec on the workspace: `apply` (owner or `execute` grantee), `replace`, `delete`, `grant`, `revoke` (owner only).
- exec on `.../layout`: `replace` (owner only).
- Publishing a layout to every user (a catalog) is reserved for later.

## Rights

Gateway rules apply unchanged: rights are `read` (allows `read`, `watch`) and `execute` (allows `exec`), granted by
the owner on a path and its children; grantees cannot re-grant; authorization is central and runs before dispatch.

- The owner of `workspaces:/<user>/...` is `<user>`, with `read` and `execute` on the whole subtree, and alone
  creates, replaces, deletes, grants and revokes.
- The owner may grant `read` or `execute` on a workspace, on its `layout` only, or on one view. Granting on
  `.../layout` shares the arrangement and nothing live. Unlike accounts, `execute` is grantable on workspaces.
- `read`: read and watch the document. Exporting video or screenshots is a client feature over what that client
  already shows; it adds no right.
- `execute`: `apply` live operations to the document (remote control of the workspace). It never grants trading
  rights: an order intent from any view goes to the account's `orders` and is authorized with the acting user's own
  rights on that account. Account `execute` stays not grantable (Gateway rule).
- **A workspace grant gives no account data.** A grantee's client fetches every account-bound stream (quotes,
  orders, positions, balance) with its own rights; without them the view shows `forbidden` for that data. The
  Gateway also redacts, per reader, every `adapter:` name in the document that the reader cannot read: the binding
  keeps `kind` and `symbol` and drops the account part (`{"kind":"cfd","symbol":"EURUSD","redacted":true}`), so a
  shared workspace never reveals an account name (namespace v2: names cannot be enumerated). An `execute` grantee can
  bind a group only to an instrument it can read (`403` otherwise).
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
- **Live operations.** exec `{"op":"apply","ops":[...]}` carries small operations, each on one view, link group or
  window: `add_view`, `remove_view`, `set_view` (settings of one view), `arrange` (one window's arrangement),
  `bind` (a link group or unlinked view to an instrument), `set_live` (one view's live state), `set_privacy`. The
  Gateway applies concurrent `apply` requests one at a time in arrival order, each atomically (all ops or none). No
  base revision is needed. An op on a view or group that no longer exists fails the whole `apply` with `409`
  `conflict` and nothing changes.
- Every accepted change reaches every watcher of the workspace in revision order:
  `{"type":"workspace_update","revision":43,"author":"alice","ops":[...]}`. `author` is the acting principal (a user,
  or an agent with its own grants), so every change to a view is recorded with its author (VISION).
- **Whole replace.** exec `{"op":"replace","base_revision":42,"document":{...}}` on the workspace, or
  `{"op":"replace","base_revision":42,"layout":{...}}` on `.../layout`, owner only. A `base_revision` other than
  the current one is `409` `conflict` with the current revision in the body; the client reloads and reapplies.
  Watchers receive a new `snapshot`.

## Transport lanes

The core keeps two lanes with different delivery rules. Neither lane ever resends a command.

### Market-data lane

- Streams: `quotes` now; `trades`, `depth` and derived `bars` later (`docs/namespace-v2.md` § Data streams).
- The core watches raw by default and applies every message to its stores in order; the UI reads the stores once
  per frame. That read is the conflation: one rendered state per frame, the last value of each stream, with the count
  of ticks folded into it since the previous frame.
- Over a slow link (for example a browser client across a WAN) the core may ask the Gateway for
  `conflate_ms`; the `conflated` count is then shown, never hidden.
- A raw watch closed with `1013` `lagged` marks the stream as resyncing, visible on the view, and the core watches
  again. Gaps are never filled silently.

### Strict lane

- Streams: an account's `orders`, `positions` and `balance`, order custody (part of the order record), and
  workspace documents.
- Never conflated or thinned: a snapshot, then every update in order. If the Gateway cannot deliver an update, it
  closes the watch (`1013` `lagged`) instead of dropping it.
- Records are full state: an order carries its `fills` in order and its command `history`
  (`docs/gateway-api-v1.md`), so the snapshot after any close or reconnect restores every execution and state. No
  delivered fact is lost, and no missed fact is unrecoverable.
- On a disconnect the core keeps every order and position displayed with a "link lost" marker until the new
  snapshot replaces them; nothing is deleted on disconnect.
- **Never resent.** The core never resends a submit, cancel or modify. A command whose outcome cannot be established
  is shown `unknown`; the user may retry by hand with the same `command_id`, which the Gateway treats idempotently.

## Order custody

Every working order shows where it lives. Custody is reported by the engine and carried on the order record; the
client never holds orders and never infers custody from prices.

| State | Meaning | Label |
| --- | --- | --- |
| `venue` | The order rests at the broker or exchange (the default). | none, or the venue name |
| `local` | Held by NautilusTrader's `OrderEmulator` in TickBrew's engine; it is sent to the venue when it triggers. | "Local" |
| `local_inactive` | Held by the engine but unable to act, because market data for its trigger or the venue link is missing. Never deleted for that reason. | "Local inactive" |
| `pending` | A command was sent and the engine or the venue has not answered yet. | "Pending" |
| `unknown` | The outcome cannot be established (Gateway `unknown` state, `engine_link_lost` or `deadline_expired`). Nothing is resent. | "Unknown" |

- `pending` and `unknown` describe the last command, so they can combine with where the order lived before (for
  example a `local` order whose cancel is `pending`); the view shows both.
- **Open (phase 1, demo 49906084 only):** whether `nautilus-live` 0.69 runs the `OrderEmulator` with the cTrader
  adapter; when an emulated order becomes inactive and whether it becomes active again by itself when data or the
  venue link returns; whether an already-crossed emulated stop is released at once; how cTrader answers a stop
  beyond the market; whether the engine's cache database keeps held orders across a restart. The table above names
  the states; their transitions are fixed only after phase 1.

## Not in this contract

Storage engine and file layout of workspace documents, the catalog of public layouts, chart content resources
(drawings, indicators), the DOM and other view kinds, and the per-user privacy default.
