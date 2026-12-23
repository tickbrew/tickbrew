# Netting over hedging: implementation contract (phase 2, T7)

Status: design contract for `odd/tasks/phase2-clx-netting.md` S6-S10 (T7), revised after the Neon review and its
recheck (L35, L37).
Behavior source: `docs/virtualization-settings.md` § "Behavior with `position_mode = netting`"; maintainer choices L2,
L8 and L32 of that feature document; the cTrader measurement in `docs/ctrader-adapter-eval.md` § 15. This document
fixes how the engine, the cTrader adapter, the Gateway and the CLI implement it. The units that build each part fold
its wire and API details into `docs/protocol-v1.md` and `docs/gateway-api-v1.md`.

## Invariants

- NautilusTrader keeps the account in its native OMS (HEDGING) and owns every order, execution and position. Every
  leg of a netting intent is a NautilusTrader order with its own client order id; TickBrew never creates an order
  state, a fill or a position. The virtual position is a value derived from the real positions.
- An opposite intent never becomes an opposite order at the venue. Every close is a reduce-only market order tied to
  one real position (`SubmitOrder.position_id`) for at most that position's open quantity, with one exception named
  in § Pending orders (the primary as last close), which the adapter and the algorithm also bound by the position's
  open quantity.
- At most one netting intent is in progress per account and instrument (§ Intents).
- An unknown outcome stays visible and nothing is resent automatically.
- With `position_mode = raw` (the default) phase 1 behavior is unchanged, byte for byte on the wire and in the Gateway
  bodies (tested): every field this contract adds is omitted when it has no value.

## Settings (S7, L32)

- `warnings` is replaced by `warnings_popup` and `warnings_confirm` (`on`, `off`; default `on`) everywhere: the
  `AccountSettings` type, the settings file, `account_settings`, `set_account_settings`, `<account>/settings`, the
  CLI and the docs. `warnings_confirm = off` is what lets `tickbrew clx` skip its question. `warnings` becomes an
  unknown key. The branch is unpublished and no settings file exists, so there is no migration.
- `position_mode = netting` is accepted for a simulated account with `oms = hedging` and for a cTrader account whose
  resolved OMS is hedging. It is refused with `unsupported_setting` ("the account is netting natively") for a
  simulated `oms = netting` account and for a cTrader account whose resolved OMS is netting. The engine resolves a
  cTrader account's OMS while connecting, before it is ready and before the socket is bound; a persisted `netting` on
  a cTrader account that resolved to netting stops the engine with exit status `2`, like any persisted value the
  account cannot honor.
- `netting` → `raw` is refused with `invalid_state` while the account has an open order whose `exec_algorithm_id`
  is `TICKBREW-NETTING` or an intent in progress; the reason names how many. At startup, a `raw` account with such a
  restored open order stops the engine with exit status `2` (the file was edited while it was stopped).
- `raw` → `netting` is always allowed. Orders already working at the venue stay there; their fills open TickBrew
  positions that join the virtual position.
- `authority` decides the membership of positions that open after the change; a position's membership is
  fixed when it opens, or when the account switches to `netting` for positions already open (§ Virtual position).
- A `set` is applied in two phases with the node thread, so it is ordered with everything the node already received
  and the guard sees the node's state: (1) the server sends the node a `NodeCommand` carrying the candidate settings
  and a one-shot reply channel and waits; the node, after every command queued before it, checks the guard and
  answers allowed or refused; (2) if allowed, the server saves the file as today (refusing with `settings_not_saved`
  on failure, and then telling the node to drop the candidate); (3) the server sends the node the committed
  settings; the node applies them and emits the resulting `virtual_position` lines; (4) the `account_settings` reply
  is written through the same ordered output as the node's lines (the queue the forwarder drains), after those lines,
  never directly to the socket, so a Gateway always receives the `virtual_position` lines first. Until (4) is queued
  the server reads no further line from that connection. A `submit_order` received after the reply is planned with
  the new settings (tested). The 200-member bound (§ Virtual position) is checked in (1); a member that opens during
  (2) is accepted in (3) even above it (the bound then refuses only new entries).
- Refusal order of a `set`: `unknown_account`, `invalid_value`, `unsupported_setting` of a value no account supports,
  then the node's: `unsupported_setting` (native netting OMS, 200-member bound), `invalid_state` (the `raw` guard).
  The node knows each account's OMS (configured, or resolved at connect). The reply passes through the forwarder with
  its `command_id`; the retained copy has `command_id: null`. If the node thread is gone the engine is stopping: no
  answer is invented and the connection ends.
- `set` refusals map in the Gateway: `invalid_state` → `409` `conflict`; the others as today.

## Architecture

- Market intents, the close of a virtual position and `keep` are planned on the node thread, when their command
  arrives, by one planner (§ Intents). Their legs are independent NautilusTrader orders built and submitted by the
  node as phase 1 closes are (`start_close`), each registered in the command registry with `closes_position` set to
  its real position for a close, so CLX adopts it instead of cancelling or duplicating it. There is no primary order.
- Limit and stop orders of a `netting` account are held by the `OrderEmulator` (`emulation_trigger = BidAsk`) whatever
  `custody` the request names, with `exec_algorithm_id = TICKBREW-NETTING`; their record says `custody: local` and
  `stop_in_market: null` (a local order is never moved into the market). `stop_limit` is refused before any order
  exists: `error` `unsupported_order`, "stop_limit is not supported with position_mode = netting" (new code).
- When a held order triggers, NautilusTrader releases it as a market order (a released `LIMIT` becomes a `MARKET`)
  and routes it to `"TICKBREW-NETTING.execute"`. That endpoint is a NautilusTrader `ExecutionAlgorithm`
  (`nautilus-trading` 0.69 `algorithm` module), registered on the `LiveNode` (`add_exec_algorithm`) before the node
  starts, so it exists before the emulator restores orders from the cache database. It runs the same planner with the
  released order as the primary (§ Pending orders).
- The planner, the intent table and the per-account settings live on the node thread and are shared by the node and
  the algorithm only there.
- Before T7e lands, its writer proves in tests that: the emulator keeps `exec_algorithm_id` and the command's
  `position_id` on release and routes to the algorithm; a primary reduced by `spawn_market` and then submitted (tied to
  a member, and tied to none) reaches the venue with its reduced quantity and as a market order, on the sandbox and
  through the cTrader adapter (§ cTrader adapter); `spawn_market` (with `reduce_only`) and `deny_order` are valid
  on a primary in `Released` state, and the node reports the resulting `updated` and `denied` events without a fatal
  error and without attributing them to a client modify; the sandbox adds a same-side fill to the order's position id
  and reduces the position with an opposite reduce-only fill tied to it, on a hedging account; a reducing fill leaves
  `avg_px_open` unchanged. A claim that does not hold stops the unit and is reported (it changes this contract).

## Virtual position

- Membership. A position belongs to the virtual position of its account and instrument when, at the moment it
  opens on a `netting` account (or the moment the account switches to `netting`, for positions already open), its
  `owner` is `tickbrew`, or `authority` is `full`. Membership never changes afterwards. A position that does not join
  (`authority = own`) is listed as a real position. A change of `authority` under `netting` is refused while such a
  position, or a joined one TickBrew did not open, is open (`docs/account-authority.md` § Changing it).
- Engine start counts as a switch: membership is not persisted, so the positions already open (restored or reconciled)
  of a persisted `netting` account are classified with the settings of that moment, never refused by the bound, and
  their `virtual_position` lines precede readiness. A `set` that keeps `netting` changes no membership.
- `netting` → `raw` drops the account's cycles without a line: the `account_settings` line with `raw` tells every
  receiver (the engine's retained lines and the Gateway) to discard that account's `virtual_position` records that
  are not `closed`. The receiver also forgets the `virtual_id` of the positions of those discarded cycles. A later switch starts new cycles from the positions open then.
- A cycle starts when a member opens while none is open and ends when the last open member closes. `ts_opened` is
  fixed at the cycle's start (the first member's); `ts_closed` is the last close's.
- Values: `quantity` = the absolute value of the members' signed open sum, `side` `long`, `short` or `flat`;
  `avg_px_open` = volume-weighted average of the open members' `avg_px_open` (NautilusTrader's, from fills; with one
  member, its value; rounded to 9 decimals, like `position_event`); `realized_pnl` = the sum over the cycle's members of the value in each one's last
  `position_event` (so it always agrees with the lines a client saw); `unrealized_pnl` = the sum of NautilusTrader's
  `Position::unrealized_pnl` per open member, a long valued at the latest bid and a short at the latest ask of the
  account's quotes, `null` until a quote exists; `currency` = the members' settlement currency; `position_ids` = every
  member of the cycle, open or closed.
- `state`: `open`, `mixed` (open members on both sides) or `closed`. When `mixed`: `side` and `quantity` are the net
  values (`flat` and `0` when balanced), `avg_px_open` is `null`, `unrealized_pnl` is the sum of both sides, and
  `sides` carries per side `quantity`, `avg_px_open`, `unrealized_pnl` and the open `position_ids`; otherwise `sides`
  is omitted. When `closed`: `quantity` `0`, `side` `flat`, `avg_px_open` the last open value, `unrealized_pnl` `null`.
- `unknown`: `true` while a leg of an intent on this open cycle has no outcome after the CLX deadline
  (`clx_deadline`); `false` again when its outcome arrives. A leg with no outcome while no cycle is open (an entry
  from flat) is shown only on its intent's record.
- `virtual_id`: `virtual-<symbol>` (the wire symbol), opaque to clients; no real position id starts with `virtual-`.
- Emission, for `netting` accounts only: a `virtual_position` line after every change of the values above and, for
  the PnL, at most once every 500 ms per open cycle while it changes; the last change inside a window is emitted when
  the window ends, never lost. `ts_event` is the triggering event's (the
  position event's or the quote's); a line caused by a settings change, or by a leg becoming `unknown`, uses the node clock
  (NautilusTrader's `timestamp_ns`); no other line does. `position_event` gains `virtual_id` for a member (omitted otherwise), so
  the Gateway knows a position's membership from its own event.
- Bound: a cycle holds at most 200 members. An entry that would open a 201st is refused with `invalid_state`; a
  switch to `netting` with more than 200 open members in one instrument is refused with `unsupported_setting`.
- The engine retains the latest `virtual_position` of every cycle, keyed like `position_event` lines (account,
  `virtual_id`, `ts_opened`) but for every account, simulated ones included, and replays them to a
  Gateway after every `position_event` and before every `account_settings` (`docs/protocol-v1.md` § `account_settings`,
  replay order: `account_update`, `account_balance`, `position_event`, `virtual_position`, `account_settings`,
  `order_snapshot`).

Real `position_event` lines carry the optional `venue_avg_px_open` at their last event (omitted when unreported or
closed); the virtual position and PnL retain NautilusTrader's weighted average even when cTrader's FIFO reductions
change the venue's price.

## Intents

An intent is a market `submit_order`, a triggered held order (§ Pending orders), a `close_position` of a virtual
position, or a `keep_side`, on a `netting` account.

- One at a time per account and instrument. An intent is in progress from its plan until every leg is terminal or
  `unknown`, and a reversal's entry leg was sent or stopped. While one is in progress, a new market `submit_order`, a
  virtual `close_position` or a `keep_side` on that instrument is refused with `invalid_state` ("an intent on
  <symbol> is in progress"), and a held order that triggers waits in a queue (in trigger order) until the instrument is
  free, then is planned against the virtual position of that moment. CLX on the account denies every queued order,
  and every held order that triggers while the CLX is active (`stopped: panic close`). When the instrument becomes free, the queued
  orders are planned before any command that arrived later.
- Unresolved unknown. An instrument has an unresolved unknown while a leg of one of its intents is `unknown` (its
  outcome has not arrived). When an intent ends with an `unknown` leg, every order queued behind it is denied
  (`deny_order`, reason `intent_unknown:` and that command id). While the unknown is unresolved, a held order that
  triggers is denied the same way and a market `submit_order` is refused with `invalid_state` ("unknown outcome on
  <symbol>: close the virtual position, keep a side or wait for the outcome"); the explicit user actions stay
  allowed: a virtual `close_position`, a `keep_side` and CLX. The unknown is resolved when the leg's outcome arrives
  or when the cycle closes.
- A `close_position` naming a member of a virtual position (a real id) is refused with `invalid_state` ("position
  <id> belongs to <virtual_id>; close or reduce the virtual position"). `cancel_order` and `modify_order` of an order
  already released into an intent are refused with `invalid_state`.

Plan of an order intent of side `S` and quantity `Q` against the virtual position `V`:

1. `V` mixed: a market intent is refused before any order exists (`error` `mixed_position`; the reason names both
   sides' quantities and says to keep a side or close the position); a triggered order is denied (`deny_order`,
   reason starting `mixed_position:`).
2. `V` flat or on side `S`: one entry leg of quantity `Q`, tied, with `netting_entries = add_to_first` and an open
   member on side `S`, to the oldest one (by `ts_opened`), else to none.
3. `V` on the opposite side: `C = min(Q, |V|)` is closed by reduce-only close legs over the members in
   `reduction_order` (`fifo`: oldest `ts_opened` first; `lifo`: newest first), each closed fully, the last one
   partially when needed, until `C` is covered. The excess `E = Q - C`:
   - `E = 0`: nothing more.
   - `reversal = off`: `E` is not sent; the plan's `cut` is `E`.
   - `reversal = on`: one entry leg of quantity `E`, tied to no position, `after_closes: true`. It is sent only when
     every close leg is `filled` and the virtual position is then `flat`. Otherwise (a close leg ends `rejected`,
     `denied`, `canceled` or `expired`, or has no outcome by the CLX deadline, the position is not flat, or a CLX on
     the account) it is never sent: the plan is `stopped` with the reason, and nothing is resent.
4. The plan is announced in `netting_plan` before its first leg is submitted; every leg's client order id is in it.

- Close of a virtual position: one reduce-only close leg per open member for its whole open quantity. Allowed when
  mixed (also when balanced). `invalid_state` when no member is open.
- `keep_side`: only when mixed (`invalid_state` otherwise); one reduce-only close leg per open member of the other
  side, for its whole open quantity.
- CLX outranks every order registered before it (maintainer, L58). While a CLX is active on an account, in both position
  modes, every new `submit_order` for it is refused before an order exists: `invalid_state`, "a panic close is in
  progress on <account>". The account accepts orders again when its CLX has ended (every action terminal or `unknown`
  by the deadline). Closes and cancels stay allowed: they only reduce, and CLX adopts them.
- CLX snapshots each account's `authority` when accepted (`docs/account-authority.md`). With `full`, it closes every
  real position and cancels every working order as before. With `own`, it acts only on TickBrew-owned positions and
  orders. Every other item, including one discovered during CLX, is reported as `left_external` or
  `left_unknown_owner`; unknown owners come first across the complete summary, before chunking. Left items have
  an empty `child_command_id` (no child command exists) and settle immediately without waiting or timing out.
  Position ownership uses the shared position-owner function. Orders use TickBrew's strategy id or the venue's
  `tickbrew` label by `VenueOrderId`; another or absent label is external. Without a venue answer, startup orders
  are unknown and later orders are external. A left external order that could reopen or reduce a TickBrew position
  is outside scope; CLX does not coordinate its later fills.
  In both modes, CLX cancels TickBrew's held netting orders, adopts in-flight close legs by `closes_position`, stops
  every reversal whose entry leg was not sent, and denies every queued order. New-order refusals are unchanged.
- The node decides, with the settings it holds, whether a market `submit_order` is an intent. The client order id the
  server reserved becomes the first leg's; the command's own entry then names no order, so a repeat answers
  `command_received` with an empty `client_order_id` (a repeat that arrives before the node planned it still names the
  first leg) and `cancel_order` or `modify_order` naming the command is `invalid_state`.
- All legs are built before anything is sent: a leg that cannot be built refuses the whole intent with an `error` and
  leaves no order behind. Then, in this order: `command_received`, `netting_plan`, the legs. A leg that fails to
  enter the cache after the plan is `not_sent` and stops the plan.
- Order events and position events arrive separately, and a leg's fill is published before its position's event:
  progress (a close confirmed, the position flat, the reversal's entry) is evaluated by the driver after both, never
  inside a message-bus callback.
- The deadline (`clx_deadline`) runs per leg from its own submission. A `netting_status` and the
  `virtual_position` line that sets `unknown` to `true` have no causing event: they use the node clock. An outcome
  that arrives after the deadline clears `unknown` and never resumes a stopped plan.
- No position gets a second close while one is in flight (a CLX's, a phase 1 `close_position`'s, an `unknown` leg's). An
  order intent whose plan needs such a position is refused with `invalid_state`; a virtual close or a `keep_side`
  leaves that member out and is refused only when no member is left.
- A partial close leg adopted by a CLX leaves its position open when it fills; the CLX then closes the rest under a
  child id of its own (`clx_follow_up`). Several adopted legs of one intent share the intent's `command_id` as
  `child_command_id`: a receiver tells them apart by `target_id`.
- Idempotency: the registry keys a virtual close by (account, `virtual_id`) and a keep by (account, `virtual_id`,
  side), like a phase 1 close; a repeated `command_id` with another key is a conflict.

While the account is `catching_up` with its link up, new netting orders, closes and keeps are refused with
`invalid_state`: `the account is catching up after a lost link`. A triggered held order stays in the existing
release queue and is planned against the positions when recovery ends. A reversal entry also waits; its
existing filled-close and flat-position checks run after recovery. `incomplete` does not block these actions.
Cancels remain allowed. CLX still denies queued orders and stops waiting reversal entries.
See `docs/reconnect-reconciliation.md` for CLX recovery and deadline rules.

## Pending orders (`limit`, `stop`)

When a held order triggers and its instrument is free, the algorithm plans it as above with the released order as
the primary:

- Entry: the primary is submitted, tied as step 2 says.
- Opposite: every close leg is spawned from the primary (`spawn_market`, reduce-only, tied to its member), which
  reduces the primary by NautilusTrader's own `updated` event; then:
  - `E = 0`: the last close is not spawned: the primary, reduced to that last portion, is submitted tied to its member
    (a close by side, not reduce-only, since `reduce_only` is fixed when the order was created). The algorithm submits
    it only if the member's open quantity is still at least the primary's quantity, else denies it
    (`deny_order`, reason `position_changed:`), and the adapter checks it again (§ cTrader adapter).
  - `reversal = off` and `E > 0`: every close is spawned and the primary, left with `E`, is denied (`deny_order`,
    reason `cut:`); its leg has kind `cut`.
  - `reversal = on` and `E > 0`: every close is spawned and the primary, left with `E`, is held as the entry leg
    (`after_closes`); it is submitted, tied to no position, when step 3 allows, or denied with reason `stopped:`.
- One planning path. The algorithm's `on_order` runs inside a message-bus callback: it only queues the released
  order's id (in trigger order) and wakes the driver, which plans it with the same planner and intent table as a market
  intent and reaches the algorithm for `spawn_market`, `submit_order` and `deny_order`. No plan is made in the callback.
- NautilusTrader 0.69 facts this rests on: an order with an `exec_algorithm_id` needs an `exec_spawn_id` (a held order
  names itself); a spawned close gets its id from the algorithm, so it is registered (`closes_position`, command id,
  tags) under that id before it is submitted; `execute` silently ignores an order while the algorithm is not
  `Running`, so no quote reaches the emulator before the algorithm runs, and a held order found `Released` with no plan
  at start is denied (`stopped: restart`); a spawned close that ends unfilled gives its quantity back to a primary
  still local, so the driver submits a primary only when its cached quantity equals the plan's, else denies it
  (`stopped:`).
- A pending order of a `raw` account never carries `TICKBREW-NETTING` (the guard above keeps a `raw` account from
  holding one).
- Restart: the node rebuilds its order records (`rebuild_orders`) before it subscribes to quotes, so a restored held
  order that triggers on the first quote is reported normally (this also fixes the pre-existing window noted by the
  review). `rebuild_orders` keeps every restored order of one command (several legs share a `command_id`). Intents
  in progress are not resumed after a restart: a held reversal primary that was waiting is denied (`stopped:
  restart`) when the node starts; its restored close legs follow their own events. While a restored leg
  is open its instrument has an unresolved unknown (§ Intents): the restarted engine does not know the plan.

## cTrader adapter

Quantity and type: `submit_one` takes an order's quantity and order type from the cached order
(`cache.order(&client_order_id)`), not from `OrderInitialized`, for every order, tied to a position or not: a primary
reduced by `spawn_market` keeps its first quantity in `OrderInitialized`, and an order the emulator released as a
market order may keep its first type there. An order missing from the cache is denied, never sent.

`submit_one` with a `position_id`, market orders only (any other order type is denied with a reason, as today). It
borrows the execution client's cache and denies, never sends, when the borrow fails, the account's OMS is not
hedging, or the position is not found, is closed, or belongs to another account or instrument. Then:

- order side opposite to the position's: `ProtoOAClosePositionReq` with the order's quantity as volume (partial when
  smaller); a quantity above the position's open quantity is denied. A reduce-only order closes as in phase 1.
- same side, not reduce-only: `ProtoOANewOrderReq` with `positionId` (adds to it, measured in T1).
- same side and reduce-only: denied with a reason.

The request allow-list is unchanged.

## Wire (engine protocol v1 additions)

Engine → Gateway:

```json
{"v":1,"type":"virtual_position","account":"CT-1","symbol":"EURUSD","virtual_id":"virtual-EURUSD","state":"open","side":"long","quantity":"0.03","avg_px_open":"1.08005","realized_pnl":"0.00","unrealized_pnl":"0.45","currency":"USD","position_ids":["55709243"],"unknown":false,"ts_opened":1765000000250000000,"ts_closed":null,"ts_event":1765000000900000000}
{"v":1,"type":"netting_plan","command_id":"3c7a...","account":"CT-1","symbol":"EURUSD","virtual_id":"virtual-EURUSD","origin":"submit","side":"sell","quantity":"0.05","legs":[{"client_order_id":"O-...-1","kind":"close","side":"sell","position_id":"55709243","quantity":"0.03","after_closes":false},{"client_order_id":"O-...-2","kind":"entry","side":"sell","position_id":null,"quantity":"0.02","after_closes":true}],"cut":null,"last":true,"ts_event":1765000001000000000}
{"v":1,"type":"netting_status","command_id":"3c7a...","account":"CT-1","legs":[{"client_order_id":"O-...-2","status":"not_sent"}],"stopped":"close O-...-1 rejected","ts_event":1765000001500000000}
```

- `virtual_position.sides` (only when mixed): `{"long":{"quantity","avg_px_open","unrealized_pnl","position_ids"},
  "short":{...}}`.
- `netting_plan`: `origin` `submit`, `trigger`, `close` or `keep`; top-level `side` is `null` and `quantity` the gross
  sum when the legs have both sides (the close of a mixed position); leg `kind` `close`, `entry` or `cut`. Chunked
  like `clx_plan` when it would exceed `MAX_LINE_BYTES` (`last` on the final chunk). `ts_event`: the node clock at
  planning.
- `netting_status`: a leg's `status` is `unknown` (no outcome by the CLX deadline) or `not_sent` (a stopped entry
  leg); `stopped` is the reason when the plan stopped, else omitted. A later `order_event` of an `unknown` leg still
  updates it.
- `position_event` gains `virtual_id` (members only). Legs' `order_event` lines carry the intent's `command_id` and
  their own `client_order_id` and `position_id`.

Gateway → engine:

```json
{"v":1,"type":"keep_side","command_id":"9b1e...","account":"CT-1","virtual_id":"virtual-EURUSD","side":"long"}
```

- `order_event` gains the optional `closes_position`: the position a closing order closes, on every event of that order
  (omitted otherwise), so nobody infers it from the order of the lines.
- `close_position` accepts a `virtual_id` as `position_id`. New error codes: `mixed_position`, `unsupported_order`.
- `command_received` for an intent with no primary (a market `submit_order` on a `netting` account, a virtual
  `close_position`, a `keep_side`) has an empty `client_order_id`.

## Gateway

- `<account>/positions` with `netting` (from the account's `account_settings`): every virtual record plus every real
  position whose `position_event` has no `virtual_id` and that no `virtual_position.position_ids` lists (positions open
  before the switch to `netting`). A virtual record is the `virtual_position` body with `"virtual":true`, its
  `virtual_id` as `position_id`, and `path` as for positions; with `netting` a real record gains `"virtual":false`.
  With `raw`: phase 1 records, unchanged. A `position_mode` change sends watchers a new snapshot.
- The CLX book keys a close by account, `child_command_id` and `target_id` (several legs of one intent share the
  child id).
- `<account>/raw_positions`: read and watch, the real positions in phase 1 form, in both modes. Right: `read`.
- `<account>/positions/<virtual id>`: exec `close` (forwards `close_position`) and exec
  `{"op":"keep","command_id":"<uuid>","side":"long"|"short"}` (forwards `keep_side`), each `202 {"order":<order>}`;
  right `execute`; `409` `conflict` while another close or keep of the same virtual position is in a state other than
  terminal or `unknown` (a retry after `unknown` is allowed, as in phase 1); `400` `invalid` for another `side`; `404`
  `not_found` on a `raw` account or an unknown virtual id. `keep` on a real position is `400` `invalid`. `close` of a
  member is refused by the engine (`invalid_state`).
- An intent's record at `<account>/orders/<command_id>` gains, once its plan arrives, `"netting":{"plan":<netting_plan
  without v, type, last>,"legs":[{"client_order_id","kind","side","position_id","quantity","status","filled_quantity",
  "avg_px","reason"}],"status":<s>}` (omitted before and on `raw`). Leg events update their leg; `netting_status`
  updates legs and the plan. `<s>` is `working` until every leg is terminal, `unknown` or `not_sent`; then `unknown` if
  any leg is `unknown` (it wins), else `incomplete` if a close or entry leg ended other than `filled` or the plan was
  stopped, else `filled`. A `cut` leg never counts.
- From the plan on, the record's top-level `state` is `<s>` (new `state` values, only on records with `netting`); its
  `side` is the plan's (`null` for a two-sided close), `quantity` the plan's, `filled_quantity` the sum of filled close
  and entry legs. Before the plan a held order's record follows its own events as today. A record of an intent with no
  primary (market `submit_order` on `netting`, virtual `close`, `keep`) goes `forwarded` → `received` on its
  `command_received` (empty `client_order_id`, which the Gateway's CLX book must not claim: it claims only its own
  command ids) → `<s>`.
- A lost engine link marks every non-terminal leg `unknown`, and the record `unknown` when it had such a leg or was not
  yet terminal; a finished record whose legs are all terminal or `not_sent` is unchanged.
- `virtual_position` lines of a `raw` account are stored without notifying `<account>/positions` watchers; the
  `account_settings` line that switches the account to `netting` then sends one snapshot.
- Refusals arrive as an `error` and leave the record `refused` with that code, as today.
- Several child orders of one `command_id` without a plan (the plan is not replayed after a Gateway or engine restart):
  from the second distinct `client_order_id` on, the record carries `"netting":{"plan":null,"legs":[...],"status":<s>}`
  with one leg per child order (`close` when its snapshot names `closes_position`, else `entry`). `<s>` follows the
  rule above, and every open child keeps its position's close reservation.
- `position_mode` is looked up by the engine's account id, so a later change of the canonical name keeps it.

## CLI

- `tickbrew clx` reads `warnings_confirm`.
- `tickbrew exec`: `keep` gets a generated `command_id` like `close`, and its record is followed at its order path;
  a record with `netting` ends by `netting.status`: `filled` → exit 0, `incomplete` → `6`, `unknown` → `5`.
- Docs give one example each of reading positions, `close` and `keep` on a virtual position.

## Units

| Unit | Crates | Content | Risk |
| --- | --- | --- | --- |
| T7a | proto, engine, gateway, tickbrew | `warnings` → `warnings_popup`, `warnings_confirm` | none (unpublished format, no file exists) |
| T7b | ctrader-adapter | § cTrader adapter | item 1 (orders at a venue) |
| T7c | proto, engine | two-phase `set` with the node; netting acceptance (cTrader OMS at connect); the `raw` guard for open `TICKBREW-NETTING` orders (T7c defines the id constant; T7d adds the intents check); membership, `virtual_position`, `position_event.virtual_id`, retention and replay | items 4 (settings vs node ordering) |
| | | T7c lands as two commits: T7c1 (settings, OMS, guard, exit status) and T7c2 (virtual position and wire; `virtual_id` also touches the Gateway's constructors, with no change of its bodies) | |
| T7d | proto, engine | planner, intent table and its refusals, market intents, `netting_plan`, `netting_status`, close and keep of a virtual position, CLX adoption and stop, `mixed_position` | items 1 and 4 |
| | | T7d lands as two commits: T7d1 (planner, market intents, plan and status lines, reversal, unknown, 201st entry, CLX, `raw` guard) and T7d2 (close of a virtual position, `keep_side`, refusal of a member's close) | |
| T7e | engine | held orders, the algorithm, queue, release planning, `stop_limit` refusal, restart order and `rebuild_orders` | items 1 and 4 |
| | | T7e lands as two commits: T7e1 (the proofs above, held orders, algorithm, queue, release planning, `stop_limit` refusal) and T7e2 (restart: `rebuild_orders`, intents and commands restored, quotes after them, the `raw` guard over a restored order) | |
| T7f | gateway, tickbrew | § Gateway, § CLI, docs | item 2 (new `exec` operation) |
| T7g | orchestrator | simulator run and demo 49906084 run (below) | item 1 |

Each unit: RED tests first for its rules, the `raw` path unchanged (tested), `cargo fmt --all`.

## Demo run (T7g, demo 49906084 only)

Before and after: read positions and orders. Measure, then close everything opened: an entry, a same-side add at a
later price (NautilusTrader's `avg_px_open` and the broker's position price after reconcile), a partial reduction
(is the price unchanged?), a reversal with `reversal = on`, a local stop of the virtual position that triggers, `keep`
on a mixed position built in `raw`, and a CLX at the end. Results to the feature Log and
`docs/ctrader-adapter-eval.md`.
