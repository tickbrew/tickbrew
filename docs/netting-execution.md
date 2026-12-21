# Netting over hedging: implementation contract (phase 2, T7)

Status: design contract for `odd/tasks/phase2-clx-netting.md` S8-S10 (T7). Behavior source:
`docs/virtualization-settings.md` § "Behavior with `position_mode = netting`"; maintainer choices L2, L8 and L32 of that
feature document; the cTrader measurement in `docs/ctrader-adapter-eval.md` § 15. This document fixes how the engine,
the cTrader adapter, the Gateway and the CLI implement it. Wire details here are folded into `docs/protocol-v1.md`
and `docs/gateway-api-v1.md` by the units that build them.

## Invariants

- NautilusTrader keeps the account in its native OMS (HEDGING) and owns every order, execution and position. Every
  leg of a netting intent is a NautilusTrader order with its own client order id; TickBrew never creates an order
  state, a fill or a position. The virtual position is a value derived from the real positions.
- An opposite intent never becomes an opposite order at the venue. It becomes market closes tied to a real position
  (`SubmitOrder.position_id`), each at most that position's open quantity.
- An unknown outcome stays visible and nothing is resent automatically.
- With `position_mode = raw` (the default) phase 1 behavior is unchanged, byte for byte on the wire (tested).

## Settings changes (S7, L32)

- `warnings` is replaced by `warnings_popup` and `warnings_confirm` (`on`, `off`; default `on`), everywhere: the
  `AccountSettings` type, the settings file, `account_settings`, `set_account_settings`, `<account>/settings`, the
  CLI and the docs. `warnings_confirm = off` is what lets `tickbrew clx` skip its question (T6c used `warnings`).
  `warnings` becomes an unknown key (`invalid_value`, as any unknown key). The branch is unpublished and no settings
  file exists, so there is no migration.
- `position_mode = netting` is accepted by `set` and by the startup check when the account can honor it:
  - a simulated account with `oms = hedging`;
  - a cTrader account (the adapter can close by id and add to a position). Its OMS is known only after connecting:
    while the resolved OMS is `netting`, every netting intent of the account is refused with `unsupported_setting`
    ("the account is netting natively") and the engine logs it once per connection; positions are shown raw.
  - It is refused with `unsupported_setting` and a reason for a simulated `oms = netting` account ("the account is
    netting natively").
- Switching `position_mode` from `netting` to `raw` is refused with `invalid_state` while the account has an open
  order held for netting (its `exec_algorithm_id` is the netting algorithm's) or an intent in progress (§ Intents);
  the reason names how many. Switching to `netting` is always allowed: orders already working at the venue stay
  there and their fills join the virtual position like any TickBrew position.
- Settings reach the NautilusTrader thread in order: the node receives every account's settings at start
  (`NodeConfig`) and a `NodeCommand` with the new settings of an account after each committed `set`, before the
  `account_settings` reply is written. A `submit_order` received after that reply is planned with the new settings
  (tested).

## Architecture

- One NautilusTrader `ExecutionAlgorithm` (`nautilus-trading` 0.69 `algorithm` module), id `TICKBREW-NETTING`,
  registered on the `LiveNode` (`add_exec_algorithm`) before the node starts, so it exists before the
  `OrderEmulator` restores orders from the cache database.
- It shares, on the node thread, the netting state: per-account settings, the joined position view (§ Virtual
  position) and the intents in progress. Nothing of it is shared with another thread.
- Orders of an account with `netting` carry `exec_algorithm_id = TICKBREW-NETTING`:
  - `market`: the node sends its `SubmitOrder` to the algorithm (`"TICKBREW-NETTING.execute"`), never to the risk
    engine directly.
  - `limit` and `stop`: held by the `OrderEmulator` (`emulation_trigger = BidAsk`), whatever `custody` the request
    names; their `order_event` lines say `custody: local`. When one triggers, the emulator releases it as a market
    order (NautilusTrader turns a released `LIMIT` into a `MARKET`) and routes it to the algorithm, which plans it
    against the virtual position of that moment.
  - `stop_limit` is refused before any order exists: `error` `unsupported_order`, "stop_limit is not supported with
    position_mode = netting" (new code).
- The algorithm receives the user's order as the primary and turns it into legs with NautilusTrader's spawn API
  (`spawn_market` with `reduce_only`, `submit_order(order, position_id, ..)`, `reduce_primary_order`). The primary is
  itself one leg, or is denied (`deny_order`) when the intent cannot run. A quantity that must not be sent (a cut
  or a stopped reversal) is removed from the primary with `reduce_primary_order` and never becomes an order.
- `reduce_only` is fixed when an order is created, and a pending order cannot know at creation whether it will close
  or add when it triggers. So the primary is never reduce-only; when it is a close leg it is a market order of the
  side opposite to the position it is tied to, at most that position's open quantity. Spawned close legs are
  reduce-only. The adapter tells a close from an add by the order's side against the position's (§ cTrader adapter).
- Before the unit that builds it lands, its writer proves in tests that: the emulator keeps `exec_algorithm_id` and
  the command's `position_id` on release and routes to the algorithm; `reduce_primary_order` and `deny_order` are
  valid on a primary in `Initialized` and in `Released` state; the sandbox adds a same-side fill to the order's
  position id and reduces the position with an opposite fill tied to it, on a hedging account; a reducing fill
  leaves `avg_px_open` unchanged. A claim that does not hold stops the unit and is reported (it changes this
  contract).

## Virtual position

- Joined positions of an account and instrument: the open positions whose strategy is TickBrew's, plus, with
  `external_positions = join`, every other open position of the account and instrument. External positions with
  `apart` are not joined and stay listed as real positions.
- Values, recomputed on every position event of a joined position and on a settings change:
  - `quantity`: the absolute value of the signed sum; `side`: `long`, `short` or `flat`.
  - `avg_px_open`: volume-weighted average of the joined positions' `avg_px_open` (NautilusTrader's, from fills);
    with one joined position it is that position's value.
  - `realized_pnl`: the sum over the positions of the current cycle; `unrealized_pnl`: the sum of NautilusTrader's
    `Position::unrealized_pnl` per joined position, a long valued at the latest bid and a short at the latest ask of
    the account's quotes; `null` until a quote exists. `currency` is the positions' settlement currency.
- A cycle starts when a joined position opens while none is open and ends when the last one closes; `ts_opened` is
  the first joined position's, `ts_closed` the last close's. Closed cycles stay listed (as raw positions do).
- `virtual_id`: `virtual-<symbol>` (the wire symbol), opaque to clients. Real position ids never start with
  `virtual-` (cTrader ids are numeric, the sandbox's start with `P-`).
- Mixed: the joined positions are on both sides. `state` is `mixed`, `side` and `quantity` are the net values,
  `avg_px_open` is `null`, and `sides` carries per side `quantity`, `avg_px_open`, `unrealized_pnl` and
  `position_ids`. Otherwise `sides` is `null`.
- `unknown`: `true` while a leg of an intent on this instrument has no outcome after the CLX deadline
  (`clx_deadline` of the engine configuration); `false` again when its outcome arrives.
- Emission: a `virtual_position` line for an account with `netting`, after every change above, and for the PnL at
  most once every 500 ms per virtual position while it changes. None for a `raw` account. After a switch to `raw`
  the engine emits nothing more for that account; the Gateway stops showing virtual positions (§ Gateway).

## Intents

An intent is a `submit_order` (market now, or a limit or stop when it triggers) on a `netting` account, a `close` of a
virtual position, or a `keep`. The algorithm plans an order intent of side `S` and quantity `Q` against the virtual
position `V` of its instrument:

1. `V` mixed: refused. A market intent is refused before any order exists (`error` `mixed_position`, the reason
   names both sides' quantities and says to `keep` a side or close the position); a triggered pending order is
   denied (`deny_order`, reason starting `mixed_position:`).
2. `V` flat or on side `S`: entry. The primary is submitted as is; with `netting_entries = add_to_first` and an open
   joined position on side `S`, tied to the oldest one (`position_id`, by `ts_opened`), else to none.
3. `V` on the opposite side: `C = min(Q, |V|)` is closed. Targets are the joined positions in `reduction_order`
   (`fifo`: oldest `ts_opened` first; `lifo`: newest first), each closed fully, the last one partially when needed,
   until `C` is covered. Every target but the last is a spawned reduce-only market leg tied to its position; the last
   target is the primary, reduced to its portion and tied to its position (a close by side, not reduce-only). The
   excess `E = Q - C`:
   - `E = 0`: nothing more.
   - `reversal = off`: `E` is removed from the primary (`cut` in the plan); the reply says so.
   - `reversal = on`: `E` is spawned as an entry leg with no position id and is submitted only after every close
     leg is `filled`. If a close leg ends `rejected`, `denied`, `canceled` or `expired`, or has no outcome by the CLX
     deadline, the entry leg is never submitted (`stopped` in the plan) and nothing is resent. A CLX on the account
     also stops it.
4. Every leg is announced before it is submitted, in one `netting_plan` line (§ Wire); a reversal's entry leg is
   announced with `after_closes: true`.

- Close of a virtual position (`close_position` with a `virtual_id`): one reduce-only market leg per joined position
  for its whole open quantity, tied to it; no primary. Allowed on a mixed position. A virtual position with no open
  joined position answers `invalid_state`.
- `keep` (`keep_side`): only on a mixed position (`invalid_state` otherwise); one reduce-only market leg per joined
  position of the other side, for its whole open quantity; no primary.
- CLX is unchanged: it closes every real position and cancels every working order, including the orders the
  emulator holds for netting, and stops every reversal of the account that has not sent its entry leg.
- After a restart, intents in progress are not resumed: an entry leg that was waiting is never sent. Pending netting
  orders restored by the emulator still reach the algorithm when they trigger.

## cTrader adapter

`submit_one` with a `position_id`, for a market order only (any other order type is denied with a reason, as today):

- the order's side is opposite to the position's side: `ProtoOAClosePositionReq` with the order's quantity as volume
  (partial when smaller than the position; a quantity above the position's volume is denied). This replaces the
  phase 1 requirement that a close be reduce-only; a reduce-only order keeps closing as before.
- same side and not reduce-only: `ProtoOANewOrderReq` with `positionId` (adds to it, measured in T1).
- same side and reduce-only, or a position whose side and volume the adapter does not know: denied with a reason.

The request allow-list is unchanged (both requests are already allowed).

## Wire (engine protocol v1 additions)

Engine → Gateway:

```json
{"v":1,"type":"virtual_position","account":"CT-1","symbol":"EURUSD","virtual_id":"virtual-EURUSD","state":"open","side":"long","quantity":"0.03","avg_px_open":"1.08005","realized_pnl":"0.00","unrealized_pnl":"0.45","currency":"USD","position_ids":["55709243"],"sides":null,"unknown":false,"ts_opened":1765000000250000000,"ts_closed":null,"ts_event":1765000000900000000}
{"v":1,"type":"netting_plan","command_id":"3c7a...","account":"CT-1","symbol":"EURUSD","virtual_id":"virtual-EURUSD","origin":"submit","side":"sell","quantity":"0.05","legs":[{"client_order_id":"O-...-E-1","kind":"close","position_id":"55709243","quantity":"0.03","after_closes":false},{"client_order_id":"O-...","kind":"entry","position_id":null,"quantity":"0.02","after_closes":true}],"cut":null,"ts_event":1765000001000000000}
```

- `state`: `open`, `closed` or `mixed`. `sides` when mixed: `{"long":{"quantity","avg_px_open","unrealized_pnl",
  "position_ids"},"short":{...}}`.
- `origin`: `submit` (a market intent), `trigger` (a released pending order), `close` or `keep`. `cut`: the quantity
  removed with `reversal = off`, or `null`. A second `netting_plan` with the same `command_id` and `"stopped":"<reason>"`
  reports a reversal whose entry leg will not be sent.
- Legs' `order_event` lines carry the intent's `command_id` and their own `client_order_id` and `position_id`.

Gateway → engine:

```json
{"v":1,"type":"keep_side","command_id":"9b1e...","account":"CT-1","virtual_id":"virtual-EURUSD","side":"long"}
```

- `close_position` accepts a `virtual_id` as `position_id`.
- New error codes: `mixed_position`, `unsupported_order`.

## Gateway

- `<account>/positions` with `netting` (from the account's `account_settings`): the virtual positions plus the real
  positions in no virtual position's `position_ids` (external positions kept `apart`). A virtual record is the
  `virtual_position` body with `"virtual":true`, `position_id` = `virtual_id` and `path` as for positions; a real
  record gains `"virtual":false`. With `raw`: phase 1 records, unchanged. A mode change sends a new snapshot to
  watchers.
- `<account>/raw_positions`: read and watch, the real positions in phase 1 form, in both modes. Right: `read`.
- `<account>/positions/<virtual id>`: exec `close` (forwards `close_position`) and exec
  `{"op":"keep","command_id":"<uuid>","side":"long"|"short"}` (forwards `keep_side`). Right: `execute`. `409`
  `conflict` while another close or keep of the same virtual position is not terminal.
- An intent's record at `<account>/orders/<command_id>` gains `"netting":null` or
  `{"plan":<netting_plan without v, type>,"legs":[{"client_order_id","kind","position_id","quantity","status",
  "filled_qty","avg_px","reason"}],"status":"working"|"filled"|"incomplete"|"unknown"}`. Leg events update their
  leg; the primary's events also update the record as for any order (its `quantity` shrinks with NautilusTrader's
  `OrderUpdated`; the intent's quantity is `plan.quantity`). `netting.status` is `working` until every leg is
  terminal or `unknown`, then `filled` (all legs filled), `incomplete` (a leg ended otherwise, or the plan was
  stopped), or `unknown` (a leg is unknown). A close or keep record has no primary: its top-level `status` mirrors
  `netting.status`.
- Refusals arrive as an `error` and leave the record `refused` with that code, as today.

## CLI

- `tickbrew clx` reads `warnings_confirm` instead of `warnings`. Help and docs updated.
- Positions, `close` and `keep` use the generic `read`, `watch` and `exec` commands; the docs give one example of each
  on a virtual position.

## Units

| Unit | Crates | Content | Risk |
| --- | --- | --- | --- |
| T7a | proto, engine, gateway, tickbrew | `warnings` → `warnings_popup`, `warnings_confirm` | none (unpublished format, no file exists) |
| T7b | ctrader-adapter | § cTrader adapter | item 1 (orders at a venue) |
| T7c | proto, engine | settings to the node; netting acceptance and the `raw` switch guard; virtual position and `virtual_position` | none |
| T7d | proto, engine | algorithm, market intents, `netting_plan`, close and keep of a virtual position, CLX stop, `mixed_position` | items 1 and 4 (orders, ordering of a reversal) |
| T7e | engine | pending orders through the emulator, release planning, `stop_limit` refusal, restart | items 1 and 4 |
| T7f | gateway, tickbrew | § Gateway, § CLI, docs | item 2 (new `exec` operation) |
| T7g | orchestrator | simulator run and demo 49906084 run (below) | item 1 |

Each unit: RED tests first for its rules, the `raw` path unchanged (tested), `cargo fmt --all`.

## Demo run (T7g, demo 49906084 only)

Before and after: read positions and orders. Measure, then close everything opened: an entry, a same-side add at a
later price (positions' `avg_px_open` from NautilusTrader and the broker's position price after reconcile), a
partial reduction (price unchanged?), a reversal with `reversal = on`, a local stop of the virtual position that
triggers, `keep` on a mixed position built in `raw`, and a CLX at the end. Results to the feature Log and
`docs/ctrader-adapter-eval.md`.
