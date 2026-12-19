# Position virtualization settings (contract, phase 2)

Status: design contract for `odd/tasks/phase2-clx-netting.md` S7-S10 (T2). Source: VISION.md § Product principles,
"Native by default, virtualized on request"; maintainer choices L2 and L8 of that feature document; the cTrader
measurement in `docs/ctrader-adapter-eval.md` § 15.

## Principles

- Native by default. With every setting at its default, TickBrew shows and executes exactly what the connector does
  natively. A virtualization is turned on by the account's owner, never by default.
- Server-side. The engine stores the settings per account and enforces them for every client, graphical or
  programmatic. NautilusTrader keeps the account in its native OMS (HEDGING on a cTrader hedging account) and keeps
  owning orders, executions and positions; TickBrew derives the virtual position from them and translates virtual
  intents into real orders. Nothing fabricates an order or position state.
- Layers. TickBrew's settings below apply to every connector that can honor them. Each connector may add settings
  native to its venue under its own name; a setting a connector cannot honor is refused when set, with a reason, never
  silently ignored.

## Where they live

- Resource: `<account>/settings`, a child of the account path, so authorization follows the account (VISION; Gateway
  rights).
- `read` and `watch` with the `read` right: the current settings, every key with its value and whether it is the
  default.
- `exec {"op":"set","settings":{...}}`: owner only (like `grant`), partial update, validated as a whole: if one key is
  invalid, nothing changes and the reply names the key and the reason. The reply is the full new settings.
- A change applies to intents received after it; working orders and open positions are not touched by a change.
- Persisted by the engine with its account configuration, so they survive a restart.

## TickBrew settings (every connector)

| Key | Values | Default | Meaning |
| --- | --- | --- | --- |
| `position_mode` | `raw`, `netting` | `raw` | `raw`: the broker's positions as reported. `netting`: one virtual position per instrument; refused on a connector or account that is netting natively (nothing to virtualize) or cannot close a position by id |
| `netting_entries` | `add_to_first`, `one_per_entry` | `add_to_first` | With `netting`: a new same-side entry adds to the oldest real position of the instrument (one real position, the broker's average entry price), or opens its own real position. `add_to_first` requires a connector that can add to a position (cTrader: measured) |
| `reduction_order` | `fifo`, `lifo` | `fifo` | With `netting`, when the instrument has several real positions (`one_per_entry`, positions that existed before `netting` was turned on, or joined external positions): which real position a reduction closes first |
| `reversal` | `off`, `on` | `off` | With `netting`: an opposite intent larger than the virtual position is cut down to a close (`off`) or reverses it (`on`): close first, open the excess only after the close is confirmed |
| `warnings` | `on`, `off` | `on` | Clients ask for confirmation before every execution and before CLX. `off` only by an explicit change |
| `virtual_stops` | `emulated`, `venue` | `emulated` | Where the stops and limits of a virtual position live. `emulated`: NautilusTrader's `OrderEmulator` in the engine; they act only while TickBrew and its venue link are up (the reply and the client say so). `venue`: defined, refused until a connector supports it (cTrader needs `ProtoOAAmendPositionSLTPReq`, a separate reviewed security change) |
| `external_positions` | `apart`, `join` | `apart` | With `netting`: positions opened outside TickBrew stay apart (shown raw) or join the virtual position |

## Behavior with `position_mode = netting`

- **Virtual position.** Per instrument: signed quantity = sum of the joined real positions; average entry price =
  volume-weighted average of their entry prices as the broker reports them; unrealized PnL from the portfolio's live
  value. With `add_to_first` and no other joined position, the virtual position is the one real position and its
  values are the broker's.
- **Entry on the same side.** `add_to_first`: the order carries the oldest joined real position's id (cTrader:
  `ProtoOANewOrderReq.positionId`); `one_per_entry`: no position id, the broker opens a new position.
- **Opposite intent up to the virtual quantity.** Never an opposite order (on a hedging account it opens a hedge).
  It becomes closes: real positions in `reduction_order`, each closed fully or partially by id (cTrader:
  `ProtoOAClosePositionReq` with a volume), until the intent's quantity is covered.
- **Opposite intent beyond the virtual quantity.** `reversal = off`: cut down to closing the virtual position; the
  reply says so. `reversal = on`: close everything first; only after every close is confirmed, open the excess as a
  new position. A close that fails or whose outcome is unknown stops the reversal: the excess is not sent, the state
  stays visible and nothing is resent.
- **Stops and limits.** Independent stops and limits of the virtual position are orders with their own ids, held by
  the `OrderEmulator` (`virtual_stops = emulated`); when one triggers it is executed as an opposite intent (closes, as
  above). Brackets tied to a position id stay a later feature.
- **Unknown outcomes.** Any close or entry with an unknown outcome is shown as unknown on the virtual position and
  on the real position concerned; nothing is resent automatically.

## Gateway representation

- With `raw`: `<account>/positions` as in phase 1.
- With `netting`: `<account>/positions` lists the virtual positions (one per instrument, `virtual: true`, with the ids
  of the real positions joined) plus any external position kept `apart`; the broker's real positions stay readable at
  `<account>/raw_positions` (a sibling, so it cannot collide with a position id under `<account>/positions/`). `close` on a virtual position closes its joined real positions; CLX always closes every
  real position.

## Compared with Quantower

Quantower's "Local SL/TP" (help.quantower.com, Order entry › Order placing strategies › Local SL/TP) is a placing
strategy chosen per order in the order entry panel: the SL/TP live only in the platform, with stop or limit closing
orders, simple or up to three bracket tiers, closing quantity and trailing. When the platform loses the connection
it deletes them permanently, and Quantower advises not to mix them with the broker's native SL/TP. Server-side
brackets are a capability of some connections (for example Rithmic, CQG).

| | Quantower | TickBrew |
| --- | --- | --- |
| Choice | per order, in the order entry panel | per account (`virtual_stops`), server-side, the same for every client |
| Local stops on disconnect | deleted permanently | kept by the engine's cache database across a restart (phase 1); they act only while the link is up, and the client says so |
| Broker stops | per connection capability | `venue`, per connector capability; refused until the connector supports it |
| Mixing local and broker stops | advised against | one location per account |

## Not in this contract (later)

- Connector-native settings for cTrader (maintainer, L8): a rescue stop that always lives at the broker for a lost
  link, and loss limits per instrument for a campaign, session, day or week in ticks, range or money. Both need
  `virtual_stops = venue` support.
- The campaign breakeven and accounting methods (VISION § "Show positions as each source reports them").
- Brackets tied to a position id; the client's controls.
