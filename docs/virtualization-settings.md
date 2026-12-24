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
- `exec {"op":"set","command_id":"<uuid>","settings":{...}}`: owner only (like `grant`), partial update, validated
  as a whole: if one key is invalid, nothing changes and the reply names the key and the reason. The reply is the read
  body plus the `command_id` (`docs/gateway-api-v1.md` § `<account>/settings`).
- A change applies to intents received after it; working orders and open positions are not touched by a change.
- Persisted by the engine in its own settings file, so they survive a restart (§ Storage). The engine's account
  configuration is not the place: `tickbrew serve` writes `engine-config.json` again at every start, in the runtime
  directory, which does not survive a reboot.
- Not the Gateway's per-user `settings` (`docs/gateway-api-v1.md` § Configuration, for example `stop_in_market`): those
  are one user's preferences, read from the Gateway configuration; these are the account's, set by its owner and
  enforced by the engine for everyone who trades it.

## Storage

- File: given to the engine with `--settings-file <path>` (`docs/protocol-v1.md` § Engine command line).
  `tickbrew serve` passes `<state-dir>/account-settings.json` (`docs/gateway-api-v1.md` § Process and topology,
  `--state-dir`).
- Format (JSON, mode `0600`): `{"v":1,"accounts":{"<account wire id>":{"<key>":"<value>",...}}}`, no other top-level
  field. Only keys set to a value other than their default are written; a key that is absent has its default; an
  account whose keys are all at their defaults is omitted. Accounts are written in sorted order.
- Startup, before NautilusTrader starts and before the socket is bound:
  1. Open (creating if needed, mode `0600`, close-on-exec) `<path>.lock` and take a non-blocking exclusive `flock`
     on it, retrying on `EINTR`, held for the engine's whole life. `<path>.lock` is never removed. If another process
     holds it, the engine refuses to start and names the file.
  2. Read `<path>`. Only "file not found" means every account has its defaults; any other error opening or reading
     it stops the engine.
  3. The file must parse, have `"v":1` and no other top-level field. For each configured account in it, every key
     must be known and every value valid, and the support checks of `set` (§ Values accepted in this version) apply:
     a persisted value the account cannot honor stops the engine, never silently falls back. An account in the file
     that is not configured must be an object of string values; it is kept verbatim (no key or value check) and
     written back unchanged by later saves, with one log line at startup.
  4. A failure in any step stops the engine with exit status `2` (as an invalid `--config`) and a message naming the
     file and the problem: settings are never silently reset to their defaults, since that would change how orders
     execute.
- Files written before `authority` existed (they may carry `external_positions`, which no longer exists). For a
  configured account without `authority`: `netting` with `external_positions = join`, or a `position_mode` that is not
  `netting`, means `full`, and the engine prints one line saying so for each account that had the old key or
  `netting`. `netting` without `external_positions = join` (an absent key counted as `apart`) stops the engine with
  exit status `2`, naming the file, the account and what to write: `"authority": "full"` or `"authority": "own"`.
  With `authority` present a leftover `external_positions` is dropped. An invalid old value is an error. The file is
  rewritten only by the next `set`; a `netting` account is then always written with its `authority`, default
  included, which is the one exception to the rule above.
- A `set` saves the whole file before it takes effect: remove a leftover `<path>.tmp` (unlink, never following a
  symlink), create `<path>.tmp` new (`create_new`, mode `0600`), write the content, `sync_all` it, then rename it over
  `<path>`. Any failure up to and including the rename removes `<path>.tmp` when it exists, leaves the file and the
  settings in memory unchanged, and refuses the set (`settings_not_saved`). The rename is the commit point: after it
  the engine fsyncs the directory (a failure there is logged as a warning, never reported as "nothing changed"), then
  applies the new settings in memory and answers with them.
- Without `--settings-file` (tests, a manually started engine) settings are kept in memory only and every
  `account_settings` line says `"persisted": false`; they are lost at restart.

## Values accepted in this version

`position_mode = netting` is accepted for simulated accounts configured with `oms = hedging` and cTrader accounts
whose OMS resolves to hedging at connect. Native netting accounts refuse it with `unsupported_setting` and
`position_mode: the account is netting natively`; they refuse `authority = own` the same way with
`authority: the venue merges every order into one position`. A change of `authority` is refused with `invalid_state`
while a panic close is in progress on the account, or, with `netting` before and after, while a position TickBrew did
not open is open. `virtual_stops = venue` remains `unsupported_setting` (S7).
Switching from `netting` to `raw` is refused with `invalid_state` while the account has open
`TICKBREW-NETTING` algorithm orders, including emulated orders; the reason names their count. The node checks these
conditions in command order before saving, then applies saved settings and sends the reply through its ordered
output (`docs/netting-execution.md` § Settings). Other table values are accepted and stored.

Persisted `netting` or `authority = own` on native netting, or persisted `raw` with restored open algorithm orders stops startup with
exit status `2`, naming the account, before the socket is bound. cTrader checks use its resolved OMS.

## TickBrew settings (every connector)

| Key | Values | Default | Meaning |
| --- | --- | --- | --- |
| `position_mode` | `raw`, `netting` | `raw` | `raw`: the broker's positions as reported. `netting`: one virtual position per instrument; refused on a connector or account that is netting natively (nothing to virtualize) or cannot close a position by id |
| `netting_entries` | `add_to_first`, `one_per_entry` | `add_to_first` | With `netting`: a new same-side entry adds to the oldest real position of the instrument (one real position, the broker's average entry price), or opens its own real position. `add_to_first` requires a connector that can add to a position (cTrader: measured) |
| `reduction_order` | `fifo`, `lifo` | `fifo` | With `netting`, when the instrument has several real positions (`one_per_entry`, positions that existed before `netting` was turned on, or joined positions TickBrew did not open): which real position a reduction closes first |
| `reversal` | `off`, `on` | `off` | With `netting`: an opposite intent larger than the virtual position is cut down to a close (`off`) or reverses it (`on`): close first, open the excess only after the close is confirmed |
| `warnings_popup` | `on`, `off` | `on` | Clients show warnings as pop-ups. Every warning is recorded in the logs whatever this says (VISION § Configurable warnings; the master warnings log is a later feature) |
| `warnings_confirm` | `on`, `off` | `on` | Clients stop and ask for confirmation before every execution and before CLX. `off` only by an explicit change (L32 of `odd/tasks/phase2-clx-netting.md`; it replaces T6's `warnings`) |
| `virtual_stops` | `emulated`, `venue` | `emulated` | Where the stops and limits of a virtual position live. `emulated`: NautilusTrader's `OrderEmulator` in the engine; they act only while TickBrew and its venue link are up (the reply and the client say so). `venue`: defined, refused until a connector supports it (cTrader needs `ProtoOAAmendPositionSLTPReq`, a separate reviewed security change) |
| `authority` | `full`, `own` | `full` | `full`: TickBrew controls everything the connector reports: a position of any owner can be closed and, with `netting`, joins the virtual position. `own`: only what TickBrew opened; others stay apart. `own` is refused on a natively netting account (`docs/account-authority.md`) |

## Behavior with `position_mode = netting`

Implementation contract: `docs/netting-execution.md` (pending orders, mixed positions, wire, units).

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
- **Stops and limits.** Every limit and stop order of a `netting` account is held by the `OrderEmulator`
  (`virtual_stops = emulated`) with its own id; when one triggers it is evaluated against the virtual position of that
  moment, as any intent (close, add or reverse); a limit then executes at market; `stop_limit` is refused (L32,
  `docs/netting-execution.md` § Pending orders). Brackets tied to a position id stay a later feature.
- **Unknown outcomes.** Any close or entry with an unknown outcome is shown as unknown on the virtual position and
  on the real position concerned; nothing is resent automatically.

## Gateway representation

- With `raw`: `<account>/positions` as in phase 1.
- With `netting`: `<account>/positions` lists the virtual positions (one per instrument, `virtual: true`, with the ids
  of the real positions joined) plus any position kept apart (`authority = own`); the broker's real positions stay readable at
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
