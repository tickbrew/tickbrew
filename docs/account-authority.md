# Account authority (phase 2, T10)

Status: **approved by the maintainer on 2026-12-22 (L73).** Source: L58, L59 and L73 of
`odd/tasks/phase2-clx-netting.md`. It amends `docs/virtualization-settings.md`,
`docs/netting-execution.md`, `docs/protocol-v1.md`, `docs/gateway-api-v1.md` and VISION.md.

## The setting

One per-account key, `authority`, set by the account's owner like every other account setting:

| Value | Meaning |
| --- | --- |
| `full` (default; recommended by the installation interview) | TickBrew is the highest authority on the account: it controls everything the connector reports, whoever opened it |
| `own` | TickBrew controls only what it opened. What it finds outside its registry is reported and never touched |

It replaces `external_positions`, which is removed: one decision, not two that can contradict each other.

`full` never makes TickBrew act by itself. It widens what a user's action reaches; no position or order is closed,
canceled or changed without a user's command.

| Action | `full` | `own` |
| --- | --- | --- |
| CLX | every open position and working order of the account (as today) | only TickBrew's; each external one is listed with the outcome `left_external` |
| `close` of one external position | allowed | refused with `not_owned` (as today) |
| `position_mode = netting` | external positions join the virtual position | external positions stay apart |
| External working orders | canceled by CLX | listed by CLX as `left_external` |

A user needs the `execute` right for every action, as today; `authority` never widens a user's rights.

## Who opened a position

Today the only proof is the strategy id in NautilusTrader's cache. Without the cache database an engine restart loses
it, and TickBrew's own positions come back as external. With `own`, a CLX would then leave them open. So ownership
has three values, shown as `owner` on every position:

- `tickbrew`: the cache says so, or the venue's label does (below).
- `external`: TickBrew saw it open without having sent its order, or the venue reports labels and this one is not
  TickBrew's (absent included). Missing from the cache database is not proof: its writes are asynchronous.
- `unknown`: it existed when the engine started and nothing proves either answer.

To make `unknown` rare, the cTrader adapter sends a fixed `label` (`tickbrew`) with every new order and reads it back
from positions and orders at reconciliation. It adds no request type. Measured on the demo
(`docs/ctrader-adapter-eval.md` § 17): a position keeps the label of the order that opened it, adds included, and a resting
order carries it. So the opener owns the position: TickBrew adding to an external position does not take it over. Since
every TickBrew order is labelled from this feature on, a cTrader position without the label is `external`; `unknown` is
left for venues that report no label. A label is evidence, not security: another program could write it.

With `own`, an `unknown` position is not touched and is reported first, with the outcome `left_unknown_owner`, and
the result of the CLX is not a success. With `full` ownership changes nothing.

## Accounts that net natively

There the venue keeps one position per instrument, and orders from inside and outside TickBrew merge in it, so "only
what TickBrew opened" does not exist. `own` is refused with `unsupported_setting` and that reason. `full` applies. Positions found at
startup on such an account have the owner `unknown`: the reports carry no venue position id to match a label. It changes
nothing, because `full` reaches every position.

## Changing it

- Refused with `invalid_state` while a CLX is active on the account.
- With `netting`, refused with `invalid_state` while the account has open positions whose owner is not `tickbrew`:
  otherwise a position would enter or leave a virtual position without a trade.
- Otherwise it applies to the actions received after it.

## Existing accounts

No existing account changes silently. When the engine reads a settings file without `authority`:

- `raw` accounts, and `netting` accounts with `external_positions = join`: `full`. CLX is the same as today; the only
  difference is that closing an external position by hand stops being refused. The engine logs one line per
  account whose file names `netting` or the old key; a `raw` account on defaults has neither, so nothing is logged.
- `netting` accounts with `external_positions = apart` (also when it was only the default): neither value keeps today's
  behavior (positions apart, CLX over everything). The engine stops with exit status 2 and names the account and the
  line to write. The owner chooses.

## Reporting

- `position_event` and the Gateway's position records gain `owner`; a virtual position lists the owner per member.
- With `own`, a CLX report names every position and order it left. The CLI prints them and exits 0 only when nothing of
  TickBrew's, and nothing of unknown owner, is left open.
- External working orders are not shown by the Gateway today; only CLX sees them. This design adds them to the CLX
  report; a list of them with a cancel for each one is unit T10d.

## Maintainer choices (L73)

1. With `full` a CLX closes everything, whoever opened it. With `own` it leaves a position of unknown owner and reports
   it first.
2. The list of external working orders, each cancelable with `full`, is part of this phase (T10d).

## Units

| Unit | Crates | Risk |
| --- | --- | --- |
| T10a | ctrader-adapter: label sent and read; demo measurement | items 1, 2 |
| T10b1 | proto, engine: `authority`, settings migration, `owner`, single close, membership | items 1, 2, 3 |
| T10b2 | proto, engine: the panic close under `own` | items 1, 2, 3 |
| T10c | gateway, CLI: records, CLX report, exit codes, docs, VISION | item 2 |
| T10d | external working orders: list and cancel | item 2 |
