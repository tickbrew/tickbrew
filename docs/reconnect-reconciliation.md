# Catching up after a lost cTrader link (phase 2, T11)

Status: design, for review. Source: L76 and L77 of `odd/tasks/phase2-clx-netting.md`; it replaces the plan of
`docs/ctrader-adapter-eval.md` § 6.

## Problem

After a reconnect the session authenticates and subscribes again, and nothing else: the execution pump ignores
`Connected`. Whatever happened at the venue while the link was down is missing until the engine restarts: an order that
filled or was canceled still looks open, a position opened or closed elsewhere is wrong, and a panic close acts on that
picture. `RecvError::Lagged` (the pump fell behind the session) loses events the same way.

## Rules

1. The venue is the only source. A state that cannot be proven stays `unknown`; nothing is inferred from an absence alone.
2. Reads only. No order, close or cancel is ever sent or resent by the catch-up.
3. Every deal reaches NautilusTrader once, whether it arrives as an event, in the deal list, or both.
4. An action sent before the drop whose answer was lost takes its real state from the venue when the venue has one.

## Trigger and window

The catch-up runs in the execution pump on `Connected` after a `Disconnected`, and on `Lagged`. The window starts at the
last venue time the client is known to be complete at (startup reconciliation, then the last completed catch-up or the last
execution processed while no catch-up was pending) minus 60 s, so clock differences and late deals are covered; rule 3
removes the overlap. The start only moves forward when a catch-up completes.

## Steps

While it runs, the pump keeps reading session events and holds them in order; it processes them after step 4.

1. Deal list of the window (existing paging).
2. The reconcile snapshot, after the deals: open orders, open positions, labels and entry prices.
3. `ProtoOAOrderDetailsReq` for each order the client believes open that the snapshot does not list. An order without a
   venue id (its answer was lost) is looked up by its client order id in the snapshot and in the order list of the window.
4. Hand over, oldest first, through the same mapping the live events use:
   - deals: orders TickBrew tracks get their `OrderFilled`; the rest go as order and fill reports;
   - orders that ended: their canceled, expired or rejected state; an order not found anywhere keeps its state and
     is logged;
   - open orders: unknown to the client, reported as new; known, with their current price and quantity.
5. The held events, dropping what steps 1-4 already delivered.
6. Compare the snapshot's positions with NautilusTrader's open positions of the account (id, side, volume). A difference that
   the held events do not explain means the catch-up is not complete.

A failed read (the link dropped again, a timeout) ends the attempt; the next `Connected` starts again with the same window
start. While the link is up a failed attempt is retried with the session's backoff.

## What the user sees

- From `Disconnected` until a catch-up completes, the account is `catching_up`. The state is shared by the adapter with the
  engine, like the owners.
- **Panic close.** It never waits to act: it cancels and closes at once everything known. While the account is
  `catching_up` it does not end: when the catch-up completes it plans again what appeared, under the account's
  authority. If the deadline passes first, `clx_summary` lists the account in `incomplete_accounts` with the reason, the
  Gateway answers `complete: false`, and the CLI exits 5: "everything known was closed, but the account could not be
  checked" is never shown as success. An account whose link is down keeps today's `not_closed`, and is listed as well.
- Order and position records change through the ordinary lines: no new kind of event.

## Limits

- A deal older than the window's margin that the venue adds late is not found; the comparison of step 6 reveals it.
- Simulated accounts have no link and never enter this state.

## Units

| Unit | Crates | Risk |
| --- | --- | --- |
| T11a | ctrader-adapter: catch-up in the pump, shared state | items 1, 4 |
| T11b | proto, engine: panic close waits for it, `incomplete_accounts`; end-to-end test with a cut link | items 1, 4 |
| T11c | gateway, CLI: `incomplete_accounts` to `complete: false`, docs | item 2 |

Each unit is tested against the fake server only. A run on demo 49906084 with a cut link needs the maintainer's
authorization.
