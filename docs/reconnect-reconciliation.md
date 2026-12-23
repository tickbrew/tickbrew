# Catching up after a lost cTrader link (phase 2, T11)

Status: design, revised after Neon's review (L78). Source: L76 and L77 of `odd/tasks/phase2-clx-netting.md`; it replaces the plan of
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
5. Nothing that adds or closes exposure is sent on a picture known to be old: the account waits, briefly, until it has caught up.

## Account link state

One value per cTrader account, written by the adapter and the node thread, read by the engine:

| State | From | Meaning |
| --- | --- | --- |
| `current` | startup reconciliation, or a finished catch-up | the engine knows what the venue knows |
| `catching_up` | `Disconnected`, or `Lagged` | something may be missing; with the link up, a catch-up is running or being retried |
| `incomplete` | a catch-up that read everything and still differs from the venue | the difference is known and logged; retrying the same reads cannot fix it |

A catch-up starts on `Connected` whenever the state is not `current` (a lost `Disconnected` event does not matter), and at once
on `Lagged` with the link up. `Fatal` or a closed session ends the retries. `incomplete` becomes `current` with the next catch-up
or comparison that agrees.

## Window

From the last venue time the client is known to be complete at, minus 60 s, to the local time plus 60 s (the local clock may be
behind the venue's). Complete at: the startup reconciliation; then, while `current`, each execution processed; then the end of
each successful catch-up. It never moves during a catch-up. A read that could not page to its end, or a deal or order that
could not be converted, makes the attempt fail: `fills_between` must say so instead of returning what it has.

## Steps

Session events keep being read while this runs and are held in order until step 5. The pump has no access to NautilusTrader's
cache (it lives on the node thread), so steps 3 and 6 use the node thread.

1. Order list and deal list of the window (both paged, read only, already on the request allow-list).
2. The reconcile snapshot, after them: open orders, open positions, labels and entry prices.
3. The node thread gives the orders of the account that NautilusTrader holds as not ended and that are at the venue or in flight
   to it, whoever placed them. Each one that neither the lists nor the snapshot explain is asked by
   `ProtoOAOrderDetailsReq`. An order without a venue id is matched by client order id; a close, also by its position, as the live
   path does. What the venue does not know keeps its state and is logged.
4. Hand over. Owners are recorded first, from positions, orders and the labels on opening deals. Then one report per order,
   oldest first (deals by time, opening before closing, then deal id): `ExecutionReport::OrderWithFills` with the order and its deals, for
   TickBrew's and external orders alike. NautilusTrader applies accepted, fills and end state in order, ignores a repeated
   `trade_id`, and refuses transitions that go backwards. Facts it depends on, read in 0.69.0:
   - a fill report alone creates an external order as `reduce_only`, so it cannot open a position: it is used only for the
     closes the venue generates itself (stop loss, take profit), as the live path does;
   - `requires_authoritative_fills` must be `true` for this client: otherwise a filled quantity without its deal becomes an
     invented fill;
   - the adapter's own tracking of an order that ended is cleared, close locks included.
5. The held events. A fill already delivered is dropped by deal id. An event without a deal is dropped when it is not newer than
   the state already reported for its order; the rest goes through the ordinary path.
6. The node thread compares its open positions of the account with the snapshot (id, side, volume), leaving out positions that a
   later event touched. Reports are applied asynchronously, so it compares again until both agree or 2 s pass. A position that still
   differs is read once more by its own deal and order lists (this finds what is older than the window) and handed over
   the same way. If it still differs the state is `incomplete` and the log names it; otherwise `current`.

An attempt that fails while the link is up is retried with the session's backoff.

## While an account is not `current`

| Action | Link up, `catching_up` | `incomplete` |
| --- | --- | --- |
| Submit, modify, close, keep | refused with `invalid_state`: "the account is catching up after a lost link" | as `current` |
| Cancel | sent | sent |
| Held order that triggers, reversal entry, market leg of a conversion | waits; evaluated against the positions of the moment it goes on | as `current` |
| Panic close | below | below |

With the link down nothing changes: orders fail as today, and the panic close reports `not_closed`. `incomplete` does not block
the user: refusing closes for a difference that cannot be repaired would be worse. It is shown in the log and by the
panic close.

NautilusTrader's own in-flight check (`inflight_check_interval_ms`, 2 s by default) invents a rejection of a cancel or modify that has no answer
after about 25 s, also with the link down. That contradicts rule 1 and phase 1's "unknown outcomes stay visible as unknown". T11a
proves it with a test and turns it off if so.

## Panic close

- Link down: as today, `not_closed`, over at once.
- `catching_up` with the link up: the cancels of every known order go out at once. The cancel phase then also waits for the
  catch-up, within its existing deadline. When it ends, the orders are planned again (an order already in the plan is not repeated), the
  new ones are canceled, and the close phase starts with the venue's real volumes. If the deadline passes first, the
  closes go out with what is known. The total stays within the two phases the Gateway already waits for.
- After closing on an old picture, a position that is still open with a different volume when the catch-up ends within the close
  deadline gets one new close, with a new `child_command_id`: a different volume is a new action, not a resend.
- An account that was not `current` when its closes began, or is not when the panic close ends, is listed in
  `incomplete_accounts` of the last `clx_summary` line: `[{"account","reason"}]`, omitted when empty; reasons are short fixed
  texts, so a line always fits its frame. The Gateway translates the account to its path, copies the list to its reply and answers
  `complete: false`; the CLI prints it in `clx_done` and exits 5. "Everything known was closed, but the account could not be checked"
  is never shown as success.

## Limits

- Simulated accounts have no link and are always `current`.
- History older than the window is read only for positions that differ, not for orders of positions that already closed.

## Units

| Unit | Crates | Risk |
| --- | --- | --- |
| T11a | ctrader-adapter: state, reads, hand-over, held events; engine: the open orders and the comparison on the node thread, in-flight check | items 1, 4 |
| T11b | proto, engine: what waits or is refused while catching up; panic close, `incomplete_accounts` | items 1, 4 |
| T11c | gateway, CLI: `incomplete_accounts`, docs | item 2 |

Each unit is tested against the fake server, with the link cut by its fault switches. A run on demo 49906084 with a cut
link needs the maintainer's authorization.
