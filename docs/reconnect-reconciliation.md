# Catching up after a lost cTrader link (phase 2, T11)

Status: design, revised after two Neon reviews (L78, L79). Source: L76 and L77 of `odd/tasks/phase2-clx-netting.md`; it replaces the plan of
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
5. Nothing whose side or size is computed from positions is sent on a picture known to be old: it waits, briefly, until the
   account has caught up. The panic close is the one exception, at its deadline.

## Account link state

One value per cTrader account, written by the adapter and the node thread, read by the engine:

| State | From | Meaning |
| --- | --- | --- |
| `current` | startup reconciliation, or a catch-up or comparison that agrees | the engine knows what the venue knows |
| `catching_up` | `Disconnected`, or `Lagged` | something may be missing; with the link up, a catch-up is running or being retried |
| `incomplete` | a comparison that still differs, or a catch-up that read everything, and a record could not be converted or a position still differs from the venue | the difference is known and logged; retrying the same reads cannot fix it |

A catch-up starts on `Connected` whenever the state is not `current` (a lost `Disconnected` event does not matter), and at once
on `Lagged` with the link up. `Fatal` or a closed session ends the retries. `incomplete` becomes `current` with the next catch-up
that agrees, except for what the startup left out of an open order (below).

## Noticing a silent loss

A link can die without a close or a reset (network gone, suspended router). A write then still succeeds into the socket's buffer,
so the session measures what it receives. `SessionConfig::silence_timeout` (default 30 s) counts from the last frame of any
kind received on the connection: after half of it the session sends one `ProtoOAVersionReq` (read only, no account), and when
the whole of it passes with nothing received the connection is lost and takes the ordinary path (`Disconnected`, then the backoff). A write
that does not finish within the same time is a lost connection too: its deadline is that of the silence, counted from the last frame and not
from the start of the write, so a blocked write never postpones the notice. A frame that is already there when the time passes proves the link
alive and wins over the deadline. Until then the last known state is shown as current: at most the silence timeout.

## Window

From the last venue time the client is known to be complete at, minus 60 s, to the local time plus 60 s (the local clock may be
behind the venue's). Complete at: the startup reconciliation; then, while `current`, each execution processed; then the end of
each finished catch-up. It never moves during a catch-up. The local clock never sets it: for the startup it is the newest venue
time among the deals, orders and positions that were read, and at least the start of the startup's own deal window plus 60 s. Starting earlier
would hand over deals the startup never read, and a close whose opening is missing would open a position that does not exist. Deal and order
lists are both read in ranges of at most one week. What a read can answer:

- A failed or truncated read (`fills_between` must report a page it cannot continue from, instead of returning what it has) makes
  the attempt fail; it is retried with the session's backoff while the link is up.
- Records of symbols that are not configured are out of scope and ignored.
- A configured symbol's record that cannot be converted is permanent: everything else is applied, and the state ends `incomplete`.

## Steps

Session events keep being read during an attempt and are held in order until step 5; if the attempt fails they are processed at
once, in order, so nothing starves between retries. The pump has no access to NautilusTrader's cache (it lives on the
node thread), so steps 3 and 6 use the node thread.

1. The deal list, then the order list of the window (paged, read only, already on the request allow-list; the order list comes
   newest first).
2. The reconcile snapshot, after them: open orders, open positions, labels and entry prices.
3. `ProtoOAOrderDetailsReq` for each order still without an answer: the order of a deal that neither the order list nor the snapshot
   has, each order whose executed volume is larger than that of its deals read so far (an older partial fill, or a fill between two
   reads), and each order that NautilusTrader holds as not ended, at the venue or in flight to it, whoever placed it (the node thread gives
   the list, within 2 s, or the attempt fails). Orders are matched by venue id, then by client order id, then a close by its position; each order
   of the node matches one venue order at most. The position decides only for a close without a venue id and a venue closing order that
   carries no client order id and has no deal already delivered. When this step brought deals, the snapshot is read again, so it is never older than them. What the venue does not know keeps its state and is logged.
4. Hand over. Position owners come from the snapshot's labels; for a position that is not in it and has no recorded owner, from its
   oldest opening deal (a deal carries its order's label, so a later add proves nothing). Then one report per order, oldest first (deals by time, opening before
   closing, then deal id): `ExecutionReport::OrderWithFills` with the order and its deals, for TickBrew's and external orders alike. A
   report matched to a TickBrew order carries its client order id, on the order and on its fills, also when the venue
   sent none. Read in NautilusTrader 0.69.0:
   - the engine applies accepted, fills and end state in order, ignores a repeated `trade_id` and refuses transitions that go backwards;
   - a fill report alone creates an external order as `reduce_only`, so it cannot open a position: it is used only for the
     closes the venue generates itself (`STOP_LOSS_TAKE_PROFIT`), as the live path does;
   - `requires_authoritative_fills` must be `true` for this client: otherwise a filled quantity without its deal becomes an
     invented fill.
   An ended order the node does not know is not reported without a new fill: it would stay open for ever. An ended order whose
   deals are still missing is not taken as ended: it stays tracked and its later events are delivered.
   The adapter's own tracking follows: cleared for an order that ended, close locks included; bound to the venue id for one still open.
5. The held events. A fill already delivered is dropped by deal id. An event without a deal is dropped only when step 4 reported the
   order as ended, when it is an `ORDER_ACCEPTED` of an order step 4 reported, or an `ORDER_REPLACED` strictly older than what was
   reported. A refused cancel is never dropped.
6. The node thread compares its open positions of the account with the snapshot (id, side and volume; on a natively netted
   account, net volume per instrument), leaving out positions that a later event touched. Reports are applied asynchronously, so it
   compares again until both agree (`current`) or 2 s pass (`incomplete`, and the log names what differs).

   Only positions the venue reports open are compared: the empty placeholder of a pending order and a closed position are none, and one in error
   or with an unknown status or a negative volume is a difference. Only an executed deal touches a position (or its instrument): an accepted,
   replaced or canceled order changes none, whatever ids it carries. What was left out because a deal touched it is not proven, so another comparison follows.

### The same comparison without a lost link

NautilusTrader 0.69.0 dates the synthetic opening of a position found at the venue with the local clock, not with the
venue's time. A fill that reaches it as a report (`fill.reconciliation`) and is older than that opening updates its order but not
the position (`fill_precedes_reconciled_position`; found with T12, L81, L84). It happens with the local clock ahead of the venue, or with a deal
between the startup snapshot and the opening. Skipping logs nothing; an error is logged only when a position report follows.

What arrives as a report is every fill of an order this process did not send: external orders, closes the venue generates, **TickBrew's own
orders left working across a restart**, and all that step 4 hands over. Only live fills of orders sent since the engine started
are order events and are never skipped. A fill report without its order is compared with every position of the instrument, also on a
hedging account, so the fill of one position can be skipped because of another's opening.

So step 6 also runs, with a fresh snapshot, once after the startup reconciliation and after each fill delivered as a report on an account
that is `current`, whoever owns it; fills that come together share one comparison, and one that arrives while a snapshot is
being read asks for another. The state stays `current` while it runs and becomes `incomplete` if
the difference remains after the 2 s. Nothing is corrected by inventing a fill (rule 1): a restart of the engine takes the venue's picture again.

### Partial fills older than the startup's window

At startup an open order may have executed more than its deals in the window. Its details are read, the snapshot's own record of the order is kept,
and its deals are taken, oldest first, only up to the executed volume of that record: a later one belongs to the live
stream. A deal older than the window is handed over only on a hedging account and only when its position is in the snapshot; otherwise its closing
deals are missing and it would open a position that does not exist. Then it is left out, logged, and the account ends `incomplete`. An order
the venue no longer knows keeps the snapshot's record.

Only the startup decides about deals older than its own window. A later catch-up may read one again, with the details of a partly filled
order: unless the startup handed it over, it is left out and logged, on every kind of account, because the startup's positions already
contain it, and that catch-up ends `incomplete`. A deal left out still counts as read when an order is checked for missing deals. When the startup left a deal out, the
account is `incomplete` from that moment, not only after the comparison that follows, which still runs. It stays so until the engine restarts: no catch-up
hands that deal over, so its order keeps showing less than the venue executed, and step 6 compares positions only and would not see it. A catch-up that
was already reading when the startup finished does not clear it either.
Only executed deals count anywhere here, and a position counts as present only when the venue reports it open.

### Positions whose opening is older than the startup's window

A deal in the window may close a position that was opened before it. Handed over alone it opens a position that does not exist, on the
opposite side; NautilusTrader corrects a position the venue reports, but not one that is gone (found by T11a2's restart test, L91). So the startup hands
over deals only where they explain the position, and otherwise the snapshot alone decides:

- Hedging account: the executed deals of a position, oldest first, never take its volume below zero. If they do, all its deals are left out.
- Natively netted account: when the snapshot has no open position of an instrument, the net volume of its deals is zero. If it is not, all its deals are left out.

This is no difference with the venue, so the account stays `current`. The exception is a deal of an order that is still open: its order would show less than the
venue executed, so the account ends `incomplete`, until the engine restarts. A deal whose side is unknown explains nothing and is reported as a record that
cannot be converted. A deal left out here is settled: it is logged once, counts as read, and no later catch-up nor live event hands it over.

## While an account is not `current`

| Action | Link up, `catching_up` | `incomplete` |
| --- | --- | --- |
| Order or modify on a `raw` account, a local order of a `raw` account that triggers, conversion of a stop | as `current`: nothing in them depends on the positions | as `current` |
| `close`, `keep`, and every order of a `netting` account | refused with `invalid_state`: "the account is catching up after a lost link" | as `current` |
| Held order of a `netting` account that triggers | waits in its queue; planned against the positions of the moment it goes on | as `current` |
| Entry leg of a reversal | waits; its existing check (every close filled and the virtual position flat) runs after the catch-up, and stops it as today if it fails | as `current` |
| Cancel | sent | sent |
| Panic close | below | below |

With the link down nothing changes: orders fail as today, and the panic close reports `not_closed`. `incomplete` does not block
the user: refusing closes for a difference that cannot be repaired would be worse. It is shown in the log and by the
panic close.

NautilusTrader's own in-flight check (`inflight_check_interval_ms`, 2 s by default) invents a rejection of a cancel or modify that has no answer
after about 25 s, also with the link down. That contradicts rule 1 and phase 1's "unknown outcomes stay visible as unknown". T11a
proves it with a test and turns it off (`0`).

## Panic close

- Link down: as today, `not_closed`, over at once.
- `catching_up` with the link up: the cancels of every known order go out at once. The cancel phase then also waits for the
  catch-up, within its existing deadline. When it ends, the orders are planned again (an order already in the plan is not repeated), the
  new ones are canceled, and the close phase starts with the venue's real volumes. If the deadline passes first, the
  closes go out with what is known. The total stays within the two phases the Gateway already waits for.
- A catch-up has ended only when the link is up and the state is not `catching_up`. A link that drops again during the panic close ends nothing: no
  plan runs for it and nothing is sent to it; what was not sent is `not_closed`.
- While a catch-up runs nothing new is planned, with either authority: its reports arrive one by one, and a position seen halfway may already be closed. What the
  panic close already knew is still sent. The one plan with what is known is the start of the close phase when the cancel deadline passes first.
- An order the venue has not acknowledged when the cancel deadline passes during a catch-up waits in the close phase: the catch-up may bring its id, and then it is canceled.
- An order found when the deadline of the cancel phase passes is not given up: it is canceled in the close phase, within that phase's deadline.
- If the closes went out on the old picture, the close phase does not end before the catch-up does, within its own deadline. Then
  the account is planned again: every working order without an action is canceled, and every position that is still open gets a close with a new
  `child_command_id`, unless a close of it is in flight: the adapter allows one at a time, because it could not tell their events apart, and a request without
  an answer is never sent twice. When that close ends and the position is still open (it grew, or it filled in part), the position is planned again for what remains; that is a new
  action, not a resend. What the plan knew before the catch-up decides nothing: a position with the same volume as before may have flipped its side, closed and
  opened again, or turned out to be TickBrew's own, and it gets its one new close too. A close adopted from a client that was refused meanwhile adds no second one. An
  order that was left because its owner was unknown is canceled if the catch-up brings TickBrew's label. After that one, only a change (side, volume, or a close that
  filled in part) asks for another, so a venue that refuses is not asked again and again; this holds too among the panic closes
  that went through the same catch-up: when the venue refuses the newest close one of them sent after it, for the side and volume the position still has, none of them sends another, also when a
  client's close of the same volume was refused in between. A panic close that starts after the catch-up is a new request: it may send a close of its own. Each action keeps its own result. The phase never ends on the result of a close before this last plan has run. A position that is still open at the deadline
  is never reported as `closed`.
- An account that is not `current` with its link up, either when its own part of the panic close ended or when the whole panic close ends, is listed in
  `incomplete_accounts` of the last `clx_summary` line: `[{"account","reason"}]`, omitted when empty; reasons are short fixed
  texts, so a line always fits its frame. The Gateway translates the account to its path, copies the list to its reply and answers
  `complete: false`; the CLI prints it in `clx_done` and exits 5. "Everything known was closed, but the account could not be checked"
  is never shown as success.

## Showing it

Positions keep their last known state while the cTrader link is down, so the picture says how old it can be (L100):

- Engine line `account_link`: `{"v":1,"type":"account_link","account":"CT-1","state":"current","connected":true,"ts_event":<ns>}`. `state` is the account link
  state above, `connected` whether the venue link is up. Only accounts with a venue link have one: simulated accounts never do. Sent when either value changes,
  never repeated without a change; the engine keeps the last one of each account and sends it after `hello` and the `account_update` on every new connection.
  A link that goes down is announced at once: it does not wait for a position, an order or a comparison.
- Gateway: `<account>/link`, read and watch like `<account>/balance` (right `read`; `404` until the account has one, so also for a simulated
  account while the engine link holds):
  `{"path":"<account>","state":"current","connected":true,"ts_event":<ns>}`; the watch message has `"type":"link"`. The read bodies of the account,
  `positions`, `raw_positions` and `orders` carry the same `"link":{"state","connected","ts_event"}` when the account has one, and omit it otherwise.
- With the engine link lost the Gateway knows nothing: every account, also a simulated one, says `state` `unknown` and `connected` false.
  Only the Gateway reports `unknown`, and only for the loss of its engine.
- It is information: what is refused while catching up does not change.

## Limits

- Simulated accounts have no venue link and are `current` while the engine link holds. Its loss makes them `unknown`, like every account.
- On a natively netted account, a position closed between the startup's deal list and its snapshot has its opening left out, and the close then arrives
  live and opens the opposite side. On any account, a position opened before the window and closed while the startup reads does the same. The comparison after that fill ends `incomplete`; a restart takes the venue's picture.
- An account whose fills keep arriving closer together than one read plus the comparison's 2 s wait postpones the verdict of the comparison until they
  pause. During a catch-up the account says `catching_up` until then; in the comparison without a lost link it keeps saying `current`, so a difference
  shows only after the pause.
- The broker's entry price shown on a position can go back to an older value when a deal arrives while the startup, or a targeted report, reads its snapshot. The
  next event or snapshot corrects it. It is display only: volumes, orders and closes never use it.
- History older than the window is not searched: a position it would explain ends as `incomplete`, which is what it is.

## Units

| Unit | Crates | Risk |
| --- | --- | --- |
| T11a1 | ctrader-adapter: state, reads, hand-over, held events, with a trait or channel for what the node thread answers | items 1, 4 |
| T11a2 | engine: the open orders and the comparison on the node thread, in-flight check, end-to-end test with a cut link | items 1, 4 |
| T11b | proto, engine: what waits or is refused while catching up; panic close, `incomplete_accounts` | items 1, 4 |
| T11c | gateway, CLI: `incomplete_accounts`, docs | item 2 |
| T11d | ctrader: a link lost in silence (§ Noticing a silent loss) | item 4 |
| T11e | engine: client order ids that two programs do not share: a random tag of 24 bits per engine start, so two starts on one day coincide about 6 times in 100 million, and NautilusTrader then refuses the repeated id and nothing is sent | item 3 |
| T11f1, T11f2 | proto and engine, then gateway: § Showing it | none |

Each unit is tested against the fake server, with the link cut by its fault switches. A run on demo 49906084 with a cut
link needs the maintainer's authorization.
