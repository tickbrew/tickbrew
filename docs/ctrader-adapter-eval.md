# cTrader adapter evaluation

Status: study and design (ctrader-eval T2, S4). No code, no live connection, no credential. A prototype is decided
after this document.

Sources and conventions:

- `proto:<file>:<line>` refers to [spotware/openapi-proto-messages](https://github.com/spotware/openapi-proto-messages)
  at commit `a9676f2` (HEAD on 2026-12-10), the official schema, MIT licensed (`LICENSE`: "Copyright (c) 2021
  Spotware").
- `nt:<crate>/<path>:<line>` refers to the NautilusTrader 0.69.0 crates in the local cargo registry.
- Web pages were read on 2026-12-10. A claim without a primary source is marked **unverified**.

## 1. Verdict

**Conditional go.** The cTrader Open API gives everything a NautilusTrader data and execution adapter needs:
streaming quotes, symbol metadata, order entry with client order ids, asynchronous execution events, a reconcile
snapshot and paged deal history. It also exposes raw position and deal data rich enough for TickBrew's position
views and campaign breakeven (section 9). The conditions:

1. Spotware approves an Open API application for the maintainer's cTrader ID (manual review, duration
   unverified).
2. The adapter is written in Rust against the MIT `.proto` files; no existing crate is adopted as a dependency
   (section 8).
3. Decimal conversion follows section 4: the wire has three price encodings, one of them a `double`.
4. Every test runs on a demo account (Fusion Markets or FP Markets, L4); the maintainer's funded accounts are never
   connected by this feature.

## 2. Transport, framing and heartbeat

| Topic | Finding | Source |
| --- | --- | --- |
| Endpoints | `demo.ctraderapi.com` and `live.ctraderapi.com`; port 5035 for Protobuf, 5036 for JSON; both ports accept TCP and WebSocket. Demo and live are separate: one connection cannot serve both. | [Proxies and endpoints](https://help.ctrader.com/open-api/proxies-endpoints/) |
| TCP framing | Each message is a 4-byte length followed by the serialized `ProtoMessage`; the SDK writes `BitConverter.GetBytes(len).Reverse()`, so big-endian on little-endian hosts. TLS is used by both official SDKs (`SslStream`). | [Send and receive Protobuf](https://help.ctrader.com/open-api/sending-receiving-protobuf/) |
| WebSocket | One serialized message per WebSocket message; no length prefix. Binary vs text frame for Protobuf: **unverified**, check in the prototype. | same page |
| Envelope | `ProtoMessage { payloadType, payload, clientMsgId }`; `clientMsgId` is echoed on the response. | `proto:OpenApiCommonMessages.proto:13` |
| Heartbeat | "keep sending a heartbeat event (ProtoHeartbeatEvent) every 10 seconds". | [Establish a connection](https://help.ctrader.com/open-api/connection/), `proto:OpenApiCommonMessages.proto:29` |

Consequence for the adapter: `nautilus-network`'s `SocketClient` frames messages by a byte **suffix**
(`nt:nautilus-network/src/socket/config.rs:61-62`), which does not fit a length prefix. Two routes:

- **WebSocket (recommended for the prototype):** `nautilus-network`'s `WebSocketClient`
  (`nt:nautilus-network/src/websocket/client.rs:2487`, `send_bytes` at `:3672`) gives send helpers and, per the
  scout, TLS and reconnect with backoff (**unverified** in source); each Open API message is one WebSocket message.
- **Raw TLS TCP:** `tokio-rustls` plus a length-delimited codec; more code, no gain shown yet.

## 3. Registration, OAuth and demo accounts

- **Application.** Anyone with a cTrader ID (cTID) can create an application; it is not tied to a broker, and
  by default it works with "all trading accounts of any cTrader-affiliated brokers"
  ([Getting started](https://help.ctrader.com/open-api/)). This answers L4: one application serves both Fusion
  Markets and FP Markets accounts. Spotware reviews each application before it can be used ("After receiving
  approval from Spotware…", [Create your application](https://help.ctrader.com/open-api/creating-new-app/)); the
  review time is **unverified**. A new application is "submitted" until Spotware reviews it and answers by email,
  approving it or asking for details; a detailed description speeds the review. Redirect URIs are added after the
  approval and can change at any time; the default one works only in the Playground
  ([Register a new application](https://help.ctrader.com/open-api/api-application/)).
- **OAuth 2.0.** The user grants access at
  `https://id.ctrader.com/my/settings/openapi/grantingaccess/?client_id=…&redirect_uri=…&scope=…`, scope
  `accounts` (read only) or `trading`. The authorization code lives one minute and is exchanged at
  `GET https://openapi.ctrader.com/apps/token`. The access token lasts 2,628,000 s (about 30 days); the refresh
  token does not expire and is rotated on refresh, by HTTP or by `ProtoOARefreshTokenReq`
  ([App and account authentication](https://help.ctrader.com/open-api/account-authentication/),
  `proto:OpenApiMessages.proto:430`). Accounts created after the grant need a new grant (same page).
- **Session handshake.** `ProtoOAApplicationAuthReq` (client id and secret), then
  `ProtoOAGetAccountListByAccessTokenReq`, then `ProtoOAAccountAuthReq` per `ctidTraderAccountId` (same page).
  `ProtoOAAccountsTokenInvalidatedEvent` signals a revoked token (`proto:OpenApiMessages.proto:62`).
- **Demo is enough.** Spotware recommends demo accounts for development and imposes no restriction
  ([Getting started](https://help.ctrader.com/open-api/)). The first redirect URI of an application is the
  Playground, for testing only (account-authentication page): the prototype can obtain its first token there
  without running a web server.
- **Secrets.** Client secret, access and refresh tokens are credentials: they stay outside the workspace
  (`CLAUDE.md` rule 7), for example in `~/.config/tickbrew/ctrader-demo.toml` with mode 600, and never in logs.

## 4. Market data and the wire rule

TickBrew's wire rule: prices are decimal strings, timestamps are integer nanoseconds.

| Data | Encoding | Source | Conversion |
| --- | --- | --- | --- |
| Spot bid, ask, session close | `uint64` in 1/100000 of a price unit | `proto:OpenApiMessages.proto:484` | exact: integer / 10^5, then round to `digits` |
| Spot timestamp | `int64` "Unix time"; the unit is not stated on the field (other time fields of the schema are ms) | `proto:OpenApiMessages.proto:479-489` | assumed ms × 10^6; **unverified**, confirm in the prototype |
| Trend bar | `low` integer 10^5; `deltaOpen/High/Close` unsigned deltas from `low`; `utcTimestampInMinutes` | `proto:OpenApiModelMessages.proto:592-600` | prices exact; time = minutes × 60 × 10^9 ns |
| Historical ticks | `ProtoOATickData { timestamp, tick }`: the first element is absolute, later ones are deltas from the previous element (timestamp stated in the `.proto`; price delta per Spotware staff, **unverified** in the schema). The schema comment says both "chronological order" and "newest first". | `proto:OpenApiMessages.proto:563`, `proto:OpenApiModelMessages.proto:616-618`, [forum](https://community.ctrader.com/forum/connect-api-support/22598), [Attain symbol data](https://help.ctrader.com/open-api/symbol-data/) | prices: running sum, then / 10^5; time: running sum of ms × 10^6 ns; order to confirm on a demo response |
| Order and position prices | `double` (`limitPrice`, `stopPrice`, `stopLoss`, `takeProfit`, `ProtoOAPosition.price`, `ProtoOADeal.executionPrice`) | `proto:OpenApiMessages.proto:90-91`, `proto:OpenApiModelMessages.proto:367` | outgoing: decimal string → `f64` only after rounding to `digits`; incoming: `f64` → decimal rounded to `digits` (never printed with Rust's shortest repr) |
| Relative SL/TP | `int64` in 1/100000 | `proto:OpenApiMessages.proto:102` | exact |
| Volume | `int64` in cents of a unit (1000 = 10.00 units); `minVolume`, `stepVolume`, `maxVolume` in cents | `proto:OpenApiMessages.proto:89`, `proto:OpenApiModelMessages.proto:133-135` | exact: integer / 100 |
| Money | `int64` scaled by `10^moneyDigits` (balance, commission, swap, gross profit) | `proto:OpenApiModelMessages.proto:298`, `:560-570` | exact |
| Symbol | `digits` (display decimals), `pipPosition`, `lotSize` in cents; base and quote asset ids on the light symbol; asset names from the asset list | `proto:OpenApiModelMessages.proto:124-127`, `:154`, `:169-174`, `:116`; requests `ProtoOASymbolsListReq`, `ProtoOASymbolByIdReq`, `ProtoOAAssetListReq` at `proto:OpenApiMessages.proto:207`, `:224`, `:192` | tick size from `digits`; the Nautilus instrument (and the multiplier `m` of section 10) from lot size and assets |

Historical ticks are limited to a one-week window per request and paged by `hasMore`
([Attain symbol data](https://help.ctrader.com/open-api/symbol-data/)).

**The `double` risk.** Order prices go out as IEEE 754 doubles. A price rounded to the symbol's `digits` (at most 5
for the 10^5 scale) survives the round trip when the adapter rounds on both sides; the adapter must never pass an
unrounded `f64` into a Nautilus `Price`.

## 5. Orders and executions

- **Order types** (`proto:OpenApiModelMessages.proto:319-326`): `MARKET`, `LIMIT`, `STOP`,
  `STOP_LOSS_TAKE_PROFIT`, `MARKET_RANGE`, `STOP_LIMIT`. (The scout listed `MARKET_ON_OPEN` as an order type; the
  schema has it only as a time in force.)
- **Time in force** (`:329-335`): `GOOD_TILL_DATE`, `GOOD_TILL_CANCEL` (default), `IMMEDIATE_OR_CANCEL`,
  `FILL_OR_KILL`, `MARKET_ON_OPEN`.
- **Amend and cancel:** `ProtoOAAmendOrderReq` (volume, prices, expiry, SL/TP; `proto:OpenApiMessages.proto:135`),
  `ProtoOACancelOrderReq` (`:127`), and `ProtoOAClosePositionReq` with a volume for full or partial closes
  (`:172-177`).
- **Events:** orders get no synchronous status reply. `ProtoOAExecutionEvent` (`:112-124`) carries the execution
  type (`ORDER_ACCEPTED`, `ORDER_FILLED`, `ORDER_PARTIAL_FILL`, `ORDER_REPLACED`, `ORDER_CANCELLED`,
  `ORDER_EXPIRED`, `ORDER_REJECTED`, `ORDER_CANCEL_REJECTED`, swap and cash events;
  `proto:OpenApiModelMessages.proto:426-442`) with the order, the deal and the position, and `isServerEvent` for
  stop-outs. Validation errors arrive as `ProtoOAOrderErrorEvent` (`proto:OpenApiMessages.proto:321`). Mapping to
  Nautilus order events: `ORDER_ACCEPTED` → `OrderAccepted`; `ORDER_FILLED` and `ORDER_PARTIAL_FILL` →
  `OrderFilled` (one per deal); `ORDER_REPLACED` → `OrderUpdated`; `ORDER_CANCELLED` → `OrderCanceled`;
  `ORDER_EXPIRED` → `OrderExpired`; `ORDER_REJECTED` → `OrderRejected`; `ORDER_CANCEL_REJECTED` →
  `OrderCancelRejected`; an order error event, correlated by `clientMsgId`, → `OrderRejected`,
  `OrderModifyRejected` or `OrderCancelRejected` by the request it answers. Swap, deposit and bonus events are
  account events, not order events. A request with no event before a timeout is an **unknown outcome** and is
  never resent (TickBrew invariant).
- **Client order ids:** `clientOrderId` up to 50 characters (`proto:OpenApiMessages.proto:101`); Nautilus
  `ClientOrderId` values fit when TickBrew keeps them short. `label` (100) can carry a strategy tag.
- **Hedging vs netting:** `ProtoOATrader.accountType` is `HEDGED` (default), `NETTED` or `SPREAD_BETTING`
  (`proto:OpenApiModelMessages.proto:263-267`, `:293`). Hedged maps to Nautilus `OmsType::Hedging` with the
  cTrader `positionId` as venue position id; netted maps to `OmsType::Netting`. Nautilus documents Hedging as
  "by position/ticket ID, or tracked virtually" (`nt:nautilus-model/src/enums.rs:1157-1167`).
- **Not modeled by Nautilus:** cTrader's server-side break-even protection on a position
  (`ProtoOAv1BreakEvenProtection`, a stop moved to entry plus pips; `proto:OpenApiModelMessages.proto:778`) is a
  stop feature, unrelated to the campaign breakeven. TickBrew ignores it in v0.

## 6. Reconciliation after reconnect

cTrader sources:

- `ProtoOAReconcileReq` → open positions and pending orders (`proto:OpenApiMessages.proto:304-317`).
- `ProtoOAOrderListReq` (`:351`) and `ProtoOADealListReq` (`:332`, paged by `hasMore`) → order and deal history
  by time; `ProtoOADealListByPositionIdReq` (`:721`) → the deals of one position.

Mapping to the NautilusTrader 0.69.0 report flow (from the Hydrogen scout, spot-checked at
`nt:nautilus-common/src/clients/execution.rs:107` and `:458`):

| Nautilus method | cTrader source |
| --- | --- |
| `generate_order_status_reports` | reconcile (open) + order list (closed within the lookback) |
| `generate_order_status_report` | `ProtoOAOrderDetailsReq` (order and its deals; `proto:OpenApiMessages.proto:740`) |
| `generate_fill_reports` | deal list (filled and partially filled deals) |
| `generate_position_status_reports` | reconcile positions, one report per `positionId` on hedged accounts |
| `generate_mass_status` | default implementation joins the three above |

Startup reconciliation calls `generate_mass_status`; NautilusTrader has no reconnect hook that calls it again
(scout, `nt:nautilus-live/src/node/mod.rs:919-1009`, not spot-checked). The adapter must therefore, on every
reconnect, re-authenticate, send a reconcile request, fetch deals and orders (`ProtoOAOrderListReq`) since the last
seen execution time, query `ProtoOAOrderDetailsReq` for every locally open order missing from the reconcile
response (it was filled, canceled or expired while disconnected), and push the resulting reports through the
execution event emitter. TickBrew's engine runs with `with_reconciliation(false)`
today (`crates/tickbrew-engine/src/node.rs:329`); a live adapter needs it on.

## 7. NautilusTrader integration

From the scout, spot-checked at the lines noted:

- A venue adapter implements `DataClient` (`nt:nautilus-common/src/clients/data.rs:61`) and `ExecutionClient`
  (`nt:nautilus-common/src/clients/execution.rs:107`) plus a `DataClientFactory` and an `ExecutionClientFactory`
  (`nt:nautilus-common/src/factories/client.rs:48`, `:76`), and is registered with
  `LiveNodeBuilder::add_data_client` / `add_exec_client` (`nt:nautilus-live/src/node/builder.rs:440`, `:490`).
- The crates TickBrew depends on contain no live venue adapter; the sandbox execution client is the nearest Rust
  example (scout, `nt:nautilus-sandbox/src/execution.rs:786`). NautilusTrader does publish venue adapter crates at
  0.69.0, for example `nautilus-okx` and `nautilus-bybit` (crates.io, 2026-12-10); whether they implement these
  traits in pure Rust is **unverified**. Read one of them before writing the adapter.
- `nautilus-network` provides the WebSocket client and a GCRA `RateLimiter`
  (`nt:nautilus-network/src/ratelimiter/mod.rs:155`); retry and backoff helpers and keyed per-second quotas come
  from the scout and are **unverified** in source.

How it plugs into TickBrew: `crates/tickbrew-engine/src/node.rs` builds a `LiveNode` in `Environment::Sandbox`
with simulated execution clients (`:325-337`, `OmsType::Netting`, `AccountType::Cash` at `:160-161`). A cTrader
account becomes one more data client and one execution client, registered from configuration, with a new crate
(`crates/tickbrew-ctrader`) holding the protocol code. What stays: the authorization model and the account
namespace (a cTrader account is one more account path). What must grow, because v0 was built for one synthetic
symbol and limit orders: accounts and instruments loaded from configuration instead of the static `ACCOUNTS` and
`SYN` symbol (`node.rs:51`, `:70-79`); cancel, amend and more order types in the protocol and the Gateway; partial
fills, which the Gateway's order state treats as terminal today (`crates/tickbrew-gateway/src/orders.rs:30-40`);
and position resources with per-position ids for hedged accounts (risk 3). Open question: whether a live client can
join the `Environment::Sandbox` node next to the simulated ones or needs an `Environment::Live` node
(**unverified**). The `!Send` node thread already hosts async clients on its `LocalSet`.

## 8. Rate limits and existing crates

- **Limits:** 50 requests per second per connection for non-historical requests, 5 per second for historical
  ones ([Getting started](https://help.ctrader.com/open-api/)). Spotware suggests polling unrealized PnL every
  two to three seconds at most ([Calculate profit and loss](https://help.ctrader.com/open-api/profit-loss-calculation/)).
  Both fit a GCRA limiter with one quota per request class (keyed quotas in `nautilus-network`: **unverified**).
- **Crates** (crates.io API, 2026-12-10):

| Crate | Version | License | Assessment |
| --- | --- | --- | --- |
| `ctrader-rs` | 0.1.2 (2026-05-16) | MIT | young (242 downloads), no repository link; read for ideas only |
| `ctrader-connector` | 0.3.10 (2026-11-14) | LGPL-3.0-or-later | Open API and FIX; license compatible with TickBrew, but it brings its own decimal mapping and a FIX surface TickBrew does not need; not adopted |

  Recommendation: generate the messages with `prost-build` from the pinned MIT `.proto` files and own the client
  code (a few hundred lines for framing, handshake, heartbeat and request correlation).

## 9. Positions, deals and the internal ledger (L6)

Raw data cTrader gives per account:

- **Positions** (`ProtoOAPosition`, `proto:OpenApiModelMessages.proto:362-381`): `positionId`, symbol, side,
  open volume, `price` ("VWAP price of the position based on all executions linked to the position"), charged
  `swap`, unrealized `commission`, SL/TP, `moneyDigits`. On hedged accounts every opening order creates its own
  position id; on netted accounts there is one position per symbol.
- **Deals** (`ProtoOADeal`, `:518-538`): `dealId`, `orderId`, `positionId`, filled volume, `executionPrice`,
  execution time, `commission`, and for closing deals `closePositionDetail` (`:560-571`): `entryPrice`,
  `grossProfit`, realized `swap`, realized `commission`, `closedVolume`, account `balance` after the deal,
  `pnlConversionFee`.
- **Offsets:** `ProtoOADealOffsetListReq` (`proto:OpenApiMessages.proto:776-788`) lists which deals closed which:
  the lot matching is reported, not inferred.
- **Unrealized PnL:** `ProtoOAGetPositionUnrealizedPnLReq` returns gross and net unrealized PnL per position, net
  excluding the closing commission (`proto:OpenApiModelMessages.proto:766-770`).

So a hedged account reports isolated positions by id with their own realized PnL, commissions and swaps; the
campaign view in section 10 is computed from deals, and the broker's per-position lines are shown as reported.

**NautilusTrader as the internal ledger.** `Position` keeps its fills, average open and close prices, realized
PnL and commissions per currency (`nt:nautilus-model/src/position.rs:109-156`); commissions are booked as
position adjustments (`:389-397`), and a closed position that reopens resets its realized PnL and commissions
(`:735-750`). The portfolio exposes realized, unrealized and total PnL per instrument
(`nt:nautilus-portfolio/src/portfolio.rs:689`, `:775`, `:821`, `:851`). Consequences:

- On a **netting** OMS, one Nautilus position cycle (flat to flat) equals one campaign: realized plus unrealized
  PnL of that position is the campaign PnL.
- On a **hedging** OMS, a campaign spans several Nautilus positions (a long and a short can both be open), so the
  ledger must aggregate the campaign itself; Nautilus does not (design note of L6).
- Verdict: Nautilus positions can serve as the per-position ledger that cross-checks each connector (fills,
  realized PnL, commissions), with a thin TickBrew campaign layer on top. Whether to run a shadow Nautilus
  portfolio per real account or keep the ledger in TickBrew is a design choice for the position-views feature.

## 10. The campaign breakeven: name, vendors and the setting (L7, L8, L9)

### Definition

For one account and instrument, take every fill since the campaign start, with signed quantity `q` (buy positive)
and price `p`, contract multiplier `m`, and costs `c` (commissions, fees, swaps) in the price (quote) currency,
positive for a cost and negative for a credit (a swap paid to the trader). With open
quantity `Q = Σq`, the total PnL at price `P` is `m·(Q·P − Σq·p) − c`. The **campaign breakeven** is the price
where it is zero:

```
P* = (Σ q·p + c/m) / Q        defined only while Q ≠ 0
```

Worked example (long, gross): buy 2 @ 100, buy 1 @ 106, sell 2 @ 110, buy 1 @ 114.
`Σq·p = 200 + 106 − 220 + 114 = 200`, `Q = 2`, so `P* = 100`. Four definitions give four different lines:

| Line | Value | Who shows it |
| --- | --- | --- |
| Remaining lots, FIFO matching | 106 and 114 (average 110) | a hedged cTrader account: one line per open position |
| Average cost of the open quantity, average-cost matching | 108 | netting platforms that keep an average cost |
| Average of all entry fills since flat | 105 | Sierra Chart "flat to flat" |
| Campaign breakeven (PnL zero) | 100 | Sierra Chart "theoretical"; TickBrew's target |

Check with FIFO matching: realized 2 × (110 − 100) = 20; at 100 the open lots lose 6 + 14 = 20; total 0. With
average-cost matching, realized is 2 × (110 − 102) = 16 and the open quantity loses 2 × 8 = 16 at 100: the
campaign breakeven does not depend on the matching method.

When `Q = 0` with positions still open (a hedged long and short of equal size), PnL no longer depends on price:
the line is hidden and the locked PnL is shown instead.

### The established name

There is **no single industry-standard name** (no source found uses one; the maintainer's own Google AI summary
gives none either). The closest established terms:

- **Sierra Chart, "Use Theoretical Open Position Average Price"**: "For a Buy order fill, the fill price times the
  fill quantity is added to SumFillPricesTimesQuantity. For a Sell order fill, … subtracted … AveragePrice =
  SumFillPricesTimesQuantity / PositionQuantity", over the fills that make up the current position. This is
  exactly `P*` without costs. The same page defines a "Flat to Flat" average (entry fills since the position
  began; exits change nothing until flat), which matches the campaign **scope** but not the PnL-zero price.
  ([Trading Information Windows](https://www.sierrachart.com/index.php?page=doc/TradeStatusWindows.html)) A
  separate option draws the position line with the flat-to-flat average
  ([support board](https://www.sierrachart.com/SupportBoard.php?ThreadID=32740)).
- **"Adjusted cost basis" / "net cost basis"**: used by option sellers for a cost reduced by collected premiums;
  the idea matches, but the term has a tax meaning (Wikipedia,
  [Adjusted basis](https://en.wikipedia.org/wiki/Adjusted_basis)) that TickBrew should not borrow.
- **"Break-even price"** on crypto derivatives venues: an open-position price adjusted for trading fees; Binance
  excludes funding ([Binance FAQ](https://www.binance.com/en/support/faq/360036498511)), BingX includes opening
  and funding fees ([BingX](https://bingx.com/en/support/articles/16351526106255)). Fees in, realized PnL out:
  a different quantity.

TickBrew therefore keeps **campaign breakeven** as the product name (VISION.md) and documents it as the
"theoretical average price" in Sierra Chart terms.

### Vendors (L7)

| Vendor | Primary-source finding | Status of L7's claim |
| --- | --- | --- |
| IBKR TWS | Average price = cost / quantity, where cost is execution price × quantity plus commission; realized PnL nets commissions on both sides; statements match FIFO; the Portfolio view resets realized PnL at a daily cut-off (20:30 ET for securities, two periods for futures). A "Break Even" figure exists in the Strategy Builder for option strategies at expiry. ([Position and P&L](https://ibkrguides.com/tws/usersguidebook/thetradingwindow/position%20and%20p%20_%20l.htm), [P&L FAQ](https://www.interactivebrokers.com/support/faq/content/profit-loss-calculated-86690221), [Portfolio Values](https://www.ibkrguides.com/traderworkstation/portfolio-values.htm), [TWS 970 notes](https://www.interactivebrokers.com/en/general/tws-notes-970.php)) | A chart line that absorbs realized PnL of partial closes: **unverified**; IBKR's documented average absorbs commissions, not realized PnL. |
| TradeStation | Chart Trading shows AvgPrice, VWAP and open P/L of the position; the "Breakeven Stop SX" strategy places a stop at entry plus a specified commission. ([Using Chart Trading](https://help.tradestation.com/09_01/tradestationhelp/charting/using_chart_trading.htm), [Breakeven Stop SX](https://help.tradestation.com/10_00/eng/tradestationhelp/elanalysis/signal/breakeven_stop_sx_signal_.htm)) | Realized PnL in the line: **unverified**. |
| Sierra Chart | Theoretical average price = campaign breakeven, gross; position line P/L cannot include commissions ([support board](https://www.sierrachart.com/SupportBoard.php?ThreadID=60389)). | **Verified** for the gross line, with any data feed or broker Sierra Chart connects to. |
| TradingView paper trading | Open P&L = (bid − average fill price) × quantity for longs; commissions are a setting. ([TradingView help](https://www.tradingview.com/support/solutions/43000719857-how-is-position-profit-and-loss-in-paper-trading-calculated/)) | How a partial close moves the average: **unverified**; testable in minutes on a paper account (open question 3). |
| NinjaTrader | Staff: the average entry stays fixed until flat; a realized-plus-unrealized breakeven needs a custom indicator. ([forum](https://ninjatrader.com/support/forum/forum/suggestions-and-feedback/suggestions-and-feedback-aa/106747-accurate-reporting-of-current-position-price-breakeven)) | Confirms that the PnL-zero line is not the netting default. |
| CQG via AMP | No primary source describes CQG's position line or AMP's statement treatment. AMP's CQG page mentions equity from open trade equity plus realized PnL ([AMP](https://www.ampfutures.com/platforms/cqg-trader/)). | **Unverified.** |

Why CQG-routed brokers do not show it, as far as the evidence goes: the **gross** campaign breakeven needs only the
account's fills since flat, which any front end that sees them can compute (Sierra Chart does). Its absence in CQG
is a front-end choice, not a missing ledger (inference). The **net** breakeven is different: commissions and
exchange fees are set by the clearing firm and appear on the back-office statement, not in the front end's fill
stream, so a CQG front end cannot know them unless the trader models them (consistent with L7, inference). For
TickBrew this means: gross is always available; net needs either broker-reported costs (cTrader reports commission
and swap per deal, section 9) or a modeled cost table, and the label must say which.

### The future setting

Names for the position-views feature (not built here):

- `breakeven.method`: `broker` (the lines as each connector reports them), `average` (average cost of the open
  quantity), `campaign` (PnL-zero price above). Default: `campaign` when TickBrew's ledger has every fill since
  the campaign start, otherwise `broker`.
- `breakeven.scope` (L9): `campaign` (first open position to no open position on the instrument) or
  `session` (cut at a daily boundary, with a configurable cut time per instrument or venue).
- `breakeven.costs`: `gross`, `net-reported` (connector-reported commissions, fees and swaps), `net-modeled`
  (TickBrew's cost model, as in simulation). cTrader reports costs in the account's deposit currency with their
  own sign convention; `net-reported` converts them to the instrument's quote currency (on cross pairs with the
  rate the broker reports per closing deal, `quoteToDepositConversionRate`, `proto:OpenApiModelMessages.proto:566`)
  and flips them to the cost-positive sign of the formula. Open-position costs converted at the live rate make the
  net line an estimate until the campaign closes.
- Every drawn line carries its source label: connector name or TickBrew ledger, method, scope and costs.

## 11. Risks

1. **Approval delay** of the Open API application (unverified duration) blocks any live test.
2. **`double` order prices** (section 4): wrong rounding would send an order at a different price.
3. **Hedging OMS in TickBrew:** today every simulated venue is netting; hedged accounts add per-position ids to
   the client, the Gateway resources and the reconciliation.
4. **Reconnect gaps:** without a Nautilus reconnect hook, the adapter owns re-sync; a missed deal means a wrong
   ledger. Deal history paging and the 5 req/s historical limit bound how fast it recovers.
5. **Demo vs live drift:** demo servers can differ from live (the schema states that symbol
   ids differ between servers, `proto:OpenApiModelMessages.proto:125`). The prototype proves the protocol, not live execution quality.
6. **Token custody:** a refresh token does not expire; leaking it grants trading access until revoked.

## 12. Open questions

1. Is a Protobuf WebSocket message sent as a binary frame? (Prototype.)
2. Historical tick price deltas and order (schema comment is contradictory). (Prototype, one request.)
3. TradingView paper trading after a partial close: does the average fill price stay, and does a breakeven line
   move? (Maintainer, five minutes on a paper account.)
4. `session` scope: is the quantity carried across the cut valued at its entry price or at the previous session's
   close? (Position-views feature.)
5. Shadow Nautilus portfolio per real account, or a TickBrew ledger? (Position-views feature.)

## 13. Smallest prototype

A standalone spike, outside the engine, that proves the protocol on a demo account:

1. `crates/tickbrew-ctrader`: messages generated by `prost-build` from the pinned `.proto` files; a WebSocket
   client with heartbeat and `clientMsgId` correlation.
2. A `ctrader-probe` binary that reads credentials from a file outside the workspace, authenticates the
   application and the account, lists the account (hedged or netted), loads one symbol (for example EURUSD),
   streams 60 s of spots as decimal strings and nanosecond timestamps, and dumps reconcile, deals and deal
   offsets as JSON lines.
3. With an explicit flag, places one minimum-volume limit order far from the market on the demo account, amends
   it, cancels it, and records every execution event. No market orders.
4. Unit tests for framing, price and volume conversion, and the breakeven formula of section 10 against the
   worked example.

The Nautilus `DataClient` and `ExecutionClient` come after the spike, as their own feature.

What the maintainer provides:

- An Open API application approved by Spotware, with its client id and secret, and the Playground redirect URI.
- A demo account under the same cTID at Fusion Markets or FP Markets (not the funded accounts).
- An access and refresh token obtained through the Playground, stored outside the workspace.

## 14. Stops beyond the market: cTrader's answers (measured, phase 1)

Measured on demo 49906084 (EURUSD, minimum volume) on 2026-12-16 with `ctrader-probe --stops-beyond-market`, twice,
with the same answers (`odd/tasks/phase1-emulator.md` S4, L7, L8):

| Request | cTrader's answer |
| --- | --- |
| New BUY `STOP` below the ask, new SELL `STOP` above the bid | `ORDER_ACCEPTED`, then `ORDER_FILLED` at once: executed at market, not rejected |
| Valid BUY `STOP` amended to below the ask (`ProtoOAAmendOrderReq`) | `ORDER_REPLACED`, then `ORDER_FILLED` at once |
| BUY position's stop loss amended to above the bid (`ProtoOAAmendPositionSLTPReq`) | `ORDER_ERROR` `TRADING_BAD_STOPS`: "New SL for BUY position should be <= current BID price. current BID: 1.06696, SL: 1.06796"; the position is unchanged |

- A stop order placed or moved through the market converts itself to a market execution at cTrader; a position's
  stop loss through the market is rejected. The crossed-stop policy of phase 2 starts from these two behaviors.
- A fill can arrive in the answer window of a later request (here, the cancel sent after the amend), so correlating
  one answer per request is not enough; the adapter must track fills from every execution event.

### Phase 1 fault switches (T6)

Build the `tickbrew` binary with `cargo build -p tickbrew --features fault-switches`. The feature forwards through
`tickbrew-engine` to `tickbrew-ctrader` and is off by default. Set `TICKBREW_FAULT_SWITCHES=1` in the environment
of `tickbrew serve` or `tickbrew engine` to arm the switches. A spawning `serve` passes its environment to the
engine child, including `TICKBREW_FAULT_LINK_DELAY_SECS` when set. For a standalone engine, the build command is
`cargo build -p tickbrew-engine --features fault-switches`. Without the arming setting the session installs no
signal handler, and the OS retains its usual signal actions. Send signals to the engine process.

- `kill -USR1 <engine-pid>` toggles a data cut. The session unsubscribes every currently subscribed spot symbol,
  keeps the authorized connection open, drops late spots for the cut symbols and skips them during reconnect.
  Send the signal again to restore their subscriptions. Symbols released by callers in the meantime stay released.
- `kill -USR2 <engine-pid>` cuts the socket. The usual connection-lost path reports pending requests as unknown
  and never resends them. The first reconnect waits `TICKBREW_FAULT_LINK_DELAY_SECS` seconds (default 30), then
  repeats the usual guarded handshake and restores active spot subscriptions, excluding the cut symbols.
  An invalid delay value falls back to 30 seconds with a stderr warning.

Each switch event writes one stderr line with the fault name, Unix timestamp in integer nanoseconds and affected
symbol IDs, for example `tickbrew fault=data_cut_on ts=1797595200000000000 symbols=1,2`. The switches send only
spot subscription requests, and the session's demo guards and trading request allow-list still apply.

## 15. Volume on a hedged position: cTrader's answers (measured, phase 2)

Measured on demo 49906084 (hedging account, BTCUSD, minimum volume `1` = 0.01 units) on 2026-12-19 with
`ctrader-probe --account 49906084 --symbol BTCUSD --hedging-volume` (`odd/tasks/phase2-clx-netting.md` S3, T1). The
account held 0 positions and 0 orders before and after the run; `left_open` was empty; exit status 0.

| Request | cTrader's answer |
| --- | --- |
| Market BUY volume 1, no `positionId` | `ORDER_ACCEPTED` (position 55735306 `POSITION_STATUS_CREATED`, volume 0), then `ORDER_FILLED` (position `OPEN`, volume 1) |
| Market BUY volume 1 with `positionId` 55735306 (same side) | `ORDER_ACCEPTED` (position `OPEN`, volume 1), then `ORDER_FILLED`: the same position 55735306 now has volume 2; the deal (`filledVolume` 1) carries `positionId` 55735306. No new position is opened |
| `ProtoOAClosePositionReq` position 55735306, volume 1 (partial) | `ORDER_ACCEPTED` (position `OPEN`, volume 2), then `ORDER_FILLED` (position `OPEN`, volume 1). The closing order: `closingOrder: true`, `orderType: MARKET`, `clientOrderId` equal to the request's `clientMsgId`, `positionId` 55735306; its deal `filledVolume` 1 |
| `ProtoOAClosePositionReq` volume 1 (the rest) | `ORDER_ACCEPTED` (position `OPEN`, volume 1), then `ORDER_FILLED` (position `CLOSED`, volume 0) |

- On a hedging account a same-side market order that names an open position adds its volume to that position. A
  virtual netting position can therefore grow its first real position instead of opening one `positionId` per
  entry, the option the maintainer called the cleanest (phase 2 L1a); a partial `ProtoOAClosePositionReq` reduces it.
- Every answer is two events: `ORDER_ACCEPTED` reports the position as it was before the execution, and only
  `ORDER_FILLED` reports the result. A close is judged by the last event for its position.

## 16. Average price of a netted position: cTrader's answers (measured, phase 2)

Measured on demo 49906084 (hedging account, BTCUSD) on 2026-12-22 through `tickbrew serve` and the CLI with
`position_mode = netting`, `netting_entries = add_to_first`, `reversal = on` (`odd/tasks/phase2-clx-netting.md` S9, T7g). The
account held 0 positions and 0 orders before and after the run; at most 0.03 units were open.

| Step | Result |
| --- | --- |
| Buy 0.02 | one real position at 46825.64 |
| Buy 0.01 at 46824.74 | the same position, 0.03 at 46825.34, the volume-weighted average |
| Sell 0.01 (partial close) | 0.02 left; the engine's average is unchanged at 46825.34 (see the correction below for the broker's) |
| Sell 0.03 with `reversal = on` | two legs: close 0.02 filled, then entry 0.01 short filled |
| Add and partial close again, then a restarted session | the average read back is 46841.14, equal to the engine's before the restart |

- cTrader averages an add by volume, as NautilusTrader computes it from the fills.
- **Correction (same day, § 17).** The last row does not show the broker's price: a restarted session rebuilds the position
  from the venue's deal list, so NautilusTrader computed that average again. Read directly from cTrader, a partial close
  of a position that was added to **does change** its price: the first volume leaves first (FIFO), and the rest keeps the
  price of the later fills.
- A local stop closed the position when it triggered, `keep` left the chosen side of a mixed position, and CLX canceled a
  held limit and closed the position.

## 17. Order label and partial close price: cTrader's answers (measured, phase 2)

Measured on demo 49906084 (hedging account, BTCUSD, minimum volume `1` = 0.01 units) on 2026-12-22 with
`ctrader-probe --account 49906084 --symbol BTCUSD --label-check` (`odd/tasks/phase2-clx-netting.md` T10a). 0 positions and 0
orders before and after; `left_open` empty; exit status 0. Each row is what a fresh reconcile showed.

| Request | Position label | Volume | Position price |
| --- | --- | --- | --- |
| Market BUY 1, label `tickbrew` | `tickbrew` | 1 | 47304.14 |
| Market BUY 1 on that position, label `other` (filled at 47303.84) | `tickbrew` | 2 | 47303.99 |
| Partial close of 1 | `tickbrew` | 1 | 47303.84 |
| Market BUY 1, no label | none | 1 | 47306.44 |
| Market BUY 1 on that position, label `tickbrew` (filled at 47297.54) | none | 2 | 47301.99 |
| Limit BUY 1, label `tickbrew`, resting | the order carries `tickbrew` | 1 | - |

- A position keeps the label of the order that opened it; a later add never changes it. An unlabelled position does not
  become TickBrew's when TickBrew adds to it. The order of a close carries the position's label.
- After the partial close the price is exactly the second fill's: cTrader removes the first volume first. NautilusTrader
  keeps the weighted average (47303.99 here). The total result of the position is the same in both; its split between
  realized and unrealized, the entry price and the breakeven differ until the position closes. One sample.
- With `netting_entries = one_per_entry` every entry is its own position, so this difference needs an add.
