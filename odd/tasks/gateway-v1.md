# Feature: gateway-v1

Objective: Gateway, engine protocol and CLI v1 in simulation: configured accounts and instruments, market, stop and
stop-limit orders, cancel and modify, non-terminal partial fills, and a positions resource with ids.
Branch: `feat/gateway-v1` (from `main` at df6f4d8). Delivery: `ask-on-risk`. Runner: `cargo test --workspace`
(`CARGO_BUILD_JOBS=2`), `npm test` in `client/`.

## Specs

**S1. Scope (user, verbatim).**
- Choice: "Gateway v1 para cuentas reales (Recomendado)": "En simulación: cuentas e instrumentos desde configuración,
  cancel y modificar, órdenes market/stop, fills parciales no terminales y un recurso de posiciones con ids. Por qué:
  es la ruta crítica; sin esto el conector cTrader no tendría dónde mostrar sus órdenes, y no necesita credenciales."
- Question: "Gateway v1 (cancel, modificar, órdenes market/stop/stop-limit, fills parciales no terminales, cuentas e
  instrumentos desde configuración, recurso de posiciones con ids): ¿qué alcance de cliente incluye?"
- Choice: "API, motor y CLI; gráfico después (Recomendado)": "Protocolo v1, Gateway, motor y subcomandos de la CLI con
  sus tests; el cliente solo muestra fills parciales y estados nuevos sin romperse. Los gestos en el gráfico (arrastrar
  para modificar, cancelar desde la línea) van en la feature siguiente. Por qué: mantiene la feature revisable y prueba
  el contrato antes de la UI."
- Simulation only (NautilusTrader sandbox, synthetic quotes). No broker connection and no credentials.

**S2. Versioning.** The contract is `docs/protocol-v1.md` and `docs/gateway-api-v1.md`, written first by the
orchestrator (T0). v1 replaces v0: engine messages carry `"v":1`, HTTP paths are `/v1/...`, the WebSocket subprotocol is
`tickbrew.v1`. v0 is removed (L3).

**S3. Accounts and instruments from configuration.** `tickbrew serve --config <file>` (JSON) declares users, accounts
and instruments; the static `ACCOUNTS` and `SYN` tables of the engine go away. Without `--config` the current dev
setup (alice, bob, SIM-001, SIM-002, SYN) stays the default. The engine receives only accounts and instruments (never
user tokens). `hello` reports them; the Gateway refuses an engine whose `hello` does not match its configuration.
Each configured instrument gets its own synthetic series and `/market/<symbol>/quotes`.

**S4. Order types.** `order_type` is `market`, `limit`, `stop` (stop-market, `trigger_price`) or `stop_limit`
(`price` and `trigger_price`). Field presence and tick alignment are validated by the Gateway (`invalid`) and again by
the engine (`invalid_value`).

**S5. Non-terminal partial fills.** A fill that leaves quantity open puts the order in `partially_filled`, which is
not terminal. The order carries every fill (price, quantity, `ts_event`), `filled_quantity` and `avg_px`. Tests must
produce a partial fill deterministically in the sandbox; if the sandbox cannot, the writer reports it and stops.

**S6. Cancel.** `exec {"op":"cancel","command_id":…}` on `/accounts/<id>/orders/<order command_id>`. Pending and
result states come from NautilusTrader (`pending_cancel`, `canceled`, cancel rejected). A cancel without an
authoritative answer within the deadline is `unknown` as a command; the order keeps its last authoritative state.
Nothing is resent; a repeated `command_id` is idempotent.

**S7. Modify.** `exec {"op":"modify","command_id":…,"quantity"?,"price"?,"trigger_price"?}` on the same path, with at
least one field. States from NautilusTrader (`pending_update`, updated, modify rejected). Same deadline, `unknown` and
idempotency rules as S6. A market order cannot be modified. Cancel and modify of a terminal order are `conflict` and
are not forwarded. On an `unknown` order, cancel is forwarded and modify is refused (`conflict`) (L3).

**S8. Positions with ids.** `/accounts/<id>/positions` supports read and watch (snapshot, then updates) with the
NautilusTrader `position_id`, symbol, side, quantity, average open price, realized PnL and timestamps, from engine
position events (opened, changed, closed). Fills carry their `position_id`. The OMS type is per account in the
configuration: `netting` (default) or `hedging`. Rights: `read`, as for orders.

**S9. CLI.** `tickbrew exec` follows a cancel or modify until its command leaves `forwarded`/`received`, with the same
exit codes as submit (`5` unknown, `6` rejected). `read`/`watch` work on the new paths. Help text and docs updated.

**S10. Client.** The web client moves to `/v1` and displays `partially_filled`, `pending_cancel`, `pending_update`
and the new order types without breaking. No new chart gestures.

**S11. Invariants.** NautilusTrader owns orders, executions and positions; the Gateway never fabricates an order or
position state. Unknown outcomes stay visible; nothing is resent. Prices and quantities are decimal strings;
timestamps are integer nanoseconds. Authorization happens before dispatch.

**S12. Stop moved or placed into the market (user, L10).** A user setting chooses what happens when a stop or
stop-limit is submitted, or modified, with a trigger already through the market: `reject` (default, the natural
NautilusTrader, CQG and cTrader answer) or execute it at once as a market order, as IBKR, TradeStation and TradingView
paper do. TickBrew applies the choice even when the broker does the opposite: it converts internally when the broker
rejects, and refuses (labeled as its own check) when the broker would execute and the user chose `reject`. User
words: "este comportamiento debe poder ser siempre seleccionado por el usuario en nuestra terminal, si el broker de su
lado lo prohibe, tickbrew debe poder transformarlo internamente en market order si así está seleccionado en estos
settings." Scope of the setting: "El setting debe poder quedar fijo globalmente por el usuario, o que el usuario lo
pueda fijar por cuenta." Target user: "Nuestra terminal debe ser muy amigable al scalper discresional ... Estos
settings deben poder ser ampliamente configurables por cada usuario." Mechanism (L12, revised L25 by venue capability): (1) the broker triggers a stop through the market itself: send the
modify or submit unchanged; (2) the broker can replace the order type to market in one request: one replace; (3)
otherwise, for a converted modify: "Según capacidad del venue": a reduce-only market for the stop's open quantity
and the cancel of the stop sent together only for a pure exit (netting, stop opposite to the position, no larger
than it) on a venue that enforces reduce-only (the NautilusTrader sandbox does; CME routes do not); in any other
case cancel, wait for the authoritative `canceled`, then market for what was left; if the cancel is rejected because
the stop already filled, no market order. A converted submit is a market order for its quantity. In v1 (simulation)
detection is NautilusTrader's classified rejection; rungs 1-2, close by `position_id`, and a last-quote pre-check
with a tick margin come with each real connector. Contract: `docs/protocol-v1.md` § Stop moved or placed into the
market, § `conversion`; `docs/gateway-api-v1.md` § Configuration, § Stop moved or placed into the market. The user's words: "si el trader es un scalper y lo que busca es
rapidéz en el gráfico moviendo los stops como si fueran market orders, entonces debemos ser rapidos en este tipo de
ejecuciones." Acceptance: "en pruebas con los builds útiles para las cuentas demo pueda demostrar la eficacia de estos
mismos y si en algo no me siento agusto, poder modificar el behaviour."

## Tasks

| ID | Specs | Route | Status | Commit |
| --- | --- | --- | --- | --- |
| T0 | S2-S9 | inline (orchestrator: docs contract) | done | b27fadd |
| T1 | S2, S3 | tickbrew-writer (agy Claude quota 0%) | done | `bef95e5`, `84d1320`; docs `4834ed5`, `2b65036` (L5, L6) |
| T2 | S4, S5 | tickbrew-writer (agy Claude quota 0% until 2026-12-11 15:27Z; L9) | done (leftovers in T3 step 0; L15) | `0eba79f`, `eeae6eb` (L11, L15) |
| T3 | S6, S7, S9 (+ T2 leftovers) | tickbrew-writer (agy Claude quota 0%) | done | `b802823`, `4b87470`; docs `b0719bc` (L16, L17) |
| T4 | S8 | tickbrew-writer (agy Claude quota 0% until 2026-12-11 15:27Z; L18) | done | `7061228`, `fe2bda3`; docs `b98b5b0`, `e4c4429` (L19-L21) |
| T5 | S10 | tickbrew-writer (agy Claude quota 0%; L22) | done | `f1093d1`, `920b485` (L23-L24) |
| T6 | S12 | tickbrew-writer (agy exit 4, then agy 5-hour limit mid-fix; L26-L28) | done (2 minor follow-ups, L28) | `f65be41`, `e408a4d`; docs `603facd`, `f64c291` |
| T7 | S12 (L28 F1, F2) | tickbrew-writer (agy Claude 5-hour 0% until 20:44Z; L29) | done | `f5ff998`; docs `0ff8e39` (L30) |

Writers run one at a time: each task changes `tickbrew-proto`, the engine and the Gateway, so the units are not
independent. Each Rust task is a high-risk item 3 (public API and CLI contract) and gets Neon review plus the
independent verifier at the end of the feature. Forecast: about 2,500 authored lines; delivery needs a chain decision
before publishing.

## Log

**L1 (2026-12-10, user):** "API, motor y CLI; gráfico después (Recomendado)" (scope of S1), chosen after "Gateway v1
para cuentas reales (Recomendado)". Order agreed: "Sí, T2 primero y luego Gateway v1 (Recomendado)".

**L2 (2026-12-10):** ctrader-probe T2 is committed (096a4a1) and under review; its live run waits for the cTrader
app to become Active. Gateway v1 starts from `main` in the worktree `../tickbrew-gateway-v1`. Map of v0: static
`ACCOUNTS`/`SYN` in `crates/tickbrew-engine/src/node.rs:51-80`; `OmsType::Netting`, `AccountType::Cash` at
node.rs:160-161; Gateway users and accounts from JSON in `crates/tickbrew-gateway/src/config.rs`; only `submit` on
orders; `filled` terminal. Contract today: `docs/protocol-v0.md`, `docs/gateway-api-v0.md`.

**L3 (2026-12-10, user):** "v1 reemplaza a v0 (Recomendado)"; for an `unknown` order: "Cancel sí, modify no
(Recomendado)". S2 and S7 updated.

**L4 (2026-12-10):** T0 contract committed (b27fadd): `docs/protocol-v1.md` and `docs/gateway-api-v1.md` replace the
v0 docs. Contract decisions: the engine's `status` is copied as the order state (the Gateway computes no transitions);
cancel and modify are tracked as `<command>` objects (`forwarded`, `received`, `pending`, `applied`, `rejected`,
`refused`, `superseded`, `unknown`); at most one cancel and one modify in flight per order, so `cause_command_id` is
unambiguous; positions become `unknown` on link loss; a spawning serve writes `engine-config.json` without users or
tokens. T1 launched on tickbrew-writer.

**L5 (2026-12-10):** T1 committed as `bef95e5` (34 files, +1843/-516). Tests: proto 14, engine unit 12, engine protocol
20, gateway unit 9, gateway hello_mismatch 2, cli 26, e2e 24; client typecheck and 64 vitest tests; Playwright mock
e2e 8 and e2e-real 5 also pass. RED was observed only for the short-from-flat rule (the other tests came after the
proto refactor broke compilation). Writer decisions accepted: instruments are NautilusTrader `Cfd` (Equity cannot take
a configurable `size_increment`) and accounts stay `Cash` (a sell from flat is not denied; with `Margin` an
unaffordable buy was accepted because margin_init is 0); NautilusTrader account id is `SIM<n>-001`; denial tests now
use an unaffordable quantity because an off-tick price is `invalid_value`; hello compares sets and decimals by value;
mismatch recovery retries every 500 ms. Contract clarified in the docs: account and venue mapping, `venue_order_id`
example `SIM1-0-1`, decimal limit (9 places, 30 digits), scripted size must be a multiple of `size_increment`, hello
compares only the listed fields. PRs #13-#16 are merged into `main`; `main` must be merged into this branch after
T1's review.

**L6 (2026-12-10):** T1 review. Neon pass 1 (`/var/tmp/tickbrew-gateway-v1/neon-t1-r1.md`): no blockers, 4 major
(trailing-zero values accepted but denied by NautilusTrader precision; vite dev proxy still `/v0`; config values that
panic in the node thread after the socket is bound; account ids or symbols with `/` and similar, which let an owner of
`SIM/orders` reach account `SIM`) and 4 minor (users without `deny_unknown_fields`; decimal limit not enforced at
decode; `--script` non-UTF-8 paths; duplicated test line). Items 2 and 4 were confirmed against the source. One batch
`84d1320` fixed all eight (RED observed for one engine test only); the docs gained the id character rule and the
trailing-zero rule (`2b65036`). Neon pass 2 (`neon-t1-r2.md`): all eight fixed, NO BLOCKERS. Follow-up (minor, masked
today by validation order): `build_instrument` calls the panicking `Symbol::new` before `Symbol::new_checked`
(`crates/tickbrew-engine/src/node.rs` ~186). `origin/main` (PRs #13-#16) merged cleanly as `b1cbe74`; `cargo test --workspace` after the merge: all suites ok, 0 failures. Next: T2 (S4, S5).

**L7 (2026-12-10):** T2 launched on tickbrew-writer (agy Claude and GPT weekly quota 0% until 2026-12-11 15:27Z). Its
scope also takes the L6 follow-up: `build_instrument` must validate with `Symbol::new_checked` before any panicking
constructor. An orphan background wait loop from the previous session (waiting on a deleted `/var/tmp/red1.log`) was
stopped; no work was lost.

**L8 (2026-12-10):** The maintainer's Claude quota was nearly spent (5-hour 6%, weekly 10%), so the T2 writer was
stopped mid-task. Its partial diff stays uncommitted in the worktree (proto `lib.rs`, engine `node.rs`, `server.rs`,
`tests/protocol.rs`; about +850/-36) and is backed up as `/var/tmp/tickbrew-gateway-v1/t2-wip.patch`. The writer was
writing RED tests and an engine compile shim ("treat everything as limit"); nothing in it is verified. Next session:
relaunch T2 with the WIP as a starting point (or discard it), on agy `write.sh` if its Claude quota is back
(2026-12-11 15:27Z), else tickbrew-writer. Gemini scout (`/var/tmp/tickbrew-gateway-v1/scout-t2-fills.md`; the L1
slip claim spot-checked at `nautilus-execution-0.69.0/src/matching_engine/mod.rs:6307-6318`) on NautilusTrader 0.69
L1_MBP, `fill_model` None: a marketable resting LIMIT of 10 against `ask_size` 4 fills 4 and stays
`PartiallyFilled`; with `liquidity_consumption` false (default) the next quote offers its full size again, so a
deterministic S5 test scripts a crossing step with a small size and then moves the price away. A MARKET or
STOP_MARKET remainder on L1 is filled at one tick of slippage (two fills, ending `filled`). Stop triggers on bid/ask:
buy when ask >= trigger, sell when bid <= trigger (inclusive). STOP_LIMIT emits `OrderTriggered` then fills or rests;
STOP_MARKET emits no `OrderTriggered`, only fills. `reject_stop_orders` (default true) rejects a stop already in the
market at submission. The contract must say whether `triggered` appears for `stop` orders (it does not in
NautilusTrader) and how an in-the-market stop is answered; check both before relaunching T2.

**L9 (2026-12-10):** L8's two questions settled in the contract from NautilusTrader 0.69 source
(`nautilus-execution-0.69.0/src/matching_engine/mod.rs:4630-4675`, `4713-4720`, `7352-7375`): new
`docs/protocol-v1.md` § Stop orders and one note in `docs/gateway-api-v1.md`. `triggered` appears only for
`stop_limit`; a `stop` goes from `accepted` to its fills. The engine keeps `reject_stop_orders: true`: a stop whose
trigger is already in the market is `command_received` then `order_event` `rejected` with NautilusTrader's reason
(`"<TYPE> <SIDE> order stop px of <px> was in the market: bid=…, ask=…, but rejected because of configuration"`);
neither the Gateway nor the engine pre-checks triggers against quotes. A modify moving a trigger into the market is
`modify_rejected` (T3). `agy usage` at session start: Claude and GPT weekly 0% until 2026-12-11 15:27Z, Gemini weekly
63%; T2 relaunched on tickbrew-writer starting from the L8 WIP (backup `t2-wip.patch`).

**L10 (2026-12-10, user):** On a stop moved past its trigger price: "Si un stop es modificado y se mueve mas allá de su
threshold permitido, Tickbrew debe tener un setting para permitir o bloquear que este comportamiento ejecute
inmediatamente a mercado la orden si es modificada de esta manera, el default puede ser el modo natural de rejected."
Placement: "Nueva tarea en gateway-v1 tras T3 (Recomendado)". Mechanism (instead of the offered cancel-confirm-market
option): "Ve si puedes averiguar como logra este fenomeno IBKR, TradeStation o el mismo paper engine de TradingView.
El fenomeno natural es "proteger al trader" mandano un reject, pero si el trader es un scalper y lo que busca es
rapidéz en el gráfico moviendo los stops como si fueran market orders, entonces debemos ser rapidos en este tipo de
ejecuciones." Scope: "El setting debe poder quedar fijo globalmente por el usuario, o que el usuario lo pueda fijar
por cuenta. Nuestra terminal debe ser muy amigable al scalper discresional, este tipo de protecciones generalmente
estan diseñadas al trader posicional o swing-trader. Estos settings deben poder ser ampliamente configurables por
cada usuario." S12 and T6 added. Source fact: in NautilusTrader 0.69 the submit case is configurable
(`reject_stop_orders`), the modify case is always `modify_rejected` (`mod.rs:7352-7375`), so the execute-at-market
choice must be implemented by TickBrew. Research launched on the Gemini scout
(`/var/tmp/tickbrew-gateway-v1/scout-stop-into-market.md`).

**L11 (2026-12-10):** T2 committed as `0eba79f` (9 files, +1653/-144, all inside the declared surfaces). Writer
report: all four order types end to end with one shared check (`InstrumentConfig::check_order` in
`crates/tickbrew-proto/src/config.rs`); partial fills with `fills[]`, `filled_quantity`, `avg_px`; L6 follow-up done.
NautilusTrader 0.69's sandbox applies `OrderTriggered` to the cache before dispatching it, so the execution engine
drops it as a repeated transition; the engine reads it from the cached order's history and sends it once before the
order's next event, or at the next quote step (up to one interval late) when the order rests. Spot-checked at
`mod.rs:8059-8072`. RED observed for the two stop_limit engine tests. Tests: engine protocol 33, e2e 28, all suites
0 failures; clippy not installed. Known break until T5: the Gateway order has `fills[]` instead of `fill`, and the web
client still reads `order.fill`. Neon pass 1 launched.

**L12 (2026-12-10, user):** Research by the Gemini scout (`/var/tmp/tickbrew-gateway-v1/scout-stop-into-market.md`,
sources not verified): IBKR triggers server-side; TradeStation Chart Trading has a "Convert invalid stop..." setting
and its API can replace the order type to market; CQG usually triggers; cTrader rejects (`TRADING_BAD_STOPS`) with no
flag. The scout said TradingView paper rejects; the maintainer's first-hand observation contradicts it. User answer:
"Tu recomendación primera "Escalera por conector" parece ser la mas adecuada, aplicala así con la salvedad de que en
pruebas con los builds útiles para las cuentas demo pueda demostrar la eficacia de estos mismos y si en algo no me
siento agusto, poder modificar el behaviour. Como dato, yo mismo uso mucho la paper account de TradingView en
contratos futuros de CME como MNQ y su comportamiento al mover un stop (modify order) y soltarlo mas allá del precio
permitido, este es ejecutado no rechazado, como si lo hace AMP Futures usando CQG o Fusion Markets usando cTrader
accoutns en el mismo TradingView. Estos últimos rechazan el modify y la orden nunca se ejecuta, regresa a su lugar
original quitando tiempo de salir de la posición y es muy molesto en mi caso que soy scalper." S12 mechanism set.

**L13 (2026-12-10):** Neon T2 pass 1 (`/var/tmp/tickbrew-gateway-v1/neon-t2-r1.md`): NO BLOCKERS; 2 major, 2 minor.
(1) `triggered` can be emitted before `accepted` or after a fill, and `translate` reads the cached order's current
status, so an `accepted` event can carry a later status; (2) `triggered` hardcodes `filled_qty` `"0"`, and a missing
cached order falls back to a status from the event kind (a partial fill could become terminal `filled`); (3)
`flush_triggered` runs before the quote of the same step is processed and scans every order on every tick; (4)
scripted e2e and protocol tests depend on startup finishing within the pre-event hold. Finding 2 confirmed at
`crates/tickbrew-engine/src/node.rs:358-389`. One fix batch launched on tickbrew-writer.

**L14 (2026-12-10, user):** "aparentemente QuantTower si aplica en sus internals metodologías para hacer override de
estos rechazos del exchange o broker como CQG o cTrader, y se comporta tal cual al mover los stops mas allá de mercado
ejecutandolos si en sus settings están apagados los warning messages. Puedes indagar si es que está abierto al público
como lo hace. Esto te lo digo porque lo he probado." Gemini scout (`/var/tmp/tickbrew-gateway-v1/scout-quantower-stops.md`):
the drag-past-market mechanism is not public (closed-source UI; no ConvertToMarket in the public API
`TradingPlatform.BusinessLayer`). Public facts: a "Change to Market" action on working orders; confirmations in
General Settings → Confirmations (`Confirm order/position modification`, etc.); platform-side "Local SL/TP" orders,
held on the user's machine and sent when price conditions are met, deleted when the platform closes or the connection
is lost (spot-checked in `github.com/quantower/quantowerkb`,
`trading-panels/order-entry/order-placing-strategies/local-sl-tp.md`). Consequence for T6: the ladder stands; a
TickBrew-held ("local") stop is a possible further rung, with the same weakness Quantower documents.

**L15 (2026-12-10):** T2 fix batch committed as `eeae6eb` (3 files, +324/-95): every `order_event` is built from the
order's applied history replayed up to that event (`order_as_of`); a missing `triggered` is sent before the next
event or after the step's quote is processed (`quotes_processed`); only open `stop_limit` orders are checked; a
missing cached order is an explicit `expect` instead of a guessed status; scripted holds 60 steps with a fail-fast
guard. RED observed for `every_event_carries_the_orders_values_as_of_that_event` (old code gave `"0"` instead of
`"0.00"` and `triggered` one step late). `cargo test --workspace` twice: 0 failures (engine protocol 34, e2e 28).
Neon pass 2 (`/var/tmp/tickbrew-gateway-v1/neon-t2-r2.md`): NO BLOCKERS; findings 1 and 3 fixed; one new major
introduced by the fix and confirmed at `node.rs:560`: `driver` runs on `spawn_local` with its handle dropped, so a
panic there is swallowed, the engine keeps answering `ping`, and open orders freeze instead of becoming `unknown`;
two minor remainders (a per-tick wait and scan when no `stop_limit` is open; test helpers that still hang on a slow
start). To save a writer launch, all three go into T3 as step 0. T2 closes; T3 launched on tickbrew-writer.

**L16 (2026-12-10):** T3 committed as `b802823` (11 files, +3792/-191, all inside the declared surfaces). Step 0:
a driver or order-event invariant failure now records a fatal error, stops the node and exits the engine nonzero
(RED observed: a driver panic was swallowed before the fix); the fault hook `TICKBREW_ENGINE_FAULT` exists only under
`debug_assertions`; quote steps wait and scan only while an untriggered `stop_limit` is open; test helpers fail fast.
NautilusTrader 0.69 sandbox facts: cancel goes straight to `canceled` and modify to `updated` (no `pending_*`);
`updated` keeps status `accepted`; a cancel must go to the execution engine (the risk engine ignores `CancelOrder`);
modify below the filled quantity is `modify_rejected`. Writer deviations accepted into the contract (`b0719bc`):
risk denials `CancelDenied`/`ModifyDenied` are sent as `cancel_rejected`/`modify_rejected`; a command `refused` by the
engine after the `202` exits the CLI with `6`. Other deviations: market-order modify is `400` even when the order is
terminal; second-command-in-flight and `superseded` are deterministic only with the stub engine. RED for the
cancel/modify tests was compile-level or partial. `cargo test --workspace`: 0 failures (proto 21, engine lib 18,
engine protocol 49, gateway lib 21, cli 30, e2e 33). Neon pass 1 launched.

**L17 (2026-12-10):** T3 review. Neon pass 1 (`/var/tmp/tickbrew-gateway-v1/neon-t3-r1.md`): 1 blocker (the CLI
followed a cancel/modify reply as a submit, `crates/tickbrew/src/client/commands.rs:244`, confirmed), 2 major (link
loss could not move a `pending` command to `unknown`, `crates/tickbrew-gateway/src/orders.rs:313`, confirmed;
debug-only fault tests failed under `--release`), 2 minor (a reused `command_id` must be `invalid_value` before target
or type refusals, also a repeated submit for another account, a pre-existing gap; an unchanged `order_update` was
published). One fix batch `4b87470` (5 files); RED observed for items 1, 2, 4 (first case) and 5; item 3 confirmed by
reading and by a green release run. Verification: `cargo test --workspace` all ok (engine protocol 50, cli 31,
gateway lib 23); e2e rerun by the orchestrator: 33 passed; `cargo test --release -p tickbrew-engine --test protocol`:
49 passed. Neon pass 2 (`neon-t3-r2.md`): all five FIXED, no new defects, NO BLOCKERS. Worker scratch removed. Open
pre-existing warning: an unneeded `mut` in `crates/tickbrew/tests/e2e.rs`. T3 done. The session stops here by the
maintainer's choice (context budget); next: T4 (S8 positions) in a new chat. Branch: 22 commits over `main`, not
pushed, no PR; publishing needs the `ask-on-risk` chain decision (well over 400 lines).

**L18 (2026-12-11):** New session. `agy usage` at 04:54Z: Claude and GPT weekly 0% until 2026-12-11 15:27Z, Gemini
weekly 57%. T4 launched on tickbrew-writer (`/var/tmp/tickbrew-gateway-v1/t4-prompt.md`). Code facts for T4: `oms`
already flows from the configuration to NautilusTrader's `OmsType`; fills already carry `position_id`; no
`position_event`, no positions book or resource yet. The writer must report what NautilusTrader 0.69 emits for a
netting flip, a netting close-and-reopen (reused `position_id`?) and hedging; the Gateway keys positions by
`position_id`, latest engine event wins.

**L19 (2026-12-11):** T4 committed as `7061228` (10 files, +1119/-20, all inside the declared surfaces). Writer report:
`events.position.*` subscription in `run_node`, values from the event (PositionAdjusted ignored); `AccountDef::nautilus_account()`
shared with `sandbox_config`; Gateway `positions.rs` (`PositionBook` on the existing `Hub`, topic `positions:<account>`),
`link_lost` at both existing sites, `read` right through the existing central check (403 like orders, exec `400`).
NautilusTrader 0.69, pinned by tests: netting flip = `opened` long 4, `closed` flat, `opened` short 2 (no `changed`),
same `position_id`; netting close-and-reopen reuses the `position_id` and restarts realized PnL; hedging ids are
`SIM1-0-<n>` per opening fill, and a sell without `position_id` opens a separate short. RED observed for proto,
engine, e2e and CLI tests; `PositionBook` unit tests and the hedging `--config` e2e were written with the code. Tests:
proto 23, engine protocol 55, gateway lib 27, cli 33, e2e 36, 0 failures. Contract gap: latest-wins per
`position_id` erased closed netting cycles and their PnL. User choice: "Un registro por ciclo (Recomendado)": each
`opened` starts a record keyed by (`position_id`, `ts_opened`), closed cycles stay listed. Contract updated in
`docs/gateway-api-v1.md` and `docs/protocol-v1.md` (also the opaque `position_id` format); the code change goes into
the T4 fix batch with the Neon findings. Neon pass 1 launched.

**L20 (2026-12-11):** Neon T4 pass 1 (`/var/tmp/tickbrew-gateway-v1/neon-t4-r1.md`): NO BLOCKERS; 1 major, 2 minor.
(1) `position_message` rounded `avg_px_open`/`avg_px_close` to the tick precision (`fixed`, `node.rs` ~653),
confirmed: a buy of 12 on `SYN` gives order `avg_px` `"100.291666667"` but `avg_px_open` `"100.29"`; the contract
now states one averages rule (at most 9 decimals, trailing zeros removed) for both. (2) position protocol tests drain
a fixed 1500 ms; (3) `watch --help` marks only the order path read-only. Pre-existing follow-up, not fixed here: on a
socket write error `link.rs` marks orders and positions lost while the reader can still apply buffered events (same
as orders). One fix batch launched on tickbrew-writer (`t4-fix-prompt.md`): the three findings plus the per-cycle
records of L19. T5 note: the client must key positions by `position_id` and `ts_opened`.

**L21 (2026-12-11):** T4 fix batch committed as `fe2bda3` (6 files, +308/-103 with the docs): `PositionBook` keyed by
(account, `position_id`, `ts_opened`); one `average` helper for order and position averages; position protocol tests
wait for the expected events plus a later quote (a latent T4 race in `cancel_of_a_filled_order_is_invalid_state...`
fixed the same way); help marks `accounts` and `accounts/<id>` read only. RED observed for A (key without `ts_opened`:
netting and flip unit tests fail) and B (`"100.29"`); D had no RED. Trailing-zero removal turns exact averages such as
`"100.00"` into `"100"`, per the contract. `cargo test --workspace`: 0 failures (engine protocol 56, ~117 s). Neon
pass 2 (`/var/tmp/tickbrew-gateway-v1/neon-t4-r2.md`): all three FIXED, per-cycle book checked, no new defects, NO
BLOCKERS. T4 done. Next: T5 (S10, client to `/v1`, `fills[]`, positions keyed by `position_id` and `ts_opened` if the
client shows them).

**L22 (2026-12-11):** Cut point agreed with the maintainer: "Hacer T5 y cortar antes de T6 (Recomendado)"; T6 starts
in a new chat after 2026-12-11 15:27Z, when agy Claude has quota. T5 launched on tickbrew-writer
(`/var/tmp/tickbrew-gateway-v1/t5-prompt.md`). The client already uses `/v1/ns/...`, `tickbrew.v1` and the `/v1` vite
proxy; what remains is the v0 single `order.fill` (model, app, display, mock, e2e-real) and the v1 states and order
types in `display.ts`. No positions panel in T5 (S10 does not ask for one).

**L23 (2026-12-11):** T5 committed as `f1093d1` (13 files, +279/-58, all inside `client/**`). Writer report: `Order` with
`fills[]`, `filled_quantity`, `avg_px`, `order_type`, `trigger_price`, `commands` (typed, not rendered); `display.ts`
treats `partially_filled`, `pending_cancel`, `pending_update`, `triggered` as working, `canceled`/`expired` hide the
line, one marker per fill, stop/stop-limit labels, an unknown state string renders neutral; `data-state` is the raw
state; the mock emits v1 orders and a partial scenario. Open UX choice for the chart feature (not decided here): a
stop-limit line is drawn at its limit price with the trigger in the label. RED observed in `display.test.ts` (15
failed). Verification: typecheck ok, vitest 84 passed, Playwright mock 10/10, `npm run test:real` 5/5 (run by the
orchestrator after the release build; the first waits used `pgrep -f`, which matches its own command line and never
ends). Neon pass 1 (`/var/tmp/tickbrew-gateway-v1/neon-t5-r1.md`): NO BLOCKERS; 2 major (a market order draws a line
at price 0, confirmed at `client/src/display.ts:138` and `client/src/app.ts:173`; a racy 600 ms window in the
partial-fill Playwright test), 1 minor (float math and `null` prices in the mock), 2 pre-existing (mock `stepDelayMs`
not reset, taken into the batch; `(late)` label not refreshed on existing fill markers, follow-up). One fix batch
launched on tickbrew-writer (`t5-fix-prompt.md`).

**L24 (2026-12-11):** T5 fix batch committed as `920b485` (6 files, +125/-13, inside `client/**`): a view without a
line price never draws a line (`displayFor`, and a guard in `app.ts`); the partial-fill Playwright test is driven by
manual mock steps; the mock does BigInt-scaled quantity math, accepts `null` prices, uses the advanced price on its
default fill, and restores `stepDelayMs` on reset. RED observed for items 1 (9 vitest cases), 3 and 4. Verification
by the writer: typecheck ok, vitest 98 passed, Playwright mock 11/11, `test:real` 5/5. Neon pass 2
(`/var/tmp/tickbrew-gateway-v1/neon-t5-r2.md`; the first attempt exited 3 because agy may not read `/var/tmp`, so the
findings now go inline in the focus): all four FIXED, NO BLOCKERS. Two new minor findings in test-only code, left as
follow-ups (no second correction for new findings): the mock builds a default fill with a `null` price after an
order was advanced to market with `price: null`; `client/tests/mock.test.ts:110` asserts `avg_px ?? '101.00'`, which
is vacuous. Follow-ups so far: the `link.rs` write-error race (L20), the `(late)` label on existing fill markers (L23),
these two mock items, the unused `mut` in `crates/tickbrew/tests/e2e.rs`. T5 done. Session cut here (L22); next: T6
(S12) in a new chat, on agy `write.sh` if its Claude quota is back after 2026-12-11 15:27Z. Branch: 27 commits over
`origin/main` (+11410/-1077), not pushed, no PR; publishing needs the `ask-on-risk` chain decision.

**L25 (2026-12-11, user):** New session. The maintainer's Google AI browser findings
(`/var/tmp/tickbrew-gateway-v1/scout-findings-verify.md` holds the Gemini scout check, sources unverified) were
checked against S12 and NautilusTrader 0.69 source. Valid: the "together" rung can flip a position where the venue
does not enforce reduce-only (CME via IBKR, CQG, Rithmic, Tradovate; IBKR's TWS order has no reduce-only); the
0.69 sandbox does enforce it (`matching_engine/mod.rs:3846-3870`, `use_reduce_only`). CME rejects stops through the
last trade (iLink 2060/2061). cTrader stop losses are position attributes (`ProtoOAAmendPositionSLTPReq`,
`TRADING_BAD_STOPS` 126), so its conversion is `ProtoOAClosePositionReq`. Contradicted: "no API replaces Stop to
Market in one request" (TradeStation v3 replace can). Errors in the browser document: its campaign breakeven formula
has the wrong sign (P_BE = avg_px_open − (realized_pnl − estimated closing commission)/(signed_qty × point_value);
NautilusTrader's `realized_pnl` already subtracts paid commissions); its campaign rule "net 0 to non-zero" is
netting-only. OCO/brackets do not exist in v1; the bracket feature must define conversion against siblings. User
answer on S12 step 3: "Según capacidad del venue (Recomendado)". On the vision changes (branch
`docs/vision-ai-native`, separate PR): "Tu recomendación de Dejarla para un PR aparte está bien, tengo solo estas
observaciones: La terminal no es exclusiva para scalpers, pero debe ser amigable para ellos, al estilo de plataformas
como Atas o Quantower. Todo lo que el usuario agregue, quite, y/o opere en los charts debe poder tener un registro
claro para que un agente IA lo entienda con fluidez, igualmetne si es un agente quien los crea, modifica, y/o opere a
petición explicita del usuario. Me parece la terminal comercial SaaS de LuxAlgo "Vela" ya opera en esta dirección
para usarlos como modelo." Applied as `e7b0366` on that branch. S12 rewritten; T6 contract written by the
orchestrator: `stop_in_market` per user, per account and per command; engine `conversion` line with routes
`direct`, `together`, `cancel_first`; market order at `<order command_id>.m` with `converted_from`/`converted_to`;
modify command state `converted`; CLI follows the market order. `agy usage`: Claude 100%, so T6 goes to
`tools/agy/write.sh`.

**L26 (2026-12-11):** The agy writer stopped after reading (exit 4, no edits, 34% of its 5-hour Claude quota spent);
T6 relaunched on tickbrew-writer. T6 committed as `f65be41` (15 files, +3385/-104, all inside the declared
surfaces). Writer report: classifiers on NautilusTrader 0.69's texts (submit `"... order stop px of {px} was in the
market: bid=.., ask=.., but rejected because of configuration"`, modify `"... order new stop px of {px} was in the
market: bid=.., ask=.."`); RED observed for 6 engine conversion tests and the Gateway/CLI conversion tests;
`cargo test --workspace` 0 failures, `npm test` 98 passed; parent spot check: engine protocol tests ok. Declared
deviations: converted command `reason` cleared on `started` (set only on `aborted`); no deadline for the converted
market order; CLI waits up to 1 s for `converted_to`; on `together` the stop's `canceled` can precede the market
order's events; invalid `stop_in_market` on the engine wire is `malformed`; no engine-level `aborted` test; the
`Registry` now owns client order id allocation. Neon pass 1 launched (base `72aff17`).

**L27 (2026-12-11):** Neon T6 pass 1 (`/var/tmp/tickbrew-gateway-v1/neon-t6-r1.md`): NO BLOCKERS; 3 major, 3 minor.
(1) a client cancel in flight with a conversion: `settle()` hands the engine's own `canceled` the client's
`cause_command_id`, and a cancel or modify arriving during the conversion is accepted (confirmed at
`crates/tickbrew-engine/src/node.rs:664-680`, `server.rs:697`); (2) the converted market order has no 3 s deadline;
(3) the CLI submit grace loop swallows read failures and exits `6` instead of `5`; (4) duplicate and half-updated
`order_update` for the stop on `together`; (5) the CLI waits for a conversion after a rejected modify of a non-stop
order, and does not end the wait when the stop becomes `unknown`; (6) invalid `stop_in_market` on the engine wire is
`malformed`, unlike `side` and `order_type`. Accepted deviations: `reason` cleared on `converted`, `canceled` may
precede the market order's events on `together`, `Registry` owns client order ids. Contract updated for (1), (2),
(5), (6) and the CLI 1 s wait. One fix batch launched.

**L28 (2026-12-11):** T6 fix batch: agy started it and hit its 5-hour Claude limit mid-run (0% until 20:44Z) with a
partial diff (Gateway, CLI, proto); tickbrew-writer reviewed it (fixed a `take(0)` that disabled the market order
deadline) and implemented item 1 in the engine (`OrderRecord.converting`; no conversion with a client cancel in
flight; `invalid_state` while converting; the engine's own cancel events never consume the client's cancel).
Committed as `e408a4d` (9 files, +578/-34, inside the surfaces). `cargo test --workspace` 0 failures; RED observed
by mutation for the 4 engine unit tests only (the other tests were written by agy). Neon pass 2
(`/var/tmp/tickbrew-gateway-v1/neon-t6-r2.md`): all six findings FIXED, NO BLOCKERS; two minor defects introduced
by the fix, left as follow-ups (correction bound reached): (F1) `settle` and the `converting` transition take the
registry lock separately, so a pipelined second `modify_order` can slip in between and reach NautilusTrader during
the conversion (`node.rs:466-474`; fix: check `converting` in `node::modify`/`node::cancel` or do both under one
lock); (F2) a non-terminal `cancel_rejected` of the engine's own cancel leaves `converting` set, so the live stop
refuses every client cancel and modify until it closes (latent: the 0.69 sandbox only rejects cancels of closed
orders); fix together with the contract text "until the stop is terminal or the conversion is `aborted`". T6 done.
Next: feature-wide independent verifier, then the PR chain decision (branch well over 400 lines).

**L29 (2026-12-11, user):** New session. "Sí, F1 y F2 antes del verificador (Recomendado)"; PR chain strategy:
"stacked-to-main (Recomendado)". Two background waits left by the previous session (`pgrep -f 'cargo test
--workspace'` matching its own command line, as in L23) were stopped; no cargo process was running. Contract for F2
(`docs/protocol-v1.md` § Stop moved or placed into the market, error codes): the `converting` refusal also ends when
the engine's own cancel is `cancel_rejected` with the stop still open, and is checked when the command is handled, so
a queued `modify_order` never reaches NautilusTrader (F1). `agy usage`: Claude 5-hour 0% until 20:44Z, so T7 goes to
tickbrew-writer. After T7: one independent verifier over the whole feature (base `3611030`), then the chain.

**L30 (2026-12-11):** T7 committed as `f5ff998` (engine `node.rs`, `server.rs`, inside the surfaces): `node::cancel` and
`node::modify` call `refuse_if_converting` under the registry lock (same `converting_message` as `server::reserve`);
`settle` clears `converting` on a non-terminal `cancel_rejected` of the engine's own cancel. RED observed for the F2
unit test; the F1 unit test was compile-level RED (its two call sites need a live NautilusTrader cache). Writer:
`cargo test --workspace` 0 failures; parent spot check: engine `--lib` 28 passed. Neon recheck
(`/var/tmp/tickbrew-gateway-v1/neon-t7-r1.md`): F1 and F2 FIXED, NO BLOCKERS; one minor defect introduced: the test
`a_conversion_marks_the_stop_converting_until_it_is_terminal` settles `CancelRejected` before the terminal
`Canceled`, so it no longer proves that the terminal event clears `converting` (confirmed at `node.rs:2632-2650`).
Independent verifier (Sonnet, base `3611030`, candidate `f5ff998`, real `serve` and CLI in a scratch copy): S1-S12
met (S12 for the v1 simulation scope; `cancel_first` and the L29 refusal through the suite and code reading), NO
BLOCKERS, no new durable probes (its probes are already covered by `cli.rs`, `e2e.rs`, `protocol.rs`). Advisories:
A1 the Gateway echoes `"99.750"` unnormalized (the engine normalizes); A2 the `op` error text on a positions path
lists order ops; A3 the hedging `position_id` example was stale (`P-20261211-171346-001-001-1` observed), fixed in
`docs/gateway-api-v1.md`; A4 the recorded follow-ups were not reproduced, the unused `mut` was confirmed. A
test-only writer fixes the Neon minor and the unused `mut`. Verifier scratch removed.

**L31 (2026-12-11):** Test-only follow-up (tickbrew-writer): the converting test settles only `PendingCancel` before
the terminal `Canceled` and asserts `converting` stays set, then cleared; RED observed by mutation (removing
`record.converting = false` on terminal fails it at `node.rs:2645`); unused `mut` removed in `e2e.rs`. Parent check:
engine `--lib` 28 passed. Feature closed. Chain (`stacked-to-main`, L29), one PR per task at its closing commit,
without lockfiles: (1) T0+T1 to `79a10b5` +3478/-817; (2) T2 to `c24b440` +2026/-145; (3) T3 to `da40c31`
+4041/-194; (4) T4 to `5a3613a` +1658/-27; (5) T5 to `72aff17` +408/-61; (6) T6+T7 to the branch head, about
+4290/-150. Every slice but (5) is over 400 lines; splitting further would separate tests from their code, so each
carries a `size:exception` recommendation. Between merges of (2) and (5) the web client on `main` still reads
`order.fill`; merge the chain without a pause. Push and PR creation wait for the maintainer's authorization.

**L32 (2026-12-11, user):** "Sí, push y los 7 PRs (Recomendado)". Pushed and opened (no labels; the repository has no
`size:exception` label, so the recommendation is in each body): #17 `feat/gateway-v1-1-protocol` → `main`
(+3478/-817), #18 `-2-orders` (+2026/-145), #19 `-3-cancel-modify` (+4041/-194), #20 `-4-positions` (+1658/-27),
#21 `-5-client` (+408/-61), #22 `feat/gateway-v1` at `a674aec` (+4285/-137), each based on the previous branch;
#23 `docs/vision-ai-native` → `main`. Merges are the maintainer's, in order, with merge commits; after each merge
the next PR is retargeted to `main`. This entry is a local commit on `feat/gateway-v1`, pushed with the next change
to #22.
