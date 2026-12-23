//! Read-only execution client tests against the scripted local cTrader server.

use std::cell::RefCell;
use std::rc::Rc;
use std::str::FromStr;
use std::time::Duration;

use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::ExecutionClient;
use nautilus_common::clock::VirtualClock;
use nautilus_common::factories::{ExecutionClientFactory, OrderEventFactory, OrderFactory};
use nautilus_common::live::runner::replace_exec_event_sender;
use nautilus_common::messages::execution::{
    BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReportsBuilder,
    GenerateOrderStatusReportBuilder, GenerateOrderStatusReportsBuilder,
    GeneratePositionStatusReportsBuilder, ModifyOrder, SubmitOrder, SubmitOrderList,
};
use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::enums::{
    AccountType, LiquiditySide, OmsType, OrderSide, OrderStatus, OrderType, PositionSide,
    TimeInForce,
};
use nautilus_model::events::OrderEventAny;
use nautilus_model::identifiers::{
    AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TradeId, TraderId,
    Venue, VenueOrderId,
};
use nautilus_model::orders::{Order, OrderAny, OrderList};
use nautilus_model::position::Position;
use nautilus_model::types::{Currency, Price, Quantity};
use rust_decimal::Decimal;
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{Session, SessionConfig};
use tickbrew_ctrader::testing::{P, Script, Server, creds, scratch, spawn};
use tickbrew_ctrader_adapter::{
    CtraderDataClientConfig, CtraderExecutionClient, CtraderExecutionClientConfig,
    CtraderExecutionClientFactory, ORDER_LABEL, resolve_oms_type,
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const WAIT: Duration = Duration::from_secs(5);
const MS: u64 = 1_000_000;

struct Fx {
    server: Server,
    client: CtraderExecutionClient,
    rx: UnboundedReceiver<ExecutionEvent>,
    cache: CacheView,
    cache_rc: Rc<RefCell<Cache>>,
    config: CtraderExecutionClientConfig,
    _dir: tempfile::TempDir,
}

impl Fx {
    fn cache_order(&self, order: OrderAny) {
        self.cache_rc
            .borrow_mut()
            .add_order(order, None, None, false)
            .unwrap();
    }

    fn submit(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        if self
            .cache
            .borrow()
            .order(&cmd.order_init.client_order_id)
            .is_none()
        {
            self.cache_order(OrderAny::try_from(cmd.order_init.clone()).unwrap());
        }
        self.client.submit_order(cmd)
    }
}

async fn cached_position(fx: &Fx, id: &str, side: OrderSide) -> Position {
    let instrument = &fx.config.instruments.get().await.unwrap()[0].instrument;
    let order = reducing_market(side, false);
    let events =
        OrderEventFactory::new(trader_id(), fx.config.account_id, AccountType::Margin, None);
    let OrderEventAny::Filled(fill) = events.generate_order_filled(
        &order,
        VenueOrderId::from("opening"),
        Some(PositionId::from(id)),
        TradeId::from("opening"),
        Quantity::from("1000"),
        Price::from("1.10000"),
        Currency::USD(),
        None,
        LiquiditySide::Taker,
        ts(),
        ts(),
    ) else {
        panic!("expected fill")
    };
    Position::new(instrument, fill)
}

async fn seed_position(fx: &Fx) {
    let position = cached_position(fx, "701", OrderSide::Buy).await;
    fx.cache_rc
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Hedging)
        .unwrap();
}

fn reply<M: prost::Message>(req: P, res: P, m: &M) -> (u32, ProtoMessage) {
    (req as u32, wrap(res as u32, m, Some(String::new())))
}

#[derive(Clone)]
struct Venue_ {
    account_type: Option<ProtoOaAccountType>,
    balance: i64,
    money_digits: u32,
    deposit_asset: i64,
    orders: Vec<ProtoOaOrder>,
    positions: Vec<ProtoOaPosition>,
    deals: Vec<ProtoOaDeal>,
}

impl Default for Venue_ {
    fn default() -> Self {
        Self {
            account_type: Some(ProtoOaAccountType::Hedged),
            balance: 12_345,
            money_digits: 2,
            deposit_asset: 11,
            orders: vec![],
            positions: vec![],
            deals: vec![],
        }
    }
}

fn trade_data(volume: i64, side: ProtoOaTradeSide, open_ms: i64) -> ProtoOaTradeData {
    ProtoOaTradeData {
        symbol_id: 1,
        volume,
        trade_side: side as i32,
        open_timestamp: Some(open_ms),
        ..Default::default()
    }
}

fn limit_order(id: i64, client_order_id: &str) -> ProtoOaOrder {
    ProtoOaOrder {
        order_id: id,
        trade_data: trade_data(100_000, ProtoOaTradeSide::Buy, 1_700_000_000_000),
        order_type: ProtoOaOrderType::Limit as i32,
        order_status: ProtoOaOrderStatus::OrderStatusAccepted as i32,
        limit_price: Some(1.095),
        client_order_id: Some(client_order_id.into()),
        time_in_force: Some(ProtoOaTimeInForce::GoodTillCancel as i32),
        utc_last_update_timestamp: Some(1_700_000_100_000),
        ..Default::default()
    }
}

fn position(id: i64, volume: i64, side: ProtoOaTradeSide, price: f64) -> ProtoOaPosition {
    ProtoOaPosition {
        position_id: id,
        trade_data: trade_data(volume, side, 1_700_000_000_000),
        position_status: ProtoOaPositionStatus::PositionStatusOpen as i32,
        swap: 0,
        price: Some(price),
        utc_last_update_timestamp: Some(1_700_000_200_000),
        ..Default::default()
    }
}

fn deal(id: i64, status: ProtoOaDealStatus) -> ProtoOaDeal {
    ProtoOaDeal {
        deal_id: id,
        order_id: 501,
        position_id: 701,
        volume: 100_000,
        filled_volume: 100_000,
        symbol_id: 1,
        create_timestamp: 1_700_000_250_000,
        execution_timestamp: 1_700_000_300_000,
        execution_price: Some(1.10123),
        trade_side: ProtoOaTradeSide::Buy as i32,
        deal_status: status as i32,
        commission: Some(-350),
        money_digits: Some(2),
        ..Default::default()
    }
}

fn venue_script(v: &Venue_) -> Vec<(u32, ProtoMessage)> {
    let trader = ProtoOaTrader {
        ctid_trader_account_id: 1,
        balance: v.balance,
        deposit_asset_id: v.deposit_asset,
        money_digits: Some(v.money_digits),
        account_type: v.account_type.map(|t| t as i32),
        ..Default::default()
    };
    let light = ProtoOaLightSymbol {
        symbol_id: 1,
        symbol_name: Some("EURUSD".into()),
        base_asset_id: Some(10),
        quote_asset_id: Some(11),
        symbol_category_id: Some(20),
        ..Default::default()
    };
    let full = ProtoOaSymbol {
        symbol_id: 1,
        digits: 5,
        pip_position: 4,
        step_volume: Some(1_000),
        min_volume: Some(1_000),
        lot_size: Some(10_000_000),
        ..Default::default()
    };
    vec![
        reply(
            P::ProtoOaTraderReq,
            P::ProtoOaTraderRes,
            &ProtoOaTraderRes {
                ctid_trader_account_id: 1,
                trader,
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaReconcileReq,
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes {
                ctid_trader_account_id: 1,
                position: v.positions.clone(),
                order: v.orders.clone(),
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaDealListReq,
            P::ProtoOaDealListRes,
            &ProtoOaDealListRes {
                ctid_trader_account_id: 1,
                deal: v.deals.clone(),
                has_more: false,
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaSymbolsListReq,
            P::ProtoOaSymbolsListRes,
            &ProtoOaSymbolsListRes {
                ctid_trader_account_id: 1,
                symbol: vec![light],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaSymbolByIdReq,
            P::ProtoOaSymbolByIdRes,
            &ProtoOaSymbolByIdRes {
                ctid_trader_account_id: 1,
                symbol: vec![full],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaAssetListReq,
            P::ProtoOaAssetListRes,
            &ProtoOaAssetListRes {
                ctid_trader_account_id: 1,
                asset: vec![
                    ProtoOaAsset {
                        asset_id: 10,
                        name: "EUR".into(),
                        ..Default::default()
                    },
                    ProtoOaAsset {
                        asset_id: 11,
                        name: "USD".into(),
                        ..Default::default()
                    },
                    ProtoOaAsset {
                        asset_id: 12,
                        name: "BTC".into(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaAssetClassListReq,
            P::ProtoOaAssetClassListRes,
            &ProtoOaAssetClassListRes {
                ctid_trader_account_id: 1,
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaSymbolCategoryReq,
            P::ProtoOaSymbolCategoryRes,
            &ProtoOaSymbolCategoryListRes {
                ctid_trader_account_id: 1,
                ..Default::default()
            },
        ),
    ]
}

fn trader_id() -> TraderId {
    TraderId::from("TRADER-001")
}

fn strategy_id() -> StrategyId {
    StrategyId::from("S-001")
}

fn eurusd() -> InstrumentId {
    InstrumentId::from("EURUSD.CTRADER-DEMO")
}

fn client_id() -> ClientId {
    ClientId::new("CTRADER-1")
}

async fn fixture(v: Venue_) -> Fx {
    fixture_with(v, Duration::from_secs(10)).await
}

async fn fixture_with(v: Venue_, request_timeout: Duration) -> Fx {
    let (tx, rx) = unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);
    let server = spawn(Script::default()).await;
    server.set_replace(venue_script(&v));
    let dir = scratch();
    let session = Session::connect(
        SessionConfig {
            request_timeout,
            ..SessionConfig::new(server.url.clone(), 1)
        },
        creds(&dir),
    )
    .await
    .unwrap();
    let venue = Venue::new("CTRADER-DEMO");
    // The data client's configuration owns the shared instruments; the execution client reuses them.
    let data =
        CtraderDataClientConfig::new(client_id(), venue, vec!["EURUSD".into()], session.clone());
    // The OMS is resolved before the node is built; NautilusTrader copies it at registration.
    let oms = resolve_oms_type(&session).await.unwrap();
    let config = CtraderExecutionClientConfig::new(
        client_id(),
        AccountId::from("CTRADER-1"),
        venue,
        oms,
        session,
        data.instruments.clone(),
    );
    let cache_rc = Rc::new(RefCell::new(Cache::default()));
    let cache = CacheView::new(cache_rc.clone());
    let client = CtraderExecutionClient::new(config.clone(), trader_id(), cache.clone()).unwrap();
    Fx {
        server,
        client,
        rx,
        cache,
        cache_rc,
        config,
        _dir: dir,
    }
}

async fn next(fx: &mut Fx) -> ExecutionEvent {
    tokio::time::timeout(WAIT, fx.rx.recv())
        .await
        .expect("no execution event in time")
        .expect("channel closed")
}

async fn no_event(fx: &mut Fx) {
    assert!(
        tokio::time::timeout(Duration::from_millis(300), fx.rx.recv())
            .await
            .is_err(),
        "unexpected execution event"
    );
}

fn ts() -> UnixNanos {
    UnixNanos::from(1_700_000_000_000_000_000u64)
}

fn orders_cmd() -> nautilus_common::messages::execution::GenerateOrderStatusReports {
    GenerateOrderStatusReportsBuilder::default()
        .ts_init(ts())
        .open_only(false)
        .build()
        .unwrap()
}

fn positions_cmd() -> nautilus_common::messages::execution::GeneratePositionStatusReports {
    GeneratePositionStatusReportsBuilder::default()
        .ts_init(ts())
        .build()
        .unwrap()
}

fn fills_cmd() -> nautilus_common::messages::execution::GenerateFillReports {
    GenerateFillReportsBuilder::default()
        .ts_init(ts())
        .start(Some(UnixNanos::from(1_700_000_000u64 * 1_000_000_000)))
        .end(Some(UnixNanos::from(1_700_000_500u64 * 1_000_000_000)))
        .build()
        .unwrap()
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}

/// The trading requests that a denied or refused order never puts on the wire (the order path writes new, amend and
/// cancel order, and the close of a position, only for an order it accepts).
const TRADING_TYPES: [P; 2] = [P::ProtoOaAmendPositionSltpReq, P::ProtoOaClosePositionReq];

fn assert_no_trading_on_the_wire(server: &Server) {
    for t in TRADING_TYPES {
        assert_eq!(server.count(t as u32), 0, "{t:?} reached the wire");
    }
}

#[tokio::test]
async fn a_hedged_account_reports_its_pending_order_and_both_positions_of_one_symbol() {
    let mut fx = fixture(Venue_ {
        orders: vec![limit_order(501, "O-1")],
        positions: vec![
            position(701, 100_000, ProtoOaTradeSide::Buy, 1.10123),
            position(702, 200_000, ProtoOaTradeSide::Sell, 1.1111),
        ],
        ..Venue_::default()
    })
    .await;
    assert!(!fx.client.is_connected());
    fx.client.connect().await.unwrap();
    assert!(fx.client.is_connected());
    assert_eq!(fx.client.oms_type(), OmsType::Hedging);
    assert_eq!(fx.client.account_id(), AccountId::from("CTRADER-1"));
    assert_eq!(fx.client.client_id(), client_id());
    assert_eq!(fx.client.venue(), Venue::new("CTRADER-DEMO"));

    let orders = fx
        .client
        .generate_order_status_reports(&orders_cmd())
        .await
        .unwrap();
    assert_eq!(orders.len(), 1);
    let o = &orders[0];
    assert_eq!(o.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(o.client_order_id, Some(ClientOrderId::from("O-1")));
    assert_eq!(o.instrument_id, eurusd());
    assert_eq!(o.account_id, AccountId::from("CTRADER-1"));
    assert_eq!(o.order_side, Some(OrderSide::Buy));
    assert_eq!(o.order_type, OrderType::Limit);
    assert_eq!(o.time_in_force, TimeInForce::Gtc);
    assert_eq!(o.order_status, OrderStatus::Accepted);
    assert_eq!(o.quantity.as_decimal(), dec("1000"));
    assert_eq!(o.filled_qty.as_decimal(), dec("0"));
    assert_eq!(o.price, Some(Price::from("1.09500")));
    assert_eq!(o.ts_accepted, UnixNanos::from(1_700_000_000_000 * MS));
    assert_eq!(o.ts_last, UnixNanos::from(1_700_000_100_000 * MS));

    let mut positions = fx
        .client
        .generate_position_status_reports(&positions_cmd())
        .await
        .unwrap();
    positions.sort_by_key(|p| p.venue_position_id.map(|id| id.to_string()));
    assert_eq!(positions.len(), 2);
    assert!(
        positions
            .iter()
            .all(|p| p.instrument_id == eurusd() && p.account_id == AccountId::from("CTRADER-1"))
    );
    assert_eq!(
        positions[0].venue_position_id,
        Some(PositionId::from("701"))
    );
    assert_eq!(positions[0].position_side, PositionSide::Long);
    assert_eq!(positions[0].quantity.as_decimal(), dec("1000"));
    assert_eq!(positions[0].avg_px_open, Some(dec("1.10123")));
    assert_eq!(
        positions[1].venue_position_id,
        Some(PositionId::from("702"))
    );
    assert_eq!(positions[1].position_side, PositionSide::Short);
    assert_eq!(positions[1].quantity.as_decimal(), dec("2000"));
    assert_eq!(positions[1].signed_decimal_qty, dec("-2000"));
    assert_eq!(positions[1].avg_px_open, Some(dec("1.1111")));

    // A report for one order and a filter by instrument.
    let one = GenerateOrderStatusReportBuilder::default()
        .ts_init(ts())
        .venue_order_id(Some(VenueOrderId::from("501")))
        .build()
        .unwrap();
    assert_eq!(
        fx.client
            .generate_order_status_report(&one)
            .await
            .unwrap()
            .unwrap()
            .venue_order_id,
        VenueOrderId::from("501")
    );
    let missing = GenerateOrderStatusReportBuilder::default()
        .ts_init(ts())
        .venue_order_id(Some(VenueOrderId::from("999")))
        .build()
        .unwrap();
    assert!(
        fx.client
            .generate_order_status_report(&missing)
            .await
            .unwrap()
            .is_none()
    );
    let other = GeneratePositionStatusReportsBuilder::default()
        .ts_init(ts())
        .instrument_id(Some(InstrumentId::from("GBPUSD.CTRADER-DEMO")))
        .build()
        .unwrap();
    assert!(
        fx.client
            .generate_position_status_reports(&other)
            .await
            .unwrap()
            .is_empty()
    );

    // The instruments were requested once, by whoever connected first.
    assert_eq!(fx.server.count(P::ProtoOaSymbolsListReq as u32), 1);
    assert_eq!(fx.server.count(P::ProtoOaSymbolByIdReq as u32), 1);
    assert_no_trading_on_the_wire(&fx.server);
}

#[tokio::test]
async fn mass_status_reads_labels_after_a_position_opens_between_requests() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    // Hold either first response until the new position has appeared. Both possible
    // request orders see the same venue transition, without relying on wall-clock timing.
    fx.server.set_silent(vec![
        P::ProtoOaReconcileReq as u32,
        P::ProtoOaDealListReq as u32,
    ]);
    let before = fx.server.all_types().len();
    let status = tokio::time::timeout(WAIT, async {
        let (status, ()) = tokio::join!(fx.client.generate_mass_status(None), async {
            let request = loop {
                let request = {
                    let log = fx.server.log.lock().unwrap();
                    log.iter()
                        .skip(before)
                        .find(|(_, m)| {
                            m.payload_type == P::ProtoOaReconcileReq as u32
                                || m.payload_type == P::ProtoOaDealListReq as u32
                        })
                        .map(|(_, m)| m.clone())
                };
                if let Some(request) = request {
                    break request;
                }
                tokio::task::yield_now().await;
            };
            fx.server.set_replace(venue_script(&Venue_ {
                positions: vec![labelled_position(701, Some("tickbrew"))],
                deals: vec![deal(9001, ProtoOaDealStatus::Filled)],
                ..Default::default()
            }));
            fx.server.set_silent(vec![]);
            // The first request's snapshot precedes the opening; its response is empty.
            let response = if request.payload_type == P::ProtoOaReconcileReq as u32 {
                wrap(
                    P::ProtoOaReconcileRes as u32,
                    &ProtoOaReconcileRes {
                        ctid_trader_account_id: 1,
                        ..Default::default()
                    },
                    request.client_msg_id,
                )
            } else {
                wrap(
                    P::ProtoOaDealListRes as u32,
                    &ProtoOaDealListRes {
                        ctid_trader_account_id: 1,
                        has_more: false,
                        ..Default::default()
                    },
                    request.client_msg_id,
                )
            };
            fx.server.push(response);
        });
        status.unwrap().unwrap()
    })
    .await
    .unwrap();
    assert_eq!(
        status.position_reports().get(&eurusd()).map(Vec::len),
        Some(1)
    );
    assert!(status.fill_reports().is_empty());
    assert_eq!(position_owner(&fx, "701"), Some(true));
    assert_no_trading_on_the_wire(&fx.server);
}

#[tokio::test]
async fn mass_status_combines_orders_positions_and_fills() {
    let mut fx = fixture(Venue_ {
        orders: vec![limit_order(501, "O-1")],
        positions: vec![
            position(701, 100_000, ProtoOaTradeSide::Buy, 1.10123),
            position(702, 200_000, ProtoOaTradeSide::Sell, 1.1111),
        ],
        deals: vec![deal(9001, ProtoOaDealStatus::Filled)],
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let status = fx
        .client
        .generate_mass_status(Some(60))
        .await
        .unwrap()
        .expect("a mass status");
    assert_eq!(status.client_id, client_id());
    assert_eq!(status.account_id, AccountId::from("CTRADER-1"));
    assert_eq!(status.venue, Venue::new("CTRADER-DEMO"));
    assert_eq!(status.order_reports().len(), 1);
    assert_eq!(
        status.position_reports().get(&eurusd()).map(Vec::len),
        Some(2)
    );
    assert_eq!(
        status
            .fill_reports()
            .get(&VenueOrderId::from("501"))
            .map(Vec::len),
        Some(1)
    );
    // The deal window includes the lookback and sixty seconds ahead of the local clock.
    let req = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(req.len(), 1);
    let (from, to) = (req[0].from_timestamp.unwrap(), req[0].to_timestamp.unwrap());
    assert_eq!(to - from, 61 * 60 * 1000);
    assert_no_trading_on_the_wire(&fx.server);
}

#[tokio::test]
async fn a_netted_account_is_netting_and_positions_carry_no_venue_position_id() {
    let mut fx = fixture(Venue_ {
        account_type: Some(ProtoOaAccountType::Netted),
        positions: vec![position(701, 100_000, ProtoOaTradeSide::Buy, 1.10123)],
        deals: vec![deal(9001, ProtoOaDealStatus::Filled)],
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    assert_eq!(fx.client.oms_type(), OmsType::Netting);
    let positions = fx
        .client
        .generate_position_status_reports(&positions_cmd())
        .await
        .unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].venue_position_id, None);
    assert_eq!(positions[0].position_side, PositionSide::Long);
    let fills = fx.client.generate_fill_reports(fills_cmd()).await.unwrap();
    assert_eq!(fills[0].venue_position_id, None);
}

#[tokio::test]
async fn an_account_type_the_venue_omits_is_hedged_as_the_protocol_defaults() {
    let mut fx = fixture(Venue_ {
        account_type: None,
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    assert_eq!(fx.client.oms_type(), OmsType::Hedging);
}

#[tokio::test]
async fn an_empty_account_has_no_reports_and_an_empty_mass_status() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    assert!(
        fx.client
            .generate_order_status_reports(&orders_cmd())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fx.client
            .generate_position_status_reports(&positions_cmd())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        fx.client
            .generate_fill_reports(fills_cmd())
            .await
            .unwrap()
            .is_empty()
    );
    let status = fx
        .client
        .generate_mass_status(None)
        .await
        .unwrap()
        .expect("a mass status");
    assert!(
        status.order_reports().is_empty()
            && status.position_reports().is_empty()
            && status.fill_reports().is_empty()
    );
    // The account state is still published.
    let ExecutionEvent::Account(state) = next(&mut fx).await else {
        panic!("expected the account state")
    };
    assert_eq!(state.balances.len(), 1);
}

#[tokio::test]
async fn the_account_state_uses_the_trader_money_digits() {
    // moneyDigits 2: 12345 is 123.45.
    let mut fx = fixture(Venue_ {
        balance: 12_345,
        money_digits: 2,
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(state) = next(&mut fx).await else {
        panic!("expected the account state")
    };
    assert_eq!(state.account_id, AccountId::from("CTRADER-1"));
    assert_eq!(state.account_type, AccountType::Margin);
    assert!(state.is_reported);
    assert_eq!(state.balances.len(), 1);
    let b = &state.balances[0];
    assert_eq!(b.currency.code.as_str(), "USD");
    assert_eq!(b.total.as_decimal(), dec("123.45"));
    assert_eq!(b.free.as_decimal(), dec("123.45"));
    assert_eq!(b.locked.as_decimal(), dec("0"));
    assert!(
        fx.client.get_account().is_none(),
        "the account lives in the cache once the engine applied the state"
    );
    no_event(&mut fx).await;

    // moneyDigits 8: 10053099944 is 100.53099944.
    let mut fx = fixture(Venue_ {
        balance: 10_053_099_944,
        money_digits: 8,
        deposit_asset: 12,
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(state) = next(&mut fx).await else {
        panic!("expected the account state")
    };
    let b = &state.balances[0];
    assert_eq!(b.currency.code.as_str(), "BTC");
    assert_eq!(b.total.as_decimal(), dec("100.53099944"));
}

#[tokio::test]
async fn fill_reports_come_from_the_deal_list_within_the_window_and_skip_unfilled_deals() {
    let mut fx = fixture(Venue_ {
        deals: vec![
            deal(9001, ProtoOaDealStatus::Filled),
            deal(9002, ProtoOaDealStatus::Rejected),
        ],
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let fills = fx.client.generate_fill_reports(fills_cmd()).await.unwrap();
    assert_eq!(fills.len(), 1, "a rejected deal executed nothing");
    let f = &fills[0];
    assert_eq!(f.trade_id.to_string(), "9001");
    assert_eq!(f.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(f.instrument_id, eurusd());
    assert_eq!(f.order_side, OrderSide::Buy);
    assert_eq!(f.last_qty.as_decimal(), dec("1000"));
    assert_eq!(f.last_px, Price::from("1.10123"));
    // cTrader reports a charge as a negative amount; NautilusTrader a charge as a positive one.
    assert_eq!(f.commission.as_decimal(), dec("3.50"));
    assert_eq!(f.liquidity_side, LiquiditySide::NoLiquiditySide);
    assert_eq!(f.venue_position_id, Some(PositionId::from("701")));
    assert_eq!(f.ts_event, UnixNanos::from(1_700_000_300_000 * MS));
    let req = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(
        (req[0].from_timestamp, req[0].to_timestamp),
        (Some(1_700_000_000_000), Some(1_700_000_500_000))
    );

    // Filters: another order id yields nothing.
    let other = GenerateFillReportsBuilder::default()
        .ts_init(ts())
        .venue_order_id(Some(VenueOrderId::from("777")))
        .build()
        .unwrap();
    assert!(
        fx.client
            .generate_fill_reports(other)
            .await
            .unwrap()
            .is_empty()
    );
}

fn execution_event(
    kind: ProtoOaExecutionType,
    order: Option<ProtoOaOrder>,
    position: Option<ProtoOaPosition>,
    deal: Option<ProtoOaDeal>,
) -> ProtoMessage {
    let e = ProtoOaExecutionEvent {
        ctid_trader_account_id: 1,
        execution_type: kind as i32,
        order,
        position,
        deal,
        ..Default::default()
    };
    wrap(P::ProtoOaExecutionEvent as u32, &e, None)
}

#[tokio::test]
async fn an_execution_event_updates_the_reported_position_and_order() {
    let mut fx = fixture(Venue_ {
        orders: vec![limit_order(501, "O-1")],
        positions: vec![position(701, 100_000, ProtoOaTradeSide::Buy, 1.10123)],
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!("expected the account state first")
    };
    let before = fx
        .client
        .generate_position_status_reports(&positions_cmd())
        .await
        .unwrap();
    assert_eq!(before[0].quantity.as_decimal(), dec("1000"));

    // The limit order fills and grows position 701 to 3000.
    let mut filled = limit_order(501, "O-1");
    filled.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    filled.executed_volume = Some(100_000);
    filled.execution_price = Some(1.095);
    let mut grown = position(701, 300_000, ProtoOaTradeSide::Buy, 1.0991);
    grown.utc_last_update_timestamp = Some(1_700_000_400_000);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(filled),
        Some(grown),
        Some(deal(9001, ProtoOaDealStatus::Filled)),
    ));

    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) = next(&mut fx).await
    else {
        panic!("expected the order with its fill")
    };
    assert_eq!(order.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(order.order_status, OrderStatus::Filled);
    assert_eq!(order.filled_qty.as_decimal(), dec("1000"));
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].trade_id.to_string(), "9001");
    let ExecutionEvent::Report(ExecutionReport::Position(pos)) = next(&mut fx).await else {
        panic!("expected the position report")
    };
    assert_eq!(pos.venue_position_id, Some(PositionId::from("701")));
    assert_eq!(pos.quantity.as_decimal(), dec("3000"));
    assert_eq!(pos.position_side, PositionSide::Long);
    assert_eq!(pos.avg_px_open, Some(dec("1.0991")));
    assert_eq!(pos.ts_last, UnixNanos::from(1_700_000_400_000 * MS));
    no_event(&mut fx).await;

    // A closed position is reported flat, not dropped.
    let mut closed = position(701, 300_000, ProtoOaTradeSide::Buy, 1.0991);
    closed.position_status = ProtoOaPositionStatus::PositionStatusClosed as i32;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        None,
        Some(closed),
        None,
    ));
    let ExecutionEvent::Report(ExecutionReport::Position(pos)) = next(&mut fx).await else {
        panic!("expected the flat position report")
    };
    assert_eq!(pos.position_side, PositionSide::Flat);
    assert_eq!(pos.quantity.as_decimal(), dec("0"));
    assert_no_trading_on_the_wire(&fx.server);
}

#[tokio::test]
async fn an_execution_event_that_maps_to_nothing_is_dropped_and_counted_never_guessed() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };
    // A swap, a position on an unknown symbol and an order without a mappable type.
    fx.server.push(execution_event(
        ProtoOaExecutionType::Swap,
        None,
        Some(position(701, 100_000, ProtoOaTradeSide::Buy, 1.1)),
        None,
    ));
    let mut unknown = position(702, 100_000, ProtoOaTradeSide::Buy, 1.1);
    unknown.trade_data.symbol_id = 999;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        None,
        Some(unknown),
        None,
    ));
    let mut sltp = limit_order(503, "O-3");
    sltp.order_type = ProtoOaOrderType::StopLossTakeProfit as i32;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(sltp),
        None,
        None,
    ));
    let deadline = tokio::time::Instant::now() + WAIT;
    while fx.client.stats().events_dropped < 3 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the events were not processed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().events_dropped, 3);
}

fn market_order() -> OrderAny {
    new_factory().market(
        eurusd(),
        OrderSide::Buy,
        Quantity::from("1000"),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )
}

fn new_factory() -> OrderFactory {
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    // Each helper creates a factory at the same virtual time with a fresh counter. UUIDs keep
    // distinct orders from sharing an id and reusing the first order's cached quantity and type.
    OrderFactory::new(trader_id(), strategy_id(), None, None, clock, true, true)
}

fn limit_nt(side: OrderSide, price: &str, tif: Option<TimeInForce>) -> OrderAny {
    new_factory().limit(
        eurusd(),
        side,
        Quantity::from("1000"),
        Price::from(price),
        tif,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )
}

fn stop_nt(price: &str) -> OrderAny {
    new_factory().stop_market(
        eurusd(),
        OrderSide::Sell,
        Quantity::from("1000"),
        Price::from(price),
        None,
        Some(TimeInForce::Gtc),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )
}

fn stop_limit_nt() -> OrderAny {
    new_factory().stop_limit(
        eurusd(),
        OrderSide::Buy,
        Quantity::from("1000"),
        Price::from("1.10500"),
        Price::from("1.10400"),
        None,
        Some(TimeInForce::Gtc),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    )
}

fn submit_cmd(order: &OrderAny) -> SubmitOrder {
    SubmitOrder::new(
        trader_id(),
        Some(client_id()),
        strategy_id(),
        eurusd(),
        order.client_order_id(),
        order.init_event().clone(),
        None,
        None,
        None,
        UUID4::new(),
        ts(),
        None,
    )
}

fn modify_cmd(coid: ClientOrderId, venue: Option<&str>) -> ModifyOrder {
    ModifyOrder::new(
        trader_id(),
        Some(client_id()),
        strategy_id(),
        eurusd(),
        coid,
        venue.map(VenueOrderId::from),
        Some(Quantity::from("2000")),
        Some(Price::from("1.09000")),
        None,
        UUID4::new(),
        ts(),
        None,
        None,
    )
}

fn cancel_cmd(coid: ClientOrderId, venue: Option<&str>) -> CancelOrder {
    CancelOrder::new(
        trader_id(),
        Some(client_id()),
        strategy_id(),
        eurusd(),
        coid,
        venue.map(VenueOrderId::from),
        UUID4::new(),
        ts(),
        None,
        None,
    )
}

/// A cTrader answer to the next request of type `req`.
fn answer(req: P, kind: ProtoOaExecutionType, order: ProtoOaOrder) -> (u32, ProtoMessage) {
    reply(
        req,
        P::ProtoOaExecutionEvent,
        &ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: kind as i32,
            order: Some(order),
            ..Default::default()
        },
    )
}

fn order_error(req: P, code: &str, description: &str) -> (u32, ProtoMessage) {
    reply(
        req,
        P::ProtoOaOrderErrorEvent,
        &ProtoOaOrderErrorEvent {
            ctid_trader_account_id: 1,
            error_code: code.into(),
            description: Some(description.into()),
            ..Default::default()
        },
    )
}

/// The order as cTrader reports it, for the client order id of a NautilusTrader order.
fn venue_order(id: i64, coid: ClientOrderId, kind: ProtoOaOrderType) -> ProtoOaOrder {
    let mut o = limit_order(id, coid.as_ref());
    o.order_type = kind as i32;
    o
}

async fn connected() -> Fx {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!("expected the account state first")
    };
    seed_position(&fx).await;
    fx
}

async fn order_event(fx: &mut Fx) -> OrderEventAny {
    match next(fx).await {
        ExecutionEvent::Order(e) => e,
        other => panic!("expected an order event, got {other:?}"),
    }
}

fn new_orders(fx: &Fx) -> Vec<ProtoOaNewOrderReq> {
    fx.server.requests(P::ProtoOaNewOrderReq)
}

// S3: each supported order type goes out as the matching new order request; the events are submitted when it is sent,
// then accepted as cTrader answers, with the venue order id, and nothing else.
#[tokio::test]
async fn market_limit_and_stop_orders_are_sent_and_reported_submitted_then_accepted() {
    let mut fx = connected().await;
    let market = market_order();
    let limit = limit_nt(OrderSide::Buy, "1.09500", None);
    let stop = stop_nt("1.08000");
    let cases = [
        (&market, ProtoOaOrderType::Market, 901),
        (&limit, ProtoOaOrderType::Limit, 902),
        (&stop, ProtoOaOrderType::Stop, 903),
    ];
    for (order, kind, venue_id) in cases {
        let mut init = order.init_event().clone();
        if order.order_type() == OrderType::Limit {
            init.time_in_force = TimeInForce::Gtd;
            init.expire_time = Some(UnixNanos::from(1_800_000_000_000 * MS));
        }
        fx.server.set_queue(vec![answer(
            P::ProtoOaNewOrderReq,
            ProtoOaExecutionType::OrderAccepted,
            venue_order(venue_id, order.client_order_id(), kind),
        )]);
        let mut cmd = submit_cmd(order);
        cmd.order_init = init;
        fx.submit(cmd).unwrap();
        let OrderEventAny::Submitted(sub) = order_event(&mut fx).await else {
            panic!("expected OrderSubmitted")
        };
        assert_eq!(
            (
                sub.client_order_id,
                sub.strategy_id,
                sub.instrument_id,
                sub.account_id,
                sub.trader_id
            ),
            (
                order.client_order_id(),
                strategy_id(),
                eurusd(),
                AccountId::from("CTRADER-1"),
                trader_id()
            )
        );
        let OrderEventAny::Accepted(acc) = order_event(&mut fx).await else {
            panic!("expected OrderAccepted")
        };
        assert_eq!(
            acc.venue_order_id,
            VenueOrderId::from(venue_id.to_string().as_str())
        );
        assert_eq!(acc.client_order_id, order.client_order_id());
        no_event(&mut fx).await;
    }
    let sent = new_orders(&fx);
    assert_eq!(sent.len(), 3);
    for (req, (order, kind, _)) in sent.iter().zip(cases) {
        assert_eq!(req.ctid_trader_account_id, 1);
        assert_eq!(req.symbol_id, 1);
        assert_eq!(req.order_type, kind as i32);
        assert_eq!(req.volume, 100_000, "1000 units are 100000 cents");
        assert_eq!(
            req.client_order_id.as_deref(),
            Some(order.client_order_id().as_str())
        );
        assert_eq!(
            req.trade_side,
            if order.order_side() == OrderSide::Buy {
                ProtoOaTradeSide::Buy
            } else {
                ProtoOaTradeSide::Sell
            } as i32
        );
    }
    assert_eq!(
        sent[0].time_in_force, None,
        "a market order sends no time in force"
    );
    assert_eq!((sent[0].limit_price, sent[0].stop_price), (None, None));
    assert_eq!(sent[1].limit_price, Some(1.095));
    assert_eq!(
        sent[1].time_in_force,
        Some(ProtoOaTimeInForce::GoodTillDate as i32)
    );
    assert_eq!(sent[1].expiration_timestamp, Some(1_800_000_000_000));
    assert_eq!(sent[2].stop_price, Some(1.08));
    assert_eq!(sent[2].limit_price, None);
    assert_eq!(
        sent[2].time_in_force,
        Some(ProtoOaTimeInForce::GoodTillCancel as i32)
    );
}

// S3: cTrader's refusal is the rejection reason, verbatim, whether it is an order error event or an error response.
#[tokio::test]
async fn a_refusal_from_ctrader_is_the_rejection_reason_verbatim() {
    let mut fx = connected().await;
    let a = limit_nt(OrderSide::Buy, "1.00000", None);
    let b = limit_nt(OrderSide::Buy, "1.00000", None);
    let mut b_init = b.init_event().clone();
    b_init.client_order_id = ClientOrderId::from("O-second");
    fx.server.set_queue(vec![
        order_error(
            P::ProtoOaNewOrderReq,
            "TRADING_BAD_PRICE",
            "price is too far from the market",
        ),
        reply(
            P::ProtoOaNewOrderReq,
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                error_code: "MARKET_CLOSED".into(),
                description: Some("the market is closed".into()),
                ..Default::default()
            },
        ),
    ]);
    fx.submit(submit_cmd(&a)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Rejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderRejected")
    };
    assert_eq!(r.client_order_id, a.client_order_id());
    assert_eq!(
        r.reason.to_string(),
        "TRADING_BAD_PRICE: price is too far from the market"
    );
    let mut cmd = submit_cmd(&b);
    cmd.order_init = b_init;
    fx.submit(cmd).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Rejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderRejected")
    };
    assert_eq!(r.client_order_id, ClientOrderId::from("O-second"));
    assert_eq!(r.reason.to_string(), "MARKET_CLOSED: the market is closed");
    no_event(&mut fx).await;
    assert_eq!(new_orders(&fx).len(), 2);
}

// S3: a market order fill is reported with cTrader's price, quantity, trade id and position, once, although the pump
// also sees the answer and the later events.
#[tokio::test]
async fn a_market_fill_is_reported_once_with_the_deal_of_ctrader() {
    let mut fx = connected().await;
    let order = market_order();
    let coid = order.client_order_id();
    fx.server.set_queue(vec![answer(
        P::ProtoOaNewOrderReq,
        ProtoOaExecutionType::OrderAccepted,
        venue_order(501, coid, ProtoOaOrderType::Market),
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Accepted(_)
    ));
    let mut filled = venue_order(501, coid, ProtoOaOrderType::Market);
    filled.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    filled.executed_volume = Some(100_000);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(filled),
        Some(position(701, 100_000, ProtoOaTradeSide::Buy, 1.10123)),
        Some(deal(8001, ProtoOaDealStatus::Filled)),
    ));
    let OrderEventAny::Filled(f) = order_event(&mut fx).await else {
        panic!("expected OrderFilled")
    };
    assert_eq!(f.client_order_id, coid);
    assert_eq!(f.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(f.trade_id.to_string(), "8001");
    assert_eq!(f.last_qty.as_decimal(), dec("1000"));
    assert_eq!(f.last_px, Price::from("1.10123"));
    assert_eq!(f.position_id, Some(PositionId::from("701")));
    assert_eq!(f.order_side, OrderSide::Buy);
    assert_eq!(f.order_type, OrderType::Market);
    assert_eq!(f.commission.map(|c| c.as_decimal()), Some(dec("3.50")));
    no_event(&mut fx).await;
}

// S3: modify sends the amend request and follows the answer: updated, or modify-rejected with the venue's reason.
#[tokio::test]
async fn modify_is_updated_or_modify_rejected_as_ctrader_answers() {
    let mut fx = connected().await;
    let coid = ClientOrderId::from("O-1");
    let mut replaced = venue_order(501, coid, ProtoOaOrderType::Limit);
    replaced.limit_price = Some(1.09);
    replaced.trade_data.volume = 200_000;
    fx.server.set_queue(vec![
        answer(
            P::ProtoOaAmendOrderReq,
            ProtoOaExecutionType::OrderReplaced,
            replaced,
        ),
        order_error(P::ProtoOaAmendOrderReq, "ORDER_NOT_FOUND", "no such order"),
    ]);
    fx.client
        .modify_order(modify_cmd(coid, Some("501")))
        .unwrap();
    let OrderEventAny::Updated(u) = order_event(&mut fx).await else {
        panic!("expected OrderUpdated")
    };
    assert_eq!(u.client_order_id, coid);
    assert_eq!(u.venue_order_id, Some(VenueOrderId::from("501")));
    assert_eq!(u.quantity, Quantity::from("2000"));
    assert_eq!(u.price, Some(Price::from("1.09000")));
    let cmd = modify_cmd(coid, Some("501"));
    let command_id = cmd.command_id;
    fx.client.modify_order(cmd).unwrap();
    let OrderEventAny::ModifyRejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderModifyRejected")
    };
    assert_eq!(r.reason.to_string(), "ORDER_NOT_FOUND: no such order");
    assert_eq!(r.causation_id, Some(command_id));
    assert_eq!(r.venue_order_id, Some(VenueOrderId::from("501")));
    // Without a venue order id nothing can be asked of cTrader.
    fx.client.modify_order(modify_cmd(coid, None)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::ModifyRejected(_)
    ));
    no_event(&mut fx).await;
    let amends: Vec<ProtoOaAmendOrderReq> = fx.server.requests(P::ProtoOaAmendOrderReq);
    assert_eq!(amends.len(), 2);
    assert_eq!(
        (
            amends[0].order_id,
            amends[0].volume,
            amends[0].limit_price,
            amends[0].stop_price
        ),
        (501, Some(200_000), Some(1.09), None)
    );
}

// S3: cancel (and its batch and cancel-all forms) sends the cancel request and follows the answer.
#[tokio::test]
async fn cancel_is_canceled_or_cancel_rejected_as_ctrader_answers() {
    let mut fx = connected().await;
    let coid = ClientOrderId::from("O-1");
    fx.server.set_queue(vec![
        answer(
            P::ProtoOaCancelOrderReq,
            ProtoOaExecutionType::OrderCancelled,
            {
                let mut o = venue_order(501, coid, ProtoOaOrderType::Limit);
                o.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
                o
            },
        ),
        order_error(P::ProtoOaCancelOrderReq, "ORDER_NOT_FOUND", "no such order"),
    ]);
    fx.client
        .cancel_order(cancel_cmd(coid, Some("501")))
        .unwrap();
    let OrderEventAny::Canceled(c) = order_event(&mut fx).await else {
        panic!("expected OrderCanceled")
    };
    assert_eq!(
        (c.client_order_id, c.venue_order_id),
        (coid, Some(VenueOrderId::from("501")))
    );
    let cmd = cancel_cmd(coid, Some("501"));
    let command_id = cmd.command_id;
    fx.client.cancel_order(cmd).unwrap();
    let OrderEventAny::CancelRejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderCancelRejected")
    };
    assert_eq!(r.reason.to_string(), "ORDER_NOT_FOUND: no such order");
    assert_eq!(r.causation_id, Some(command_id));
    // No venue order id: refused locally.
    fx.client.cancel_order(cancel_cmd(coid, None)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::CancelRejected(_)
    ));
    assert_eq!(fx.server.count(P::ProtoOaCancelOrderReq as u32), 2);

    // Batch and cancel-all go through the same request.
    fx.server.set_queue(vec![
        order_error(P::ProtoOaCancelOrderReq, "E1", "one"),
        order_error(P::ProtoOaCancelOrderReq, "E2", "two"),
    ]);
    let cancel = cancel_cmd(coid, Some("501"));
    fx.client
        .batch_cancel_orders(BatchCancelOrders::new(
            trader_id(),
            Some(client_id()),
            strategy_id(),
            eurusd(),
            vec![cancel.clone(), cancel],
            UUID4::new(),
            ts(),
            None,
            None,
        ))
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            order_event(&mut fx).await,
            OrderEventAny::CancelRejected(_)
        ));
    }
    let mut open = market_order();
    let events = OrderEventFactory::new(
        trader_id(),
        AccountId::from("CTRADER-1"),
        AccountType::Margin,
        None,
    );
    open.apply(events.generate_order_submitted(&open, ts()))
        .unwrap();
    open.apply(events.generate_order_accepted(&open, VenueOrderId::from("600"), ts(), ts()))
        .unwrap();
    fx.cache_rc
        .borrow_mut()
        .add_order(open.clone(), None, None, false)
        .unwrap();
    fx.server.set_queue(vec![answer(
        P::ProtoOaCancelOrderReq,
        ProtoOaExecutionType::OrderCancelled,
        venue_order(600, open.client_order_id(), ProtoOaOrderType::Market),
    )]);
    fx.client
        .cancel_all_orders(CancelAllOrders::new(
            trader_id(),
            Some(client_id()),
            strategy_id(),
            eurusd(),
            None,
            UUID4::new(),
            ts(),
            None,
            None,
        ))
        .unwrap();
    let OrderEventAny::Canceled(c) = order_event(&mut fx).await else {
        panic!("expected OrderCanceled")
    };
    assert_eq!(c.client_order_id, open.client_order_id());
    let cancels: Vec<ProtoOaCancelOrderReq> = fx.server.requests(P::ProtoOaCancelOrderReq);
    assert_eq!(cancels.last().map(|c| c.order_id), Some(600));
    no_event(&mut fx).await;
}

// S3: what cTrader cannot take as given is rejected locally with the reason, and nothing reaches the wire.
#[tokio::test]
async fn orders_ctrader_cannot_represent_are_rejected_locally_without_a_request() {
    let mut fx = connected().await;
    let day = limit_nt(OrderSide::Buy, "1.09500", Some(TimeInForce::Day));
    for (order, needle) in [
        (stop_limit_nt(), "slippageInPoints"),
        (day, "time in force"),
    ] {
        fx.submit(submit_cmd(&order)).unwrap();
        let OrderEventAny::Denied(r) = order_event(&mut fx).await else {
            panic!("expected OrderDenied")
        };
        assert_eq!(r.client_order_id, order.client_order_id());
        assert!(r.reason.to_string().contains(needle), "{}", r.reason);
    }
    // A position to close or reduce is refused, never dropped.
    let mut with_position = submit_cmd(&market_order());
    with_position.position_id = Some(PositionId::from("999"));
    fx.submit(with_position).unwrap();
    let OrderEventAny::Denied(r) = order_event(&mut fx).await else {
        panic!("expected OrderDenied")
    };
    assert!(r.reason.to_string().contains("not found"), "{}", r.reason);
    // A real contingency is refused too.
    let order = market_order();
    fx.cache_order(order.clone());
    let mut cmd = submit_cmd(&order);
    cmd.order_init.contingency_type = Some(nautilus_model::enums::ContingencyType::Oco);
    fx.submit(cmd).unwrap();
    let OrderEventAny::Denied(r) = order_event(&mut fx).await else {
        panic!("expected OrderDenied")
    };
    assert_eq!(r.client_order_id, order.client_order_id());
    assert!(r.reason.to_string().contains("contingent"), "{}", r.reason);
    no_event(&mut fx).await;
    assert!(new_orders(&fx).is_empty());
    assert_no_trading_on_the_wire(&fx.server);
}

// A cancel refused by cTrader as an execution event, an execution event without an order and an order
// known only by its venue id are each reported once.
#[tokio::test]
async fn cancel_rejected_events_rejections_without_an_order_and_venue_id_tracking() {
    let mut fx = connected().await;
    let coid = ClientOrderId::from("O-ext");
    let mut cr = ProtoOaExecutionEvent {
        ctid_trader_account_id: 1,
        execution_type: ProtoOaExecutionType::OrderCancelRejected as i32,
        order: Some(venue_order(501, coid, ProtoOaOrderType::Limit)),
        error_code: Some("CANNOT_CANCEL".into()),
        ..Default::default()
    };
    fx.server.set_queue(vec![reply(
        P::ProtoOaCancelOrderReq,
        P::ProtoOaExecutionEvent,
        &cr,
    )]);
    fx.client
        .cancel_order(cancel_cmd(coid, Some("501")))
        .unwrap();
    let OrderEventAny::CancelRejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderCancelRejected")
    };
    assert_eq!(r.reason.to_string(), "CANNOT_CANCEL");
    assert_eq!(r.client_order_id, coid);
    no_event(&mut fx).await;
    // An order placed elsewhere (no clientOrderId in the event) maps by its venue order id.
    let mut external = venue_order(501, coid, ProtoOaOrderType::Limit);
    external.client_order_id = None;
    external.limit_price = Some(1.09);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderReplaced,
        Some(external),
        None,
        None,
    ));
    let OrderEventAny::Updated(u) = order_event(&mut fx).await else {
        panic!("expected OrderUpdated")
    };
    assert_eq!(
        (u.client_order_id, u.price),
        (coid, Some(Price::from("1.09000")))
    );
    // ORDER_CANCEL_REJECTED without an order answers the request: reported once, by the request.
    cr.order = None;
    fx.server.set_queue(vec![reply(
        P::ProtoOaCancelOrderReq,
        P::ProtoOaExecutionEvent,
        &cr,
    )]);
    fx.client
        .cancel_order(cancel_cmd(coid, Some("501")))
        .unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::CancelRejected(_)
    ));
    no_event(&mut fx).await;
    // ORDER_REJECTED without an order answering a submit: one Rejected with the error code.
    let order = market_order();
    fx.server.set_queue(vec![reply(
        P::ProtoOaNewOrderReq,
        P::ProtoOaExecutionEvent,
        &ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: ProtoOaExecutionType::OrderRejected as i32,
            error_code: Some("MARKET_CLOSED".into()),
            ..Default::default()
        },
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Rejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderRejected")
    };
    assert_eq!(r.reason.to_string(), "MARKET_CLOSED");
    no_event(&mut fx).await;
    // A token error keeps cTrader's description.
    let order = market_order();
    fx.server.set_queue(vec![reply(
        P::ProtoOaNewOrderReq,
        P::ProtoOaErrorRes,
        &ProtoOaErrorRes {
            error_code: "CH_ACCESS_TOKEN_INVALID".into(),
            description: Some("token expired".into()),
            ..Default::default()
        },
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Rejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderRejected")
    };
    assert!(
        r.reason
            .to_string()
            .contains("CH_ACCESS_TOKEN_INVALID: token expired"),
        "{}",
        r.reason
    );
}

// S2/S3: an answer that never comes leaves the order in its last reported state and nothing is resent.
#[tokio::test]
async fn an_unknown_outcome_reports_nothing_and_is_not_resent() {
    let mut fx = fixture_with(Venue_::default(), Duration::from_millis(300)).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };
    fx.server.set_silent(vec![P::ProtoOaNewOrderReq as u32]);
    let order = market_order();
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    tokio::time::sleep(Duration::from_millis(700)).await;
    no_event(&mut fx).await;
    assert_eq!(new_orders(&fx).len(), 1, "the request was resent");
}

/// A market order of 1000 units, reduce-only or not (1000 units are 100_000 in cTrader's 0.01 of a unit).
fn reducing_market(side: OrderSide, reduce_only: bool) -> OrderAny {
    new_factory().market(
        eurusd(),
        side,
        Quantity::from("1000"),
        None,
        Some(reduce_only),
        None,
        None,
        None,
        None,
        None,
    )
}

fn close_cmd(order: &OrderAny, position: &str) -> SubmitOrder {
    let mut cmd = submit_cmd(order);
    cmd.position_id = Some(PositionId::from(position));
    cmd
}

fn close_requests(fx: &Fx) -> Vec<ProtoOaClosePositionReq> {
    fx.server.requests(P::ProtoOaClosePositionReq)
}

/// A closing order with no client order id, `closingOrder` true and the position it closes: what the adapter
/// matches by position id (the fallback). cTrader itself echoes the close request's `clientMsgId` as the client order
/// id (measured on the demo, L26): see [`closing_order_of`].
fn closing_order(id: i64, position_id: i64) -> ProtoOaOrder {
    ProtoOaOrder {
        order_id: id,
        trade_data: trade_data(100_000, ProtoOaTradeSide::Sell, 1_700_000_000_000),
        order_type: ProtoOaOrderType::Market as i32,
        order_status: ProtoOaOrderStatus::OrderStatusAccepted as i32,
        closing_order: Some(true),
        position_id: Some(position_id),
        utc_last_update_timestamp: Some(1_700_000_100_000),
        ..Default::default()
    }
}

/// The closing order as cTrader really reports it: it carries the `clientMsgId` of the `ProtoOAClosePositionReq`
/// as its client order id, which the adapter sends as the close order's client order id.
fn closing_order_of(coid: ClientOrderId, id: i64, position_id: i64) -> ProtoOaOrder {
    ProtoOaOrder {
        client_order_id: Some(coid.to_string()),
        ..closing_order(id, position_id)
    }
}

/// The `clientMsgId` of every close request on the wire, in order.
fn close_msg_ids(fx: &Fx) -> Vec<Option<String>> {
    fx.server
        .log
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, m)| m.payload_type == P::ProtoOaClosePositionReq as u32)
        .map(|(_, m)| m.client_msg_id.clone())
        .collect()
}

// S13: a reduce-only market order tied to a position is sent as `ProtoOAClosePositionReq` (never as a new order),
// and a closing order that cTrader reports without a client order id (the fallback; cTrader echoes one for the
// closes it creates) reaches NautilusTrader as accepted then filled for that client order, once; the pending close
// is forgotten when the order is terminal.
#[tokio::test]
async fn a_closing_order_without_a_client_order_id_is_matched_to_the_pending_close_by_position_id()
{
    let mut fx = connected().await;
    let order = reducing_market(OrderSide::Sell, true);
    let coid = order.client_order_id();
    fx.server.set_queue(vec![answer(
        P::ProtoOaClosePositionReq,
        ProtoOaExecutionType::OrderAccepted,
        closing_order(501, 701),
    )]);
    fx.submit(close_cmd(&order, "701")).unwrap();
    let OrderEventAny::Submitted(s) = order_event(&mut fx).await else {
        panic!("expected OrderSubmitted")
    };
    assert_eq!(s.client_order_id, coid);
    let OrderEventAny::Accepted(a) = order_event(&mut fx).await else {
        panic!("expected OrderAccepted")
    };
    assert_eq!(a.client_order_id, coid);
    assert_eq!(a.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(
        close_requests(&fx),
        vec![ProtoOaClosePositionReq {
            ctid_trader_account_id: 1,
            position_id: 701,
            volume: 100_000,
            ..Default::default()
        }]
    );
    assert!(
        new_orders(&fx).is_empty(),
        "a close was sent as a new order"
    );
    assert_eq!(fx.server.count(P::ProtoOaAmendPositionSltpReq as u32), 0);

    let mut filled = closing_order(501, 701);
    filled.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    filled.executed_volume = Some(100_000);
    let mut closing_deal = deal(8001, ProtoOaDealStatus::Filled);
    closing_deal.trade_side = ProtoOaTradeSide::Sell as i32;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(filled),
        None,
        Some(closing_deal),
    ));
    let OrderEventAny::Filled(f) = order_event(&mut fx).await else {
        panic!("expected OrderFilled")
    };
    assert_eq!(f.client_order_id, coid);
    assert_eq!(f.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(f.trade_id.to_string(), "8001");
    assert_eq!(f.order_side, OrderSide::Sell);
    assert_eq!(f.order_type, OrderType::Market);
    assert_eq!(f.last_qty.as_decimal(), dec("1000"));
    assert_eq!(f.position_id, Some(PositionId::from("701")));
    no_event(&mut fx).await;

    // The order is terminal: another closing order of that position is no longer this client order's.
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(closing_order(502, 701)),
        None,
        None,
    ));
    let ExecutionEvent::Report(_) = next(&mut fx).await else {
        panic!("a later closing order was matched to a finished close")
    };
    assert_eq!(close_requests(&fx).len(), 1);
}

/// A close command of a reduce-only market order with the given client order id.
fn close_cmd_as(client_order_id: &str, position: &str) -> SubmitOrder {
    let mut cmd = close_cmd(&reducing_market(OrderSide::Sell, true), position);
    cmd.client_order_id = ClientOrderId::from(client_order_id);
    cmd.order_init.client_order_id = ClientOrderId::from(client_order_id);
    cmd
}

/// The fill of the closing order that carries the close's client order id (what cTrader sends), with its deal.
fn closing_fill_of(
    coid: ClientOrderId,
    order_id: i64,
    position_id: i64,
    deal_id: i64,
) -> ProtoMessage {
    fill_of(closing_order_of(coid, order_id, position_id), deal_id)
}

fn fill_of(mut filled: ProtoOaOrder, deal_id: i64) -> ProtoMessage {
    let (order_id, position_id) = (filled.order_id, filled.position_id.unwrap());
    filled.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    filled.executed_volume = Some(100_000);
    let mut closing_deal = deal(deal_id, ProtoOaDealStatus::Filled);
    closing_deal.order_id = order_id;
    closing_deal.position_id = position_id;
    closing_deal.trade_side = ProtoOaTradeSide::Sell as i32;
    execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(filled),
        None,
        Some(closing_deal),
    )
}

/// A server-side stop loss or take profit order of `position_id`: a closing order with no client order id.
fn sltp_closing_order(id: i64, position_id: i64) -> ProtoOaOrder {
    ProtoOaOrder {
        order_type: ProtoOaOrderType::StopLossTakeProfit as i32,
        ..closing_order(id, position_id)
    }
}

/// Submits a close of position 701 whose request is never answered, so the pending close stays unbound.
async fn pending_close(fx: &mut Fx) -> ClientOrderId {
    fx.server
        .set_silent(vec![P::ProtoOaClosePositionReq as u32]);
    let order = reducing_market(OrderSide::Sell, true);
    let coid = order.client_order_id();
    fx.submit(close_cmd(&order, "701")).unwrap();
    let OrderEventAny::Submitted(s) = order_event(fx).await else {
        panic!("expected OrderSubmitted")
    };
    assert_eq!(s.client_order_id, coid);
    coid
}

/// Pushes the closing order `venue_id` of position 701 as accepted and expects it under `coid`.
async fn assert_close_accepted_as(fx: &mut Fx, coid: ClientOrderId, venue_id: i64) {
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(closing_order_of(coid, venue_id, 701)),
        None,
        None,
    ));
    let OrderEventAny::Accepted(a) = order_event(fx).await else {
        panic!("expected OrderAccepted")
    };
    assert_eq!(a.client_order_id, coid);
    assert_eq!(a.venue_order_id, VenueOrderId::new(venue_id.to_string()));
}

// S13: cTrader copies the `clientMsgId` of a `ProtoOAClosePositionReq` into `order.clientOrderId` of the closing
// order's events (measured on the demo, L26), so the adapter sends the close under the close order's client order id.
// The closing order's accepted and filled events then reach NautilusTrader for that client order, and none goes out
// as an external order.
#[tokio::test]
async fn a_closing_order_echoing_the_close_request_client_msg_id_is_matched_to_the_close() {
    let mut fx = connected().await;
    let order = reducing_market(OrderSide::Sell, true);
    let coid = order.client_order_id();
    fx.server.set_queue(vec![answer(
        P::ProtoOaClosePositionReq,
        ProtoOaExecutionType::OrderAccepted,
        closing_order_of(coid, 501, 701),
    )]);
    fx.submit(close_cmd(&order, "701")).unwrap();
    let OrderEventAny::Submitted(s) = order_event(&mut fx).await else {
        panic!("expected OrderSubmitted")
    };
    assert_eq!(s.client_order_id, coid);
    let OrderEventAny::Accepted(a) = order_event(&mut fx).await else {
        panic!("expected OrderAccepted for the close, not a report of an external order")
    };
    assert_eq!(a.client_order_id, coid);
    assert_eq!(a.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(close_msg_ids(&fx), vec![Some(coid.to_string())]);
    assert_eq!(close_requests(&fx).len(), 1);

    fx.server.push(closing_fill_of(coid, 501, 701, 8001));
    let OrderEventAny::Filled(f) = order_event(&mut fx).await else {
        panic!("expected OrderFilled for the close, not a report of an external order")
    };
    assert_eq!(f.client_order_id, coid);
    assert_eq!(f.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(f.trade_id.to_string(), "8001");
    assert_eq!(f.order_side, OrderSide::Sell);
    assert_eq!(f.last_qty.as_decimal(), dec("1000"));
    assert_eq!(f.position_id, Some(PositionId::from("701")));
    // Nothing else went out: no order status report or fill report of an external order.
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().events_dropped, 0);
    assert!(
        new_orders(&fx).is_empty(),
        "a close was sent as a new order"
    );
}

// S13: cTrader echoes whatever `clientMsgId` the request carried, so the closing order is matched by the id found
// on the wire, never by a name the test knows beforehand: its events, pushed with the request's own id as their
// client order id, are the close's.
#[tokio::test]
async fn the_closing_order_is_matched_by_the_client_msg_id_the_close_request_carried_on_the_wire() {
    let mut fx = connected().await;
    fx.server
        .set_silent(vec![P::ProtoOaClosePositionReq as u32]);
    let order = reducing_market(OrderSide::Sell, true);
    let coid = order.client_order_id();
    fx.submit(close_cmd(&order, "701")).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let wire_id = tokio::time::timeout(WAIT, async {
        loop {
            if let Some(Some(id)) = close_msg_ids(&fx).into_iter().next() {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the close request did not reach the wire");
    let echoed = ClientOrderId::from(wire_id.as_str());
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(closing_order_of(echoed, 501, 701)),
        None,
        None,
    ));
    let OrderEventAny::Accepted(a) = order_event(&mut fx).await else {
        panic!("expected OrderAccepted: the echoed client order id {wire_id} is not the close's")
    };
    assert_eq!(a.client_order_id, coid);
    assert_eq!(a.venue_order_id, VenueOrderId::from("501"));
    fx.server.push(closing_fill_of(
        ClientOrderId::from(wire_id.as_str()),
        501,
        701,
        8001,
    ));
    let OrderEventAny::Filled(f) = order_event(&mut fx).await else {
        panic!("expected OrderFilled")
    };
    assert_eq!(f.client_order_id, coid);
    assert_eq!(f.trade_id.to_string(), "8001");
    no_event(&mut fx).await;
}

// S13: a closing order that carries a client order id other than the close's is never the pending close (the
// close's own closing order echoes its id, or has none): it is reported as before, and the pending close is still
// unbound afterwards. An empty client order id counts as absent (the position id fallback).
#[tokio::test]
async fn a_closing_order_event_with_a_client_order_id_is_not_matched_to_the_pending_close() {
    let mut fx = connected().await;
    let coid = pending_close(&mut fx).await;

    let mut external = closing_order(502, 701);
    external.client_order_id = Some("EXT-999".into());
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(external),
        None,
        None,
    ));
    let ExecutionEvent::Report(_) = next(&mut fx).await else {
        panic!("a closing order with its own client order id was matched to the pending close")
    };
    no_event(&mut fx).await;

    // The close is still pending: its own closing order (an empty client order id is none) binds to it.
    let mut own = closing_order(501, 701);
    own.client_order_id = Some(String::new());
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(own),
        None,
        None,
    ));
    let OrderEventAny::Accepted(a) = order_event(&mut fx).await else {
        panic!("expected OrderAccepted")
    };
    assert_eq!(a.client_order_id, coid);
    assert_eq!(a.venue_order_id, VenueOrderId::from("501"));
    no_event(&mut fx).await;
    assert_eq!(close_requests(&fx).len(), 1);
}

// S13: the pending close matches at most once. After its closing order (501) is bound, another closing order of the
// same position (an external close, or a server-side stop loss) arriving before 501 is filled is not the close's:
// the close still fills under its client order id.
#[tokio::test]
async fn a_second_closing_order_of_the_position_does_not_touch_a_close_in_flight() {
    let mut fx = connected().await;
    let order = reducing_market(OrderSide::Sell, true);
    let coid = order.client_order_id();
    fx.server.set_queue(vec![answer(
        P::ProtoOaClosePositionReq,
        ProtoOaExecutionType::OrderAccepted,
        closing_order_of(coid, 501, 701),
    )]);
    fx.submit(close_cmd(&order, "701")).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Accepted(a) = order_event(&mut fx).await else {
        panic!("expected OrderAccepted")
    };
    assert_eq!(a.client_order_id, coid);
    assert_eq!(a.venue_order_id, VenueOrderId::from("501"));

    // Another market closing order of the position is accepted, then canceled: reports, never the close's events.
    for kind in [
        ProtoOaExecutionType::OrderAccepted,
        ProtoOaExecutionType::OrderCancelled,
    ] {
        fx.server.push(execution_event(
            kind,
            Some(closing_order(502, 701)),
            None,
            None,
        ));
        let ExecutionEvent::Report(_) = next(&mut fx).await else {
            panic!("a second closing order was matched to the close in flight ({kind:?})")
        };
    }
    // A server-side stop loss order of the position is canceled: it maps to no order event of the close either.
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderCancelled,
        Some(sltp_closing_order(600, 701)),
        None,
        None,
    ));
    no_event(&mut fx).await;

    fx.server.push(closing_fill_of(coid, 501, 701, 8001));
    let OrderEventAny::Filled(f) = order_event(&mut fx).await else {
        panic!("expected OrderFilled")
    };
    assert_eq!(f.client_order_id, coid);
    assert_eq!(f.venue_order_id, VenueOrderId::from("501"));
    assert_eq!(f.trade_id.to_string(), "8001");
    no_event(&mut fx).await;
    assert_eq!(close_requests(&fx).len(), 1);
}

// S13: a server-side stop loss or take profit order of the position that fills or is canceled while the close is
// pending (before its own closing order is seen) is reported as before: its fill is a standalone fill report and
// its cancel maps to nothing; neither is the close's, which is still pending afterwards.
#[tokio::test]
async fn an_sltp_closing_order_is_not_reported_under_a_pending_close() {
    let mut fx = connected().await;
    let coid = pending_close(&mut fx).await;

    let mut sltp_deal = deal(9100, ProtoOaDealStatus::Filled);
    sltp_deal.order_id = 600;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(sltp_closing_order(600, 701)),
        None,
        Some(sltp_deal),
    ));
    let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = next(&mut fx).await else {
        panic!("the fill of a stop loss order was not reported as a standalone fill")
    };
    assert_eq!(fill.trade_id.to_string(), "9100");
    assert_eq!(fill.venue_order_id, VenueOrderId::from("600"));
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().events_dropped, 1);

    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderCancelled,
        Some(sltp_closing_order(601, 701)),
        None,
        None,
    ));
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().events_dropped, 2);

    assert_close_accepted_as(&mut fx, coid, 501).await;
    no_event(&mut fx).await;
}

// S13: a server stop-out closing order is not the pending close.
#[tokio::test]
async fn a_stop_out_closing_order_is_not_matched_to_the_pending_close() {
    let mut fx = connected().await;
    let coid = pending_close(&mut fx).await;

    let mut stop_out = closing_order(503, 701);
    stop_out.is_stop_out = Some(true);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(stop_out),
        None,
        None,
    ));
    let ExecutionEvent::Report(_) = next(&mut fx).await else {
        panic!("a stop-out was matched to the pending close")
    };
    no_event(&mut fx).await;

    assert_close_accepted_as(&mut fx, coid, 501).await;
    no_event(&mut fx).await;
}

// S13: a second close of a position is denied locally, with nothing on the wire, while the first is pending (no
// closing order seen yet) and while it is in flight; once the first is terminal a close is accepted again.
#[tokio::test]
async fn a_second_concurrent_close_of_a_position_is_denied_locally() {
    let mut fx = connected().await;
    let first = pending_close(&mut fx).await;
    let second = close_cmd_as("O-close-2", "701");
    fx.submit(second).unwrap();
    let OrderEventAny::Denied(d) = order_event(&mut fx).await else {
        panic!("expected OrderDenied for a close while another is pending")
    };
    assert_eq!(d.client_order_id, ClientOrderId::from("O-close-2"));
    assert!(d.reason.to_string().contains("already in flight"));
    no_event(&mut fx).await;
    assert_eq!(close_requests(&fx).len(), 1);

    // In flight: the first close's closing order is bound.
    assert_close_accepted_as(&mut fx, first, 501).await;
    fx.submit(close_cmd_as("O-close-3", "701")).unwrap();
    let OrderEventAny::Denied(d) = order_event(&mut fx).await else {
        panic!("expected OrderDenied for a close while another is in flight")
    };
    assert_eq!(d.client_order_id, ClientOrderId::from("O-close-3"));
    assert!(d.reason.to_string().contains("already in flight"));
    no_event(&mut fx).await;
    assert_eq!(close_requests(&fx).len(), 1);
    assert_no_new_orders_and_no_amend(&fx);

    // Terminal: the position can be closed again.
    fx.server.push(closing_fill_of(first, 501, 701, 8001));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Filled(_)
    ));
    fx.server.set_silent(Vec::new());
    fx.server.set_queue(vec![answer(
        P::ProtoOaClosePositionReq,
        ProtoOaExecutionType::OrderAccepted,
        closing_order_of(ClientOrderId::from("O-close-4"), 504, 701),
    )]);
    fx.submit(close_cmd_as("O-close-4", "701")).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Accepted(a) = order_event(&mut fx).await else {
        panic!("expected OrderAccepted")
    };
    assert_eq!(a.client_order_id, ClientOrderId::from("O-close-4"));
    assert_eq!(close_requests(&fx).len(), 2);
    // Each close went out under its own client order id as the `clientMsgId`.
    assert_eq!(
        close_msg_ids(&fx),
        vec![Some(first.to_string()), Some("O-close-4".to_string())]
    );
}

fn assert_no_new_orders_and_no_amend(fx: &Fx) {
    assert!(new_orders(fx).is_empty(), "a close was sent as a new order");
    assert_eq!(fx.server.count(P::ProtoOaAmendPositionSltpReq as u32), 0);
}

// S13: a close with a time in force other than GTC, or a position id that is not canonical (leading zeros), is
// denied locally and nothing reaches the wire.
#[tokio::test]
async fn a_non_gtc_close_or_a_non_canonical_position_id_is_denied_locally() {
    let mut fx = connected().await;
    let mut ioc = close_cmd_as("O-ioc", "701");
    ioc.order_init.time_in_force = TimeInForce::Ioc;
    // The client order id travels as the close request's `clientMsgId` and comes back as the closing order's client
    // order id, so one longer than cTrader keeps (50 characters) is denied instead of never matching.
    let long_id = format!("O-{}", "x".repeat(60));
    let cases = [
        (ioc, "time in force"),
        (close_cmd_as(&long_id, "701"), "longer than the 50"),
        // `tb-` is the prefix the session names its own requests with: the session would refuse the id after the
        // order was already tracked and submitted, so it is denied before either.
        (close_cmd_as("tb-14", "701"), "starts with \"tb-\""),
        (
            close_cmd_as("O-zeros", "00701"),
            "not a cTrader position id",
        ),
    ];
    for (cmd, needle) in cases {
        let coid = cmd.client_order_id;
        fx.submit(cmd).unwrap();
        let OrderEventAny::Denied(d) = order_event(&mut fx).await else {
            panic!("expected OrderDenied for {coid}")
        };
        assert_eq!(d.client_order_id, coid);
        assert!(d.reason.to_string().contains(needle), "{}", d.reason);
    }
    no_event(&mut fx).await;
    assert!(close_requests(&fx).is_empty());
    assert_no_new_orders_and_no_amend(&fx);
    assert_no_trading_on_the_wire(&fx.server);
}

// S13: cTrader's refusal of the close is the rejection reason, verbatim, and the pending close is forgotten.
#[tokio::test]
async fn a_refused_close_is_rejected_with_the_verbatim_reason() {
    let mut fx = connected().await;
    let order = reducing_market(OrderSide::Sell, true);
    fx.server.set_queue(vec![order_error(
        P::ProtoOaClosePositionReq,
        "POSITION_NOT_FOUND",
        "position 701 was not found",
    )]);
    fx.submit(close_cmd(&order, "701")).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    let OrderEventAny::Rejected(r) = order_event(&mut fx).await else {
        panic!("expected OrderRejected")
    };
    assert_eq!(r.client_order_id, order.client_order_id());
    assert_eq!(
        r.reason.to_string(),
        "POSITION_NOT_FOUND: position 701 was not found"
    );
    no_event(&mut fx).await;
    assert_eq!(close_requests(&fx).len(), 1);
    // The close is over: a closing order of that position is not matched to the rejected order.
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(closing_order(503, 701)),
        None,
        None,
    ));
    let ExecutionEvent::Report(_) = next(&mut fx).await else {
        panic!("a closing order was matched to a rejected close")
    };
}

// S2/S13: a close whose answer is lost reports nothing and is never resent.
#[tokio::test]
async fn a_close_with_a_lost_answer_is_unknown_and_not_resent() {
    let mut fx = fixture_with(Venue_::default(), Duration::from_millis(300)).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };
    seed_position(&fx).await;
    fx.server
        .set_silent(vec![P::ProtoOaClosePositionReq as u32]);
    let order = reducing_market(OrderSide::Sell, true);
    fx.submit(close_cmd(&order, "701")).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    catch_up_wait(|| close_requests(&fx).len() == 1).await;
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    no_event(&mut fx).await;
    assert_eq!(close_requests(&fx).len(), 1, "the close was resent");
    assert!(new_orders(&fx).is_empty());
}

// S9: non-market orders tied to positions and reduce-only orders without positions are denied locally.
#[tokio::test]
async fn other_orders_with_a_position_or_reduce_only_are_still_denied_locally() {
    let mut fx = connected().await;
    let mut limit = submit_cmd(&limit_nt(OrderSide::Sell, "1.20000", None));
    limit.position_id = Some(PositionId::from("701"));
    limit.order_init.reduce_only = true;
    let mut stop = submit_cmd(&stop_nt("1.00000"));
    stop.position_id = Some(PositionId::from("701"));
    stop.order_init.reduce_only = true;
    let cases = [
        (limit, "given position"),
        (stop, "given position"),
        // Reduce-only without a position.
        (
            submit_cmd(&reducing_market(OrderSide::Sell, true)),
            "reduce-only",
        ),
        // A position id that is not a cTrader numeric position id.
        (
            close_cmd(&reducing_market(OrderSide::Sell, true), "EURUSD-001"),
            "not a cTrader position id",
        ),
        (
            close_cmd(&reducing_market(OrderSide::Sell, true), "0"),
            "not a cTrader position id",
        ),
    ];
    for (cmd, needle) in cases {
        let coid = cmd.client_order_id;
        fx.submit(cmd).unwrap();
        let OrderEventAny::Denied(d) = order_event(&mut fx).await else {
            panic!("expected OrderDenied for {coid}")
        };
        assert_eq!(d.client_order_id, coid);
        assert!(d.reason.to_string().contains(needle), "{}", d.reason);
    }
    no_event(&mut fx).await;
    assert!(new_orders(&fx).is_empty());
    assert_no_trading_on_the_wire(&fx.server);
}

// S13: a plain market order still goes out as a new order and never as a close.
#[tokio::test]
async fn a_plain_market_order_is_sent_as_a_new_order_and_never_as_a_close() {
    let mut fx = connected().await;
    let order = market_order();
    fx.server.set_queue(vec![answer(
        P::ProtoOaNewOrderReq,
        ProtoOaExecutionType::OrderAccepted,
        venue_order(501, order.client_order_id(), ProtoOaOrderType::Market),
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Accepted(_)
    ));
    assert_eq!(new_orders(&fx).len(), 1);
    assert!(close_requests(&fx).is_empty());
    assert_no_trading_on_the_wire(&fx.server);
}

// S3: an order list sends each order as its own request.
#[tokio::test]
async fn an_order_list_sends_each_order() {
    let mut fx = connected().await;
    let a = market_order();
    let b = market_order();
    let mut inits = vec![a.init_event().clone(), b.init_event().clone()];
    inits[1].client_order_id = ClientOrderId::from("O-second");
    for init in &mut inits {
        init.order_list_id = Some(nautilus_model::identifiers::OrderListId::from("OL-1"));
    }
    let list = OrderList::new(
        nautilus_model::identifiers::OrderListId::from("OL-1"),
        eurusd(),
        strategy_id(),
        vec![inits[0].client_order_id, inits[1].client_order_id],
        ts(),
    );
    fx.server.set_queue(vec![
        answer(
            P::ProtoOaNewOrderReq,
            ProtoOaExecutionType::OrderAccepted,
            venue_order(701, inits[0].client_order_id, ProtoOaOrderType::Market),
        ),
        answer(
            P::ProtoOaNewOrderReq,
            ProtoOaExecutionType::OrderAccepted,
            venue_order(702, inits[1].client_order_id, ProtoOaOrderType::Market),
        ),
    ]);
    for init in &inits {
        fx.cache_order(OrderAny::try_from(init.clone()).unwrap());
    }
    fx.client
        .submit_order_list(SubmitOrderList::new(
            trader_id(),
            Some(client_id()),
            strategy_id(),
            list,
            inits.clone(),
            None,
            None,
            None,
            UUID4::new(),
            ts(),
            None,
        ))
        .unwrap();
    let mut submitted = Vec::new();
    let mut accepted = Vec::new();
    for _ in 0..4 {
        match order_event(&mut fx).await {
            OrderEventAny::Submitted(e) => submitted.push(e.client_order_id),
            OrderEventAny::Accepted(e) => accepted.push(e.client_order_id),
            other => panic!("unexpected {other:?}"),
        }
    }
    assert_eq!(
        submitted,
        vec![inits[0].client_order_id, inits[1].client_order_id]
    );
    accepted.sort_by_key(ToString::to_string);
    assert_eq!(accepted.len(), 2);
    no_event(&mut fx).await;
    assert_eq!(new_orders(&fx).len(), 2);
}

#[tokio::test]
async fn an_order_before_the_client_connected_is_rejected_and_sends_nothing() {
    let mut fx = fixture(Venue_::default()).await;
    let order = market_order();
    fx.submit(submit_cmd(&order)).unwrap();
    let OrderEventAny::Denied(r) = order_event(&mut fx).await else {
        panic!("expected OrderDenied")
    };
    assert!(
        r.reason.to_string().contains("not connected"),
        "{}",
        r.reason
    );
    assert_no_trading_on_the_wire(&fx.server);
}

#[tokio::test]
async fn the_factory_builds_a_client_from_its_config_only() {
    let fx = fixture(Venue_::default()).await;
    let config = fx.config.clone();
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let factory = CtraderExecutionClientFactory;
    assert_eq!(
        (factory.name(), factory.config_type()),
        ("CTRADER", "CtraderExecutionClientConfig")
    );
    let client = factory
        .create(
            trader_id(),
            "CTRADER",
            &config,
            fx.cache.clone(),
            clock.clone(),
        )
        .unwrap();
    assert_eq!(client.account_id(), AccountId::from("CTRADER-1"));
    assert_eq!(
        client.oms_type(),
        OmsType::Hedging,
        "the OMS comes from the configuration, resolved before the node is built"
    );
    // Another configuration type is refused.
    #[derive(Debug)]
    struct Other;
    impl nautilus_common::factories::ClientConfig for Other {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }
    assert!(
        factory
            .create(trader_id(), "CTRADER", &Other, fx.cache.clone(), clock)
            .is_err()
    );
}

// T3 item 1: NautilusTrader copies `oms_type()` at registration, before `connect()`.
#[tokio::test]
async fn the_oms_is_known_from_construction_and_a_changed_account_type_fails_the_connect() {
    let mut fx = fixture(Venue_::default()).await;
    assert!(!fx.client.is_connected());
    assert_eq!(
        fx.client.oms_type(),
        OmsType::Hedging,
        "a client built for a hedged account reports Hedging before connect()"
    );

    let netted = fixture(Venue_ {
        account_type: Some(ProtoOaAccountType::Netted),
        ..Venue_::default()
    })
    .await;
    assert_eq!(netted.client.oms_type(), OmsType::Netting);

    // The account type changed between building the node and connecting: refuse, never mix OMS models.
    fx.server.set_replace(venue_script(&Venue_ {
        account_type: Some(ProtoOaAccountType::Netted),
        ..Venue_::default()
    }));
    let err = fx.client.connect().await.unwrap_err().to_string();
    assert!(
        err.contains("account type") && err.contains("Hedging") && err.contains("Netting"),
        "{err}"
    );
    assert!(!fx.client.is_connected());
    assert_eq!(
        fx.client.oms_type(),
        OmsType::Hedging,
        "the OMS never changes after construction"
    );
    no_event(&mut fx).await;
}

#[tokio::test]
async fn resolve_oms_type_maps_the_trader_and_refuses_spread_betting() {
    for (account_type, expected) in [
        (Some(ProtoOaAccountType::Hedged), OmsType::Hedging),
        (Some(ProtoOaAccountType::Netted), OmsType::Netting),
        (None, OmsType::Hedging),
    ] {
        let server = spawn(Script::default()).await;
        server.set_replace(venue_script(&Venue_ {
            account_type,
            ..Venue_::default()
        }));
        let dir = scratch();
        let session = Session::connect(SessionConfig::new(server.url.clone(), 1), creds(&dir))
            .await
            .unwrap();
        assert_eq!(
            resolve_oms_type(&session).await.unwrap(),
            expected,
            "{account_type:?}"
        );
    }
    let server = spawn(Script::default()).await;
    server.set_replace(venue_script(&Venue_ {
        account_type: Some(ProtoOaAccountType::SpreadBetting),
        ..Venue_::default()
    }));
    let dir = scratch();
    let session = Session::connect(SessionConfig::new(server.url.clone(), 1), creds(&dir))
        .await
        .unwrap();
    let err = resolve_oms_type(&session).await.unwrap_err().to_string();
    assert!(err.contains("not supported"), "{err}");
}

// T3 item 2: a fill is reported whether or not the order part maps.
#[tokio::test]
async fn a_fill_is_reported_even_when_the_order_part_is_unmappable_or_absent() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };

    // A server-side stop loss closes a position: the order is a STOP_LOSS_TAKE_PROFIT order.
    let mut sltp = limit_order(503, "");
    sltp.order_type = ProtoOaOrderType::StopLossTakeProfit as i32;
    let mut closing = deal(9100, ProtoOaDealStatus::Filled);
    closing.order_id = 503;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(sltp),
        None,
        Some(closing),
    ));
    let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = next(&mut fx).await else {
        panic!("expected the standalone fill")
    };
    assert_eq!(
        (
            fill.trade_id.to_string(),
            fill.venue_order_id,
            fill.last_qty.as_decimal()
        ),
        ("9100".into(), VenueOrderId::from("503"), dec("1000"))
    );
    no_event(&mut fx).await;
    assert_eq!(
        fx.client.stats().events_dropped,
        1,
        "the unmappable order part is still counted"
    );

    // A deal with no order at all.
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderPartialFill,
        None,
        None,
        Some(deal(9101, ProtoOaDealStatus::PartiallyFilled)),
    ));
    let ExecutionEvent::Report(ExecutionReport::Fill(fill)) = next(&mut fx).await else {
        panic!("expected the standalone fill")
    };
    assert_eq!(fill.trade_id.to_string(), "9101");
    no_event(&mut fx).await;
    assert_eq!(
        fx.client.stats().events_dropped,
        1,
        "an absent order part is not a drop"
    );
}

// T3 item 3: stop reports carry what NautilusTrader needs, or are dropped and counted.
fn stop_order(id: i64, kind: ProtoOaOrderType) -> ProtoOaOrder {
    ProtoOaOrder {
        order_type: kind as i32,
        limit_price: None,
        stop_price: Some(1.2),
        ..limit_order(id, "S")
    }
}

#[tokio::test]
async fn stop_orders_carry_trigger_price_and_type_and_the_unmappable_ones_are_counted() {
    use nautilus_model::enums::TriggerType;
    let with_method = |id: i64, method: Option<ProtoOaOrderTriggerMethod>| {
        let mut o = stop_order(id, ProtoOaOrderType::Stop);
        o.stop_trigger_method = method.map(|m| m as i32);
        o
    };
    let no_stop_price = ProtoOaOrder {
        stop_price: None,
        ..stop_order(605, ProtoOaOrderType::Stop)
    };
    let stop_limit_stop_only = stop_order(606, ProtoOaOrderType::StopLimit);
    let stop_limit_both = ProtoOaOrder {
        limit_price: Some(1.19),
        ..stop_order(607, ProtoOaOrderType::StopLimit)
    };
    let fx_orders = vec![
        with_method(601, Some(ProtoOaOrderTriggerMethod::Trade)),
        with_method(602, Some(ProtoOaOrderTriggerMethod::DoubleTrade)),
        with_method(603, None),
        with_method(604, Some(ProtoOaOrderTriggerMethod::Opposite)),
        no_stop_price,
        stop_limit_stop_only,
        stop_limit_both,
    ];
    let mut fx = fixture(Venue_ {
        orders: fx_orders,
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let mut reports = fx
        .client
        .generate_order_status_reports(&orders_cmd())
        .await
        .unwrap();
    reports.sort_by_key(|r| r.venue_order_id.to_string());
    let ids: Vec<String> = reports
        .iter()
        .map(|r| r.venue_order_id.to_string())
        .collect();
    assert_eq!(
        ids,
        ["601", "602", "603", "607"],
        "unmappable stop reports are left out"
    );
    for r in &reports {
        assert_eq!(
            r.trigger_price,
            Some(Price::from("1.20000")),
            "{}",
            r.venue_order_id
        );
    }
    assert_eq!(reports[0].order_type, OrderType::StopMarket);
    assert_eq!(reports[0].trigger_type, Some(TriggerType::BidAsk));
    assert_eq!(reports[1].trigger_type, Some(TriggerType::DoubleBidAsk));
    assert_eq!(
        reports[2].trigger_type,
        Some(TriggerType::BidAsk),
        "absent means the protocol default, TRADE"
    );
    assert_eq!(reports[3].order_type, OrderType::StopLimit);
    assert_eq!(reports[3].price, Some(Price::from("1.19000")));
    // OPPOSITE has no NautilusTrader trigger type; a stop without stopPrice and a stop-limit without
    // limitPrice (cTrader sends slippageInPoints instead, which the protocol does not turn into a price) are counted.
    assert_eq!(fx.client.stats().reports_dropped, 3);
}

// T3 item 6: deal history is requested in windows of at most a week and followed through hasMore.
fn deal_page(deals: Vec<ProtoOaDeal>, has_more: bool) -> (u32, ProtoMessage) {
    (
        P::ProtoOaDealListReq as u32,
        wrap(
            P::ProtoOaDealListRes as u32,
            &ProtoOaDealListRes {
                ctid_trader_account_id: 1,
                deal: deals,
                has_more,
                ..Default::default()
            },
            Some(String::new()),
        ),
    )
}

fn at_ms(ms: i64) -> UnixNanos {
    UnixNanos::from(u64::try_from(ms).unwrap() * MS)
}

#[tokio::test]
async fn deal_history_is_requested_in_windows_of_at_most_a_week() {
    const WEEK: i64 = 7 * 24 * 60 * 60 * 1000;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let end = 1_700_000_000_000 + 3 * WEEK;
    let cmd = GenerateFillReportsBuilder::default()
        .ts_init(ts())
        .start(Some(at_ms(1_700_000_000_000)))
        .end(Some(at_ms(end)))
        .build()
        .unwrap();
    fx.client.generate_fill_reports(cmd).await.unwrap();
    let reqs = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(reqs.len(), 3);
    let mut cursor = 1_700_000_000_000;
    for r in &reqs {
        let (from, to) = (r.from_timestamp.unwrap(), r.to_timestamp.unwrap());
        assert_eq!(from, cursor, "windows are contiguous");
        assert!(to - from <= WEEK && to > from);
        cursor = to;
    }
    assert_eq!(cursor, end, "the last window ends at the end of the range");
}

#[tokio::test]
async fn deal_history_follows_has_more_from_the_last_deal_without_duplicates() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let (a, mut b) = (
        deal(9001, ProtoOaDealStatus::Filled),
        deal(9002, ProtoOaDealStatus::Filled),
    );
    b.execution_timestamp = 1_700_000_400_000;
    // The second page starts at the last deal's timestamp, so it repeats that deal.
    fx.server.set_queue(vec![
        deal_page(vec![a.clone(), b.clone()], true),
        deal_page(
            vec![b.clone(), deal(9003, ProtoOaDealStatus::Filled)],
            false,
        ),
    ]);
    let fills = fx.client.generate_fill_reports(fills_cmd()).await.unwrap();
    let mut ids: Vec<String> = fills.iter().map(|f| f.trade_id.to_string()).collect();
    ids.sort();
    assert_eq!(ids, ["9001", "9002", "9003"], "each deal once");
    let reqs = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[1].from_timestamp, Some(1_700_000_400_000));
    assert_eq!(reqs[1].to_timestamp, reqs[0].to_timestamp);
}

#[tokio::test]
async fn deal_history_never_sends_a_negative_or_inverted_range() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    // No start and an end less than a week after the epoch: the lookback would go below zero.
    let early = GenerateFillReportsBuilder::default()
        .ts_init(ts())
        .end(Some(at_ms(1_000)))
        .build()
        .unwrap();
    fx.client.generate_fill_reports(early).await.unwrap();
    let reqs = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        (reqs[0].from_timestamp, reqs[0].to_timestamp),
        (Some(0), Some(1_000))
    );
    // An inverted range has no fills and sends nothing.
    let inverted = GenerateFillReportsBuilder::default()
        .ts_init(ts())
        .start(Some(at_ms(5_000)))
        .end(Some(at_ms(1_000)))
        .build()
        .unwrap();
    assert!(
        fx.client
            .generate_fill_reports(inverted)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(fx.server.count(P::ProtoOaDealListReq as u32), 1);
}

// T3 item 7: a position created for a pending order is a placeholder, not an error.
#[tokio::test]
async fn a_position_created_for_a_pending_order_is_not_an_error() {
    let mut placeholder = position(703, 100_000, ProtoOaTradeSide::Buy, 1.1);
    placeholder.position_status = ProtoOaPositionStatus::PositionStatusCreated as i32;
    let mut fx = fixture(Venue_ {
        positions: vec![
            placeholder.clone(),
            position(701, 100_000, ProtoOaTradeSide::Buy, 1.1),
        ],
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };
    let reports = fx
        .client
        .generate_position_status_reports(&positions_cmd())
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_position_id, Some(PositionId::from("701")));
    assert_eq!(fx.client.stats().reports_dropped, 0);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(limit_order(501, "O-1")),
        Some(placeholder),
        None,
    ));
    let ExecutionEvent::Report(ExecutionReport::Order(_)) = next(&mut fx).await else {
        panic!("the order is still reported")
    };
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().events_dropped, 0);
}

// T3 item 7: cancel_all_orders only answers for the orders of this client's account.
#[tokio::test]
async fn cancel_all_orders_ignores_the_orders_of_other_accounts() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };
    let now = ts();
    // One factory, so the two orders get different client order ids.
    let mut factory = OrderFactory::new(
        trader_id(),
        strategy_id(),
        None,
        None,
        Rc::new(RefCell::new(VirtualClock::new())),
        false,
        true,
    );
    let mut open_for = |account: &str, venue_id: &str| {
        let mut order = factory.market(
            eurusd(),
            OrderSide::Buy,
            Quantity::from("1000"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        let events = OrderEventFactory::new(
            trader_id(),
            AccountId::from(account),
            AccountType::Margin,
            None,
        );
        order
            .apply(events.generate_order_submitted(&order, now))
            .unwrap();
        order
            .apply(events.generate_order_accepted(&order, VenueOrderId::from(venue_id), now, now))
            .unwrap();
        fx.cache_rc
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        order.client_order_id()
    };
    let mine = open_for("CTRADER-1", "600");
    let _other = open_for("OTHER-9", "601");
    fx.server.set_queue(vec![answer(
        P::ProtoOaCancelOrderReq,
        ProtoOaExecutionType::OrderCancelled,
        venue_order(600, mine, ProtoOaOrderType::Market),
    )]);
    fx.client
        .cancel_all_orders(CancelAllOrders::new(
            trader_id(),
            Some(client_id()),
            strategy_id(),
            eurusd(),
            None,
            UUID4::new(),
            now,
            None,
            None,
        ))
        .unwrap();
    match next(&mut fx).await {
        ExecutionEvent::Order(OrderEventAny::Canceled(c)) => assert_eq!(c.client_order_id, mine),
        other => panic!("expected OrderCanceled, got {other:?}"),
    }
    no_event(&mut fx).await;
    // Only the order of this account was asked of cTrader.
    let cancels: Vec<ProtoOaCancelOrderReq> = fx.server.requests(P::ProtoOaCancelOrderReq);
    assert_eq!(
        cancels.iter().map(|c| c.order_id).collect::<Vec<_>>(),
        vec![600]
    );
}

// S9/S2: tied orders use the cached position, and every refusal emits only a denial.
async fn assert_tied_denied(fx: &mut Fx, cmd: SubmitOrder, reason: &str) {
    let coid = cmd.client_order_id;
    fx.submit(cmd).unwrap();
    let OrderEventAny::Denied(event) = order_event(fx).await else {
        panic!("expected denial");
    };
    assert_eq!(event.client_order_id, coid);
    assert!(
        event.reason.to_string().contains(reason),
        "{}",
        event.reason
    );
    no_event(fx).await;
    assert_no_trading_on_the_wire(&fx.server);
}

async fn assert_tied_sent(
    position_side: OrderSide,
    side: OrderSide,
    reduce_only: bool,
    quantity: &str,
    close: bool,
) {
    let mut fx = connected().await;
    let position = cached_position(&fx, "702", position_side).await;
    fx.cache_rc
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Hedging)
        .unwrap();
    fx.server.set_silent(vec![
        P::ProtoOaClosePositionReq as u32,
        P::ProtoOaNewOrderReq as u32,
    ]);
    let mut init = reducing_market(side, reduce_only).init_event().clone();
    init.quantity = Quantity::from(quantity);
    let order = OrderAny::try_from(init).unwrap();
    fx.submit(close_cmd(&order, "702")).unwrap();
    let OrderEventAny::Submitted(event) = order_event(&mut fx).await else {
        panic!("expected submitted")
    };
    assert_eq!(event.client_order_id, order.client_order_id());
    no_event(&mut fx).await;
    if close {
        assert_eq!(
            close_requests(&fx),
            vec![ProtoOaClosePositionReq {
                ctid_trader_account_id: 1,
                position_id: 702,
                volume: (order.quantity().as_decimal() * Decimal::from(100))
                    .to_string()
                    .parse()
                    .unwrap(),
                ..Default::default()
            }]
        );
        assert_eq!(
            close_msg_ids(&fx),
            vec![Some(order.client_order_id().to_string())]
        );
        assert!(new_orders(&fx).is_empty());
    } else {
        let requests = new_orders(&fx);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].position_id, Some(702));
        assert_eq!(requests[0].order_type, ProtoOaOrderType::Market as i32);
        assert_eq!(
            requests[0].trade_side,
            match side {
                OrderSide::Buy => ProtoOaTradeSide::Buy as i32,
                OrderSide::Sell => ProtoOaTradeSide::Sell as i32,
            }
        );
        assert_eq!(requests[0].volume, 25_000);
        assert_eq!(
            requests[0].client_order_id,
            Some(order.client_order_id().to_string())
        );
        assert!(close_requests(&fx).is_empty());
    }
}

#[tokio::test]
async fn tied_opposite_non_reduce_only_partially_closes() {
    assert_tied_sent(OrderSide::Buy, OrderSide::Sell, false, "250", true).await;
}

#[tokio::test]
async fn tied_opposite_reduce_only_partially_closes() {
    assert_tied_sent(OrderSide::Buy, OrderSide::Sell, true, "250", true).await;
}

#[tokio::test]
async fn tied_same_side_adds_to_position() {
    assert_tied_sent(OrderSide::Buy, OrderSide::Buy, false, "250", false).await;
}

#[tokio::test]
async fn tied_same_side_reduce_only_is_denied() {
    let mut fx = connected().await;
    assert_tied_denied(
        &mut fx,
        close_cmd(&reducing_market(OrderSide::Buy, true), "701"),
        "same side",
    )
    .await;
}

#[tokio::test]
async fn tied_short_opposite_non_reduce_only_partially_closes() {
    assert_tied_sent(OrderSide::Sell, OrderSide::Buy, false, "250", true).await;
}

#[tokio::test]
async fn tied_short_opposite_reduce_only_partially_closes() {
    assert_tied_sent(OrderSide::Sell, OrderSide::Buy, true, "250", true).await;
}

#[tokio::test]
async fn tied_short_same_side_adds_to_position() {
    assert_tied_sent(OrderSide::Sell, OrderSide::Sell, false, "250", false).await;
}

#[tokio::test]
async fn tied_short_same_side_reduce_only_is_denied() {
    let mut fx = connected().await;
    let position = cached_position(&fx, "702", OrderSide::Sell).await;
    fx.cache_rc
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Hedging)
        .unwrap();
    assert_tied_denied(
        &mut fx,
        close_cmd(&reducing_market(OrderSide::Sell, true), "702"),
        "same side",
    )
    .await;
}

async fn excess_close_is_denied(position_side: OrderSide, side: OrderSide, reduce_only: bool) {
    let mut fx = connected().await;
    let position = cached_position(&fx, "702", position_side).await;
    fx.cache_rc
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Hedging)
        .unwrap();
    let mut cmd = close_cmd(&reducing_market(side, reduce_only), "702");
    cmd.order_init.quantity = Quantity::from("1001");
    assert_tied_denied(&mut fx, cmd, "open quantity").await;
}

#[tokio::test]
async fn tied_excess_close_is_denied() {
    excess_close_is_denied(OrderSide::Buy, OrderSide::Sell, false).await;
}

#[tokio::test]
async fn tied_excess_reduce_only_close_is_denied() {
    excess_close_is_denied(OrderSide::Buy, OrderSide::Sell, true).await;
}

#[tokio::test]
async fn tied_short_excess_close_is_denied() {
    excess_close_is_denied(OrderSide::Sell, OrderSide::Buy, false).await;
}

#[tokio::test]
async fn tied_short_excess_reduce_only_close_is_denied() {
    excess_close_is_denied(OrderSide::Sell, OrderSide::Buy, true).await;
}

#[tokio::test]
async fn tied_missing_position_is_denied() {
    let mut fx = connected().await;
    assert_tied_denied(
        &mut fx,
        close_cmd(&reducing_market(OrderSide::Sell, false), "999"),
        "not found",
    )
    .await;
}

async fn invalid_cached_position(kind: &str, reason: &str) {
    let mut fx = connected().await;
    let mut position = cached_position(&fx, "702", OrderSide::Buy).await;
    match kind {
        "closed" => {
            let order = reducing_market(OrderSide::Sell, true);
            let events = OrderEventFactory::new(
                trader_id(),
                fx.config.account_id,
                AccountType::Margin,
                None,
            );
            let OrderEventAny::Filled(fill) = events.generate_order_filled(
                &order,
                VenueOrderId::from("closing"),
                Some(position.id),
                TradeId::from("closing"),
                position.quantity,
                Price::from("1.10000"),
                Currency::USD(),
                None,
                LiquiditySide::Taker,
                ts(),
                ts(),
            ) else {
                panic!()
            };
            position.apply(&fill);
            assert!(position.is_closed());
        }
        "account" => position.account_id = AccountId::from("OTHER-1"),
        "instrument" => position.instrument_id = InstrumentId::from("OTHER.CTRADER-DEMO"),
        _ => panic!(),
    }
    fx.cache_rc
        .borrow_mut()
        .add_position_without_order(&position, OmsType::Hedging)
        .unwrap();
    assert_tied_denied(
        &mut fx,
        close_cmd(&reducing_market(OrderSide::Sell, false), "702"),
        reason,
    )
    .await;
}

#[tokio::test]
async fn tied_closed_position_is_denied() {
    invalid_cached_position("closed", "closed").await;
}
#[tokio::test]
async fn tied_other_account_is_denied() {
    invalid_cached_position("account", "account").await;
}
#[tokio::test]
async fn tied_other_instrument_is_denied() {
    invalid_cached_position("instrument", "instrument").await;
}

#[tokio::test]
async fn tied_netting_oms_is_denied() {
    let mut fx = fixture(Venue_ {
        account_type: Some(ProtoOaAccountType::Netted),
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    assert!(matches!(next(&mut fx).await, ExecutionEvent::Account(_)));
    seed_position(&fx).await;
    assert_tied_denied(
        &mut fx,
        close_cmd(&reducing_market(OrderSide::Sell, false), "701"),
        "hedging",
    )
    .await;
}

#[tokio::test]
async fn tied_busy_cache_is_denied() {
    let mut fx = connected().await;
    let cmd = close_cmd(&reducing_market(OrderSide::Sell, false), "701");
    fx.cache_order(OrderAny::try_from(cmd.order_init.clone()).unwrap());
    let cache_rc = fx.cache_rc.clone();
    let borrow = cache_rc.borrow_mut();
    fx.client.submit_order(cmd.clone()).unwrap();
    drop(borrow);
    let OrderEventAny::Denied(event) = order_event(&mut fx).await else {
        panic!("expected denial")
    };
    assert_eq!(event.client_order_id, cmd.client_order_id);
    assert!(event.reason.to_string().contains("cache"));
    no_event(&mut fx).await;
    assert_no_trading_on_the_wire(&fx.server);
}

async fn cached_reduced_quantity(tied: Option<OrderSide>) {
    let mut fx = connected().await;
    let side = tied.unwrap_or(OrderSide::Buy);
    let mut order = reducing_market(side, false);
    let cmd = if tied.is_some() {
        close_cmd(&order, "701")
    } else {
        submit_cmd(&order)
    };
    let events =
        OrderEventFactory::new(trader_id(), fx.config.account_id, AccountType::Margin, None);
    order
        .apply(events.generate_order_updated(
            &order,
            VenueOrderId::from("501"),
            Quantity::from("250"),
            None,
            None,
            None,
            ts(),
            ts(),
        ))
        .unwrap();
    assert_eq!(order.init_event().quantity, Quantity::from("1000"));
    fx.cache_order(order);
    fx.server.set_silent(vec![
        P::ProtoOaClosePositionReq as u32,
        P::ProtoOaNewOrderReq as u32,
    ]);
    fx.client.submit_order(cmd.clone()).unwrap();
    let OrderEventAny::Submitted(event) = order_event(&mut fx).await else {
        panic!("expected submitted")
    };
    assert_eq!(event.client_order_id, cmd.client_order_id);
    no_event(&mut fx).await;
    if tied == Some(OrderSide::Sell) {
        assert_eq!(close_requests(&fx).len(), 1);
        assert_eq!(close_requests(&fx)[0].volume, 25_000);
        assert!(new_orders(&fx).is_empty());
    } else {
        assert_eq!(new_orders(&fx).len(), 1);
        assert_eq!(new_orders(&fx)[0].volume, 25_000);
        assert_eq!(new_orders(&fx)[0].position_id, tied.map(|_| 701));
        assert!(close_requests(&fx).is_empty());
    }
}

#[tokio::test]
async fn cached_quantity_is_used_without_position() {
    cached_reduced_quantity(None).await;
}
#[tokio::test]
async fn cached_quantity_is_used_for_close() {
    cached_reduced_quantity(Some(OrderSide::Sell)).await;
}
#[tokio::test]
async fn cached_quantity_is_used_for_add() {
    cached_reduced_quantity(Some(OrderSide::Buy)).await;
}

async fn cached_market_type(tied: Option<OrderSide>) {
    let mut fx = connected().await;
    let mut init = limit_nt(tied.unwrap_or(OrderSide::Buy), "1.10000", None)
        .init_event()
        .clone();
    let cmd = if tied.is_some() {
        close_cmd(&OrderAny::try_from(init.clone()).unwrap(), "701")
    } else {
        submit_cmd(&OrderAny::try_from(init.clone()).unwrap())
    };
    init.order_type = OrderType::Market;
    fx.cache_order(OrderAny::try_from(init).unwrap());
    fx.server.set_silent(vec![
        P::ProtoOaNewOrderReq as u32,
        P::ProtoOaClosePositionReq as u32,
    ]);
    fx.client.submit_order(cmd.clone()).unwrap();
    let OrderEventAny::Submitted(event) = order_event(&mut fx).await else {
        panic!("expected submitted")
    };
    assert_eq!(event.client_order_id, cmd.client_order_id);
    no_event(&mut fx).await;
    if tied == Some(OrderSide::Sell) {
        assert_eq!(
            close_requests(&fx),
            vec![ProtoOaClosePositionReq {
                ctid_trader_account_id: 1,
                position_id: 701,
                volume: 100_000,
                ..Default::default()
            }]
        );
        assert_eq!(
            close_msg_ids(&fx),
            vec![Some(cmd.client_order_id.to_string())]
        );
        assert!(new_orders(&fx).is_empty());
        return;
    }
    let requests = new_orders(&fx);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].order_type, ProtoOaOrderType::Market as i32);
    assert_eq!(requests[0].limit_price, None);
    assert_eq!(requests[0].position_id, tied.map(|_| 701));
    assert!(close_requests(&fx).is_empty());
}
#[tokio::test]
async fn cached_market_type_overrides_limit_init() {
    cached_market_type(None).await;
}
#[tokio::test]
async fn cached_market_type_overrides_tied_limit_init() {
    cached_market_type(Some(OrderSide::Buy)).await;
}

#[tokio::test]
async fn cached_market_type_overrides_opposite_tied_limit_init() {
    cached_market_type(Some(OrderSide::Sell)).await;
}

#[tokio::test]
async fn uncached_order_is_denied() {
    let mut fx = connected().await;
    let cmd = submit_cmd(&market_order());
    fx.client.submit_order(cmd.clone()).unwrap();
    let OrderEventAny::Denied(event) = order_event(&mut fx).await else {
        panic!("expected denial")
    };
    assert_eq!(event.client_order_id, cmd.client_order_id);
    assert!(event.reason.to_string().contains("cache"));
    no_event(&mut fx).await;
    assert_no_trading_on_the_wire(&fx.server);
}

#[test]
fn market_order_helpers_generate_distinct_client_order_ids() {
    let first = market_order();
    let second = market_order();
    assert_ne!(first.client_order_id(), second.client_order_id());
}

// T10a, S7/S9 (docs/account-authority.md): every new order carries TickBrew's label, adds included; a close request
// has no label to carry and stays as it was.
#[tokio::test]
async fn every_new_order_carries_the_label_and_a_close_request_is_unchanged() {
    assert_eq!(ORDER_LABEL, "tickbrew");
    let mut fx = connected().await;
    let market = market_order();
    let limit = limit_nt(OrderSide::Buy, "1.09500", None);
    let add = market_order();
    let close = reducing_market(OrderSide::Sell, true);
    fx.server.set_queue(vec![
        order_error(P::ProtoOaNewOrderReq, "E1", "market"),
        order_error(P::ProtoOaNewOrderReq, "E2", "limit"),
        order_error(P::ProtoOaNewOrderReq, "E3", "add"),
        order_error(P::ProtoOaClosePositionReq, "E4", "close"),
    ]);
    let mut add_cmd = submit_cmd(&add);
    add_cmd.position_id = Some(PositionId::from("701"));
    for cmd in [
        submit_cmd(&market),
        submit_cmd(&limit),
        add_cmd,
        close_cmd(&close, "701"),
    ] {
        fx.submit(cmd).unwrap();
        assert!(matches!(
            order_event(&mut fx).await,
            OrderEventAny::Submitted(_)
        ));
        assert!(matches!(
            order_event(&mut fx).await,
            OrderEventAny::Rejected(_)
        ));
    }
    let sent = new_orders(&fx);
    assert_eq!(
        sent.iter()
            .map(|r| (r.position_id, r.label.as_deref()))
            .collect::<Vec<_>>(),
        vec![
            (None, Some("tickbrew")),
            (None, Some("tickbrew")),
            (Some(701), Some("tickbrew")),
        ]
    );
    assert_eq!(
        close_requests(&fx),
        vec![ProtoOaClosePositionReq {
            ctid_trader_account_id: 1,
            position_id: 701,
            volume: 100_000,
            ..Default::default()
        }]
    );
}

fn labelled_order(id: i64, label: Option<&str>) -> ProtoOaOrder {
    let mut o = limit_order(id, &format!("O-{id}"));
    o.trade_data.label = label.map(Into::into);
    o
}

fn labelled_position(id: i64, label: Option<&str>) -> ProtoOaPosition {
    let mut p = position(id, 100_000, ProtoOaTradeSide::Buy, 1.10123);
    p.trade_data.label = label.map(Into::into);
    p
}

fn position_owner(fx: &Fx, id: &str) -> Option<bool> {
    fx.config.owners.position(&PositionId::from(id))
}

fn order_owner(fx: &Fx, id: &str) -> Option<bool> {
    fx.config.owners.order(&VenueOrderId::from(id))
}

#[tokio::test]
async fn a_reconcile_records_who_opened_each_position_and_order() {
    let mut fx = fixture(Venue_ {
        orders: vec![
            labelled_order(501, Some("tickbrew")),
            labelled_order(502, Some("other")),
            labelled_order(503, None),
            labelled_order(504, Some("TickBrew")),
        ],
        positions: vec![
            {
                let mut p = labelled_position(701, Some("tickbrew"));
                p.price = Some(1.101234567);
                p
            },
            labelled_position(702, Some("other")),
            labelled_position(703, None),
            labelled_position(704, Some("tickbrew ")),
        ],
        ..Venue_::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    assert_eq!(position_owner(&fx, "701"), None);
    assert_eq!(order_owner(&fx, "501"), None);

    fx.client.generate_mass_status(None).await.unwrap();

    for (id, owner) in [
        ("701", true),
        ("702", false),
        ("703", false),
        ("704", false),
    ] {
        assert_eq!(position_owner(&fx, id), Some(owner), "position {id}");
    }
    for (id, owner) in [
        ("501", true),
        ("502", false),
        ("503", false),
        ("504", false),
    ] {
        assert_eq!(order_owner(&fx, id), Some(owner), "order {id}");
    }
    assert_eq!(
        fx.config
            .owners
            .venue_avg_px_open(&PositionId::from("701"))
            .as_deref(),
        Some("1.101234567")
    );
    assert_eq!(position_owner(&fx, "999"), None);
    assert_eq!(order_owner(&fx, "999"), None);
}

#[tokio::test]
async fn the_order_and_position_report_requests_record_owners_too() {
    let venue = Venue_ {
        orders: vec![labelled_order(501, Some("tickbrew"))],
        positions: vec![labelled_position(701, Some("tickbrew"))],
        ..Venue_::default()
    };
    let mut fx = fixture(venue.clone()).await;
    fx.client.connect().await.unwrap();
    fx.client
        .generate_order_status_reports(&orders_cmd())
        .await
        .unwrap();
    assert_eq!(order_owner(&fx, "501"), Some(true));
    assert_eq!(position_owner(&fx, "701"), Some(true));

    let mut fx = fixture(venue).await;
    fx.client.connect().await.unwrap();
    fx.client
        .generate_position_status_reports(&positions_cmd())
        .await
        .unwrap();
    assert_eq!(position_owner(&fx, "701"), Some(true));
}

// The owner is readable by whoever handles the event or report; the position's label is the opener's, so a labelled
// add does not take an unlabelled position over; the entry survives the close; a pending order's empty placeholder
// position says nothing.
#[tokio::test]
async fn an_execution_event_records_the_owners_before_it_reaches_the_receiver() {
    let mut fx = connected().await;

    // An order this client sent: the order event path.
    let order = market_order();
    let coid = order.client_order_id();
    let mut accepted = venue_order(501, coid, ProtoOaOrderType::Market);
    accepted.trade_data.label = Some("tickbrew".into());
    fx.server.set_queue(vec![answer(
        P::ProtoOaNewOrderReq,
        ProtoOaExecutionType::OrderAccepted,
        accepted.clone(),
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Accepted(_)
    ));
    assert_eq!(order_owner(&fx, "501"), Some(true));
    assert_eq!(position_owner(&fx, "701"), None);

    let mut filled = accepted.clone();
    filled.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    filled.executed_volume = Some(100_000);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(filled),
        Some({
            let mut p = labelled_position(701, None);
            p.price = Some(1.101234567);
            p
        }),
        Some(deal(8001, ProtoOaDealStatus::Filled)),
    ));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Filled(_)
    ));
    assert_eq!(
        fx.config
            .owners
            .venue_avg_px_open(&PositionId::from("701"))
            .as_deref(),
        Some("1.101234567")
    );
    assert_eq!(position_owner(&fx, "701"), Some(false));
    assert_eq!(order_owner(&fx, "501"), Some(true));

    // An order sent elsewhere: the report path.
    let mut external = labelled_order(502, Some("other"));
    external.client_order_id = None;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(external),
        Some({
            let mut p = labelled_position(702, None);
            p.position_status = ProtoOaPositionStatus::PositionStatusCreated as i32;
            p
        }),
        None,
    ));
    assert!(matches!(next(&mut fx).await, ExecutionEvent::Report(_)));
    assert_eq!(order_owner(&fx, "502"), Some(false));
    assert_eq!(position_owner(&fx, "702"), None);

    // A position TickBrew opened, then closed.
    for (status, order_id) in [
        (ProtoOaPositionStatus::PositionStatusOpen, 503),
        (ProtoOaPositionStatus::PositionStatusClosed, 504),
    ] {
        let mut p = labelled_position(703, Some("tickbrew"));
        p.position_status = status as i32;
        let mut o = labelled_order(order_id, Some("tickbrew"));
        o.client_order_id = None;
        fx.server.push(execution_event(
            ProtoOaExecutionType::OrderAccepted,
            Some(o),
            Some(p),
            None,
        ));
        assert!(matches!(next(&mut fx).await, ExecutionEvent::Report(_)));
        assert_eq!(
            fx.config
                .owners
                .venue_avg_px_open(&PositionId::from("703"))
                .as_deref(),
            if status == ProtoOaPositionStatus::PositionStatusOpen {
                Some("1.10123")
            } else {
                None
            }
        );
        assert_eq!(position_owner(&fx, "703"), Some(true));
        assert!(matches!(next(&mut fx).await, ExecutionEvent::Report(_)));
    }
    assert_eq!(position_owner(&fx, "703"), Some(true));
}

#[tokio::test]
async fn catch_up_requires_venue_deals_and_rejects_truncated_history() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    assert!(fx.client.requires_authoritative_fills());
    fx.server.set_queue(vec![deal_page(vec![], true)]);
    assert!(fx.client.generate_fill_reports(fills_cmd()).await.is_err());
}

#[tokio::test]
async fn catch_up_reconnect_reads_history_before_snapshot_and_never_trades() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    assert!(matches!(next(&mut fx).await, ExecutionEvent::Account(_)));
    let order = recent_order(501, "external");
    let mut script = venue_script(&Venue_ {
        orders: vec![order.clone()],
        ..Default::default()
    });
    script.push(reply(
        P::ProtoOaOrderListReq,
        P::ProtoOaOrderListRes,
        &ProtoOaOrderListRes {
            ctid_trader_account_id: 1,
            order: vec![order],
            has_more: false,
            ..Default::default()
        },
    ));
    fx.server.set_replace(script);
    fx.server.kick();
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) = next(&mut fx).await
    else {
        panic!("reconnect must hand over the venue order");
    };
    assert_eq!(order.venue_order_id, VenueOrderId::from("501"));
    assert!(fills.is_empty());
    let types = fx.server.types_on(1);
    let deals = types
        .iter()
        .position(|&t| t == P::ProtoOaDealListReq as u32)
        .unwrap();
    let orders = types
        .iter()
        .position(|&t| t == P::ProtoOaOrderListReq as u32)
        .unwrap();
    let snapshot = types
        .iter()
        .position(|&t| t == P::ProtoOaReconcileReq as u32)
        .unwrap();
    assert!(deals < orders && orders < snapshot);
    for request in [
        P::ProtoOaNewOrderReq,
        P::ProtoOaClosePositionReq,
        P::ProtoOaCancelOrderReq,
        P::ProtoOaAmendOrderReq,
    ] {
        assert_eq!(fx.server.count(request as u32), 0);
    }
    fx.client.disconnect().await.unwrap();
}

async fn catch_up_wait(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("catch-up condition did not become true");
}

async fn catch_up_cut(fx: &Fx, venue: &Venue_, history: Vec<ProtoOaOrder>) {
    let mut events = fx.config.session.subscribe_events();
    // Answers go in before the cut: the reconnection must not be served the old ones.
    let mut script = venue_script(venue);
    script.push(reply(
        P::ProtoOaOrderListReq,
        P::ProtoOaOrderListRes,
        &ProtoOaOrderListRes {
            ctid_trader_account_id: 1,
            order: history,
            has_more: false,
            ..Default::default()
        },
    ));
    fx.server.set_replace(script);
    fx.server.kick();
    tokio::time::timeout(WAIT, async {
        while !matches!(
            events.recv().await.unwrap(),
            tickbrew_ctrader::session::SessionEvent::Disconnected
        ) {}
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn catch_up_orders_and_positions_from_the_lost_interval_are_handed_to_the_node() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    // Filled, partial, canceled and expired resting orders, an external entry and an entry/exit.
    for status in [
        ProtoOaOrderStatus::OrderStatusFilled,
        ProtoOaOrderStatus::OrderStatusAccepted,
        ProtoOaOrderStatus::OrderStatusCancelled,
        ProtoOaOrderStatus::OrderStatusExpired,
    ] {
        let mut fx = fixture(Venue_::default()).await;
        fx.config.catch_up.attach_node();
        fx.client.connect().await.unwrap();
        let _ = next(&mut fx).await;
        let mut order = recent_order(501, "restored-tickbrew");
        order.trade_data.label = Some(ORDER_LABEL.into());
        order.order_status = status as i32;
        order.executed_volume = Some(if status == ProtoOaOrderStatus::OrderStatusAccepted {
            50_000
        } else {
            100_000
        });
        let mut fill = recent_deal(9001, ProtoOaDealStatus::Filled);
        fill.filled_volume = order.executed_volume.unwrap();
        let open = status == ProtoOaOrderStatus::OrderStatusAccepted;
        let venue = Venue_ {
            deals: vec![fill],
            orders: if open { vec![order.clone()] } else { vec![] },
            positions: vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)],
            ..Default::default()
        };
        catch_up_cut(&fx, &venue, vec![order]).await;
        catch_up_wait(|| {
            fx.config.catch_up.take_order_request().is_some_and(|tx| {
                tx.send(vec![tickbrew_ctrader_adapter::CatchUpOrder {
                    venue_order_id: Some(501),
                    client_order_id: ClientOrderId::from("restored-tickbrew"),
                    close_position_id: None,
                }])
                .unwrap();
                true
            })
        })
        .await;
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) =
            next(&mut fx).await
        else {
            panic!("missing order and deals");
        };
        assert_eq!(
            order.client_order_id,
            Some(ClientOrderId::from("restored-tickbrew"))
        );
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].client_order_id, order.client_order_id);
        assert_eq!(fills[0].trade_id, TradeId::from("9001"));
        catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
        let compare = fx.config.catch_up.comparison().unwrap();
        assert_eq!(compare.snapshot.position.len(), 1);
        assert_eq!(fx.config.catch_up.state(), State::CatchingUp);
        fx.config
            .catch_up
            .finish_comparison(compare.generation, true);
        assert_eq!(fx.config.catch_up.state(), State::Current);
        for request in [
            P::ProtoOaNewOrderReq,
            P::ProtoOaClosePositionReq,
            P::ProtoOaCancelOrderReq,
            P::ProtoOaAmendOrderReq,
        ] {
            assert_eq!(fx.server.count(request as u32), 0);
        }
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn catch_up_without_a_node_keeps_processing_events_and_ignores_unconfigured_symbols() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut other = recent_order(999, "unconfigured");
    other.trade_data.symbol_id = 99;
    catch_up_cut(&fx, &Venue_::default(), vec![other]).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert_eq!(fx.config.catch_up.state(), State::CatchingUp);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(recent_order(502, "later")),
        None,
        None,
    ));
    let ExecutionEvent::Report(ExecutionReport::Order(order)) = next(&mut fx).await else {
        panic!("events blocked waiting for node");
    };
    assert_eq!(order.venue_order_id, VenueOrderId::from("502"));
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_permanent_conversion_failure_applies_the_other_orders() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut broken = recent_order(502, "broken");
    broken.order_type = ProtoOaOrderType::StopLimit as i32;
    broken.limit_price = None;
    catch_up_cut(
        &fx,
        &Venue_::default(),
        vec![recent_order(501, "valid"), broken],
    )
    .await;
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    let compare = fx.config.catch_up.comparison().unwrap();
    fx.config
        .catch_up
        .finish_comparison(compare.generation, true);
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_read_failure_and_truncated_page_retry_without_partial_handover() {
    let mut fx = fixture_with(Venue_::default(), Duration::from_millis(200)).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.set_queue(vec![
        reply(
            P::ProtoOaDealListReq,
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                error_code: "TEMPORARY".into(),
                ..Default::default()
            },
        ),
        deal_page(vec![], true),
    ]);
    catch_up_cut(&fx, &Venue_::default(), vec![recent_order(501, "valid")]).await;
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    assert!(fx.server.count(P::ProtoOaDealListReq as u32) >= 3);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_targeted_fills_include_deals_older_than_the_startup_window() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let mut order = recent_order(501, "old-filled");
    order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    order.executed_volume = Some(100_000);
    fx.server.set_queue(vec![
        reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaOrderDetailsRes,
            &ProtoOaOrderDetailsRes {
                ctid_trader_account_id: 1,
                order: order.clone(),
                deal: vec![deal(9001, ProtoOaDealStatus::Filled)],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaOrderDetailsRes,
            &ProtoOaOrderDetailsRes {
                ctid_trader_account_id: 1,
                order,
                deal: vec![deal(9001, ProtoOaDealStatus::Filled)],
                ..Default::default()
            },
        ),
    ]);
    let cmd = GenerateOrderStatusReportBuilder::default()
        .ts_init(ts())
        .venue_order_id(Some(VenueOrderId::from("501")))
        .build()
        .unwrap();
    let status = fx
        .client
        .generate_order_status_report(&cmd)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status.order_status, OrderStatus::Filled);
    let cmd = GenerateFillReportsBuilder::default()
        .ts_init(ts())
        .venue_order_id(Some(VenueOrderId::from("501")))
        .build()
        .unwrap();
    let fills = fx.client.generate_fill_reports(cmd).await.unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].last_qty, status.filled_qty);
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 2);
    assert_eq!(fx.server.count(P::ProtoOaDealListReq as u32), 0);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_startup_and_report_fills_request_fresh_comparisons() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert_eq!(
        fx.server.count(P::ProtoOaReconcileReq as u32),
        2,
        "startup comparison needs a fresh snapshot"
    );
    let compare = fx.config.catch_up.comparison().unwrap();
    fx.config
        .catch_up
        .finish_comparison(compare.generation, true);
    let mut order = recent_order(501, "restored-tickbrew");
    order.trade_data.label = Some(ORDER_LABEL.into());
    order.executed_volume = Some(100_000);
    order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(order),
        Some(recent_position(701, 100_000, ProtoOaTradeSide::Buy, 1.1)),
        Some(recent_deal(9001, ProtoOaDealStatus::Filled)),
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::Position(_))
    ));
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), 3);
    assert_eq!(fx.config.catch_up.state(), State::Current);
    let compare = fx.config.catch_up.comparison().unwrap();
    // The node double's final verdict stands for a difference remaining after two seconds.
    fx.config
        .catch_up
        .finish_comparison(compare.generation, false);
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_holds_repeated_and_new_deals_during_the_reads() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut order = recent_order(501, "external");
    order.executed_volume = Some(50_000);
    let mut listed = recent_deal(9001, ProtoOaDealStatus::PartiallyFilled);
    listed.filled_volume = 50_000;
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(200))];
    catch_up_cut(
        &fx,
        &Venue_ {
            deals: vec![listed.clone()],
            orders: vec![order.clone()],
            ..Default::default()
        },
        vec![order.clone()],
    )
    .await;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) > 0).await;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderPartialFill,
        Some(order.clone()),
        None,
        Some(listed),
    ));
    let mut new_deal = recent_deal(9002, ProtoOaDealStatus::Filled);
    new_deal.execution_timestamp += 1;
    new_deal.filled_volume = 50_000;
    order.executed_volume = Some(100_000);
    order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(order),
        None,
        Some(new_deal),
    ));
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) = next(&mut fx).await
    else {
        panic!("listed deal missing");
    };
    assert_eq!(
        fills.iter().map(|f| f.trade_id).collect::<Vec<_>>(),
        vec![TradeId::from("9001")]
    );
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) = next(&mut fx).await
    else {
        panic!("new deal missing");
    };
    assert_eq!(
        fills.iter().map(|f| f.trade_id).collect::<Vec<_>>(),
        vec![TradeId::from("9002")]
    );
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert!(
        fx.config
            .catch_up
            .comparison()
            .unwrap()
            .touched_positions
            .contains(&701)
    );
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_lost_close_answer_matches_with_or_without_client_order_id_and_unlocks() {
    for echoes_id in [true, false] {
        let mut fx = connected().await;
        let id = pending_close(&mut fx).await;
        catch_up_wait(|| close_requests(&fx).len() == 1).await;
        let mut order = closing_order(501, 701);
        if echoes_id {
            order.client_order_id = Some(id.to_string());
        }
        order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        order.executed_volume = Some(100_000);
        let mut fill = recent_deal(9001, ProtoOaDealStatus::Filled);
        fill.trade_side = ProtoOaTradeSide::Sell as i32;
        fill.close_position_detail = Some(ProtoOaClosePositionDetail::default());
        catch_up_cut(
            &fx,
            &Venue_ {
                deals: vec![fill],
                ..Default::default()
            },
            vec![order],
        )
        .await;
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) =
            next(&mut fx).await
        else {
            panic!("close was not reconciled");
        };
        assert_eq!(order.client_order_id, Some(id));
        assert_eq!(fills[0].client_order_id, Some(id));
        assert_eq!(order.order_status, OrderStatus::Filled);
        assert_eq!(
            close_requests(&fx).len(),
            1,
            "catch-up never resends the close"
        );
        // The original position is deliberately still in this adapter-only cache. A new explicit
        // close proves the adapter released its lock when it handed over the terminal order.
        let second = reducing_market(OrderSide::Sell, true);
        fx.submit(close_cmd(&second, "701")).unwrap();
        assert!(matches!(
            order_event(&mut fx).await,
            OrderEventAny::Submitted(_)
        ));
        catch_up_wait(|| close_requests(&fx).len() == 2).await;
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn catch_up_external_round_trip_and_stop_loss_preserve_the_openers_owner() {
    for stop_loss in [false, true] {
        let mut fx = fixture(Venue_::default()).await;
        fx.client.connect().await.unwrap();
        let _ = next(&mut fx).await;
        let mut opening = recent_order(501, "external-opener");
        opening.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        opening.executed_volume = Some(100_000);
        let mut add = recent_order(502, "tickbrew-add");
        add.position_id = Some(701);
        add.trade_data.label = Some(ORDER_LABEL.into());
        add.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        add.executed_volume = Some(100_000);
        let mut close = if stop_loss {
            sltp_closing_order(503, 701)
        } else {
            closing_order(503, 701)
        };
        close.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        close.executed_volume = Some(200_000);
        close.trade_data.volume = 200_000;
        let a = recent_deal(9001, ProtoOaDealStatus::Filled);
        let mut b = recent_deal(9002, ProtoOaDealStatus::Filled);
        b.order_id = 502;
        b.execution_timestamp += 1;
        let mut c = recent_deal(9003, ProtoOaDealStatus::Filled);
        c.order_id = 503;
        c.execution_timestamp += 2;
        c.volume = 200_000;
        c.filled_volume = 200_000;
        c.trade_side = ProtoOaTradeSide::Sell as i32;
        c.close_position_detail = Some(ProtoOaClosePositionDetail::default());
        catch_up_cut(
            &fx,
            &Venue_ {
                deals: vec![c, b, a],
                ..Default::default()
            },
            vec![close, add, opening],
        )
        .await;
        let mut ids = Vec::new();
        for _ in 0..3 {
            match next(&mut fx).await {
                ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) => {
                    ids.extend(fills.into_iter().map(|f| f.trade_id))
                }
                ExecutionEvent::Report(ExecutionReport::Fill(fill)) if stop_loss => {
                    ids.push(fill.trade_id)
                }
                other => panic!("unexpected report: {other:?}"),
            }
        }
        assert_eq!(
            ids,
            [
                TradeId::from("9001"),
                TradeId::from("9002"),
                TradeId::from("9003")
            ]
        );
        assert_eq!(
            position_owner(&fx, "701"),
            Some(false),
            "the later TickBrew add is no proof of ownership"
        );
        catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
        assert!(
            fx.config
                .catch_up
                .comparison()
                .unwrap()
                .snapshot
                .position
                .is_empty()
        );
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn catch_up_tracked_live_fill_does_not_request_a_comparison() {
    let mut fx = connected().await;
    let order = market_order();
    let mut venue = venue_order(501, order.client_order_id(), ProtoOaOrderType::Market);
    venue.position_id = Some(701);
    fx.server.set_queue(vec![answer(
        P::ProtoOaNewOrderReq,
        ProtoOaExecutionType::OrderAccepted,
        venue.clone(),
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Accepted(_)
    ));
    fx.server.push(fill_of(venue, 9001));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Filled(_)
    ));
    no_event(&mut fx).await;
    assert!(fx.config.catch_up.comparison().is_none());
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), 0);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_lagged_events_trigger_reads_without_a_disconnected_message() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = fixture(Venue_::default()).await;
    let before = fx.server.count(P::ProtoOaTraderReq as u32);
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaTraderReq as u32, Duration::from_millis(500))];
    let server = &fx.server;
    let (result, ()) = tokio::join!(fx.client.connect(), async {
        catch_up_wait(|| server.count(P::ProtoOaTraderReq as u32) > before).await;
        // The pump subscribed before this delayed account read but is not running yet.
        for _ in 0..1200 {
            server.push(execution_event(
                ProtoOaExecutionType::OrderAccepted,
                Some(recent_order(501, "burst")),
                None,
                None,
            ));
        }
    });
    result.unwrap();
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert!(fx.client.stats().events_lagged > 0);
    assert_eq!(fx.config.catch_up.state(), State::CatchingUp);
    assert!(fx.server.count(P::ProtoOaDealListReq as u32) > 0);
    assert!(fx.server.count(P::ProtoOaOrderListReq as u32) > 0);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_same_millisecond_accept_is_suppressed_but_refused_cancel_is_delivered() {
    let mut fx = connected().await;
    let order = limit_nt(OrderSide::Buy, "1.09500", None);
    let id = order.client_order_id();
    let mut accepted = venue_order(501, id, ProtoOaOrderType::Limit);
    let venue_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    accepted.trade_data.open_timestamp = Some(venue_ms);
    accepted.utc_last_update_timestamp = Some(venue_ms);
    fx.server.set_queue(vec![answer(
        P::ProtoOaNewOrderReq,
        ProtoOaExecutionType::OrderAccepted,
        accepted.clone(),
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Submitted(_)
    ));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Accepted(_)
    ));
    let mut canceled = accepted.clone();
    canceled.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(200))];
    catch_up_cut(&fx, &Venue_::default(), vec![canceled]).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) > 0).await;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(accepted.clone()),
        None,
        None,
    ));
    fx.server.push(wrap(
        P::ProtoOaExecutionEvent as u32,
        &ProtoOaExecutionEvent {
            ctid_trader_account_id: 1,
            execution_type: ProtoOaExecutionType::OrderCancelRejected as i32,
            order: Some(accepted),
            error_code: Some("CANNOT_CANCEL".into()),
            ..Default::default()
        },
        None,
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    let OrderEventAny::CancelRejected(event) = order_event(&mut fx).await else {
        panic!("refused cancel was lost");
    };
    assert_eq!(event.client_order_id, id);
    assert_eq!(event.reason.as_str(), "CANNOT_CANCEL");
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

fn present_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn correction_startup_uses_venue_watermark_and_reads_sixty_seconds_ahead() {
    let venue_ms = present_ms() + 30_000;
    let mut o = recent_order(501, "resting");
    o.utc_last_update_timestamp = Some(venue_ms);
    let mut fx = fixture(Venue_ {
        orders: vec![o.clone()],
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    let pages = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert!(pages[0].to_timestamp.unwrap() >= venue_ms + 29_000);
    catch_up_cut(&fx, &Venue_::default(), vec![o]).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaOrderListReq as u32) > 0).await;
    let pages = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(
        pages.last().unwrap().from_timestamp,
        Some(venue_ms - 60_000)
    );
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction_startup_fetches_missing_snapshot_deals() {
    let mut o = recent_order(501, "partial");
    o.executed_volume = Some(50_000);
    let mut d = recent_deal(9001, ProtoOaDealStatus::PartiallyFilled);
    d.filled_volume = 50_000;
    d.execution_timestamp = present_ms();
    let mut fx = fixture(Venue_ {
        orders: vec![o.clone()],
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.set_queue(vec![reply(
        P::ProtoOaOrderDetailsReq,
        P::ProtoOaOrderDetailsRes,
        &ProtoOaOrderDetailsRes {
            ctid_trader_account_id: 1,
            order: o,
            deal: vec![d],
            ..Default::default()
        },
    )]);
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 1);
    assert_eq!(
        status.fill_reports().values().map(Vec::len).sum::<usize>(),
        1
    );
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction_fill_during_comparison_requests_another_snapshot() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(200))];
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 2).await;
    let mut o = recent_order(501, "external");
    o.executed_volume = Some(100_000);
    o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    o.utc_last_update_timestamp = Some(present_ms());
    let mut d = recent_deal(9001, ProtoOaDealStatus::Filled);
    d.execution_timestamp = present_ms() + 20_000;
    let venue_ms = d.execution_timestamp;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(o),
        None,
        Some(d),
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) >= 3).await;
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaOrderListReq as u32) > 0).await;
    let pages = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(
        pages.last().unwrap().from_timestamp,
        Some(venue_ms - 60_000)
    );
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction_order_history_uses_weekly_windows() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.client
        .generate_mass_status(Some(8 * 24 * 60))
        .await
        .unwrap();
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| {
        fx.config.catch_up.comparison().is_some()
            && fx.server.count(P::ProtoOaOrderListReq as u32) > 0
    })
    .await;
    let pages = fx
        .server
        .requests::<ProtoOaOrderListReq>(P::ProtoOaOrderListReq);
    assert!(pages.len() >= 2);
    assert!(pages.iter().all(|p| p.to_timestamp.unwrap() - p.from_timestamp.unwrap() <= 7 * 24 * 60 * 60 * 1000));
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction_second_connect_catches_up_on_an_already_connected_session() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    assert_eq!(fx.server.count(P::ProtoOaDealListReq as u32), 0);
    fx.client.disconnect().await.unwrap();
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaDealListReq as u32) > 0).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction_catch_up_fetches_missing_list_deals_and_deduplicates_live_delivery() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut o = recent_order(501, "partial");
    o.executed_volume = Some(50_000);
    o.utc_last_update_timestamp = Some(present_ms());
    let mut d = recent_deal(9001, ProtoOaDealStatus::PartiallyFilled);
    d.filled_volume = 50_000;
    d.execution_timestamp = present_ms();
    fx.server.set_queue(vec![reply(
        P::ProtoOaOrderDetailsReq,
        P::ProtoOaOrderDetailsRes,
        &ProtoOaOrderDetailsRes {
            ctid_trader_account_id: 1,
            order: o.clone(),
            deal: vec![d.clone()],
            ..Default::default()
        },
    )]);
    catch_up_cut(&fx, &Venue_::default(), vec![o.clone()]).await;
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
        next(&mut fx).await
    else {
        panic!("missing recovered fill")
    };
    assert_eq!(report.order_status, OrderStatus::PartiallyFilled);
    assert_eq!(
        fills.iter().map(|f| f.trade_id).collect::<Vec<_>>(),
        vec![TradeId::from("9001")]
    );
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 1);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderPartialFill,
        Some(o),
        None,
        Some(d),
    ));
    no_event(&mut fx).await;
    assert_no_trading_on_the_wire(&fx.server);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction_node_timeout_delivers_held_events_in_order_before_retry() {
    let mut fx = fixture(Venue_::default()).await;
    fx.config.catch_up.attach_node();
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) > 0).await;
    for id in [501, 502] {
        let mut o = recent_order(id, "external");
        o.utc_last_update_timestamp = Some(present_ms());
        fx.server.push(execution_event(
            ProtoOaExecutionType::OrderAccepted,
            Some(o),
            None,
            None,
        ));
    }
    for id in [501, 502] {
        let ExecutionEvent::Report(ExecutionReport::Order(r)) = next(&mut fx).await else {
            panic!("held order missing")
        };
        assert_eq!(r.venue_order_id, VenueOrderId::from(id.to_string()));
    }
    assert!(fx.config.catch_up.comparison().is_none());
    catch_up_wait(|| {
        fx.config
            .catch_up
            .take_order_request()
            .is_some_and(|tx| tx.send(vec![]).is_ok())
    })
    .await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert_no_trading_on_the_wire(&fx.server);
    fx.client.disconnect().await.unwrap();
}

fn recent_order(id: i64, client: &str) -> ProtoOaOrder {
    let mut order = limit_order(id, client);
    let ms = present_ms();
    order.trade_data.open_timestamp = Some(ms);
    order.utc_last_update_timestamp = Some(ms);
    order
}

fn recent_deal(id: i64, status: ProtoOaDealStatus) -> ProtoOaDeal {
    let mut fill = deal(id, status);
    let ms = present_ms();
    fill.create_timestamp = ms;
    fill.execution_timestamp = ms;
    fill
}

fn recent_position(id: i64, volume: i64, side: ProtoOaTradeSide, price: f64) -> ProtoOaPosition {
    let mut p = position(id, volume, side, price);
    let ms = present_ms();
    p.trade_data.open_timestamp = Some(ms);
    p.utc_last_update_timestamp = Some(ms);
    p
}

// T11a1 second correction: the startup snapshot is the authority for partial fills.
async fn correction2_startup_case(case: &str) {
    use tickbrew_ctrader_adapter::AccountLinkState;
    let mut o = recent_order(501, "partial");
    o.executed_volume = Some(50_000);
    o.trade_data.volume = 200_000;
    let mut first = recent_deal(9002, ProtoOaDealStatus::PartiallyFilled);
    first.filled_volume = 50_000;
    if matches!(case, "open" | "closed" | "netted" | "reported_closed") {
        first.execution_timestamp -= 120_000;
    }
    let mut details_order = o.clone();
    let mut details_deals = vec![first.clone()];
    if case == "later" {
        details_order.executed_volume = Some(100_000);
        details_order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        let mut later = first.clone();
        later.deal_id = 9003;
        later.execution_timestamp += 1;
        details_deals.push(later);
    }
    if case == "same_ms" {
        o.executed_volume = Some(100_000);
        details_order = o.clone();
        let mut earlier = first.clone();
        earlier.deal_id = 9001;
        details_deals.push(earlier);
    }
    let mut fx = fixture(Venue_ {
        account_type: Some(if case == "netted" {
            ProtoOaAccountType::Netted
        } else {
            ProtoOaAccountType::Hedged
        }),
        orders: vec![o],
        positions: if case == "closed" {
            vec![]
        } else if case == "reported_closed" {
            let mut p = recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1);
            p.position_status = ProtoOaPositionStatus::PositionStatusClosed as i32;
            vec![p]
        } else {
            vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)]
        },
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.set_queue(vec![if case == "not_found" {
        reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                error_code: "ORDER_NOT_FOUND".into(),
                ..Default::default()
            },
        )
    } else {
        reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaOrderDetailsRes,
            &ProtoOaOrderDetailsRes {
                ctid_trader_account_id: 1,
                order: details_order,
                deal: details_deals,
                ..Default::default()
            },
        )
    }]);
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    let report = &status.order_reports()[&VenueOrderId::from("501")];
    assert_eq!(
        report.filled_qty,
        Quantity::from(if case == "same_ms" { "1000" } else { "500" })
    );
    assert_eq!(report.order_status, OrderStatus::PartiallyFilled);
    let ids: Vec<_> = status
        .fill_reports()
        .values()
        .flatten()
        .map(|f| f.trade_id)
        .collect();
    let omitted = matches!(case, "closed" | "netted" | "reported_closed");
    assert_eq!(
        ids,
        if omitted || case == "not_found" {
            vec![]
        } else if case == "same_ms" {
            vec![TradeId::from("9001"), TradeId::from("9002")]
        } else {
            vec![TradeId::from("9002")]
        }
    );
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let comparison = fx.config.catch_up.comparison().unwrap();
    fx.config
        .catch_up
        .finish_comparison(comparison.generation, true);
    assert_eq!(
        fx.config.catch_up.state(),
        if omitted {
            AccountLinkState::Incomplete
        } else {
            AccountLinkState::Current
        }
    );
    assert_no_trading_on_the_wire(&fx.server);
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_startup_pre_window_open_position() {
    correction2_startup_case("open").await;
}
#[tokio::test]
async fn correction2_startup_pre_window_closed_position() {
    correction2_startup_case("closed").await;
}
#[tokio::test]
async fn correction3_startup_pre_window_position_reported_closed() {
    correction2_startup_case("reported_closed").await;
}
#[tokio::test]
async fn correction2_startup_pre_window_netted_position() {
    correction2_startup_case("netted").await;
}
#[tokio::test]
async fn correction2_startup_fill_after_snapshot() {
    correction2_startup_case("later").await;
}
#[tokio::test]
async fn correction2_startup_order_not_found() {
    correction2_startup_case("not_found").await;
}
#[tokio::test]
async fn correction2_startup_same_millisecond_sorted() {
    correction2_startup_case("same_ms").await;
}

#[tokio::test]
async fn correction2_details_refresh_snapshot_and_replace_open_orders() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut old = recent_order(501, "partial");
    old.executed_volume = Some(50_000);
    let mut newer = old.clone();
    newer.executed_volume = Some(100_000);
    let fresh_position = recent_position(701, 100_000, ProtoOaTradeSide::Buy, 1.1);
    fx.server.set_queue(vec![
        reply(
            P::ProtoOaReconcileReq,
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes {
                order: vec![old.clone()],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaOrderDetailsRes,
            &ProtoOaOrderDetailsRes {
                order: old.clone(),
                deal: vec![recent_deal(9001, ProtoOaDealStatus::Filled)],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaReconcileReq,
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes {
                order: vec![newer],
                position: vec![fresh_position],
                ..Default::default()
            },
        ),
    ]);
    catch_up_cut(&fx, &Venue_::default(), vec![old]).await;
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) = next(&mut fx).await
    else {
        panic!("missing report")
    };
    assert_eq!(order.filled_qty, Quantity::from("1000"));
    assert_eq!(fills.len(), 1);
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    assert_eq!(
        fx.config.catch_up.comparison().unwrap().snapshot.position[0]
            .trade_data
            .volume,
        100_000
    );
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), 2);
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_second_pump_does_not_deliver_or_match_an_old_deal() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut o = recent_order(501, "");
    o.client_order_id = None;
    o.closing_order = Some(true);
    o.position_id = Some(701);
    o.executed_volume = Some(100_000);
    o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    let mut d = recent_deal(9001, ProtoOaDealStatus::Filled);
    d.close_position_detail = Some(ProtoOaClosePositionDetail::default());
    d.trade_side = ProtoOaTradeSide::Sell as i32;
    o.trade_data.trade_side = d.trade_side;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(o.clone()),
        None,
        Some(d.clone()),
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let c = fx.config.catch_up.comparison().unwrap();
    fx.config.catch_up.finish_comparison(c.generation, true);
    fx.client.disconnect().await.unwrap();
    fx.config.catch_up.attach_node();
    let mut script = venue_script(&Venue_ {
        deals: vec![d.clone()],
        ..Default::default()
    });
    script.push(reply(
        P::ProtoOaOrderListReq,
        P::ProtoOaOrderListRes,
        &ProtoOaOrderListRes {
            order: vec![o.clone()],
            has_more: false,
            ..Default::default()
        },
    ));
    fx.server.set_replace(script);
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    catch_up_wait(|| {
        fx.config.catch_up.take_order_request().is_some_and(|tx| {
            tx.send(vec![tickbrew_ctrader_adapter::CatchUpOrder {
                venue_order_id: None,
                client_order_id: ClientOrderId::from("new-close"),
                close_position_id: Some(701),
            }])
            .unwrap();
            true
        })
    })
    .await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    no_event(&mut fx).await;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(o),
        None,
        Some(d),
    ));
    no_event(&mut fx).await;
    assert_no_trading_on_the_wire(&fx.server);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_old_venue_records_never_extend_startup_window_backwards() {
    let mut fx = fixture(Venue_ {
        orders: vec![limit_order(501, "old")],
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    let start = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq)[0]
        .from_timestamp;
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaOrderListReq as u32) > 0).await;
    assert_eq!(
        fx.server
            .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq)
            .last()
            .unwrap()
            .from_timestamp,
        start
    );
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_watermarks_ignore_unconfigured_symbols_at_startup_and_catch_up() {
    for foreign_at_startup in [true, false] {
        let mut other = recent_order(999, "other");
        other.trade_data.symbol_id = 99;
        let mut d = recent_deal(9999, ProtoOaDealStatus::Filled);
        d.symbol_id = 99;
        let foreign = Venue_ {
            orders: vec![other.clone()],
            deals: vec![d.clone()],
            ..Default::default()
        };
        let mut fx = fixture(if foreign_at_startup {
            foreign
        } else {
            Venue_::default()
        })
        .await;
        fx.client.connect().await.unwrap();
        let _ = next(&mut fx).await;
        fx.client.generate_mass_status(Some(120)).await.unwrap();
        let start = fx
            .server
            .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq)[0]
            .from_timestamp;
        // Even after the 60-second overlap, a foreign watermark would skip history.
        assert!(other.utc_last_update_timestamp.unwrap() - 60_000 > start.unwrap());
        assert!(d.execution_timestamp - 60_000 > start.unwrap());
        for attempt in 0..2 {
            let before = fx.server.count(P::ProtoOaDealListReq as u32);
            // Isolate startup from catch-up: only the latter case introduces foreign
            // records on its first catch-up, then measures their effect on the next.
            let foreign_on_this_cut = !foreign_at_startup && attempt == 0;
            catch_up_cut(
                &fx,
                &Venue_ {
                    deals: if foreign_on_this_cut {
                        vec![d.clone()]
                    } else {
                        vec![]
                    },
                    ..Default::default()
                },
                if foreign_on_this_cut {
                    vec![other.clone()]
                } else {
                    vec![]
                },
            )
            .await;
            catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
            let c = fx.config.catch_up.comparison().unwrap();
            fx.config.catch_up.finish_comparison(c.generation, true);
            let pages = fx
                .server
                .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
            assert!(
                pages.len() > before,
                "no new deal page: foreign_at_startup={foreign_at_startup}, attempt={attempt}"
            );
            assert_eq!(
                pages[before].from_timestamp, start,
                "wrong first page: foreign_at_startup={foreign_at_startup}, attempt={attempt}"
            );
        }
        no_event(&mut fx).await;
        assert_no_trading_on_the_wire(&fx.server);
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn correction2_closed_execution_channel_stops_pump() {
    use tickbrew_ctrader_adapter::AccountLinkState;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.rx.close();
    catch_up_wait(|| fx.config.catch_up.state() == AccountLinkState::CatchingUp).await;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(recent_order(501, "later")),
        None,
        None,
    ));
    assert!(fx.rx.recv().await.is_none());
    assert_eq!(fx.server.count(P::ProtoOaDealListReq as u32), 0);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_pending_add_is_not_matched_to_a_venue_close() {
    let mut fx = fixture(Venue_::default()).await;
    fx.config.catch_up.attach_node();
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut close = closing_order(501, 701);
    close.utc_last_update_timestamp = Some(present_ms());
    catch_up_cut(&fx, &Venue_::default(), vec![close]).await;
    catch_up_wait(|| {
        fx.config.catch_up.take_order_request().is_some_and(|tx| {
            tx.send(vec![tickbrew_ctrader_adapter::CatchUpOrder {
                venue_order_id: None,
                client_order_id: ClientOrderId::from("same-side-add"),
                close_position_id: None,
            }])
            .unwrap();
            true
        })
    })
    .await;
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(order, fills)) = next(&mut fx).await
    else {
        panic!("missing venue close")
    };
    assert_eq!(order.client_order_id, None);
    assert!(fills.is_empty());
    no_event(&mut fx).await;
    assert_no_trading_on_the_wire(&fx.server);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_zero_volume_opening_does_not_decide_owner() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let mut zero_order = recent_order(501, "zero");
    zero_order.trade_data.label = Some(ORDER_LABEL.into());
    let mut actual_order = recent_order(502, "external");
    actual_order.executed_volume = Some(50_000);
    let mut zero = recent_deal(9001, ProtoOaDealStatus::Filled);
    zero.filled_volume = 0;
    let mut actual = recent_deal(9002, ProtoOaDealStatus::PartiallyFilled);
    actual.order_id = 502;
    actual.filled_volume = 50_000;
    actual.execution_timestamp = zero.execution_timestamp + 1;
    catch_up_cut(
        &fx,
        &Venue_ {
            deals: vec![actual, zero],
            ..Default::default()
        },
        vec![zero_order, actual_order],
    )
    .await;
    for _ in 0..2 {
        assert!(matches!(
            next(&mut fx).await,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
        ));
    }
    assert_eq!(position_owner(&fx, "701"), Some(false));
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction2_missing_deals_allow_held_cancellation_and_fill() {
    for fill in [false, true] {
        let mut fx = connected().await;
        let id = pending_close(&mut fx).await;
        catch_up_wait(|| close_requests(&fx).len() == 1).await;
        let mut ended = closing_order_of(id, 501, 701);
        ended.utc_last_update_timestamp = Some(present_ms());
        ended.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
        ended.executed_volume = Some(100_000);
        let before = fx.server.count(P::ProtoOaReconcileReq as u32);
        fx.server.script.lock().unwrap().delay =
            vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(200))];
        fx.server.set_queue(vec![reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                error_code: "ORDER_NOT_FOUND".into(),
                ..Default::default()
            },
        )]);
        catch_up_cut(&fx, &Venue_::default(), vec![ended.clone()]).await;
        catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) > before).await;
        let mut d = recent_deal(9001, ProtoOaDealStatus::Filled);
        d.trade_side = ProtoOaTradeSide::Sell as i32;
        d.close_position_detail = Some(ProtoOaClosePositionDetail::default());
        fx.server.push(execution_event(
            if fill {
                ProtoOaExecutionType::OrderFilled
            } else {
                ProtoOaExecutionType::OrderCancelled
            },
            Some(ended),
            None,
            if fill { Some(d) } else { None },
        ));
        assert!(matches!(
            next(&mut fx).await,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
        ));
        let event = order_event(&mut fx).await;
        if fill {
            let OrderEventAny::Filled(event) = event else {
                panic!("held fill lost")
            };
            assert_eq!(event.client_order_id, id);
            assert_eq!(event.trade_id, TradeId::from("9001"));
        } else {
            let OrderEventAny::Canceled(event) = event else {
                panic!("held cancellation lost")
            };
            assert_eq!(event.client_order_id, id);
        }
        no_event(&mut fx).await;
        assert_eq!(close_requests(&fx).len(), 1);
        fx.client.disconnect().await.unwrap();
    }
}

// T11a1 third correction: only the startup decides about deals older than its window.
fn partial_order() -> ProtoOaOrder {
    let mut o = recent_order(501, "partial");
    o.executed_volume = Some(50_000);
    o.trade_data.volume = 200_000;
    o
}

fn pre_window_deal() -> ProtoOaDeal {
    let mut d = recent_deal(9002, ProtoOaDealStatus::PartiallyFilled);
    d.filled_volume = 50_000;
    d.execution_timestamp -= 120_000;
    d
}

fn details_reply(order: ProtoOaOrder, deal: Vec<ProtoOaDeal>) -> (u32, ProtoMessage) {
    reply(
        P::ProtoOaOrderDetailsReq,
        P::ProtoOaOrderDetailsRes,
        &ProtoOaOrderDetailsRes {
            ctid_trader_account_id: 1,
            order,
            deal,
            ..Default::default()
        },
    )
}

fn startup_fill_ids(status: &nautilus_model::reports::ExecutionMassStatus) -> Vec<TradeId> {
    status
        .fill_reports()
        .values()
        .flatten()
        .map(|f| f.trade_id)
        .collect()
}

async fn answer_open_orders(fx: &Fx) {
    catch_up_wait(|| {
        fx.config.catch_up.take_order_request().is_some_and(|tx| {
            tx.send(vec![tickbrew_ctrader_adapter::CatchUpOrder {
                venue_order_id: Some(501),
                client_order_id: ClientOrderId::from("partial"),
                close_position_id: None,
            }])
            .is_ok()
        })
    })
    .await;
}

async fn finish_next_comparison(fx: &Fx) {
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let c = fx.config.catch_up.comparison().unwrap();
    fx.config.catch_up.finish_comparison(c.generation, true);
}

async fn correction3_reconnect_case(netted: bool, ended: bool) {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let o = partial_order();
    let account_type = Some(if netted {
        ProtoOaAccountType::Netted
    } else {
        ProtoOaAccountType::Hedged
    });
    // Natively netted: the position is open. Hedged: it was closed before the startup.
    let positions = if netted {
        vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)]
    } else {
        vec![]
    };
    let mut fx = fixture(Venue_ {
        account_type,
        orders: vec![o.clone()],
        positions: positions.clone(),
        ..Default::default()
    })
    .await;
    fx.config.catch_up.attach_node();
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server
        .set_queue(vec![details_reply(o.clone(), vec![pre_window_deal()])]);
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    assert!(startup_fill_ids(&status).is_empty());
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);

    let mut later = o.clone();
    later.utc_last_update_timestamp = Some(present_ms());
    let mut deals = vec![pre_window_deal()];
    if ended {
        later.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
    } else {
        // A deal of the startup's window or later is handed over as before.
        later.executed_volume = Some(100_000);
        let mut new = recent_deal(9003, ProtoOaDealStatus::PartiallyFilled);
        new.filled_volume = 50_000;
        deals.push(new);
    }
    fx.server
        .set_queue(vec![details_reply(later.clone(), deals)]);
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(300))];
    let before = fx.server.count(P::ProtoOaReconcileReq as u32);
    catch_up_cut(
        &fx,
        &Venue_ {
            account_type,
            orders: if ended { vec![] } else { vec![later.clone()] },
            positions,
            ..Default::default()
        },
        vec![later.clone()],
    )
    .await;
    if ended {
        catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) > before).await;
        // Held during the reads: dropped only because the order is taken as ended.
        fx.server.push(execution_event(
            ProtoOaExecutionType::OrderCancelled,
            Some(later),
            None,
            None,
        ));
    }
    answer_open_orders(&fx).await;
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(report, fills)) =
        next(&mut fx).await
    else {
        panic!("missing order report")
    };
    assert_eq!(report.client_order_id, Some(ClientOrderId::from("partial")));
    assert_eq!(
        report.order_status,
        if ended {
            OrderStatus::Canceled
        } else {
            OrderStatus::PartiallyFilled
        }
    );
    assert_eq!(
        report.filled_qty,
        Quantity::from(if ended { "500" } else { "1000" })
    );
    assert_eq!(
        fills.iter().map(|f| f.trade_id).collect::<Vec<_>>(),
        if ended {
            vec![]
        } else {
            vec![TradeId::from("9003")]
        }
    );
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    no_event(&mut fx).await;
    assert_no_trading_on_the_wire(&fx.server);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction3_netted_reconnect_leaves_out_a_pre_window_deal_of_an_open_order() {
    correction3_reconnect_case(true, false).await;
}
#[tokio::test]
async fn correction3_netted_reconnect_leaves_out_a_pre_window_deal_of_an_ended_order() {
    correction3_reconnect_case(true, true).await;
}
#[tokio::test]
async fn correction3_hedged_reconnect_leaves_out_a_pre_window_deal_of_an_open_order() {
    correction3_reconnect_case(false, false).await;
}
#[tokio::test]
async fn correction3_hedged_reconnect_leaves_out_a_pre_window_deal_of_an_ended_order() {
    correction3_reconnect_case(false, true).await;
}

#[tokio::test]
async fn correction3_pre_window_deal_the_startup_handed_over_ends_current() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let o = partial_order();
    let venue = Venue_ {
        orders: vec![o.clone()],
        positions: vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)],
        ..Default::default()
    };
    let mut fx = fixture(venue.clone()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server
        .set_queue(vec![details_reply(o.clone(), vec![pre_window_deal()])]);
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(startup_fill_ids(&status), vec![TradeId::from("9002")]);
    finish_next_comparison(&fx).await;
    fx.server
        .set_queue(vec![details_reply(o.clone(), vec![pre_window_deal()])]);
    catch_up_cut(&fx, &venue, vec![o]).await;
    let ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, fills)) = next(&mut fx).await
    else {
        panic!("missing order report")
    };
    assert!(fills.is_empty());
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Current);
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 2);
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction3_startup_left_out_deal_is_incomplete_at_once() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let o = partial_order();
    let start_ms = present_ms();
    let mut fx = fixture(Venue_ {
        orders: vec![o.clone()],
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(500))];
    fx.server
        .set_queue(vec![details_reply(o, vec![pre_window_deal()])]);
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    // The comparison after the startup still runs; an event meanwhile moves no watermark.
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 2).await;
    let mut other = recent_order(502, "external");
    other.utc_last_update_timestamp = Some(start_ms + 30_000);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderAccepted,
        Some(other),
        None,
        None,
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::Order(_))
    ));
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    fx.server.script.lock().unwrap().delay.clear();
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaOrderListReq as u32) > 0).await;
    let pages = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert!(pages.last().unwrap().from_timestamp.unwrap() < start_ms - 45_000);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction3_startup_does_not_compare_while_catching_up() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let comparison = fx.config.catch_up.comparison().unwrap();
    let o = partial_order();
    fx.server.set_replace(venue_script(&Venue_ {
        orders: vec![o.clone()],
        ..Default::default()
    }));
    fx.server
        .set_queue(vec![details_reply(o, vec![pre_window_deal()])]);
    let before = fx.server.count(P::ProtoOaReconcileReq as u32);
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    assert_eq!(fx.config.catch_up.state(), State::CatchingUp);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), before + 1);
    fx.config
        .catch_up
        .finish_comparison(comparison.generation, true);
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction3_deals_not_executed_do_not_move_the_startup_watermark() {
    for from_details in [false, true] {
        let start_ms = present_ms();
        let mut rejected = recent_deal(9003, ProtoOaDealStatus::Rejected);
        rejected.execution_timestamp = start_ms + 30_000;
        let o = partial_order();
        let mut executed = recent_deal(9002, ProtoOaDealStatus::PartiallyFilled);
        executed.filled_volume = 50_000;
        let mut fx = fixture(if from_details {
            Venue_ {
                orders: vec![o.clone()],
                ..Default::default()
            }
        } else {
            Venue_ {
                deals: vec![rejected.clone()],
                ..Default::default()
            }
        })
        .await;
        fx.client.connect().await.unwrap();
        let _ = next(&mut fx).await;
        if from_details {
            fx.server
                .set_queue(vec![details_reply(o, vec![executed, rejected])]);
        }
        let status = fx
            .client
            .generate_mass_status(Some(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            startup_fill_ids(&status),
            if from_details {
                vec![TradeId::from("9002")]
            } else {
                vec![]
            }
        );
        finish_next_comparison(&fx).await;
        catch_up_cut(&fx, &Venue_::default(), vec![]).await;
        catch_up_wait(|| fx.server.count(P::ProtoOaOrderListReq as u32) > 0).await;
        let pages = fx
            .server
            .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
        assert!(
            pages.last().unwrap().from_timestamp.unwrap() < start_ms - 45_000,
            "details route: {from_details}"
        );
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn correction3_startup_keeps_the_deals_of_a_filled_order_without_executed_volume() {
    let mut o = recent_order(501, "filled");
    o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    o.executed_volume = None;
    let mut fx = fixture(Venue_ {
        orders: vec![o.clone()],
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.set_queue(vec![details_reply(
        o,
        vec![recent_deal(9001, ProtoOaDealStatus::Filled)],
    )]);
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(startup_fill_ids(&status), vec![TradeId::from("9001")]);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction3_live_drops_a_deal_of_a_startup_that_finished_while_the_pump_waits() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    // A live fill report keeps the pump waiting for its comparison snapshot.
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_secs(2))];
    let mut other = recent_order(500, "other");
    other.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    other.executed_volume = Some(100_000);
    let mut other_deal = recent_deal(8001, ProtoOaDealStatus::Filled);
    other_deal.order_id = 500;
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(other),
        None,
        Some(other_deal),
    ));
    assert!(matches!(
        next(&mut fx).await,
        ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
    ));
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 1).await;
    fx.server.script.lock().unwrap().delay.clear();
    let d = recent_deal(9001, ProtoOaDealStatus::Filled);
    fx.server.set_replace(venue_script(&Venue_ {
        deals: vec![d.clone()],
        ..Default::default()
    }));
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(startup_fill_ids(&status), vec![TradeId::from("9001")]);
    let mut o = recent_order(501, "external");
    o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    o.executed_volume = Some(100_000);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(o),
        None,
        Some(d),
    ));
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

// T11a1 fourth correction: deals that do not explain their position are left to the snapshot.
fn opening_of(id: i64, order: i64, volume: i64) -> ProtoOaDeal {
    let mut d = recent_deal(id, ProtoOaDealStatus::Filled);
    d.order_id = order;
    d.volume = volume;
    d.filled_volume = volume;
    d
}

fn closing_of(id: i64, order: i64, volume: i64) -> ProtoOaDeal {
    let mut d = opening_of(id, order, volume);
    d.trade_side = ProtoOaTradeSide::Sell as i32;
    d.close_position_detail = Some(ProtoOaClosePositionDetail::default());
    d
}

/// Runs the startup over `venue` and its comparison; returns the handed-over deal ids, sorted.
async fn correction4_startup(
    venue: Venue_,
    state: tickbrew_ctrader_adapter::AccountLinkState,
) -> (
    Fx,
    nautilus_model::reports::ExecutionMassStatus,
    Vec<String>,
) {
    let mut fx = fixture(venue).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    let status = fx
        .client
        .generate_mass_status(Some(1))
        .await
        .unwrap()
        .unwrap();
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), state);
    let mut ids: Vec<_> = startup_fill_ids(&status)
        .iter()
        .map(ToString::to_string)
        .collect();
    ids.sort();
    (fx, status, ids)
}

async fn correction4_case(
    netted: bool,
    positions: Vec<ProtoOaPosition>,
    deals: Vec<ProtoOaDeal>,
    handed_over: &[&str],
) {
    let reports = positions
        .iter()
        .filter(|p| p.position_status == ProtoOaPositionStatus::PositionStatusOpen as i32)
        .count();
    let (mut fx, status, ids) = correction4_startup(
        Venue_ {
            account_type: Some(if netted {
                ProtoOaAccountType::Netted
            } else {
                ProtoOaAccountType::Hedged
            }),
            positions,
            deals,
            ..Default::default()
        },
        tickbrew_ctrader_adapter::AccountLinkState::Current,
    )
    .await;
    assert_eq!(ids, handed_over);
    let open: Vec<_> = status
        .position_reports()
        .values()
        .flatten()
        .filter(|p| p.quantity != Quantity::from("0"))
        .cloned()
        .collect();
    assert_eq!(open.len(), reports);
    assert_no_trading_on_the_wire(&fx.server);
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction4_hedged_close_without_its_opening_is_left_out() {
    correction4_case(false, vec![], vec![closing_of(9002, 501, 100_000)], &[]).await;
}

#[tokio::test]
async fn correction4_hedged_add_and_close_without_the_opening_are_left_out() {
    let mut close = closing_of(9002, 501, 200_000);
    close.execution_timestamp += 1;
    correction4_case(
        false,
        vec![],
        vec![opening_of(9001, 500, 100_000), close],
        &[],
    )
    .await;
}

#[tokio::test]
async fn correction4_hedged_partial_close_of_an_open_position_leaves_the_snapshot_alone() {
    correction4_case(
        false,
        vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)],
        vec![closing_of(9002, 501, 50_000)],
        &[],
    )
    .await;
}

#[tokio::test]
async fn correction4_hedged_left_out_position_does_not_take_another_with_it() {
    let mut other = opening_of(9003, 502, 100_000);
    other.position_id = 702;
    correction4_case(
        false,
        vec![recent_position(702, 100_000, ProtoOaTradeSide::Buy, 1.1)],
        vec![closing_of(9002, 501, 100_000), other],
        &["9003"],
    )
    .await;
}

#[tokio::test]
async fn correction4_hedged_round_trip_inside_the_window_is_handed_over() {
    let open = opening_of(9002, 500, 100_000);
    let mut close = closing_of(9001, 501, 100_000);
    // The same millisecond, and the close has the lower deal id.
    close.execution_timestamp = open.execution_timestamp;
    correction4_case(false, vec![], vec![close, open], &["9001", "9002"]).await;
}

#[tokio::test]
async fn correction4_netted_close_without_an_open_position_is_left_out() {
    correction4_case(true, vec![], vec![closing_of(9002, 501, 100_000)], &[]).await;
}

#[tokio::test]
async fn correction4_netted_position_reported_closed_does_not_count() {
    let mut closed = recent_position(701, 100_000, ProtoOaTradeSide::Buy, 1.1);
    closed.position_status = ProtoOaPositionStatus::PositionStatusClosed as i32;
    correction4_case(
        true,
        vec![closed],
        vec![closing_of(9002, 501, 100_000)],
        &[],
    )
    .await;
}

#[tokio::test]
async fn correction4_netted_close_of_an_open_position_is_handed_over() {
    correction4_case(
        true,
        vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)],
        vec![closing_of(9002, 501, 50_000)],
        &["9002"],
    )
    .await;
}

#[tokio::test]
async fn correction4_netted_round_trip_without_an_open_position_is_handed_over() {
    let mut close = closing_of(9002, 501, 100_000);
    close.execution_timestamp += 1;
    correction4_case(
        true,
        vec![],
        vec![opening_of(9001, 500, 100_000), close],
        &["9001", "9002"],
    )
    .await;
}

#[tokio::test]
async fn correction4_left_out_deal_of_an_open_order_is_incomplete() {
    let mut o = recent_order(501, "partial");
    o.executed_volume = Some(50_000);
    o.trade_data.volume = 100_000;
    o.trade_data.trade_side = ProtoOaTradeSide::Sell as i32;
    o.position_id = Some(701);
    let (mut fx, status, ids) = correction4_startup(
        Venue_ {
            orders: vec![o],
            positions: vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)],
            deals: vec![closing_of(9002, 501, 50_000)],
            ..Default::default()
        },
        tickbrew_ctrader_adapter::AccountLinkState::Incomplete,
    )
    .await;
    assert!(ids.is_empty());
    assert_eq!(
        status.order_reports()[&VenueOrderId::from("501")].filled_qty,
        Quantity::from("500")
    );
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

async fn correction4_reconnect_case(netted: bool, order_known: bool) {
    let account_type = Some(if netted {
        ProtoOaAccountType::Netted
    } else {
        ProtoOaAccountType::Hedged
    });
    let mut d = closing_of(9002, 501, 100_000);
    // The venue clock is ahead: the left-out deal is the newest thing the startup read.
    d.execution_timestamp += 30_000;
    let venue = Venue_ {
        account_type,
        deals: vec![d.clone()],
        ..Default::default()
    };
    let (mut fx, _, ids) = correction4_startup(
        venue.clone(),
        tickbrew_ctrader_adapter::AccountLinkState::Current,
    )
    .await;
    assert!(ids.is_empty());
    let mut history = vec![];
    if order_known {
        let mut o = recent_order(501, "external");
        o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        o.executed_volume = Some(100_000);
        history.push(o);
    } else {
        fx.server.set_queue(vec![reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                error_code: "ORDER_NOT_FOUND".into(),
                ..Default::default()
            },
        )]);
    }
    catch_up_cut(&fx, &venue, history).await;
    finish_next_comparison(&fx).await;
    assert_eq!(
        fx.config.catch_up.state(),
        tickbrew_ctrader_adapter::AccountLinkState::Current
    );
    // A settled deal alone is no reason to ask for its order.
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 0);
    let pages = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(
        pages.last().unwrap().from_timestamp.unwrap(),
        d.execution_timestamp - 60_000
    );
    assert_no_trading_on_the_wire(&fx.server);
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction4_reconnect_does_not_hand_over_a_left_out_deal() {
    for netted in [false, true] {
        correction4_reconnect_case(netted, true).await;
    }
}

#[tokio::test]
async fn correction4_reconnect_does_not_need_the_order_of_a_left_out_deal() {
    for netted in [false, true] {
        correction4_reconnect_case(netted, false).await;
    }
}

#[tokio::test]
async fn correction4_live_event_of_a_left_out_deal_is_dropped() {
    let d = closing_of(9002, 501, 100_000);
    let (mut fx, _, ids) = correction4_startup(
        Venue_ {
            deals: vec![d.clone()],
            ..Default::default()
        },
        tickbrew_ctrader_adapter::AccountLinkState::Current,
    )
    .await;
    assert!(ids.is_empty());
    let mut o = recent_order(501, "external");
    o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    o.executed_volume = Some(100_000);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(o),
        None,
        Some(d),
    ));
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction4_comparison_after_a_fill_never_turns_incomplete_into_current() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.script.lock().unwrap().delay =
        vec![(P::ProtoOaReconcileReq as u32, Duration::from_millis(500))];
    let fill = |fx: &Fx, order: i64| {
        let mut o = recent_order(order, "external");
        o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        o.executed_volume = Some(100_000);
        fx.server.push(execution_event(
            ProtoOaExecutionType::OrderFilled,
            Some(o),
            None,
            Some(opening_of(order + 8_000, order, 100_000)),
        ));
    };
    let reads = || P::ProtoOaReconcileReq as u32;
    fill(&fx, 501);
    let _ = next(&mut fx).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 1).await;
    // Arrives while the first snapshot is read: asks for another.
    fill(&fx, 502);
    let _ = next(&mut fx).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap().generation;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 2).await;
    fill(&fx, 503);
    let _ = next(&mut fx).await;
    fx.config.catch_up.finish_comparison(first, false);
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    // The third fill asked for one more, which does not run while not current.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fx.server.count(reads()), 2);
    assert!(fx.config.catch_up.comparison().is_none());
    fx.client.disconnect().await.unwrap();
}

/// A fill of TickBrew's own tracked order, dated now, that adds to position 701.
fn tracked_fill(mut filled: ProtoOaOrder, deal_id: i64) -> ProtoMessage {
    filled.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    filled.executed_volume = Some(100_000);
    let mut fill = recent_deal(deal_id, ProtoOaDealStatus::Filled);
    fill.order_id = filled.order_id;
    fill.position_id = 701;
    execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(filled),
        None,
        Some(fill),
    )
}

/// Sends a market order of TickBrew's and returns the venue's record of it.
async fn accepted_on_701(fx: &mut Fx) -> ProtoOaOrder {
    let order = market_order();
    let mut venue = venue_order(501, order.client_order_id(), ProtoOaOrderType::Market);
    venue.position_id = Some(701);
    // Its date moves the point the account is known to be complete at.
    venue.trade_data.open_timestamp = Some(present_ms());
    venue.utc_last_update_timestamp = Some(present_ms());
    fx.server.set_queue(vec![answer(
        P::ProtoOaNewOrderReq,
        ProtoOaExecutionType::OrderAccepted,
        venue.clone(),
    )]);
    fx.submit(submit_cmd(&order)).unwrap();
    assert!(matches!(order_event(fx).await, OrderEventAny::Submitted(_)));
    assert!(matches!(order_event(fx).await, OrderEventAny::Accepted(_)));
    venue
}

/// The node left position 701 out of `first`, so it agrees there; the comparison that follows must
/// see the position again, and finds the difference.
async fn difference_found_by_the_next_comparison(fx: &Fx, first: u64) {
    agree_on(fx, first);
    difference_in_the_comparison_after(fx, first).await;
}

fn agree_on(fx: &Fx, generation: u64) {
    assert_eq!(
        fx.config.catch_up.finish_comparison(generation, true),
        Some(tickbrew_ctrader_adapter::AccountLinkState::Current)
    );
}

async fn difference_in_the_comparison_after(fx: &Fx, first: u64) {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    catch_up_wait(|| {
        fx.config
            .catch_up
            .comparison()
            .is_some_and(|c| c.generation > first)
    })
    .await;
    let next = fx.config.catch_up.comparison().unwrap();
    assert!(next.touched_positions.is_empty(), "{next:?}");
    assert!(next.touched_symbols.is_empty(), "{next:?}");
    assert_eq!(
        fx.config.catch_up.finish_comparison(next.generation, false),
        Some(State::Incomplete)
    );
    // A verdict already given, or superseded, is no verdict.
    assert_eq!(
        fx.config.catch_up.finish_comparison(next.generation, true),
        None
    );
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
}

/// Another's fill that adds to position 701: it asks for a comparison.
fn external_fill() -> ProtoMessage {
    let mut other = recent_order(502, "external");
    other.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    other.executed_volume = Some(100_000);
    execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(other),
        None,
        Some(opening_of(8_502, 502, 100_000)),
    )
}

/// Answers the last reconcile request, which the silenced server left open, with an empty account.
fn release_snapshot(fx: &Fx) {
    release_snapshot_with(fx, vec![]);
}

fn release_snapshot_with(fx: &Fx, position: Vec<ProtoOaPosition>) {
    let id = fx
        .server
        .log
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|(_, m)| m.payload_type == P::ProtoOaReconcileReq as u32)
        .expect("no reconcile request to answer")
        .1
        .client_msg_id
        .clone();
    let snapshot = ProtoOaReconcileRes {
        ctid_trader_account_id: 1,
        position,
        ..Default::default()
    };
    fx.server
        .push(wrap(P::ProtoOaReconcileRes as u32, &snapshot, id));
}

/// Pushes an execution event and waits until the session has handed it to its subscribers, the
/// pump among them.
async fn push_and_see(fx: &Fx, event: ProtoMessage) {
    let mut events = fx.config.session.subscribe_events();
    fx.server.push(event);
    tokio::time::timeout(WAIT, async {
        while !matches!(
            events.recv().await.unwrap(),
            tickbrew_ctrader::session::SessionEvent::Execution(_)
        ) {}
    })
    .await
    .expect("the event did not reach the session's subscribers");
}

/// A fill on symbol 99, which is not configured.
fn unconfigured_fill() -> ProtoMessage {
    let mut order = recent_order(599, "other-symbol");
    order.trade_data.symbol_id = 99;
    order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    order.executed_volume = Some(100_000);
    order.position_id = Some(799);
    let mut position = recent_position(799, 100_000, ProtoOaTradeSide::Buy, 1.1);
    position.trade_data.symbol_id = 99;
    let mut fill = recent_deal(9_099, ProtoOaDealStatus::Filled);
    fill.order_id = 599;
    fill.position_id = 799;
    fill.symbol_id = 99;
    execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(order),
        Some(position),
        Some(fill),
    )
}

/// Nothing is delivered for it; the drop counter shows that the pump processed it.
async fn drop_of_unconfigured_fill(fx: &Fx) {
    let before = fx.client.stats().events_dropped;
    fx.server.push(unconfigured_fill());
    catch_up_wait(|| fx.client.stats().events_dropped > before).await;
}

/// `generation` stays the pending comparison, it touched nothing, and no snapshot is asked for.
async fn assert_no_other_comparison(fx: &mut Fx, generation: u64, reads: usize) {
    no_event(fx).await;
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), reads);
    let pending = fx.config.catch_up.comparison().unwrap();
    assert_eq!(pending.generation, generation, "{pending:?}");
    assert!(pending.touched_positions.is_empty(), "{pending:?}");
    assert!(pending.touched_symbols.is_empty(), "{pending:?}");
}

// S13: records of symbols that are not configured are out of scope, so their fills do not restart
// the node's two seconds for a real difference.
#[tokio::test]
async fn catch_up_unconfigured_fill_leaves_a_pending_comparison_alone() {
    let mut fx = connected().await;
    fx.server.push(external_fill());
    let _ = next(&mut fx).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap().generation;
    let reads = fx.server.count(P::ProtoOaReconcileReq as u32);
    drop_of_unconfigured_fill(&fx).await;
    assert_no_other_comparison(&mut fx, first, reads).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_unconfigured_fill_while_a_comparison_is_read_asks_for_no_other() {
    let mut fx = connected().await;
    fx.server.set_silent(vec![P::ProtoOaReconcileReq as u32]);
    fx.server.push(external_fill());
    let _ = next(&mut fx).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 1).await;
    drop_of_unconfigured_fill(&fx).await;
    release_snapshot(&fx);
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap().generation;
    assert_no_other_comparison(&mut fx, first, 1).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_unconfigured_fill_held_during_the_reads_asks_for_no_other_comparison() {
    let mut fx = connected().await;
    fx.config.catch_up.attach_node();
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    let mut orders = None;
    catch_up_wait(|| {
        orders = fx.config.catch_up.take_order_request();
        orders.is_some()
    })
    .await;
    // The read waits for the node, so the fill can only be held.
    let dropped = fx.client.stats().events_dropped;
    push_and_see(&fx, unconfigured_fill()).await;
    orders.unwrap().send(vec![]).unwrap();
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap();
    assert!(first.touched_positions.is_empty(), "{first:?}");
    assert!(first.touched_symbols.is_empty(), "{first:?}");
    // The held fill was processed before the comparison was posted.
    assert!(fx.client.stats().events_dropped > dropped);
    let reads = fx.server.count(P::ProtoOaReconcileReq as u32);
    agree_on(&fx, first.generation);
    no_event(&mut fx).await;
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), reads);
    assert!(fx.config.catch_up.comparison().is_none());
    fx.client.disconnect().await.unwrap();
}

// S13: what a tracked order's fill leaves out of a comparison is compared again.
#[tokio::test]
async fn catch_up_tracked_fill_while_a_comparison_is_read_asks_for_another() {
    let mut fx = connected().await;
    let venue = accepted_on_701(&mut fx).await;
    // From here the test answers each snapshot, so the order of the steps does not depend on time.
    fx.server.set_silent(vec![P::ProtoOaReconcileReq as u32]);
    // Another's fill starts a comparison.
    fx.server.push(external_fill());
    let _ = next(&mut fx).await;
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 1).await;
    fx.server.push(tracked_fill(venue, 9001));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Filled(_)
    ));
    release_snapshot(&fx);
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap();
    assert!(first.touched_positions.contains(&701), "{first:?}");
    catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 2).await;
    agree_on(&fx, first.generation);
    release_snapshot(&fx);
    difference_in_the_comparison_after(&fx, first.generation).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn catch_up_tracked_fill_on_a_pending_comparison_asks_for_another_once_current() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = connected().await;
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap().generation;
    let venue = accepted_on_701(&mut fx).await;
    let reads = fx.server.count(P::ProtoOaReconcileReq as u32);
    fx.server.push(tracked_fill(venue, 9001));
    assert!(matches!(
        order_event(&mut fx).await,
        OrderEventAny::Filled(_)
    ));
    // Nothing more is read while the account is still catching up.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), reads);
    assert_eq!(fx.config.catch_up.state(), State::CatchingUp);
    difference_found_by_the_next_comparison(&fx, first).await;
    assert_eq!(fx.server.count(P::ProtoOaReconcileReq as u32), reads + 1);
    fx.client.disconnect().await.unwrap();
}

// S13: a fill held during the catch-up's own reads is left out of its comparison, so another follows.
#[tokio::test]
async fn catch_up_tracked_fill_held_during_the_reads_asks_for_another_comparison() {
    let mut fx = connected().await;
    let venue = accepted_on_701(&mut fx).await;
    fx.config.catch_up.attach_node();
    catch_up_cut(&fx, &Venue_::default(), vec![venue.clone()]).await;
    let mut orders = None;
    catch_up_wait(|| {
        orders = fx.config.catch_up.take_order_request();
        orders.is_some()
    })
    .await;
    // The read waits for the node, so the fill can only be held.
    push_and_see(&fx, tracked_fill(venue, 9001)).await;
    assert!(fx.config.catch_up.comparison().is_none());
    orders.unwrap().send(vec![]).unwrap();
    // The hand-over's report of the order comes first.
    while !matches!(
        next(&mut fx).await,
        ExecutionEvent::Order(OrderEventAny::Filled(_))
    ) {}
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let first = fx.config.catch_up.comparison().unwrap();
    assert!(first.touched_positions.contains(&701), "{first:?}");
    difference_found_by_the_next_comparison(&fx, first.generation).await;
    fx.client.disconnect().await.unwrap();
}

// T11a1 sixth correction.

/// Open order 501 and a deal of it that the startup leaves out: older than its window, or a close
/// whose opening it never read.
fn left_out_venue(unexplained: bool) -> (Venue_, ProtoOaOrder, Vec<ProtoOaDeal>) {
    let mut o = partial_order();
    let mut venue = Venue_::default();
    let mut details = vec![pre_window_deal()];
    if unexplained {
        o = recent_order(501, "partial");
        o.executed_volume = Some(50_000);
        o.trade_data.volume = 100_000;
        o.trade_data.trade_side = ProtoOaTradeSide::Sell as i32;
        o.position_id = Some(701);
        venue.positions = vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)];
        venue.deals = vec![closing_of(9002, 501, 50_000)];
        details = vec![];
    }
    venue.orders = vec![o.clone()];
    (venue, o, details)
}

async fn left_out_stays_incomplete_after_a_catch_up(unexplained: bool, ended: bool) {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let (venue, o, details) = left_out_venue(unexplained);
    let mut fx = fixture(venue.clone()).await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    if !details.is_empty() {
        fx.server.set_queue(vec![details_reply(o.clone(), details)]);
    }
    fx.client.generate_mass_status(Some(1)).await.unwrap();
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    // By the time of an ended case, the venue no longer lists anything of the order.
    let (venue, history) = if ended {
        (Venue_::default(), vec![])
    } else {
        (venue, vec![o])
    };
    catch_up_cut(&fx, &venue, history).await;
    catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
    let c = fx.config.catch_up.comparison().unwrap();
    assert_eq!(
        fx.config.catch_up.finish_comparison(c.generation, true),
        Some(State::Incomplete)
    );
    assert_no_trading_on_the_wire(&fx.server);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction6_unexplained_deal_of_an_open_order_stays_incomplete_after_a_catch_up() {
    left_out_stays_incomplete_after_a_catch_up(true, false).await;
}

#[tokio::test]
async fn correction6_unexplained_deal_of_an_order_since_ended_stays_incomplete() {
    left_out_stays_incomplete_after_a_catch_up(true, true).await;
}

#[tokio::test]
async fn correction6_pre_window_deal_of_an_order_since_ended_stays_incomplete() {
    left_out_stays_incomplete_after_a_catch_up(false, true).await;
}

#[tokio::test]
async fn correction6_startup_that_finishes_during_a_catch_up_is_not_cleared_by_it() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    for unexplained in [false, true] {
        let (venue, o, details) = left_out_venue(unexplained);
        let mut fx = fixture(Venue_::default()).await;
        fx.config.catch_up.attach_node();
        fx.client.connect().await.unwrap();
        let _ = next(&mut fx).await;
        catch_up_cut(&fx, &Venue_::default(), vec![]).await;
        let mut orders = None;
        catch_up_wait(|| {
            orders = fx.config.catch_up.take_order_request();
            orders.is_some()
        })
        .await;
        // The catch-up has read the venue and waits for the node; the startup runs meanwhile.
        fx.server.set_replace(venue_script(&venue));
        if !details.is_empty() {
            fx.server.set_queue(vec![details_reply(o, details)]);
        }
        fx.client.generate_mass_status(Some(1)).await.unwrap();
        orders.unwrap().send(vec![]).unwrap();
        catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
        let c = fx.config.catch_up.comparison().unwrap();
        assert_eq!(
            fx.config.catch_up.finish_comparison(c.generation, true),
            Some(State::Incomplete),
            "unexplained: {unexplained}"
        );
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn correction6_the_next_catch_up_that_agrees_clears_a_catch_ups_own_failure() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = connected().await;
    let mut broken = recent_order(502, "broken");
    broken.order_type = ProtoOaOrderType::StopLimit as i32;
    broken.limit_price = None;
    catch_up_cut(&fx, &Venue_::default(), vec![broken]).await;
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Incomplete);
    catch_up_cut(&fx, &Venue_::default(), vec![]).await;
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Current);
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction6_netted_deal_with_an_unknown_side_is_reported_and_counts_as_neither_side() {
    let mut close = closing_of(9002, 501, 100_000);
    close.execution_timestamp += 1;
    let mut unknown = opening_of(9003, 502, 100_000);
    unknown.trade_side = 0;
    // Beside a round trip, and alone.
    for (deals, handed_over) in [
        (
            vec![opening_of(9001, 500, 100_000), close, unknown.clone()],
            vec!["9001", "9002"],
        ),
        (vec![unknown], vec![]),
    ] {
        let (mut fx, _, ids) = correction4_startup(
            Venue_ {
                account_type: Some(ProtoOaAccountType::Netted),
                deals,
                ..Default::default()
            },
            tickbrew_ctrader_adapter::AccountLinkState::Current,
        )
        .await;
        assert_eq!(ids, handed_over);
        assert_eq!(fx.client.stats().reports_dropped, 1);
        no_event(&mut fx).await;
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn correction6_hedged_opening_with_an_unknown_side_explains_no_close() {
    let mut opening = opening_of(9001, 500, 100_000);
    opening.trade_side = 0;
    let mut close = closing_of(9002, 501, 100_000);
    close.execution_timestamp += 1;
    let (mut fx, _, ids) = correction4_startup(
        Venue_ {
            deals: vec![opening, close],
            ..Default::default()
        },
        tickbrew_ctrader_adapter::AccountLinkState::Current,
    )
    .await;
    assert!(ids.is_empty(), "{ids:?}");
    assert_eq!(fx.client.stats().reports_dropped, 1);
    no_event(&mut fx).await;
    fx.client.disconnect().await.unwrap();
}

#[tokio::test]
async fn correction6_a_delivered_deal_asks_for_its_order_only_when_the_node_holds_it() {
    use tickbrew_ctrader_adapter::AccountLinkState as State;
    let mut fx = connected().await;
    let mut o = recent_order(501, "external");
    o.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
    o.executed_volume = Some(100_000);
    let d = recent_deal(9001, ProtoOaDealStatus::Filled);
    fx.server.push(execution_event(
        ProtoOaExecutionType::OrderFilled,
        Some(o),
        None,
        Some(d.clone()),
    ));
    let _ = next(&mut fx).await;
    finish_next_comparison(&fx).await;
    let venue = Venue_ {
        deals: vec![d],
        ..Default::default()
    };
    let not_found = || {
        reply(
            P::ProtoOaOrderDetailsReq,
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                error_code: "ORDER_NOT_FOUND".into(),
                ..Default::default()
            },
        )
    };
    fx.server.set_queue(vec![not_found()]);
    catch_up_cut(&fx, &venue, vec![]).await;
    finish_next_comparison(&fx).await;
    assert_eq!(fx.config.catch_up.state(), State::Current);
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 0);

    fx.config.catch_up.attach_node();
    catch_up_cut(&fx, &venue, vec![]).await;
    answer_open_orders(&fx).await;
    finish_next_comparison(&fx).await;
    assert_eq!(fx.server.count(P::ProtoOaOrderDetailsReq as u32), 1);
    fx.client.disconnect().await.unwrap();
}

// S13: the event is newer than a snapshot that was being read when it arrived.
#[tokio::test]
async fn correction6_a_comparison_snapshot_keeps_the_price_of_a_position_dealt_meanwhile() {
    for closed in [false, true] {
        let mut fx = connected().await;
        fx.server.set_silent(vec![P::ProtoOaReconcileReq as u32]);
        fx.server.push(external_fill());
        let _ = next(&mut fx).await;
        catch_up_wait(|| fx.server.count(P::ProtoOaReconcileReq as u32) == 1).await;
        let mut order = recent_order(503, "external");
        order.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        order.executed_volume = Some(100_000);
        let mut newer = recent_position(701, 200_000, ProtoOaTradeSide::Buy, 1.2);
        if closed {
            newer.position_status = ProtoOaPositionStatus::PositionStatusClosed as i32;
        }
        fx.server.push(execution_event(
            ProtoOaExecutionType::OrderFilled,
            Some(order),
            Some(newer),
            Some(opening_of(8_503, 503, 100_000)),
        ));
        assert!(matches!(
            next(&mut fx).await,
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
        ));
        let price = (!closed).then(|| "1.2".to_string());
        let read_price = |id: &str| fx.config.owners.venue_avg_px_open(&PositionId::from(id));
        assert_eq!(read_price("701"), price, "closed: {closed}");
        // The older snapshot: 701 as before the fill, and a position no deal touched.
        let mut older = recent_position(701, 100_000, ProtoOaTradeSide::Buy, 1.1);
        older.trade_data.label = Some(ORDER_LABEL.into());
        let mut other = recent_position(702, 100_000, ProtoOaTradeSide::Buy, 1.3);
        other.trade_data.label = Some(ORDER_LABEL.into());
        release_snapshot_with(&fx, vec![older, other]);
        catch_up_wait(|| fx.config.catch_up.comparison().is_some()).await;
        assert_eq!(read_price("701"), price, "closed: {closed}");
        assert_eq!(read_price("702"), Some("1.3".into()));
        assert_eq!(position_owner(&fx, "701"), Some(true));
        assert_eq!(position_owner(&fx, "702"), Some(true));
        fx.client.disconnect().await.unwrap();
    }
}

#[tokio::test]
async fn correction6_the_startup_does_not_record_its_snapshot_again_over_a_newer_event() {
    let o = partial_order();
    let mut fx = fixture(Venue_ {
        orders: vec![o.clone()],
        positions: vec![recent_position(701, 50_000, ProtoOaTradeSide::Buy, 1.1)],
        ..Default::default()
    })
    .await;
    fx.client.connect().await.unwrap();
    let _ = next(&mut fx).await;
    fx.server.set_silent(vec![P::ProtoOaOrderDetailsReq as u32]);
    let (status, ()) = tokio::join!(fx.client.generate_mass_status(Some(1)), async {
        catch_up_wait(|| fx.server.count(P::ProtoOaOrderDetailsReq as u32) == 1).await;
        let mut other = recent_order(503, "external");
        other.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        other.executed_volume = Some(100_000);
        fx.server.push(execution_event(
            ProtoOaExecutionType::OrderFilled,
            Some(other),
            Some(recent_position(701, 150_000, ProtoOaTradeSide::Buy, 1.2)),
            Some(opening_of(8_503, 503, 100_000)),
        ));
        tokio::time::timeout(WAIT, fx.rx.recv()).await.unwrap();
        let id = fx
            .server
            .log
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(_, m)| m.payload_type == P::ProtoOaOrderDetailsReq as u32)
            .unwrap()
            .1
            .client_msg_id
            .clone();
        let details = ProtoOaOrderDetailsRes {
            ctid_trader_account_id: 1,
            order: o.clone(),
            deal: vec![pre_window_deal()],
            ..Default::default()
        };
        fx.server
            .push(wrap(P::ProtoOaOrderDetailsRes as u32, &details, id));
    });
    status.unwrap().unwrap();
    assert_eq!(
        fx.config.owners.venue_avg_px_open(&PositionId::from("701")),
        Some("1.2".into())
    );
    fx.client.disconnect().await.unwrap();
}
