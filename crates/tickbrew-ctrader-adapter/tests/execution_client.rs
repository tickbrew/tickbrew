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
    BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, GenerateFillReportsBuilder,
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
    AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TraderId, Venue,
    VenueOrderId,
};
use nautilus_model::orders::{Order, OrderAny, OrderList};
use nautilus_model::types::{Price, Quantity};
use rust_decimal::Decimal;
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{Session, SessionConfig};
use tickbrew_ctrader::testing::{P, Script, Server, creds, scratch, spawn};
use tickbrew_ctrader_adapter::{
    CtraderDataClientConfig, CtraderExecutionClient, CtraderExecutionClientConfig,
    CtraderExecutionClientFactory, TRADING_DISABLED, resolve_oms_type,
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
    let (tx, rx) = unbounded_channel::<ExecutionEvent>();
    replace_exec_event_sender(tx);
    let server = spawn(Script::default()).await;
    server.set_replace(venue_script(&v));
    let dir = scratch();
    let session = Session::connect(SessionConfig::new(server.url.clone(), 1), creds(&dir))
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

const TRADING_TYPES: [P; 5] = [
    P::ProtoOaNewOrderReq,
    P::ProtoOaAmendOrderReq,
    P::ProtoOaAmendPositionSltpReq,
    P::ProtoOaCancelOrderReq,
    P::ProtoOaClosePositionReq,
];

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
    // The deal window is the lookback: the last 60 minutes, in milliseconds.
    let req = fx
        .server
        .requests::<ProtoOaDealListReq>(P::ProtoOaDealListReq);
    assert_eq!(req.len(), 1);
    let (from, to) = (req[0].from_timestamp.unwrap(), req[0].to_timestamp.unwrap());
    assert_eq!(to - from, 60 * 60 * 1000);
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
    let clock = Rc::new(RefCell::new(VirtualClock::new()));
    let mut factory = OrderFactory::new(trader_id(), strategy_id(), None, None, clock, false, true);
    factory.market(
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

fn rejection_reason(e: &ExecutionEvent) -> String {
    match e {
        ExecutionEvent::Order(OrderEventAny::Rejected(r)) => r.reason.to_string(),
        ExecutionEvent::Order(OrderEventAny::ModifyRejected(r)) => r.reason.to_string(),
        ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => r.reason.to_string(),
        other => panic!("expected a rejection event, got {other:?}"),
    }
}

#[tokio::test]
async fn every_trading_method_is_refused_locally_with_its_rejection_event_and_sends_nothing() {
    let mut fx = fixture(Venue_::default()).await;
    fx.client.connect().await.unwrap();
    let ExecutionEvent::Account(_) = next(&mut fx).await else {
        panic!()
    };
    assert_eq!(
        TRADING_DISABLED,
        "trading is disabled for cTrader accounts in this slice"
    );
    let (cid, now) = (Some(client_id()), ts());
    let order = market_order();
    let coid = order.client_order_id();

    // submit_order
    let submit = SubmitOrder::new(
        trader_id(),
        cid,
        strategy_id(),
        eurusd(),
        coid,
        order.init_event().clone(),
        None,
        None,
        None,
        UUID4::new(),
        now,
        None,
    );
    fx.client.submit_order(submit).unwrap();
    match next(&mut fx).await {
        ExecutionEvent::Order(OrderEventAny::Rejected(r)) => {
            assert_eq!(
                (
                    r.client_order_id,
                    r.strategy_id,
                    r.instrument_id,
                    r.account_id,
                    r.trader_id
                ),
                (
                    coid,
                    strategy_id(),
                    eurusd(),
                    AccountId::from("CTRADER-1"),
                    trader_id()
                )
            );
            assert_eq!(r.reason.to_string(), TRADING_DISABLED);
        }
        other => panic!("expected OrderRejected, got {other:?}"),
    }

    // submit_order_list: one rejection per order.
    let (a, b) = (market_order(), market_order());
    let mut inits = vec![a.init_event().clone(), b.init_event().clone()];
    inits[1].client_order_id = ClientOrderId::from("O-second");
    let list = OrderList::new(
        nautilus_model::identifiers::OrderListId::from("OL-1"),
        eurusd(),
        strategy_id(),
        vec![inits[0].client_order_id, inits[1].client_order_id],
        now,
    );
    fx.client
        .submit_order_list(SubmitOrderList::new(
            trader_id(),
            cid,
            strategy_id(),
            list,
            inits,
            None,
            None,
            None,
            UUID4::new(),
            now,
            None,
        ))
        .unwrap();
    for expected in [a.client_order_id(), ClientOrderId::from("O-second")] {
        let ExecutionEvent::Order(OrderEventAny::Rejected(r)) = next(&mut fx).await else {
            panic!("expected OrderRejected")
        };
        assert_eq!(
            (r.client_order_id, r.reason.to_string()),
            (expected, TRADING_DISABLED.to_string())
        );
    }

    // modify_order, with the venue id the command carried
    let modify = ModifyOrder::new(
        trader_id(),
        cid,
        strategy_id(),
        eurusd(),
        coid,
        Some(VenueOrderId::from("501")),
        Some(Quantity::from("2000")),
        None,
        None,
        UUID4::new(),
        now,
        None,
        None,
    );
    let command_id = modify.command_id;
    fx.client.modify_order(modify.clone()).unwrap();
    match next(&mut fx).await {
        ExecutionEvent::Order(OrderEventAny::ModifyRejected(r)) => {
            assert_eq!(
                (r.client_order_id, r.venue_order_id, r.reason.to_string()),
                (
                    coid,
                    Some(VenueOrderId::from("501")),
                    TRADING_DISABLED.to_string()
                )
            );
            assert_eq!(r.causation_id, Some(command_id));
        }
        other => panic!("expected OrderModifyRejected, got {other:?}"),
    }
    // batch_modify_orders: one per modify
    fx.client
        .batch_modify_orders(BatchModifyOrders::new(
            trader_id(),
            cid,
            strategy_id(),
            eurusd(),
            vec![modify.clone(), modify],
            UUID4::new(),
            now,
            None,
            None,
        ))
        .unwrap();
    for _ in 0..2 {
        assert_eq!(rejection_reason(&next(&mut fx).await), TRADING_DISABLED);
    }

    // cancel_order and batch_cancel_orders
    let cancel = CancelOrder::new(
        trader_id(),
        cid,
        strategy_id(),
        eurusd(),
        coid,
        Some(VenueOrderId::from("501")),
        UUID4::new(),
        now,
        None,
        None,
    );
    fx.client.cancel_order(cancel.clone()).unwrap();
    match next(&mut fx).await {
        ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
            assert_eq!(
                (r.client_order_id, r.venue_order_id, r.reason.to_string()),
                (
                    coid,
                    Some(VenueOrderId::from("501")),
                    TRADING_DISABLED.to_string()
                )
            );
        }
        other => panic!("expected OrderCancelRejected, got {other:?}"),
    }
    fx.client
        .batch_cancel_orders(BatchCancelOrders::new(
            trader_id(),
            cid,
            strategy_id(),
            eurusd(),
            vec![cancel.clone(), cancel],
            UUID4::new(),
            now,
            None,
            None,
        ))
        .unwrap();
    for _ in 0..2 {
        assert_eq!(rejection_reason(&next(&mut fx).await), TRADING_DISABLED);
    }

    // cancel_all_orders rejects each open order of the cache for the strategy and instrument.
    let mut open = market_order();
    let events = OrderEventFactory::new(
        trader_id(),
        AccountId::from("CTRADER-1"),
        AccountType::Margin,
        None,
    );
    open.apply(events.generate_order_submitted(&open, now))
        .unwrap();
    open.apply(events.generate_order_accepted(&open, VenueOrderId::from("600"), now, now))
        .unwrap();
    fx.cache_rc
        .borrow_mut()
        .add_order(open.clone(), None, None, false)
        .unwrap();
    fx.client
        .cancel_all_orders(CancelAllOrders::new(
            trader_id(),
            cid,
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
        ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => assert_eq!(
            (r.client_order_id, r.reason.to_string()),
            (open.client_order_id(), TRADING_DISABLED.to_string())
        ),
        other => panic!("expected OrderCancelRejected, got {other:?}"),
    }
    no_event(&mut fx).await;

    // Nothing reached the venue, and nothing else was asked of the account after connecting.
    assert_no_trading_on_the_wire(&fx.server);
}

#[tokio::test]
async fn trading_is_refused_even_before_the_client_connected() {
    let mut fx = fixture(Venue_::default()).await;
    let order = market_order();
    fx.client
        .submit_order(SubmitOrder::new(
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
        ))
        .unwrap();
    assert_eq!(rejection_reason(&next(&mut fx).await), TRADING_DISABLED);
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
        ExecutionEvent::Order(OrderEventAny::CancelRejected(r)) => {
            assert_eq!(r.client_order_id, mine)
        }
        other => panic!("expected OrderCancelRejected, got {other:?}"),
    }
    no_event(&mut fx).await;
}
