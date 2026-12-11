//! Data client tests against the scripted local cTrader server.

use std::time::Duration;

use nautilus_common::clients::DataClient;
use nautilus_common::live::runner::set_data_event_sender;
use nautilus_common::messages::DataEvent;
use nautilus_common::messages::data::{SubscribeQuotes, UnsubscribeQuotes};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::data::{Data, QuoteTick};
use nautilus_model::identifiers::{ClientId, InstrumentId, Venue};
use nautilus_model::instruments::InstrumentAny;
use tickbrew_ctrader::framing::wrap;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::{Session, SessionConfig};
use tickbrew_ctrader::testing::{P, Script, Server, creds, scratch, spawn};
use tickbrew_ctrader_adapter::{CtraderDataClient, CtraderDataClientConfig};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

const WAIT: Duration = Duration::from_secs(5);

struct Fx {
    server: Server,
    client: CtraderDataClient,
    config: CtraderDataClientConfig,
    rx: UnboundedReceiver<DataEvent>,
    _dir: tempfile::TempDir,
}

fn light(id: i64, name: &str) -> ProtoOaLightSymbol {
    ProtoOaLightSymbol {
        symbol_id: id,
        symbol_name: Some(name.into()),
        base_asset_id: Some(10),
        quote_asset_id: Some(11),
        symbol_category_id: Some(20),
        description: Some(format!("{name} description")),
        ..Default::default()
    }
}

fn full(id: i64, digits: i32, step: i64, min: i64, lot: i64) -> ProtoOaSymbol {
    ProtoOaSymbol { symbol_id: id, digits, pip_position: 4, step_volume: Some(step), min_volume: Some(min), lot_size: Some(lot), ..Default::default() }
}

fn reply<M: prost::Message>(t: P, m: &M) -> (u32, ProtoMessage) {
    let req_type = match t {
        P::ProtoOaSymbolsListRes => P::ProtoOaSymbolsListReq,
        P::ProtoOaSymbolByIdRes => P::ProtoOaSymbolByIdReq,
        P::ProtoOaAssetListRes => P::ProtoOaAssetListReq,
        P::ProtoOaAssetClassListRes => P::ProtoOaAssetClassListReq,
        P::ProtoOaSymbolCategoryRes => P::ProtoOaSymbolCategoryReq,
        P::ProtoOaSubscribeSpotsRes => P::ProtoOaSubscribeSpotsReq,
        _ => unreachable!(),
    };
    (req_type as u32, wrap(t as u32, m, Some(String::new())))
}

fn venue_script(symbols: Vec<ProtoOaLightSymbol>, full: Vec<ProtoOaSymbol>) -> Vec<(u32, ProtoMessage)> {
    vec![
        reply(P::ProtoOaSymbolsListRes, &ProtoOaSymbolsListRes { ctid_trader_account_id: 1, symbol: symbols, ..Default::default() }),
        reply(P::ProtoOaSymbolByIdRes, &ProtoOaSymbolByIdRes { ctid_trader_account_id: 1, symbol: full, ..Default::default() }),
        reply(
            P::ProtoOaAssetListRes,
            &ProtoOaAssetListRes {
                ctid_trader_account_id: 1,
                asset: vec![
                    ProtoOaAsset { asset_id: 10, name: "EUR".into(), ..Default::default() },
                    ProtoOaAsset { asset_id: 11, name: "USD".into(), ..Default::default() },
                ],
                ..Default::default()
            },
        ),
        reply(
            P::ProtoOaAssetClassListRes,
            &ProtoOaAssetClassListRes { ctid_trader_account_id: 1, asset_class: vec![ProtoOaAssetClass { id: Some(30), name: Some("Forex".into()), ..Default::default() }], ..Default::default() },
        ),
        reply(
            P::ProtoOaSymbolCategoryRes,
            &ProtoOaSymbolCategoryListRes {
                ctid_trader_account_id: 1,
                symbol_category: vec![ProtoOaSymbolCategory { id: 20, asset_class_id: 30, name: "Majors".into(), ..Default::default() }],
                ..Default::default()
            },
        ),
        // No initial spot: tests push their own.
        reply(P::ProtoOaSubscribeSpotsRes, &ProtoOaSubscribeSpotsRes { ctid_trader_account_id: 1, ..Default::default() }),
    ]
}

async fn fixture_with(symbols: &[&str], light_symbols: Vec<ProtoOaLightSymbol>, fulls: Vec<ProtoOaSymbol>) -> Fx {
    let (tx, rx) = unbounded_channel::<DataEvent>();
    set_data_event_sender(tx);
    let server = spawn(Script::default()).await;
    server.set_replace(venue_script(light_symbols, fulls));
    let dir = scratch();
    let session = Session::connect(SessionConfig::new(server.url.clone(), 1), creds(&dir)).await.unwrap();
    let config = CtraderDataClientConfig::new(ClientId::new("CTRADER-1"), Venue::new("CTRADER-DEMO"), 1, symbols.iter().map(|s| (*s).into()).collect(), session);
    let client = CtraderDataClient::new(config.clone()).unwrap();
    Fx { server, client, config, rx, _dir: dir }
}

async fn fixture() -> Fx {
    fixture_with(&["EURUSD"], vec![light(1, "EURUSD"), light(2, "GBPUSD")], vec![full(1, 5, 100_000, 100_000, 10_000_000)]).await
}

fn eurusd() -> InstrumentId {
    InstrumentId::from("EURUSD.CTRADER-DEMO")
}

fn sub_cmd() -> SubscribeQuotes {
    SubscribeQuotes::new(eurusd(), Some(ClientId::new("CTRADER-1")), None, UUID4::new(), UnixNanos::default(), None, None)
}

async fn next(fx: &mut Fx) -> DataEvent {
    tokio::time::timeout(WAIT, fx.rx.recv()).await.expect("no data event in time").expect("channel closed")
}

async fn next_quote(fx: &mut Fx) -> QuoteTick {
    loop {
        if let DataEvent::Data(Data::Quote(q)) = next(fx).await {
            return q;
        }
    }
}

async fn no_event(fx: &mut Fx) {
    assert!(tokio::time::timeout(Duration::from_millis(300), fx.rx.recv()).await.is_err(), "unexpected data event");
}

async fn wait_for(mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "condition not reached in time");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn spot(id: i64, bid: Option<u64>, ask: Option<u64>, ts: Option<i64>) -> ProtoMessage {
    let e = ProtoOaSpotEvent { ctid_trader_account_id: 1, symbol_id: id, bid, ask, timestamp: ts, ..Default::default() };
    wrap(P::ProtoOaSpotEvent as u32, &e, None)
}

async fn connect_and_subscribe(fx: &mut Fx) {
    fx.client.connect().await.unwrap();
    assert!(matches!(next(fx).await, DataEvent::Data(Data::Instrument(_))), "the instrument is published first");
    fx.client.subscribe_quotes(sub_cmd()).unwrap();
    wait_for(|| fx.server.count(P::ProtoOaSubscribeSpotsReq as u32) == 1).await;
}

#[tokio::test]
async fn publishes_a_cfd_with_the_venue_metadata() {
    let mut fx = fixture().await;
    fx.client.connect().await.unwrap();
    let DataEvent::Data(Data::Instrument(published)) = next(&mut fx).await else { panic!("expected an instrument") };
    let InstrumentAny::Cfd(cfd) = *published else { panic!("expected a CFD") };
    assert_eq!(cfd.id, eurusd());
    assert_eq!(cfd.price_precision, 5);
    assert_eq!(cfd.price_increment.to_string(), "0.00001");
    assert_eq!(cfd.size_increment.to_string(), "1000");
    assert_eq!(cfd.min_quantity.unwrap().to_string(), "1000");
    assert_eq!(cfd.lot_size.unwrap().to_string(), "100000");
    assert_eq!(cfd.quote_currency.code.as_str(), "USD");
    // The catalog handle carries what the engine announces.
    let catalog = fx.config.catalog.lock().unwrap().clone();
    assert_eq!(catalog.len(), 1);
    assert_eq!(catalog[0].symbol, "EURUSD");
    assert_eq!(catalog[0].kind, "cfd");
    assert_eq!(catalog[0].description.as_deref(), Some("EURUSD description"));
    assert_eq!(catalog[0].attributes.get("asset_class").map(String::as_str), Some("Forex"));
    assert_eq!(catalog[0].attributes.get("category").map(String::as_str), Some("Majors"));
    assert_eq!(fx.client.instruments().len(), 1);
    assert!(fx.client.is_connected());
}

#[tokio::test]
async fn fractional_volumes_get_a_matching_size_precision() {
    let mut fx = fixture_with(&["EURUSD"], vec![light(1, "EURUSD")], vec![full(1, 3, 1, 1, 100_000)]).await;
    fx.client.connect().await.unwrap();
    let DataEvent::Data(Data::Instrument(published)) = next(&mut fx).await else { panic!() };
    let InstrumentAny::Cfd(cfd) = *published else { panic!() };
    assert_eq!(cfd.price_increment.to_string(), "0.001");
    assert_eq!(cfd.size_precision, 2);
    assert_eq!(cfd.size_increment.to_string(), "0.01");
    assert_eq!(cfd.min_quantity.unwrap().to_string(), "0.01");
    assert_eq!(cfd.lot_size.unwrap().to_string(), "1000.00");
}

#[tokio::test]
async fn an_unknown_symbol_fails_with_its_name() {
    let mut fx = fixture_with(&["EURUSD", "NOPE"], vec![light(1, "EURUSD")], vec![full(1, 5, 100_000, 100_000, 10_000_000)]).await;
    let err = fx.client.connect().await.unwrap_err().to_string();
    assert!(err.contains("NOPE"), "{err}");
    no_event(&mut fx).await;
    assert!(!fx.client.is_connected());
}

#[tokio::test]
async fn fields_the_venue_omits_are_not_invented() {
    let mut f = full(1, 5, 100_000, 100_000, 10_000_000);
    f.min_volume = None;
    f.lot_size = None;
    let mut l = light(1, "EURUSD");
    l.description = None;
    l.symbol_category_id = None;
    let mut fx = fixture_with(&["EURUSD"], vec![l], vec![f]).await;
    fx.client.connect().await.unwrap();
    let DataEvent::Data(Data::Instrument(published)) = next(&mut fx).await else { panic!() };
    let InstrumentAny::Cfd(cfd) = *published else { panic!() };
    assert!(cfd.min_quantity.is_none());
    assert!(cfd.lot_size.is_none());
    let catalog = fx.config.catalog.lock().unwrap().clone();
    assert!(catalog[0].description.is_none());
    assert!(catalog[0].attributes.is_empty());
}

#[tokio::test]
async fn a_spot_becomes_one_quote_with_decimal_prices_and_the_server_time() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    let before = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    fx.server.push(spot(1, Some(110_000), Some(110_020), Some(1_700_000_000_123)));
    let q = next_quote(&mut fx).await;
    assert_eq!(q.instrument_id, eurusd());
    assert_eq!(q.bid_price.to_string(), "1.10000");
    assert_eq!(q.ask_price.to_string(), "1.10020");
    assert_eq!(q.ts_event.as_u64(), 1_700_000_000_123_000_000);
    assert!(q.ts_init >= before, "ts_init comes from the NautilusTrader clock at receipt");
    // cTrader reports no sizes: zero at the instrument's size precision.
    assert_eq!(q.bid_size.to_string(), "0");
    assert_eq!(q.ask_size.to_string(), "0");
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().quotes_published, 1);
}

#[tokio::test]
async fn a_one_sided_spot_reuses_the_last_known_other_side_and_nothing_is_published_before_both() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    fx.server.push(spot(1, Some(110_000), None, Some(1_700_000_000_000)));
    no_event(&mut fx).await;
    fx.server.push(spot(1, None, Some(110_030), Some(1_700_000_000_001)));
    let q = next_quote(&mut fx).await;
    assert_eq!((q.bid_price.to_string(), q.ask_price.to_string()), ("1.10000".into(), "1.10030".into()));
    fx.server.push(spot(1, Some(110_010), None, Some(1_700_000_000_002)));
    let q = next_quote(&mut fx).await;
    assert_eq!((q.bid_price.to_string(), q.ask_price.to_string()), ("1.10010".into(), "1.10030".into()));
    assert_eq!(q.ts_event.as_u64(), 1_700_000_000_002_000_000);
}

#[tokio::test]
async fn zero_spread_is_valid() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    fx.server.push(spot(1, Some(110_000), Some(110_000), Some(1_700_000_000_000)));
    let q = next_quote(&mut fx).await;
    assert_eq!(q.bid_price, q.ask_price);
}

#[tokio::test]
async fn n_spots_become_n_quotes_in_order() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    for i in 0..200i64 {
        fx.server.push(spot(1, Some(110_000 + i as u64), Some(110_050 + i as u64), Some(1_700_000_000_000 + i)));
    }
    for i in 0..200i64 {
        let q = next_quote(&mut fx).await;
        assert_eq!(q.ts_event.as_u64(), (1_700_000_000_000 + i as u64) * 1_000_000, "tick {i} out of order or missing");
        assert_eq!(q.bid_price.to_string(), format!("1.{:05}", 10_000 + i), "tick {i} bid");
    }
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().quotes_published, 200);
}

#[tokio::test]
async fn a_spot_without_a_server_timestamp_is_counted_and_not_published() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    fx.server.push(spot(1, Some(110_000), Some(110_020), None));
    no_event(&mut fx).await;
    assert_eq!(fx.client.stats().spots_without_timestamp, 1);
    assert_eq!(fx.client.stats().quotes_published, 0);
}

#[tokio::test]
async fn spots_for_unsubscribed_symbols_are_ignored() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    fx.server.push(spot(2, Some(130_000), Some(130_020), Some(1_700_000_000_000)));
    no_event(&mut fx).await;
}

#[tokio::test]
async fn subscribe_and_unsubscribe_go_on_the_wire() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    let subs: Vec<ProtoOaSubscribeSpotsReq> = fx.server.requests(P::ProtoOaSubscribeSpotsReq);
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0].symbol_id, vec![1]);
    assert_eq!(subs[0].subscribe_to_spot_timestamp, Some(true));

    let unsub = UnsubscribeQuotes::new(eurusd(), Some(ClientId::new("CTRADER-1")), None, UUID4::new(), UnixNanos::default(), None, None);
    fx.client.unsubscribe_quotes(&unsub).unwrap();
    wait_for(|| fx.server.count(P::ProtoOaUnsubscribeSpotsReq as u32) == 1).await;
    let unsubs: Vec<ProtoOaUnsubscribeSpotsReq> = fx.server.requests(P::ProtoOaUnsubscribeSpotsReq);
    assert_eq!(unsubs[0].symbol_id, vec![1]);
    // After the unsubscribe no further spot becomes a quote.
    fx.server.push(spot(1, Some(110_000), Some(110_020), Some(1_700_000_000_000)));
    no_event(&mut fx).await;
}

#[tokio::test]
async fn subscribing_an_unknown_instrument_is_an_error_and_sends_nothing() {
    let mut fx = fixture().await;
    fx.client.connect().await.unwrap();
    next(&mut fx).await;
    let cmd = SubscribeQuotes::new(InstrumentId::from("GBPUSD.CTRADER-DEMO"), Some(ClientId::new("CTRADER-1")), None, UUID4::new(), UnixNanos::default(), None, None);
    assert!(fx.client.subscribe_quotes(cmd).is_err());
    no_event(&mut fx).await;
    assert_eq!(fx.server.count(P::ProtoOaSubscribeSpotsReq as u32), 0);
}

#[tokio::test]
async fn last_known_sides_are_cleared_when_the_connection_drops() {
    let mut fx = fixture().await;
    connect_and_subscribe(&mut fx).await;
    fx.server.push(spot(1, Some(110_000), Some(110_020), Some(1_700_000_000_000)));
    next_quote(&mut fx).await;

    fx.server.kick();
    wait_for(|| !fx.client.is_connected()).await;
    wait_for(|| fx.client.is_connected()).await;
    // The session re-subscribed on the new connection.
    wait_for(|| fx.server.count(P::ProtoOaSubscribeSpotsReq as u32) == 2).await;

    // An ask-only spot after the reconnect must not pair with the pre-disconnect bid.
    fx.server.push(spot(1, None, Some(120_000), Some(1_700_000_001_000)));
    no_event(&mut fx).await;
    fx.server.push(spot(1, Some(119_990), None, Some(1_700_000_001_001)));
    let q = next_quote(&mut fx).await;
    assert_eq!((q.bid_price.to_string(), q.ask_price.to_string()), ("1.19990".into(), "1.20000".into()));
}
