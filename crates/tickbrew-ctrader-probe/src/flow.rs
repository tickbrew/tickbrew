//! The probe flow of S5: handshake, accounts, trader, symbol, spots, reconcile, deals and the
//! optional far limit order sequence. Live accounts are listed as refused and never used.

use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rust_decimal::prelude::*;
use serde_json::json;
use tickbrew_ctrader::convert;
use tickbrew_ctrader::pb::*;

use crate::config::Credentials;
use crate::conn::{Conn, Exec, payload};
use crate::{ProbeError, ProbeError::Protocol};

pub const DEFAULT_URL: &str = "wss://demo.ctraderapi.com:5035";

#[derive(Debug, Clone)]
pub struct Options {
    pub url: String,
    pub account: Option<i64>,
    pub symbol: String,
    pub spot_window: Duration,
    pub trade: bool,
    /// Per-request timeout before an outcome is reported as unknown.
    pub timeout: Duration,
    pub heartbeat: Duration,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            url: DEFAULT_URL.into(),
            account: None,
            symbol: "EURUSD".into(),
            spot_window: Duration::from_secs(60),
            trade: false,
            timeout: Duration::from_secs(10),
            heartbeat: Duration::from_secs(10),
        }
    }
}

/// Final tally; `unknown` counts requests whose outcome stayed unknown.
#[derive(Debug, Default)]
pub struct Summary {
    pub unknown: usize,
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

macro_rules! call {
    ($c:expr, $name:literal, $ptype:ident, $req:expr, $res:ty) => {
        match $c.request($name, ProtoOaPayloadType::$ptype as u32, &$req).await? {
            Some(m) => Some(payload::<$res>(&m)?),
            None => None,
        }
    };
}

pub async fn run(opts: &Options, creds: &Credentials, out: &mut dyn Write) -> Result<Summary, ProbeError> {
    let mut c = Conn::connect(&opts.url, out, opts.timeout, opts.heartbeat).await?;
    let r = session(&mut c, opts, creds).await;
    let unknown = c.unknown;
    r.map(|()| Summary { unknown })
}

async fn session(c: &mut Conn<'_>, opts: &Options, creds: &Credentials) -> Result<(), ProbeError> {
    let auth = ProtoOaApplicationAuthReq {
        client_id: creds.client_id.expose().into(),
        client_secret: creds.client_secret.expose().into(),
        ..Default::default()
    };
    if call!(c, "ApplicationAuth", ProtoOaApplicationAuthReq, auth, ProtoOaApplicationAuthRes).is_none() {
        return Ok(());
    }
    c.emit(json!({"event":"application_authenticated"}))?;

    let list = ProtoOaGetAccountListByAccessTokenReq { access_token: creds.access_token.expose().into(), ..Default::default() };
    let Some(list) = call!(c, "AccountList", ProtoOaGetAccountsByAccessTokenReq, list, ProtoOaGetAccountListByAccessTokenRes) else {
        return Ok(());
    };
    let mut demo = Vec::new();
    for a in &list.ctid_trader_account {
        let live = a.is_live == Some(true);
        let ev = if live { "account_refused" } else { "account" };
        c.emit(json!({"event":ev,"ctidTraderAccountId":a.ctid_trader_account_id,"isLive":a.is_live,
            "broker":a.broker_title_short,"traderLogin":a.trader_login,
            "reason": live.then_some("live accounts are never used")}))?;
        if !live {
            demo.push(a);
        }
    }
    let Some(id) = opts.account else { return Ok(()) };
    let Some(acct) = demo.iter().find(|a| i64::try_from(a.ctid_trader_account_id) == Ok(id)) else {
        return Err(ProbeError::Refused(format!("account {id} is live or not in the token's account list")));
    };
    if opts.trade && acct.is_live != Some(false) {
        return Err(ProbeError::Refused("--trade needs an account the server reports as demo (isLive = false)".into()));
    }

    let req = ProtoOaAccountAuthReq { ctid_trader_account_id: id, access_token: creds.access_token.expose().into(), ..Default::default() };
    if call!(c, "AccountAuth", ProtoOaAccountAuthReq, req, ProtoOaAccountAuthRes).is_none() {
        return Ok(());
    }
    c.emit(json!({"event":"account_authenticated","ctidTraderAccountId":id}))?;

    let Some(t) = call!(c, "Trader", ProtoOaTraderReq, ProtoOaTraderReq { ctid_trader_account_id: id, ..Default::default() }, ProtoOaTraderRes) else {
        return Ok(());
    };
    let t = t.trader;
    let kind = match t.account_type {
        Some(1) => "NETTED",
        Some(2) => "SPREAD_BETTING",
        _ => "HEDGED",
    };
    let md = t.money_digits.unwrap_or(0);
    c.emit(json!({"event":"trader","accountType":kind,"depositAssetId":t.deposit_asset_id,"moneyDigits":md,
        "balance":convert::money_from_scaled(t.balance, md).map(|d| d.to_string())}))?;

    let Some(sym) = load_symbol(c, id, &opts.symbol).await? else { return Ok(()) };
    c.digits = u32::try_from(sym.digits).map_err(|_| Protocol("negative digits".into()))?;
    let cents = |v: Option<i64>| v.map(|v| convert::volume_from_cents(v).to_string());
    c.emit(json!({"event":"symbol","name":opts.symbol,"symbolId":sym.symbol_id,"digits":sym.digits,
        "lotSize":cents(sym.lot_size),"minVolume":cents(sym.min_volume),"stepVolume":cents(sym.step_volume),
        "maxVolume":cents(sym.max_volume)}))?;

    let sub = ProtoOaSubscribeSpotsReq { ctid_trader_account_id: id, symbol_id: vec![sym.symbol_id], subscribe_to_spot_timestamp: Some(true), ..Default::default() };
    if call!(c, "SubscribeSpots", ProtoOaSubscribeSpotsReq, sub, ProtoOaSubscribeSpotsRes).is_none() {
        return Ok(());
    }
    c.watch(opts.spot_window).await?;

    reconcile(c, id).await?;
    deals(c, id).await?;
    if opts.trade {
        trade(c, id, &sym).await?;
    }
    Ok(())
}

async fn load_symbol(c: &mut Conn<'_>, id: i64, name: &str) -> Result<Option<ProtoOaSymbol>, ProbeError> {
    let Some(l) = call!(c, "SymbolsList", ProtoOaSymbolsListReq, ProtoOaSymbolsListReq { ctid_trader_account_id: id, ..Default::default() }, ProtoOaSymbolsListRes) else {
        return Ok(None);
    };
    let light = l.symbol.iter().find(|s| s.symbol_name.as_deref().is_some_and(|n| n.eq_ignore_ascii_case(name)));
    let Some(light) = light else { return Err(ProbeError::Refused(format!("symbol {name} not found"))) };
    let req = ProtoOaSymbolByIdReq { ctid_trader_account_id: id, symbol_id: vec![light.symbol_id], ..Default::default() };
    let Some(r) = call!(c, "SymbolById", ProtoOaSymbolByIdReq, req, ProtoOaSymbolByIdRes) else { return Ok(None) };
    r.symbol.into_iter().next().map(Some).ok_or_else(|| Protocol("empty symbol response".into()))
}

async fn reconcile(c: &mut Conn<'_>, id: i64) -> Result<(), ProbeError> {
    let Some(r) = call!(c, "Reconcile", ProtoOaReconcileReq, ProtoOaReconcileReq { ctid_trader_account_id: id, ..Default::default() }, ProtoOaReconcileRes) else {
        return Ok(());
    };
    let d = c.digits;
    let orders: Vec<_> = r.order.iter().map(|o| json!({"orderId":o.order_id,"clientOrderId":o.client_order_id,
        "symbolId":o.trade_data.symbol_id,"volume":convert::volume_from_cents(o.trade_data.volume).to_string(),
        "limitPrice":o.limit_price.and_then(|p| convert::price_from_f64(p, d)).map(|p| p.to_string())})).collect();
    c.emit(json!({"event":"reconcile","positions":r.position.len(),"orders":orders}))
}

async fn deals(c: &mut Conn<'_>, id: i64) -> Result<(), ProbeError> {
    let now = now_ms();
    let req = ProtoOaDealListReq { ctid_trader_account_id: id, from_timestamp: Some(now - 7 * 86_400_000), to_timestamp: Some(now), max_rows: Some(1000), ..Default::default() };
    let Some(r) = call!(c, "DealList", ProtoOaDealListReq, req, ProtoOaDealListRes) else { return Ok(()) };
    let d = c.digits;
    for x in &r.deal {
        c.emit(json!({"event":"deal","dealId":x.deal_id,"orderId":x.order_id,"positionId":x.position_id,
            "symbolId":x.symbol_id,"volume":convert::volume_from_cents(x.volume).to_string(),
            "price":x.execution_price.and_then(|p| convert::price_from_f64(p, d)).map(|p| p.to_string()),
            "ts_ns":convert::ms_to_ns(x.execution_timestamp)}))?;
    }
    for x in r.deal.iter().take(20) {
        let req = ProtoOaDealOffsetListReq { ctid_trader_account_id: id, deal_id: x.deal_id, ..Default::default() };
        let Some(o) = call!(c, "DealOffsetList", ProtoOaDealOffsetListReq, req, ProtoOaDealOffsetListRes) else { continue };
        let f = |v: &[ProtoOaDealOffset]| v.iter().map(|o| json!({"dealId":o.deal_id,"volume":convert::volume_from_cents(o.volume).to_string()})).collect::<Vec<_>>();
        c.emit(json!({"event":"deal_offsets","dealId":x.deal_id,"offsetBy":f(&o.offset_by),"offsetting":f(&o.offsetting)}))?;
    }
    Ok(())
}

/// One minimum-volume LIMIT buy 10% below the bid, amended one tick lower, then cancelled.
/// Never a market order. Stops at the first failure or unknown outcome; nothing is resent.
async fn trade(c: &mut Conn<'_>, id: i64, sym: &ProtoOaSymbol) -> Result<(), ProbeError> {
    let d = c.digits;
    let (bid, _) = c.quote.ok_or_else(|| ProbeError::Refused("no spot received; cannot price the order".into()))?;
    let volume = sym.min_volume.ok_or_else(|| Protocol("symbol has no minimum volume".into()))?;
    let price = (bid * Decimal::new(9, 1)).round_dp_with_strategy(d, RoundingStrategy::ToZero);
    let tick = Decimal::new(1, d);
    let f = |p: Decimal| convert::price_to_f64(p, d).ok_or_else(|| Protocol("price not representable".into()));
    let new = ProtoOaNewOrderReq {
        ctid_trader_account_id: id,
        symbol_id: sym.symbol_id,
        order_type: ProtoOaOrderType::Limit as i32,
        trade_side: ProtoOaTradeSide::Buy as i32,
        volume,
        limit_price: Some(f(price)?),
        client_order_id: Some(format!("tbprobe-{}", now_ms())),
        ..Default::default()
    };
    let ptype = ProtoOaPayloadType::ProtoOaNewOrderReq as u32;
    let Exec::Got(ev) = c.order("NewOrder", ptype, &new, ProtoOaExecutionType::OrderAccepted).await? else { return Ok(()) };
    let order_id = ev.order.map(|o| o.order_id).ok_or_else(|| Protocol("accepted event without an order".into()))?;

    let amend = ProtoOaAmendOrderReq { ctid_trader_account_id: id, order_id, limit_price: Some(f(price - tick)?), ..Default::default() };
    let ptype = ProtoOaPayloadType::ProtoOaAmendOrderReq as u32;
    if !matches!(c.order("AmendOrder", ptype, &amend, ProtoOaExecutionType::OrderReplaced).await?, Exec::Got(_)) {
        return Ok(());
    }
    let cancel = ProtoOaCancelOrderReq { ctid_trader_account_id: id, order_id, ..Default::default() };
    let ptype = ProtoOaPayloadType::ProtoOaCancelOrderReq as u32;
    c.order("CancelOrder", ptype, &cancel, ProtoOaExecutionType::OrderCancelled).await?;
    Ok(())
}
