//! The probe flow of S5: handshake, accounts, trader, symbol, spots, reconcile, deals and the
//! optional far limit order sequence. Live accounts are listed as refused and never used.

use std::io::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rust_decimal::prelude::*;
use serde_json::json;
use tickbrew_ctrader::convert;
use tickbrew_ctrader::pb::*;

use crate::config::Credentials;
use crate::conn::{Conn, Exec, Own, payload};
use crate::{ProbeError, ProbeError::Protocol};

pub const DEFAULT_URL: &str = "wss://demo.ctraderapi.com:5035";

#[derive(Debug, Clone)]
pub struct Options {
    pub url: String,
    pub account: Option<i64>,
    pub symbol: String,
    pub spot_window: Duration,
    pub trade: bool,
    /// Demo only: measure cTrader's answers to stops already beyond the market.
    pub stops_beyond_market: bool,
    /// Demo only: measure adding to a hedged position and a partial close.
    pub hedging_volume: bool,
    /// Demo only: measure what cTrader does with the order label.
    pub label_check: bool,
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
            stops_beyond_market: false,
            hedging_volume: false,
            label_check: false,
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

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Only the demo endpoint and loopback test servers are allowed; plaintext is loopback-only.
/// Delegates to the shared allow-list in `tickbrew_ctrader::url`.
pub fn validate_url(url: &str) -> Result<(), ProbeError> {
    tickbrew_ctrader::url::validate_url(url).map_err(|e| ProbeError::BadUrl(e.0))
}

macro_rules! call {
    ($c:expr, $name:literal, $ptype:ident, $req:expr, $rtype:ident, $res:ty) => {
        match $c
            .request(
                $name,
                ProtoOaPayloadType::$ptype as u32,
                ProtoOaPayloadType::$rtype as u32,
                &$req,
            )
            .await?
        {
            Some(m) => Some(payload::<$res>(&m)?),
            None => None,
        }
    };
}

pub async fn run(
    opts: &Options,
    creds: &Credentials,
    out: &mut dyn Write,
) -> Result<Summary, ProbeError> {
    validate_url(&opts.url)?;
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
    if call!(
        c,
        "ApplicationAuth",
        ProtoOaApplicationAuthReq,
        auth,
        ProtoOaApplicationAuthRes,
        ProtoOaApplicationAuthRes
    )
    .is_none()
    {
        return Ok(());
    }
    c.emit(json!({"event":"application_authenticated"}))?;

    let list = ProtoOaGetAccountListByAccessTokenReq {
        access_token: creds.access_token.expose().into(),
        ..Default::default()
    };
    let Some(list) = call!(
        c,
        "AccountList",
        ProtoOaGetAccountsByAccessTokenReq,
        list,
        ProtoOaGetAccountsByAccessTokenRes,
        ProtoOaGetAccountListByAccessTokenRes
    ) else {
        return Ok(());
    };
    let mut demo = Vec::new();
    for a in &list.ctid_trader_account {
        // An absent isLive counts as live (S2).
        let live = a.is_live != Some(false);
        let ev = if live { "account_refused" } else { "account" };
        c.emit(
            json!({"event":ev,"ctidTraderAccountId":a.ctid_trader_account_id,"isLive":a.is_live,
            "broker":a.broker_title_short,"traderLogin":a.trader_login,
            "reason": live.then_some("live accounts are never used")}),
        )?;
        if !live {
            demo.push(a);
        }
    }
    let Some(id) = opts.account else {
        return Ok(());
    };
    let Some(acct) = demo
        .iter()
        .find(|a| i64::try_from(a.ctid_trader_account_id) == Ok(id))
    else {
        return Err(ProbeError::Refused(format!(
            "account {id} is live or not in the token's account list"
        )));
    };
    if (opts.trade || opts.stops_beyond_market || opts.hedging_volume || opts.label_check)
        && acct.is_live != Some(false)
    {
        return Err(ProbeError::Refused(
            "--trade, --stops-beyond-market, --hedging-volume and --label-check need an account the server reports as demo (isLive = false)"
                .into(),
        ));
    }

    let req = ProtoOaAccountAuthReq {
        ctid_trader_account_id: id,
        access_token: creds.access_token.expose().into(),
        ..Default::default()
    };
    if call!(
        c,
        "AccountAuth",
        ProtoOaAccountAuthReq,
        req,
        ProtoOaAccountAuthRes,
        ProtoOaAccountAuthRes
    )
    .is_none()
    {
        return Ok(());
    }
    c.emit(json!({"event":"account_authenticated","ctidTraderAccountId":id}))?;

    let Some(t) = call!(
        c,
        "Trader",
        ProtoOaTraderReq,
        ProtoOaTraderReq {
            ctid_trader_account_id: id,
            ..Default::default()
        },
        ProtoOaTraderRes,
        ProtoOaTraderRes
    ) else {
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

    let Some(sym) = load_symbol(c, id, &opts.symbol).await? else {
        return Ok(());
    };
    let digits = valid_digits(sym.digits)?;
    c.digits.insert(sym.symbol_id, digits);
    c.symbol_id = Some(sym.symbol_id);
    let cents = |v: Option<i64>| v.map(|v| convert::volume_from_cents(v).to_string());
    c.emit(json!({"event":"symbol","name":opts.symbol,"symbolId":sym.symbol_id,"digits":sym.digits,
        "lotSize":cents(sym.lot_size),"minVolume":cents(sym.min_volume),"stepVolume":cents(sym.step_volume),
        "maxVolume":cents(sym.max_volume)}))?;

    let sub = ProtoOaSubscribeSpotsReq {
        ctid_trader_account_id: id,
        symbol_id: vec![sym.symbol_id],
        subscribe_to_spot_timestamp: Some(true),
        ..Default::default()
    };
    if call!(
        c,
        "SubscribeSpots",
        ProtoOaSubscribeSpotsReq,
        sub,
        ProtoOaSubscribeSpotsRes,
        ProtoOaSubscribeSpotsRes
    )
    .is_none()
    {
        return Ok(());
    }
    c.watch(opts.spot_window).await?;

    reconcile(c, id).await?;
    deals(c, id).await?;
    if opts.trade {
        trade(c, id, &sym).await?;
    }
    if opts.stops_beyond_market {
        crate::stops::run(c, id, &sym).await?;
    }
    if opts.hedging_volume {
        crate::hedging::run(c, id, &sym).await?;
    }
    if opts.label_check {
        crate::label::run(c, id, &sym).await?;
    }
    Ok(())
}

async fn load_symbol(
    c: &mut Conn<'_>,
    id: i64,
    name: &str,
) -> Result<Option<ProtoOaSymbol>, ProbeError> {
    let Some(l) = call!(
        c,
        "SymbolsList",
        ProtoOaSymbolsListReq,
        ProtoOaSymbolsListReq {
            ctid_trader_account_id: id,
            ..Default::default()
        },
        ProtoOaSymbolsListRes,
        ProtoOaSymbolsListRes
    ) else {
        return Ok(None);
    };
    let light = l.symbol.iter().find(|s| {
        s.symbol_name
            .as_deref()
            .is_some_and(|n| n.eq_ignore_ascii_case(name))
    });
    let Some(light) = light else {
        return Err(ProbeError::Refused(format!("symbol {name} not found")));
    };
    let req = ProtoOaSymbolByIdReq {
        ctid_trader_account_id: id,
        symbol_id: vec![light.symbol_id],
        ..Default::default()
    };
    let Some(r) = call!(
        c,
        "SymbolById",
        ProtoOaSymbolByIdReq,
        req,
        ProtoOaSymbolByIdRes,
        ProtoOaSymbolByIdRes
    ) else {
        return Ok(None);
    };
    r.symbol
        .into_iter()
        .next()
        .map(Some)
        .ok_or_else(|| Protocol("empty symbol response".into()))
}

/// `digits` must fit `Decimal`'s scale.
pub(crate) fn valid_digits(d: i32) -> Result<u32, ProbeError> {
    u32::try_from(d)
        .ok()
        .filter(|&u| Decimal::try_new(0, u).is_ok())
        .ok_or_else(|| ProbeError::Refused(format!("symbol digits {d} out of range 0..=28")))
}

/// Loads the digits of the symbols not known yet with one `ProtoOaSymbolByIdReq`; unknown
/// symbols keep no digits, so their prices print as null.
async fn learn_digits(
    c: &mut Conn<'_>,
    id: i64,
    ids: impl Iterator<Item = i64>,
) -> Result<(), ProbeError> {
    let mut want: Vec<i64> = ids.filter(|i| !c.digits.contains_key(i)).collect();
    want.sort_unstable();
    want.dedup();
    if want.is_empty() {
        return Ok(());
    }
    let req = ProtoOaSymbolByIdReq {
        ctid_trader_account_id: id,
        symbol_id: want,
        ..Default::default()
    };
    if let Some(r) = call!(
        c,
        "SymbolById",
        ProtoOaSymbolByIdReq,
        req,
        ProtoOaSymbolByIdRes,
        ProtoOaSymbolByIdRes
    ) {
        for s in r.symbol {
            if let Ok(d) = valid_digits(s.digits) {
                c.digits.insert(s.symbol_id, d);
            }
        }
    }
    Ok(())
}

async fn reconcile(c: &mut Conn<'_>, id: i64) -> Result<(), ProbeError> {
    let Some(r) = call!(
        c,
        "Reconcile",
        ProtoOaReconcileReq,
        ProtoOaReconcileReq {
            ctid_trader_account_id: id,
            ..Default::default()
        },
        ProtoOaReconcileRes,
        ProtoOaReconcileRes
    ) else {
        return Ok(());
    };
    learn_digits(c, id, r.order.iter().map(|o| o.trade_data.symbol_id)).await?;
    let orders: Vec<_> = r.order.iter().map(|o| {
        let d = c.digits.get(&o.trade_data.symbol_id).copied();
        json!({"orderId":o.order_id,"clientOrderId":o.client_order_id,
        "symbolId":o.trade_data.symbol_id,"volume":convert::volume_from_cents(o.trade_data.volume).to_string(),
        "limitPrice":o.limit_price.zip(d).and_then(|(p, d)| convert::price_from_f64(p, d)).map(|p| p.to_string())})
    }).collect();
    c.emit(json!({"event":"reconcile","positions":r.position.len(),"orders":orders}))
}

/// The account's open positions and pending orders as JSON, or `None` when the reconcile
/// answer is missing (reported as unknown by `request`).
pub(crate) async fn reconcile_state(
    c: &mut Conn<'_>,
    id: i64,
) -> Result<Option<(Vec<serde_json::Value>, Vec<serde_json::Value>)>, ProbeError> {
    let Some(r) = call!(
        c,
        "Reconcile",
        ProtoOaReconcileReq,
        ProtoOaReconcileReq {
            ctid_trader_account_id: id,
            ..Default::default()
        },
        ProtoOaReconcileRes,
        ProtoOaReconcileRes
    ) else {
        return Ok(None);
    };
    let side = |s: i32| ProtoOaTradeSide::try_from(s).map_or("UNKNOWN", |x| x.as_str_name());
    let positions = r
        .position
        .iter()
        .map(|p| {
            json!({"positionId":p.position_id,"symbolId":p.trade_data.symbol_id,
            "side":side(p.trade_data.trade_side),"volume":p.trade_data.volume})
        })
        .collect();
    let orders = r
        .order
        .iter()
        .map(|o| {
            json!({"orderId":o.order_id,"orderType":ProtoOaOrderType::try_from(o.order_type)
            .map_or("UNKNOWN", |x| x.as_str_name())})
        })
        .collect();
    Ok(Some((positions, orders)))
}

async fn deals(c: &mut Conn<'_>, id: i64) -> Result<(), ProbeError> {
    let now = now_ms();
    let req = ProtoOaDealListReq {
        ctid_trader_account_id: id,
        from_timestamp: Some(now - 7 * 86_400_000),
        to_timestamp: Some(now),
        max_rows: Some(1000),
        ..Default::default()
    };
    let Some(r) = call!(
        c,
        "DealList",
        ProtoOaDealListReq,
        req,
        ProtoOaDealListRes,
        ProtoOaDealListRes
    ) else {
        return Ok(());
    };
    learn_digits(c, id, r.deal.iter().map(|x| x.symbol_id)).await?;
    for x in &r.deal {
        let d = c.digits.get(&x.symbol_id).copied();
        c.emit(json!({"event":"deal","dealId":x.deal_id,"orderId":x.order_id,"positionId":x.position_id,
            "symbolId":x.symbol_id,"volume":convert::volume_from_cents(x.volume).to_string(),
            "price":x.execution_price.zip(d).and_then(|(p, d)| convert::price_from_f64(p, d)).map(|p| p.to_string()),
            "ts_ns":convert::ms_to_ns(x.execution_timestamp)}))?;
    }
    for x in r.deal.iter().take(20) {
        let req = ProtoOaDealOffsetListReq {
            ctid_trader_account_id: id,
            deal_id: x.deal_id,
            ..Default::default()
        };
        let Some(o) = call!(
            c,
            "DealOffsetList",
            ProtoOaDealOffsetListReq,
            req,
            ProtoOaDealOffsetListRes,
            ProtoOaDealOffsetListRes
        ) else {
            continue;
        };
        let f = |v: &[ProtoOaDealOffset]| {
            v.iter().map(|o| json!({"dealId":o.deal_id,"volume":convert::volume_from_cents(o.volume).to_string()})).collect::<Vec<_>>()
        };
        c.emit(json!({"event":"deal_offsets","dealId":x.deal_id,"offsetBy":f(&o.offset_by),"offsetting":f(&o.offsetting)}))?;
    }
    Ok(())
}

/// One minimum-volume LIMIT buy 10% below the bid, amended one tick lower, then cancelled.
/// Never a market order. An unknown outcome stops the sequence and nothing is resent; a known
/// rejection of the amend still cancels, so the far order does not stay working.
async fn trade(c: &mut Conn<'_>, id: i64, sym: &ProtoOaSymbol) -> Result<(), ProbeError> {
    let refuse = |m: &str| ProbeError::Refused(m.into());
    let d = valid_digits(sym.digits)?;
    let bid = c
        .bid
        .ok_or_else(|| refuse("no bid received; cannot price the order"))?;
    let volume = sym
        .min_volume
        .filter(|&v| v > 0)
        .ok_or_else(|| refuse("symbol has no positive minimum volume"))?;
    if bid <= Decimal::ZERO {
        return Err(refuse("bid is not positive; cannot price the order"));
    }
    let price = bid
        .checked_mul(Decimal::new(9, 1))
        .ok_or_else(|| refuse("price overflow"))?
        .round_dp_with_strategy(d, RoundingStrategy::ToZero);
    let tick = Decimal::new(1, d);
    let amended = price - tick;
    if amended <= Decimal::ZERO {
        return Err(refuse("the amended price would not be positive"));
    }
    let f = |p: Decimal| {
        convert::price_to_f64(p, d).ok_or_else(|| Protocol("price not representable".into()))
    };
    let cid = format!("tbprobe-{}", now_ms());
    let new = ProtoOaNewOrderReq {
        ctid_trader_account_id: id,
        symbol_id: sym.symbol_id,
        order_type: ProtoOaOrderType::Limit as i32,
        trade_side: ProtoOaTradeSide::Buy as i32,
        volume,
        limit_price: Some(f(price)?),
        client_order_id: Some(cid.clone()),
        ..Default::default()
    };
    let ptype = ProtoOaPayloadType::ProtoOaNewOrderReq as u32;
    let own = Own {
        client_order_id: Some(&cid),
        order_id: None,
    };
    let Exec::Got(ev) = c
        .order(
            "NewOrder",
            ptype,
            &new,
            ProtoOaExecutionType::OrderAccepted,
            own,
        )
        .await?
    else {
        return Ok(());
    };
    let order_id = ev
        .order
        .map(|o| o.order_id)
        .ok_or_else(|| Protocol("accepted event without an order".into()))?;
    let own = Own {
        client_order_id: None,
        order_id: Some(order_id),
    };

    let amend = ProtoOaAmendOrderReq {
        ctid_trader_account_id: id,
        order_id,
        limit_price: Some(f(amended)?),
        ..Default::default()
    };
    let ptype = ProtoOaPayloadType::ProtoOaAmendOrderReq as u32;
    if matches!(
        c.order(
            "AmendOrder",
            ptype,
            &amend,
            ProtoOaExecutionType::OrderReplaced,
            own
        )
        .await?,
        Exec::Unknown
    ) {
        return Ok(());
    }
    let cancel = ProtoOaCancelOrderReq {
        ctid_trader_account_id: id,
        order_id,
        ..Default::default()
    };
    let ptype = ProtoOaPayloadType::ProtoOaCancelOrderReq as u32;
    c.order(
        "CancelOrder",
        ptype,
        &cancel,
        ProtoOaExecutionType::OrderCancelled,
        own,
    )
    .await?;
    Ok(())
}
