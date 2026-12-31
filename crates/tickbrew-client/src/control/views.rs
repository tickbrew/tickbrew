//! What `client:/views/<id>` says for each view kind (`chart`, `watchlist`, `positions`, `orders`,
//! `account`), and delta encoding for chart watches.

use std::{collections::BTreeMap, sync::Arc};

use serde_json::{Map, Value, json};
use tickbrew_client_core::{
    AccountLink, AccountView, Bar, EngineStatus, EngineView, StreamStatus,
    control::ControlModule,
    types::{Balance, ExternalOrder, InstrumentEntry, Link, Order, Position, Quote},
};

use crate::{
    rules::{
        BannerTone, InstrumentIndex, OrderFilter, account_link_banner_with_engine,
        account_of_instrument, build_account_summary_with_engine, build_order_rows,
        build_watchlist_rows_indexed, decode_segment, engine_is_down, interval_ns,
        is_engine_link_lost, parse_watchlist_symbols, stream_banner,
    },
    state::{AccountOption, AppState, display_symbol},
    ui::chart::Charts,
};

/// Maximum number of bars included in a single chart answer or snapshot.
pub(super) const MAX_CHART_BARS: usize = 500;

pub(super) fn stream_status_code(status: &StreamStatus) -> &'static str {
    match status {
        StreamStatus::Loading => "loading",
        StreamStatus::Current => "current",
        StreamStatus::LinkLost { .. } => "link_lost",
        StreamStatus::NotAvailable { .. } => "not_available",
        StreamStatus::Forbidden => "forbidden",
        StreamStatus::Removed => "removed",
        StreamStatus::Failed { .. } => "failed",
    }
}

fn stream_severity(status: &StreamStatus) -> u8 {
    match status {
        StreamStatus::Current => 0,
        StreamStatus::Loading => 1,
        StreamStatus::NotAvailable { .. } | StreamStatus::Removed => 2,
        StreamStatus::LinkLost { .. } => 3,
        StreamStatus::Failed { .. } => 4,
        StreamStatus::Forbidden => 5,
    }
}

fn worst_stream_status<'a>(
    statuses: impl IntoIterator<Item = &'a StreamStatus>,
) -> Option<&'a StreamStatus> {
    statuses.into_iter().max_by_key(|s| stream_severity(s))
}

fn opt_arc_eq<T>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

struct LinkAndEngineKey {
    link_status: Option<StreamStatus>,
    link_value: Option<Arc<Link>>,
    engine_status: Option<StreamStatus>,
    engine_value: Option<Arc<EngineStatus>>,
    gateway_link_lost: bool,
    engine_down: bool,
}

impl PartialEq for LinkAndEngineKey {
    fn eq(&self, other: &Self) -> bool {
        self.link_status == other.link_status
            && opt_arc_eq(&self.link_value, &other.link_value)
            && self.engine_status == other.engine_status
            && opt_arc_eq(&self.engine_value, &other.engine_value)
            && self.gateway_link_lost == other.gateway_link_lost
            && self.engine_down == other.engine_down
    }
}

impl LinkAndEngineKey {
    fn capture(state: &AppState) -> Self {
        let av = state.active_account_view();
        Self {
            link_status: av.map(|v| v.link.status.clone()),
            link_value: av.and_then(|v| v.link.value.as_ref().map(Arc::clone)),
            engine_status: state.engine_view.as_ref().map(|e| e.status.clone()),
            engine_value: state
                .engine_view
                .as_ref()
                .and_then(|e| e.engine.as_ref().map(Arc::clone)),
            gateway_link_lost: state.is_gateway_link_lost(),
            engine_down: state.is_engine_down(),
        }
    }
}

struct QuoteKeyEntry {
    path: String,
    status: StreamStatus,
    quote: Option<Arc<Quote>>,
    total: u64,
}

impl PartialEq for QuoteKeyEntry {
    fn eq(&self, other: &Self) -> bool {
        self.path == other.path
            && self.status == other.status
            && self.total == other.total
            && opt_arc_eq(&self.quote, &other.quote)
    }
}

/// Cheap pointer/revision fingerprint of the state inputs of one `client:/views/<id>` target.
/// Two keys compare equal iff every underlying `Arc`, status, revision and view parameter matches.
#[derive(PartialEq)]
pub(super) struct ViewSourceKey(ViewSourceKeyKind);

enum ViewSourceKeyKind {
    Chart {
        ws_gen: u64,
        ws_rev: u64,
        instrument: Option<String>,
        pending_view_rebind: bool,
        pending_account_rebind: bool,
        interval: String,
        selected_account: Option<String>,
        account_path: Option<String>,
        instruments_status: Option<StreamStatus>,
        instruments_items: Option<Arc<Vec<Arc<InstrumentEntry>>>>,
        quote_status: Option<StreamStatus>,
        quote_value: Option<Arc<Quote>>,
        bars: Option<Arc<Vec<Bar>>>,
        bars_interval_ns: Option<u64>,
        bars_since_ns: Option<u64>,
        bars_price_side: Option<&'static str>,
        visible_range: Option<(u64, u64)>,
        at_latest: Option<bool>,
        link_engine: LinkAndEngineKey,
    },
    Watchlist {
        ws_gen: u64,
        ws_rev: u64,
        bound_instrument: Option<String>,
        selected_account: Option<String>,
        account_path: Option<String>,
        instruments_status: Option<StreamStatus>,
        instruments_items: Option<Arc<Vec<Arc<InstrumentEntry>>>>,
        quotes: Vec<QuoteKeyEntry>,
        link_engine: LinkAndEngineKey,
    },
    Positions {
        show_closed: bool,
        selected_account: Option<String>,
        account_path: Option<String>,
        positions_status: Option<StreamStatus>,
        positions_items: Option<Arc<Vec<Arc<Position>>>>,
        link_engine: LinkAndEngineKey,
    },
    Orders {
        order_filter: OrderFilter,
        selected_account: Option<String>,
        account_path: Option<String>,
        orders_status: Option<StreamStatus>,
        orders_items: Option<Arc<Vec<Arc<Order>>>>,
        ext_orders_status: Option<StreamStatus>,
        ext_orders_items: Option<Arc<Vec<Arc<ExternalOrder>>>>,
        link_engine: LinkAndEngineKey,
    },
    Account {
        selected_account: Option<String>,
        account_path: Option<String>,
        selected_meta: Option<AccountOption>,
        balance_status: Option<StreamStatus>,
        balance_value: Option<Arc<Balance>>,
        positions_status: Option<StreamStatus>,
        positions_items: Option<Arc<Vec<Arc<Position>>>>,
        orders_status: Option<StreamStatus>,
        orders_items: Option<Arc<Vec<Arc<Order>>>>,
        ext_orders_status: Option<StreamStatus>,
        ext_orders_items: Option<Arc<Vec<Arc<ExternalOrder>>>>,
        instruments_status: Option<StreamStatus>,
        instruments_items: Option<Arc<Vec<Arc<InstrumentEntry>>>>,
        link_engine: LinkAndEngineKey,
    },
    Other,
}

impl PartialEq for ViewSourceKeyKind {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::Chart {
                    ws_gen: a_wg,
                    ws_rev: a_wr,
                    instrument: a_inst,
                    pending_view_rebind: a_pvr,
                    pending_account_rebind: a_par,
                    interval: a_iv,
                    selected_account: a_sa,
                    account_path: a_ap,
                    instruments_status: a_is,
                    instruments_items: a_ii,
                    quote_status: a_qs,
                    quote_value: a_qv,
                    bars: a_b,
                    bars_interval_ns: a_bi,
                    bars_since_ns: a_bs,
                    bars_price_side: a_bp,
                    visible_range: a_vr,
                    at_latest: a_al,
                    link_engine: a_le,
                },
                Self::Chart {
                    ws_gen: b_wg,
                    ws_rev: b_wr,
                    instrument: b_inst,
                    pending_view_rebind: b_pvr,
                    pending_account_rebind: b_par,
                    interval: b_iv,
                    selected_account: b_sa,
                    account_path: b_ap,
                    instruments_status: b_is,
                    instruments_items: b_ii,
                    quote_status: b_qs,
                    quote_value: b_qv,
                    bars: b_b,
                    bars_interval_ns: b_bi,
                    bars_since_ns: b_bs,
                    bars_price_side: b_bp,
                    visible_range: b_vr,
                    at_latest: b_al,
                    link_engine: b_le,
                },
            ) => {
                a_wg == b_wg
                    && a_wr == b_wr
                    && a_inst == b_inst
                    && a_pvr == b_pvr
                    && a_par == b_par
                    && a_iv == b_iv
                    && a_sa == b_sa
                    && a_ap == b_ap
                    && a_is == b_is
                    && opt_arc_eq(a_ii, b_ii)
                    && a_qs == b_qs
                    && opt_arc_eq(a_qv, b_qv)
                    && opt_arc_eq(a_b, b_b)
                    && a_bi == b_bi
                    && a_bs == b_bs
                    && a_bp == b_bp
                    && a_vr == b_vr
                    && a_al == b_al
                    && a_le == b_le
            }
            (
                Self::Watchlist {
                    ws_gen: a_wg,
                    ws_rev: a_wr,
                    bound_instrument: a_bi,
                    selected_account: a_sa,
                    account_path: a_ap,
                    instruments_status: a_is,
                    instruments_items: a_ii,
                    quotes: a_q,
                    link_engine: a_le,
                },
                Self::Watchlist {
                    ws_gen: b_wg,
                    ws_rev: b_wr,
                    bound_instrument: b_bi,
                    selected_account: b_sa,
                    account_path: b_ap,
                    instruments_status: b_is,
                    instruments_items: b_ii,
                    quotes: b_q,
                    link_engine: b_le,
                },
            ) => {
                a_wg == b_wg
                    && a_wr == b_wr
                    && a_bi == b_bi
                    && a_sa == b_sa
                    && a_ap == b_ap
                    && a_is == b_is
                    && opt_arc_eq(a_ii, b_ii)
                    && a_q == b_q
                    && a_le == b_le
            }
            (
                Self::Positions {
                    show_closed: a_sc,
                    selected_account: a_sa,
                    account_path: a_ap,
                    positions_status: a_ps,
                    positions_items: a_pi,
                    link_engine: a_le,
                },
                Self::Positions {
                    show_closed: b_sc,
                    selected_account: b_sa,
                    account_path: b_ap,
                    positions_status: b_ps,
                    positions_items: b_pi,
                    link_engine: b_le,
                },
            ) => {
                a_sc == b_sc
                    && a_sa == b_sa
                    && a_ap == b_ap
                    && a_ps == b_ps
                    && opt_arc_eq(a_pi, b_pi)
                    && a_le == b_le
            }
            (
                Self::Orders {
                    order_filter: a_of,
                    selected_account: a_sa,
                    account_path: a_ap,
                    orders_status: a_os,
                    orders_items: a_oi,
                    ext_orders_status: a_es,
                    ext_orders_items: a_ei,
                    link_engine: a_le,
                },
                Self::Orders {
                    order_filter: b_of,
                    selected_account: b_sa,
                    account_path: b_ap,
                    orders_status: b_os,
                    orders_items: b_oi,
                    ext_orders_status: b_es,
                    ext_orders_items: b_ei,
                    link_engine: b_le,
                },
            ) => {
                a_of == b_of
                    && a_sa == b_sa
                    && a_ap == b_ap
                    && a_os == b_os
                    && opt_arc_eq(a_oi, b_oi)
                    && a_es == b_es
                    && opt_arc_eq(a_ei, b_ei)
                    && a_le == b_le
            }
            (
                Self::Account {
                    selected_account: a_sa,
                    account_path: a_ap,
                    selected_meta: a_sm,
                    balance_status: a_bs,
                    balance_value: a_bv,
                    positions_status: a_ps,
                    positions_items: a_pi,
                    orders_status: a_os,
                    orders_items: a_oi,
                    ext_orders_status: a_es,
                    ext_orders_items: a_ei,
                    instruments_status: a_is,
                    instruments_items: a_ii,
                    link_engine: a_le,
                },
                Self::Account {
                    selected_account: b_sa,
                    account_path: b_ap,
                    selected_meta: b_sm,
                    balance_status: b_bs,
                    balance_value: b_bv,
                    positions_status: b_ps,
                    positions_items: b_pi,
                    orders_status: b_os,
                    orders_items: b_oi,
                    ext_orders_status: b_es,
                    ext_orders_items: b_ei,
                    instruments_status: b_is,
                    instruments_items: b_ii,
                    link_engine: b_le,
                },
            ) => {
                a_sa == b_sa
                    && a_ap == b_ap
                    && a_sm == b_sm
                    && a_bs == b_bs
                    && opt_arc_eq(a_bv, b_bv)
                    && a_ps == b_ps
                    && opt_arc_eq(a_pi, b_pi)
                    && a_os == b_os
                    && opt_arc_eq(a_oi, b_oi)
                    && a_es == b_es
                    && opt_arc_eq(a_ei, b_ei)
                    && a_is == b_is
                    && opt_arc_eq(a_ii, b_ii)
                    && a_le == b_le
            }
            (Self::Other, Self::Other) => true,
            _ => false,
        }
    }
}

impl ViewSourceKey {
    pub(super) fn capture(
        state: &AppState,
        charts: &Charts,
        view_id: &str,
        module: ControlModule,
    ) -> Self {
        let av = state.active_account_view();
        let link_engine = LinkAndEngineKey::capture(state);
        let kind = match module {
            ControlModule::Chart => {
                let instrument = state.workspace.instrument_of(view_id).map(str::to_owned);
                let quote = instrument
                    .as_deref()
                    .and_then(|inst| state.active_quotes().and_then(|q| q.get(inst)));
                let bars = instrument
                    .as_deref()
                    .and_then(|inst| state.active_bars(inst));
                ViewSourceKeyKind::Chart {
                    ws_gen: state.workspace_generation,
                    ws_rev: state.workspace.revision,
                    instrument,
                    pending_view_rebind: state.is_view_pending_rebind(view_id),
                    pending_account_rebind: state.is_pending_account_rebind(),
                    interval: state.interval.clone(),
                    selected_account: state.selected_account.clone(),
                    account_path: state.live_data.account_path.clone(),
                    instruments_status: av.map(|v| v.instruments.status.clone()),
                    instruments_items: av.map(|v| Arc::clone(&v.instruments.items)),
                    quote_status: quote.map(|q| q.status.clone()),
                    quote_value: quote.and_then(|q| q.quote.as_ref().map(Arc::clone)),
                    bars: bars.map(|b| Arc::clone(&b.bars)),
                    bars_interval_ns: bars.map(|b| b.interval_ns),
                    bars_since_ns: bars.and_then(|b| b.since_ns),
                    bars_price_side: bars.map(|b| b.price_side),
                    visible_range: charts.visible_range(state, view_id),
                    at_latest: charts.at_latest(state, view_id),
                    link_engine,
                }
            }
            ControlModule::Watchlist => {
                let quotes = state
                    .active_quotes()
                    .map(|map| {
                        map.iter()
                            .map(|(k, v)| QuoteKeyEntry {
                                path: k.clone(),
                                status: v.status.clone(),
                                quote: v.quote.as_ref().map(Arc::clone),
                                total: v.total,
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                ViewSourceKeyKind::Watchlist {
                    ws_gen: state.workspace_generation,
                    ws_rev: state.workspace.revision,
                    bound_instrument: state
                        .instrument_of_active_account(view_id)
                        .map(str::to_owned),
                    selected_account: state.selected_account.clone(),
                    account_path: state.live_data.account_path.clone(),
                    instruments_status: av.map(|v| v.instruments.status.clone()),
                    instruments_items: av.map(|v| Arc::clone(&v.instruments.items)),
                    quotes,
                    link_engine,
                }
            }
            ControlModule::Positions => ViewSourceKeyKind::Positions {
                show_closed: state.show_closed_positions,
                selected_account: state.selected_account.clone(),
                account_path: state.live_data.account_path.clone(),
                positions_status: av.map(|v| v.positions.status.clone()),
                positions_items: av.map(|v| Arc::clone(&v.positions.items)),
                link_engine,
            },
            ControlModule::Orders => ViewSourceKeyKind::Orders {
                order_filter: state.order_filter,
                selected_account: state.selected_account.clone(),
                account_path: state.live_data.account_path.clone(),
                orders_status: av.map(|v| v.orders.status.clone()),
                orders_items: av.map(|v| Arc::clone(&v.orders.items)),
                ext_orders_status: av.map(|v| v.external_orders.status.clone()),
                ext_orders_items: av.map(|v| Arc::clone(&v.external_orders.items)),
                link_engine,
            },
            ControlModule::Account => {
                let selected_meta = state
                    .selected_account
                    .as_deref()
                    .and_then(|sel| state.accounts.iter().find(|a| a.path == sel))
                    .cloned();
                ViewSourceKeyKind::Account {
                    selected_account: state.selected_account.clone(),
                    account_path: state.live_data.account_path.clone(),
                    selected_meta,
                    balance_status: av.map(|v| v.balance.status.clone()),
                    balance_value: av.and_then(|v| v.balance.value.as_ref().map(Arc::clone)),
                    positions_status: av.map(|v| v.positions.status.clone()),
                    positions_items: av.map(|v| Arc::clone(&v.positions.items)),
                    orders_status: av.map(|v| v.orders.status.clone()),
                    orders_items: av.map(|v| Arc::clone(&v.orders.items)),
                    ext_orders_status: av.map(|v| v.external_orders.status.clone()),
                    ext_orders_items: av.map(|v| Arc::clone(&v.external_orders.items)),
                    instruments_status: av.map(|v| v.instruments.status.clone()),
                    instruments_items: av.map(|v| Arc::clone(&v.instruments.items)),
                    link_engine,
                }
            }
            _ => ViewSourceKeyKind::Other,
        };
        Self(kind)
    }
}

fn non_dash(s: &str) -> Option<&str> {
    (!s.is_empty() && s != "—").then_some(s)
}

fn link_state_override(
    account_view: &AccountView,
    engine_view: Option<&EngineView>,
) -> Option<(&'static str, bool, Option<String>)> {
    let banner = account_link_banner_with_engine(account_view, engine_view);
    match account_view.account_link() {
        AccountLink::Stale { status, .. } | AccountLink::Unavailable(status) => Some((
            stream_status_code(status),
            true,
            banner.map(|b| b.text.into_owned()),
        )),
        _ if engine_is_down(engine_view) || is_engine_link_lost(account_view) => Some((
            "engine_link_lost",
            true,
            banner.map(|b| b.text.into_owned()),
        )),
        AccountLink::Current(link) if link.state == "catching_up" && link.connected => {
            Some(("catching_up", false, banner.map(|b| b.text.into_owned())))
        }
        AccountLink::Current(link) if !(link.state == "current" && link.connected) => {
            Some(("stale", true, banner.map(|b| b.text.into_owned())))
        }
        _ => None,
    }
}

fn bar_json(bar: &Bar) -> Value {
    json!({
        "start_ns": bar.start_ns,
        "open": bar.open.to_string(),
        "high": bar.high.to_string(),
        "low": bar.low.to_string(),
        "close": bar.close.to_string(),
        "partial": bar.partial,
    })
}

pub(super) struct ChartSnapshot {
    header: Map<String, Value>,
    bars: Option<Arc<Vec<Bar>>>,
}

pub(super) fn chart_snapshot(
    state: &AppState,
    charts: &Charts,
    view_id: &str,
) -> Option<ChartSnapshot> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id && v.kind == "chart")?;
    let expected_interval = interval_ns(&state.interval);
    let instrument = state.workspace.instrument_of(&view.id);
    let account = state.selected_account.as_deref();
    let account_view = state.active_account_view();

    let mut header = Map::new();
    header.insert("id".to_owned(), json!(view.id));
    header.insert("kind".to_owned(), json!("chart"));
    header.insert("interval".to_owned(), json!(state.interval));
    header.insert("interval_ns".to_owned(), json!(expected_interval));
    header.insert("price_side".to_owned(), json!("bid"));

    let Some(instrument) = instrument else {
        let (status, notice) = if state.is_view_pending_rebind(&view.id) {
            if let Some(av) = account_view
                && let Some(banner) = stream_banner(&av.instruments.status)
            {
                (
                    stream_status_code(&av.instruments.status),
                    Some(banner.text.into_owned()),
                )
            } else {
                ("loading", Some("Loading...".to_owned()))
            }
        } else {
            ("no_instrument", Some("No instrument".to_owned()))
        };
        header.insert("status".to_owned(), json!(status));
        header.insert("stale".to_owned(), json!(false));
        header.insert("notice".to_owned(), json!(notice));
        header.insert("instrument".to_owned(), Value::Null);
        header.insert("symbol".to_owned(), Value::Null);
        header.insert("since_ns".to_owned(), Value::Null);
        header.insert("visible_range".to_owned(), Value::Null);
        header.insert("following_latest".to_owned(), Value::Null);
        header.insert("quote".to_owned(), Value::Null);
        return Some(ChartSnapshot { header, bars: None });
    };

    let Some(account) = account else {
        header.insert("status".to_owned(), json!("no_account"));
        header.insert("stale".to_owned(), json!(false));
        header.insert("notice".to_owned(), json!("No account selected"));
        header.insert("instrument".to_owned(), json!(instrument));
        header.insert(
            "symbol".to_owned(),
            json!(decode_segment(display_symbol(instrument))),
        );
        header.insert("since_ns".to_owned(), Value::Null);
        header.insert("visible_range".to_owned(), Value::Null);
        header.insert("following_latest".to_owned(), Value::Null);
        header.insert("quote".to_owned(), Value::Null);
        return Some(ChartSnapshot { header, bars: None });
    };

    if account_of_instrument(instrument) != Some(account) && state.is_pending_account_rebind() {
        let (status, stale, notice) = if let Some(av) = account_view
            && let Some(banner) = stream_banner(&av.instruments.status)
        {
            (
                stream_status_code(&av.instruments.status),
                av.instruments.status.is_stale(),
                Some(banner.text.into_owned()),
            )
        } else {
            ("loading", false, Some("Loading...".to_owned()))
        };
        header.insert("status".to_owned(), json!(status));
        header.insert("stale".to_owned(), json!(stale));
        header.insert("notice".to_owned(), json!(notice));
        header.insert("instrument".to_owned(), json!(instrument));
        header.insert(
            "symbol".to_owned(),
            json!(decode_segment(display_symbol(instrument))),
        );
        header.insert("since_ns".to_owned(), Value::Null);
        header.insert("visible_range".to_owned(), Value::Null);
        header.insert("following_latest".to_owned(), Value::Null);
        header.insert("quote".to_owned(), Value::Null);
        return Some(ChartSnapshot { header, bars: None });
    }

    let entry = account_view.and_then(|v| {
        v.instruments
            .items
            .iter()
            .find(|entry| entry.path == instrument)
    });
    let symbol = entry.map_or_else(
        || decode_segment(display_symbol(instrument)),
        |entry| entry.symbol.clone(),
    );
    let absent = account_of_instrument(instrument) != Some(account)
        || account_view.is_some_and(|v| v.instruments.status.is_current() && entry.is_none());

    if absent {
        header.insert("status".to_owned(), json!("instrument_not_available"));
        header.insert("stale".to_owned(), json!(false));
        header.insert(
            "notice".to_owned(),
            json!("This account does not have this instrument"),
        );
        header.insert("instrument".to_owned(), json!(instrument));
        header.insert("symbol".to_owned(), json!(symbol));
        header.insert("since_ns".to_owned(), Value::Null);
        header.insert("visible_range".to_owned(), Value::Null);
        header.insert("following_latest".to_owned(), Value::Null);
        header.insert("quote".to_owned(), Value::Null);
        return Some(ChartSnapshot { header, bars: None });
    }

    let quote_view = state.active_quotes().and_then(|q| q.get(instrument));
    let engine_lost = state.is_engine_down();
    let quote_banner = quote_view.and_then(|q| stream_banner(&q.status));
    let link_banner =
        account_view.and_then(|v| account_link_banner_with_engine(v, state.engine_view.as_ref()));
    let gateway_lost = state.is_gateway_link_lost()
        || quote_view.is_some_and(|q| matches!(q.status, StreamStatus::LinkLost { .. }));

    let bars_view = state
        .active_bars(instrument)
        .filter(|bars| bars.interval_ns == expected_interval)
        .filter(|bars| !bars.bars.is_empty());

    let (status, stale, notice) = match bars_view {
        None => {
            if gateway_lost {
                (
                    "link_lost",
                    true,
                    quote_banner
                        .as_ref()
                        .or(link_banner.as_ref())
                        .map(|b| b.text.clone().into_owned()),
                )
            } else if engine_lost {
                (
                    "engine_link_lost",
                    true,
                    link_banner
                        .as_ref()
                        .or(quote_banner.as_ref())
                        .map(|b| b.text.clone().into_owned()),
                )
            } else if let Some(qv) = quote_view
                && let Some(banner) = &quote_banner
            {
                (
                    stream_status_code(&qv.status),
                    qv.status.is_stale(),
                    Some(banner.text.clone().into_owned()),
                )
            } else if let Some(qv) = quote_view {
                if qv.status.is_current() {
                    ("no_quotes", false, Some("No quotes yet".to_owned()))
                } else {
                    ("loading", false, Some("Loading...".to_owned()))
                }
            } else {
                ("loading", false, Some("Loading...".to_owned()))
            }
        }
        Some(_) => {
            if gateway_lost {
                (
                    "link_lost",
                    true,
                    quote_banner
                        .as_ref()
                        .or(link_banner.as_ref())
                        .map(|b| b.text.clone().into_owned()),
                )
            } else if engine_lost {
                (
                    "engine_link_lost",
                    true,
                    link_banner
                        .as_ref()
                        .or(quote_banner.as_ref())
                        .map(|b| b.text.clone().into_owned()),
                )
            } else if let Some(qv) = quote_view
                && let Some(banner) = &quote_banner
            {
                (
                    stream_status_code(&qv.status),
                    qv.status.is_stale(),
                    Some(banner.text.clone().into_owned()),
                )
            } else if let Some((code, is_stale, msg)) =
                account_view.and_then(|v| link_state_override(v, state.engine_view.as_ref()))
            {
                (code, is_stale, msg)
            } else {
                ("current", false, None)
            }
        }
    };

    let quote_json = quote_view
        .and_then(|qv| {
            let q = qv.quote.as_ref()?;
            Some(json!({
                "bid": q.bid,
                "ask": q.ask,
                "ts_event": q.ts_event,
                "status": stream_status_code(&qv.status),
            }))
        })
        .unwrap_or(Value::Null);

    let visible_range = bars_view
        .and_then(|_| charts.visible_range(state, &view.id))
        .map(|(from, to)| json!({ "from": from, "to": to }))
        .unwrap_or(Value::Null);
    let following_latest = bars_view
        .and_then(|_| charts.at_latest(state, &view.id))
        .map(Value::Bool)
        .unwrap_or(Value::Null);

    header.insert("status".to_owned(), json!(status));
    header.insert("stale".to_owned(), json!(stale));
    header.insert("notice".to_owned(), json!(notice));
    header.insert("instrument".to_owned(), json!(instrument));
    header.insert("symbol".to_owned(), json!(symbol));
    header.insert(
        "price_side".to_owned(),
        json!(bars_view.map_or("bid", |b| b.price_side)),
    );
    header.insert(
        "since_ns".to_owned(),
        json!(bars_view.and_then(|b| b.since_ns)),
    );
    header.insert("visible_range".to_owned(), visible_range);
    header.insert("following_latest".to_owned(), following_latest);
    header.insert("quote".to_owned(), quote_json);

    Some(ChartSnapshot {
        header,
        bars: bars_view.map(|b| Arc::clone(&b.bars)),
    })
}

fn chart_full_value(snapshot: &ChartSnapshot, include_update_tag: bool) -> Value {
    let mut obj = snapshot.header.clone();
    if include_update_tag {
        obj.insert("update".to_owned(), json!("snapshot"));
    }
    match &snapshot.bars {
        None => {
            obj.insert("bars".to_owned(), Value::Null);
            obj.insert("bars_total".to_owned(), json!(0));
            obj.insert("bars_truncated".to_owned(), json!(false));
        }
        Some(list) => {
            let total = list.len();
            let start = total.saturating_sub(MAX_CHART_BARS);
            let bars: Vec<Value> = list[start..].iter().map(bar_json).collect();
            obj.insert("bars".to_owned(), Value::Array(bars));
            obj.insert("bars_total".to_owned(), json!(total));
            obj.insert("bars_truncated".to_owned(), json!(total > MAX_CHART_BARS));
        }
    }
    Value::Object(obj)
}

/// Incremental watch state for one chart view: sends a `"snapshot"` first (and whenever a delta
/// applied to the previously sent bars would not reproduce a fresh read verbatim), then `"delta"`
/// events with `bars_upserted` when only the last bar changed or new bars appended within the
/// 500-bar read window.
#[derive(Default)]
pub(super) struct ChartWatchState {
    last_header: Option<Map<String, Value>>,
    last_bars: Option<Arc<Vec<Bar>>>,
}

impl ChartWatchState {
    pub(super) fn next_event_from_snapshot(&mut self, snapshot: &ChartSnapshot) -> Option<Value> {
        let header_changed = self.last_header.as_ref() != Some(&snapshot.header);

        let event = match (&self.last_header, &self.last_bars, &snapshot.bars) {
            (None, _, _) => Some(chart_full_value(snapshot, true)),
            (Some(_), None, None) => {
                if header_changed {
                    Some(chart_full_value(snapshot, true))
                } else {
                    None
                }
            }
            (Some(_), None, Some(_)) | (Some(_), Some(_), None) => {
                Some(chart_full_value(snapshot, true))
            }
            (Some(prev_header), Some(prev_arc), Some(curr_arc)) => {
                let same_meta = prev_header.get("instrument") == snapshot.header.get("instrument")
                    && prev_header.get("interval_ns") == snapshot.header.get("interval_ns");

                if !same_meta {
                    Some(chart_full_value(snapshot, true))
                } else if Arc::ptr_eq(prev_arc, curr_arc) {
                    if !header_changed {
                        None
                    } else {
                        let mut obj = snapshot.header.clone();
                        obj.insert("update".to_owned(), json!("delta"));
                        obj.insert("bars_upserted".to_owned(), json!([]));
                        obj.insert("bars_total".to_owned(), json!(curr_arc.len()));
                        obj.insert(
                            "bars_truncated".to_owned(),
                            json!(curr_arc.len() > MAX_CHART_BARS),
                        );
                        Some(Value::Object(obj))
                    }
                } else {
                    let prev_win = &prev_arc[prev_arc.len().saturating_sub(MAX_CHART_BARS)..];
                    let curr_win = &curr_arc[curr_arc.len().saturating_sub(MAX_CHART_BARS)..];
                    let m = prev_win.len();
                    let can_delta = m > 0
                        && curr_win.len() >= m
                        && prev_win[..m - 1] == curr_win[..m - 1]
                        && prev_win[m - 1].start_ns == curr_win[m - 1].start_ns
                        && curr_win[m - 1..]
                            .windows(2)
                            .all(|w| w[1].start_ns > w[0].start_ns);
                    if !can_delta {
                        Some(chart_full_value(snapshot, true))
                    } else {
                        let start = if prev_win[m - 1] == curr_win[m - 1] {
                            m
                        } else {
                            m - 1
                        };
                        let changed = &curr_win[start..];
                        let total_changed = prev_arc.len() != curr_arc.len();
                        if changed.is_empty() && !header_changed && !total_changed {
                            None
                        } else {
                            let mut obj = snapshot.header.clone();
                            obj.insert("update".to_owned(), json!("delta"));
                            obj.insert(
                                "bars_upserted".to_owned(),
                                Value::Array(changed.iter().map(bar_json).collect()),
                            );
                            obj.insert("bars_total".to_owned(), json!(curr_arc.len()));
                            obj.insert(
                                "bars_truncated".to_owned(),
                                json!(curr_arc.len() > MAX_CHART_BARS),
                            );
                            Some(Value::Object(obj))
                        }
                    }
                }
            }
        };

        if event.is_some() {
            self.last_header = Some(snapshot.header.clone());
            self.last_bars = snapshot.bars.as_ref().map(Arc::clone);
        }

        event
    }
}

fn read_watchlist(state: &AppState, view_id: &str) -> Option<Value> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id && v.kind == "watchlist")?;
    let Some(account) = state.selected_account.as_deref() else {
        return Some(json!({
            "id": view.id,
            "kind": "watchlist",
            "status": "no_account",
            "stale": false,
            "notice": "No account selected",
            "rows": null,
        }));
    };
    let account_view = state.active_account_view();
    let explicit_symbols = parse_watchlist_symbols(view.settings.as_ref());
    if account_view.is_none() && explicit_symbols.is_none() {
        return Some(json!({
            "id": view.id,
            "kind": "watchlist",
            "status": "loading",
            "stale": false,
            "notice": "Loading...",
            "rows": null,
        }));
    }

    let empty_quotes = BTreeMap::new();
    let quotes = state.active_quotes().unwrap_or(&empty_quotes);
    let index = account_view
        .map(|av| InstrumentIndex::build(&av.instruments.items))
        .unwrap_or_default();
    let instruments_current = account_view.is_some_and(|v| v.instruments.status.is_current());
    let engine_lost = state.is_engine_down();
    let bound_instrument = state.instrument_of_active_account(&view.id);

    let rows = build_watchlist_rows_indexed(
        view.settings.as_ref(),
        bound_instrument,
        account,
        &index,
        instruments_current,
        engine_lost,
        quotes,
    );

    if explicit_symbols.is_none()
        && let Some(av) = account_view
        && av.instruments.items.is_empty()
    {
        if av.instruments.status == StreamStatus::Loading {
            return Some(json!({
                "id": view.id,
                "kind": "watchlist",
                "status": "loading",
                "stale": false,
                "notice": "Loading...",
                "rows": null,
            }));
        }
        if av.instruments.status.is_fault() {
            let notice = stream_banner(&av.instruments.status).map(|b| b.text.into_owned());
            return Some(json!({
                "id": view.id,
                "kind": "watchlist",
                "status": stream_status_code(&av.instruments.status),
                "stale": av.instruments.status.is_stale(),
                "notice": notice,
                "rows": null,
            }));
        }
    }

    let mut statuses: Vec<&StreamStatus> = Vec::new();
    if let Some(av) = account_view {
        statuses.push(&av.instruments.status);
    }
    for row in &rows {
        if let Some(qv) = quotes.get(&row.instrument_path)
            && matches!(qv.status, StreamStatus::LinkLost { .. })
        {
            statuses.push(&qv.status);
        }
    }
    let worst = worst_stream_status(statuses.iter().copied());
    let (status, stale, notice) = if account_view.is_none() {
        ("loading", false, Some("Loading...".to_owned()))
    } else if let Some(w) = worst
        && w.is_fault()
    {
        (
            stream_status_code(w),
            w.is_stale(),
            stream_banner(w).map(|b| b.text.into_owned()),
        )
    } else if engine_lost {
        let msg = account_view
            .and_then(|v| account_link_banner_with_engine(v, state.engine_view.as_ref()))
            .map(|b| b.text.into_owned());
        ("engine_link_lost", true, msg)
    } else if worst == Some(&StreamStatus::Loading) {
        ("loading", false, Some("Loading...".to_owned()))
    } else {
        ("current", false, None)
    };

    let rows_json: Vec<Value> = rows
        .iter()
        .map(|row| {
            let qv = quotes.get(&row.instrument_path);
            let row_status = if engine_lost {
                "engine_link_lost"
            } else if let Some(qv) = qv {
                stream_status_code(&qv.status)
            } else if row.status_note.is_some() {
                "not_available"
            } else {
                "loading"
            };
            json!({
                "symbol_key": row.symbol_key,
                "instrument": row.instrument_path,
                "symbol": row.symbol,
                "bid": non_dash(&row.bid),
                "ask": non_dash(&row.ask),
                "spread": non_dash(&row.spread),
                "ts_event": qv.and_then(|q| q.quote.as_ref()).map(|q| q.ts_event),
                "bound": row.is_bound,
                "stale": row.is_stale,
                "status": row_status,
                "notice": row.status_note.as_ref().map(|n| n.text.as_ref()),
            })
        })
        .collect();

    let rows_value = if rows_json.is_empty() && status != "current" {
        Value::Null
    } else {
        Value::Array(rows_json)
    };

    Some(json!({
        "id": view.id,
        "kind": "watchlist",
        "status": status,
        "stale": stale,
        "notice": notice,
        "rows": rows_value,
    }))
}

fn position_side_label(p: &Position) -> Option<String> {
    if p.state == "mixed" {
        return Some("Mixed".to_owned());
    }
    match p.side.to_ascii_lowercase().as_str() {
        "long" | "buy" => Some("Long".to_owned()),
        "short" | "sell" => Some("Short".to_owned()),
        "" => None,
        _ => Some(p.side.clone()),
    }
}

fn position_tags(p: &Position) -> Vec<&'static str> {
    let mut tags = Vec::new();
    if p.is_virtual {
        tags.push("Virtual");
    }
    if p.state == "mixed" {
        tags.push("Mixed");
    }
    if p.state == "unknown" || p.unknown {
        tags.push("Unknown");
    }
    if p.state == "closed" {
        tags.push("Closed");
    }
    tags
}

fn read_positions(state: &AppState, view_id: &str) -> Option<Value> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id && v.kind == "positions")?;
    let show_closed = state.show_closed_positions;
    let Some(account_view) = state.active_account_view() else {
        let (status, notice) = if state.selected_account.is_some() {
            ("loading", "Loading...")
        } else {
            ("no_account", "No account selected")
        };
        return Some(json!({
            "id": view.id,
            "kind": "positions",
            "status": status,
            "stale": false,
            "notice": notice,
            "show_closed": show_closed,
            "rows": null,
        }));
    };

    let stream_status = &account_view.positions.status;
    let items = &account_view.positions.items;
    if *stream_status == StreamStatus::Loading && items.is_empty() {
        return Some(json!({
            "id": view.id,
            "kind": "positions",
            "status": "loading",
            "stale": false,
            "notice": "Loading...",
            "show_closed": show_closed,
            "rows": null,
        }));
    }
    if matches!(
        stream_status,
        StreamStatus::Forbidden
            | StreamStatus::Removed
            | StreamStatus::NotAvailable { .. }
            | StreamStatus::Failed { .. }
    ) && items.is_empty()
    {
        let notice = stream_banner(stream_status).map(|b| b.text.into_owned());
        return Some(json!({
            "id": view.id,
            "kind": "positions",
            "status": stream_status_code(stream_status),
            "stale": stream_status.is_stale(),
            "notice": notice,
            "show_closed": show_closed,
            "rows": null,
        }));
    }

    let (status, stale, notice) = if let Some(b) = stream_banner(stream_status) {
        (
            stream_status_code(stream_status),
            stream_status.is_stale(),
            Some(b.text.into_owned()),
        )
    } else if let Some((code, is_stale, msg)) =
        link_state_override(account_view, state.engine_view.as_ref())
    {
        (code, is_stale, msg)
    } else if *stream_status == StreamStatus::Loading {
        ("loading", false, Some("Loading...".to_owned()))
    } else {
        ("current", false, None)
    };

    let mut filtered: Vec<&Arc<Position>> = items
        .iter()
        .filter(|p| show_closed || p.state != "closed")
        .collect();
    filtered.sort_by(|a, b| {
        let a_closed = a.state == "closed";
        let b_closed = b.state == "closed";
        a_closed
            .cmp(&b_closed)
            .then_with(|| b.ts_opened.cmp(&a.ts_opened))
            .then_with(|| a.position_id.cmp(&b.position_id))
    });

    let rows: Vec<Value> = filtered
        .into_iter()
        .map(|p| {
            let sides = p.sides.as_ref().map(|s| {
                json!({
                    "long": {
                        "quantity": (!s.long.quantity.is_empty()).then_some(&s.long.quantity),
                        "avg_entry": s.long.avg_px_open.as_deref().filter(|v| !v.is_empty()),
                        "unrealized_pnl": s.long.unrealized_pnl.as_deref().filter(|v| !v.is_empty()),
                    },
                    "short": {
                        "quantity": (!s.short.quantity.is_empty()).then_some(&s.short.quantity),
                        "avg_entry": s.short.avg_px_open.as_deref().filter(|v| !v.is_empty()),
                        "unrealized_pnl": s.short.unrealized_pnl.as_deref().filter(|v| !v.is_empty()),
                    },
                })
            });
            let mut row = json!({
                "position_id": p.position_id,
                "symbol": p.symbol,
                "side": position_side_label(p),
                "quantity": (!p.quantity.is_empty()).then_some(&p.quantity),
                "avg_entry": p.avg_px_open.as_deref().filter(|v| !v.is_empty()),
                "unrealized_pnl": p.unrealized_pnl.as_deref().filter(|v| !v.is_empty()),
                "realized_pnl": (!p.realized_pnl.is_empty()).then_some(&p.realized_pnl),
                "state": p.state,
                "virtual": p.is_virtual,
                "unknown": p.unknown || p.state == "unknown",
                "owner": p.owner.as_deref().filter(|v| !v.is_empty()),
                "tags": position_tags(p),
                "ts_opened": p.ts_opened,
                "ts_closed": p.ts_closed,
                "ts_event": p.ts_event,
            });
            if let Some(sides) = sides {
                row["sides"] = sides;
            }
            row
        })
        .collect();

    let rows_value = if rows.is_empty() && status != "current" {
        Value::Null
    } else {
        Value::Array(rows)
    };

    Some(json!({
        "id": view.id,
        "kind": "positions",
        "status": status,
        "stale": stale,
        "notice": notice,
        "show_closed": show_closed,
        "rows": rows_value,
    }))
}

fn read_orders(state: &AppState, view_id: &str) -> Option<Value> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id && v.kind == "orders")?;
    let filter_str = match state.order_filter {
        OrderFilter::Working => "working",
        OrderFilter::All => "all",
    };
    let Some(account_view) = state.active_account_view() else {
        let (status, notice) = if state.selected_account.is_some() {
            ("loading", "Loading...")
        } else {
            ("no_account", "No account selected")
        };
        return Some(json!({
            "id": view.id,
            "kind": "orders",
            "status": status,
            "stale": false,
            "notice": notice,
            "filter": filter_str,
            "rows": null,
        }));
    };

    let ord_status = &account_view.orders.status;
    let ext_status = &account_view.external_orders.status;
    let worst = worst_stream_status([ord_status, ext_status]).expect("two streams");

    let (status, stale, notice) = if worst.is_fault() {
        (
            stream_status_code(worst),
            worst.is_stale(),
            stream_banner(worst).map(|b| b.text.into_owned()),
        )
    } else if let Some((code, is_stale, msg)) =
        link_state_override(account_view, state.engine_view.as_ref())
    {
        (code, is_stale, msg)
    } else if *worst == StreamStatus::Loading {
        ("loading", false, Some("Loading...".to_owned()))
    } else {
        ("current", false, None)
    };

    let (tz, today) = state.display_clock();
    let built = build_order_rows(
        &account_view.orders.items,
        &account_view.external_orders.items,
        state.order_filter,
        &tz,
        today,
    );
    let rows: Vec<Value> = built
        .into_iter()
        .map(|row| {
            let tags: Vec<&str> = row.tags.iter().map(|t| t.label.as_str()).collect();
            json!({
                "id": row.id,
                "ts_ns": row.ts_ns,
                "symbol": row.symbol,
                "side": non_dash(&row.side_label),
                "order_type": non_dash(&row.order_type),
                "quantity": non_dash(&row.quantity),
                "filled": non_dash(&row.filled),
                "price": non_dash(&row.price),
                "trigger": non_dash(&row.trigger),
                "state": row.state,
                "tags": tags,
            })
        })
        .collect();

    let rows_value = if rows.is_empty() && status != "current" {
        Value::Null
    } else {
        Value::Array(rows)
    };

    Some(json!({
        "id": view.id,
        "kind": "orders",
        "status": status,
        "stale": stale,
        "notice": notice,
        "filter": filter_str,
        "rows": rows_value,
    }))
}

fn read_account(state: &AppState, view_id: &str) -> Option<Value> {
    let view = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id && v.kind == "account")?;
    let selected_meta = state
        .selected_account
        .as_deref()
        .and_then(|sel| state.accounts.iter().find(|a| a.path == sel));
    let account_view = state.active_account_view();

    if selected_meta.is_none() && account_view.is_none() {
        return Some(json!({
            "id": view.id,
            "kind": "account",
            "status": "no_account",
            "stale": false,
            "notice": "No account selected",
            "account": null,
            "name": null,
            "broker": null,
            "environment": null,
            "currency": null,
            "balance": null,
            "balance_ts_ns": null,
            "link_state": null,
            "link_connection": null,
            "open_positions": null,
            "working_orders": null,
        }));
    }

    let summary =
        build_account_summary_with_engine(selected_meta, account_view, state.engine_view.as_ref());
    if summary.is_loading {
        return Some(json!({
            "id": view.id,
            "kind": "account",
            "status": "loading",
            "stale": false,
            "notice": "Loading...",
            "account": state.selected_account,
            "name": non_dash(&summary.name),
            "broker": non_dash(&summary.broker),
            "environment": non_dash(&summary.environment),
            "currency": non_dash(&summary.currency),
            "balance": null,
            "balance_ts_ns": null,
            "link_state": null,
            "link_connection": null,
            "open_positions": null,
            "working_orders": null,
        }));
    }

    let (status, stale, notice) = if let Some(av) = account_view {
        if let Some((code, is_stale, msg)) = link_state_override(av, state.engine_view.as_ref()) {
            (code, is_stale, msg)
        } else if let Some(b) = stream_banner(&av.balance.status) {
            (
                stream_status_code(&av.balance.status),
                av.balance.status.is_stale(),
                Some(b.text.into_owned()),
            )
        } else if av.balance.status == StreamStatus::Loading
            && av.balance.value.is_none()
            && av.positions.status == StreamStatus::Loading
            && av.orders.status == StreamStatus::Loading
        {
            ("loading", false, Some("Loading...".to_owned()))
        } else if let Some(b) = &summary.banner {
            (
                "stale",
                b.tone != BannerTone::Quiet,
                Some(b.text.clone().into_owned()),
            )
        } else {
            ("current", false, None)
        }
    } else {
        ("loading", false, Some("Loading...".to_owned()))
    };

    let open_positions = non_dash(&summary.open_positions).and_then(|s| s.parse::<usize>().ok());
    let working_orders = non_dash(&summary.working_orders).and_then(|s| s.parse::<usize>().ok());
    let balance_ts_ns = account_view
        .and_then(|av| av.balance.value.as_ref())
        .map(|b| b.ts_event);

    Some(json!({
        "id": view.id,
        "kind": "account",
        "status": status,
        "stale": stale,
        "notice": notice,
        "account": account_view
            .map(|av| av.account.as_str())
            .or(state.selected_account.as_deref()),
        "name": non_dash(&summary.name),
        "broker": non_dash(&summary.broker),
        "environment": non_dash(&summary.environment),
        "currency": non_dash(&summary.currency),
        "balance": non_dash(&summary.balance),
        "balance_ts_ns": balance_ts_ns,
        "link_state": non_dash(&summary.link_state),
        "link_connection": non_dash(&summary.link_connection),
        "open_positions": open_positions,
        "working_orders": working_orders,
    }))
}

pub(super) fn read_view(state: &AppState, charts: &Charts, view_id: &str) -> Option<Value> {
    let kind = state
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.id == view_id)?
        .kind
        .as_str();
    match kind {
        "chart" => {
            chart_snapshot(state, charts, view_id).map(|snap| chart_full_value(&snap, false))
        }
        "watchlist" => read_watchlist(state, view_id),
        "positions" => read_positions(state, view_id),
        "orders" => read_orders(state, view_id),
        "account" => read_account(state, view_id),
        _ => None,
    }
}
