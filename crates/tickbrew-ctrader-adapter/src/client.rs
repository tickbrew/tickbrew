//! The cTrader NautilusTrader data client: instruments and tick-level quotes.

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use anyhow::{anyhow, bail};
use async_trait::async_trait;
use nautilus_common::cache::CacheView;
use nautilus_common::clients::DataClient;
use nautilus_common::clock::Clock;
use nautilus_common::factories::{ClientConfig, DataClientFactory};
use nautilus_common::live::runner::try_get_data_event_sender;
use nautilus_common::live::sender::EventSender;
use nautilus_common::messages::DataEvent;
use nautilus_common::messages::data::{SubscribeQuotes, UnsubscribeQuotes};
use nautilus_core::UnixNanos;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::data::{Data, QuoteTick};
use nautilus_model::identifiers::{ClientId, InstrumentId, Venue};
use nautilus_model::instruments::{Instrument, InstrumentAny};
use nautilus_model::types::{Price, Quantity};
use tickbrew_ctrader::convert::{ms_to_ns, price_from_e5};
use tickbrew_ctrader::pb::ProtoOaSpotEvent;
use tickbrew_ctrader::session::{ConnState, Session, SessionError, SessionEvent};
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::instruments::{CatalogEntry, LoadedInstrument, load_instruments};

/// Shared handle the engine keeps to read the catalog entries after the client connected.
pub type CatalogHandle = Arc<Mutex<Vec<CatalogEntry>>>;

/// Counters for ticks the client could not turn into quotes. Nothing is dropped silently:
/// every rejected or lost spot is counted here and logged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    pub quotes_published: u64,
    /// Spots without a server timestamp (the session requests timestamps, so this points at a
    /// venue problem). They are not published with an invented time.
    pub spots_without_timestamp: u64,
    /// Spots whose prices or timestamp could not be converted.
    pub spots_invalid: u64,
    /// Session events lost because this client fell behind; the real tick loss is at least this.
    pub events_lagged: u64,
}

#[derive(Default)]
struct Counters {
    quotes_published: AtomicU64,
    spots_without_timestamp: AtomicU64,
    spots_invalid: AtomicU64,
    events_lagged: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> Stats {
        Stats {
            quotes_published: self.quotes_published.load(Ordering::Relaxed),
            spots_without_timestamp: self.spots_without_timestamp.load(Ordering::Relaxed),
            spots_invalid: self.spots_invalid.load(Ordering::Relaxed),
            events_lagged: self.events_lagged.load(Ordering::Relaxed),
        }
    }
}

/// Plain configuration: the venue and client id come from the engine's mapping, the session is
/// shared with the execution client.
#[derive(Clone)]
pub struct CtraderDataClientConfig {
    pub client_id: ClientId,
    pub venue: Venue,
    /// `ctidTraderAccountId` of the session's account (requests carry it).
    pub ctid_trader_account_id: i64,
    /// Venue symbol names to resolve and publish.
    pub symbols: Vec<String>,
    pub session: Session,
    /// Filled when the client connects; clone it before handing the config over.
    pub catalog: CatalogHandle,
}

impl CtraderDataClientConfig {
    pub fn new(client_id: ClientId, venue: Venue, ctid_trader_account_id: i64, symbols: Vec<String>, session: Session) -> Self {
        Self { client_id, venue, ctid_trader_account_id, symbols, session, catalog: CatalogHandle::default() }
    }
}

impl std::fmt::Debug for CtraderDataClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CtraderDataClientConfig")
            .field("client_id", &self.client_id)
            .field("venue", &self.venue)
            .field("ctid_trader_account_id", &self.ctid_trader_account_id)
            .field("symbols", &self.symbols)
            .finish_non_exhaustive()
    }
}

impl ClientConfig for CtraderDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Per subscribed symbol: how to convert and the last known sides.
struct Sub {
    instrument_id: InstrumentId,
    digits: u32,
    size_precision: u8,
    bid: Option<Price>,
    ask: Option<Price>,
}

#[derive(Default)]
struct State {
    subs: HashMap<i64, Sub>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

enum Cmd {
    Subscribe(Vec<i64>),
    Unsubscribe(Vec<i64>),
}

pub struct CtraderDataClient {
    config: CtraderDataClientConfig,
    sender: EventSender<DataEvent>,
    instruments: Vec<LoadedInstrument>,
    state: Arc<Mutex<State>>,
    counters: Arc<Counters>,
    active: bool,
    cmd: Option<mpsc::UnboundedSender<Cmd>>,
    tasks: Vec<JoinHandle<()>>,
}

impl CtraderDataClient {
    /// # Errors
    /// Fails outside a NautilusTrader runner (no data event sender is installed).
    pub fn new(config: CtraderDataClientConfig) -> anyhow::Result<Self> {
        let sender = try_get_data_event_sender().ok_or_else(|| anyhow!("the data event sender is not initialized"))?;
        Ok(Self { config, sender, instruments: Vec::new(), state: Arc::default(), counters: Arc::default(), active: false, cmd: None, tasks: Vec::new() })
    }

    /// Instruments resolved by `connect`, with their catalog entries.
    #[must_use]
    pub fn instruments(&self) -> &[LoadedInstrument] {
        &self.instruments
    }

    #[must_use]
    pub fn stats(&self) -> Stats {
        self.counters.snapshot()
    }

    fn send(&self, data: Data) {
        if let Err(e) = self.sender.send(DataEvent::Data(data)) {
            log::error!("failed to emit data event: {e}");
        }
    }

    fn abort_tasks(&mut self) {
        for t in self.tasks.drain(..) {
            t.abort();
        }
        self.cmd = None;
    }
}

fn clear_sides(state: &Mutex<State>) {
    for sub in lock(state).subs.values_mut() {
        sub.bid = None;
        sub.ask = None;
    }
}

/// Turns one spot into at most one quote. The sides of a one-sided spot complete from the last
/// known ones; nothing is produced until both are known.
fn quote_from_spot(sub: &mut Sub, spot: &ProtoOaSpotEvent, ts_init: UnixNanos, counters: &Counters) -> Option<QuoteTick> {
    let Some(ts_ms) = spot.timestamp else {
        counters.spots_without_timestamp.fetch_add(1, Ordering::Relaxed);
        log::warn!("spot for {} without a server timestamp was not published", sub.instrument_id);
        return None;
    };
    let side = |raw: Option<u64>| -> Result<Option<Price>, ()> {
        let Some(raw) = raw else { return Ok(None) };
        let d = i64::try_from(raw).ok().and_then(|r| price_from_e5(r, sub.digits)).ok_or(())?;
        Price::from_decimal_dp(d, sub.digits as u8).map(Some).map_err(|_| ())
    };
    let ts_event = ms_to_ns(ts_ms).and_then(|n| u64::try_from(n).ok());
    let (bid, ask, Some(ts_event)) = (side(spot.bid), side(spot.ask), ts_event) else {
        counters.spots_invalid.fetch_add(1, Ordering::Relaxed);
        log::error!("spot for {} could not be converted and was not published", sub.instrument_id);
        return None;
    };
    let (Ok(bid), Ok(ask)) = (bid, ask) else {
        counters.spots_invalid.fetch_add(1, Ordering::Relaxed);
        log::error!("spot for {} could not be converted and was not published", sub.instrument_id);
        return None;
    };
    if bid.is_some() {
        sub.bid = bid;
    }
    if ask.is_some() {
        sub.ask = ask;
    }
    let (bid, ask) = (sub.bid?, sub.ask?);
    let size = Quantity::zero(sub.size_precision);
    Some(QuoteTick::new(sub.instrument_id, bid, ask, size, size, UnixNanos::from(ts_event), ts_init))
}

async fn pump(mut events: broadcast::Receiver<SessionEvent>, state: Arc<Mutex<State>>, counters: Arc<Counters>, sender: EventSender<DataEvent>) {
    let clock = get_atomic_clock_realtime();
    loop {
        match events.recv().await {
            Ok(SessionEvent::Spot(spot)) => {
                let ts_init = clock.get_time_ns();
                let quote = lock(&state).subs.get_mut(&spot.symbol_id).and_then(|sub| quote_from_spot(sub, &spot, ts_init, &counters));
                if let Some(q) = quote {
                    if sender.send(DataEvent::Data(Data::Quote(q))).is_err() {
                        log::error!("data event receiver closed; stopping the quote pump");
                        return;
                    }
                    counters.quotes_published.fetch_add(1, Ordering::Relaxed);
                }
            }
            // Quotes must never pair sides across a reconnect.
            Ok(SessionEvent::Disconnected) => clear_sides(&state),
            Ok(_) => {}
            Err(broadcast::error::RecvError::Lagged(n)) => {
                counters.events_lagged.fetch_add(n, Ordering::Relaxed);
                log::error!("the data client fell behind the session and lost {n} events; ticks are missing");
                clear_sides(&state);
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

async fn commands(session: Session, mut rx: mpsc::UnboundedReceiver<Cmd>, state: Arc<Mutex<State>>) {
    while let Some(cmd) = rx.recv().await {
        let (ids, result, subscribing) = match cmd {
            Cmd::Subscribe(ids) => {
                let r = session.subscribe_spots(ids.clone()).await.map(|_| ());
                (ids, r, true)
            }
            Cmd::Unsubscribe(ids) => {
                let r = session.unsubscribe_spots(ids.clone()).await.map(|_| ());
                (ids, r, false)
            }
        };
        let Err(e) = result else { continue };
        log::error!("spot {} for symbols {ids:?} failed: {e}", if subscribing { "subscription" } else { "unsubscription" });
        // An unknown outcome stays subscribed (the session records late answers); a refused or
        // unsent subscription is not active, so its state goes away.
        if subscribing && !matches!(e, SessionError::UnknownOutcome { .. }) {
            let mut st = lock(&state);
            for id in ids {
                st.subs.remove(&id);
            }
        }
    }
}

#[async_trait(?Send)]
impl DataClient for CtraderDataClient {
    fn client_id(&self) -> ClientId {
        self.config.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(self.config.venue)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.active = false;
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        clear_sides(&self.state);
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.active = false;
        lock(&self.state).subs.clear();
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.active && self.config.session.state() == ConnState::Connected
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.active {
            return Ok(());
        }
        let ts_init = get_atomic_clock_realtime().get_time_ns();
        let cfg = &self.config;
        self.instruments = load_instruments(&cfg.session, cfg.ctid_trader_account_id, cfg.venue, &cfg.symbols, ts_init).await?;
        *lock(&cfg.catalog) = self.instruments.iter().map(|i| i.catalog.clone()).collect();
        for loaded in &self.instruments {
            self.send(Data::Instrument(Box::new(loaded.instrument.clone())));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        // Subscribe to session events before any spot subscription can be sent.
        let events = self.config.session.subscribe_events();
        self.tasks.push(tokio::spawn(pump(events, self.state.clone(), self.counters.clone(), self.sender.clone())));
        self.tasks.push(tokio::spawn(commands(self.config.session.clone(), rx, self.state.clone())));
        self.cmd = Some(tx);
        self.active = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.abort_tasks();
        self.active = false;
        lock(&self.state).subs.clear();
        Ok(())
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        let Some(tx) = self.cmd.clone() else { bail!("the cTrader data client is not connected") };
        let mut ids = Vec::new();
        {
            let mut st = lock(&self.state);
            for instrument_id in &cmd.instrument_ids {
                let loaded = self
                    .instruments
                    .iter()
                    .find(|l| l.instrument.id() == *instrument_id)
                    .ok_or_else(|| anyhow!("{instrument_id} is not a configured cTrader instrument"))?;
                let InstrumentAny::Cfd(cfd) = &loaded.instrument else { bail!("{instrument_id} is not a CFD") };
                if !st.subs.contains_key(&loaded.symbol_id) {
                    st.subs.insert(loaded.symbol_id, Sub { instrument_id: *instrument_id, digits: u32::from(cfd.price_precision), size_precision: cfd.size_precision, bid: None, ask: None });
                    ids.push(loaded.symbol_id);
                }
            }
        }
        if !ids.is_empty() {
            tx.send(Cmd::Subscribe(ids)).map_err(|_| anyhow!("the cTrader data client is shutting down"))?;
        }
        Ok(())
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        let Some(tx) = self.cmd.clone() else { bail!("the cTrader data client is not connected") };
        let mut ids = Vec::new();
        {
            let mut st = lock(&self.state);
            for instrument_id in &cmd.instrument_ids {
                if let Some(loaded) = self.instruments.iter().find(|l| l.instrument.id() == *instrument_id) {
                    if st.subs.remove(&loaded.symbol_id).is_some() {
                        ids.push(loaded.symbol_id);
                    }
                }
            }
        }
        if !ids.is_empty() {
            tx.send(Cmd::Unsubscribe(ids)).map_err(|_| anyhow!("the cTrader data client is shutting down"))?;
        }
        Ok(())
    }
}

/// Registers the cTrader data client with a NautilusTrader node.
#[derive(Debug, Default)]
pub struct CtraderDataClientFactory;

impl DataClientFactory for CtraderDataClientFactory {
    fn create(&self, _name: &str, config: &dyn ClientConfig, _cache: CacheView, _clock: Rc<RefCell<dyn Clock>>) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config.as_any().downcast_ref::<CtraderDataClientConfig>().ok_or_else(|| anyhow!("CtraderDataClientFactory needs a CtraderDataClientConfig"))?.clone();
        Ok(Box::new(CtraderDataClient::new(config)?))
    }

    fn name(&self) -> &str {
        "CTRADER"
    }

    fn config_type(&self) -> &str {
        "CtraderDataClientConfig"
    }
}
