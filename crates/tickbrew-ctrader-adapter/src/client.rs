//! The cTrader NautilusTrader data client: instruments and tick-level quotes.

use std::any::Any;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap};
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
use tickbrew_ctrader::session::{ConnState, Session, SessionError, SpotFeed};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::instruments::{CatalogEntry, LoadedInstrument, SharedInstruments};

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
    /// Spot subscriptions the venue definitively refused (they are no longer desired).
    pub subscriptions_refused: u64,
}

#[derive(Default)]
struct Counters {
    quotes_published: AtomicU64,
    spots_without_timestamp: AtomicU64,
    spots_invalid: AtomicU64,
    subscriptions_refused: AtomicU64,
}

impl Counters {
    fn snapshot(&self) -> Stats {
        Stats {
            quotes_published: self.quotes_published.load(Ordering::Relaxed),
            spots_without_timestamp: self.spots_without_timestamp.load(Ordering::Relaxed),
            spots_invalid: self.spots_invalid.load(Ordering::Relaxed),
            subscriptions_refused: self.subscriptions_refused.load(Ordering::Relaxed),
        }
    }
}

/// Plain configuration: the venue and client id come from the engine's mapping, the session is
/// shared with the execution client.
#[derive(Clone)]
pub struct CtraderDataClientConfig {
    pub client_id: ClientId,
    pub venue: Venue,
    /// Venue symbol names to resolve and publish.
    pub symbols: Vec<String>,
    pub session: Session,
    /// Filled when the client connects; clone it before handing the config over.
    pub catalog: CatalogHandle,
    /// The resolved symbols, shared with the execution client of the same account.
    pub instruments: Arc<SharedInstruments>,
}

impl CtraderDataClientConfig {
    /// The account comes from the session (`Session::account`), never from this configuration.
    pub fn new(client_id: ClientId, venue: Venue, symbols: Vec<String>, session: Session) -> Self {
        let instruments = SharedInstruments::new(session.clone(), venue, symbols.clone());
        Self {
            client_id,
            venue,
            symbols,
            session,
            catalog: CatalogHandle::default(),
            instruments,
        }
    }
}

impl std::fmt::Debug for CtraderDataClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CtraderDataClientConfig")
            .field("client_id", &self.client_id)
            .field("venue", &self.venue)
            .field("symbols", &self.symbols)
            .finish_non_exhaustive()
    }
}

impl ClientConfig for CtraderDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Per desired symbol: how to convert and the last known sides.
struct Sub {
    instrument_id: InstrumentId,
    digits: u32,
    size_precision: u8,
    bid: Option<Price>,
    ask: Option<Price>,
    /// Identifies this subscription; a stale command result never touches a newer one.
    generation: u64,
    /// The venue accepted the subscription (an `ALREADY_SUBSCRIBED` answer counts). The session
    /// re-subscribes confirmed symbols after a reconnect; the others are sent again on `Connected`.
    confirmed: bool,
}

/// `subs` holds the desired quote subscriptions: what NautilusTrader asked for and has not
/// withdrawn. An entry leaves only through an unsubscribe, `disconnect`, `stop`, `dispose` or a
/// definitive venue refusal, never because the socket was down or an outcome is unknown.
#[derive(Default)]
struct State {
    subs: HashMap<i64, Sub>,
    next_generation: u64,
    /// Symbols no longer desired whose unsubscribe has not been confirmed: queued, not delivered
    /// (outcome unknown) or waiting for the socket. `Cmd::Unsubscribe`, `Cmd::Resync`,
    /// `stop`, `dispose` and `disconnect` release them; a symbol desired again leaves the set.
    stale: BTreeSet<i64>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

enum Cmd {
    /// `(symbol id, generation)`
    Subscribe(Vec<(i64, u64)>),
    /// Release the symbols in `State::stale` that are not desired.
    Unsubscribe,
    /// The session reconnected: send what is desired but not confirmed, undo stale subscriptions.
    Resync,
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
    /// Releases of `stop`/`dispose` still running; `connect` waits for them before it sends anything.
    releases: Vec<JoinHandle<()>>,
}

impl CtraderDataClient {
    /// # Errors
    /// Fails outside a NautilusTrader runner (no data event sender is installed).
    pub fn new(config: CtraderDataClientConfig) -> anyhow::Result<Self> {
        let sender = try_get_data_event_sender()
            .ok_or_else(|| anyhow!("the data event sender is not initialized"))?;
        Ok(Self {
            config,
            sender,
            instruments: Vec::new(),
            state: Arc::default(),
            counters: Arc::default(),
            active: false,
            cmd: None,
            tasks: Vec::new(),
            releases: Vec::new(),
        })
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

    /// Forgets every desired subscription and cached side; returns the symbols to release on
    /// the session.
    /// `stop` and `dispose` are synchronous: the unsubscribe on the session runs as a short
    /// detached task.
    fn release_all_detached(&mut self) {
        self.abort_tasks();
        self.active = false;
        let ids = self.take_subscriptions();
        if ids.is_empty() {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let session = self.config.session.clone();
                self.releases
                    .push(handle.spawn(async move { release(&session, ids).await }));
            }
            Err(_) => log::error!("no runtime to unsubscribe spots {ids:?} on the session"),
        }
    }

    fn take_subscriptions(&mut self) -> Vec<i64> {
        let mut st = lock(&self.state);
        // Desired and not yet released symbols alike stay subscribed on the shared session.
        let ids = st
            .subs
            .keys()
            .chain(st.stale.iter())
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        st.subs.clear();
        st.stale.clear();
        ids
    }
}

impl Drop for CtraderDataClient {
    fn drop(&mut self) {
        self.abort_tasks();
    }
}

/// Releases `ids` on the shared session, best effort: the session outlives this client and a
/// symbol left subscribed there would answer the next subscribe with `ALREADY_SUBSCRIBED`.
async fn release(session: &Session, ids: Vec<i64>) {
    if ids.is_empty() {
        return;
    }
    if let Err(e) = session.release_spots(ids.clone()).await {
        log::error!("could not unsubscribe spots {ids:?} on the session: {e}");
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
fn quote_from_spot(
    sub: &mut Sub,
    spot: &ProtoOaSpotEvent,
    ts_init: UnixNanos,
    counters: &Counters,
) -> Option<QuoteTick> {
    // A spot that carries no side changes nothing: it must not republish the cached quote.
    if spot.bid.is_none() && spot.ask.is_none() {
        return None;
    }
    // A rejected spot carried a side the client cannot place, so the cached sides are stale.
    let reject = |sub: &mut Sub| {
        sub.bid = None;
        sub.ask = None;
    };
    let Some(ts_ms) = spot.timestamp else {
        reject(sub);
        counters
            .spots_without_timestamp
            .fetch_add(1, Ordering::Relaxed);
        log::warn!(
            "spot for {} without a server timestamp was not published",
            sub.instrument_id
        );
        return None;
    };
    let side = |raw: Option<u64>| -> Result<Option<Price>, ()> {
        let Some(raw) = raw else { return Ok(None) };
        let d = i64::try_from(raw)
            .ok()
            .and_then(|r| price_from_e5(r, sub.digits))
            .ok_or(())?;
        Price::from_decimal_dp(d, sub.digits as u8)
            .map(Some)
            .map_err(|_| ())
    };
    let ts_event = ms_to_ns(ts_ms).and_then(|n| u64::try_from(n).ok());
    let (bid, ask, Some(ts_event)) = (side(spot.bid), side(spot.ask), ts_event) else {
        reject(sub);
        counters.spots_invalid.fetch_add(1, Ordering::Relaxed);
        log::error!(
            "spot for {} could not be converted and was not published",
            sub.instrument_id
        );
        return None;
    };
    let (Ok(bid), Ok(ask)) = (bid, ask) else {
        reject(sub);
        counters.spots_invalid.fetch_add(1, Ordering::Relaxed);
        log::error!(
            "spot for {} could not be converted and was not published",
            sub.instrument_id
        );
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
    Some(QuoteTick::new(
        sub.instrument_id,
        bid,
        ask,
        size,
        size,
        UnixNanos::from(ts_event),
        ts_init,
    ))
}

/// Reads the session's spot feed (lossless and ordered) and turns every spot into at most one quote for
/// NautilusTrader's data event sender (an unbounded channel: nothing is dropped there either).
async fn pump(
    mut feed: mpsc::UnboundedReceiver<SpotFeed>,
    state: Arc<Mutex<State>>,
    counters: Arc<Counters>,
    sender: EventSender<DataEvent>,
    cmd: mpsc::UnboundedSender<Cmd>,
) {
    let clock = get_atomic_clock_realtime();
    while let Some(item) = feed.recv().await {
        match item {
            SpotFeed::Spot(spot) => {
                let ts_init = clock.get_time_ns();
                let quote = lock(&state)
                    .subs
                    .get_mut(&spot.symbol_id)
                    .and_then(|sub| quote_from_spot(sub, &spot, ts_init, &counters));
                if let Some(q) = quote {
                    if sender.send(DataEvent::Data(Data::Quote(q))).is_err() {
                        log::error!("data event receiver closed; stopping the quote pump");
                        return;
                    }
                    counters.quotes_published.fetch_add(1, Ordering::Relaxed);
                }
            }
            // Quotes must never pair sides across a reconnect. The feed is ordered, so every spot of the old
            // connection has been handled by the time this marker arrives.
            SpotFeed::Disconnected => clear_sides(&state),
            SpotFeed::Connected => {
                // Subscriptions requested while the socket was down were never sent.
                if cmd.send(Cmd::Resync).is_err() {
                    return;
                }
            }
        }
    }
}

fn is_already_subscribed(e: &SessionError) -> bool {
    matches!(e, SessionError::Remote { code, .. } if code.eq_ignore_ascii_case("ALREADY_SUBSCRIBED"))
}

async fn subscribe(
    session: &Session,
    state: &Mutex<State>,
    counters: &Counters,
    items: Vec<(i64, u64)>,
) {
    if items.is_empty() {
        return;
    }
    let ids: Vec<i64> = items.iter().map(|&(id, _)| id).collect();
    let result = session.subscribe_spots(ids.clone()).await;
    // An answer to a batch names no symbol (a refusal, or ALREADY_SUBSCRIBED for some of them): one
    // symbol must not decide for the others, so each is resolved on its own.
    if items.len() > 1 && matches!(&result, Err(SessionError::Remote { .. })) {
        log::warn!(
            "the venue answered the spot subscription for symbols {ids:?} with an error; retrying one symbol at a time"
        );
        for item in items {
            let single = session.subscribe_spots(vec![item.0]).await;
            settle_subscribe(state, counters, vec![item], single);
        }
        return;
    }
    settle_subscribe(state, counters, items, result);
}

fn settle_subscribe<T>(
    state: &Mutex<State>,
    counters: &Counters,
    items: Vec<(i64, u64)>,
    result: Result<T, SessionError>,
) {
    let mut st = lock(state);
    match result {
        Ok(_) => confirm(&mut st, &items),
        Err(e) if is_already_subscribed(&e) => confirm(&mut st, &items),
        // A definitive refusal: the venue will not serve this subscription, so it is no longer desired.
        Err(e @ SessionError::Remote { .. }) => {
            for (id, generation) in items {
                if st.subs.get(&id).is_some_and(|s| s.generation == generation) {
                    if let Some(sub) = st.subs.remove(&id) {
                        counters
                            .subscriptions_refused
                            .fetch_add(1, Ordering::Relaxed);
                        log::error!(
                            "the venue refused the spot subscription for {}: {e}",
                            sub.instrument_id
                        );
                    }
                }
            }
        }
        // Socket down, not sent or outcome unknown: the subscription stays desired and is sent
        // again after the next reconnect.
        Err(e) => {
            let ids: Vec<i64> = items.iter().map(|&(id, _)| id).collect();
            log::error!(
                "spot subscription for symbols {ids:?} did not complete: {e}; it stays desired"
            );
        }
    }
}

fn confirm(st: &mut State, items: &[(i64, u64)]) {
    for &(id, generation) in items {
        if let Some(sub) = st.subs.get_mut(&id).filter(|s| s.generation == generation) {
            sub.confirmed = true;
        }
    }
}

/// Unsubscribes the stale symbols that are not desired again. A symbol desired again leaves the
/// set untouched on the venue: the unsubscribe was queued before the client wanted it back.
async fn release_stale(session: &Session, state: &Mutex<State>) {
    let ids: Vec<i64> = {
        let mut st = lock(state);
        let ids = st
            .stale
            .iter()
            .copied()
            .filter(|id| !st.subs.contains_key(id))
            .collect();
        st.stale.clear();
        ids
    };
    if ids.is_empty() {
        return;
    }
    let Err(e) = session.release_spots(ids.clone()).await else {
        return;
    };
    log::error!("spot unsubscription for symbols {ids:?} failed: {e}");
    // Not delivered: the session may still hold them and re-subscribe after a reconnect.
    if matches!(
        e,
        SessionError::Disconnected | SessionError::UnknownOutcome { .. }
    ) {
        let mut st = lock(state);
        for id in ids {
            if !st.subs.contains_key(&id) {
                st.stale.insert(id);
            }
        }
    }
}

async fn commands(
    session: Session,
    mut rx: mpsc::UnboundedReceiver<Cmd>,
    state: Arc<Mutex<State>>,
    counters: Arc<Counters>,
) {
    while let Some(cmd) = rx.recv().await {
        match cmd {
            Cmd::Subscribe(items) => subscribe(&session, &state, &counters, items).await,
            Cmd::Unsubscribe => release_stale(&session, &state).await,
            Cmd::Resync => {
                release_stale(&session, &state).await;
                let pending: Vec<(i64, u64)> = lock(&state)
                    .subs
                    .iter()
                    .filter(|(_, s)| !s.confirmed)
                    .map(|(&id, s)| (id, s.generation))
                    .collect();
                subscribe(&session, &state, &counters, pending).await;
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
        self.release_all_detached();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        clear_sides(&self.state);
        Ok(())
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.release_all_detached();
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.active && self.config.session.state() == ConnState::Connected
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        // A release of an earlier `stop` must reach the venue before anything new is sent.
        for release in self.releases.drain(..) {
            let _ = release.await;
        }
        if self.active {
            return Ok(());
        }
        let cfg = &self.config;
        self.instruments = cfg.instruments.get().await?.to_vec();
        *lock(&cfg.catalog) = self.instruments.iter().map(|i| i.catalog.clone()).collect();
        for loaded in &self.instruments {
            self.send(Data::Instrument(Box::new(loaded.instrument.clone())));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        // Nothing cached before this connection may pair with a later spot.
        clear_sides(&self.state);
        // Subscribe to the spot feed before any spot subscription can be sent.
        let feed = self.config.session.subscribe_spot_feed();
        self.tasks.push(tokio::spawn(pump(
            feed,
            self.state.clone(),
            self.counters.clone(),
            self.sender.clone(),
            tx.clone(),
        )));
        self.tasks.push(tokio::spawn(commands(
            self.config.session.clone(),
            rx,
            self.state.clone(),
            self.counters.clone(),
        )));
        self.cmd = Some(tx);
        self.active = true;
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        // A release of an earlier `stop` must reach the venue before disconnect returns.
        for release in self.releases.drain(..) {
            let _ = release.await;
        }
        self.abort_tasks();
        self.active = false;
        let ids = self.take_subscriptions();
        release(&self.config.session, ids).await;
        Ok(())
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        let Some(tx) = self.cmd.clone() else {
            bail!("the cTrader data client is not connected")
        };
        // Resolve and validate everything before touching the desired state.
        let mut resolved = Vec::new();
        for instrument_id in &cmd.instrument_ids {
            let loaded = self
                .instruments
                .iter()
                .find(|l| l.instrument.id() == *instrument_id)
                .ok_or_else(|| anyhow!("{instrument_id} is not a configured cTrader instrument"))?;
            let InstrumentAny::Cfd(cfd) = &loaded.instrument else {
                bail!("{instrument_id} is not a CFD")
            };
            resolved.push((
                loaded.symbol_id,
                *instrument_id,
                u32::from(cfd.price_precision),
                cfd.size_precision,
            ));
        }
        let mut items = Vec::new();
        {
            let mut st = lock(&self.state);
            for (symbol_id, instrument_id, digits, size_precision) in resolved {
                if st.subs.contains_key(&symbol_id) {
                    continue;
                }
                st.next_generation += 1;
                let generation = st.next_generation;
                st.subs.insert(
                    symbol_id,
                    Sub {
                        instrument_id,
                        digits,
                        size_precision,
                        bid: None,
                        ask: None,
                        generation,
                        confirmed: false,
                    },
                );
                items.push((symbol_id, generation));
            }
        }
        if !items.is_empty() {
            if let Err(e) = tx.send(Cmd::Subscribe(items.clone())) {
                // Nothing was sent: roll back what this call inserted.
                let Cmd::Subscribe(items) = e.0 else {
                    unreachable!()
                };
                let mut st = lock(&self.state);
                for (id, generation) in items {
                    if st.subs.get(&id).is_some_and(|s| s.generation == generation) {
                        st.subs.remove(&id);
                    }
                }
                bail!("the cTrader data client is shutting down");
            }
        }
        Ok(())
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        let Some(tx) = self.cmd.clone() else {
            bail!("the cTrader data client is not connected")
        };
        let mut ids = Vec::new();
        {
            let mut st = lock(&self.state);
            for instrument_id in &cmd.instrument_ids {
                if let Some(loaded) = self
                    .instruments
                    .iter()
                    .find(|l| l.instrument.id() == *instrument_id)
                {
                    if st.subs.remove(&loaded.symbol_id).is_some() {
                        // Stale until the venue confirms: a stop before the command runs still releases it.
                        st.stale.insert(loaded.symbol_id);
                        ids.push(loaded.symbol_id);
                    }
                }
            }
        }
        if !ids.is_empty() {
            tx.send(Cmd::Unsubscribe)
                .map_err(|_| anyhow!("the cTrader data client is shutting down"))?;
        }
        Ok(())
    }
}

/// Registers the cTrader data client with a NautilusTrader node.
#[derive(Debug, Default)]
pub struct CtraderDataClientFactory;

impl DataClientFactory for CtraderDataClientFactory {
    fn create(
        &self,
        _name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<CtraderDataClientConfig>()
            .ok_or_else(|| anyhow!("CtraderDataClientFactory needs a CtraderDataClientConfig"))?
            .clone();
        Ok(Box::new(CtraderDataClient::new(config)?))
    }

    fn name(&self) -> &str {
        "CTRADER"
    }

    fn config_type(&self) -> &str {
        "CtraderDataClientConfig"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A connection marker on the feed asks for a resync, or a subscription made while the socket was down is
    /// never sent; nothing can swallow it (the feed is lossless).
    #[tokio::test]
    async fn a_connected_marker_triggers_a_resync() {
        let (feed_tx, feed_rx) = mpsc::unbounded_channel();
        let (data_tx, _data_rx) = mpsc::unbounded_channel::<DataEvent>();
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(pump(
            feed_rx,
            Arc::default(),
            Arc::default(),
            data_tx.into(),
            cmd_tx,
        ));
        feed_tx.send(SpotFeed::Disconnected).unwrap();
        feed_tx.send(SpotFeed::Connected).unwrap();
        let cmd = tokio::time::timeout(std::time::Duration::from_secs(2), cmd_rx.recv())
            .await
            .expect("no command in time")
            .expect("command channel closed");
        assert!(
            matches!(cmd, Cmd::Resync),
            "a connected marker must trigger a resync"
        );
        task.abort();
    }
}
