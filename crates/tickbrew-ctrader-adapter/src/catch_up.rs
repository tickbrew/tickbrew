//! Read-only recovery of an account after lost execution events.
use super::*;
use std::collections::{HashSet, VecDeque};
use std::sync::{MutexGuard, PoisonError};
use std::time::Duration;
use tickbrew_ctrader::session::{ConnState, next_backoff};
use tokio::sync::{Notify, broadcast, oneshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AccountLinkState {
    #[default]
    Current,
    CatchingUp,
    Incomplete,
}

/// An order the node holds as not ended, including submissions without a venue id.
#[derive(Debug, Clone)]
pub struct CatchUpOrder {
    pub venue_order_id: Option<i64>,
    pub client_order_id: ClientOrderId,
    /// Set only when this order closes the position; same-side adds carry no close id.
    pub close_position_id: Option<i64>,
}

/// Read the comparison again before deciding: events can add touched positions after hand-over.
#[derive(Debug, Clone)]
pub struct CatchUpComparison {
    pub generation: u64,
    pub snapshot: ProtoOaReconcileRes,
    pub touched_positions: HashSet<i64>,
    /// Native netting cache ids need not be venue position ids.
    pub touched_symbols: HashSet<i64>,
}

#[derive(Debug, Default)]
struct Shared {
    state: AccountLinkState,
    node_attached: bool,
    orders: Option<oneshot::Sender<Vec<CatchUpOrder>>>,
    comparison: Option<CatchUpComparison>,
    generation: u64,
    permanent: bool,
    /// The startup left out a deal of an open order, which no catch-up hands over: nothing but a
    /// restart of the engine clears it.
    startup_left_out: bool,
    complete_ms: Option<i64>,
    /// Start of the startup's deal window: only the startup decides about deals older than it.
    window_from_ms: Option<i64>,
    startup: Option<ProtoOaReconcileRes>,
    delivered_deals: HashSet<i64>,
    startup_deals: HashSet<i64>,
    started: bool,
}

/// One per account, shared like `SharedOwners`. The node polls `take_order_request` and
/// `comparison` on its own thread, applies reports, then supplies a verdict within two seconds.
/// Without an attached node the adapter hands over its reads and remains `CatchingUp`;
/// it never waits for a verdict before processing events.
#[derive(Debug, Default)]
pub struct SharedCatchUp {
    inner: Mutex<Shared>,
    wake: Notify,
}
impl SharedCatchUp {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
    #[must_use]
    pub fn state(&self) -> AccountLinkState {
        self.lock().state
    }
    /// Call before connecting a client with a node-side responder.
    pub fn attach_node(&self) {
        self.lock().node_attached = true;
    }
    #[must_use]
    pub fn take_order_request(&self) -> Option<oneshot::Sender<Vec<CatchUpOrder>>> {
        self.lock().orders.take()
    }
    #[must_use]
    pub fn comparison(&self) -> Option<CatchUpComparison> {
        self.lock().comparison.clone()
    }
    /// Stale verdicts cannot make a later disconnection current. `agrees = false` is the
    /// node's final verdict after allowing asynchronous reports two seconds to settle.
    /// Returns the state the verdict left, `None` when `generation` was no longer the pending one.
    pub fn finish_comparison(&self, generation: u64, agrees: bool) -> Option<AccountLinkState> {
        let mut s = self.lock();
        if s.comparison
            .as_ref()
            .is_none_or(|c| c.generation != generation)
        {
            return None;
        }
        s.state = if agrees && !s.permanent && !s.startup_left_out {
            AccountLinkState::Current
        } else {
            AccountLinkState::Incomplete
        };
        s.comparison = None;
        Some(s.state)
    }
    pub(super) fn start_pump(&self) -> bool {
        let mut s = self.lock();
        let restart = s.started;
        s.started = true;
        restart
    }
    pub(super) fn lost(&self) {
        let mut s = self.lock();
        s.state = AccountLinkState::CatchingUp;
        s.generation += 1;
        s.comparison = None;
        s.orders = None;
    }
    fn compare(
        &self,
        snapshot: ProtoOaReconcileRes,
        touched_positions: HashSet<i64>,
        touched_symbols: HashSet<i64>,
        permanent: bool,
    ) {
        Self::post(
            &mut self.lock(),
            snapshot,
            touched_positions,
            touched_symbols,
            permanent,
        );
    }
    /// A comparison that is not a catch-up's: it never turns `incomplete` into `current`.
    fn compare_again(
        &self,
        snapshot: ProtoOaReconcileRes,
        touched_positions: HashSet<i64>,
        touched_symbols: HashSet<i64>,
    ) {
        let mut s = self.lock();
        let permanent = s.permanent || s.state == AccountLinkState::Incomplete;
        Self::post(
            &mut s,
            snapshot,
            touched_positions,
            touched_symbols,
            permanent,
        );
    }
    fn post(
        s: &mut Shared,
        snapshot: ProtoOaReconcileRes,
        touched_positions: HashSet<i64>,
        touched_symbols: HashSet<i64>,
        permanent: bool,
    ) {
        s.generation += 1;
        s.permanent = permanent;
        s.comparison = Some(CatchUpComparison {
            generation: s.generation,
            snapshot,
            touched_positions,
            touched_symbols,
        });
        if permanent {
            s.state = AccountLinkState::Incomplete;
        }
    }
    /// Adds what the startup handed over and returns where its window starts, under one lock: a
    /// startup finishing between two reads would have its own deals taken as left out.
    fn startup_view(&self, seen: &mut HashSet<i64>) -> Option<i64> {
        let mut s = self.lock();
        seen.extend(std::mem::take(&mut s.startup_deals));
        s.window_from_ms
    }
    /// True when a pending comparison now leaves something out, which is then not proven.
    fn touch(&self, ev: &ProtoOaExecutionEvent, mapper: &Mapper) -> bool {
        let positions = touched(ev, mapper);
        let mut s = self.lock();
        let Some(c) = &mut s.comparison else {
            return false;
        };
        let left_out = !positions.is_empty();
        c.touched_positions.extend(positions);
        c.touched_symbols.extend(touched_symbols(ev, mapper));
        left_out
    }
    pub(crate) fn startup_complete(
        &self,
        snapshot: ProtoOaReconcileRes,
        window_from_ms: i64,
        ms: i64,
        deals: Vec<i64>,
        left_out: bool,
    ) {
        let mut s = self.lock();
        s.window_from_ms = Some(window_from_ms);
        s.complete_ms = Some(ms);
        s.startup = Some(snapshot);
        s.startup_left_out |= left_out;
        // A lost link stays `catching_up`: that state refuses closes, `incomplete` does not.
        if left_out && s.state == AccountLinkState::Current {
            s.state = AccountLinkState::Incomplete;
        }
        s.delivered_deals.extend(deals.iter().copied());
        s.startup_deals.extend(deals);
        drop(s);
        self.wake.notify_one();
    }
    async fn open_orders(&self) -> anyhow::Result<Vec<CatchUpOrder>> {
        let rx = {
            let mut s = self.lock();
            if !s.node_attached {
                return Ok(Vec::new());
            }
            let (tx, rx) = oneshot::channel();
            s.orders = Some(tx);
            rx
        };
        let result = tokio::time::timeout(Duration::from_secs(2), rx).await;
        self.lock().orders = None;
        result
            .map_err(|_| anyhow!("node open orders timed out"))?
            .map_err(|_| anyhow!("node open orders responder closed"))
    }
}

fn suppress(
    kind: i32,
    has_deal: bool,
    seen_deal: bool,
    ended: bool,
    listed: bool,
    older: bool,
) -> bool {
    use ProtoOaExecutionType as T;
    if kind == T::OrderCancelRejected as i32 {
        return false;
    }
    if has_deal {
        return seen_deal;
    }
    ended
        || (listed
            && (kind == T::OrderAccepted as i32 || (kind == T::OrderReplaced as i32 && older)))
}

/// Shared paging for startup, targeted history and catch-up. An uncontinuable page is an error.
pub(super) async fn deals_between(
    session: &Session,
    from: i64,
    to: i64,
) -> anyhow::Result<Vec<ProtoOaDeal>> {
    let mut seen = HashSet::new();
    let mut deals = Vec::new();
    let mut start = from.max(0);
    while start < to {
        let end = to.min(start.saturating_add(MAX_DEAL_WINDOW_MS));
        let mut cursor = start;
        loop {
            let page = session
                .deal_list(cursor, end, None)
                .await
                .map_err(|e| anyhow!("{e}"))?;
            let next = page.deal.iter().map(|d| d.execution_timestamp).max();
            for d in page.deal {
                if seen.insert(d.deal_id) {
                    deals.push(d);
                }
            }
            if !page.has_more {
                break;
            }
            cursor = next
                .filter(|&last| last > cursor && last <= end)
                .ok_or_else(|| anyhow!("deal page cannot continue after {cursor} ms"))?;
        }
        start = end;
    }
    deals.sort_by_key(|d| {
        (
            d.execution_timestamp,
            d.close_position_detail.is_some(),
            d.deal_id,
        )
    });
    Ok(deals)
}

struct Read {
    deals: Vec<ProtoOaDeal>,
    orders: HashMap<i64, ProtoOaOrder>,
    snapshot: ProtoOaReconcileRes,
    node_orders: Vec<CatchUpOrder>,
}
async fn read(
    session: &Session,
    shared: &SharedCatchUp,
    mapper: &Mapper,
    seen: &HashSet<i64>,
) -> anyhow::Result<Read> {
    let end = ns_to_ms(now()).saturating_add(60_000);
    let from = shared
        .lock()
        .complete_ms
        .unwrap_or(end - MAX_DEAL_WINDOW_MS)
        .saturating_sub(60_000)
        .max(0);
    let mut deals = deals_between(session, from, end).await?;
    let mut orders = HashMap::new();
    let mut start = from;
    while start < end {
        let window_end = end.min(start.saturating_add(MAX_DEAL_WINDOW_MS));
        let mut cursor = window_end;
        loop {
            let page = session
                .order_list(start, cursor)
                .await
                .map_err(|e| anyhow!("{e}"))?;
            let next = page
                .order
                .iter()
                .filter_map(|o| o.utc_last_update_timestamp)
                .min();
            for o in page.order {
                orders
                    .entry(o.order_id)
                    .and_modify(|old: &mut ProtoOaOrder| {
                        if o.utc_last_update_timestamp > old.utc_last_update_timestamp {
                            *old = o.clone();
                        }
                    })
                    .or_insert(o);
            }
            if !page.has_more {
                break;
            }
            cursor = next
                .filter(|&last| last < cursor && last >= start)
                .ok_or_else(|| anyhow!("order page cannot continue before {cursor} ms"))?;
        }
        start = window_end;
    }
    let mut snapshot = session.reconcile().await.map_err(|e| anyhow!("{e}"))?;
    snapshot
        .order
        .retain(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id));
    snapshot
        .position
        .retain(|p| mapper.symbols.contains_key(&p.trade_data.symbol_id));
    for o in &snapshot.order {
        orders.insert(o.order_id, o.clone());
    }
    let node_orders = shared.open_orders().await?;
    let mut delivered = seen.clone();
    delivered.extend(&shared.lock().delivered_deals);
    let mut missing: HashSet<i64> = deals
        .iter()
        .filter(|d| mapper.symbols.contains_key(&d.symbol_id) && !delivered.contains(&d.deal_id))
        .map(|d| d.order_id)
        .filter(|id| !orders.contains_key(id))
        .collect();
    missing.extend(
        orders
            .values()
            .filter(|o| {
                mapper.symbols.contains_key(&o.trade_data.symbol_id) && missing_deals(o, &deals)
            })
            .map(|o| o.order_id),
    );
    missing.extend(node_orders.iter().filter_map(|o| o.venue_order_id));
    missing.extend(
        mapper
            .tracked_map()
            .keys()
            .filter_map(|k| k.strip_prefix("v:").and_then(|v| v.parse::<i64>().ok()))
            .filter(|id| !orders.contains_key(id)),
    );
    let mut brought_deals = false;
    for id in missing {
        match session.order_details(id).await {
            Ok(details) => {
                orders.insert(details.order.order_id, details.order);
                brought_deals |= !details.deal.is_empty();
                deals.extend(details.deal);
            }
            Err(SessionError::Remote { code, .. }) if code == "ORDER_NOT_FOUND" => {
                log::warn!("catch-up: venue has no answer for order {id}; keeping its state");
            }
            Err(e) => return Err(anyhow!("order {id}: {e}")),
        }
    }
    if brought_deals {
        snapshot = session.reconcile().await.map_err(|e| anyhow!("{e}"))?;
        snapshot
            .order
            .retain(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id));
        snapshot
            .position
            .retain(|p| mapper.symbols.contains_key(&p.trade_data.symbol_id));
        for o in &snapshot.order {
            orders.insert(o.order_id, o.clone());
        }
    }
    // A startup may have delivered more while the details were read.
    delivered.extend(&shared.lock().delivered_deals);
    let matched = match_orders(&orders, &deals, &node_orders, mapper, &delivered);
    for n in &node_orders {
        if !matched.values().any(|id| *id == n.client_order_id) {
            log::warn!(
                "catch-up: venue has no answer for client order {}; keeping its state",
                n.client_order_id
            );
        }
    }
    let mut seen = HashSet::new();
    deals.retain(|d| seen.insert(d.deal_id));
    deals.sort_by_key(|d| {
        (
            d.execution_timestamp,
            d.close_position_detail.is_some(),
            d.deal_id,
        )
    });
    Ok(Read {
        deals,
        orders,
        snapshot,
        node_orders,
    })
}

pub(super) fn executed(d: &ProtoOaDeal) -> bool {
    matches!(
        ProtoOaDealStatus::try_from(d.deal_status),
        Ok(ProtoOaDealStatus::Filled | ProtoOaDealStatus::PartiallyFilled)
    ) && d.filled_volume > 0
}

/// The volume the venue says an order executed.
pub(super) fn expected_volume(o: &ProtoOaOrder) -> i64 {
    o.executed_volume.unwrap_or(
        if o.order_status == ProtoOaOrderStatus::OrderStatusFilled as i32 {
            o.trade_data.volume
        } else {
            0
        },
    )
}

pub(super) fn missing_deals(o: &ProtoOaOrder, deals: &[ProtoOaDeal]) -> bool {
    let mut ids = HashSet::new();
    let actual: i64 = deals
        .iter()
        .filter(|d| d.order_id == o.order_id && executed(d) && ids.insert(d.deal_id))
        .map(|d| d.filled_volume)
        .sum();
    actual < expected_volume(o)
}

// Reserve stronger identities across the whole batch before allowing position fallbacks.
fn match_orders(
    orders: &HashMap<i64, ProtoOaOrder>,
    deals: &[ProtoOaDeal],
    nodes: &[CatchUpOrder],
    mapper: &Mapper,
    seen: &HashSet<i64>,
) -> HashMap<i64, ClientOrderId> {
    let mut candidates: HashMap<ClientOrderId, (HashSet<i64>, Option<i64>)> = HashMap::new();
    for n in nodes {
        let entry = candidates.entry(n.client_order_id).or_default();
        entry.0.extend(n.venue_order_id);
        entry.1 = n.close_position_id;
    }
    for (key, t) in mapper.tracked_map().iter() {
        let entry = candidates.entry(t.client_order_id).or_default();
        if let Some(id) = key.strip_prefix("v:").and_then(|v| v.parse().ok()) {
            entry.0.insert(id);
        }
        if let Some(id) = key.strip_prefix("p:").and_then(|v| v.parse().ok()) {
            entry.1 = Some(id);
        }
    }
    let mut ordered: Vec<_> = orders.values().collect();
    ordered.sort_by_key(|o| o.order_id);
    let mut result = HashMap::new();
    let mut used = HashSet::new();
    for priority in 0..3 {
        for o in &ordered {
            if result.contains_key(&o.order_id) {
                continue;
            }
            let found = candidates
                .iter()
                .filter(|(id, _)| !used.contains(*id))
                .filter(|(id, (venues, position))| match priority {
                    0 => venues.contains(&o.order_id),
                    1 => o.client_order_id.as_deref() == Some(id.as_str()),
                    _ => {
                        venues.is_empty()
                            && position.is_some()
                            && *position == o.position_id
                            && is_close_position_order(o)
                            && !deals
                                .iter()
                                .any(|d| d.order_id == o.order_id && seen.contains(&d.deal_id))
                    }
                })
                .map(|(id, _)| *id)
                .min_by_key(|id| id.to_string());
            if let Some(id) = found {
                result.insert(o.order_id, id);
                used.insert(id);
            }
        }
    }
    result
}

fn advance(shared: &SharedCatchUp, mapper: &Mapper, ev: &ProtoOaExecutionEvent) {
    let mut s = shared.lock();
    if s.state == AccountLinkState::Current {
        let ms = ev
            .deal
            .iter()
            .filter(|d| mapper.symbols.contains_key(&d.symbol_id))
            .map(|d| d.execution_timestamp)
            .chain(
                ev.order
                    .iter()
                    .filter(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id))
                    .filter_map(|o| o.utc_last_update_timestamp),
            )
            .chain(
                ev.position
                    .iter()
                    .filter(|p| mapper.symbols.contains_key(&p.trade_data.symbol_id))
                    .filter_map(|p| p.utc_last_update_timestamp),
            )
            .max();
        if let Some(ms) = ms {
            s.complete_ms = Some(s.complete_ms.unwrap_or(ms).max(ms));
        }
    }
}

/// Only an executed deal of a configured symbol changes a position in scope: the ids an event
/// carries without one touch nothing.
fn dealt(ev: &ProtoOaExecutionEvent, mapper: &Mapper) -> bool {
    ev.deal
        .as_ref()
        .is_some_and(|d| executed(d) && mapper.symbols.contains_key(&d.symbol_id))
}

fn touched_symbols(ev: &ProtoOaExecutionEvent, mapper: &Mapper) -> HashSet<i64> {
    if !dealt(ev, mapper) {
        return HashSet::new();
    }
    ev.position
        .iter()
        .map(|p| p.trade_data.symbol_id)
        .chain(
            ev.order
                .iter()
                .filter(|o| o.position_id.is_some())
                .map(|o| o.trade_data.symbol_id),
        )
        .chain(ev.deal.iter().map(|d| d.symbol_id))
        .collect()
}

fn touched(ev: &ProtoOaExecutionEvent, mapper: &Mapper) -> HashSet<i64> {
    if !dealt(ev, mapper) {
        return HashSet::new();
    }
    ev.position
        .iter()
        .map(|p| p.position_id)
        .chain(ev.deal.iter().map(|d| d.position_id))
        .chain(ev.order.iter().filter_map(|o| o.position_id))
        .collect()
}

/// A single mapping path for both ordinary and held events. The return value asks for a fresh comparison.
fn live(
    shared: &SharedCatchUp,
    ev: &ProtoOaExecutionEvent,
    mapper: &Mapper,
    sender: &EventSender<ExecutionEvent>,
    counters: &Counters,
    seen: &mut HashSet<i64>,
) -> bool {
    // The startup can finish, and deliver the deal, while the pump waits.
    if ev.deal.as_ref().is_some_and(|d| {
        seen.contains(&d.deal_id) || shared.lock().delivered_deals.contains(&d.deal_id)
    }) {
        return false;
    }
    mapper.record_owners(&ev.order, &ev.position);
    if let Some((events, dropped)) = mapper.tracked_events(ev, now()) {
        counters
            .events_dropped
            .fetch_add(dropped, Ordering::Relaxed);
        for e in events {
            if matches!(&e, OrderEventAny::Filled(_))
                && let Some(d) = &ev.deal
            {
                seen.insert(d.deal_id);
                shared.lock().delivered_deals.insert(d.deal_id);
            }
            let _ = sender.send(ExecutionEvent::Order(e));
        }
        return false;
    }
    let (reports, dropped) = mapper.event_reports(ev, now());
    counters
        .events_dropped
        .fetch_add(dropped, Ordering::Relaxed);
    let mut fill = false;
    for r in reports {
        fill |= matches!(
            &r,
            ExecutionReport::Fill(_) | ExecutionReport::OrderWithFills(_, _)
        );
        match &r {
            ExecutionReport::Fill(f) => {
                if let Ok(id) = f.trade_id.as_str().parse() {
                    seen.insert(id);
                    shared.lock().delivered_deals.insert(id);
                }
            }
            ExecutionReport::OrderWithFills(_, fills) => {
                for f in fills {
                    if let Ok(id) = f.trade_id.as_str().parse() {
                        seen.insert(id);
                        shared.lock().delivered_deals.insert(id);
                    }
                }
            }
            _ => {}
        }
        let _ = sender.send(ExecutionEvent::Report(r));
    }
    fill
}

struct Applied {
    reported: HashMap<i64, (bool, i64)>,
    permanent: bool,
}
fn hand_over(
    read: &Read,
    mapper: &Mapper,
    sender: &EventSender<ExecutionEvent>,
    counters: &Counters,
    seen: &mut HashSet<i64>,
    window_from_ms: Option<i64>,
) -> Applied {
    mapper.record_owners(read.orders.values(), &read.snapshot.position);
    // Oldest opening deal proves the opener; a later add never changes an existing owner.
    for d in read
        .deals
        .iter()
        .filter(|d| d.close_position_detail.is_none() && executed(d))
    {
        if let Ok(Some(id)) = mapper.venue_position_id(d.position_id)
            && mapper.owners.position(&id).is_none()
            && let Some(o) = read.orders.get(&d.order_id)
        {
            mapper
                .owners
                .record_position(id, o.trade_data.label.as_deref());
        }
    }
    let mut orders: Vec<_> = read.orders.values().collect();
    orders.sort_by_key(|o| {
        read.deals
            .iter()
            .filter(|d| d.order_id == o.order_id)
            .map(|d| {
                (
                    d.execution_timestamp,
                    d.close_position_detail.is_some(),
                    d.deal_id,
                )
            })
            .min()
            .unwrap_or((o.trade_data.open_timestamp.unwrap_or(0), false, o.order_id))
    });
    let mut reported = HashMap::new();
    // A deal already handed over or settled needs no order.
    let mut permanent = read.deals.iter().any(|d| {
        mapper.symbols.contains_key(&d.symbol_id)
            && !seen.contains(&d.deal_id)
            && !read.orders.contains_key(&d.order_id)
    });
    let matching_orders = match_orders(&read.orders, &read.deals, &read.node_orders, mapper, seen);
    for o in orders {
        if !mapper.symbols.contains_key(&o.trade_data.symbol_id) {
            continue;
        }
        let matching = matching_orders.get(&o.order_id).copied();
        let mut fills = Vec::new();
        for d in read.deals.iter().filter(|d| {
            d.order_id == o.order_id
                && mapper.symbols.contains_key(&d.symbol_id)
                && !seen.contains(&d.deal_id)
        }) {
            // The startup's positions already contain it: handing it over would count it twice.
            if executed(d) && window_from_ms.is_some_and(|from| d.execution_timestamp < from) {
                log::warn!(
                    "catch-up: leaving out deal {} older than the startup's window",
                    d.deal_id
                );
                permanent = true;
                continue;
            }
            match mapper.fill_report(d, now()) {
                Ok(Some(mut f)) => {
                    f.client_order_id = matching;
                    fills.push(f);
                }
                Ok(None) => {}
                Err(e) => {
                    log::error!("catch-up deal {}: {e}", d.deal_id);
                    permanent = true;
                }
            }
        }
        match mapper.order_report(o, now()) {
            Ok(mut r) => {
                r.client_order_id = matching.or(r.client_order_id);
                let ended = matches!(
                    r.order_status,
                    OrderStatus::Filled
                        | OrderStatus::Canceled
                        | OrderStatus::Expired
                        | OrderStatus::Rejected
                );
                if ended && matching.is_none() && fills.is_empty() {
                    continue;
                }
                reported.insert(
                    o.order_id,
                    (
                        ended && !missing_deals(o, &read.deals),
                        o.utc_last_update_timestamp.unwrap_or(0),
                    ),
                );
                for f in &fills {
                    if let Ok(id) = f.trade_id.as_str().parse() {
                        seen.insert(id);
                    }
                }
                let _ = sender.send(ExecutionEvent::Report(ExecutionReport::OrderWithFills(
                    Box::new(r),
                    fills,
                )));
                if let Some(id) = matching {
                    if ended && !missing_deals(o, &read.deals) {
                        mapper.untrack(&id);
                    } else {
                        let mut map = mapper.tracked_map();
                        if let Some(t) = map.get(&format!("c:{id}")).cloned() {
                            map.insert(format!("v:{}", o.order_id), t.clone());
                            let pending: Vec<_> = map
                                .iter()
                                .filter(|(key, pending)| {
                                    key.starts_with("p:") && pending.client_order_id == id
                                })
                                .map(|(key, _)| key.clone())
                                .collect();
                            for key in pending {
                                map.remove(&key);
                                map.insert(format!("q:{}", &key[2..]), t.clone());
                            }
                        }
                    }
                }
            }
            Err(e) if o.order_type == ProtoOaOrderType::StopLossTakeProfit as i32 => {
                for f in fills {
                    if let Ok(id) = f.trade_id.as_str().parse() {
                        seen.insert(id);
                    }
                    let _ = sender.send(ExecutionEvent::Report(ExecutionReport::Fill(Box::new(f))));
                }
                log::debug!("catch-up venue-generated close {}: {e}", o.order_id);
            }
            Err(e) => {
                log::error!("catch-up order {}: {e}", o.order_id);
                permanent = true;
            }
        }
    }
    for p in &read.snapshot.position {
        if mapper.symbols.contains_key(&p.trade_data.symbol_id)
            && let Err(e) = mapper.position_report(p, now())
        {
            permanent = true;
            log::error!("catch-up position {}: {e}", p.position_id);
        }
    }
    if permanent {
        counters.reports_dropped.fetch_add(1, Ordering::Relaxed);
    }
    Applied {
        reported,
        permanent,
    }
}

struct PumpLink<'a>(&'a SharedCatchUp);

impl Drop for PumpLink<'_> {
    fn drop(&mut self) {
        self.0.lost();
    }
}

pub(super) async fn pump(
    mut events: broadcast::Receiver<SessionEvent>,
    mapper: Arc<Mapper>,
    sender: EventSender<ExecutionEvent>,
    counters: Arc<Counters>,
    session: Session,
    shared: Arc<SharedCatchUp>,
    restart: bool,
) {
    let _link = PumpLink(&shared);
    let mut seen = shared.lock().delivered_deals.clone();
    let mut pending = restart;
    let mut compare_startup = false;
    let mut compare_live = false;
    let mut delay = Duration::from_secs(1);
    let mut retry = tokio::time::Instant::now();
    loop {
        if sender.is_closed() {
            log::error!("execution channel closed; stopping cTrader pump");
            return;
        }
        seen.extend(std::mem::take(&mut shared.lock().startup_deals));
        if pending
            && session.state() == ConnState::Connected
            && tokio::time::Instant::now() >= retry
        {
            let delivered = seen.clone();
            let attempt = read(&session, &shared, &mapper, &delivered);
            tokio::pin!(attempt);
            let mut held = VecDeque::new();
            let mut interrupted = false;
            let result = loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {
                        if sender.is_closed() { log::error!("execution channel closed; stopping cTrader pump"); return; }
                    }
                    result = &mut attempt => break result,
                    event = events.recv() => match event {
                        Ok(SessionEvent::Execution(ev)) => held.push_back(ev),
                        Ok(SessionEvent::Disconnected) => { shared.lost(); interrupted = true; break Err(anyhow!("link lost during catch-up")); },
                        Ok(SessionEvent::Fatal(_)) | Err(broadcast::error::RecvError::Closed) => { for ev in held { live(&shared, &ev, &mapper, &sender, &counters, &mut seen); } return; },
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            counters.events_lagged.fetch_add(n, Ordering::Relaxed);
                            shared.lost(); interrupted = true;
                            break Err(anyhow!("events lost during catch-up"));
                        }
                        _ => {},
                    }
                }
            };
            let mut result = result;
            loop {
                match events.try_recv() {
                    Ok(SessionEvent::Execution(ev)) => held.push_back(ev),
                    Ok(SessionEvent::Disconnected) => {
                        shared.lost();
                        interrupted = true;
                        result = Err(anyhow!("link lost before hand-over"));
                    }
                    Ok(SessionEvent::Fatal(_)) | Err(broadcast::error::TryRecvError::Closed) => {
                        for ev in held {
                            live(&shared, &ev, &mapper, &sender, &counters, &mut seen);
                        }
                        return;
                    }
                    Err(broadcast::error::TryRecvError::Lagged(n)) => {
                        counters.events_lagged.fetch_add(n, Ordering::Relaxed);
                        shared.lost();
                        interrupted = true;
                        result = Err(anyhow!("events lost before hand-over"));
                    }
                    Err(broadcast::error::TryRecvError::Empty) => break,
                    _ => {}
                }
            }
            match result {
                Ok(read) => {
                    let held: Vec<_> = held
                        .into_iter()
                        .map(|ev| {
                            // A terminal report clears tracking. Capture refused cancels first so their
                            // public events remain deliverable after that report.
                            let refusal = (ev.execution_type
                                == ProtoOaExecutionType::OrderCancelRejected as i32)
                                .then(|| mapper.tracked_events(&ev, now()))
                                .flatten();
                            (ev, refusal)
                        })
                        .collect();
                    let window_from_ms = shared.startup_view(&mut seen);
                    let applied = hand_over(
                        &read,
                        &mapper,
                        &sender,
                        &counters,
                        &mut seen,
                        window_from_ms,
                    );
                    shared.lock().delivered_deals.extend(seen.iter().copied());
                    let mut later = HashSet::new();
                    let mut later_symbols = HashSet::new();
                    for (ev, refusal) in held {
                        if let Some((events, dropped)) = refusal {
                            mapper.record_owners(&ev.order, &ev.position);
                            counters
                                .events_dropped
                                .fetch_add(dropped, Ordering::Relaxed);
                            for event in events {
                                let _ = sender.send(ExecutionEvent::Order(event));
                            }
                            continue;
                        }
                        let listed = ev
                            .order
                            .as_ref()
                            .and_then(|o| applied.reported.get(&o.order_id));
                        let drop = suppress(
                            ev.execution_type,
                            ev.deal.is_some(),
                            ev.deal.as_ref().is_some_and(|d| seen.contains(&d.deal_id)),
                            listed.is_some_and(|x| x.0),
                            listed.is_some(),
                            listed.is_some_and(|x| {
                                ev.order
                                    .as_ref()
                                    .and_then(|o| o.utc_last_update_timestamp)
                                    .is_some_and(|ms| ms < x.1)
                            }),
                        );
                        if !drop {
                            later.extend(touched(&ev, &mapper));
                            later_symbols.extend(touched_symbols(&ev, &mapper));
                            live(&shared, &ev, &mapper, &sender, &counters, &mut seen);
                        }
                    }
                    let venue_ms = read
                        .deals
                        .iter()
                        .filter(|d| mapper.symbols.contains_key(&d.symbol_id))
                        .map(|d| d.execution_timestamp)
                        .chain(
                            read.orders
                                .values()
                                .filter(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id))
                                .filter_map(|o| o.utc_last_update_timestamp),
                        )
                        .chain(
                            read.snapshot
                                .order
                                .iter()
                                .filter_map(|o| o.utc_last_update_timestamp),
                        )
                        .chain(
                            read.snapshot
                                .position
                                .iter()
                                .filter_map(|p| p.utc_last_update_timestamp),
                        )
                        .max();
                    if let Some(ms) = venue_ms {
                        let mut s = shared.lock();
                        s.complete_ms = Some(s.complete_ms.unwrap_or(ms).max(ms));
                    }
                    // What a held deal left out is compared again, once the account is current.
                    compare_live = !later.is_empty();
                    shared.compare(read.snapshot, later, later_symbols, applied.permanent);
                    pending = false;
                    compare_startup = false;
                    delay = Duration::from_secs(1);
                }
                Err(e) => {
                    log::warn!("catch-up read failed: {e}");
                    for ev in held {
                        live(&shared, &ev, &mapper, &sender, &counters, &mut seen);
                    }
                    retry = tokio::time::Instant::now() + delay;
                    delay = next_backoff(delay, Duration::from_secs(30));
                    if interrupted {
                        pending = session.state() == ConnState::Connected;
                    }
                }
            }
            continue;
        }
        // The startup comparison runs also when the startup left a deal out; after a live fill only
        // a current account is compared.
        let state = shared.state();
        if (compare_startup && state != AccountLinkState::CatchingUp)
            || (compare_live && state == AccountLinkState::Current)
        {
            // Keep draining events while reading, and coalesce report fills into this one comparison.
            let snapshot = session.reconcile();
            tokio::pin!(snapshot);
            let mut later = HashSet::new();
            let mut later_symbols = HashSet::new();
            let mut again = false;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {
                        if sender.is_closed() { log::error!("execution channel closed; stopping cTrader pump"); return; }
                    }
                    result = &mut snapshot => {
                        // What a deal left out of this comparison is compared again.
                        again |= !later.is_empty();
                        match result {
                            Ok(mut snapshot) => { snapshot.order.retain(|o| mapper.symbols.contains_key(&o.trade_data.symbol_id)); snapshot.position.retain(|p| mapper.symbols.contains_key(&p.trade_data.symbol_id)); mapper.record_owners_except(&snapshot.order, &snapshot.position, &later); shared.compare_again(snapshot, later, later_symbols); }
                            Err(e) => { log::warn!("live comparison read failed: {e}"); shared.lost(); pending = true; }
                        }
                        break;
                    }
                    event = events.recv() => match event {
                        Ok(SessionEvent::Execution(ev)) => { later.extend(touched(&ev, &mapper)); later_symbols.extend(touched_symbols(&ev, &mapper)); shared.touch(&ev, &mapper); advance(&shared, &mapper, &ev); again |= live(&shared, &ev, &mapper, &sender, &counters, &mut seen); }
                        Ok(SessionEvent::Disconnected) => { shared.lost(); break; }
                        Err(broadcast::error::RecvError::Lagged(n)) => { counters.events_lagged.fetch_add(n, Ordering::Relaxed); shared.lost(); pending = true; break; }
                        Ok(SessionEvent::Fatal(_)) | Err(broadcast::error::RecvError::Closed) => return,
                        _ => {},
                    }
                }
            }
            compare_startup = false;
            compare_live = again;
            continue;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(100)) => {},
            _ = shared.wake.notified() => {
                let startup = shared.lock().startup.take();
                if startup.is_some() { compare_startup = true; }
            }
            _ = tokio::time::sleep_until(retry), if pending && session.state() == ConnState::Connected => {},
            event = events.recv() => match event {
                Ok(SessionEvent::Execution(ev)) => {
                    // Also a tracked order's fill, which `live` does not count.
                    compare_live |= shared.touch(&ev, &mapper);
                    let fill = live(&shared, &ev, &mapper, &sender, &counters, &mut seen);
                    if shared.state() == AccountLinkState::Current {
                        advance(&shared, &mapper, &ev);
                        compare_live |= fill;
                    }
                }
                Ok(SessionEvent::Disconnected) => { shared.lost(); pending = false; }
                Ok(SessionEvent::Connected) if shared.state() != AccountLinkState::Current => { pending = true; retry = tokio::time::Instant::now(); }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    counters.events_lagged.fetch_add(n, Ordering::Relaxed);
                    shared.lost(); pending = true; retry = tokio::time::Instant::now();
                }
                Ok(SessionEvent::Fatal(_)) | Err(broadcast::error::RecvError::Closed) => return,
                _ => {},
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_executed_deal_touches_positions_and_symbols() {
        let data = ProtoOaTradeData {
            symbol_id: 1,
            ..Default::default()
        };
        let mut ev = ProtoOaExecutionEvent {
            order: Some(ProtoOaOrder {
                position_id: Some(701),
                trade_data: data.clone(),
                ..Default::default()
            }),
            position: Some(ProtoOaPosition {
                position_id: 701,
                trade_data: data,
                ..Default::default()
            }),
            ..Default::default()
        };
        let mapper = mapper();
        let untouched = |ev: &ProtoOaExecutionEvent| {
            assert_eq!(touched(ev, &mapper), HashSet::new(), "{ev:?}");
            assert_eq!(touched_symbols(ev, &mapper), HashSet::new(), "{ev:?}");
        };
        untouched(&ev);
        ev.deal = Some(ProtoOaDeal {
            position_id: 701,
            symbol_id: 1,
            filled_volume: 100_000,
            deal_status: ProtoOaDealStatus::Rejected as i32,
            ..Default::default()
        });
        untouched(&ev);
        ev.deal.as_mut().unwrap().deal_status = ProtoOaDealStatus::Filled as i32;
        assert_eq!(touched(&ev, &mapper), HashSet::from([701]));
        assert_eq!(touched_symbols(&ev, &mapper), HashSet::from([1]));
        // Symbol 99 is not configured.
        ev.deal.as_mut().unwrap().symbol_id = 99;
        untouched(&ev);
    }

    #[test]
    fn stopped_pump_invalidates_current_state_and_pending_comparison() {
        let shared = SharedCatchUp::default();
        shared.compare(
            ProtoOaReconcileRes::default(),
            HashSet::new(),
            HashSet::new(),
            false,
        );
        let generation = shared.comparison().unwrap().generation;
        assert_eq!(shared.state(), AccountLinkState::Current);
        {
            let _link = PumpLink(&shared);
        }
        assert_eq!(shared.state(), AccountLinkState::CatchingUp);
        assert!(shared.comparison().is_none());
        assert!(shared.take_order_request().is_none());
        shared.finish_comparison(generation, true);
        assert_eq!(shared.state(), AccountLinkState::CatchingUp);
    }
    fn mapper() -> Mapper {
        Mapper {
            trader_id: TraderId::from("TEST-001"),
            account_id: AccountId::from("CTRADER-1"),
            hedged: true,
            currency: Currency::USD(),
            money_digits: 2,
            symbols: HashMap::from([(
                1,
                Sym {
                    symbol_id: 1,
                    instrument_id: InstrumentId::from("EURUSD.CTRADER"),
                    quote_currency: Currency::USD(),
                    price_precision: 5,
                    size_precision: 0,
                },
            )]),
            tracked: Mutex::default(),
            owners: Arc::default(),
        }
    }
    fn order(id: i64) -> ProtoOaOrder {
        ProtoOaOrder {
            order_id: id,
            trade_data: ProtoOaTradeData {
                symbol_id: 1,
                volume: 100_000,
                trade_side: ProtoOaTradeSide::Sell as i32,
                ..Default::default()
            },
            order_type: ProtoOaOrderType::Market as i32,
            order_status: ProtoOaOrderStatus::OrderStatusAccepted as i32,
            time_in_force: Some(ProtoOaTimeInForce::ImmediateOrCancel as i32),
            closing_order: Some(true),
            position_id: Some(701),
            ..Default::default()
        }
    }
    fn tracked(id: &str) -> Tracked {
        Tracked {
            strategy_id: StrategyId::from("S-001"),
            instrument_id: InstrumentId::from("EURUSD.CTRADER"),
            client_order_id: ClientOrderId::from(id),
        }
    }
    fn deliver(
        mapper: &Mapper,
        orders: Vec<ProtoOaOrder>,
        nodes: Vec<CatchUpOrder>,
        seen: &mut HashSet<i64>,
    ) -> Vec<ExecutionEvent> {
        let read = Read {
            orders: orders.into_iter().map(|o| (o.order_id, o)).collect(),
            deals: vec![],
            snapshot: ProtoOaReconcileRes::default(),
            node_orders: nodes,
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        hand_over(&read, mapper, &tx.into(), &Counters::default(), seen, None);
        let mut result = vec![];
        while let Ok(event) = rx.try_recv() {
            result.push(event);
        }
        result
    }
    #[test]
    fn matcher_consumes_nodes_once_and_prefers_venue_ids() {
        let mapper = mapper();
        let mut first = order(501);
        first.client_order_id = Some("wrong".into());
        let nodes = vec![
            CatchUpOrder {
                venue_order_id: None,
                client_order_id: ClientOrderId::from("wrong"),
                close_position_id: Some(701),
            },
            CatchUpOrder {
                venue_order_id: Some(501),
                client_order_id: ClientOrderId::from("right"),
                close_position_id: Some(701),
            },
        ];
        let events = deliver(
            &mapper,
            vec![first, order(502), order(503)],
            nodes,
            &mut HashSet::new(),
        );
        let ids: Vec<_> = events
            .into_iter()
            .map(|e| match e {
                ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, _)) => {
                    (r.venue_order_id, r.client_order_id)
                }
                _ => panic!("unexpected event"),
            })
            .collect();
        assert!(ids.contains(&(
            VenueOrderId::from("501"),
            Some(ClientOrderId::from("right"))
        )));
        assert_eq!(ids.iter().filter(|(_, c)| c.is_some()).count(), 2);
    }
    #[test]
    fn position_fallback_refuses_adds_bound_nodes_and_previously_delivered_deals() {
        let mapper = mapper();
        let pending = CatchUpOrder {
            venue_order_id: None,
            client_order_id: ClientOrderId::from("close"),
            close_position_id: Some(701),
        };
        let mut add = order(501);
        add.closing_order = Some(false);
        let reports = deliver(
            &mapper,
            vec![add],
            vec![pending.clone()],
            &mut HashSet::new(),
        );
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, _)) = &reports[0] else {
            panic!("missing report")
        };
        assert_eq!(r.client_order_id, None);
        let mut bound = pending.clone();
        bound.venue_order_id = Some(999);
        let reports = deliver(&mapper, vec![order(501)], vec![bound], &mut HashSet::new());
        let ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, _)) = &reports[0] else {
            panic!("missing report")
        };
        assert_eq!(r.client_order_id, None);
        let orders = HashMap::from([(501, order(501))]);
        let deals = vec![ProtoOaDeal {
            deal_id: 9001,
            order_id: 501,
            ..Default::default()
        }];
        assert!(
            match_orders(&orders, &deals, &[pending], &mapper, &HashSet::from([9001])).is_empty()
        );
    }
    #[test]
    fn binding_an_add_preserves_another_pending_close() {
        let mapper = mapper();
        {
            let mut map = mapper.tracked_map();
            map.insert("c:add".into(), tracked("add"));
            map.insert("p:701".into(), tracked("close"));
        }
        let mut add = order(501);
        add.closing_order = Some(false);
        add.client_order_id = Some("add".into());
        let events = deliver(&mapper, vec![add], vec![], &mut HashSet::new());
        assert_eq!(events.len(), 1);
        assert_eq!(
            mapper.tracked_map().get("p:701").unwrap().client_order_id,
            ClientOrderId::from("close")
        );
        assert!(!mapper.tracked_map().contains_key("q:701"));
    }
    #[test]
    fn unknown_ended_order_without_new_deals_is_not_reported() {
        let mapper = mapper();
        let mut ended = order(501);
        ended.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        ended.executed_volume = Some(100_000);
        let read = Read {
            orders: HashMap::from([(501, ended)]),
            deals: vec![ProtoOaDeal {
                deal_id: 9001,
                order_id: 501,
                position_id: 701,
                symbol_id: 1,
                filled_volume: 100_000,
                deal_status: ProtoOaDealStatus::Filled as i32,
                ..Default::default()
            }],
            snapshot: ProtoOaReconcileRes::default(),
            node_orders: vec![],
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut seen = HashSet::from([9001]);
        let applied = hand_over(
            &read,
            &mapper,
            &tx.into(),
            &Counters::default(),
            &mut seen,
            None,
        );
        assert!(rx.try_recv().is_err());
        assert!(applied.reported.is_empty());
        assert!(!applied.permanent);
        assert_eq!(seen, HashSet::from([9001]));
    }
    #[test]
    fn ended_order_with_missing_deals_keeps_tracking() {
        let mapper = mapper();
        mapper
            .tracked_map()
            .insert("c:close".into(), tracked("close"));
        let mut ended = order(501);
        ended.client_order_id = Some("close".into());
        ended.executed_volume = Some(100_000);
        ended.order_status = ProtoOaOrderStatus::OrderStatusFilled as i32;
        assert_eq!(
            deliver(&mapper, vec![ended], vec![], &mut HashSet::new()).len(),
            1
        );
        assert!(mapper.tracked_map().contains_key("c:close"));
    }
    #[tokio::test]
    async fn node_order_request_has_a_two_second_deadline() {
        let shared = SharedCatchUp::default();
        shared.attach_node();
        assert!(
            tokio::time::timeout(Duration::from_millis(2200), shared.open_orders())
                .await
                .unwrap()
                .is_err()
        );
        assert!(shared.take_order_request().is_none());
    }
    #[test]
    fn correction4_startup_view_takes_the_deals_and_the_window_together() {
        let shared = SharedCatchUp::default();
        let mut seen = HashSet::new();
        assert_eq!(shared.startup_view(&mut seen), None);
        assert!(seen.is_empty());
        shared.startup_complete(
            ProtoOaReconcileRes::default(),
            1_000,
            2_000,
            vec![9001],
            false,
        );
        assert_eq!(shared.startup_view(&mut seen), Some(1_000));
        assert_eq!(seen, HashSet::from([9001]));
    }
    #[test]
    fn correction4_only_a_catch_up_turns_incomplete_into_current() {
        let shared = SharedCatchUp::default();
        let agree = || {
            let generation = shared.comparison().unwrap().generation;
            shared.finish_comparison(generation, true);
            shared.state()
        };
        let empty = ProtoOaReconcileRes::default;
        shared.compare_again(empty(), HashSet::new(), HashSet::new());
        assert_eq!(agree(), AccountLinkState::Current);
        shared.compare_again(empty(), HashSet::new(), HashSet::new());
        let generation = shared.comparison().unwrap().generation;
        shared.finish_comparison(generation, false);
        shared.compare_again(empty(), HashSet::new(), HashSet::new());
        assert_eq!(agree(), AccountLinkState::Incomplete);
        shared.compare(empty(), HashSet::new(), HashSet::new(), false);
        assert_eq!(agree(), AccountLinkState::Current);
        // A startup that finishes while a comparison waits does not clear its difference.
        shared.compare(empty(), HashSet::new(), HashSet::new(), true);
        shared.startup_complete(empty(), 1_000, 2_000, vec![], false);
        assert_eq!(agree(), AccountLinkState::Incomplete);
    }
    #[test]
    fn correction2_unknown_terminal_without_fills_is_silent_even_if_deals_missing() {
        let mapper = mapper();
        let mut ended = order(501);
        ended.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
        ended.executed_volume = Some(100_000);
        assert!(deliver(&mapper, vec![ended], vec![], &mut HashSet::new()).is_empty());
    }

    #[test]
    fn correction2_missing_deals_do_not_suppress_held_terminal_events() {
        let mapper = mapper();
        let mut ended = order(501);
        ended.order_status = ProtoOaOrderStatus::OrderStatusCancelled as i32;
        ended.executed_volume = Some(100_000);
        let read = Read {
            orders: HashMap::from([(501, ended)]),
            deals: vec![],
            snapshot: ProtoOaReconcileRes::default(),
            node_orders: vec![CatchUpOrder {
                venue_order_id: Some(501),
                client_order_id: ClientOrderId::from("close"),
                close_position_id: Some(701),
            }],
        };
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let applied = hand_over(
            &read,
            &mapper,
            &tx.into(),
            &Counters::default(),
            &mut HashSet::new(),
            None,
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(_, _))
        ));
        assert!(rx.try_recv().is_err());
        assert!(!suppress(
            ProtoOaExecutionType::OrderCancelled as i32,
            false,
            false,
            applied.reported[&501].0,
            true,
            false
        ));
    }
}
