//! Time bars built from the quotes of one stream (no I/O): base bars of one second, and every interval as their
//! exact aggregation aligned to UTC. The price is the bid and the time is the quote's `ts_event`.

use std::{collections::VecDeque, sync::Arc};

use rust_decimal::Decimal;

use crate::types::Quote;

const BASE_BAR_NS: u64 = 1_000_000_000;
/// Base bars kept: the last 24 hours that had quotes.
pub const BASE_BAR_LIMIT: usize = 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bar {
    pub start_ns: u64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    /// Quotes are missing from it: the first bar of all, a conflated quote or a lost link.
    pub partial: bool,
}

/// The bars of one interval. `bars` is shared until the next quote changes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BarsView {
    pub interval_ns: u64,
    pub price_side: &'static str,
    /// Time of the oldest quote the bars are built from.
    pub since_ns: Option<u64>,
    pub bars: Arc<Vec<Bar>>,
    /// Quotes older than the last base bar, left out.
    pub late: u64,
    /// Quotes whose bid is not a decimal number, left out.
    pub unreadable: u64,
}

struct Aggregate {
    interval_ns: u64,
    bars: Arc<Vec<Bar>>,
    /// Base bars left the front since `bars` was brought up to date.
    front_evicted: bool,
}

#[derive(Default)]
pub(crate) struct BarStore {
    base: VecDeque<Bar>,
    aggregates: Vec<Aggregate>,
    since_ns: Option<u64>,
    last_quote: Option<(u64, Decimal)>,
    /// The link was lost after the last accepted quote.
    gap: bool,
    late: u64,
    unreadable: u64,
}

/// Adds one price, or one whole base bar, to the bar of `interval_ns` it belongs to. Returns the bar to append when
/// that is not the last one.
fn merge(last: Option<&mut Bar>, interval_ns: u64, part: &Bar) -> Option<Bar> {
    let start_ns = part.start_ns - part.start_ns % interval_ns;
    match last {
        Some(bar) if bar.start_ns == start_ns => {
            bar.high = bar.high.max(part.high);
            bar.low = bar.low.min(part.low);
            bar.close = part.close;
            bar.partial |= part.partial;
            None
        }
        last => Some(Bar {
            start_ns,
            partial: part.partial || last.is_none(),
            ..part.clone()
        }),
    }
}

fn add_to(bars: &mut Vec<Bar>, interval_ns: u64, part: &Bar) {
    if let Some(bar) = merge(bars.last_mut(), interval_ns, part) {
        bars.push(bar);
    }
}

impl Aggregate {
    /// Drops the bars that lost every base bar and builds the first one again from those left.
    fn follow_front(&mut self, base: &VecDeque<Bar>) {
        let Some(oldest) = base.front() else {
            return;
        };
        let start_ns = oldest.start_ns - oldest.start_ns % self.interval_ns;
        let end_ns = start_ns.saturating_add(self.interval_ns);
        let mut first = Vec::with_capacity(1);
        for part in base.iter().take_while(|bar| bar.start_ns < end_ns) {
            add_to(&mut first, self.interval_ns, part);
        }
        let gone = self.bars.partition_point(|bar| bar.start_ns <= start_ns);
        Arc::make_mut(&mut self.bars).splice(..gone, first);
    }
}

impl BarStore {
    pub(crate) fn push(&mut self, quote: &Quote) {
        let Ok(price) = Decimal::from_str_exact(&quote.bid) else {
            self.unreadable += 1;
            return;
        };
        let ts = quote.ts_event;
        if self.last_quote == Some((ts, price)) {
            return;
        }
        let start_ns = ts - ts % BASE_BAR_NS;
        if self.base.back().is_some_and(|bar| start_ns < bar.start_ns) {
            self.late += 1;
            return;
        }
        self.last_quote = Some((ts, price));
        self.since_ns.get_or_insert(ts);
        let part = Bar {
            start_ns: ts,
            open: price,
            high: price,
            low: price,
            close: price,
            partial: std::mem::take(&mut self.gap) || quote.conflated.is_some_and(|n| n > 1),
        };
        if let Some(bar) = merge(self.base.back_mut(), BASE_BAR_NS, &part) {
            self.base.push_back(bar);
        }
        for aggregate in &mut self.aggregates {
            add_to(
                Arc::make_mut(&mut aggregate.bars),
                aggregate.interval_ns,
                &part,
            );
        }
        if self.base.len() > BASE_BAR_LIMIT {
            self.base.pop_front();
            if let Some(oldest) = self.base.front_mut() {
                oldest.partial = true;
                self.since_ns = Some(oldest.start_ns);
            }
            for aggregate in &mut self.aggregates {
                aggregate.front_evicted = true;
            }
        }
    }

    /// Quotes may be missing from here to the next one: the bar in progress and the next one are partial.
    pub(crate) fn link_lost(&mut self) {
        if self.gap {
            return;
        }
        let Some(last) = self.base.back_mut() else {
            return;
        };
        self.gap = true;
        last.partial = true;
        for aggregate in &mut self.aggregates {
            if let Some(last) = Arc::make_mut(&mut aggregate.bars).last_mut() {
                last.partial = true;
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    pub(crate) fn view(&mut self, interval_ns: u64) -> BarsView {
        let interval_ns = interval_ns.max(BASE_BAR_NS);
        let index = match self
            .aggregates
            .iter()
            .position(|a| a.interval_ns == interval_ns)
        {
            Some(index) => index,
            None => {
                let mut bars = Vec::new();
                for part in &self.base {
                    add_to(&mut bars, interval_ns, part);
                }
                self.aggregates.push(Aggregate {
                    interval_ns,
                    bars: Arc::new(bars),
                    front_evicted: false,
                });
                self.aggregates.len() - 1
            }
        };
        let aggregate = &mut self.aggregates[index];
        if std::mem::take(&mut aggregate.front_evicted) {
            aggregate.follow_front(&self.base);
        }
        BarsView {
            interval_ns,
            price_side: "bid",
            since_ns: self.since_ns,
            bars: Arc::clone(&aggregate.bars),
            late: self.late,
            unreadable: self.unreadable,
        }
    }
}
