//! Venue position prices and who opened each position and working order, as the venue's `label` shows it (`docs/account-authority.md`).

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use nautilus_model::identifiers::{PositionId, VenueOrderId};

/// The `label` of every new order TickBrew sends; cTrader keeps it on the order and on the position it opens.
pub const ORDER_LABEL: &str = "tickbrew";

#[derive(Debug, Default)]
struct Owners {
    positions: HashMap<PositionId, bool>,
    orders: HashMap<VenueOrderId, bool>,
    venue_prices: HashMap<PositionId, String>,
}

/// The venue prices and owners the execution client has read from the venue, by the ids its reports use. `Some(true)`: the venue's
/// label is [`ORDER_LABEL`]. `Some(false)`: the venue reported it with another label or none. `None`: never seen.
///
/// An entry stays after its position closes or its order ends, so the owner of a closing event can still be read.
/// The label is evidence, not security: another program could write it.
#[derive(Debug, Default)]
pub struct SharedOwners {
    inner: Mutex<Owners>,
}

impl SharedOwners {
    /// The venue's latest average entry price, absent when unreported or closed.
    #[must_use]
    pub fn venue_avg_px_open(&self, id: &PositionId) -> Option<String> {
        self.lock().venue_prices.get(id).cloned()
    }

    pub(crate) fn record_venue_price(&self, id: PositionId, price: Option<String>) {
        let mut state = self.lock();
        if let Some(price) = price {
            state.venue_prices.insert(id, price);
        } else {
            state.venue_prices.remove(&id);
        }
    }

    #[must_use]
    pub fn position(&self, id: &PositionId) -> Option<bool> {
        self.lock().positions.get(id).copied()
    }

    #[must_use]
    pub fn order(&self, id: &VenueOrderId) -> Option<bool> {
        self.lock().orders.get(id).copied()
    }

    /// `label` is the position's own (the opener's), never an order's.
    pub fn record_position(&self, id: PositionId, label: Option<&str>) {
        self.lock().positions.insert(id, label == Some(ORDER_LABEL));
    }

    pub(crate) fn record_order(&self, id: VenueOrderId, label: Option<&str>) {
        self.lock().orders.insert(id, label == Some(ORDER_LABEL));
    }

    fn lock(&self) -> MutexGuard<'_, Owners> {
        // Each write is one insert, so a poisoned map is still whole.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
