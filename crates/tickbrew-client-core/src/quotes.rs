//! Background feed for one instrument's quote stream.

use std::sync::{Arc, Mutex};

use tokio::task::JoinHandle;

use crate::{BarsView, Client, QuoteStore, QuoteView, Transport, Waits, follow};

/// Runs the supervised quote watch for one instrument. Dropping it ends its task and socket.
pub struct QuoteFeed {
    store: Arc<Mutex<QuoteStore>>,
    task: JoinHandle<()>,
}

impl QuoteFeed {
    /// Starts watching `<instrument>/quotes` on the current tokio runtime. `on_change` is called outside the store
    /// lock after each change so the UI can request a repaint.
    pub fn start<T, F>(client: Arc<Client<T>>, instrument: &str, waits: Waits, on_change: F) -> Self
    where
        T: Transport + Send + Sync + 'static,
        T::Stream: 'static,
        F: Fn() + Send + Sync + 'static,
    {
        let trimmed = instrument.trim_end_matches('/');
        let quotes_path = format!("{trimmed}/quotes");
        let account = account_of_instrument(trimmed);
        let store = Arc::new(Mutex::new(QuoteStore::new(&quotes_path)));
        let mut watch = follow(client, &quotes_path, account, waits);
        let store_task = Arc::clone(&store);
        let task = tokio::spawn(async move {
            while let Some(event) = watch.next().await {
                let changed = {
                    let mut guard = store_task.lock().unwrap_or_else(|e| e.into_inner());
                    guard.apply(event)
                };
                if changed {
                    on_change();
                }
            }
        });
        Self { store, task }
    }

    /// Cheap snapshot of the last quote, status, and cumulative count of quotes received.
    pub fn view(&self) -> QuoteView {
        self.store.lock().unwrap_or_else(|e| e.into_inner()).view()
    }

    /// The time bars built from every quote received, not only those a `view` saw.
    pub fn bars(&self, interval_ns: u64) -> BarsView {
        self.store
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .bars(interval_ns)
    }

    /// Marks a gap in the bar series while keeping the quote watch open (for example when only the
    /// engine link is lost). Returns `true` when a bar was newly marked partial.
    pub fn link_lost(&self) -> bool {
        self.store
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .link_lost()
    }
}

impl Drop for QuoteFeed {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Extracts the canonical account prefix from `adapter:/<a>/<b>/<c>/<d>/instruments/...`.
fn account_of_instrument(instrument: &str) -> Option<&str> {
    if let Some(rest) = instrument.strip_prefix("adapter:/") {
        let mut slashes = rest.match_indices('/');
        let (fourth, _) = slashes.nth(3)?;
        if rest[fourth..].starts_with("/instruments/") {
            return Some(&instrument[.."adapter:/".len() + fourth]);
        }
    }
    instrument.split_once("/instruments/").map(|(acc, _)| acc)
}
