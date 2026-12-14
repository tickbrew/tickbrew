//! The visible state of the live feed, in this app's own types. The adapter writes it from the worker thread; the UI
//! reads it every frame. Nothing here is retried or resent: a failure stays on screen until the user acts.

use std::sync::{Arc, Mutex};

/// A callback that wakes the UI thread (`egui::Context::request_repaint`).
pub type Repaint = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum FeedState {
    /// No watch is open.
    #[default]
    Idle,
    Connecting,
    Live,
    /// The watch ended abnormally or could not open (4403, 4410, 1013, a refusal, a lost connection). The text is
    /// shown as is.
    Failed(String),
    /// The server closed the watch normally.
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FeedStatus {
    pub state: FeedState,
    /// Quotes pushed to the chart.
    pub quotes: u64,
    /// Quotes dropped because the bid, the ask or the time was not readable.
    pub dropped: u64,
}

/// Shared, cheap to clone.
#[derive(Clone, Default)]
pub struct StatusBoard(Arc<Mutex<FeedStatus>>);

impl StatusBoard {
    pub fn snapshot(&self) -> FeedStatus {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn update(&self, change: impl FnOnce(&mut FeedStatus)) {
        change(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()));
    }

    /// A new subscription starts its counters over.
    pub(crate) fn reset(&self, state: FeedState) {
        self.update(|s| {
            *s = FeedStatus {
                state,
                ..FeedStatus::default()
            }
        });
    }
}
