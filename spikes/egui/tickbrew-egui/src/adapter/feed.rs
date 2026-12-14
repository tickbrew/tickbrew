//! The `Datafeed` and `SymbolSearch` over the Gateway, and the worker thread that runs the async client.
//!
//! The trait methods run on the UI thread and only hand a command to the worker (an unbounded channel send never
//! blocks); the worker answers through `Reply` and `Sink` from its own thread. `unsubscribe` aborts the watch task
//! from the worker, so neither it nor `Drop` joins or waits on anything.

use std::{collections::HashMap, rc::Rc, sync::mpsc, time::Duration};

use egui_charts::{
    data::{
        Datafeed, FeedError, FeedStatus as SinkStatus, HistoryPage, HistoryRequest, Reply, Sink,
        Subscription, SubscriptionId,
    },
    model::Instrument,
    services::{AccountEvent, Events},
    services::{SymbolQuery, SymbolSearch},
};
use tickbrew_client::{Client, ClientError, Transport, types::Quote};
use tokio::{sync::mpsc::UnboundedSender, task::AbortHandle};

use super::{broker::run_account, convert::quote_to_pushes};
use crate::status::{AccountBoard, FeedState, Repaint, StatusBoard};

/// One search result, in this app's own type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hit {
    /// The canonical instrument name, used as the chart symbol.
    pub path: String,
    pub title: String,
}

/// What the worker tells the UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Whoami(Result<String, String>),
    SearchDone {
        seq: u64,
        result: Result<Vec<Hit>, String>,
    },
    /// The accounts the user can read (`search:?kind=account`).
    AccountsDone {
        seq: u64,
        result: Result<Vec<Hit>, String>,
    },
}

const SEARCH_TIMEOUT: Duration = Duration::from_secs(10);
/// The Gateway caps `limit` at 200.
const MAX_LIMIT: u32 = 200;

pub(super) enum Cmd {
    Whoami,
    AppSearch {
        seq: u64,
        text: String,
    },
    AppSearchAccounts {
        seq: u64,
        text: String,
    },
    /// Reads an account, then watches it; replaces the account connected before.
    ConnectAccount {
        path: String,
        events: Events<AccountEvent>,
        board: AccountBoard,
    },
    Search {
        query: SymbolQuery,
        reply: Reply<Vec<Instrument>>,
    },
    Subscribe {
        id: SubscriptionId,
        path: String,
        sink: Sink,
    },
    Unsubscribe(SubscriptionId),
}

/// The handle the UI thread holds; sending never blocks.
#[derive(Clone)]
pub struct TickbrewFeed {
    tx: UnboundedSender<Cmd>,
}

impl TickbrewFeed {
    pub(super) fn send(&self, cmd: Cmd) -> bool {
        self.tx.send(cmd).is_ok()
    }
}

impl Datafeed for TickbrewFeed {
    /// The Gateway has no bars: an empty page that ends the history, so the chart does not ask again.
    fn history(&self, _request: HistoryRequest, reply: Reply<HistoryPage>) {
        reply.send(Ok(HistoryPage::new(Vec::new(), true)));
    }

    fn subscribe(&self, subscription: Subscription) {
        let (id, path, sink) = (subscription.id, subscription.symbol, subscription.sink);
        let sink_for_error = sink.clone();
        if !self.send(Cmd::Subscribe { id, path, sink }) {
            sink_for_error.set_status(SinkStatus::Disconnected);
            sink_for_error.report_error(FeedError::Other("the Gateway worker has stopped".into()));
        }
    }

    fn unsubscribe(&self, id: SubscriptionId) {
        let _ = self.send(Cmd::Unsubscribe(id));
    }
}

impl SymbolSearch for TickbrewFeed {
    fn search(&self, query: SymbolQuery, reply: Reply<Vec<Instrument>>) {
        // A failed send drops the command and with it the reply, which then answers `Unanswered`.
        let _ = self.send(Cmd::Search { query, reply });
    }
}

/// Starts the worker thread and returns the feed handle. `make_client` runs on that thread, so the client (and its
/// futures) never has to be `Send`.
pub(super) fn spawn_worker<T: Transport + 'static>(
    make_client: impl FnOnce() -> Client<T> + Send + 'static,
    board: StatusBoard,
    repaint: Repaint,
    events: mpsc::Sender<Event>,
) -> TickbrewFeed {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Cmd>();
    std::thread::Builder::new()
        .name("tickbrew-gateway".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a current-thread runtime");
            let local = tokio::task::LocalSet::new();
            local.block_on(&runtime, async move {
                let client = Rc::new(make_client());
                let mut watches: HashMap<SubscriptionId, AbortHandle> = HashMap::new();
                let mut account: Option<AbortHandle> = None;
                // Ends when every `TickbrewFeed` is dropped; the pending tasks die with the `LocalSet`.
                while let Some(cmd) = rx.recv().await {
                    match cmd {
                        Cmd::Whoami => {
                            let (client, events, repaint) =
                                (client.clone(), events.clone(), repaint.clone());
                            tokio::task::spawn_local(async move {
                                let result = client
                                    .whoami()
                                    .await
                                    .map(|w| w.user)
                                    .map_err(|e| e.to_string());
                                let _ = events.send(Event::Whoami(result));
                                repaint();
                            });
                        }
                        Cmd::AppSearch { seq, text } => {
                            let (client, events, repaint) =
                                (client.clone(), events.clone(), repaint.clone());
                            tokio::task::spawn_local(async move {
                                let result = hits(&client, &text, "instrument", 0, 50).await;
                                let _ = events.send(Event::SearchDone { seq, result });
                                repaint();
                            });
                        }
                        Cmd::AppSearchAccounts { seq, text } => {
                            let (client, events, repaint) =
                                (client.clone(), events.clone(), repaint.clone());
                            tokio::task::spawn_local(async move {
                                let result = hits(&client, &text, "account", 0, MAX_LIMIT).await;
                                let _ = events.send(Event::AccountsDone { seq, result });
                                repaint();
                            });
                        }
                        Cmd::ConnectAccount {
                            path,
                            events,
                            board,
                        } => {
                            if let Some(old) = account.take() {
                                old.abort();
                            }
                            let task = tokio::task::spawn_local(run_account(
                                client.clone(),
                                path,
                                events,
                                board,
                                repaint.clone(),
                            ));
                            account = Some(task.abort_handle());
                        }
                        Cmd::Search { query, reply } => {
                            let client = client.clone();
                            tokio::task::spawn_local(async move {
                                // Nothing to ask for: no Gateway request.
                                if query.limit == 0 || query.offset >= MAX_LIMIT as usize {
                                    reply.send(Ok(Vec::new()));
                                    return;
                                }
                                let want = query
                                    .offset
                                    .saturating_add(query.limit)
                                    .min(MAX_LIMIT as usize)
                                    as u32;
                                let found =
                                    hits(&client, &query.text, "instrument", query.offset, want)
                                        .await;
                                reply.send(found.map_err(FeedError::Other).map(|hits| {
                                    hits.into_iter()
                                        .take(query.limit)
                                        .map(|h| Instrument::new(h.path).with_description(h.title))
                                        .collect()
                                }));
                            });
                        }
                        Cmd::Subscribe { id, path, sink } => {
                            let task = tokio::task::spawn_local(run_watch(
                                client.clone(),
                                path,
                                sink,
                                board.clone(),
                                repaint.clone(),
                            ));
                            if let Some(old) = watches.insert(id, task.abort_handle()) {
                                old.abort();
                            }
                        }
                        Cmd::Unsubscribe(id) => {
                            if let Some(task) = watches.remove(&id) {
                                task.abort();
                            }
                        }
                    }
                }
            });
        })
        .expect("the worker thread");
    TickbrewFeed { tx }
}

/// `search:` for one `kind` (`instrument` or `account`), skipping `skip` and asking the Gateway for `want` in all.
async fn hits<T: Transport>(
    client: &Client<T>,
    text: &str,
    kind: &str,
    skip: usize,
    want: u32,
) -> Result<Vec<Hit>, String> {
    let search = client.search(text, Some(kind), Some(want.clamp(1, MAX_LIMIT)));
    let found = tokio::time::timeout(SEARCH_TIMEOUT, search)
        .await
        .map_err(|_| "the search timed out".to_owned())?
        .map_err(|e| e.to_string())?;
    Ok(found
        .results
        .into_iter()
        .skip(skip)
        .map(|r| Hit {
            path: r.path,
            title: r.title,
        })
        .collect())
}

/// One watch, from open to its end. Never retried: any failure is shown and the task ends.
async fn run_watch<T: Transport>(
    client: Rc<Client<T>>,
    path: String,
    sink: Sink,
    board: StatusBoard,
    repaint: Repaint,
) {
    let fail = |message: String| {
        sink.set_status(SinkStatus::Disconnected);
        sink.report_error(FeedError::Other(message.clone()));
        board.update(|s| s.state = FeedState::Failed(message));
        repaint();
    };
    // The subscription ended before the watch started: touch neither the status nor the network.
    if !sink.is_active() {
        return;
    }
    board.reset(FeedState::Connecting);
    sink.set_status(SinkStatus::Connecting);
    repaint();
    let opened = client.watch_quotes(&path).await;
    // The subscription ended while the watch opened: leave the status to its successor.
    if !sink.is_active() {
        return;
    }
    let mut watch = match opened {
        Ok(watch) => watch,
        Err(e) => return fail(describe(&e)),
    };
    sink.set_status(SinkStatus::Live);
    board.update(|s| s.state = FeedState::Live);
    repaint();
    loop {
        if !sink.is_active() {
            return;
        }
        let next = watch.next_as::<Quote>().await;
        if !sink.is_active() {
            return;
        }
        match next {
            Ok(Some(quote)) => match quote_to_pushes(&quote, &path) {
                Ok((tick, level1)) => {
                    sink.push_tick(tick);
                    sink.push_quote(level1);
                    board.update(|s| s.quotes += 1);
                }
                Err(_) => {
                    board.update(|s| s.dropped += 1);
                    repaint();
                }
            },
            Ok(None) => {
                sink.set_status(SinkStatus::Disconnected);
                board.update(|s| s.state = FeedState::Closed);
                repaint();
                return;
            }
            Err(e) => return fail(describe(&e)),
        }
    }
}

fn describe(e: &ClientError) -> String {
    e.to_string()
}

#[cfg(test)]
mod tests;
