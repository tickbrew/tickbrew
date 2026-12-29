use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak, mpsc},
};

use tickbrew_client_core::{
    AccountFeed, AccountView, BarsView, Client, EngineFeed, EngineView, QuoteFeed, QuoteView,
    TokioTransport, Transport, Waits, types::Whoami,
};

use crate::{
    rules::{
        account_of_instrument, canonical_instrument_path, engine_notice, is_account_view_healthy,
        is_engine_link_lost, kind_symbol_of_instrument,
    },
    state::{AccountOption, normalize_server},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayEvent {
    Connected {
        server: String,
        user: String,
        accounts: Vec<AccountOption>,
    },
    ConnectFailed {
        server: String,
        cause: String,
    },
}

struct WorkerMessage {
    attempt_id: u64,
    preserve_session: bool,
    event: GatewayEvent,
    client: Option<Arc<Client<TokioTransport>>>,
}

/// Runs `whoami`, then discovers all accounts the user can read via `search:?q=&kind=account`.
/// Best-effort reads each account record to populate currency when available.
/// The bearer token is never included in returned errors.
pub async fn connect_and_discover<T: Transport>(
    client: Client<T>,
) -> Result<(Whoami, Vec<AccountOption>), String> {
    connect_and_discover_ref(&client).await
}

async fn connect_and_discover_ref<T: Transport>(
    client: &Client<T>,
) -> Result<(Whoami, Vec<AccountOption>), String> {
    let whoami = client.whoami().await.map_err(|e| e.to_string())?;
    let search = client
        .search("", Some("account"), Some(200))
        .await
        .map_err(|e| e.to_string())?;
    let mut accounts = Vec::new();
    for r in search.results.into_iter().filter(|r| r.kind == "account") {
        let meta = client.account(&r.path).await.ok();
        accounts.push(AccountOption {
            path: r.path,
            title: r.title,
            broker: r.broker.or_else(|| meta.as_ref().map(|a| a.broker.clone())),
            environment: r
                .environment
                .or_else(|| meta.as_ref().map(|a| a.environment.clone())),
            currency: meta.map(|a| a.currency),
        });
    }
    Ok((whoami, accounts))
}

pub struct GatewayWorker {
    runtime: tokio::runtime::Runtime,
    tx: mpsc::Sender<WorkerMessage>,
    rx: mpsc::Receiver<WorkerMessage>,
    attempt_id: u64,
    generation: u64,
    active_task: Option<tokio::task::AbortHandle>,
    client: Option<Arc<Client<TokioTransport>>>,
    repaint: Arc<dyn Fn() + Send + Sync>,
    engine_feed: Option<Arc<EngineFeed>>,
    account_feed: Option<(String, Arc<AccountFeed>)>,
    quote_feeds: BTreeMap<String, Arc<QuoteFeed>>,
    quote_gap_targets: Arc<Mutex<Vec<Weak<QuoteFeed>>>>,
}

impl GatewayWorker {
    pub fn new() -> Result<Self, String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| format!("failed to start async runtime: {e}"))?;
        let (tx, rx) = mpsc::channel();
        Ok(Self {
            runtime,
            tx,
            rx,
            attempt_id: 0,
            generation: 0,
            active_task: None,
            client: None,
            repaint: Arc::new(|| {}),
            engine_feed: None,
            account_feed: None,
            quote_feeds: BTreeMap::new(),
            quote_gap_targets: Arc::new(Mutex::new(Vec::new())),
        })
    }

    pub fn connect(
        &mut self,
        server: String,
        token: String,
        preserve_session: bool,
        repaint: Arc<dyn Fn() + Send + Sync>,
    ) {
        // Cancel any previous in-flight connect attempt.
        self.attempt_id = self.attempt_id.wrapping_add(1);
        let attempt_id = self.attempt_id;
        if let Some(prev) = self.active_task.take() {
            prev.abort();
        }
        // When connecting to another server or with another token, drop feeds and client at once
        // so old server/user data can never leak into the new session.
        if !preserve_session {
            self.generation = self.generation.wrapping_add(1);
            self.drop_all_feeds();
            self.client = None;
        }
        self.repaint = Arc::clone(&repaint);

        let client = match Client::<TokioTransport>::new(&server, &token) {
            Ok(client) => Arc::new(client),
            Err(err) => {
                let _ = self.tx.send(WorkerMessage {
                    attempt_id,
                    preserve_session,
                    event: GatewayEvent::ConnectFailed {
                        server,
                        cause: err.to_string(),
                    },
                    client: None,
                });
                repaint();
                return;
            }
        };
        let tx = self.tx.clone();
        let handle = self.runtime.spawn(async move {
            let (event, connected_client) = match connect_and_discover_ref(&client).await {
                Ok((whoami, accounts)) => (
                    GatewayEvent::Connected {
                        server,
                        user: whoami.user,
                        accounts,
                    },
                    Some(client),
                ),
                Err(cause) => (GatewayEvent::ConnectFailed { server, cause }, None),
            };
            let _ = tx.send(WorkerMessage {
                attempt_id,
                preserve_session,
                event,
                client: connected_client,
            });
            repaint();
        });
        self.active_task = Some(handle.abort_handle());
    }

    /// Which session this is: it changes whenever a session ends or a new connection succeeds.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    fn has_healthy_account_feed(&self) -> bool {
        self.account_feed
            .as_ref()
            .is_some_and(|(_, feed)| is_account_view_healthy(&feed.view()))
    }

    pub fn drain_events(&mut self, current_session: Option<(&str, &str)>) -> Vec<GatewayEvent> {
        let mut events = Vec::new();
        while let Ok(msg) = self.rx.try_recv() {
            if msg.attempt_id != self.attempt_id {
                continue;
            }
            if let Some(client) = msg.client {
                let same_owner = matches!(
                    (&msg.event, current_session),
                    (
                        GatewayEvent::Connected { server, user, .. },
                        Some((prev_server, prev_user)),
                    ) if normalize_server(prev_server) == normalize_server(server)
                        && prev_user == user
                );
                let keep_existing = msg.preserve_session
                    && same_owner
                    && self.client.is_some()
                    && self.has_healthy_account_feed();
                if !keep_existing {
                    self.drop_all_feeds();
                    self.client = Some(client);
                    self.generation = self.generation.wrapping_add(1);
                }
            }
            events.push(msg.event);
        }
        events
    }

    /// Runs `work` with the session's client, outside every feed: a feed reset, a reconnection or a change of account
    /// never aborts it. The window is repainted when it ends. `false` without a session.
    pub(crate) fn detached<F>(
        &self,
        work: impl FnOnce(Arc<Client<TokioTransport>>) -> F + Send + 'static,
    ) -> bool
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Some(client) = self.client.clone() else {
            return false;
        };
        let repaint = Arc::clone(&self.repaint);
        let work = work(client);
        self.runtime.spawn(async move {
            work.await;
            repaint();
        });
        true
    }

    /// Drops the active account and quote feeds while keeping the session-wide `engine:/` feed.
    pub fn drop_account_feeds(&mut self) {
        self.account_feed = None;
        self.quote_feeds.clear();
        self.quote_gap_targets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub fn drop_all_feeds(&mut self) {
        self.drop_account_feeds();
        self.engine_feed = None;
    }

    /// Ensures the single session-wide `engine:/` watch is running for the current connection.
    pub fn sync_engine_feed(&mut self) {
        if self.engine_feed.is_some() {
            return;
        }
        let Some(client) = self.client.as_ref() else {
            return;
        };
        let repaint = Arc::clone(&self.repaint);
        let gap_targets = Arc::clone(&self.quote_gap_targets);
        let _guard = self.runtime.enter();
        let feed = Arc::new_cyclic(|weak: &Weak<EngineFeed>| {
            let weak = Weak::clone(weak);
            EngineFeed::start(Arc::clone(client), Waits::default(), move || {
                if let Some(feed) = weak.upgrade()
                    && engine_notice(Some(&feed.view())).is_some()
                {
                    notify_quote_gaps(&gap_targets);
                }
                repaint();
            })
        });
        self.engine_feed = Some(feed);
    }

    /// Reads the session-wide `EngineFeed::view()` once for the current frame.
    pub fn snapshot_engine(&self) -> Option<EngineView> {
        self.engine_feed.as_ref().map(|feed| feed.view())
    }

    /// Ensures exactly one `AccountFeed` is running for `account`, dropping any previous account's
    /// feed and quote feeds immediately on change while keeping the session-wide `engine:/` watch.
    pub fn sync_account_feed(&mut self, account: Option<&str>) {
        let current = self.account_feed.as_ref().map(|(path, _)| path.as_str());
        if current == account {
            return;
        }
        self.drop_account_feeds();

        let (Some(account), Some(client)) = (account, self.client.as_ref()) else {
            return;
        };
        let repaint = Arc::clone(&self.repaint);
        let gap_targets = Arc::clone(&self.quote_gap_targets);
        let _guard = self.runtime.enter();
        let feed = Arc::new_cyclic(|weak: &Weak<AccountFeed>| {
            let weak = Weak::clone(weak);
            AccountFeed::start(Arc::clone(client), account, Waits::default(), move || {
                if let Some(feed) = weak.upgrade()
                    && is_engine_link_lost(&feed.view())
                {
                    notify_quote_gaps(&gap_targets);
                }
                repaint();
            })
        });
        self.account_feed = Some((account.to_owned(), feed));
    }

    /// Follows an account rename (`4410`) without restarting the running `AccountFeed`.
    /// Quote feeds of the old account that have already followed the rename are re-keyed;
    /// any still watching the old path are dropped so `sync_quote_feeds` starts them under the new name.
    pub fn follow_account_rename(&mut self, old_account: &str, new_account: &str) {
        if old_account == new_account {
            return;
        }
        if let Some((path, _)) = self.account_feed.as_mut()
            && path == old_account
        {
            *path = new_account.to_owned();
        }

        let old_keys: Vec<String> = self
            .quote_feeds
            .keys()
            .filter(|inst| account_of_instrument(inst) == Some(old_account))
            .cloned()
            .collect();
        for old_inst in old_keys {
            let Some(feed) = self.quote_feeds.remove(&old_inst) else {
                continue;
            };
            let Some(key) = kind_symbol_of_instrument(&old_inst) else {
                continue;
            };
            let new_inst = canonical_instrument_path(new_account, key);
            if feed.view().path == format!("{new_inst}/quotes")
                && !self.quote_feeds.contains_key(&new_inst)
            {
                self.quote_feeds.insert(new_inst, feed);
            }
        }
    }

    /// Reconciles active `QuoteFeed`s to match `needed`: drops feeds no longer needed and starts
    /// feeds for new instruments.
    pub fn sync_quote_feeds(&mut self, needed: &BTreeSet<String>) {
        let before = self.quote_feeds.len();
        self.quote_feeds.retain(|path, _| needed.contains(path));
        let mut changed = self.quote_feeds.len() != before;

        if let Some(client) = self.client.as_ref() {
            let _guard = self.runtime.enter();
            for instrument in needed {
                if self.quote_feeds.contains_key(instrument) {
                    continue;
                }
                let repaint = Arc::clone(&self.repaint);
                let feed = Arc::new(QuoteFeed::start(
                    Arc::clone(client),
                    instrument,
                    Waits::default(),
                    move || repaint(),
                ));
                self.quote_feeds.insert(instrument.clone(), feed);
                changed = true;
            }
        }
        if changed {
            let mut targets = self
                .quote_gap_targets
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            targets.clear();
            targets.extend(self.quote_feeds.values().map(Arc::downgrade));
        }
    }

    /// Marks a gap in the bars of every active `QuoteFeed` of `expected_account` (used when the
    /// engine link is lost while the quote watches remain open).
    pub fn mark_quote_gaps(&self, expected_account: &str) {
        for (instrument, feed) in &self.quote_feeds {
            if account_of_instrument(instrument) == Some(expected_account) {
                feed.link_lost();
            }
        }
    }

    /// Reads the active `AccountFeed::view()` once for the current frame, only if it matches
    /// `expected_account`.
    pub fn snapshot_account(&self, expected_account: &str) -> Option<AccountView> {
        let (path, feed) = self.account_feed.as_ref()?;
        if path != expected_account {
            return None;
        }
        Some(feed.view())
    }

    /// The bars of one instrument's feed, only when the instrument belongs to `expected_account`.
    pub fn snapshot_bars(
        &self,
        expected_account: &str,
        instrument: &str,
        interval_ns: u64,
    ) -> Option<BarsView> {
        if account_of_instrument(instrument) != Some(expected_account) {
            return None;
        }
        Some(self.quote_feeds.get(instrument)?.bars(interval_ns))
    }

    /// Reads every active `QuoteFeed::view()` once for the current frame, filtered to
    /// `expected_account`.
    pub fn snapshot_quotes(&self, expected_account: &str) -> BTreeMap<String, QuoteView> {
        let mut out = BTreeMap::new();
        for (instrument, feed) in &self.quote_feeds {
            if account_of_instrument(instrument) == Some(expected_account) {
                out.insert(instrument.clone(), feed.view());
            }
        }
        out
    }
}

impl Drop for GatewayWorker {
    fn drop(&mut self) {
        if let Some(task) = self.active_task.take() {
            task.abort();
        }
        self.drop_all_feeds();
    }
}

fn notify_quote_gaps(targets: &Mutex<Vec<Weak<QuoteFeed>>>) {
    let feeds: Vec<Arc<QuoteFeed>> = {
        let mut guard = targets.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|w| w.strong_count() > 0);
        guard.iter().filter_map(Weak::upgrade).collect()
    };
    for feed in feeds {
        feed.link_lost();
    }
}
