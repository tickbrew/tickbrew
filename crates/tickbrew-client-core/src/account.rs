//! Background feed for one account: supervised watches (`orders`, `external_orders`, `positions`, `balance`, `link`)
//! plus `instruments` reads at start, after reconnect, and after rename.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::{sync::mpsc, task::JoinHandle, time::sleep};

use crate::{
    AccountStore, AccountStream, AccountView, Client, ClientError, StreamStatus, Transport, Waits,
    WatchEvent, follow, store::status_for_read_error,
};

enum InstrumentsSignal {
    LinkLost(ClientError),
    Refresh,
    Renamed(String),
    Forbidden,
    Removed,
}

/// Runs the background watches and `instruments` reads of one account. Dropping it ends all tasks and sockets.
pub struct AccountFeed {
    store: Arc<Mutex<AccountStore>>,
    tasks: Vec<JoinHandle<()>>,
}

impl AccountFeed {
    /// Starts all streams of `account` on the current tokio runtime. `on_change` is called outside the store lock
    /// after each change so the UI can request a repaint.
    pub fn start<T, F>(client: Arc<Client<T>>, account: &str, waits: Waits, on_change: F) -> Self
    where
        T: Transport + Send + Sync + 'static,
        T::Stream: 'static,
        F: Fn() + Send + Sync + 'static,
    {
        let base = account.trim_end_matches('/').to_owned();
        let store = Arc::new(Mutex::new(AccountStore::new(&base)));
        let on_change: Arc<dyn Fn() + Send + Sync> = Arc::new(on_change);
        let (inst_tx, inst_rx) = mpsc::unbounded_channel();

        let mut tasks = Vec::with_capacity(6);
        for stream in [
            AccountStream::Orders,
            AccountStream::ExternalOrders,
            AccountStream::Positions,
            AccountStream::Balance,
            AccountStream::Link,
        ] {
            let path = format!("{base}{}", stream.suffix());
            let mut watch = follow(Arc::clone(&client), &path, Some(&base), waits);
            let store = Arc::clone(&store);
            let notify = Arc::clone(&on_change);
            let inst_tx = inst_tx.clone();
            tasks.push(tokio::spawn(async move {
                while let Some(event) = watch.next().await {
                    let signal = signal_for_instruments(stream, &event);
                    let changed = {
                        let mut guard = store.lock().unwrap_or_else(|e| e.into_inner());
                        let mut changed = guard.apply(stream, event);
                        match &signal {
                            Some(InstrumentsSignal::Forbidden) => {
                                changed |= guard.apply_instruments_event(WatchEvent::Forbidden);
                            }
                            Some(InstrumentsSignal::Removed) => {
                                changed |= guard.apply_instruments_event(WatchEvent::Removed);
                            }
                            _ => {}
                        }
                        changed
                    };
                    if let Some(sig) = signal {
                        let _ = inst_tx.send(sig);
                    }
                    if changed {
                        notify();
                    }
                }
            }));
        }

        tasks.push(tokio::spawn(run_instruments(
            client,
            base,
            waits,
            Arc::clone(&store),
            on_change,
            inst_rx,
        )));

        Self { store, tasks }
    }

    /// Cheap, consistent snapshot of all streams (`Arc` records, no deep copy).
    pub fn view(&self) -> AccountView {
        self.store.lock().unwrap_or_else(|e| e.into_inner()).view()
    }
}

impl Drop for AccountFeed {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn signal_for_instruments(stream: AccountStream, event: &WatchEvent) -> Option<InstrumentsSignal> {
    match event {
        WatchEvent::Forbidden => Some(InstrumentsSignal::Forbidden),
        WatchEvent::Removed => Some(InstrumentsSignal::Removed),
        WatchEvent::Renamed { to, .. } => to
            .strip_suffix(stream.suffix())
            .map(|acc| InstrumentsSignal::Renamed(acc.to_owned())),
        WatchEvent::Resyncing { cause, .. }
            if stream == AccountStream::Orders && *cause != ClientError::Lagged =>
        {
            Some(InstrumentsSignal::LinkLost(cause.clone()))
        }
        WatchEvent::Open if stream == AccountStream::Orders => Some(InstrumentsSignal::Refresh),
        _ => None,
    }
}

async fn run_instruments<T: Transport>(
    client: Arc<Client<T>>,
    mut account: String,
    waits: Waits,
    store: Arc<Mutex<AccountStore>>,
    notify: Arc<dyn Fn() + Send + Sync>,
    mut rx: mpsc::UnboundedReceiver<InstrumentsSignal>,
) {
    let mut backoff = waits.first;
    let mut need_fetch = true;

    loop {
        if need_fetch {
            need_fetch = false;
            let result = {
                let target = account.clone();
                let fetch = client.instruments(&target);
                tokio::pin!(fetch);
                loop {
                    tokio::select! {
                        res = &mut fetch => break Some(res),
                        sig = rx.recv() => match sig {
                            None | Some(InstrumentsSignal::Forbidden | InstrumentsSignal::Removed) => return,
                            Some(InstrumentsSignal::Renamed(new_account)) if new_account != account => {
                                rename_instruments(&store, &notify, &mut account, new_account);
                                backoff = waits.first;
                                need_fetch = true;
                                break None;
                            }
                            Some(InstrumentsSignal::Renamed(_)) => {}
                            Some(InstrumentsSignal::Refresh) => {
                                // Already fetching the current account.
                            }
                            Some(InstrumentsSignal::LinkLost(_)) => {
                                // Let the in-flight request conclude and classify its own error.
                            }
                        }
                    }
                }
            };
            let Some(result) = result else {
                continue;
            };
            let wait = match result {
                Ok(instruments) => {
                    backoff = waits.first;
                    let changed = {
                        let mut guard = store.lock().unwrap_or_else(|e| e.into_inner());
                        guard.apply_instruments(Ok(instruments))
                    };
                    if changed {
                        notify();
                    }
                    None
                }
                Err(error) => {
                    let retry = retry_wait(&error, &mut backoff, waits);
                    let changed = {
                        let mut guard = store.lock().unwrap_or_else(|e| e.into_inner());
                        guard.apply_instruments(Err(error))
                    };
                    if changed {
                        notify();
                    }
                    retry
                }
            };
            if let Some(delay) = wait {
                tokio::select! {
                    () = sleep(delay) => {
                        need_fetch = true;
                        continue;
                    }
                    sig = rx.recv() => match sig {
                        None | Some(InstrumentsSignal::Forbidden | InstrumentsSignal::Removed) => return,
                        Some(InstrumentsSignal::Renamed(new_account)) if new_account != account => {
                            rename_instruments(&store, &notify, &mut account, new_account);
                            backoff = waits.first;
                            need_fetch = true;
                            continue;
                        }
                        Some(InstrumentsSignal::Refresh) => {
                            backoff = waits.first;
                            need_fetch = true;
                            continue;
                        }
                        Some(InstrumentsSignal::LinkLost(_) | InstrumentsSignal::Renamed(_)) => {
                            need_fetch = true;
                            continue;
                        }
                    }
                }
            }
        }

        // Idle: wait for reconnect, rename, link loss, or revocation.
        let Some(sig) = rx.recv().await else {
            return;
        };
        match sig {
            InstrumentsSignal::Forbidden | InstrumentsSignal::Removed => return,
            InstrumentsSignal::LinkLost(cause) => {
                let changed = {
                    let mut guard = store.lock().unwrap_or_else(|e| e.into_inner());
                    if guard.view().instruments.status.is_current() {
                        guard.apply_instruments_event(WatchEvent::Resyncing {
                            cause,
                            wait: waits.first,
                        })
                    } else {
                        false
                    }
                };
                if changed {
                    notify();
                }
            }
            InstrumentsSignal::Refresh => {
                let is_final = {
                    let guard = store.lock().unwrap_or_else(|e| e.into_inner());
                    matches!(
                        guard.view().instruments.status,
                        StreamStatus::Forbidden
                            | StreamStatus::Removed
                            | StreamStatus::Failed { .. }
                    )
                };
                if !is_final {
                    backoff = waits.first;
                    need_fetch = true;
                }
            }
            InstrumentsSignal::Renamed(new_account) if new_account != account => {
                rename_instruments(&store, &notify, &mut account, new_account);
                backoff = waits.first;
                need_fetch = true;
            }
            InstrumentsSignal::Renamed(_) => {}
        }
    }
}

fn rename_instruments(
    store: &Mutex<AccountStore>,
    notify: &Arc<dyn Fn() + Send + Sync>,
    account: &mut String,
    new_account: String,
) {
    let from = format!("{account}/instruments");
    let to = format!("{new_account}/instruments");
    *account = new_account;
    let changed = {
        let mut guard = store.lock().unwrap_or_else(|e| e.into_inner());
        guard.apply_instruments_event(WatchEvent::Renamed { from, to })
    };
    if changed {
        notify();
    }
}

fn retry_wait(error: &ClientError, backoff: &mut Duration, waits: Waits) -> Option<Duration> {
    match status_for_read_error(error.clone()) {
        StreamStatus::NotAvailable { .. } => Some(waits.longest),
        StreamStatus::LinkLost { .. } => {
            let wait = (*backoff).min(waits.longest);
            *backoff = wait.saturating_mul(2).min(waits.longest);
            Some(wait)
        }
        StreamStatus::Failed { .. }
        | StreamStatus::Forbidden
        | StreamStatus::Removed
        | StreamStatus::Loading
        | StreamStatus::Current => None,
    }
}
