//! A watch that is kept open (`docs/client-core-contract.md` § Transport lanes). Watching is a read: nothing here
//! sends a command.

use std::{sync::Arc, time::Duration};

use serde_json::Value;
use tokio::{
    sync::mpsc::{self, error::SendError},
    time::sleep,
};

use crate::{Client, ClientError, Transport};

/// Events held for the consumer. When they are full the supervisor stops reading the watch.
const HELD_EVENTS: usize = 64;

/// The floor of a growing wait, so that a `first` of zero does not spin.
pub(crate) const SHORTEST_WAIT: Duration = Duration::from_millis(1);

/// The waits before watching again: `first`, doubling up to `longest`, never below [`SHORTEST_WAIT`].
#[derive(Debug, Clone, Copy)]
pub struct Waits {
    pub first: Duration,
    pub longest: Duration,
}

impl Default for Waits {
    fn default() -> Self {
        Self {
            first: Duration::from_millis(250),
            longest: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WatchEvent {
    /// A data message; the Gateway's final `closed` frame is never one.
    Message(Value),
    /// The link was lost; the watch is asked for again after `wait`.
    Resyncing { cause: ClientError, wait: Duration },
    /// Watching again after a `Resyncing`, `NotAvailable` or `Renamed`.
    Open,
    /// Refused with `403` or `404`, which is not proof of a revoked grant; asked again after `wait`.
    NotAvailable { cause: ClientError, wait: Duration },
    /// The account changed its name; `from` and `to` are the watched path.
    Renamed { from: String, to: String },
    /// The grant was revoked (`4403`). Final.
    Forbidden,
    /// The object was removed (`4404`). Final.
    Removed,
    /// Asking again cannot change the answer. Final.
    Failed(ClientError),
}

/// The events of one supervised watch, in order. `None` follows a final event. Dropping it ends the watch.
pub struct Follow {
    events: mpsc::Receiver<WatchEvent>,
}

impl Follow {
    pub async fn next(&mut self) -> Option<WatchEvent> {
        self.events.recv().await
    }
}

/// Watches `path` on a task of the current tokio runtime. `account` is the name of the account `path` belongs to, needed
/// to follow a rename. Both are canonical names (`adapter:/...`): a rename replaces the prefix `account` of `path`.
pub fn follow<T>(client: Arc<Client<T>>, path: &str, account: Option<&str>, waits: Waits) -> Follow
where
    T: Transport + Send + Sync + 'static,
    T::Stream: 'static,
{
    let (events, receiver) = mpsc::channel(HELD_EVENTS);
    let watched = Watched {
        path: path.to_owned(),
        account: account.map(str::to_owned),
    };
    tokio::spawn(async move {
        // Dropping the supervisor closes its socket, whatever it is waiting for.
        tokio::select! {
            () = events.closed() => {}
            _ = supervise(&client, watched, waits, &events) => {}
        }
    });
    Follow { events: receiver }
}

struct Watched {
    path: String,
    account: Option<String>,
}

impl Watched {
    /// Puts `new_name` in the place of the account name; the old and the new path.
    fn rename(&mut self, new_name: &str) -> Option<(String, String)> {
        if !is_account_name(new_name) {
            return None;
        }
        let below = self.path.strip_prefix(self.account.as_deref()?)?;
        if !(below.is_empty() || below.starts_with(['/', '?'])) {
            return None;
        }
        let to = format!("{new_name}{below}");
        self.account = Some(new_name.to_owned());
        Some((std::mem::replace(&mut self.path, to.clone()), to))
    }
}

/// A canonical `adapter:/<adapter>/<venue>/<environment>/<account>` name.
fn is_account_name(name: &str) -> bool {
    name.strip_prefix("adapter:/").is_some_and(|rest| {
        let segments = rest.split('/');
        segments.clone().count() == 4 && segments.clone().all(|s| !s.is_empty())
    }) && !name.contains(['?', '#'])
}

async fn supervise<T: Transport>(
    client: &Client<T>,
    mut watched: Watched,
    waits: Waits,
    events: &mpsc::Sender<WatchEvent>,
) -> Result<(), SendError<WatchEvent>> {
    // A failed send must end this: with a stream that is always ready, nothing else would yield.
    let mut backoff = waits.first;
    let mut lost = false;
    loop {
        let mut delivered = false;
        let end = match client.watch(&watched.path).await {
            Ok(mut watch) => {
                if lost {
                    events.send(WatchEvent::Open).await?;
                }
                loop {
                    match watch.next().await {
                        Ok(Some(value)) if value["type"] == "closed" => {}
                        Ok(Some(value)) => {
                            delivered = true;
                            backoff = waits.first;
                            events.send(WatchEvent::Message(value)).await?;
                        }
                        Ok(None) => break ClientError::ServerClosed,
                        Err(error) => break error,
                    }
                }
            }
            Err(error) => error,
        };
        lost = true;
        let wait = match end {
            ClientError::GrantRevoked => return events.send(WatchEvent::Forbidden).await,
            ClientError::Closed { code: 4404, .. } => {
                return events.send(WatchEvent::Removed).await;
            }
            ClientError::Renamed { path } => {
                let Some((from, to)) = path.as_deref().and_then(|new| watched.rename(new)) else {
                    let error = ClientError::Renamed { path };
                    return events.send(WatchEvent::Failed(error)).await;
                };
                events.send(WatchEvent::Renamed { from, to }).await?;
                if delivered {
                    continue;
                }
                grow(&mut backoff, waits.longest)
            }
            cause @ (ClientError::Forbidden(_) | ClientError::NotFound(_)) => {
                let wait = waits.longest;
                events
                    .send(WatchEvent::NotAvailable { cause, wait })
                    .await?;
                wait
            }
            error @ (ClientError::Unauthenticated(_)
            | ClientError::Http { status: 400, .. }
            | ClientError::SubprotocolNotSelected
            | ClientError::Decode(_)
            | ClientError::InvalidPath(_)
            | ClientError::InvalidToken
            | ClientError::InvalidServer(_)) => {
                return events.send(WatchEvent::Failed(error)).await;
            }
            cause => {
                let wait = grow(&mut backoff, waits.longest);
                events.send(WatchEvent::Resyncing { cause, wait }).await?;
                wait
            }
        };
        sleep(wait).await;
    }
}

/// The wait to use now; the next one is twice as long.
fn grow(backoff: &mut Duration, longest: Duration) -> Duration {
    let wait = (*backoff).min(longest).max(SHORTEST_WAIT);
    *backoff = wait.saturating_mul(2).min(longest);
    wait
}
