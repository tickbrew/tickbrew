use std::sync::{Arc, mpsc};

use tickbrew_client_core::{Client, TokioTransport, Transport, types::Whoami};

use crate::state::AccountOption;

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

/// Runs `whoami`, then discovers all accounts the user can read via `search:?q=&kind=account`.
/// The bearer token is never included in returned errors.
pub async fn connect_and_discover<T: Transport>(
    client: Client<T>,
) -> Result<(Whoami, Vec<AccountOption>), String> {
    let whoami = client.whoami().await.map_err(|e| e.to_string())?;
    let search = client
        .search("", Some("account"), Some(200))
        .await
        .map_err(|e| e.to_string())?;
    let accounts = search
        .results
        .into_iter()
        .filter(|r| r.kind == "account")
        .map(|r| AccountOption {
            path: r.path,
            title: r.title,
            broker: r.broker,
            environment: r.environment,
        })
        .collect();
    Ok((whoami, accounts))
}

pub struct GatewayWorker {
    runtime: tokio::runtime::Runtime,
    tx: mpsc::Sender<GatewayEvent>,
    rx: mpsc::Receiver<GatewayEvent>,
    active_task: Option<tokio::task::AbortHandle>,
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
            active_task: None,
        })
    }

    pub fn connect(&mut self, server: String, token: String, repaint: Arc<dyn Fn() + Send + Sync>) {
        if let Some(prev) = self.active_task.take() {
            prev.abort();
        }
        let client = match Client::<TokioTransport>::new(&server, &token) {
            Ok(client) => client,
            Err(err) => {
                let _ = self.tx.send(GatewayEvent::ConnectFailed {
                    server,
                    cause: err.to_string(),
                });
                repaint();
                return;
            }
        };
        let tx = self.tx.clone();
        let handle = self.runtime.spawn(async move {
            let event = match connect_and_discover(client).await {
                Ok((whoami, accounts)) => GatewayEvent::Connected {
                    server,
                    user: whoami.user,
                    accounts,
                },
                Err(cause) => GatewayEvent::ConnectFailed { server, cause },
            };
            let _ = tx.send(event);
            repaint();
        });
        self.active_task = Some(handle.abort_handle());
    }

    pub fn drain_events(&self) -> Vec<GatewayEvent> {
        self.rx.try_iter().collect()
    }
}

impl Drop for GatewayWorker {
    fn drop(&mut self) {
        if let Some(task) = self.active_task.take() {
            task.abort();
        }
    }
}
