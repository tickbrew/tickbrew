//! A scripted local cTrader server for session and adapter tests (cargo feature `test-util`). It accepts any number of connections,
//! answers by `payloadType`, logs every message it receives (tagged with the connection index)
//! and can drop the current connection on demand.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::credentials::{self, Credentials};
use crate::framing::{decode_ws, encode_ws, wrap};
use crate::pb::*;
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, watch};
use tokio_tungstenite::{accept_async, tungstenite::Message as Ws};

pub type P = ProtoOaPayloadType;

/// Scripted behavior, adjustable while the server runs.
#[derive(Clone)]
pub struct Script {
    /// `(ctidTraderAccountId, isLive)`
    pub accounts: Vec<(u64, Option<bool>)>,
    /// Payload types that are never answered.
    pub silent: Vec<u32>,
    /// Answers to these payload types are delayed.
    pub delay: Vec<(u32, Duration)>,
    /// Replaces the scripted answer to a payload type with this message verbatim. An empty
    /// `client_msg_id` (`Some("")`) is filled in with the request's id.
    pub replace: Vec<(u32, ProtoMessage)>,
    /// A `ProtoOASubscribeSpotsReq` naming any of these symbol ids is refused as a whole with
    /// `INVALID_REQUEST` (the venue names no symbol in a refusal).
    pub refuse_spots: Vec<i64>,
    /// A `ProtoOASubscribeSpotsReq` naming any of these symbol ids is answered `ALREADY_SUBSCRIBED`
    /// as a whole (the venue names no symbol in an error).
    pub already_subscribed: Vec<i64>,
    /// One-shot answers: the first entry for a payload type is removed and used for the next
    /// request of that type (an empty `client_msg_id` is filled in with the request's id). When no
    /// entry is left the usual answer applies.
    pub queue: Vec<(u32, ProtoMessage)>,
    /// One-shot: the first request of this payload type stalls its connection. It is logged and not answered,
    /// and the server reads and sends nothing more on that connection until a later [`Server::resume`];
    /// [`Server::kick`] still drops it. Off by default.
    pub stall: Option<u32>,
}

impl Default for Script {
    fn default() -> Self {
        Self {
            accounts: vec![(1, Some(false))],
            silent: vec![],
            delay: vec![],
            replace: vec![],
            refuse_spots: vec![],
            already_subscribed: vec![],
            queue: vec![],
            stall: None,
        }
    }
}

pub struct Server {
    pub url: String,
    /// `(connection index, message)` in arrival order.
    pub log: Arc<Mutex<Vec<(usize, ProtoMessage)>>>,
    pub script: Arc<Mutex<Script>>,
    kick: watch::Sender<u64>,
    push: broadcast::Sender<ProtoMessage>,
    accepted: Arc<Mutex<Vec<Instant>>>,
    resume: watch::Sender<u64>,
}

impl Server {
    /// Drops the current connection without a close handshake.
    pub fn kick(&self) {
        self.kick.send_modify(|n| *n += 1);
    }

    /// Lets the connection stalled by [`Script::stall`] read again what had reached the server. Called before a
    /// stall, it does nothing to it.
    pub fn resume(&self) {
        self.resume.send_modify(|n| *n += 1);
    }

    /// Sends a message to the client on the current connection(s), uncorrelated.
    pub fn push(&self, m: ProtoMessage) {
        let _ = self.push.send(m);
    }

    pub fn set_replace(&self, replace: Vec<(u32, ProtoMessage)>) {
        self.script.lock().unwrap().replace = replace;
    }

    pub fn set_accounts(&self, accounts: Vec<(u64, Option<bool>)>) {
        self.script.lock().unwrap().accounts = accounts;
    }

    pub fn set_already_subscribed(&self, ids: Vec<i64>) {
        self.script.lock().unwrap().already_subscribed = ids;
    }

    /// Queues one-shot answers, consumed in order per payload type.
    pub fn set_queue(&self, queue: Vec<(u32, ProtoMessage)>) {
        self.script.lock().unwrap().queue = queue;
    }

    pub fn set_silent(&self, silent: Vec<u32>) {
        self.script.lock().unwrap().silent = silent;
    }

    /// Payload types received on connection `conn`, heartbeats excluded.
    pub fn types_on(&self, conn: usize) -> Vec<u32> {
        let hb = ProtoPayloadType::HeartbeatEvent as u32;
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|(c, m)| *c == conn && m.payload_type != hb)
            .map(|(_, m)| m.payload_type)
            .collect()
    }

    pub fn all_types(&self) -> Vec<u32> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .map(|(_, m)| m.payload_type)
            .collect()
    }

    pub fn count(&self, t: u32) -> usize {
        self.all_types().iter().filter(|&&x| x == t).count()
    }

    pub fn requests<M: Message + Default>(&self, t: P) -> Vec<M> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, m)| m.payload_type == t as u32)
            .map(|(_, m)| M::decode(m.payload.as_deref().unwrap()).unwrap())
            .collect()
    }

    pub fn requests_on<M: Message + Default>(&self, conn: usize, t: P) -> Vec<M> {
        let log = self.log.lock().unwrap();
        log.iter()
            .filter(|(c, m)| *c == conn && m.payload_type == t as u32)
            .map(|(_, m)| M::decode(m.payload.as_deref().unwrap()).unwrap())
            .collect()
    }

    pub fn connections(&self) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .map(|(c, _)| c + 1)
            .max()
            .unwrap_or(0)
    }

    /// TCP connections accepted, including ones that have sent no request yet.
    pub fn accepted_connections(&self) -> usize {
        self.accepted.lock().unwrap().len()
    }

    /// When the server accepted the indexed TCP connection.
    pub fn accepted_at(&self, conn: usize) -> Option<Instant> {
        self.accepted.lock().unwrap().get(conn).copied()
    }

    /// WebSocket connections still being served.
    pub fn active_connections(&self) -> usize {
        self.push.receiver_count()
    }
}

fn msg<M: Message>(t: P, m: &M, id: &Option<String>) -> ProtoMessage {
    wrap(t as u32, m, id.clone())
}

fn script(m: &ProtoMessage, cfg: &Script) -> Vec<ProtoMessage> {
    let id = &m.client_msg_id;
    let a = 1;
    let is = |p: P| m.payload_type == p as u32;
    let body = || m.payload.as_deref().unwrap_or_default();
    if is(P::ProtoOaApplicationAuthReq) {
        vec![msg(
            P::ProtoOaApplicationAuthRes,
            &ProtoOaApplicationAuthRes::default(),
            id,
        )]
    } else if is(P::ProtoOaGetAccountsByAccessTokenReq) {
        let list = cfg
            .accounts
            .iter()
            .map(|&(i, live)| ProtoOaCtidTraderAccount {
                ctid_trader_account_id: i,
                is_live: live,
                ..Default::default()
            })
            .collect();
        let r = ProtoOaGetAccountListByAccessTokenRes {
            access_token: "x".into(),
            ctid_trader_account: list,
            ..Default::default()
        };
        vec![msg(P::ProtoOaGetAccountsByAccessTokenRes, &r, id)]
    } else if is(P::ProtoOaAccountAuthReq) {
        let req = ProtoOaAccountAuthReq::decode(body()).unwrap();
        vec![msg(
            P::ProtoOaAccountAuthRes,
            &ProtoOaAccountAuthRes {
                ctid_trader_account_id: req.ctid_trader_account_id,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaTraderReq) {
        let tr = ProtoOaTrader {
            ctid_trader_account_id: a,
            balance: 12_345,
            deposit_asset_id: 3,
            money_digits: Some(2),
            ..Default::default()
        };
        vec![msg(
            P::ProtoOaTraderRes,
            &ProtoOaTraderRes {
                ctid_trader_account_id: a,
                trader: tr,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSymbolsListReq) {
        let s = ProtoOaLightSymbol {
            symbol_id: 1,
            symbol_name: Some("EURUSD".into()),
            ..Default::default()
        };
        vec![msg(
            P::ProtoOaSymbolsListRes,
            &ProtoOaSymbolsListRes {
                ctid_trader_account_id: a,
                symbol: vec![s],
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSymbolByIdReq) {
        let req = ProtoOaSymbolByIdReq::decode(body()).unwrap();
        let syms = req
            .symbol_id
            .iter()
            .map(|&i| ProtoOaSymbol {
                symbol_id: i,
                digits: 5,
                pip_position: 4,
                ..Default::default()
            })
            .collect();
        vec![msg(
            P::ProtoOaSymbolByIdRes,
            &ProtoOaSymbolByIdRes {
                ctid_trader_account_id: a,
                symbol: syms,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaAssetListReq) {
        vec![msg(
            P::ProtoOaAssetListRes,
            &ProtoOaAssetListRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaAssetClassListReq) {
        vec![msg(
            P::ProtoOaAssetClassListRes,
            &ProtoOaAssetClassListRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSymbolCategoryReq) {
        vec![msg(
            P::ProtoOaSymbolCategoryRes,
            &ProtoOaSymbolCategoryListRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaSubscribeSpotsReq) {
        let req = ProtoOaSubscribeSpotsReq::decode(body()).unwrap();
        if req.symbol_id.iter().any(|s| cfg.refuse_spots.contains(s)) {
            let e = ProtoOaErrorRes {
                error_code: "INVALID_REQUEST".into(),
                ctid_trader_account_id: Some(a),
                ..Default::default()
            };
            return vec![msg(P::ProtoOaErrorRes, &e, id)];
        }
        if req
            .symbol_id
            .iter()
            .any(|s| cfg.already_subscribed.contains(s))
        {
            let e = ProtoOaErrorRes {
                error_code: "ALREADY_SUBSCRIBED".into(),
                ctid_trader_account_id: Some(a),
                ..Default::default()
            };
            return vec![msg(P::ProtoOaErrorRes, &e, id)];
        }
        let mut out = vec![msg(
            P::ProtoOaSubscribeSpotsRes,
            &ProtoOaSubscribeSpotsRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )];
        for &s in &req.symbol_id {
            let e = ProtoOaSpotEvent {
                ctid_trader_account_id: a,
                symbol_id: s,
                bid: Some(110_000),
                ask: Some(110_020),
                timestamp: req
                    .subscribe_to_spot_timestamp
                    .filter(|&b| b)
                    .map(|_| 1_700_000_000_000),
                ..Default::default()
            };
            out.push(msg(P::ProtoOaSpotEvent, &e, &None));
        }
        out
    } else if is(P::ProtoOaUnsubscribeSpotsReq) {
        vec![msg(
            P::ProtoOaUnsubscribeSpotsRes,
            &ProtoOaUnsubscribeSpotsRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaReconcileReq) {
        vec![msg(
            P::ProtoOaReconcileRes,
            &ProtoOaReconcileRes {
                ctid_trader_account_id: a,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaOrderListReq) {
        vec![msg(
            P::ProtoOaOrderListRes,
            &ProtoOaOrderListRes {
                ctid_trader_account_id: a,
                has_more: false,
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaOrderDetailsReq) {
        vec![msg(
            P::ProtoOaErrorRes,
            &ProtoOaErrorRes {
                ctid_trader_account_id: Some(a),
                error_code: "ORDER_NOT_FOUND".into(),
                ..Default::default()
            },
            id,
        )]
    } else if is(P::ProtoOaDealListReq) {
        vec![msg(
            P::ProtoOaDealListRes,
            &ProtoOaDealListRes {
                ctid_trader_account_id: a,
                has_more: false,
                ..Default::default()
            },
            id,
        )]
    } else {
        vec![]
    }
}

async fn handle(
    idx: usize,
    ws: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
    log: Arc<Mutex<Vec<(usize, ProtoMessage)>>>,
    cfg: Arc<Mutex<Script>>,
    mut kick: watch::Receiver<u64>,
    mut push: broadcast::Receiver<ProtoMessage>,
    mut resume: watch::Receiver<u64>,
) {
    let (mut sink, mut stream) = ws.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<ProtoMessage>();
    loop {
        tokio::select! {
            frame = stream.next() => {
                let Some(Ok(Ws::Binary(b))) = frame else { break };
                let m = decode_ws(&b).unwrap();
                // Seen before the message can be observed in the log: only a later resume ends its stall.
                resume.borrow_and_update();
                log.lock().unwrap().push((idx, m.clone()));
                let stalls = cfg.lock().unwrap().stall.take_if(|t| *t == m.payload_type).is_some();
                if stalls {
                    tokio::select! {
                        _ = resume.changed() => continue,
                        _ = kick.changed() => break,
                    }
                }
                let queued = {
                    let mut g = cfg.lock().unwrap();
                    g.queue.iter().position(|(t, _)| *t == m.payload_type).map(|i| g.queue.remove(i).1)
                };
                let cfg = cfg.lock().unwrap().clone();
                if cfg.silent.contains(&m.payload_type) {
                    continue;
                }
                let delay = cfg.delay.iter().find(|(t, _)| *t == m.payload_type).map(|(_, d)| *d);
                let answers = match queued.as_ref().or_else(|| cfg.replace.iter().find(|(t, _)| *t == m.payload_type).map(|(_, r)| r)) {
                    Some(r) => {
                        let mut r = r.clone();
                        if r.client_msg_id.as_deref() == Some("") {
                            r.client_msg_id = m.client_msg_id.clone();
                        }
                        vec![r]
                    }
                    None => script(&m, &cfg),
                };
                for r in answers {
                    match delay {
                        Some(d) => {
                            let tx = out_tx.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(d).await;
                                let _ = tx.send(r);
                            });
                        }
                        None => {
                            let _ = out_tx.send(r);
                        }
                    }
                }
            }
            Some(r) = out_rx.recv() => {
                if sink.send(Ws::Binary(encode_ws(&r).into())).await.is_err() {
                    break;
                }
            }
            pushed = push.recv() => match pushed {
                Ok(r) => {
                    if sink.send(Ws::Binary(encode_ws(&r).into())).await.is_err() {
                        break;
                    }
                }
                // A scripted server that silently dropped pushes would make a lossless-path test pass or fail
                // for the wrong reason.
                Err(broadcast::error::RecvError::Lagged(n)) => panic!("the scripted server's push buffer overflowed by {n} messages"),
                Err(broadcast::error::RecvError::Closed) => break,
            },
            _ = kick.changed() => break,
        }
    }
}

pub async fn spawn(cfg: Script) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let log = Arc::new(Mutex::new(Vec::new()));
    let script = Arc::new(Mutex::new(cfg));
    let (kick, kick_rx) = watch::channel(0u64);
    let (push, _) = broadcast::channel(65_536);
    let push_tx = push.clone();
    let accepted = Arc::new(Mutex::new(Vec::new()));
    let accepted_log = accepted.clone();
    let (resume, resume_rx) = watch::channel(0u64);
    let (l, s) = (log.clone(), script.clone());
    tokio::spawn(async move {
        let mut idx = 0;
        while let Ok((tcp, _)) = listener.accept().await {
            accepted_log.lock().unwrap().push(Instant::now());
            let Ok(ws) = accept_async(tcp).await else {
                continue;
            };
            // A fresh receiver marks the current value as seen: only later kicks end this connection.
            let mut rx = kick_rx.clone();
            rx.borrow_and_update();
            tokio::spawn(handle(
                idx,
                ws,
                l.clone(),
                s.clone(),
                rx,
                push_tx.subscribe(),
                resume_rx.clone(),
            ));
            idx += 1;
        }
    });
    Server {
        url,
        log,
        script,
        kick,
        push,
        accepted,
        resume,
    }
}

pub fn scratch() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("ctrader-session-test-")
        .tempdir_in("/var/tmp")
        .unwrap()
}

pub fn write_config(dir: &tempfile::TempDir, env: &str, mode: u32) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.path().join("c.toml");
    std::fs::write(&p, format!("environment = \"{env}\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
    p
}

pub fn creds(dir: &tempfile::TempDir) -> Credentials {
    credentials::load(&write_config(dir, "demo", 0o600)).unwrap()
}
