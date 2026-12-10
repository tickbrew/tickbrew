//! A scripted local cTrader server: answers by `payloadType`, logs every request it receives.
#![allow(dead_code)]

use std::sync::{Arc, Mutex};

use ctrader_probe::config::{self, Credentials};
use futures_util::{SinkExt, StreamExt};
use prost::Message;
use tickbrew_ctrader::framing::{decode_ws, encode_ws, wrap};
use tickbrew_ctrader::pb::*;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message as Ws};

pub type P = ProtoOaPayloadType;

#[derive(Clone)]
pub struct Mock {
    /// `(ctidTraderAccountId, isLive)`
    pub accounts: Vec<(u64, Option<bool>)>,
    /// Payload types that are never answered.
    pub silent: Vec<u32>,
    /// Answer this request with a token-invalidated event instead of its response.
    pub invalidate_on: Option<u32>,
}

impl Default for Mock {
    fn default() -> Self {
        Self { accounts: vec![(1, Some(false))], silent: vec![], invalidate_on: None }
    }
}

pub struct Server {
    pub url: String,
    pub log: Arc<Mutex<Vec<ProtoMessage>>>,
}

impl Server {
    pub fn types(&self) -> Vec<u32> {
        self.log.lock().unwrap().iter().map(|m| m.payload_type).collect()
    }
    pub fn count(&self, t: P) -> usize {
        self.types().iter().filter(|&&x| x == t as u32).count()
    }
    pub fn requests<M: Message + Default>(&self, t: P) -> Vec<M> {
        let log = self.log.lock().unwrap();
        log.iter().filter(|m| m.payload_type == t as u32).map(|m| M::decode(m.payload.as_deref().unwrap()).unwrap()).collect()
    }
}

fn msg<M: Message>(t: P, m: &M, id: &Option<String>) -> ProtoMessage {
    wrap(t as u32, m, id.clone())
}

fn order(id: i64) -> ProtoOaOrder {
    ProtoOaOrder { order_id: id, ..Default::default() }
}

fn exec(kind: ProtoOaExecutionType) -> ProtoMessage {
    let e = ProtoOaExecutionEvent { ctid_trader_account_id: 1, execution_type: kind as i32, order: Some(order(42)), ..Default::default() };
    wrap(P::ProtoOaExecutionEvent as u32, &e, None)
}

fn script(m: &ProtoMessage, cfg: &Mock) -> Vec<ProtoMessage> {
    let id = &m.client_msg_id;
    let a = 1;
    let t = m.payload_type;
    if cfg.invalidate_on == Some(t) {
        let e = ProtoOaAccountsTokenInvalidatedEvent { ctid_trader_account_ids: vec![1], reason: Some("revoked".into()), ..Default::default() };
        return vec![msg(P::ProtoOaAccountsTokenInvalidatedEvent, &e, &None)];
    }
    let spot = |bid, ask| {
        let e = ProtoOaSpotEvent { ctid_trader_account_id: a, symbol_id: 1, bid: Some(bid), ask: Some(ask), timestamp: Some(1_700_000_000_000), ..Default::default() };
        msg(P::ProtoOaSpotEvent, &e, &None)
    };
    let is = |p: P| t == p as u32;
    if is(P::ProtoOaApplicationAuthReq) {
        vec![msg(P::ProtoOaApplicationAuthRes, &ProtoOaApplicationAuthRes::default(), id)]
    } else if is(P::ProtoOaGetAccountsByAccessTokenReq) {
        let list = cfg.accounts.iter().map(|&(i, live)| ProtoOaCtidTraderAccount { ctid_trader_account_id: i, is_live: live, broker_title_short: Some("Fusion".into()), ..Default::default() }).collect();
        let r = ProtoOaGetAccountListByAccessTokenRes { access_token: "x".into(), ctid_trader_account: list, ..Default::default() };
        vec![msg(P::ProtoOaGetAccountsByAccessTokenRes, &r, id)]
    } else if is(P::ProtoOaAccountAuthReq) {
        vec![msg(P::ProtoOaAccountAuthRes, &ProtoOaAccountAuthRes { ctid_trader_account_id: a, ..Default::default() }, id)]
    } else if is(P::ProtoOaTraderReq) {
        let tr = ProtoOaTrader { ctid_trader_account_id: a, balance: 10_053_099_944, deposit_asset_id: 3, money_digits: Some(8), account_type: Some(0), ..Default::default() };
        vec![msg(P::ProtoOaTraderRes, &ProtoOaTraderRes { ctid_trader_account_id: a, trader: tr, ..Default::default() }, id)]
    } else if is(P::ProtoOaSymbolsListReq) {
        let s = ProtoOaLightSymbol { symbol_id: 1, symbol_name: Some("EURUSD".into()), ..Default::default() };
        vec![msg(P::ProtoOaSymbolsListRes, &ProtoOaSymbolsListRes { ctid_trader_account_id: a, symbol: vec![s], ..Default::default() }, id)]
    } else if is(P::ProtoOaSymbolByIdReq) {
        let s = ProtoOaSymbol { symbol_id: 1, digits: 5, pip_position: 4, min_volume: Some(100_000), step_volume: Some(100_000), max_volume: Some(10_000_000_000), lot_size: Some(10_000_000), ..Default::default() };
        vec![msg(P::ProtoOaSymbolByIdRes, &ProtoOaSymbolByIdRes { ctid_trader_account_id: a, symbol: vec![s], ..Default::default() }, id)]
    } else if is(P::ProtoOaSubscribeSpotsReq) {
        vec![msg(P::ProtoOaSubscribeSpotsRes, &ProtoOaSubscribeSpotsRes { ctid_trader_account_id: a, ..Default::default() }, id), spot(110_000, 110_020), spot(110_010, 110_030)]
    } else if is(P::ProtoOaReconcileReq) {
        vec![msg(P::ProtoOaReconcileRes, &ProtoOaReconcileRes { ctid_trader_account_id: a, ..Default::default() }, id)]
    } else if is(P::ProtoOaDealListReq) {
        let d = ProtoOaDeal { deal_id: 5, order_id: 6, position_id: 7, volume: 100_000, symbol_id: 1, execution_timestamp: 1_700_000_000_000, execution_price: Some(1.1), ..Default::default() };
        vec![msg(P::ProtoOaDealListRes, &ProtoOaDealListRes { ctid_trader_account_id: a, deal: vec![d], has_more: false, ..Default::default() }, id)]
    } else if is(P::ProtoOaDealOffsetListReq) {
        let o = ProtoOaDealOffset { deal_id: 9, volume: 100_000, ..Default::default() };
        vec![msg(P::ProtoOaDealOffsetListRes, &ProtoOaDealOffsetListRes { ctid_trader_account_id: a, offset_by: vec![o], ..Default::default() }, id)]
    } else if is(P::ProtoOaNewOrderReq) {
        vec![exec(ProtoOaExecutionType::OrderAccepted)]
    } else if is(P::ProtoOaAmendOrderReq) {
        vec![exec(ProtoOaExecutionType::OrderReplaced)]
    } else if is(P::ProtoOaCancelOrderReq) {
        vec![exec(ProtoOaExecutionType::OrderCancelled)]
    } else {
        vec![]
    }
}

pub async fn spawn(cfg: Mock) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let log = Arc::new(Mutex::new(Vec::new()));
    let l = log.clone();
    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        while let Some(Ok(Ws::Binary(b))) = ws.next().await {
            let m = decode_ws(&b).unwrap();
            l.lock().unwrap().push(m.clone());
            if cfg.silent.contains(&m.payload_type) {
                continue;
            }
            for r in script(&m, &cfg) {
                if ws.send(Ws::Binary(encode_ws(&r).into())).await.is_err() {
                    return;
                }
            }
        }
    });
    Server { url, log }
}

/// Writes a credentials file (mode 600) in a scratch directory under /var/tmp.
pub fn creds(dir: &tempfile::TempDir) -> Credentials {
    let p = write_config(dir, "demo", 0o600);
    config::load(&p).unwrap()
}

pub fn write_config(dir: &tempfile::TempDir, env: &str, mode: u32) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.path().join("c.toml");
    std::fs::write(&p, format!("environment = \"{env}\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
    p
}

pub fn scratch() -> tempfile::TempDir {
    tempfile::Builder::new().prefix("ctrader-probe-test-").tempdir_in("/var/tmp").unwrap()
}
