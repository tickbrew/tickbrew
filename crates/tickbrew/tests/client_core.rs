//! The supervised watch of `tickbrew-client-core` against the real Gateway and the simulator.

mod common;

use std::{sync::Arc, time::Duration};

use common::{ID_A, SERIAL, Server};
use serde_json::{Value, json};
use tickbrew_client_core::{Client, Follow, TokioTransport, Waits, WatchEvent, follow};
use tokio::time::{sleep, timeout};

const ACCOUNT: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const ACCOUNT_URL: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const BOUND: Duration = Duration::from_secs(20);

/// Runs `test` against a real engine whose bid rises by one tick (0.25) every 100 ms, with its account already announced.
fn with_gateway(test: impl AsyncFnOnce(&Server)) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let script: String = (0..2000)
        .map(|n| format!("{}.{:02}\n", 100 + n / 4, n % 4 * 25))
        .collect();
    let server = Server::scripted(&script, None);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        timeout(BOUND, async {
            while server.get(ACCOUNT_URL, Some("dev-alice")).0 != 200 {
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("the engine announces the account");
        test(&server).await;
    });
}

fn watch(server: &Server, token: &str, path: &str, transport: TokioTransport) -> Follow {
    let url = format!("http://{}", server.addr);
    let client = Client::with_transport(&url, token, transport).unwrap();
    follow(Arc::new(client), path, Some(ACCOUNT), Waits::default())
}

async fn next(watch: &mut Follow) -> Option<WatchEvent> {
    timeout(BOUND, watch.next())
        .await
        .expect("the wait is bounded")
}

async fn message(watch: &mut Follow) -> Value {
    match next(watch).await {
        Some(WatchEvent::Message(value)) => value,
        other => panic!("expected a message, got {other:?}"),
    }
}

fn bid_cents(quote: &Value) -> u64 {
    let bid = quote["bid"].as_str().expect("a quote has a bid");
    let (units, cents) = bid.split_once('.').unwrap();
    units.parse::<u64>().unwrap() * 100 + cents.parse::<u64>().unwrap()
}

fn quotes() -> String {
    format!("{ACCOUNT}/instruments/cfd/SYN/quotes")
}

#[test]
fn quotes_arrive_through_the_supervised_watch_in_order() {
    with_gateway(async |server| {
        let mut watch = watch(server, "dev-alice", &quotes(), TokioTransport::default());
        let mut bids = Vec::new();
        while bids.len() < 20 {
            bids.push(bid_cents(&message(&mut watch).await));
        }
        // The first message is the last quote, which may also be the first live one.
        bids.dedup();
        assert!(bids.len() >= 19, "{bids:?}");
        assert!(bids.windows(2).all(|w| w[1] == w[0] + 25), "{bids:?}");
    });
}

#[test]
fn a_revoked_grant_is_forbidden_and_nothing_follows() {
    with_gateway(async |server| {
        let grant = json!({"op": "grant", "user": "bob", "rights": ["read"]});
        assert_eq!(server.post(ACCOUNT_URL, "dev-alice", &grant).0, 200);
        let mut watch = watch(server, "dev-bob", &quotes(), TokioTransport::default());
        message(&mut watch).await;
        let revoke = json!({"op": "revoke", "user": "bob"});
        assert_eq!(server.post(ACCOUNT_URL, "dev-alice", &revoke).0, 200);
        loop {
            match next(&mut watch).await {
                Some(WatchEvent::Message(value)) => assert_eq!(value["type"], "quote"),
                Some(WatchEvent::Forbidden) => break,
                other => panic!("expected forbidden, got {other:?}"),
            }
        }
        assert_eq!(next(&mut watch).await, None);
    });
}

#[test]
fn a_quiet_stream_outlives_the_silence_limit_thanks_to_pings() {
    with_gateway(async |server| {
        let transport = TokioTransport {
            ping_after: Duration::from_millis(300),
            silence_limit: Duration::from_millis(1200),
        };
        let mut watch = watch(server, "dev-alice", &format!("{ACCOUNT}/orders"), transport);
        message(&mut watch).await;
        let quiet = timeout(transport.silence_limit * 3, watch.next()).await;
        assert!(quiet.is_err(), "nothing happens on the stream: {quiet:?}");
        assert_eq!(server.submit("dev-alice", "SIM-001", ID_A, "99.00").0, 202);
        assert_eq!(message(&mut watch).await["order"]["command_id"], ID_A);
    });
}
