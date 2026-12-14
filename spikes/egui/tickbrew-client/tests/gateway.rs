//! Deterministic tests of the client against a fake Gateway on 127.0.0.1:0. Nothing here leaves the loopback.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tickbrew_client::{Client, ClientError};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::tungstenite::{
    Message,
    handshake::server::{Request, Response},
    protocol::{CloseFrame, frame::coding::CloseCode},
};

type Seen = Arc<Mutex<Option<String>>>;

/// Serves one HTTP request with a fixed reply; returns the base URL and the raw request head the server received.
async fn http_server(status: u16, body: &str) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let (seen2, body) = (seen.clone(), body.to_owned());
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        let mut buf = [0u8; 1024];
        while !head.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            head.extend_from_slice(&buf[..n]);
        }
        *seen2.lock().unwrap() = Some(String::from_utf8_lossy(&head).into_owned());
        let reply = format!(
            "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(reply.as_bytes()).await.unwrap();
        stream.shutdown().await.ok();
    });
    (url, seen)
}

enum Ending {
    Close(u16, &'static str),
}

/// Serves one WebSocket: the server selects `selected` (or nothing), sends `frames` in order, then closes.
/// Returns the base URL and the `Sec-WebSocket-Protocol` and request line the server received.
async fn ws_server(
    selected: Option<&'static str>,
    frames: Vec<String>,
    end: Ending,
) -> (String, Seen) {
    use futures_util::SinkExt;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let seen: Seen = Arc::default();
    let seen2 = seen.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let callback = move |req: &Request, mut resp: Response| {
            let protocols = req
                .headers()
                .get("Sec-WebSocket-Protocol")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            *seen2.lock().unwrap() = Some(format!("{} | {protocols}", req.uri()));
            if let Some(p) = selected {
                resp.headers_mut()
                    .insert("Sec-WebSocket-Protocol", p.parse().unwrap());
            }
            Ok(resp)
        };
        let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await else {
            return;
        };
        for frame in frames {
            ws.send(Message::text(frame)).await.unwrap();
        }
        let Ending::Close(code, reason) = end;
        ws.send(Message::Close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: reason.into(),
        })))
        .await
        .ok();
        // Let the client read the close frame before the socket goes away.
        let mut buf = [0u8; 1];
        let _ = ws.get_mut().read(&mut buf).await;
    });
    (url, seen)
}

#[tokio::test]
async fn read_sends_the_path_and_the_bearer_header_and_returns_the_json() {
    let (url, seen) = http_server(200, r#"{"user":"alice"}"#).await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let value = client.read("users:/me").await.unwrap();
    assert_eq!(value, json!({"user": "alice"}));
    let head = seen.lock().unwrap().clone().unwrap();
    assert!(
        head.starts_with("GET /v1/ns/users/me HTTP/1.1\r\n"),
        "{head}"
    );
    let lower = head.to_ascii_lowercase();
    assert!(
        lower.contains("authorization: bearer dev-alice\r\n"),
        "{head}"
    );
}

#[tokio::test]
async fn read_accepts_the_http_form_and_keeps_the_query() {
    let (url, seen) = http_server(200, r#"{"results":[],"truncated":false}"#).await;
    let client = Client::new(&url, "t").unwrap();
    let found = client
        .search("eur usd", Some("instrument"), Some(5))
        .await
        .unwrap();
    assert!(found.results.is_empty() && !found.truncated);
    let head = seen.lock().unwrap().clone().unwrap();
    assert!(
        head.starts_with("GET /v1/ns/search?q=eur%20usd&kind=instrument&limit=5 HTTP/1.1\r\n"),
        "{head}"
    );
}

#[tokio::test]
async fn http_errors_map_to_their_variants() {
    for (status, check) in [
        (
            401,
            (|e: &ClientError| matches!(e, ClientError::Unauthenticated(a) if a.code == "unauthenticated"))
                as fn(&ClientError) -> bool,
        ),
        (
            403,
            |e| matches!(e, ClientError::Forbidden(a) if a.code == "forbidden"),
        ),
        (
            404,
            |e| matches!(e, ClientError::NotFound(a) if a.code == "not_found"),
        ),
        (
            503,
            |e| matches!(e, ClientError::Unavailable(a) if a.code == "engine_unavailable"),
        ),
    ] {
        let code = match status {
            401 => "unauthenticated",
            403 => "forbidden",
            404 => "not_found",
            _ => "engine_unavailable",
        };
        let body = json!({"error": {"code": code, "message": "m"}}).to_string();
        let (url, _) = http_server(status, &body).await;
        let err = Client::new(&url, "t")
            .unwrap()
            .read("adapter:/")
            .await
            .unwrap_err();
        assert!(check(&err), "{status}: {err:?}");
    }
    let (url, _) = http_server(500, "boom").await;
    let err = Client::new(&url, "t")
        .unwrap()
        .read("adapter:/")
        .await
        .unwrap_err();
    assert!(
        matches!(err, ClientError::Http { status: 500, ref error } if error.message == "boom"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_refused_connection_is_a_connect_error_and_https_is_refused() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    let err = Client::new(&url, "t")
        .unwrap()
        .read("adapter:/")
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Connect(_)), "{err:?}");
    assert!(matches!(
        Client::new("https://127.0.0.1:1", "t"),
        Err(ClientError::InvalidServer(_))
    ));
    assert!(matches!(
        Client::new("http://127.0.0.1:1", "a b"),
        Err(ClientError::InvalidToken)
    ));
}

#[tokio::test]
async fn watch_offers_both_subprotocols_and_yields_frames_in_order_as_json() {
    let frames = vec![
        json!({"type":"quote","path":"p","bid":"1.1","ask":"1.2","ts_event":1}).to_string(),
        json!({"type":"quote","path":"p","bid":"1.3","ask":"1.4","ts_event":2}).to_string(),
    ];
    let (url, seen) = ws_server(Some("tickbrew.v1"), frames, Ending::Close(1000, "")).await;
    let client = Client::new(&url, "dev-alice").unwrap();
    let mut watch = client
        .watch("adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes")
        .await
        .unwrap();
    let first: Value = watch.next().await.unwrap().unwrap();
    assert_eq!(first["bid"], "1.1");
    let second = watch.next().await.unwrap().unwrap();
    assert_eq!(second["ts_event"], 2);
    assert_eq!(
        watch.next().await,
        Ok(None),
        "a normal close ends the stream"
    );
    let seen = seen.lock().unwrap().clone().unwrap();
    assert_eq!(
        seen,
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes | tickbrew.v1, bearer.dev-alice"
    );
}

#[tokio::test]
async fn watch_decodes_a_quote_frame_into_the_typed_quote() {
    let frame = json!({"type":"quote","path":"adapter:/x","bid":"1.10000","ask":"1.10002","ts_event":5,"ts_init":6}).to_string();
    let (url, _) = ws_server(Some("tickbrew.v1"), vec![frame], Ending::Close(1000, "")).await;
    let mut watch = Client::new(&url, "t")
        .unwrap()
        .watch_quotes("adapter:/x/instruments/cfd/SYN")
        .await
        .unwrap();
    let quote: tickbrew_client::types::Quote = watch.next_as().await.unwrap().unwrap();
    assert_eq!(
        (
            quote.bid.as_str(),
            quote.ask.as_str(),
            quote.ts_event,
            quote.ts_init
        ),
        ("1.10000", "1.10002", 5, Some(6))
    );
    assert_eq!(quote.bid_size, None);
}

#[tokio::test]
async fn a_server_that_does_not_select_tickbrew_v1_is_an_error() {
    let (url, _) = ws_server(None, vec![], Ending::Close(1000, "")).await;
    let err = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/")
        .await
        .err()
        .unwrap();
    assert_eq!(err, ClientError::SubprotocolNotSelected);
    let (url, _) = ws_server(Some("other"), vec![], Ending::Close(1000, "")).await;
    let err = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/")
        .await
        .err()
        .unwrap();
    assert_eq!(err, ClientError::SubprotocolNotSelected);
}

#[tokio::test]
async fn close_codes_reach_the_caller_as_distinct_variants() {
    for (code, reason, want) in [
        (4403u16, "grant_revoked", ClientError::GrantRevoked),
        (4410, "renamed", ClientError::Renamed { path: None }),
        (1013, "lagged", ClientError::Lagged),
        (
            4000,
            "odd",
            ClientError::Closed {
                code: 4000,
                reason: "odd".into(),
            },
        ),
    ] {
        let last = json!({"type":"closed","reason":reason}).to_string();
        let (url, _) =
            ws_server(Some("tickbrew.v1"), vec![last], Ending::Close(code, reason)).await;
        let mut watch = Client::new(&url, "t")
            .unwrap()
            .watch("adapter:/x")
            .await
            .unwrap();
        // The final JSON message arrives first, then the typed close.
        assert_eq!(watch.next().await.unwrap().unwrap()["type"], "closed");
        assert_eq!(watch.next().await, Err(want), "code {code}");
    }
}

#[tokio::test]
async fn a_refused_handshake_maps_its_http_status() {
    let body = json!({"error":{"code":"forbidden","message":"no"}}).to_string();
    let (url, _) = http_server(403, &body).await;
    let err = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/x")
        .await
        .err()
        .unwrap();
    assert!(matches!(err, ClientError::Forbidden(a) if a.code == "forbidden"));
}

#[tokio::test]
async fn typed_helpers_decode_the_documented_examples() {
    // Quote (docs/gateway-api-v1.md, `quotes`), with the optional sizes present.
    let quote = r#"{"path":"adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN","bid":"99.75","ask":"100.00","bid_size":"5","ask_size":"7","ts_event":1765000000000000000,"ts_init":1765000000000000500}"#;
    let (url, seen) = http_server(200, quote).await;
    let q = Client::new(&url, "t")
        .unwrap()
        .quote("adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN")
        .await
        .unwrap();
    assert_eq!(
        (q.bid.as_str(), q.ask.as_str(), q.bid_size.as_deref()),
        ("99.75", "100.00", Some("5"))
    );
    assert_eq!(
        (q.ts_event, q.ts_init),
        (1765000000000000000, Some(1765000000000000500))
    );
    assert!(seen.lock().unwrap().clone().unwrap().starts_with(
        "GET /v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes HTTP/1.1"
    ));

    // Position (docs/gateway-api-v1.md, `<position>`).
    let positions = r#"{"positions":[{"position_id":"SYN.SIM1-TICKBREW-001","path":"adapter:/sim/TickBrew/sim/SIM-001","symbol":"SYN","state":"open","side":"long","quantity":"4","avg_px_open":"99.75","avg_px_close":null,"realized_pnl":"0.00","currency":"USD","ts_opened":1765000000250000000,"ts_closed":null,"ts_event":1765000000250000000}]}"#;
    let (url, _) = http_server(200, positions).await;
    let p = Client::new(&url, "t")
        .unwrap()
        .positions("adapter:/sim/TickBrew/sim/SIM-001")
        .await
        .unwrap();
    assert_eq!(p.positions[0].state, "open");
    assert_eq!(p.positions[0].side, tickbrew_proto::PositionSide::Long);
    assert_eq!(p.positions[0].avg_px_close, None);

    // Order (docs/gateway-api-v1.md, `<order>`), including an unknown-state order that stays unknown.
    let order = r#"{"orders":[{"command_id":"c1","path":"adapter:/sim/TickBrew/sim/SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"10","price":"99.75","trigger_price":null,"state":"partially_filled","client_order_id":"O-20261209-000001","venue_order_id":"SIM1-0-1","filled_quantity":"4","avg_px":"99.75","fills":[{"price":"99.75","quantity":"4","trade_id":"SIM1-0-1-001","position_id":"SYN.SIM1-TICKBREW-001","ts_event":1765000000250000000}],"reason":null,"unknown_reason":null,"late":false,"stop_in_market":"reject","reduce_only":false,"converted_from":null,"converted_to":null,"commands":[],"history":[{"state":"forwarded","ts_gateway":1765000000000000000},{"state":"submitted","ts_event":1765000000100000000}]},{"command_id":"c2","path":"adapter:/sim/TickBrew/sim/SIM-001","symbol":"SYN","side":"sell","order_type":"market","quantity":"1","state":"unknown","unknown_reason":"deadline_expired"}]}"#;
    let (url, _) = http_server(200, order).await;
    let o = Client::new(&url, "t")
        .unwrap()
        .orders("adapter:/sim/TickBrew/sim/SIM-001/")
        .await
        .unwrap();
    assert_eq!(o.orders[0].state, "partially_filled");
    assert_eq!(
        o.orders[0].fills[0].trade_id.as_deref(),
        Some("SIM1-0-1-001")
    );
    assert_eq!(o.orders[0].history[1].ts_event, Some(1765000000100000000));
    assert!(!o.orders[0].is_unknown());
    assert!(o.orders[1].is_unknown());
    assert_eq!(
        o.orders[1].unknown_reason.as_deref(),
        Some("deadline_expired")
    );

    // Account and balance.
    let account = r#"{"path":"adapter:/sim/TickBrew/sim/SIM-001","adapter":"sim","broker":"TickBrew","environment":"sim","account":"SIM-001","owner":"alice","oms":"netting","currency":"USD","grants":[{"user":"bob","rights":["read"]}]}"#;
    let (url, _) = http_server(200, account).await;
    let a = Client::new(&url, "t")
        .unwrap()
        .account("adapter:/sim/TickBrew/sim/SIM-001")
        .await
        .unwrap();
    assert_eq!(
        (a.owner.as_str(), a.grants.unwrap()[0].user.as_str()),
        ("alice", "bob")
    );
    let (url, _) = http_server(200, r#"{"path":"adapter:/sim/TickBrew/sim/SIM-001","currency":"USD","balance":"1000000.00","ts_event":1}"#).await;
    let b = Client::new(&url, "t")
        .unwrap()
        .balance("adapter:/sim/TickBrew/sim/SIM-001")
        .await
        .unwrap();
    assert_eq!(b.balance, "1000000.00");

    // Search (docs/namespace-v2.md).
    let search = r#"{"results":[{"path":"adapter:/cTrader/Fusion Markets/demo/1/instruments/cfd/EURUSD","kind":"instrument","title":"EURUSD — Euro vs US Dollar","adapter":"cTrader","broker":"Fusion Markets","environment":"demo"}],"truncated":false}"#;
    let (url, _) = http_server(200, search).await;
    let s = Client::new(&url, "t")
        .unwrap()
        .search("eur", None, None)
        .await
        .unwrap();
    assert_eq!(s.results[0].title, "EURUSD — Euro vs US Dollar");
}

#[tokio::test]
async fn a_body_that_is_not_json_is_a_decode_error() {
    let (url, _) = http_server(200, "not json").await;
    let err = Client::new(&url, "t")
        .unwrap()
        .read("users:/me")
        .await
        .unwrap_err();
    assert!(matches!(err, ClientError::Decode(_)), "{err:?}");
}

#[tokio::test]
async fn next_as_never_decodes_the_closed_frame_and_returns_the_typed_close() {
    use tickbrew_client::types::Quote;
    let quote = json!({"type":"quote","path":"p","bid":"1","ask":"2","ts_event":1}).to_string();
    let revoked = json!({"type":"closed","reason":"grant_revoked"}).to_string();
    let (url, _) = ws_server(
        Some("tickbrew.v1"),
        vec![quote.clone(), revoked],
        Ending::Close(4403, "grant_revoked"),
    )
    .await;
    let mut watch = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/x")
        .await
        .unwrap();
    assert!(watch.next_as::<Quote>().await.unwrap().is_some());
    assert_eq!(
        watch.next_as::<Quote>().await.err(),
        Some(ClientError::GrantRevoked)
    );

    let renamed = json!({"type":"closed","reason":"renamed","path":"adapter:/new"}).to_string();
    let (url, _) = ws_server(
        Some("tickbrew.v1"),
        vec![renamed.clone()],
        Ending::Close(4410, "renamed"),
    )
    .await;
    let mut watch = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/x")
        .await
        .unwrap();
    assert_eq!(
        watch.next_as::<Quote>().await.err(),
        Some(ClientError::Renamed {
            path: Some("adapter:/new".into())
        })
    );

    // Untyped: the closed frame first, then the typed error carrying the new path.
    let (url, _) = ws_server(
        Some("tickbrew.v1"),
        vec![renamed],
        Ending::Close(4410, "renamed"),
    )
    .await;
    let mut watch = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/x")
        .await
        .unwrap();
    assert_eq!(watch.next().await.unwrap().unwrap()["path"], "adapter:/new");
    assert_eq!(
        watch.next().await,
        Err(ClientError::Renamed {
            path: Some("adapter:/new".into())
        })
    );
}

#[tokio::test]
async fn a_direct_transport_caller_cannot_inject_a_bad_token() {
    use tickbrew_client::{Target, TokioTransport, Transport};
    let target = Target {
        authority: "127.0.0.1:1",
        path: "/v1/ns/adapter",
        token: "tok, extra",
    };
    assert_eq!(
        TokioTransport.get(&target).await.err(),
        Some(ClientError::InvalidToken)
    );
    assert_eq!(
        TokioTransport.open(&target).await.err(),
        Some(ClientError::InvalidToken)
    );
}

#[tokio::test]
async fn a_closed_watch_stays_closed() {
    let (url, _) = ws_server(Some("tickbrew.v1"), vec![], Ending::Close(1000, "")).await;
    let mut watch = Client::new(&url, "t")
        .unwrap()
        .watch("adapter:/x")
        .await
        .unwrap();
    assert_eq!(watch.next().await, Ok(None));
    assert_eq!(watch.next().await, Ok(None));
    assert_eq!(watch.next().await, Ok(None));
}

#[test]
fn a_null_trade_id_decodes() {
    let fill: tickbrew_client::types::Fill = serde_json::from_value(
        json!({"price":"1","quantity":"1","trade_id":null,"position_id":null,"ts_event":1}),
    )
    .unwrap();
    assert_eq!(fill.trade_id, None);
}
