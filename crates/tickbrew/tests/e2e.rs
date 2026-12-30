//! Black-box tests: a real `tickbrew serve` (with a real engine child, or a stub engine socket) driven over
//! HTTP and WebSocket. Scratch state lives in `tempfile` directories under the system temp dir.

mod common;

use std::{
    io::{BufRead, BufReader, Read, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};

use common::*;
use serde_json::{Value, json};
use tickbrew_proto::{
    ClxAction, ClxOutcome, ClxResult, ClxTarget, CommandState, ConversionRoute, ConversionStage,
    Custody, EngineMessage, OrderEventKind, OrderStatus, PositionEventKind, PositionSide,
    config::EngineConfig, encode_engine,
};

#[test]
fn real_engine_authentication_orders_grants_and_market() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let log = server.command_log();
    let alice = "dev-alice";
    let bob = "dev-bob";

    // Authentication: 401 without a token, with an unknown token, and with a `?token=` query.
    assert_eq!(server.get("/v1/whoami", None).0, 401);
    let (status, body) = server.get("/v1/ns/users/me", None);
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (401, Some("unauthenticated"))
    );
    assert_eq!(server.get("/v1/ns/users/me", Some("nope")).0, 401);
    assert_eq!(server.get("/v1/ns/users/me?token=dev-alice", None).0, 401);
    assert_eq!(
        server.get("/v1/ns/users/me?token=dev-alice", Some(alice)).0,
        401
    );
    // `users:/me` is `GET /v1/whoami`.
    assert_eq!(
        server.get("/v1/ns/users/me", Some(alice)),
        (200, json!({"user": "alice"}))
    );
    assert_eq!(
        server.get("/v1/whoami", Some(alice)),
        (200, json!({"user": "alice"}))
    );
    assert!(matches!(
        Ws::open(server.addr, "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/instruments/cfd/SYN/quotes?token=dev-alice", "nope"),
        Err(tungstenite::Error::Http(r)) if r.status() == 401
    ));

    // The quotes of an instrument are read and watched by whoever can read its account: bob owns SIM-002.
    let bob_quotes = "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/instruments/cfd/SYN/quotes";
    let mut quotes = server.ws(bob_quotes, bob);
    let quote = quotes.next_of_type("quote", Duration::from_secs(10));
    for key in ["bid", "ask", "bid_size", "ask_size"] {
        assert!(quote[key].is_string(), "{key} is a decimal string: {quote}");
    }
    assert_eq!(
        quote["path"],
        "adapter:/sim/TickBrew/sim/SIM-002/instruments/cfd/SYN"
    );
    assert!(quote["ts_event"].is_u64());
    let (status, last) = server.get(bob_quotes, Some(bob));
    assert_eq!(status, 200);
    assert!(last["bid"].is_string() && last["ts_event"].is_u64() && last.get("type").is_none());
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/instruments/cfd/XYZ/quotes",
                Some(bob)
            )
            .0,
        404
    );
    // There is no public market data: alice's account is bob's to read only with a grant.
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes",
                Some(bob)
            )
            .0,
        403
    );
    std::thread::sleep(Duration::from_secs(1));
    #[cfg(target_os = "linux")]
    eprintln!(
        "PSS tickbrew serve (idle, one watch open): {} KiB",
        pss_kib(server.pid())
    );

    // AC6a: bob has no grant on SIM-001: watch and exec are 403 and the engine receives 0 commands.
    assert!(matches!(
        Ws::open(server.addr, "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", bob),
        Err(tungstenite::Error::Http(r)) if r.status() == 403
    ));
    let (status, body) = server.submit(bob, "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (403, Some("forbidden"))
    );
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", Some(bob))
            .0,
        403
    );
    assert_eq!(
        server
            .post(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
                bob,
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        403
    );
    assert_eq!(lines_in(&log), 0, "the engine received no command from bob");

    // AC3: alice's buy limit goes forwarded -> received -> submitted -> accepted -> filled.
    let mut watch = server.ws("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", alice);
    let snapshot = watch.next_of_type("snapshot", Duration::from_secs(5));
    assert_eq!(snapshot["orders"], json!([]));
    let (status, body) = server.submit(alice, "SIM-001", ID_A, "100.25");
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["state"], "forwarded");
    assert_eq!(body["order"]["command_id"], ID_A);
    let states = watch.order_states(ID_A, "filled", Duration::from_secs(30));
    assert_eq!(
        states,
        ["forwarded", "received", "submitted", "accepted", "filled"]
    );
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "filled");
    assert_eq!(
        states_of(&order),
        ["forwarded", "received", "submitted", "accepted", "filled"]
    );
    // Regression (T2): a plain limit submit still ends `filled`, now with `fills` and the cumulative values.
    let fills = order["fills"].as_array().unwrap();
    assert_eq!(fills.len(), 1, "{order}");
    assert!(fills[0]["price"].is_string(), "{order}");
    assert!(fills[0]["ts_event"].is_u64() && fills[0]["quantity"] == "1");
    assert!(fills[0]["trade_id"].is_string() && fills[0]["position_id"].is_string());
    assert_eq!(
        (order["filled_quantity"].clone(), order["avg_px"].clone()),
        (json!("1"), fills[0]["price"].clone())
    );
    assert_eq!(order["price"], "100.25");
    assert_eq!(order["trigger_price"], Value::Null);
    assert!(
        order.get("fill").is_none(),
        "the single `fill` is gone: {order}"
    );
    assert!(order["client_order_id"].as_str().unwrap().starts_with("O-"));
    assert!(order["venue_order_id"].is_string());
    assert_eq!(
        (order["late"].clone(), order["unknown_reason"].clone()),
        (json!(false), Value::Null)
    );
    assert!(
        order["history"][2]["ts_event"].is_u64(),
        "submitted carries ts_event: {order}"
    );
    assert_eq!(lines_in(&log), 1);

    // A repeated command_id, in any case, returns the existing order and is never forwarded again.
    let (status, again) = server.submit(alice, "SIM-001", ID_A, "100.25");
    assert_eq!(
        (status, again["order"]["command_id"].clone()),
        (200, json!(ID_A))
    );
    let (status, upper) = server.submit(alice, "SIM-001", &ID_A.to_uppercase(), "100.25");
    assert_eq!(
        (status, upper["order"]["command_id"].clone()),
        (200, json!(ID_A))
    );
    assert_eq!(upper["order"]["state"], "filled");
    assert_eq!(lines_in(&log), 1, "duplicates are not forwarded");

    // Value rules are enforced before anything is forwarded.
    for body in [
        json!({"op":"submit","command_id":"not-a-uuid","instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75"}),
        json!({"op":"submit","command_id":ID_D,"instrument":"cfd/SYN","side":"hold","order_type":"limit","quantity":"1","price":"99.75"}),
        json!({"op":"submit","command_id":ID_D,"instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":99.75}),
        json!({"op":"nonsense"}),
    ] {
        let (status, err) = server.post(
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
            alice,
            &body,
        );
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{body}"
        );
    }
    assert_eq!(lines_in(&log), 1);

    // AC4: NautilusTrader's own denial reason is shown.
    let (status, body) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        alice,
        &json!({"op":"submit","command_id":ID_B,"instrument":"cfd/SYN","side":"buy","order_type":"limit",
                "quantity":"100000000","price":"99.75"}),
    );
    assert_eq!(status, 202, "{body}");
    let denied = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "denied");
    assert_eq!(
        denied["reason"],
        "NOTIONAL_EXCEEDS_FREE_BALANCE: free=999899.75 USD, notional=9975000000.00 USD"
    );
    assert_eq!(states_of(&denied), ["forwarded", "received", "denied"]);
    assert_eq!(lines_in(&log), 2);

    // Grants: execute grants are not supported; only the owner can grant.
    let (status, err) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["execute"]}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("grant_not_supported"))
    );
    let (status, err) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read","execute"]}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("grant_not_supported"))
    );
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", Some(bob))
            .0,
        403,
        "a refused grant grants nothing"
    );

    // AC6b: alice grants bob `read`; bob sees alice's order updates live, and his submit is still 403.
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let (status, info) = server.get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001", Some(alice));
    assert_eq!(status, 200);
    assert_eq!(
        info,
        json!({"path":"adapter:/sim/TickBrew/sim/SIM-001","adapter":"sim","broker":"TickBrew",
               "environment":"sim","account":"SIM-001","owner":"alice","oms":"netting","currency":"USD",
               "grants":[{"user":"bob","rights":["read"]}]})
    );
    let (_, info) = server.get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001", Some(bob));
    assert_eq!(
        info,
        json!({"path":"adapter:/sim/TickBrew/sim/SIM-001","adapter":"sim","broker":"TickBrew",
               "environment":"sim","account":"SIM-001","owner":"alice","oms":"netting","currency":"USD"}),
        "grants are only shown to the owner"
    );
    let (_, list) = server.get("/v1/ns/search?kind=account", Some(bob));
    assert_eq!(
        list,
        json!({"results":[
            {"path":"adapter:/sim/TickBrew/sim/SIM-001","kind":"account","title":"SIM-001",
             "adapter":"sim","broker":"TickBrew","environment":"sim"},
            {"path":"adapter:/sim/TickBrew/sim/SIM-002","kind":"account","title":"SIM-002",
             "adapter":"sim","broker":"TickBrew","environment":"sim"},
        ],"truncated":false}),
        "bob finds the accounts he can read"
    );
    // With the grant bob reads alice's quotes too.
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes",
                Some(bob)
            )
            .0,
        200,
        "a grantee reads the quotes of the granted account"
    );
    let mut bob_watch = server.ws("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", bob);
    let snapshot = bob_watch.next_of_type("snapshot", Duration::from_secs(5));
    assert_eq!(
        snapshot["orders"].as_array().unwrap().len(),
        2,
        "bob sees alice's earlier orders"
    );
    let (status, _) = server.submit(alice, "SIM-001", ID_C, "99.75");
    assert_eq!(status, 202);
    let states = bob_watch.order_states(ID_C, "accepted", Duration::from_secs(30));
    assert_eq!(
        states,
        ["forwarded", "received", "submitted", "accepted"],
        "bob sees alice's order live"
    );
    let (status, _) = server.submit(bob, "SIM-001", ID_D, "99.75");
    assert_eq!(status, 403, "read does not allow exec");
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        bob,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 403, "grantees cannot re-grant");
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        bob,
        &json!({"op":"revoke","user":"bob"}),
    );
    assert_eq!(status, 403, "grantees cannot revoke");
    assert_eq!(
        lines_in(&log),
        3,
        "bob's refused submit never reached the engine"
    );
    // bob's own account is separate: his order does not reach alice's watch.
    let (status, _) = server.submit(bob, "SIM-002", ID_D, "99.75");
    assert_eq!(status, 202);
    server.wait_order(bob, "SIM-002", ID_D, |o| o["state"] == "accepted");
    assert_eq!(lines_in(&log), 4);
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/orders",
                Some(alice)
            )
            .0,
        403
    );

    // AC6c: alice revokes; bob's watch is told and closed with 4403 within 1 s.
    let started = Instant::now();
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"revoke","user":"bob"}),
    );
    assert_eq!(status, 200);
    let mut seen = Vec::new();
    let close = loop {
        match bob_watch.next(Duration::from_secs(2)) {
            Frame::Json(v) if v["type"] == "closed" => seen.push(v),
            Frame::Json(_) => {}
            Frame::Close(code) => break code,
            other => panic!("expected the watch to close, got {other:?}"),
        }
    };
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "closed within 1 s: {:?}",
        started.elapsed()
    );
    assert_eq!(seen, [json!({"type":"closed","reason":"grant_revoked"})]);
    assert_eq!(close, Some(4403));
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", Some(bob))
            .0,
        403
    );
    // alice's own watch is unaffected.
    let (status, _) = server.get(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        Some(alice),
    );
    assert_eq!(status, 200);

    // Stop: the engine child dies with the Gateway (observed through /proc, so Linux only).
    #[cfg(target_os = "linux")]
    let engines = children_of(server.pid());
    #[cfg(target_os = "linux")]
    {
        assert_eq!(engines.len(), 1, "one engine child: {engines:?}");
        eprintln!(
            "PSS tickbrew serve (after activity): {} KiB",
            pss_kib(server.pid())
        );
    }
    server.terminate();
    #[cfg(target_os = "linux")]
    {
        std::thread::sleep(Duration::from_millis(300));
        assert!(
            !Path::new(&format!("/proc/{}", engines[0])).exists(),
            "engine child was killed"
        );
    }
}

#[test]
fn engine_killed_after_receive_is_unknown_and_logged_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(Some("exit-after-receive"));
    let log = server.command_log();
    let (status, body) = server.submit("dev-alice", "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["order"]["state"].clone()),
        (202, json!("forwarded"))
    );
    let order = server.wait_order("dev-alice", "SIM-001", ID_A, |o| o["state"] == "unknown");
    assert_eq!(order["unknown_reason"], "engine_link_lost");
    assert_eq!(order["late"], false);
    assert_eq!(lines_in(&log), 1, "the engine log shows exactly one submit");
    // Nothing is resent: the same command_id returns the unknown order, a new one is refused as not forwarded.
    let (status, again) = server.submit("dev-alice", "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, again["order"]["state"].clone()),
        (200, json!("unknown"))
    );
    let (status, err) = server.submit("dev-alice", "SIM-001", ID_B, "99.75");
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (503, Some("engine_unavailable"))
    );
    assert_eq!(lines_in(&log), 1);
    let (_, orders) = server.get(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        Some("dev-alice"),
    );
    assert_eq!(
        orders["orders"].as_array().unwrap().len(),
        1,
        "the refused submit created no order"
    );
}

/// A stub engine: says `hello`, records `submit_order` lines and never answers unless told to.
struct Stub {
    commands: mpsc::Receiver<Value>,
    writer: UnixStream,
}

impl Stub {
    fn start(socket: &Path) -> (UnixListener, mpsc::Receiver<Stub>) {
        let listener = UnixListener::bind(socket).unwrap();
        let accept = listener.try_clone().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let Ok((stream, _)) = accept.accept() else {
                return;
            };
            let mut writer = stream.try_clone().unwrap();
            let hello = EngineMessage::Hello {
                engine: "stub".into(),
                version: "0".into(),
                nautilus: "0".into(),
                run_id: "00000000-0000-4000-8000-000000000001".into(),
                accounts: EngineConfig::dev().account_infos(),
                instruments: EngineConfig::dev().instrument_infos(),
                outlives: None,
                started_at: None,
                config_digest: None,
            };
            writeln!(writer, "{}", encode_engine(&hello).unwrap()).unwrap();
            writeln!(
                writer,
                "{}",
                encode_engine(&EngineMessage::ReplayDone).unwrap()
            )
            .unwrap();
            let (ctx, crx) = mpsc::channel();
            tx.send(Stub {
                commands: crx,
                writer,
            })
            .unwrap();
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                let value: Value = serde_json::from_str(&line).unwrap();
                if matches!(
                    value["type"].as_str(),
                    Some(
                        "submit_order"
                            | "cancel_order"
                            | "cancel_external_order"
                            | "modify_order"
                            | "close_position"
                            | "panic_close"
                            | "set_account_settings"
                            | "query_command"
                    )
                ) {
                    let _ = ctx.send(value);
                }
            }
        });
        (listener, rx)
    }

    fn send(&mut self, msg: &EngineMessage) {
        writeln!(self.writer, "{}", encode_engine(msg).unwrap()).unwrap();
    }
}

#[test]
fn unanswered_order_becomes_unknown_after_the_deadline_and_a_late_event_resolves_it() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("stub.sock");
    let (_listener, stubs) = Stub::start(&socket);
    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    let mut stub = stubs.recv_timeout(Duration::from_secs(10)).unwrap();
    let alice = "dev-alice";

    let submitted = Instant::now();
    let (status, body) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["order"]["state"].clone()),
        (202, json!("forwarded"))
    );
    let forwarded = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(forwarded["command_id"], ID_A);
    // `command_received` is not an order state: it does not satisfy the deadline.
    stub.send(&EngineMessage::CommandReceived {
        command_id: ID_A.into(),
        client_order_id: "O-1".into(),
        duplicate: false,
    });
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "received");
    assert_eq!(order["client_order_id"], "O-1");
    assert!(
        submitted.elapsed() < Duration::from_secs(3),
        "still before the deadline"
    );

    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "unknown");
    assert!(submitted.elapsed() >= Duration::from_secs(3));
    assert_eq!(order["unknown_reason"], "deadline_expired");
    assert_eq!(order["late"], false);
    assert!(
        stub.commands.try_recv().is_err(),
        "the command was never resent"
    );

    // A late authoritative event resolves the unknown order and marks it late.
    stub.send(&EngineMessage::OrderEvent {
        event: OrderEventKind::Accepted,
        status: OrderStatus::Accepted,
        command_id: ID_A.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-1".into(),
        venue_order_id: Some("SIM1-1".into()),
        last_px: None,
        last_qty: None,
        trade_id: None,
        position_id: None,
        closes_position: None,
        filled_qty: None,
        leaves_qty: None,
        avg_px: None,
        reason: None,
        cause_command_id: None,
        quantity: None,
        price: None,
        trigger_price: None,
        ts_event: 1_765_000_000_000_000_000,
        ts_init: 1_765_000_000_000_000_000,
        custody: Custody::Venue,
    });
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    assert_eq!(order["late"], true);
    assert_eq!(order["venue_order_id"], "SIM1-1");
    assert_eq!(
        order["history"].as_array().unwrap().last().unwrap()["ts_event"],
        1_765_000_000_000_000_000u64
    );
    assert!(
        stub.commands.try_recv().is_err(),
        "nothing was resent after the late event"
    );

    // An engine `error` for a command makes it `refused` with the code and message.
    let (status, _) = server.submit(alice, "SIM-001", ID_B, "99.75");
    assert_eq!(status, 202);
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    stub.send(&EngineMessage::Error {
        command_id: Some(ID_B.into()),
        code: tickbrew_proto::ErrorCode::UnknownSymbol,
        message: "no such symbol".into(),
    });
    let order = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "refused");
    assert_eq!(order["reason"], "unknown_symbol: no such symbol");
}

fn http_status(r: &Result<Ws, tungstenite::Error>) -> Option<u16> {
    match r {
        Err(tungstenite::Error::Http(r)) => Some(r.status().as_u16()),
        _ => None,
    }
}

fn uuid(n: u32) -> String {
    format!("0b9c3f2e-5d4a-4e1b-9c7a-{n:012x}")
}

#[test]
fn authentication_table_account_scoped_command_ids_paths_and_oversized_submits() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let (alice, bob) = ("dev-alice", "dev-bob");
    let addr = server.addr;

    // 401 table over HTTP.
    let bearer = |t: &str| format!("Bearer {t}");
    let cases: Vec<(&str, Vec<(&str, String)>)> = vec![
        ("/v1/ns/users/me", vec![]),
        ("/v1/ns/users/me?token=dev-alice", vec![]),
        (
            "/v1/ns/users/me?token=dev-alice",
            vec![("Authorization", bearer(alice))],
        ),
        (
            "/v1/ns/users/me?x=1&token=",
            vec![("Authorization", bearer(alice))],
        ),
        (
            "/v1/ns/users/me",
            vec![("Authorization", bearer("unknown"))],
        ),
        ("/v1/ns/users/me", vec![("Authorization", "Bearer ".into())]),
        (
            "/v1/ns/users/me",
            vec![("Authorization", "Basic dev-alice".into())],
        ),
        // A `bearer.` subprotocol only authenticates a WebSocket upgrade, never a plain GET.
        (
            "/v1/ns/users/me",
            vec![(
                "Sec-WebSocket-Protocol",
                "tickbrew.v1, bearer.dev-alice".into(),
            )],
        ),
        (
            "/v1/whoami",
            vec![(
                "Sec-WebSocket-Protocol",
                "tickbrew.v1, bearer.dev-alice".into(),
            )],
        ),
    ];
    for (path, headers) in &cases {
        let headers: Vec<(&str, &str)> = headers.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let (status, body) = http_with(addr, "GET", path, &headers, None);
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (401, Some("unauthenticated")),
            "{path} {headers:?}"
        );
    }
    let (status, _) = http_with(
        addr,
        "POST",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        &[],
        Some("{\"op\":\"submit\"}"),
    );
    assert_eq!(status, 401);

    // 401 table over WebSocket.
    let watch = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    for (path, protocols) in [
        (watch.to_owned(), None),
        (watch.to_owned(), Some("tickbrew.v1")),
        (watch.to_owned(), Some("tickbrew.v1, bearer.unknown")),
        (watch.to_owned(), Some("tickbrew.v1, bearer.")),
        (format!("{watch}?token=dev-alice"), Some("tickbrew.v1")),
        (
            format!("{watch}?token=dev-alice"),
            Some("tickbrew.v1, bearer.dev-alice"),
        ),
    ] {
        let r = Ws::open_with(addr, &path, protocols);
        assert_eq!(http_status(&r), Some(401), "{path} {protocols:?}");
    }

    // D1: a command_id used on another account is a 409 that reveals nothing and is not forwarded.
    let (status, _) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(status, 202);
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    assert_eq!(lines_in(&log), 1);
    for id in [ID_A.to_owned(), ID_A.to_uppercase()] {
        let (status, body) = server.submit(bob, "SIM-002", &id, "88.25");
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (409, Some("conflict")),
            "{id}"
        );
        assert!(body.get("order").is_none(), "{body}");
        let text = body.to_string();
        for secret in ["SIM-001", "alice", "99.75", "client_order_id", "history"] {
            assert!(!text.contains(secret), "{secret} leaked: {text}");
        }
    }
    assert_eq!(
        lines_in(&log),
        1,
        "the colliding commands were not forwarded"
    );
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/SIM-002/orders", Some(bob))
            .1["orders"],
        json!([])
    );
    // The same account still gets idempotency.
    let (status, again) = server.submit(alice, "SIM-001", &ID_A.to_uppercase(), "99.75");
    assert_eq!(
        (status, again["order"]["path"].clone()),
        (200, json!("adapter:/sim/TickBrew/sim/SIM-001"))
    );

    // Path tricks never give bob SIM-001.
    for path in [
        "/v1/ns/adapter/sim/TickBrew/sim%2FSIM-001/orders",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001%2Forders",
        "/v1/ns/adapter/../adapter/sim/TickBrew/sim/SIM-001/orders",
        "/v1/ns/adapter/%2e%2e/adapter/sim/TickBrew/sim/SIM-001/orders",
        "/v1/ns/adapter//sim/TickBrew/sim/SIM-001/orders",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders/",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/",
        "/v1/ns/adapter/sim/TickBrew/sim/sim-001/orders",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001%00/orders",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders%00",
        "/v1/ns/search/../adapter/sim/TickBrew/sim/SIM-001/orders",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/instruments/cfd/SYN/quotes/../../../../../SIM-001/orders",
    ] {
        let (status, body) = server.get(path, Some(bob));
        assert_ne!(status, 200, "{path}: {body}");
        assert!(!body.to_string().contains(ID_A), "{path} leaked: {body}");
        let (status, _) = http(
            addr,
            "POST",
            path,
            Some(bob),
            Some(&json!({"op":"submit"}).to_string()),
        );
        assert_ne!(status, 200, "{path}");
        assert_ne!(status, 202, "{path}");
    }
    assert_eq!(lines_in(&log), 1);

    // Exec on the account itself: no right means 403 before the body is looked at.
    for body in [
        json!({"op":"submit"}),
        json!({"x": 1}),
        json!({"op":"grant"}),
    ] {
        let (status, err) = server.post("/v1/ns/adapter/sim/TickBrew/sim/SIM-001", bob, &body);
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (403, Some("forbidden")),
            "{body}"
        );
    }
    let (status, _) = http(
        addr,
        "POST",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        Some(bob),
        Some("not json"),
    );
    assert_eq!(status, 403);
    // The owner still gets validation errors.
    let (status, err) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"submit"}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    let (status, err) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"x": 1}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    // A grantee with `read` but not `execute` is still refused.
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        bob,
        &json!({"op":"submit"}),
    );
    assert_eq!(status, 403);
    let (status, _) = server.submit(bob, "SIM-001", ID_D, "99.75");
    assert_eq!(status, 403);
    assert_eq!(lines_in(&log), 1);

    // A submit that fits the HTTP body limit but not the engine's 64 KiB line is refused before anything is
    // recorded or forwarded.
    let make = |zeros: usize| {
        json!({"op":"submit","command_id":ID_C,"instrument":"cfd/SYN","side":"buy","order_type":"limit",
               "quantity":"1","price":format!("{}1", "0".repeat(zeros))})
        .to_string()
    };
    let zeros = 65_528 - make(0).len();
    let body = make(zeros);
    assert!(body.len() <= 65_536);
    let (status, err) = http(
        addr,
        "POST",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        Some(alice),
        Some(&body),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid")),
        "{err}"
    );
    assert_eq!(lines_in(&log), 1);
    let (_, orders) = server.get(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
        Some(alice),
    );
    assert_eq!(
        orders["orders"].as_array().unwrap().len(),
        1,
        "no order was recorded"
    );
}

#[test]
fn nothing_reaches_a_watcher_after_the_revoke_returned() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (alice, bob) = ("dev-alice", "dev-bob");
    let mut next_id = 1000;
    for round in 0..6 {
        let (status, _) = server.post(
            "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
            alice,
            &json!({"op":"grant","user":"bob","rights":["read"]}),
        );
        assert_eq!(status, 200);
        let mut watch = server.ws("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders", bob);
        watch.next_of_type("snapshot", Duration::from_secs(5));
        let reader = std::thread::spawn(move || {
            let mut frames = Vec::new();
            loop {
                match watch.next(Duration::from_secs(10)) {
                    Frame::Json(v) => frames.push(v),
                    Frame::Close(code) => return (frames, code, Instant::now()),
                    other => panic!("expected a close, got {other:?}"),
                }
            }
        });
        let mut after = Vec::new();
        let mut revoked_at = None;
        for i in 0..20 {
            let id = uuid(next_id);
            next_id += 1;
            if revoked_at.is_some() {
                after.push(id.clone());
            }
            let (status, _) = server.submit(alice, "SIM-001", &id, "99.75");
            assert_eq!(status, 202);
            if i == 9 {
                let (status, _) = server.post(
                    "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
                    alice,
                    &json!({"op":"revoke","user":"bob"}),
                );
                assert_eq!(status, 200);
                revoked_at = Some(Instant::now());
            }
        }
        let (frames, code, closed_at) = reader.join().unwrap();
        assert_eq!(code, Some(4403), "round {round}");
        assert!(
            closed_at.saturating_duration_since(revoked_at.unwrap()) < Duration::from_secs(1),
            "round {round}: closed within 1 s"
        );
        assert_eq!(
            frames.last().unwrap(),
            &json!({"type":"closed","reason":"grant_revoked"})
        );
        for frame in &frames {
            let text = frame.to_string();
            for id in &after {
                assert!(
                    !text.contains(id),
                    "round {round}: post-revoke order {id} leaked: {text}"
                );
            }
        }
    }
}

fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[cfg(target_os = "linux")]
fn gone(pid: u32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        // A zombie has exited; it only waits for its new parent to reap it.
        Ok(stat) => stat
            .rsplit(')')
            .next()
            .is_some_and(|r| r.trim_start().starts_with('Z')),
    }
}

#[cfg_attr(not(target_os = "linux"), allow(unused_mut))]
#[test]
fn supervisor_private_files_no_second_engine_and_one_that_outlives_a_sigkill() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let runtime = server.dir.path().join("rt");
    let socket = runtime.join("engine.sock");
    assert_eq!(mode(&runtime), 0o700);
    assert_eq!(mode(&socket), 0o600);
    assert_eq!(mode(&server.dir.path().join("engine.log")), 0o600);

    // A live engine on the socket path is never attached to, replaced or unlinked.
    let other = tempfile::tempdir().unwrap();
    let second = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(other.path().join("rt2"))
        .arg("--state-dir")
        .arg(other.path().join("rt2").join("state"))
        .arg("--engine-socket")
        .arg(&socket)
        .arg("--engine-log")
        .arg(other.path().join("engine2.log"))
        .output()
        .unwrap();
    assert!(!second.status.success(), "{second:?}");
    let stderr = String::from_utf8_lossy(&second.stderr);
    // The socket lock refuses before the engine on the socket is even probed.
    assert!(
        stderr.contains("uses the engine socket") && stderr.contains(socket.to_str().unwrap()),
        "{stderr}"
    );
    assert!(
        !other.path().join("engine2.log").exists(),
        "no second engine was spawned"
    );
    assert!(socket.exists());
    assert_eq!(server.get("/v1/whoami", Some("dev-alice")).0, 200);
    let (status, _) = server.submit("dev-alice", "SIM-001", ID_A, "99.75");
    assert_eq!(status, 202, "the first engine still serves");

    #[cfg(target_os = "linux")]
    {
        // SIGKILL of serve: the engine goes on, though its stdin pipe closed.
        let engines = children_of(server.pid());
        assert_eq!(engines.len(), 1, "{engines:?}");
        let _ = Command::new("kill")
            .args(["-KILL", &server.pid().to_string()])
            .status();
        let _ = server.child.wait();
        std::thread::sleep(Duration::from_millis(500));
        assert!(
            !gone(engines[0]),
            "engine {} outlives its server",
            engines[0]
        );
        assert!(UnixStream::connect(&socket).is_ok(), "and listens");
    }
}

#[test]
fn read_grantee_gets_403_before_validation_of_a_malformed_exec() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let (alice, bob) = ("dev-alice", "dev-bob");
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let url = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    for raw in [
        "not json",
        "{}",
        r#"{"op":"submit"}"#,
        r#"{"op":"nonsense"}"#,
    ] {
        let (status, err) = http(server.addr, "POST", url, Some(bob), Some(raw));
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (403, Some("forbidden")),
            "{raw}"
        );
    }
    assert_eq!(lines_in(&log), 0, "no command reached the engine");
    // The owner still gets validation errors.
    let (status, err) = http(server.addr, "POST", url, Some(alice), Some("not json"));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
}

#[test]
fn second_serve_on_the_same_runtime_dir_fails_fast_and_the_lock_is_released_on_exit() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let runtime = server.dir.path().join("rt");
    let socket = runtime.join("engine.sock");
    assert_eq!(mode(&runtime.join("serve.lock")), 0o600);
    let other = tempfile::tempdir().unwrap();
    let second = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&runtime)
        .arg("--state-dir")
        .arg(runtime.join("state"))
        .arg("--engine-log")
        .arg(other.path().join("engine2.log"))
        .output()
        .unwrap();
    assert!(!second.status.success(), "{second:?}");
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(
        stderr.contains("tickbrew serve:")
            && stderr.contains("already running")
            && stderr.contains(runtime.to_str().unwrap()),
        "{stderr}"
    );
    assert!(!other.path().join("engine2.log").exists());
    assert!(socket.exists(), "the first serve's socket is untouched");
    assert_eq!(server.get("/v1/whoami", Some("dev-alice")).0, 200);

    // After the first one shuts down, a new serve on the same directory starts.
    server.terminate();
    assert!(!socket.exists(), "the socket is removed on shutdown");
    assert!(runtime.join("serve.lock").exists(), "the lock file stays");
    let mut again = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(&runtime)
        .arg("--state-dir")
        .arg(runtime.join("state"))
        .arg("--engine-log")
        .arg(other.path().join("engine3.log"))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(again.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    let _ = Command::new("kill")
        .args(["-TERM", &again.id().to_string()])
        .status();
    let _ = again.wait();
    assert!(line.contains("listening on"), "{line}");
}

#[test]
fn serve_without_an_engine_to_spawn_does_not_take_the_runtime_dir_lock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let first = Server::real(None);
    let runtime = first.dir.path().join("rt");
    let own_socket = runtime.join("engine.sock");
    // The real engine takes one client, so the second serve talks to a stub engine of its own.
    let stub_dir = tempfile::tempdir().unwrap();
    let stub_socket = stub_dir.path().join("stub.sock");
    let (_listener, _stubs) = Stub::start(&stub_socket);
    let extra: Vec<String> = [
        "--runtime-dir",
        runtime.to_str().unwrap(),
        "--no-spawn-engine",
        "--engine-socket",
        stub_socket.to_str().unwrap(),
        "--health-socket",
        stub_dir.path().join("health.sock").to_str().unwrap(),
    ]
    .iter()
    .map(|s| (*s).to_owned())
    .collect();
    let second = Server::start(&extra);
    assert_eq!(second.get("/v1/whoami", Some("dev-alice")).0, 200);
    assert!(own_socket.exists(), "the first serve's socket is untouched");
    assert_eq!(first.get("/v1/whoami", Some("dev-alice")).0, 200);
}

#[test]
fn grantee_is_forbidden_before_body_is_parsed_for_every_op() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let (alice, bob) = ("dev-alice", "dev-bob");
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    let before = lines_in(&log);
    let orders = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    let account = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
    let order_url = format!("{orders}/{ID_A}");
    for (url, raw) in [
        (orders, r#"{"op":"nonsense"}"#),
        (orders, "not json"),
        (orders, ""),
        (account, r#"{"op":"grant"}"#),
        (account, r#"{"op":"revoke","user":"bob"}"#),
        (account, "zzz"),
        (&order_url, r#"{"op":"cancel","command_id":"x"}"#),
        (&order_url, r#"{"op":"modify"}"#),
        (&order_url, "not json"),
    ] {
        let (status, err) = http(server.addr, "POST", url, Some(bob), Some(raw));
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (403, Some("forbidden")),
            "{url} {raw:?}"
        );
        assert_eq!(
            lines_in(&log),
            before,
            "{url} {raw:?}: nothing was forwarded"
        );
    }
    // The owner still gets validation errors, and so does bob on his own account.
    let (status, err) = http(
        server.addr,
        "POST",
        orders,
        Some(alice),
        Some(r#"{"op":"nonsense"}"#),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    let (status, err) = http(
        server.addr,
        "POST",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/orders",
        Some(bob),
        Some(r#"{"op":"nonsense"}"#),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    assert_eq!(lines_in(&log), before);
}

#[cfg(target_os = "linux")]
#[test]
fn engine_child_does_not_inherit_serve_lock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let holds_lock = |pid: u32| -> bool {
        std::fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|fd| std::fs::read_link(fd.path()).ok())
            .any(|target| target.to_string_lossy().ends_with("serve.lock"))
    };
    assert!(holds_lock(server.pid()), "serve holds the lock");
    let children = children_of(server.pid());
    assert!(!children.is_empty(), "serve has an engine child");
    for child in children {
        assert!(
            !holds_lock(child),
            "engine pid {child} inherited serve.lock"
        );
    }
}

/// Kills serve `server`'s engine child and waits until it is gone, leaving its socket file behind (stale).
#[cfg(target_os = "linux")]
fn kill_engine_of(server: &Server) {
    let socket = server.dir.path().join("rt").join("engine.sock");
    let engines = children_of(server.pid());
    assert_eq!(engines.len(), 1, "{engines:?}");
    let _ = Command::new("kill")
        .args(["-KILL", &engines[0].to_string()])
        .status();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !gone(engines[0]) {
        assert!(Instant::now() < deadline, "engine {} survived", engines[0]);
        std::thread::sleep(Duration::from_millis(50));
    }
    // The socket file stays, but nothing may still listen on it: it is stale.
    while UnixStream::connect(&socket).is_ok() {
        assert!(
            Instant::now() < deadline,
            "something still listens on {socket:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Runs `tickbrew serve` with its own runtime dir and `--engine-socket socket` until it exits. A serve that
/// does not exit within 60 s is killed and the test fails: a serve that should refuse must not keep running.
fn serve_on_socket(dir: &Path, socket: &Path) -> std::process::Output {
    let child = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.join("rt"))
        .arg("--state-dir")
        .arg(dir.join("rt").join("state"))
        .arg("--engine-log")
        .arg(dir.join("engine.log"))
        .arg("--engine-socket")
        .arg(socket)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let waiter = std::thread::spawn(move || child.wait_with_output().unwrap());
    let deadline = Instant::now() + Duration::from_secs(60);
    while !waiter.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    let timed_out = !waiter.is_finished();
    if timed_out {
        let _ = Command::new("kill")
            .args(["-KILL", &pid.to_string()])
            .status();
    }
    let out = waiter.join().unwrap();
    assert!(!timed_out, "serve on {socket:?} did not exit within 60 s");
    out
}

/// S3 / AC3a: a second serve pointed at a spawned engine's socket refuses, live or stale, and removes nothing.
#[cfg(target_os = "linux")]
#[test]
fn second_serve_on_the_same_engine_socket_refuses_and_leaves_it() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let a = Server::real(None);
    let socket = a.dir.path().join("rt").join("engine.sock");
    let b_dir = tempfile::tempdir().unwrap();

    let out = serve_on_socket(b_dir.path(), &socket);
    assert!(!out.status.success(), "live socket: {out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(socket.to_str().unwrap()),
        "the error names the socket: {out:?}"
    );
    assert!(
        !b_dir.path().join("engine.log").exists(),
        "B spawned no engine"
    );
    assert!(
        UnixStream::connect(&socket).is_ok(),
        "A's socket still accepts connections"
    );

    kill_engine_of(&a);
    assert!(socket.exists(), "the stale socket file stays");
    let before = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&socket).unwrap());
    let out = serve_on_socket(b_dir.path(), &socket);
    assert!(!out.status.success(), "stale socket: {out:?}");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(socket.to_str().unwrap()),
        "the error names the socket: {stderr}"
    );
    assert!(
        !b_dir.path().join("engine.log").exists(),
        "B spawned no engine"
    );
    assert_eq!(
        std::fs::metadata(&socket)
            .map(|m| std::os::unix::fs::MetadataExt::ino(&m))
            .ok(),
        Some(before),
        "A's socket file is untouched"
    );
}

/// S3 / AC3b: stopping a serve never removes a socket that another engine (started by hand) now owns.
#[cfg(target_os = "linux")]
#[test]
fn stopping_a_serve_leaves_a_socket_another_engine_took_over() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut a = Server::real(None);
    let socket = a.dir.path().join("rt").join("engine.sock");
    kill_engine_of(&a);
    let mut hand = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("engine")
            .arg("--socket")
            .arg(&socket)
            .arg("--exit-on-stdin-eof")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(120);
    while UnixStream::connect(&socket).is_err() {
        assert!(
            Instant::now() < deadline,
            "the hand-started engine never listened"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    a.terminate();
    assert!(
        UnixStream::connect(&socket).is_ok(),
        "the hand-started engine's socket survives A's shutdown"
    );
    assert!(
        hand.0.try_wait().unwrap().is_none(),
        "the engine still runs"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn engine_child_does_not_inherit_socket_lock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let holds = |pid: u32, name: &str| -> bool {
        std::fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .filter_map(Result::ok)
            .filter_map(|fd| std::fs::read_link(fd.path()).ok())
            .any(|target| target.to_string_lossy().ends_with(name))
    };
    assert!(
        holds(server.pid(), "engine.sock.lock"),
        "serve holds the socket lock"
    );
    let children = children_of(server.pid());
    assert!(!children.is_empty(), "serve has an engine child");
    for child in children {
        assert!(
            !holds(child, "engine.sock.lock"),
            "engine pid {child} inherited engine.sock.lock"
        );
    }
}

/// An engine already listening on a socket nobody locked (started by hand) is never attached to or replaced.
#[test]
fn serve_refuses_a_socket_an_unlocked_engine_listens_on() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("hand.sock");
    let _listener = UnixListener::bind(&socket).unwrap();
    let b_dir = tempfile::tempdir().unwrap();
    let out = serve_on_socket(b_dir.path(), &socket);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("already listening"),
        "{out:?}"
    );
    assert!(
        !b_dir.path().join("engine.log").exists(),
        "no engine was spawned"
    );
    assert!(UnixStream::connect(&socket).is_ok(), "the socket survives");
}

/// `--engine-socket <runtime-dir>/serve` makes the socket lock path equal to the runtime-dir lock the serve
/// already holds: it must not refuse itself.
#[test]
fn engine_socket_named_serve_in_the_runtime_dir_does_not_clash_with_its_lock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("rt").join("serve");
    let server = Server::start_in(
        dir,
        &["--engine-socket".into(), socket.display().to_string()],
    );
    assert_eq!(server.get("/v1/whoami", Some("dev-alice")).0, 200);
}

/// Baseline behaviour kept: a socket directory that does not exist is the engine's error, not a lock error.
#[test]
fn serve_with_a_missing_engine_socket_dir_keeps_the_engine_start_error() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("rt").join("nodir").join("x.sock");
    let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("serve")
        .args(["--listen", "127.0.0.1:0"])
        .arg("--runtime-dir")
        .arg(dir.path().join("rt"))
        .arg("--state-dir")
        .arg(dir.path().join("rt").join("state"))
        .arg("--engine-socket")
        .arg(&socket)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("the engine exited during startup"),
        "{stderr}"
    );
    assert!(dir.path().join("rt").join("engine.log").exists());
    assert!(!stderr.contains("settings file"), "{stderr}");
}

/// `--runtime-dir . --engine-socket serve` run from the runtime dir: relative paths still see the shared lock.
#[test]
fn relative_engine_socket_named_serve_does_not_clash_with_the_runtime_dir_lock() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let rt = dir.path().join("rt");
    std::fs::create_dir(&rt).unwrap();
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .current_dir(&rt)
            .arg("serve")
            .args(["--listen", "127.0.0.1:0"])
            .args(["--runtime-dir", ".", "--state-dir", "state"])
            .args(["--engine-socket", "serve"])
            .args(["--engine-log", "engine.log"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = rx.recv_timeout(left).unwrap_or_else(|_| {
            let _ = child.0.kill();
            let mut err = String::new();
            let _ = child.0.stderr.take().unwrap().read_to_string(&mut err);
            panic!("serve never listened: {err}")
        });
        if line.contains("listening on") {
            break;
        }
    }
    assert!(UnixStream::connect(rt.join("serve")).is_ok());
}

/// S3: the socket lock follows the file, not the spelling of its path (a symlinked directory), and a relative
/// socket path is locked the same way.
#[test]
fn serve_refuses_a_socket_reached_through_a_symlinked_dir() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let t = tempfile::tempdir().unwrap();
    std::fs::create_dir(t.path().join("real")).unwrap();
    std::os::unix::fs::symlink(t.path().join("real"), t.path().join("link")).unwrap();
    let a_dir = tempfile::tempdir().unwrap();
    let _a = Server::start_in(
        a_dir,
        &[
            "--engine-socket".into(),
            t.path().join("link").join("s.sock").display().to_string(),
        ],
    );
    let real = t.path().join("real").join("s.sock");
    let b_dir = tempfile::tempdir().unwrap();
    let out = serve_on_socket(b_dir.path(), &real);
    assert!(!out.status.success(), "{out:?}");
    assert!(
        String::from_utf8_lossy(&out.stderr)
            .contains("another tickbrew serve uses the engine socket"),
        "{out:?}"
    );
    assert!(
        !b_dir.path().join("engine.log").exists(),
        "B spawned no engine"
    );
    assert!(
        UnixStream::connect(&real).is_ok(),
        "A's socket still connects"
    );
}

/// Kills the wrapped child when dropped, so a failing assertion never leaves a `serve` behind.
struct KillOnDrop(std::process::Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        kill_server(&mut self.0);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn serve_lock_survives_restart_after_sigkill() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let mut server = Server::real(None);
    let runtime = server.dir.path().join("rt");
    // The engine outlives the killed serve: the second one takes the locks again and takes it back.
    let engines = children_of(server.pid());
    assert_eq!(engines.len(), 1, "{engines:?}");
    let _ = Command::new("kill")
        .args(["-KILL", &server.pid().to_string()])
        .status();
    let _ = server.child.wait();
    let other = tempfile::tempdir().unwrap();
    let mut again = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(["--listen", "127.0.0.1:0"])
            .arg("--runtime-dir")
            .arg(&runtime)
            .arg("--state-dir")
            .arg(server.dir.path().join("state"))
            .arg("--engine-log")
            .arg(other.path().join("engine2.log"))
            .args(
                [
                    "--script",
                    &format!("SYN={}", server.dir.path().join("script.txt").display()),
                    "--interval-ms",
                    "100",
                    "--command-log",
                    server.command_log().to_str().unwrap(),
                ]
                .iter()
                .flat_map(|a| ["--engine-arg", a]),
            )
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    // Bound the read of the startup line with a deadline (a thread feeds a channel).
    let stdout = again.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let line = rx
            .recv_timeout(left)
            .expect("the second serve reported its address within 180 s");
        if line.contains("listening on") {
            break;
        }
    }
    let _ = Command::new("kill")
        .args(["-TERM", &again.0.id().to_string()])
        .status();
    let status = again.0.wait().unwrap();
    assert_eq!(status.code(), Some(0), "exits 0 on SIGTERM");
    assert!(runtime.join("serve.lock").exists(), "the lock file stays");
    assert!(
        !other.path().join("engine2.log").exists(),
        "no second engine was started"
    );
    assert!(gone(engines[0]), "the engine taken back is stopped with it");
}

/// S2 / AC1: an unknown account id is indistinguishable from another user's account for a caller without
/// rights, for every op, and nothing reaches the engine.
#[test]
fn unknown_account_is_indistinguishable_from_another_users_account() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let (alice, bob) = ("dev-alice", "dev-bob");
    let submit = json!({"op":"submit","command_id":ID_A,"instrument":"cfd/SYN","side":"buy",
                        "order_type":"limit","quantity":"1","price":"99.75"})
    .to_string();

    // (method, path suffix, raw body); `None` body on GET.
    let post = |id: &str, tail: &str, raw: &str| {
        http(
            server.addr,
            "POST",
            &format!("/v1/ns/adapter/sim/TickBrew/sim/{id}{tail}"),
            Some(bob),
            Some(raw),
        )
    };
    let outcome = |id: &str, kind: usize| -> (u16, String, String) {
        let (status, body) = match kind {
            0 => server.get(&format!("/v1/ns/adapter/sim/TickBrew/sim/{id}"), Some(bob)),
            7 => server.get(
                &format!("/v1/ns/adapter/sim/TickBrew/sim/{id}/orders"),
                Some(bob),
            ),
            1 => match Ws::open(
                server.addr,
                &format!("/v1/ns/adapter/sim/TickBrew/sim/{id}/orders"),
                bob,
            ) {
                Err(tungstenite::Error::Http(r)) => (
                    r.status().as_u16(),
                    serde_json::from_slice(r.body().as_deref().unwrap_or(b"null"))
                        .unwrap_or(Value::Null),
                ),
                other => panic!("watch should be refused: {:?}", other.map(|_| ())),
            },
            2 => post(id, "/orders", &submit),
            3 => post(id, "/orders", "{}"),
            4 => post(id, "/orders", "not json"),
            5 => post(id, "", r#"{"op":"grant","user":"bob","rights":["read"]}"#),
            _ => post(id, "", "{}"),
        };
        (
            status,
            body["error"]["code"].as_str().unwrap_or("").to_owned(),
            body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .replace(id, "<ID>"),
        )
    };
    for kind in 0..8 {
        let known = outcome("SIM-001", kind);
        let unknown = outcome("NOPE-999", kind);
        assert_eq!(known.0, 403, "kind {kind}: {known:?}");
        assert_eq!(known.1, "forbidden", "kind {kind}");
        assert_eq!(known, unknown, "kind {kind}");
    }
    assert_eq!(lines_in(&log), 0, "the engine received no command");

    // Path-shape errors run before authorization and answer the same for known and unknown ids.
    let shape = |id: &str| {
        let (gs, g) = server.get(
            &format!("/v1/ns/adapter/sim/TickBrew/sim/{id}/nope"),
            Some(bob),
        );
        let w = match Ws::open(
            server.addr,
            &format!("/v1/ns/adapter/sim/TickBrew/sim/{id}"),
            bob,
        ) {
            Err(tungstenite::Error::Http(r)) => (
                r.status().as_u16(),
                serde_json::from_slice::<Value>(r.body().as_deref().unwrap_or(b"null"))
                    .unwrap_or(Value::Null),
            ),
            other => panic!("watch should be refused: {:?}", other.map(|_| ())),
        };
        let norm = |v: &Value| {
            (
                v["error"]["code"].as_str().unwrap_or("").to_owned(),
                v["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .replace(id, "<ID>"),
            )
        };
        (gs, norm(&g), w.0, norm(&w.1))
    };
    let (known, unknown) = (shape("SIM-001"), shape("NOPE-999"));
    assert_eq!(known, unknown);
    assert_eq!(known.0, 404, "unknown tail GET status");
    assert_eq!(known.1.0, "not_found");
    assert_eq!(known.2, 404, "bare-account WS status");
    assert_eq!(known.3.0, "not_found");
    // The pre-check must not reach the listing or /market: a malformed body is still a 400 there.
    for url in ["/v1/ns/users/me", "/v1/ns/adapter", "/v1/ns/search"] {
        let (status, err) = http(server.addr, "POST", url, Some(bob), Some("not json"));
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{url}"
        );
    }

    // Nobody owns an unknown id: alice is refused too, and her own account keeps working.
    let (status, err) = server.get("/v1/ns/adapter/sim/TickBrew/sim/NOPE-999", Some(alice));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (403, Some("forbidden"))
    );
    let (status, body) = server.get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001", Some(alice));
    assert_eq!((status, body["account"].as_str()), (200, Some("SIM-001")));
    // An unknown tail under her own account is unchanged.
    let (status, _) = server.get("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/nope", Some(alice));
    assert_eq!(status, 404);
}

const CONFIG_FILE: &str = r#"{
  "users":[{"name":"carol","token":"tok-carol"},{"name":"dan","token":"tok-dan"}],
  "accounts":[
    {"id":"ACC-1","owner":"carol","oms":"hedging","currency":"USD","starting_balance":"250000"},
    {"id":"ACC-2","owner":"dan","currency":"USD","starting_balance":"250000"}],
  "instruments":[
    {"symbol":"AAA","tick_size":"0.05","size_increment":"5","quote_currency":"USD","start_price":"50.00","top_size":"20"},
    {"symbol":"EUR","tick_size":"0.0001","size_increment":"1000","quote_currency":"USD","start_price":"1.0850","top_size":"100000"}]}"#;

#[test]
fn serve_config_declares_users_accounts_and_instruments_and_the_engine_gets_only_the_last_two() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(&config, CONFIG_FILE).unwrap();
    let server = Server::start_in(dir, &["--config".into(), config.to_str().unwrap().into()]);
    let (carol, dan) = ("tok-carol", "tok-dan");

    // Users and accounts come from the file; the built-in alice and bob are gone.
    assert_eq!(
        server.get("/v1/whoami", Some(carol)),
        (200, json!({"user": "carol"}))
    );
    assert_eq!(server.get("/v1/whoami", Some("dev-alice")).0, 401);
    let (_, list) = server.get("/v1/ns/search?kind=account", Some(carol));
    assert_eq!(
        list,
        json!({"results":[{"path":"adapter:/sim/TickBrew/sim/ACC-1","kind":"account","title":"ACC-1",
                           "adapter":"sim","broker":"TickBrew","environment":"sim"}],
               "truncated":false})
    );
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/ACC-1", Some(carol))
            .1,
        json!({"path":"adapter:/sim/TickBrew/sim/ACC-1","adapter":"sim","broker":"TickBrew",
               "environment":"sim","account":"ACC-1","owner":"carol","oms":"hedging","currency":"USD",
               "grants":[]})
    );
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/ACC-2", Some(dan))
            .1,
        json!({"path":"adapter:/sim/TickBrew/sim/ACC-2","adapter":"sim","broker":"TickBrew",
               "environment":"sim","account":"ACC-2","owner":"dan","oms":"netting","currency":"USD",
               "grants":[]}),
        "netting is the default"
    );

    // Each configured instrument has its own quotes on its own grid; SYN is no longer configured.
    let mut aaa = server.ws(
        "/v1/ns/adapter/sim/TickBrew/sim/ACC-2/instruments/cfd/AAA/quotes",
        dan,
    );
    let quote = aaa.next_of_type("quote", Duration::from_secs(10));
    assert_eq!(
        quote["path"],
        "adapter:/sim/TickBrew/sim/ACC-2/instruments/cfd/AAA"
    );
    assert_eq!(quote["bid_size"], "20");
    let mut eur = server.ws(
        "/v1/ns/adapter/sim/TickBrew/sim/ACC-2/instruments/cfd/EUR/quotes",
        dan,
    );
    let quote = eur.next_of_type("quote", Duration::from_secs(10));
    assert_eq!(
        (quote["path"].as_str(), quote["bid_size"].as_str()),
        (
            Some("adapter:/sim/TickBrew/sim/ACC-2/instruments/cfd/EUR"),
            Some("100000")
        )
    );
    let bid = quote["bid"].as_str().unwrap();
    assert_eq!(
        bid.split('.').nth(1).map(str::len),
        Some(4),
        "four decimals: {bid}"
    );
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/ACC-2/instruments/cfd/SYN/quotes",
                Some(dan)
            )
            .0,
        404
    );

    // The Gateway validates against the configured instrument; the engine's hello matched or this would be 503.
    let submit = |symbol: &str, qty: &str, price: &str, id: &str| {
        server.post(
            "/v1/ns/adapter/sim/TickBrew/sim/ACC-1/orders",
            carol,
            &json!({"op":"submit","command_id":id,"instrument":format!("cfd/{symbol}"),"side":"buy","order_type":"limit",
                    "quantity":qty,"price":price}),
        )
    };
    for (symbol, qty, price) in [
        ("AAA", "3", "49.95"),      // size off the increment
        ("AAA", "5", "49.97"),      // price off the tick
        ("EUR", "1000", "1.08505"), // price off the tick
        ("EUR", "500", "1.0850"),   // size off the increment
        ("SYN", "1", "99.75"),      // not configured
        ("AAA", "0", "49.95"),      // not positive
    ] {
        let (status, body) = submit(symbol, qty, price, ID_A);
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{symbol} {qty} {price}: {body}"
        );
    }
    let (status, body) = submit("AAA", "10", "10.00", ID_B);
    assert_eq!(status, 202, "{body}");
    server.wait_order(carol, "ACC-1", ID_B, |o| o["state"] == "accepted");
    let (_, orders) = server.get("/v1/ns/adapter/sim/TickBrew/sim/ACC-1/orders", Some(carol));
    assert_eq!(
        orders["orders"].as_array().unwrap().len(),
        1,
        "refused submits created no order"
    );

    // The engine's configuration file: mode 0600, accounts and instruments only.
    let file = server.dir.path().join("rt/engine-config.json");
    assert_eq!(mode(&file), 0o600);
    let text = std::fs::read_to_string(&file).unwrap();
    for secret in [
        "tok-carol",
        "tok-dan",
        "carol",
        "dan",
        "owner",
        "users",
        "token",
    ] {
        assert!(
            !text.contains(secret),
            "{secret} leaked into the engine config: {text}"
        );
    }
    let engine: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(
        engine["accounts"][0],
        json!({"id":"ACC-1","oms":"hedging","currency":"USD","starting_balance":"250000"})
    );
    assert_eq!(engine["instruments"].as_array().unwrap().len(), 2);
}

#[test]
fn serve_without_config_keeps_the_development_setup_and_still_writes_an_engine_config() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    assert_eq!(
        server.get("/v1/whoami", Some("dev-bob")),
        (200, json!({"user": "bob"}))
    );
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/SIM-002", Some("dev-bob"))
            .1,
        json!({"path":"adapter:/sim/TickBrew/sim/SIM-002","adapter":"sim","broker":"TickBrew",
               "environment":"sim","account":"SIM-002","owner":"bob","oms":"netting","currency":"USD",
               "grants":[]})
    );
    let alice_quotes = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/instruments/cfd/SYN/quotes";
    server
        .ws(alice_quotes, "dev-alice")
        .next_of_type("quote", Duration::from_secs(10));
    assert_eq!(server.get(alice_quotes, Some("dev-alice")).0, 200);
    let file = server.dir.path().join("rt/engine-config.json");
    assert_eq!(mode(&file), 0o600);
    let engine: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    assert_eq!(engine["accounts"].as_array().unwrap().len(), 2);
    assert_eq!(engine["instruments"][0]["symbol"], "SYN");
    assert!(engine.get("users").is_none());
}

#[test]
fn dev_users_is_gone_and_an_invalid_config_stops_serve_before_an_engine_is_spawned() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .arg("serve")
            .args(["--listen", "127.0.0.1:0", "--runtime-dir"])
            .arg(dir.path().join("rt"))
            .arg("--state-dir")
            .arg(dir.path().join("state"))
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    let out = run(&["--dev-users", "x.json"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("--dev-users"));
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("--config"),
        "usage names --config"
    );

    let bad = dir.path().join("bad.json");
    for text in [
        "not json".to_owned(),
        CONFIG_FILE.replace("\"0.05\"", "\"0\""),
        CONFIG_FILE.replace("\"owner\":\"dan\"", "\"owner\":\"nobody\""),
        CONFIG_FILE.replace("\"instruments\"", "\"extras\""),
        CONFIG_FILE.replace("\"ACC-1\"", "\"SIM/orders\""),
        CONFIG_FILE.replace("\"ACC-1\"", "\"a?b\""),
        CONFIG_FILE.replace("\"ACC-1\"", "\"a#b\""),
        CONFIG_FILE.replace("\"ACC-1\"", "\"a b\""),
        CONFIG_FILE.replace("\"ACC-1\"", "\"..\""),
        CONFIG_FILE.replace("\"AAA\"", "\"A=B\""),
        CONFIG_FILE.replace("\"name\":\"dan\"", "\"nmae\":\"dan\""),
    ] {
        std::fs::write(&bad, text).unwrap();
        let out = run(&["--config", bad.to_str().unwrap()]);
        assert_eq!(out.status.code(), Some(2), "{out:?}");
        assert!(!String::from_utf8_lossy(&out.stderr).is_empty());
    }
    assert!(
        !dir.path().join("rt/engine-config.json").exists(),
        "no engine configuration is written for an invalid file"
    );
    let missing = run(&["--config", "/nonexistent/gateway.json"]);
    assert_eq!(missing.status.code(), Some(2), "{missing:?}");
}

// ---- order types and partial fills (gateway-v1 T2: S4, S5) ----

const ORDERS: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";

#[test]
fn every_order_type_is_accepted_and_invalid_combinations_are_400_and_never_forwarded() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let alice = "dev-alice";
    let bad = [
        json!({"order_type":"market","quantity":"1","price":"100.25"}),
        json!({"order_type":"market","quantity":"1","trigger_price":"100.75"}),
        json!({"order_type":"limit","quantity":"1"}),
        json!({"order_type":"limit","quantity":"1","price":"99.75","trigger_price":"100.75"}),
        json!({"order_type":"stop","quantity":"1"}),
        json!({"order_type":"stop","quantity":"1","price":"99.75","trigger_price":"100.75"}),
        json!({"order_type":"stop_limit","quantity":"1","price":"101.00"}),
        json!({"order_type":"stop_limit","quantity":"1","trigger_price":"100.75"}),
        json!({"order_type":"stop","quantity":"1","trigger_price":"100.80"}),
        json!({"order_type":"stop_limit","quantity":"1","price":"101.10","trigger_price":"100.75"}),
        json!({"order_type":"stop_limit","quantity":"1","price":"101.00","trigger_price":"100.80"}),
        json!({"order_type":"stop","quantity":"1","trigger_price":"0"}),
        json!({"order_type":"stop","quantity":"1","trigger_price":100.75}),
        json!({"order_type":"market","quantity":"1.5"}),
        json!({"order_type":"market","quantity":"0"}),
        json!({"order_type":"iceberg","quantity":"1","price":"99.75"}),
    ];
    for fields in &bad {
        let (status, body) = server.submit_with(alice, "SIM-001", ID_A, fields.clone());
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{fields}: {body}"
        );
    }
    assert_eq!(lines_in(&log), 0, "nothing invalid reached the engine");
    // Null counts as absent, as on the engine wire.
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"market","quantity":"1","price":null,"trigger_price":null}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["order_type"], "market");
    assert_eq!(body["order"]["price"], Value::Null);
    assert_eq!(body["order"]["trigger_price"], Value::Null);
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "filled");
    assert_eq!(order["fills"].as_array().unwrap().len(), 1, "{order}");
    // Each remaining type is accepted with its own fields; the engine received them.
    for (id, fields) in [
        (
            ID_B,
            json!({"order_type":"limit","quantity":"1","price":"99.75"}),
        ),
        (
            ID_C,
            json!({"order_type":"stop","quantity":"1","trigger_price":"101.00"}),
        ),
        (
            ID_D,
            json!({"order_type":"stop_limit","quantity":"1","price":"101.25","trigger_price":"101.00"}),
        ),
    ] {
        let (status, body) = server.submit_with(alice, "SIM-001", id, fields.clone());
        assert_eq!(status, 202, "{fields}: {body}");
        assert_eq!(body["order"]["trigger_price"], fields["trigger_price"]);
        server.wait_order(alice, "SIM-001", id, |o| o["state"] == "accepted");
    }
    assert_eq!(lines_in(&log), 4);
}

/// Waits until the order is past `submitted` and fails fast, with a clear message, if its history never shows
/// `accepted`: the scripted price event came before the order rested, which is a slow start, not a defect. The
/// history, not the polled state, decides: by the time it is polled the order may already have moved on.
fn assert_rested_before_the_price_event(server: &Server, token: &str, command_id: &str) {
    let order = server.wait_order(token, "SIM-001", command_id, |o| {
        !matches!(
            o["state"].as_str(),
            Some("forwarded" | "received" | "submitted")
        )
    });
    assert!(
        states_of(&order).iter().any(|s| s == "accepted"),
        "startup was too slow: the scripted price event passed before the order rested: {order}"
    );
}

#[test]
fn a_fill_larger_than_the_top_of_book_shows_partially_filled_with_every_fill() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // Ask 99.75 offers 4 once, then the book moves away: the rest of the order keeps working.
    let script = "100.00\n".repeat(60) + "99.50 4\n" + &"100.00\n".repeat(2000);
    let server = Server::scripted(&script, None);
    let alice = "dev-alice";
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"limit","quantity":"10","price":"99.75"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_rested_before_the_price_event(&server, alice, ID_A);
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "partially_filled");
    assert_eq!(order["filled_quantity"], "4");
    assert_eq!(order["avg_px"], "99.75");
    let fills = order["fills"].as_array().unwrap();
    assert_eq!(fills.len(), 1, "{order}");
    assert_eq!(
        (fills[0]["price"].clone(), fills[0]["quantity"].clone()),
        (json!("99.75"), json!("4"))
    );
    assert!(fills[0]["trade_id"].is_string() && fills[0]["position_id"].is_string());
    assert!(fills[0]["ts_event"].is_u64());
    assert_eq!(
        states_of(&order),
        [
            "forwarded",
            "received",
            "submitted",
            "accepted",
            "partially_filled"
        ]
    );
    // Not terminal: it stays partially filled while the market is away.
    std::thread::sleep(Duration::from_secs(2));
    let (_, again) = server.get(ORDERS, Some(alice));
    assert_eq!(again["orders"][0]["state"], "partially_filled", "{again}");
}

#[test]
fn a_stop_limit_order_shows_triggered_and_a_stop_order_does_not() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    // The ask rises from 100.25 to 100.75 after 60 steps and stays there.
    let script = "100.00\n".repeat(60) + &"100.50\n".repeat(2000);
    let server = Server::scripted(&script, None);
    let alice = "dev-alice";
    let mut watch = server.ws(ORDERS, alice);
    watch.next_of_type("snapshot", Duration::from_secs(5));
    // Limit 100.25 does not cross the 100.75 ask that fires the trigger: triggered, then resting.
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"stop_limit","quantity":"2","price":"100.25","trigger_price":"100.75"}),
    );
    assert_eq!(status, 202, "{body}");
    // A stop-market goes from accepted straight to its fill.
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_B,
        json!({"order_type":"stop","quantity":"2","trigger_price":"100.75"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_rested_before_the_price_event(&server, alice, ID_A);
    assert_rested_before_the_price_event(&server, alice, ID_B);
    let states = watch.order_states(ID_A, "triggered", Duration::from_secs(30));
    assert_eq!(
        states,
        [
            "forwarded",
            "received",
            "submitted",
            "accepted",
            "triggered"
        ]
    );
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "triggered");
    assert_eq!(order["fills"], json!([]));
    let order = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "filled");
    assert_eq!(
        states_of(&order),
        ["forwarded", "received", "submitted", "accepted", "filled"],
        "{order}"
    );
    assert_eq!(order["fills"][0]["price"], "100.75");
}

#[test]
fn a_stop_already_in_the_market_ends_rejected_with_nautilus_traders_reason() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let alice = "dev-alice";
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"stop","quantity":"1","trigger_price":"100.25"}),
    );
    assert_eq!(status, 202, "{body}");
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "rejected");
    let reason = order["reason"].as_str().unwrap();
    assert!(reason.contains("was in the market"), "{reason}");
    assert_eq!(order["fills"], json!([]));
}

fn order_url(id: &str) -> String {
    format!("{ORDERS}/{id}")
}

#[test]
fn cancel_and_modify_through_the_gateway_with_a_real_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let log = server.command_log();
    let alice = "dev-alice";
    let mut watch = server.ws(ORDERS, alice);
    watch.next_of_type("snapshot", Duration::from_secs(5));
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"limit","quantity":"2","price":"99.75"}),
    );
    assert_eq!(status, 202, "{body}");
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");

    // Modify: 202 with the order and a `forwarded` command; the engine confirms with `updated`.
    let (m1, m2, c1) = (uuid(1), uuid(2), uuid(3));
    let modify = json!({"op":"modify","command_id":m1,"quantity":"3","price":"99.50"});
    let (status, body) = server.post(&order_url(ID_A), alice, &modify);
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["command"]["op"], "modify");
    assert_eq!(body["command"]["state"], "forwarded");
    assert_eq!(
        body["command"]["requested"],
        json!({"quantity":"3","price":"99.50","trigger_price":null,"stop_in_market":"reject"})
    );
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| {
        o["commands"][0]["state"] == "applied"
    });
    assert_eq!(
        (&order["quantity"], &order["price"], &order["state"]),
        (&json!("3"), &json!("99.50"), &json!("accepted")),
        "{order}"
    );
    let command = &order["commands"][0];
    assert_eq!(
        (command["late"].clone(), command["reason"].clone()),
        (json!(false), Value::Null)
    );
    let states: Vec<_> = command["history"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["state"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(states, ["forwarded", "received", "applied"], "{command}");

    // The watcher saw the command move: an `order_update` for each change.
    let mut seen = Vec::new();
    while !seen.contains(&"applied".to_owned()) {
        let update = watch.next_of_type("order_update", Duration::from_secs(10));
        if let Some(c) = update["order"]["commands"].get(0) {
            seen.push(c["state"].as_str().unwrap().to_owned());
        }
    }
    assert_eq!(seen.first().map(String::as_str), Some("forwarded"));

    // The same command_id for the same operation answers 200 with the existing command and is not forwarded.
    let before = lines_in(&log);
    let (status, again) = server.post(&order_url(ID_A), alice, &modify);
    assert_eq!(status, 200, "{again}");
    assert_eq!(again["command"]["command_id"], m1);
    assert_eq!(again["command"]["state"], "applied");
    // The same id for another operation, or as a submit, is a conflict that leaks nothing.
    for (url, body) in [
        (order_url(ID_A), json!({"op":"cancel","command_id":m1})),
        (
            ORDERS.to_owned(),
            json!({"op":"submit","command_id":m1,"instrument":"cfd/SYN","side":"buy","order_type":"market","quantity":"1"}),
        ),
        (order_url(ID_A), json!({"op":"cancel","command_id":ID_A})),
    ] {
        let (status, err) = server.post(&url, alice, &body);
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (409, Some("conflict")),
            "{body}"
        );
        assert!(err.get("order").is_none() && err.get("command").is_none());
    }
    // Invalid modifies are 400 and never forwarded; a stranger's or unknown order is 404.
    for body in [
        json!({"op":"modify","command_id":m2}),
        json!({"op":"modify","command_id":m2,"trigger_price":"100.00"}),
        json!({"op":"modify","command_id":m2,"price":"99.51"}),
        json!({"op":"modify","command_id":m2,"quantity":"1.5"}),
        json!({"op":"modify","command_id":m2,"price":99.5}),
        json!({"op":"cancel","command_id":"nope"}),
    ] {
        let (status, err) = server.post(&order_url(ID_A), alice, &body);
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{body}"
        );
    }
    let (status, err) = server.post(
        &order_url(&uuid(77)),
        alice,
        &json!({"op":"cancel","command_id":c1}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (404, Some("not_found"))
    );
    assert_eq!(lines_in(&log), before, "none of these reached the engine");
    let (status, one) = server.get(&order_url(ID_A), Some(alice));
    assert_eq!(
        (status, one["order"]["command_id"].clone()),
        (200, json!(ID_A))
    );

    // Cancel: the order ends `canceled`, the command `applied`.
    let (status, body) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"cancel","command_id":c1}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["command"]["requested"], Value::Null);
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "canceled");
    assert_eq!(order["commands"][1]["state"], "applied", "{order}");
    assert_eq!(order["commands"].as_array().unwrap().len(), 2);

    // A terminal order refuses both, without forwarding.
    let before = lines_in(&log);
    for body in [
        json!({"op":"cancel","command_id":uuid(4)}),
        json!({"op":"modify","command_id":uuid(5),"price":"99.00"}),
    ] {
        let (status, err) = server.post(&order_url(ID_A), alice, &body);
        assert_eq!(
            (status, err["error"]["code"].as_str()),
            (409, Some("conflict")),
            "{body}"
        );
    }
    assert_eq!(lines_in(&log), before);
    // A market order cannot be modified (400, checked before the state), whatever its state.
    let (status, _) = server.submit_with(
        alice,
        "SIM-001",
        ID_B,
        json!({"order_type":"market","quantity":"1"}),
    );
    assert_eq!(status, 202);
    server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "filled");
    let (status, err) = server.post(
        &order_url(ID_B),
        alice,
        &json!({"op":"modify","command_id":uuid(6),"quantity":"2"}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (400, Some("invalid")),
        "{err}"
    );
    // submit, modify, cancel and the market submit: the refused modify added nothing.
    assert_eq!(lines_in(&log), 4);
}

#[test]
fn a_modify_into_the_market_is_rejected_and_the_order_keeps_working() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let alice = "dev-alice";
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"stop","quantity":"1","trigger_price":"101.00"}),
    );
    assert_eq!(status, 202, "{body}");
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    let (status, body) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"modify","command_id":uuid(1),"trigger_price":"100.25"}),
    );
    assert_eq!(status, 202, "{body}");
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| {
        o["commands"][0]["state"] == "rejected"
    });
    let reason = order["commands"][0]["reason"].as_str().unwrap();
    assert!(reason.contains("was in the market"), "{reason}");
    assert_eq!(order["state"], "accepted");
    assert_eq!(order["trigger_price"], "101.00");
    assert_eq!(order["reason"], Value::Null, "the order carries no reason");
    // A rejected command settles the slot: another modify is accepted by the Gateway.
    let (status, _) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"modify","command_id":uuid(2),"trigger_price":"101.25"}),
    );
    assert_eq!(status, 202);
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| {
        o["commands"][1]["state"] == "applied"
    });
    assert_eq!(order["trigger_price"], "101.25");
}

fn stub_event(
    kind: OrderEventKind,
    status: OrderStatus,
    order: &str,
    cause: Option<&str>,
) -> EngineMessage {
    EngineMessage::OrderEvent {
        event: kind,
        status,
        command_id: order.into(),
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        client_order_id: "O-1".into(),
        venue_order_id: Some("SIM1-1".into()),
        last_px: None,
        last_qty: None,
        trade_id: None,
        position_id: None,
        closes_position: None,
        filled_qty: None,
        leaves_qty: None,
        avg_px: None,
        reason: None,
        cause_command_id: cause.map(str::to_owned),
        quantity: None,
        price: None,
        trigger_price: None,
        custody: Custody::Venue,
        ts_event: 1_765_000_000_000_000_000,
        ts_init: 1_765_000_000_000_000_000,
    }
}

fn stub_server(dir: &Path) -> (Server, Stub, UnixListener) {
    let socket = dir.join("stub.sock");
    let (listener, stubs) = Stub::start(&socket);
    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    let stub = stubs.recv_timeout(Duration::from_secs(10)).unwrap();
    (server, stub, listener)
}

/// An order the stub engine accepted.
fn stub_accepted(server: &Server, stub: &mut Stub, id: &str) {
    let (status, body) = server.submit("dev-alice", "SIM-001", id, "99.75");
    assert_eq!(status, 202, "{body}");
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    stub.send(&stub_event(
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        id,
        None,
    ));
    server.wait_order("dev-alice", "SIM-001", id, |o| o["state"] == "accepted");
}

#[test]
fn commands_in_flight_refuse_a_second_one_of_the_same_kind_and_an_unanswered_one_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    stub_accepted(&server, &mut stub, ID_A);
    let (c1, c2, m1, m2) = (uuid(1), uuid(2), uuid(3), uuid(4));
    let cancel = |id: &str| json!({"op":"cancel","command_id":id});
    let modify = |id: &str| json!({"op":"modify","command_id":id,"price":"99.50"});

    let started = Instant::now();
    let (status, _) = server.post(&order_url(ID_A), alice, &cancel(&c1));
    assert_eq!(status, 202);
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        (sent["type"].clone(), sent["order_command_id"].clone()),
        (json!("cancel_order"), json!(ID_A))
    );
    // A second cancel while the first is forwarded: 409, not forwarded. A modify is another operation.
    let (status, err) = server.post(&order_url(ID_A), alice, &cancel(&c2));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    let (status, _) = server.post(&order_url(ID_A), alice, &modify(&m1));
    assert_eq!(status, 202);
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["type"], "modify_order");
    stub.send(&EngineMessage::CommandReceived {
        command_id: m1.clone(),
        client_order_id: "O-1".into(),
        duplicate: false,
    });
    server.wait_order(alice, "SIM-001", ID_A, |o| {
        o["commands"][1]["state"] == "received"
    });
    let (status, err) = server.post(&order_url(ID_A), alice, &modify(&m2));
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert!(
        stub.commands.try_recv().is_err(),
        "the refused commands were not forwarded"
    );

    // No answer within 3 s: both commands are unknown and the order keeps its last authoritative state.
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| {
        o["commands"][0]["state"] == "unknown" && o["commands"][1]["state"] == "unknown"
    });
    assert!(started.elapsed() >= Duration::from_secs(3));
    assert_eq!(order["state"], "accepted");
    assert_eq!(order["unknown_reason"], Value::Null);
    for c in order["commands"].as_array().unwrap() {
        assert_eq!(c["unknown_reason"], "deadline_expired");
        assert_eq!(c["late"], false);
    }
    // Nothing was resent; an unknown cancel does not block a new one.
    assert!(stub.commands.try_recv().is_err());
    let (status, _) = server.post(&order_url(ID_A), alice, &cancel(&c2));
    assert_eq!(status, 202);
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();

    // A late authoritative answer settles the command and marks it late; the order follows the event.
    stub.send(&stub_event(
        OrderEventKind::Canceled,
        OrderStatus::Canceled,
        ID_A,
        Some(&c1),
    ));
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "canceled");
    assert_eq!(order["commands"][0]["state"], "applied");
    assert_eq!(order["commands"][0]["late"], true);
    // The cancel c2 (still open) and the modify m1 (unknown) cannot be told apart from "no effect": the order
    // reached a terminal state, so both are superseded.
    assert_eq!(order["commands"][2]["state"], "superseded", "{order}");
    assert_eq!(order["commands"][1]["state"], "superseded", "{order}");
}

#[test]
fn a_cancel_of_an_unknown_order_is_forwarded_and_a_modify_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    let (status, _) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(status, 202);
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "unknown");
    let (status, err) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"modify","command_id":uuid(1),"price":"99.50"}),
    );
    assert_eq!(
        (status, err["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert!(stub.commands.try_recv().is_err());
    let (status, body) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"cancel","command_id":uuid(2)}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["state"], "unknown");
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["type"], "cancel_order");
}

#[test]
fn losing_the_engine_makes_an_open_command_unknown_and_the_order_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    stub_accepted(&server, &mut stub, ID_A);
    let (status, _) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"cancel","command_id":uuid(1)}),
    );
    assert_eq!(status, 202);
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "unknown");
    assert_eq!(order["unknown_reason"], "engine_link_lost");
    let command = &order["commands"][0];
    assert_eq!(command["state"], "unknown");
    assert_eq!(command["unknown_reason"], "engine_link_lost");
}

// ---- positions (gateway-v1 T4: S8) ----

const POSITIONS: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/positions";

/// A market order on `account` for `symbol`; `side` is `buy` or `sell`.
fn market(
    server: &Server,
    token: &str,
    account: &str,
    symbol: &str,
    side: &str,
    quantity: &str,
    id: &str,
) {
    let path = format!("/v1/ns/adapter/sim/TickBrew/sim/{account}/orders");
    let (status, body) = server.post(
        &path,
        token,
        &json!({"op":"submit","command_id":id,"instrument":format!("cfd/{symbol}"),"side":side,
                "order_type":"market","quantity":quantity}),
    );
    assert_eq!(status, 202, "{body}");
}

/// Polls `path` until `pred` holds for its `positions`.
fn wait_positions(
    server: &Server,
    path: &str,
    token: &str,
    pred: impl Fn(&[Value]) -> bool,
) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, body) = server.get(path, Some(token));
        if let Some(list) = body["positions"].as_array()
            && pred(list)
        {
            return list.clone();
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for positions: {body}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Next `position_update` whose position satisfies `pred`.
fn next_position_update(ws: &mut Ws, pred: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let v = ws.next_of_type("position_update", left.max(Duration::from_millis(1)));
        if pred(&v["position"]) {
            return v["position"].clone();
        }
    }
}

/// S6: a Gateway that lost its engine says so for every account, also a simulated one, which has no venue link.
#[cfg(target_os = "linux")]
#[test]
fn a_killed_engine_makes_the_link_of_a_simulated_account_unknown() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (alice, bob) = ("dev-alice", "dev-bob");
    let account = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
    let path = "adapter:/sim/TickBrew/sim/SIM-001";
    let link = format!("{account}/link");
    let unix_ns = || {
        u64::try_from(
            std::time::UNIX_EPOCH
                .elapsed()
                .expect("clock after 1970")
                .as_nanos(),
        )
        .unwrap()
    };
    assert_eq!(server.get(&link, Some(alice)).0, 404);
    let mut early = server.ws(&link, alice);

    let before = unix_ns();
    kill_engine_of(&server);
    let message = early.next_of_type("link", Duration::from_secs(5));
    let after = unix_ns();
    let ts = message["ts_event"].as_u64().unwrap();
    assert!((before..=after).contains(&ts), "time of the loss: {ts}");
    let told = json!({"type":"link","path":path,"state":"unknown","connected":false,"ts_event":ts});
    assert_eq!(message, told);

    assert_eq!(
        server.get(&link, Some(alice)),
        (
            200,
            json!({"path":path,"state":"unknown","connected":false,"ts_event":ts})
        )
    );
    let mut late = server.ws(&link, alice);
    assert_eq!(late.next_of_type("link", Duration::from_secs(5)), told);
    let lost = json!({"state":"unknown","connected":false,"ts_event":ts});
    for below in ["", "/orders", "/positions", "/raw_positions"] {
        let (status, body) = server.get(&format!("{account}{below}"), Some(alice));
        assert_eq!((status, &body["link"]), (200, &lost), "{below}: {body}");
    }
    assert_eq!(server.get(&link, Some(bob)).0, 403);

    let cli = cli_run(server.addr, alice, &["read", &format!("{path}/link")]);
    assert_eq!(cli.status.code(), Some(0), "{cli:?}");
    assert!(cli.stderr.is_empty(), "{cli:?}");
    assert_eq!(
        one_json_line(&cli.stdout, "stdout"),
        json!({"path":path,"state":"unknown","connected":false,"ts_event":ts})
    );
}

#[test]
fn a_simulated_account_has_no_venue_link() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (alice, bob) = ("dev-alice", "dev-bob");
    let link = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";
    let balance = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/balance";

    let (status, body) = server.get(link, Some(alice));
    assert_eq!(
        (status, &body["error"]["code"], &body["error"]["message"]),
        (404, &json!("not_found"), &json!("no link reported yet")),
        "{body}"
    );
    assert_eq!(
        server.get(POSITIONS, Some(alice)),
        (200, json!({"positions": []}))
    );

    // Bob has no right on SIM-001: the refusal is the one of `balance`, which only names the other path.
    let as_link =
        |(status, body): (u16, Value)| (status, body.to_string().replace("/balance", "/link"));
    let refused = server.get(link, Some(bob));
    assert_eq!(refused.0, 403);
    assert_eq!(as_link(refused), as_link(server.get(balance, Some(bob))));
    assert_eq!(http_status(&Ws::open(server.addr, link, bob)), Some(403));

    let submit = "{\"op\":\"submit\"}";
    for token in [alice, bob] {
        assert_eq!(
            as_link(http(server.addr, "POST", link, Some(token), Some(submit))),
            as_link(http(
                server.addr,
                "POST",
                balance,
                Some(token),
                Some(submit)
            )),
        );
    }
}

#[test]
fn positions_are_read_and_watched_after_fills_and_need_the_read_right() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let (alice, bob) = ("dev-alice", "dev-bob");

    assert_eq!(
        server.get(POSITIONS, Some(alice)),
        (200, json!({"positions": []}))
    );
    // Rights as for orders: bob has none on SIM-001, an unknown account is the same 403, no token is 401.
    for path in [
        POSITIONS,
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-009/positions",
    ] {
        let (status, body) = server.get(path, Some(bob));
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (403, Some("forbidden")),
            "{path}"
        );
        assert_eq!(http_status(&Ws::open(server.addr, path, bob)), Some(403));
    }
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-009/positions",
                Some(alice)
            )
            .0,
        403
    );
    assert_eq!(server.get(POSITIONS, None).0, 401);
    assert_eq!(
        http(
            server.addr,
            "POST",
            POSITIONS,
            Some(alice),
            Some("{\"op\":\"submit\"}")
        )
        .0,
        400,
        "positions are not executable"
    );

    let mut watch = server.ws(POSITIONS, alice);
    let snapshot = watch.next_of_type("snapshot", Duration::from_secs(10));
    assert_eq!(snapshot, json!({"type": "snapshot", "positions": []}));

    market(&server, alice, "SIM-001", "SYN", "buy", "4", ID_A);
    let opened = next_position_update(&mut watch, |p| p["quantity"] == "4");
    assert_eq!(opened["state"], "open");
    assert_eq!(opened["side"], "long");
    market(&server, alice, "SIM-001", "SYN", "buy", "2", ID_B);
    let changed = next_position_update(&mut watch, |p| p["quantity"] == "6");
    assert_eq!(changed["position_id"], opened["position_id"]);
    assert_eq!(changed["ts_opened"], opened["ts_opened"]);
    assert_eq!(changed["state"], "open");

    // The fills carry the position's id.
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "filled");
    assert_eq!(order["fills"][0]["position_id"], opened["position_id"]);

    market(&server, alice, "SIM-001", "SYN", "sell", "6", ID_C);
    let closed = next_position_update(&mut watch, |p| p["state"] == "closed");
    let list = wait_positions(&server, POSITIONS, alice, |l| {
        l.len() == 1 && l[0]["state"] == "closed"
    });
    assert_eq!(list[0], closed, "read and watch show the same position");
    let position = &list[0];
    assert_eq!(
        (
            position["position_id"].clone(),
            position["path"].clone(),
            position["symbol"].clone(),
            position["side"].clone(),
            position["quantity"].clone(),
            position["avg_px_open"].clone(),
            position["avg_px_close"].clone(),
            position["realized_pnl"].clone(),
            position["currency"].clone(),
        ),
        (
            opened["position_id"].clone(),
            json!("adapter:/sim/TickBrew/sim/SIM-001"),
            json!("SYN"),
            json!("flat"),
            json!("0"),
            json!("100.25"),
            json!("100"),
            json!("-1.50"),
            json!("USD"),
        )
    );
    assert!(position["ts_opened"].is_u64() && position["ts_closed"].is_u64());
    assert!(position["ts_event"].as_u64() >= position["ts_opened"].as_u64());
    assert_eq!(position["owner"], "tickbrew");
    assert_eq!(position["venue_avg_px_open"], Value::Null);
    let mut keys: Vec<_> = position.as_object().unwrap().keys().cloned().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "avg_px_close",
            "avg_px_open",
            "currency",
            "owner",
            "path",
            "position_id",
            "quantity",
            "realized_pnl",
            "side",
            "state",
            "symbol",
            "ts_closed",
            "ts_event",
            "ts_opened",
            "venue_avg_px_open"
        ]
    );

    // A grantee with `read` sees the same list.
    let (status, _) = server.post(
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
        alice,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    assert_eq!(
        server.get(POSITIONS, Some(bob)),
        (200, json!({"positions": list}))
    );
}

#[test]
fn a_netting_position_that_closes_and_opens_again_is_two_records_of_the_same_id() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let alice = "dev-alice";
    let mut watch = server.ws(POSITIONS, alice);
    watch.next_of_type("snapshot", Duration::from_secs(10));

    market(&server, alice, "SIM-001", "SYN", "buy", "4", ID_A);
    let first = next_position_update(&mut watch, |p| p["quantity"] == "4");
    market(&server, alice, "SIM-001", "SYN", "sell", "4", ID_B);
    let closed = next_position_update(&mut watch, |p| p["state"] == "closed");
    assert_eq!(closed["position_id"], first["position_id"]);
    assert_eq!(closed["ts_opened"], first["ts_opened"]);
    market(&server, alice, "SIM-001", "SYN", "buy", "3", ID_C);
    let second = next_position_update(&mut watch, |p| p["quantity"] == "3");
    // Netting keeps one position_id for the instrument; the new cycle is a new record.
    assert_eq!(second["position_id"], first["position_id"]);
    assert_ne!(second["ts_opened"], first["ts_opened"]);
    assert_eq!(second["state"], "open");

    let list = wait_positions(&server, POSITIONS, alice, |l| l.len() == 2);
    assert_eq!(list, [closed.clone(), second.clone()], "opening order");
    assert_eq!(
        (
            &list[0]["state"],
            &list[0]["realized_pnl"],
            &list[0]["quantity"]
        ),
        (&json!("closed"), &json!("-1.00"), &json!("0"))
    );
    assert_eq!(list[1]["ts_closed"], Value::Null);
}

#[test]
fn a_hedging_account_from_the_config_shows_a_position_per_opening_fill() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(&config, CONFIG_FILE).unwrap();
    let server = Server::start_in(dir, &["--config".into(), config.to_str().unwrap().into()]);
    let (carol, dan) = ("tok-carol", "tok-dan");
    // ACC-1 is hedging: two buys, two positions. ACC-2 is netting: two buys, one position.
    market(&server, carol, "ACC-1", "AAA", "buy", "5", ID_A);
    market(&server, carol, "ACC-1", "AAA", "buy", "5", ID_B);
    market(&server, dan, "ACC-2", "AAA", "buy", "5", ID_C);
    market(&server, dan, "ACC-2", "AAA", "buy", "5", ID_D);
    let hedged = wait_positions(
        &server,
        "/v1/ns/adapter/sim/TickBrew/sim/ACC-1/positions",
        carol,
        |l| l.len() == 2,
    );
    assert_ne!(
        hedged[0]["position_id"], hedged[1]["position_id"],
        "{hedged:?}"
    );
    for p in &hedged {
        assert_eq!(
            (
                p["path"].clone(),
                p["symbol"].clone(),
                p["state"].clone(),
                p["quantity"].clone()
            ),
            (
                json!("adapter:/sim/TickBrew/sim/ACC-1"),
                json!("AAA"),
                json!("open"),
                json!("5")
            )
        );
    }
    let netted = wait_positions(
        &server,
        "/v1/ns/adapter/sim/TickBrew/sim/ACC-2/positions",
        dan,
        |l| l.len() == 1 && l[0]["quantity"] == "10",
    );
    assert_eq!(netted[0]["path"], "adapter:/sim/TickBrew/sim/ACC-2");
    // Each account's positions are its own.
    assert_eq!(
        server
            .get("/v1/ns/adapter/sim/TickBrew/sim/ACC-1/positions", Some(dan))
            .0,
        403
    );
}

/// A `position_event` from the stub engine for `SIM-001` / `SYN`.
fn stub_position(event: PositionEventKind, position_id: &str, quantity: &str) -> EngineMessage {
    let closed = event == PositionEventKind::Closed;
    EngineMessage::PositionEvent {
        virtual_id: None,
        event,
        account: "SIM-001".into(),
        symbol: "SYN".into(),
        position_id: position_id.into(),
        owner: tickbrew_proto::Owner::Tickbrew,
        side: if closed {
            PositionSide::Flat
        } else {
            PositionSide::Long
        },
        quantity: quantity.into(),
        avg_px_open: "99.75".into(),
        venue_avg_px_open: None,
        avg_px_close: closed.then(|| "100.00".to_owned()),
        realized_pnl: "1.00".into(),
        currency: "USD".into(),
        ts_opened: 1_765_000_000_250_000_000,
        ts_closed: closed.then_some(1_765_000_001_000_000_000),
        ts_event: 1_765_000_001_000_000_000,
        ts_init: 1_765_000_001_000_000_000,
    }
}

#[test]
fn close_position_through_the_gateway_with_a_real_engine() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let alice = "dev-alice";
    let mut watch = server.ws(POSITIONS, alice);
    watch.next_of_type("snapshot", Duration::from_secs(10));
    market(&server, alice, "SIM-001", "SYN", "buy", "4", ID_A);
    let position = next_position_update(&mut watch, |p| p["state"] == "open");
    let position_id = position["position_id"].as_str().unwrap();
    let opening = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "filled");
    assert_eq!(opening.get("closes_position"), Some(&Value::Null));

    let path = format!("{POSITIONS}/{position_id}");
    let (status, body) = server.post(&path, alice, &json!({"op":"close","command_id":ID_B}));
    assert_eq!(status, 202, "{body}");
    let order = &body["order"];
    assert_eq!(order["command_id"], ID_B);
    assert_eq!(order["state"], "forwarded");
    assert_eq!(order["order_type"], "market");
    assert_eq!(order["symbol"], "SYN");
    assert_eq!(order["side"], "sell");
    assert_eq!(order["quantity"], "4");
    assert_eq!(order["closes_position"], position_id);
    assert_eq!(order["reduce_only"], true);

    let filled = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "filled");
    assert_eq!(filled["closes_position"], position_id);
    assert_eq!(filled["filled_quantity"], "4");
    assert_eq!(
        server.get(&order_url(ID_B), Some(alice)),
        (200, json!({"order":filled}))
    );
    let closed = next_position_update(&mut watch, |p| p["state"] == "closed");
    assert_eq!(closed["position_id"], position_id);
    assert_eq!(closed["quantity"], "0");
    assert_eq!(closed["ts_opened"], position["ts_opened"]);

    assert_eq!(
        server.post(
            &path,
            alice,
            &json!({"op":"close","command_id":ID_B.to_uppercase()})
        ),
        (200, json!({"order":filled}))
    );
    let (status, conflict) = server.post(&path, alice, &json!({"op":"close","command_id":ID_A}));
    assert_eq!(
        (status, conflict["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert!(
        conflict["error"]["message"]
            .as_str()
            .unwrap()
            .contains("command_id")
    );

    let (status, body) = server.post(&path, alice, &json!({"op":"close","command_id":ID_C}));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert_eq!(server.get(&order_url(ID_C), Some(alice)).0, 404);
    // A subsequent netting cycle reuses the position id and can be closed independently.
    market(&server, alice, "SIM-001", "SYN", "sell", "3", ID_C);
    let reopened = next_position_update(&mut watch, |p| p["state"] == "open");
    assert_eq!(reopened["position_id"], position_id);
    let (status, body) = server.post(&path, alice, &json!({"op":"close","command_id":ID_D}));
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["side"], "buy");
    assert_eq!(body["order"]["quantity"], "3");
    server.wait_order(alice, "SIM-001", ID_D, |o| o["state"] == "filled");
    let closed = next_position_update(&mut watch, |p| p["state"] == "closed");
    assert_eq!(closed["ts_opened"], reopened["ts_opened"]);
    // Neither the duplicate nor a refused reuse was forwarded to the engine;
    // the read of the unknown ID_C adds one read-only `query_command`.
    let logged: Vec<(String, String)> = std::fs::read_to_string(server.command_log())
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            (
                v["type"].as_str().unwrap().to_owned(),
                v["command_id"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    assert_eq!(
        logged,
        vec![
            ("submit_order".into(), ID_A.into()),
            ("close_position".into(), ID_B.into()),
            ("query_command".into(), ID_C.into()),
            ("submit_order".into(), ID_C.into()),
            ("close_position".into(), ID_D.into()),
        ]
    );
}

#[test]
fn close_position_checks_access_and_in_flight_orders_and_follows_engine_replies() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let (alice, bob) = ("dev-alice", "dev-bob");
    let path = format!("{POSITIONS}/P%2F1");
    let close = |id: &str| json!({"op":"close","command_id":id});
    let (status, body) = server.post(&path, alice, &close(ID_A));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (404, Some("not_found"))
    );
    stub.send(&stub_position(PositionEventKind::Opened, "P/1", "4"));
    wait_positions(&server, POSITIONS, alice, |l| l.len() == 1);
    assert_eq!(
        server
            .post(
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-001",
                alice,
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    let (status, body) = server.post(&path, bob, &close(ID_A));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (403, Some("forbidden"))
    );
    let (status, body) = server.post(&path.replace("SIM-001", "SIM-002"), bob, &close(ID_A));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (404, Some("not_found"))
    );
    assert!(stub.commands.try_recv().is_err());

    let (status, body) = server.post(&path, alice, &close(ID_A));
    assert_eq!(status, 202, "{body}");
    assert_eq!(
        unexpiring(stub.commands.recv_timeout(Duration::from_secs(5)).unwrap()),
        json!({"v":1,"type":"close_position","account":"SIM-001","position_id":"P/1","command_id":ID_A})
    );
    let mut watch = server.ws(&order_url(ID_A), alice);
    assert_eq!(
        watch.next_of_type("snapshot", Duration::from_secs(5))["order"],
        body["order"]
    );
    let assert_conflict = |stub: &mut Stub| {
        let (status, body) = server.post(&path, alice, &close(ID_B));
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (409, Some("conflict"))
        );
        let (status, body) = std::thread::scope(|scope| {
            let request = scope.spawn(|| server.get(&order_url(ID_B), Some(alice)));
            let query = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(query["type"], "query_command");
            assert_eq!(query["command_id"], ID_B);
            assert_eq!(query["account"], "SIM-001");
            stub.send(&EngineMessage::CommandStatus {
                command_id: ID_B.into(),
                account: "SIM-001".into(),
                state: CommandState::NotReceived,
                code: None,
                message: None,
            });
            request.join().unwrap()
        });
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (404, Some("not_received"))
        );
    };
    assert_conflict(&mut stub);
    assert_eq!(
        server.post(&path, alice, &close(&ID_A.to_uppercase())).0,
        200
    );
    let (status, body) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    stub.send(&EngineMessage::CommandReceived {
        command_id: ID_A.into(),
        client_order_id: "O-1".into(),
        duplicate: false,
    });
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "received");
    assert_eq!(
        watch.next_of_type("order_update", Duration::from_secs(5))["order"]["state"],
        "received"
    );
    assert_conflict(&mut stub);
    for (kind, status, state) in [
        (
            OrderEventKind::Submitted,
            OrderStatus::Submitted,
            "submitted",
        ),
        (OrderEventKind::Accepted, OrderStatus::Accepted, "accepted"),
    ] {
        stub.send(&stub_event(kind, status, ID_A, None));
        server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == state);
        assert_eq!(
            watch.next_of_type("order_update", Duration::from_secs(5))["order"]["state"],
            state
        );
        assert_conflict(&mut stub);
    }
    assert!(stub.commands.try_recv().is_err());
    stub.send(&stub_event(
        OrderEventKind::Rejected,
        OrderStatus::Rejected,
        ID_A,
        None,
    ));
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "rejected");

    let started = Instant::now();
    assert_eq!(server.post(&path, alice, &close(ID_B)).0, 202);
    assert_eq!(
        stub.commands.recv_timeout(Duration::from_secs(5)).unwrap()["command_id"],
        ID_B
    );
    let order = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "unknown");
    assert!(started.elapsed() >= Duration::from_secs(3));
    assert_eq!(order["unknown_reason"], "deadline_expired");
    assert_eq!(order["closes_position"], "P/1");
    stub.send(&EngineMessage::Error {
        command_id: Some(ID_B.into()),
        code: tickbrew_proto::ErrorCode::NotOwned,
        message: "external position".into(),
    });
    let order = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "refused");
    assert_eq!(order["reason"], "not_owned: external position");
    assert_eq!(order["late"], true);
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn close_position_partially_filled_blocks_a_second_command_but_allows_the_same_id() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    let path = format!("{POSITIONS}/P%2F1");
    let close = |id: &str| json!({"op":"close","command_id":id});
    stub.send(&stub_position(PositionEventKind::Opened, "P/1", "4"));
    wait_positions(&server, POSITIONS, alice, |l| l.len() == 1);
    let (status, body) = server.post(&path, alice, &close(ID_A));
    assert_eq!(status, 202, "{body}");
    assert_eq!(
        unexpiring(stub.commands.recv_timeout(Duration::from_secs(5)).unwrap()),
        json!({"v":1,"type":"close_position","account":"SIM-001","position_id":"P/1","command_id":ID_A})
    );
    let mut watch = server.ws(&order_url(ID_A), alice);
    assert_eq!(
        watch.next_of_type("snapshot", Duration::from_secs(5))["order"],
        body["order"]
    );
    stub.send(&stub_event(
        OrderEventKind::PartiallyFilled,
        OrderStatus::PartiallyFilled,
        ID_A,
        None,
    ));
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "partially_filled");
    assert_eq!(
        watch.next_of_type("order_update", Duration::from_secs(5))["order"],
        order
    );
    let (status, body) = server.post(&path, alice, &close(ID_B));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert_eq!(
        body["error"]["message"],
        "another close of this position is in flight"
    );
    let (status, body) = std::thread::scope(|scope| {
        let request = scope.spawn(|| server.get(&order_url(ID_B), Some(alice)));
        let query = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(query["type"], "query_command");
        assert_eq!(query["command_id"], ID_B);
        assert_eq!(query["account"], "SIM-001");
        stub.send(&EngineMessage::CommandStatus {
            command_id: ID_B.into(),
            account: "SIM-001".into(),
            state: CommandState::NotReceived,
            code: None,
            message: None,
        });
        request.join().unwrap()
    });
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (404, Some("not_received"))
    );
    let (status, body) = server.post(&path, alice, &close(ID_A));
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["order"], order);
    assert!(matches!(
        stub.commands.recv_timeout(Duration::from_millis(200)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
}

#[test]
fn the_latest_event_of_a_cycle_wins_in_opening_order_and_link_loss_makes_open_positions_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    for (event, id, qty) in [
        (PositionEventKind::Opened, "P-1", "4"),
        (PositionEventKind::Opened, "P-2", "1"),
        (PositionEventKind::Changed, "P-1", "6"),
        (PositionEventKind::Closed, "P-2", "0"),
        (PositionEventKind::Opened, "P-3", "2"),
    ] {
        stub.send(&stub_position(event, id, qty));
    }
    let list = wait_positions(&server, POSITIONS, alice, |l| {
        l.len() == 3 && l[0]["quantity"] == "6" && l[1]["state"] == "closed"
    });
    assert_eq!(
        list.iter()
            .map(|p| (
                p["position_id"].as_str().unwrap(),
                p["state"].as_str().unwrap(),
                p["quantity"].as_str().unwrap()
            ))
            .collect::<Vec<_>>(),
        [
            ("P-1", "open", "6"),
            ("P-2", "closed", "0"),
            ("P-3", "open", "2")
        ],
        "opening order, latest event per cycle"
    );
    assert_eq!(list[1]["avg_px_close"], "100.00");

    let mut watch = server.ws(POSITIONS, alice);
    let snapshot = watch.next_of_type("snapshot", Duration::from_secs(10));
    assert_eq!(snapshot["positions"], json!(list));

    // The engine goes away: open positions are unknown with the values the engine last reported; the closed
    // one is unchanged. Watchers hear about every change.
    stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
    let mut unknown = Vec::new();
    while unknown.len() < 2 {
        let p = next_position_update(&mut watch, |_| true);
        unknown.push(p);
    }
    unknown.sort_by_key(|p| p["position_id"].as_str().unwrap().to_owned());
    assert_eq!(
        unknown
            .iter()
            .map(|p| (
                p["position_id"].clone(),
                p["state"].clone(),
                p["quantity"].clone()
            ))
            .collect::<Vec<_>>(),
        [
            (json!("P-1"), json!("unknown"), json!("6")),
            (json!("P-3"), json!("unknown"), json!("2"))
        ]
    );
    let after = wait_positions(&server, POSITIONS, alice, |l| l[0]["state"] == "unknown");
    assert_eq!(
        after
            .iter()
            .map(|p| p["state"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["unknown", "closed", "unknown"]
    );
    assert_eq!(after[1], list[1], "a closed position is unchanged");
}

// ---- stop moved or placed into the market (gateway-v1 T6: S12) ----

const STOP_CONFIG: &str = r#"{
  "users":[
    {"name":"carol","token":"tok-carol",
     "settings":{"stop_in_market":"market","accounts":{"ACC-1":{"stop_in_market":"reject"}}}},
    {"name":"dan","token":"tok-dan"}],
  "accounts":[
    {"id":"ACC-1","owner":"carol","currency":"USD","starting_balance":"1000000"},
    {"id":"ACC-2","owner":"carol","currency":"USD","starting_balance":"1000000"},
    {"id":"ACC-3","owner":"dan","currency":"USD","starting_balance":"1000000"}],
  "instruments":[
    {"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}]}"#;

fn orders_path(account: &str) -> String {
    format!("/v1/ns/adapter/sim/TickBrew/sim/{account}/orders")
}

/// A buy stop whose trigger (100.25) is in the market at the script's constant 100.00 bid / 100.25 ask.
fn in_market_stop(
    server: &Server,
    token: &str,
    account: &str,
    id: &str,
    extra: Value,
) -> (u16, Value) {
    let mut fields = json!({"order_type":"stop","quantity":"2","trigger_price":"100.25"});
    fields
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    server.submit_with(token, account, id, fields)
}

#[test]
fn stop_in_market_resolves_request_then_account_then_global_then_reject() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(STOP_CONFIG, &"100.00\n".repeat(4000));
    let (carol, dan) = ("tok-carol", "tok-dan");
    // (token, account, request field, resolved value, is the stop converted)
    let cases = [
        (carol, "ACC-1", None, "reject", false), // the account override wins over the global choice
        (carol, "ACC-1", Some("market"), "market", true), // the request wins over the override
        (carol, "ACC-2", None, "market", true),  // no override: the user's global choice
        (carol, "ACC-2", Some("reject"), "reject", false), // the request wins over the global choice
        (dan, "ACC-3", None, "reject", false),             // no settings at all: reject
        (dan, "ACC-3", Some("market"), "market", true),
    ];
    let ids = [
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11",
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12",
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b13",
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b14",
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b15",
        "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b16",
    ];
    for ((token, account, field, resolved, converted), id) in cases.into_iter().zip(ids) {
        let extra = field.map_or(json!({}), |f| json!({"stop_in_market": f}));
        let (status, body) = in_market_stop(&server, token, account, id, extra);
        assert_eq!(status, 202, "{body}");
        assert_eq!(
            body["order"]["stop_in_market"], resolved,
            "{account} {field:?}: {body}"
        );
        let stop = server.wait_order(token, account, id, |o| o["state"] == "rejected");
        assert_eq!(stop["stop_in_market"], resolved);
        if converted {
            let stop = server.wait_order(token, account, id, |o| !o["converted_to"].is_null());
            assert_eq!(stop["converted_to"], format!("{id}.m"));
        } else {
            std::thread::sleep(Duration::from_millis(800));
            let (_, list) = server.get(&orders_path(account), Some(token));
            let stop = list["orders"]
                .as_array()
                .unwrap()
                .iter()
                .find(|o| o["command_id"] == id)
                .unwrap();
            assert!(stop["converted_to"].is_null(), "{stop}");
            assert!(
                list["orders"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|o| o["command_id"] != format!("{id}.m")),
                "{list}"
            );
        }
    }
    // The request field is validated: only "reject" and "market".
    for bad in [
        json!("convert"),
        json!("Market"),
        json!(true),
        json!(1),
        json!(""),
    ] {
        let (status, body) = in_market_stop(
            &server,
            carol,
            "ACC-2",
            "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b17",
            json!({"stop_in_market": bad}),
        );
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{bad}: {body}"
        );
    }
    // A user's settings never reach another user's orders, and no refusal created an order.
    let (_, list) = server.get(&orders_path("ACC-3"), Some(dan));
    assert_eq!(
        list["orders"].as_array().unwrap().len(),
        3,
        "dan's two stops and the one market order: {list}"
    );
}

/// The market order a conversion creates gets the same 3 s deadline as a submit, counted from its creation: an
/// engine that never says anything about it leaves it `unknown` (`deadline_expired`), and a late event resolves it.
#[test]
fn the_market_order_of_a_conversion_becomes_unknown_after_the_deadline_and_a_late_event_resolves_it()
 {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    let (status, body) = in_market_stop(
        &server,
        alice,
        "SIM-001",
        ID_A,
        json!({"stop_in_market":"market"}),
    );
    assert_eq!(status, 202, "{body}");
    stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    stub.send(&EngineMessage::CommandReceived {
        command_id: ID_A.into(),
        client_order_id: "O-1".into(),
        duplicate: false,
    });
    let mut rejected = stub_event(OrderEventKind::Rejected, OrderStatus::Rejected, ID_A, None);
    if let EngineMessage::OrderEvent { reason, .. } = &mut rejected {
        *reason = Some("STOP_MARKET BUY order stop px of 100.25 was in the market".into());
    }
    stub.send(&rejected);
    let market_id = format!("{ID_A}.m");
    let created = Instant::now();
    stub.send(&EngineMessage::Conversion {
        stage: ConversionStage::Started,
        account: "SIM-001".into(),
        order_command_id: ID_A.into(),
        cause_command_id: ID_A.into(),
        market_command_id: market_id.clone(),
        route: ConversionRoute::Direct,
        quantity: Some("2".into()),
        reduce_only: Some(false),
        reason: None,
    });
    let market = server.wait_order(alice, "SIM-001", &market_id, |_| true);
    assert_eq!(market["state"], "received", "{market}");
    // The engine says nothing more about it: unknown after the deadline, not before.
    let market = server.wait_order(alice, "SIM-001", &market_id, |o| o["state"] == "unknown");
    assert!(
        created.elapsed() >= Duration::from_secs(3),
        "{:?}",
        created.elapsed()
    );
    assert_eq!(market["unknown_reason"], "deadline_expired");
    assert_eq!(market["late"], false);
    // Nothing was resent, and the stop is not touched.
    assert!(stub.commands.try_recv().is_err());
    let stop = server.wait_order(alice, "SIM-001", ID_A, |_| true);
    assert_eq!(stop["state"], "rejected");
    assert_eq!(stop["converted_to"], market_id);
    // A late authoritative event resolves it and marks it late.
    stub.send(&stub_event(
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        &market_id,
        None,
    ));
    let market = server.wait_order(alice, "SIM-001", &market_id, |o| o["state"] == "accepted");
    assert_eq!(market["late"], true);
}

#[test]
fn a_converted_submit_creates_the_market_order_at_dot_m_and_both_orders_are_watched() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(STOP_CONFIG, &"100.00\n".repeat(4000));
    let carol = "tok-carol";
    let mut ws = server.ws(&orders_path("ACC-2"), carol);
    ws.next_of_type("snapshot", Duration::from_secs(10));
    let (status, _) = in_market_stop(&server, carol, "ACC-2", ID_A, json!({}));
    assert_eq!(status, 202);
    let market_id = format!("{ID_A}.m");
    let stop = server.wait_order(carol, "ACC-2", ID_A, |o| !o["converted_to"].is_null());
    assert_eq!(
        stop["state"], "rejected",
        "NautilusTrader's answer stays: {stop}"
    );
    assert!(
        stop["reason"]
            .as_str()
            .unwrap()
            .contains("was in the market"),
        "{stop}"
    );
    assert_eq!(stop["converted_to"], market_id);
    assert!(stop["converted_from"].is_null());
    let market = server.wait_order(carol, "ACC-2", &market_id, |o| o["state"] == "filled");
    assert_eq!(
        (
            market["converted_from"].clone(),
            market["converted_to"].clone(),
            market["order_type"].clone(),
            market["side"].clone(),
            market["symbol"].clone(),
            market["quantity"].clone(),
            market["reduce_only"].clone()
        ),
        (
            json!(ID_A),
            Value::Null,
            json!("market"),
            json!("buy"),
            json!("SYN"),
            json!("2"),
            json!(false)
        ),
        "{market}"
    );
    let states = states_of(&market);
    assert_eq!(states[0], "received", "{states:?}");
    assert_eq!(states.last().unwrap(), "filled");
    assert!(!market["fills"].as_array().unwrap().is_empty());
    assert_eq!(market["fills"][0]["price"], "100.25");
    // Readable by its own path, and in the order list after the stop.
    let (status, single) = server.get(
        &format!("{}/{market_id}", orders_path("ACC-2")),
        Some(carol),
    );
    assert_eq!(
        (status, &single["order"]["command_id"]),
        (200, &json!(market_id))
    );
    let (_, list) = server.get(&orders_path("ACC-2"), Some(carol));
    let ids: Vec<_> = list["orders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["command_id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, [ID_A.to_owned(), market_id.clone()]);
    // The watcher saw updates for both orders: the stop linked to the market order, and the market order's states.
    let mut seen_stop_link = false;
    let mut market_states = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline && market_states.last().map(String::as_str) != Some("filled") {
        if let Frame::Json(v) = ws.next(Duration::from_millis(500))
            && v["type"] == "order_update"
        {
            let o = &v["order"];
            if o["command_id"] == ID_A && o["converted_to"] == market_id {
                seen_stop_link = true;
            }
            if o["command_id"] == market_id {
                market_states.push(o["state"].as_str().unwrap().to_owned());
            }
        }
    }
    assert!(
        seen_stop_link,
        "no order_update linked the stop to its market order"
    );
    assert_eq!(market_states.first().map(String::as_str), Some("received"));
    assert_eq!(market_states.last().map(String::as_str), Some("filled"));
    // The `.m` id is no client command id: a `command_id` must be a UUID, and the market order is terminal.
    let (status, body) = server.post(
        &orders_path("ACC-2"),
        carol,
        &json!({"op":"submit","command_id":market_id,"instrument":"cfd/SYN","side":"buy","order_type":"market","quantity":"1"}),
    );
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (400, Some("invalid")),
        "{body}"
    );
    let (status, body) = server.post(
        &format!("{}/{market_id}", orders_path("ACC-2")),
        carol,
        &json!({"op":"cancel","command_id":ID_B}),
    );
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (409, Some("conflict")),
        "{body}"
    );
    let (status, body) = server.post(
        &format!("{}/{market_id}", orders_path("ACC-2")),
        carol,
        &json!({"op":"modify","command_id":ID_C,"quantity":"1"}),
    );
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (400, Some("invalid")),
        "{body}"
    );
    // Another account never sees it.
    assert_eq!(
        server
            .get(
                &format!("{}/{market_id}", orders_path("ACC-1")),
                Some(carol)
            )
            .0,
        404
    );
}

/// Waits until the command `command_id` of `order` satisfies `pred`; returns the order.
fn wait_command(
    server: &Server,
    token: &str,
    account: &str,
    order: &str,
    command_id: &str,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    server.wait_order(token, account, order, |o| {
        o["commands"]
            .as_array()
            .and_then(|c| c.iter().find(|c| c["command_id"] == command_id))
            .is_some_and(&pred)
    })
}

fn command_of<'a>(order: &'a Value, command_id: &str) -> &'a Value {
    order["commands"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["command_id"] == command_id)
        .unwrap()
}

#[test]
fn a_converted_modify_ends_converted_and_a_pure_exit_goes_together_with_a_reduce_only_market_order()
{
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(STOP_CONFIG, &"100.00\n".repeat(4000));
    let carol = "tok-carol";
    // Long 4 on ACC-2, then a resting sell stop of 4 at 99.00.
    let (status, body) = server.submit_with(
        carol,
        "ACC-2",
        ID_A,
        json!({"order_type":"market","quantity":"4"}),
    );
    assert_eq!(status, 202, "{body}");
    server.wait_order(carol, "ACC-2", ID_A, |o| o["state"] == "filled");
    let (status, body) = server.submit_with(
        carol,
        "ACC-2",
        ID_B,
        json!({"side":"sell","order_type":"stop","quantity":"4","trigger_price":"99.00"}),
    );
    assert_eq!(status, 202, "{body}");
    server.wait_order(carol, "ACC-2", ID_B, |o| o["state"] == "accepted");
    // Modify the trigger into the market (the bid is 100.00); ACC-2 falls back to carol's global `market`.
    let path = format!("{}/{ID_B}", orders_path("ACC-2"));
    let (status, body) = server.post(
        &path,
        carol,
        &json!({"op":"modify","command_id":ID_C,"trigger_price":"100.00"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(
        body["command"]["requested"]["stop_in_market"], "market",
        "{body}"
    );
    let stop = wait_command(&server, carol, "ACC-2", ID_B, ID_C, |c| {
        c["state"] == "converted"
    });
    let command = command_of(&stop, ID_C);
    assert_eq!(command["reason"], Value::Null);
    let history: Vec<_> = states_of(command);
    assert_eq!(
        history,
        ["forwarded", "received", "rejected", "converted"],
        "{command}"
    );
    assert!(
        command["history"][2]["state"] == "rejected",
        "NautilusTrader's refusal came first: {command}"
    );
    assert_eq!(
        command["requested"],
        json!({"quantity":null,"price":null,"trigger_price":"100.00","stop_in_market":"market"})
    );
    let market_id = format!("{ID_B}.m");
    let stop = server.wait_order(carol, "ACC-2", ID_B, |o| {
        o["state"] == "canceled" && o["converted_to"] == market_id
    });
    assert_eq!(stop["converted_to"], market_id);
    assert_eq!(
        stop["quantity"], "4",
        "the stop itself never changed: {stop}"
    );
    let market = server.wait_order(carol, "ACC-2", &market_id, |o| o["state"] == "filled");
    assert_eq!(
        (
            market["reduce_only"].clone(),
            market["converted_from"].clone(),
            market["quantity"].clone(),
            market["side"].clone()
        ),
        (json!(true), json!(ID_B), json!("4"), json!("sell")),
        "{market}"
    );
    assert_eq!(market["fills"][0]["price"], "100.00");
    // The position closed flat and never went short.
    let (_, positions) = server.get(
        "/v1/ns/adapter/sim/TickBrew/sim/ACC-2/positions",
        Some(carol),
    );
    let positions = positions["positions"].as_array().unwrap();
    assert_eq!(positions.len(), 1, "{positions:?}");
    assert_eq!(
        (
            positions[0]["state"].clone(),
            positions[0]["side"].clone(),
            positions[0]["quantity"].clone()
        ),
        (json!("closed"), json!("flat"), json!("0"))
    );
}

#[test]
fn a_converted_modify_of_a_stop_larger_than_the_position_cancels_first() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::configured(STOP_CONFIG, &"100.00\n".repeat(4000));
    let carol = "tok-carol";
    // Flat: an entry stop is not a pure exit; the request asks for `market` explicitly on ACC-1 (override reject).
    let (status, body) = server.submit_with(
        carol,
        "ACC-1",
        ID_A,
        json!({"order_type":"stop","quantity":"3","trigger_price":"101.00"}),
    );
    assert_eq!(status, 202, "{body}");
    server.wait_order(carol, "ACC-1", ID_A, |o| o["state"] == "accepted");
    let path = format!("{}/{ID_A}", orders_path("ACC-1"));
    // Without a request field the account's `reject` applies: only modify_rejected.
    let (status, body) = server.post(
        &path,
        carol,
        &json!({"op":"modify","command_id":ID_B,"trigger_price":"100.25"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["command"]["requested"]["stop_in_market"], "reject");
    let stop = wait_command(&server, carol, "ACC-1", ID_A, ID_B, |c| {
        c["state"] == "rejected"
    });
    std::thread::sleep(Duration::from_millis(800));
    let (_, single) = server.get(&path, Some(carol));
    assert_eq!(
        command_of(&single["order"], ID_B)["state"],
        "rejected",
        "{stop}"
    );
    assert!(single["order"]["converted_to"].is_null());
    // With `market` on the request: canceled first, then a market order for what was left.
    let (status, body) = server.post(
        &path,
        carol,
        &json!({"op":"modify","command_id":ID_C,"trigger_price":"100.25","stop_in_market":"market"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["command"]["requested"]["stop_in_market"], "market");
    let market_id = format!("{ID_A}.m");
    let stop = server.wait_order(carol, "ACC-1", ID_A, |o| {
        o["state"] == "canceled" && o["converted_to"] == market_id
    });
    let command = command_of(&stop, ID_C);
    assert_eq!(command["state"], "converted", "{command}");
    assert_eq!(command["reason"], Value::Null);
    let market = server.wait_order(carol, "ACC-1", &market_id, |o| o["state"] == "filled");
    assert_eq!(
        (
            market["reduce_only"].clone(),
            market["quantity"].clone(),
            market["converted_from"].clone()
        ),
        (json!(false), json!("3"), json!(ID_A)),
        "{market}"
    );
}

#[test]
fn settings_with_unknown_keys_values_or_accounts_stop_serve_before_an_engine_is_spawned() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let good = STOP_CONFIG;
    assert!(good.contains(r#""stop_in_market":"market""#));
    let bad_configs = [
        good.replace(
            r#""stop_in_market":"market","accounts""#,
            r#""stop_in_market":"convert","accounts""#,
        ),
        good.replace(
            r#""stop_in_market":"market","accounts""#,
            r#""stop_in_markets":"market","accounts""#,
        ),
        good.replace(
            r#""ACC-1":{"stop_in_market":"reject"}"#,
            r#""ACC-9":{"stop_in_market":"reject"}"#,
        ),
        good.replace(
            r#"{"stop_in_market":"reject"}"#,
            r#"{"stop_in_market":"nope"}"#,
        ),
        good.replace(r#"{"stop_in_market":"reject"}"#, r#"{"extra":"reject"}"#),
    ];
    for bad in bad_configs {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("gateway.json");
        std::fs::write(&config, &bad).unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .args(["serve", "--listen", "127.0.0.1:0", "--config"])
            .arg(&config)
            .arg("--runtime-dir")
            .arg(dir.path().join("rt"))
            .arg("--state-dir")
            .arg(dir.path().join("rt").join("state"))
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(!out.status.success(), "accepted: {bad}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.starts_with("tickbrew serve:") && stderr.contains("gateway.json")
                || stderr.contains("settings"),
            "{stderr}"
        );
        assert!(
            !dir.path().join("rt/engine-config.json").exists(),
            "no engine config was written"
        );
    }
}

// ---- local custody through the Gateway (phase 1, T5: S6) ----

/// An engine event with the custody it reports.
fn stub_custody_event(
    kind: OrderEventKind,
    status: OrderStatus,
    order: &str,
    custody: Custody,
) -> EngineMessage {
    let mut msg = stub_event(kind, status, order, None);
    if let EngineMessage::OrderEvent { custody: c, .. } = &mut msg {
        *c = custody;
    }
    msg
}

fn local_fields(extra: Value) -> Value {
    let mut fields =
        json!({"order_type":"stop","quantity":"2","trigger_price":"100.75","custody":"local"});
    fields
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    fields
}

#[test]
fn a_local_submit_is_validated_forwarded_with_custody_and_recorded_as_local() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    // The three refusals are 400 `invalid` and nothing reaches the engine.
    let refusals = [
        (
            json!({"order_type":"market","quantity":"1","custody":"local"}),
            "a market order cannot be held locally",
        ),
        (
            local_fields(json!({"stop_in_market":"market"})),
            "stop_in_market does not apply to local custody",
        ),
        (
            local_fields(json!({"custody":"emulated"})),
            "custody must be",
        ),
    ];
    for (n, (fields, text)) in refusals.into_iter().enumerate() {
        let (status, body) = server.submit_with(alice, "SIM-001", &uuid(10 + n as u32), fields);
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (400, Some("invalid")),
            "{body}"
        );
        assert!(
            body["error"]["message"].as_str().unwrap().contains(text),
            "{body}"
        );
    }
    let (_, list) = server.get(&orders_path("SIM-001"), Some(alice));
    assert_eq!(list["orders"], json!([]), "no refusal created an order");
    assert!(stub.commands.try_recv().is_err(), "nothing was forwarded");

    // A local stop: forwarded with `custody`, recorded as local with no `stop_in_market`.
    let (status, body) = server.submit_with(alice, "SIM-001", ID_A, local_fields(json!({})));
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["custody"], "local");
    assert_eq!(body["order"]["stop_in_market"], Value::Null);
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["type"], "submit_order");
    assert_eq!(sent["custody"], "local");
    // `emulated` ends the wait for an answer: no `deadline_expired` follows, however long it is held.
    stub.send(&stub_custody_event(
        OrderEventKind::Emulated,
        OrderStatus::Emulated,
        ID_A,
        Custody::Local,
    ));
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "emulated");
    assert_eq!(order["custody"], "local");
    std::thread::sleep(Duration::from_millis(3500));
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "emulated");
    assert_eq!(order["unknown_reason"], Value::Null, "{order}");

    // A modify of the held order ignores `stop_in_market`: not even validated, and sent as "reject".
    let (status, body) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"modify","command_id":uuid(1),"trigger_price":"101.25","stop_in_market":"market"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["command"]["requested"]["stop_in_market"], "reject");
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["type"], "modify_order");
    assert_eq!(sent["stop_in_market"], "reject");

    // The engine released it: the record follows its custody and state.
    stub.send(&stub_custody_event(
        OrderEventKind::Released,
        OrderStatus::Released,
        ID_A,
        Custody::Venue,
    ));
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "released");
    assert_eq!(order["custody"], "venue");
    assert_eq!(order["stop_in_market"], Value::Null);
    // A cancel is accepted for an emulated or released order.
    let (status, _) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"cancel","command_id":uuid(2)}),
    );
    assert_eq!(status, 202);
}

#[test]
fn a_venue_submit_and_its_modify_keep_their_stop_in_market_and_carry_no_custody_field() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    let (status, body) = server.submit_with(
        alice,
        "SIM-001",
        ID_A,
        json!({"order_type":"stop","quantity":"2","trigger_price":"100.75"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["custody"], "venue");
    assert_eq!(body["order"]["stop_in_market"], "reject");
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(sent.get("custody").is_none(), "{sent}");
    assert_eq!(sent["stop_in_market"], "reject");
    stub.send(&stub_event(
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        ID_A,
        None,
    ));
    let order = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    assert_eq!(order["custody"], "venue");
    let (status, body) = server.post(
        &order_url(ID_A),
        alice,
        &json!({"op":"modify","command_id":uuid(1),"trigger_price":"101.25","stop_in_market":"market"}),
    );
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["command"]["requested"]["stop_in_market"], "market");
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["stop_in_market"], "market");
}

// ---- panic close (phase2 S5) ----

const CLX_ACCOUNT: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";
const CLX_PATH: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const CLX_ROOT: &str = "/v1/ns/adapter/";

fn panic_body(id: &str) -> Value {
    json!({"op":"panic_close","command_id":id})
}

fn clx_ack(stub: &mut Stub, id: &str, duplicate: bool) {
    stub.send(&EngineMessage::CommandReceived {
        command_id: id.into(),
        client_order_id: String::new(),
        duplicate,
    });
}

fn clx_action(target: ClxTarget, target_id: &str, child: &str) -> ClxAction {
    ClxAction {
        account: "SIM-001".into(),
        target,
        target_id: target_id.into(),
        symbol: "SYN".into(),
        child_command_id: child.into(),
        order_command_id: (target == ClxTarget::Order).then(|| ID_A.into()),
    }
}

fn clx_plan(stub: &mut Stub, id: &str, actions: Vec<ClxAction>) {
    stub.send(&EngineMessage::ClxPlan {
        command_id: id.into(),
        actions,
    });
}

fn clx_summary(stub: &mut Stub, id: &str, results: Vec<ClxResult>, last: bool) {
    stub.send(&EngineMessage::ClxSummary {
        command_id: id.into(),
        results,
        last,
        incomplete_accounts: Vec::new(),
    });
}

fn clx_result(action: ClxAction, outcome: ClxOutcome, reason: Option<&str>) -> ClxResult {
    ClxResult {
        action,
        outcome,
        reason: reason.map(str::to_owned),
    }
}

/// The line the engine read without its `expires_at`, which it must carry.
fn unexpiring(mut line: Value) -> Value {
    assert!(
        line.as_object_mut().unwrap().remove("expires_at").is_some(),
        "no expires_at: {line}"
    );
    line
}

fn expect_clx(stub: &Stub, id: &str, accounts: &[&str]) {
    assert_eq!(
        unexpiring(stub.commands.recv_timeout(Duration::from_secs(5)).unwrap()),
        json!({"v":1,"type":"panic_close","command_id":id,"accounts":accounts})
    );
}

fn clx_stub_config(
    dir: &Path,
    both_owned: bool,
    deadline_ms: Option<u64>,
) -> (Server, Stub, UnixListener) {
    let socket = dir.join("stub.sock");
    let (listener, stubs) = Stub::start(&socket);
    let engine = EngineConfig::dev();
    let mut config = json!({
        "users":[{"name":"alice","token":"dev-alice"},{"name":"bob","token":"dev-bob"},{"name":"eve","token":"dev-eve"}],
        "accounts":engine.accounts,
        "instruments":engine.instruments
    });
    config["accounts"][0]["owner"] = json!("alice");
    config["accounts"][1]["owner"] = json!(if both_owned { "alice" } else { "bob" });
    if let Some(ms) = deadline_ms {
        config["clx_deadline_ms"] = json!(ms);
    }
    let path = dir.join("gateway.json");
    std::fs::write(&path, config.to_string()).unwrap();
    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
        "--config".into(),
        path.to_str().unwrap().into(),
    ]);
    let stub = stubs.recv_timeout(Duration::from_secs(10)).unwrap();
    (server, stub, listener)
}

#[test]
fn panic_close_denies_read_grantee_and_stranger() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = clx_stub_config(dir.path(), false, None);
    assert_eq!(
        server
            .post(
                CLX_ACCOUNT,
                "dev-alice",
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    for token in ["dev-bob", "dev-eve"] {
        let (status, body) = server.post(CLX_ACCOUNT, token, &panic_body(ID_A));
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (403, Some("forbidden"))
        );
    }
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_requires_authentication_at_root_and_account() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = clx_stub_config(dir.path(), false, None);
    let request = panic_body(ID_A).to_string();
    for path in [CLX_ROOT, CLX_ACCOUNT] {
        for token in [None, Some("invalid-token")] {
            let (status, body) = http(server.addr, "POST", path, token, Some(&request));
            assert_eq!(
                (status, body["error"]["code"].as_str()),
                (401, Some("unauthenticated")),
                "{path} with token {token:?}: {body}"
            );
            assert_eq!(
                stub.commands.recv_timeout(Duration::from_millis(100)),
                Err(mpsc::RecvTimeoutError::Timeout),
                "an unauthenticated request sent an engine command"
            );
        }
    }
}

#[test]
fn panic_close_collects_chunked_plans_and_summaries() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let order = clx_action(ClxTarget::Order, "O-1", "cancel.1");
    let old = clx_action(ClxTarget::Position, "P-1", "close.old");
    let position = clx_action(ClxTarget::Position, "P-1", "close.new");
    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        let server = &server;
        scope.spawn(move || {
            tx.send(server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)))
                .unwrap()
        });
        expect_clx(&stub, ID_B, &["SIM-001"]);
        clx_ack(&mut stub, ID_B, false);
        clx_plan(&mut stub, ID_B, vec![order.clone(), old]);
        clx_plan(&mut stub, ID_B, vec![position.clone()]);
        clx_summary(
            &mut stub,
            ID_B,
            vec![clx_result(order, ClxOutcome::Canceled, None)],
            false,
        );
        assert!(matches!(
            rx.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        clx_summary(
            &mut stub,
            ID_B,
            vec![clx_result(
                position,
                ClxOutcome::Unknown,
                Some("venue's answer was lost"),
            )],
            true,
        );
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            (
                200,
                json!({
                    "command_id":ID_B,"accounts":[CLX_PATH],"complete":true,
                    "results":[
                        {"account":CLX_PATH,"target":"order","target_id":"O-1","symbol":"SYN","child_command_id":"cancel.1","order_command_id":ID_A,"outcome":"canceled"},
                        {"account":CLX_PATH,"target":"position","target_id":"P-1","symbol":"SYN","child_command_id":"close.new","outcome":"unknown","reason":"venue's answer was lost"}
                    ]
                })
            )
        );
        assert!(stub.commands.try_recv().is_err());
    });
}

#[test]
fn panic_close_root_filters_execute_and_keeps_directory_order() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), true, None);
    assert_eq!(
        server
            .post(
                CLX_ACCOUNT,
                "dev-alice",
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    assert_eq!(
        server.post(CLX_ROOT, "dev-bob", &panic_body(ID_A)),
        (
            200,
            json!({
                "command_id":ID_A,"accounts":[],"complete":true,"results":[]
            })
        )
    );
    assert!(stub.commands.try_recv().is_err());
    std::thread::scope(|scope| {
        let request = scope.spawn(|| server.post(CLX_ROOT, "dev-alice", &panic_body(ID_B)));
        expect_clx(&stub, ID_B, &["SIM-001", "SIM-002"]);
        clx_ack(&mut stub, ID_B, false);
        clx_plan(&mut stub, ID_B, vec![]);
        clx_summary(&mut stub, ID_B, vec![], true);
        assert_eq!(
            request.join().unwrap(),
            (
                200,
                json!({
                    "command_id":ID_B,"accounts":[CLX_PATH, "adapter:/sim/TickBrew/sim/SIM-002"],"complete":true,"results":[]
                })
            )
        );
    });
    assert!(stub.commands.try_recv().is_err());

    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    assert_eq!(
        server
            .post(
                CLX_ACCOUNT,
                "dev-alice",
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    std::thread::scope(|scope| {
        let request = scope.spawn(|| server.post(CLX_ROOT, "dev-bob", &panic_body(ID_C)));
        expect_clx(&stub, ID_C, &["SIM-002"]);
        clx_ack(&mut stub, ID_C, false);
        clx_summary(&mut stub, ID_C, vec![], true);
        assert_eq!(
            request.join().unwrap(),
            (
                200,
                json!({
                    "command_id":ID_C,"accounts":["adapter:/sim/TickBrew/sim/SIM-002"],"complete":true,"results":[]
                })
            )
        );
    });
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_command_ids_conflict_and_replay_finished_replies() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let (status, body) = server.post(CLX_ACCOUNT, "dev-alice", &panic_body("bad"));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    stub_accepted(&server, &mut stub, ID_A);
    let (status, body) = server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_A));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert!(stub.commands.try_recv().is_err());

    std::thread::scope(|scope| {
        let request = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)));
        expect_clx(&stub, ID_B, &["SIM-001"]);
        for (status, body) in [
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&ID_B.to_uppercase())),
            server.submit("dev-alice", "SIM-001", ID_B, "99.75"),
            server.post(CLX_ROOT, "dev-bob", &panic_body(ID_B)),
        ] {
            assert_eq!(
                (status, body["error"]["code"].as_str()),
                (409, Some("conflict"))
            );
        }
        assert!(stub.commands.try_recv().is_err());
        clx_ack(&mut stub, ID_B, false);
        clx_summary(&mut stub, ID_B, vec![], true);
        let reply = request.join().unwrap();
        assert_eq!(
            reply,
            (
                200,
                json!({"command_id":ID_B,"accounts":[CLX_PATH],"complete":true,"results":[]})
            )
        );
        assert_eq!(
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)),
            reply
        );
        assert_eq!(server.post(CLX_ROOT, "dev-bob", &panic_body(ID_B)).0, 409);
        assert!(stub.commands.try_recv().is_err());
    });
}

#[test]
fn panic_close_missing_summary_and_link_loss_preserve_known_results() {
    for disconnect in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (server, mut stub, _listener) = clx_stub_config(dir.path(), false, Some(100));
        let start = Instant::now();
        std::thread::scope(|scope| {
            let request = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)));
            expect_clx(&stub, ID_B, &["SIM-001"]);
            clx_ack(&mut stub, ID_B, false);
            let order = clx_action(ClxTarget::Order, "O-1", "cancel.1");
            clx_plan(
                &mut stub,
                ID_B,
                vec![
                    order.clone(),
                    clx_action(ClxTarget::Position, "P-1", "close.old"),
                ],
            );
            clx_plan(
                &mut stub,
                ID_B,
                vec![clx_action(ClxTarget::Position, "P-1", "close.new")],
            );
            clx_summary(
                &mut stub,
                ID_B,
                vec![clx_result(order, ClxOutcome::Canceled, None)],
                false,
            );
            if disconnect {
                stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
            }
            let (status, body) = request.join().unwrap();
            assert_eq!(status, 200);
            assert_eq!(body["complete"], false);
            assert_eq!(body["command_id"], ID_B);
            assert_eq!(body["accounts"], json!([CLX_PATH]));
            assert!(body["reason"].as_str().unwrap().contains(if disconnect {
                "link"
            } else {
                "deadline"
            }));
            let results = body["results"].as_array().unwrap();
            assert_eq!(results.len(), 2);
            assert_eq!(
                results[0],
                json!({"account":CLX_PATH,"target":"order","target_id":"O-1","symbol":"SYN","child_command_id":"cancel.1","order_command_id":ID_A,"outcome":"canceled"})
            );
            let why = results[1]["reason"].as_str().unwrap();
            assert!(why.contains("nothing was resent"));
            assert_eq!(
                results[1],
                json!({"account":CLX_PATH,"target":"position","target_id":"P-1","symbol":"SYN","child_command_id":"close.new","outcome":"unknown","reason":why})
            );
            assert_eq!(
                server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)),
                (status, body)
            );
        });
        if disconnect {
            let (status, body) = server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_C));
            assert_eq!(
                (status, body["error"]["code"].as_str()),
                (503, Some("engine_unavailable"))
            );
        } else {
            assert!(start.elapsed() >= Duration::from_millis(1200));
            assert!(start.elapsed() < Duration::from_secs(5));
        }
        assert!(stub.commands.try_recv().is_err());
    }
}

#[test]
fn panic_close_messages_do_not_change_orders_but_child_events_do() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    stub_accepted(&server, &mut stub, ID_A);
    let before = server.get(ORDERS, Some("dev-alice"));
    let mut watch = server.ws(ORDERS, "dev-alice");
    assert_eq!(
        watch.next_of_type("snapshot", Duration::from_secs(5))["orders"],
        before.1["orders"]
    );
    std::thread::scope(|scope| {
        let request = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)));
        expect_clx(&stub, ID_B, &["SIM-001"]);
        clx_ack(&mut stub, ID_B, false);
        let position = clx_action(ClxTarget::Position, "P-1", "close.1");
        clx_plan(&mut stub, ID_B, vec![position.clone()]);
        clx_summary(
            &mut stub,
            ID_B,
            vec![clx_result(
                position,
                ClxOutcome::Unknown,
                Some("no terminal answer by the deadline"),
            )],
            true,
        );
        let reply = request.join().unwrap();
        assert_eq!(
            reply,
            (
                200,
                json!({
                    "command_id":ID_B,"accounts":[CLX_PATH],"complete":true,
                    "results":[{"account":CLX_PATH,"target":"position","target_id":"P-1","symbol":"SYN",
                        "child_command_id":"close.1","outcome":"unknown","reason":"no terminal answer by the deadline"}]
                })
            )
        );
        assert_eq!(server.get(ORDERS, Some("dev-alice")), before);
        assert!(matches!(
            watch.next(Duration::from_millis(100)),
            Frame::Timeout
        ));
        let mut event = stub_event(
            OrderEventKind::Accepted,
            OrderStatus::Accepted,
            "close.1",
            None,
        );
        if let EngineMessage::OrderEvent {
            client_order_id, ..
        } = &mut event
        {
            *client_order_id = "O-2".into();
        }
        stub.send(&event);
        assert!(matches!(
            watch.next(Duration::from_millis(100)),
            Frame::Timeout
        ));
        assert_eq!(server.get(ORDERS, Some("dev-alice")), before);
        if let EngineMessage::OrderEvent {
            closes_position, ..
        } = &mut event
        {
            *closes_position = Some("P-1".into());
        }
        stub.send(&event);
        let update = watch.next_of_type("order_update", Duration::from_secs(5));
        assert_eq!(update["order"]["command_id"], "close.1");
        assert_eq!(update["order"]["state"], "accepted");
        assert_eq!(update["order"]["client_order_id"], "O-2");
        assert_eq!(update["order"]["path"], CLX_PATH);
        assert_eq!(update["order"]["closes_position"], "P-1");
        assert_eq!(update["order"]["reduce_only"], true);
        let (_, body) = server.get(ORDERS, Some("dev-alice"));
        assert_eq!(
            body["orders"],
            json!([before.1["orders"][0], update["order"]])
        );
        if let EngineMessage::OrderEvent {
            event,
            status,
            ts_event,
            ..
        } = &mut event
        {
            *event = OrderEventKind::Canceled;
            *status = OrderStatus::Canceled;
            *ts_event += 1;
        }
        stub.send(&event);
        let terminal = watch.next_of_type("order_update", Duration::from_secs(5));
        assert_eq!(terminal["order"]["command_id"], "close.1");
        assert_eq!(terminal["order"]["state"], "canceled");
        assert_eq!(terminal["order"]["closes_position"], "P-1");
        assert_eq!(
            server.get(ORDERS, Some("dev-alice")),
            (
                200,
                json!({"orders":[before.1["orders"][0], terminal["order"]]})
            )
        );
        assert_eq!(
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_B)),
            reply
        );
    });
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_through_the_gateway_with_real_sandbox() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let alice = "dev-alice";
    market(&server, alice, "SIM-001", "SYN", "buy", "4", ID_A);
    let positions = wait_positions(&server, POSITIONS, alice, |p| {
        p.len() == 1 && p[0]["state"] == "open"
    });
    assert_eq!(server.submit(alice, "SIM-001", ID_B, "99.00").0, 202);
    let order = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "accepted");
    let mut order_watch = server.ws(ORDERS, alice);
    order_watch.next_of_type("snapshot", Duration::from_secs(5));
    let mut position_watch = server.ws(POSITIONS, alice);
    assert_eq!(
        position_watch.next_of_type("snapshot", Duration::from_secs(5))["positions"],
        json!(positions)
    );
    let (status, body) = server.post(CLX_ACCOUNT, alice, &panic_body(ID_C));
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["accounts"], json!([CLX_PATH]));
    assert_eq!(body["command_id"], ID_C);
    assert_eq!(body["complete"], true);
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["target"], "order");
    assert_eq!(results[0]["target_id"], order["client_order_id"]);
    assert_eq!(results[0]["order_command_id"], ID_B);
    assert_eq!(results[0]["outcome"], "canceled");
    assert_eq!(results[1]["target"], "position");
    assert_eq!(results[1]["target_id"], positions[0]["position_id"]);
    assert!(results[1].get("order_command_id").is_none());
    assert_eq!(results[1]["outcome"], "closed");
    assert!(
        results
            .iter()
            .all(|r| r["account"] == CLX_PATH && r["symbol"] == "SYN")
    );
    let positions = wait_positions(&server, POSITIONS, alice, |p| {
        p.iter().all(|p| p["state"] == "closed")
    });
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0]["quantity"], "0");
    assert_eq!(
        next_position_update(&mut position_watch, |p| p["state"] == "closed"),
        positions[0]
    );
    let canceled = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "canceled");
    assert_eq!(canceled["client_order_id"], order["client_order_id"]);
    let child = results[1]["child_command_id"].as_str().unwrap();
    let closing = server.wait_order(alice, "SIM-001", child, |o| o["state"] == "filled");
    assert_eq!(closing["closes_position"], positions[0]["position_id"]);
    assert_eq!(closing["side"], "sell");
    assert_eq!(closing["order_type"], "market");
    assert_eq!(closing["reduce_only"], true);
    assert_eq!(closing["quantity"], "4");
    assert_eq!(closing["filled_quantity"], "4");
    assert_eq!(closing["history"][0]["state"], "submitted");
    assert!(closing["history"][0].get("ts_gateway").is_none());
    assert_eq!(
        order_watch.order_states(ID_B, "canceled", Duration::from_secs(5)),
        ["canceled"]
    );
    assert_eq!(
        order_watch.order_states(child, "filled", Duration::from_secs(5)),
        ["submitted", "filled"]
    );
    assert_eq!(
        server.post(CLX_ROOT, alice, &panic_body(ID_D)),
        (
            200,
            json!({
                "command_id":ID_D,"accounts":[CLX_PATH],"complete":true,"results":[]
            })
        )
    );
    let log = std::fs::read_to_string(server.command_log()).unwrap();
    let lines: Vec<Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 4);
    for (line, id) in [(2, ID_C), (3, ID_D)] {
        assert_eq!(
            unexpiring(lines[line].clone()),
            json!({"v":1,"type":"panic_close","command_id":id,"accounts":["SIM-001"]})
        );
    }
}

#[test]
fn panic_close_other_listing_levels_are_not_executable() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = stub_server(dir.path());
    for path in [
        "/v1/ns/adapter/sim",
        "/v1/ns/adapter/sim/TickBrew",
        "/v1/ns/adapter/sim/TickBrew/sim",
    ] {
        let (status, body) = server.post(path, "dev-alice", &panic_body(ID_A));
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (404, Some("not_found"))
        );
    }
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_order_and_position_paths_are_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = stub_server(dir.path());
    for path in [format!("{ORDERS}/{ID_A}"), format!("{POSITIONS}/P-1")] {
        let (status, body) = server.post(&path, "dev-alice", &panic_body(ID_B));
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (400, Some("invalid"))
        );
        assert_eq!(
            body["error"]["message"],
            "this op is not available on this path"
        );
    }
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_exec_op_list_names_every_op() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = stub_server(dir.path());
    let (status, body) = server.post(CLX_ACCOUNT, "dev-alice", &json!({"op":"nope"}));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (400, Some("invalid"))
    );
    for op in [
        "grant",
        "revoke",
        "submit",
        "cancel",
        "modify",
        "close",
        "panic_close",
    ] {
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&format!("\"{op}\""))
        );
    }
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_grant_and_revoke_stay_owner_only() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = stub_server(dir.path());
    let grant = json!({"op":"grant","user":"bob","rights":["read"]});
    let revoke = json!({"op":"revoke","user":"bob"});
    assert_eq!(server.post(CLX_ACCOUNT, "dev-alice", &grant).0, 200);
    for body in [&grant, &revoke] {
        let (status, reply) = server.post(CLX_ACCOUNT, "dev-bob", body);
        assert_eq!(
            (status, reply["error"]["code"].as_str()),
            (403, Some("forbidden"))
        );
    }
    assert_eq!(
        server.post(CLX_ACCOUNT, "dev-alice", &revoke),
        (200, json!({"path":CLX_PATH,"grants":[]}))
    );
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_evicted_reply_and_engine_error_finish_without_a_summary() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), true, None);
    for n in 0..65 {
        let id = uuid(n);
        std::thread::scope(|scope| {
            let request = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&id)));
            expect_clx(&stub, &id, &["SIM-001"]);
            clx_ack(&mut stub, &id, false);
            clx_summary(&mut stub, &id, vec![], true);
            assert_eq!(
                request.join().unwrap(),
                (
                    200,
                    json!({
                        "command_id":id,"accounts":[CLX_PATH],"complete":true,"results":[]
                    })
                )
            );
        });
        if n == 0 {
            for empty in 100..165 {
                let empty_id = uuid(empty);
                assert_eq!(
                    server.post(CLX_ROOT, "dev-eve", &panic_body(&empty_id)),
                    (
                        200,
                        json!({
                            "command_id":empty_id,"accounts":[],"complete":true,"results":[]
                        })
                    )
                );
            }
            assert_eq!(
                server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&id)),
                (
                    200,
                    json!({
                        "command_id":id,"accounts":[CLX_PATH],"complete":true,"results":[]
                    })
                )
            );
            assert!(stub.commands.try_recv().is_err());
        }
    }
    let evicted = uuid(0);
    let conflict = (
        409,
        json!({"error":{"code":"conflict","message":"command_id is already in use for another command"}}),
    );
    for id in [&evicted, &uuid(64)] {
        for token in ["dev-alice", "dev-eve"] {
            assert_eq!(server.post(CLX_ROOT, token, &panic_body(id)), conflict);
        }
    }
    assert_eq!(
        server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&uuid(100))),
        conflict
    );
    assert_eq!(
        server.post(CLX_ROOT, "dev-eve", &panic_body(&uuid(100))),
        (
            200,
            json!({
                "command_id":uuid(100),"accounts":[],"complete":true,"results":[]
            })
        )
    );
    for _ in 0..2 {
        assert_eq!(
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&evicted)),
            (
                200,
                json!({
                    "command_id":evicted,"accounts":[CLX_PATH],"complete":false,"results":[],
                    "reason":"the reply is no longer kept; nothing was resent"
                })
            )
        );
        assert_eq!(
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&uuid(64))),
            (
                200,
                json!({
                    "command_id":uuid(64),"accounts":[CLX_PATH],"complete":true,"results":[]
                })
            )
        );
        assert!(stub.commands.try_recv().is_err());
    }
    // A new Gateway reservation can still encounter an id already known to the engine.
    std::thread::scope(|scope| {
        let request = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_C)));
        expect_clx(&stub, ID_C, &["SIM-001"]);
        clx_ack(&mut stub, ID_C, true);
        let (status, reply) = request.join().unwrap();
        assert_eq!(status, 200);
        let reason = reply["reason"].as_str().unwrap();
        assert!(reason.contains("duplicate"));
        assert_eq!(
            reply,
            json!({"command_id":ID_C,"accounts":[CLX_PATH],"complete":false,"results":[],"reason":reason})
        );
        assert_eq!(
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_C)),
            (status, reply)
        );
    });
    std::thread::scope(|scope| {
        let request = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_D)));
        expect_clx(&stub, ID_D, &["SIM-001"]);
        stub.send(&EngineMessage::Error {
            command_id: Some(ID_D.into()),
            code: tickbrew_proto::ErrorCode::UnknownAccount,
            message: "account no longer configured".into(),
        });
        assert_eq!(
            request.join().unwrap(),
            (
                200,
                json!({
                    "command_id":ID_D,"accounts":[CLX_PATH],"complete":false,"results":[],
                    "reason":"unknown_account: account no longer configured"
                })
            )
        );
    });
    assert!(stub.commands.try_recv().is_err());
    assert_eq!(
        server.get(ORDERS, Some("dev-alice")),
        (200, json!({"orders":[]}))
    );
}

#[test]
fn panic_close_conflicts_with_cancel_modify_and_single_close_ids() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    stub_accepted(&server, &mut stub, ID_A);
    for (op, id, expected_type) in [
        ("cancel", ID_B, "cancel_order"),
        ("modify", ID_C, "modify_order"),
    ] {
        let body = if op == "modify" {
            json!({"op":op,"command_id":id,"price":"99.50"})
        } else {
            json!({"op":op,"command_id":id})
        };
        assert_eq!(server.post(&order_url(ID_A), "dev-alice", &body).0, 202);
        let command = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(command["type"], expected_type);
        assert_eq!(command["command_id"], id);
        let (status, body) = server.post(CLX_ACCOUNT, "dev-alice", &panic_body(id));
        assert_eq!(
            (status, body["error"]["code"].as_str()),
            (409, Some("conflict"))
        );
        assert!(stub.commands.try_recv().is_err());
    }
    stub.send(&stub_position(PositionEventKind::Opened, "P-1", "4"));
    wait_positions(&server, POSITIONS, "dev-alice", |p| p.len() == 1);
    assert_eq!(
        server
            .post(
                &format!("{POSITIONS}/P-1"),
                "dev-alice",
                &json!({"op":"close","command_id":ID_D})
            )
            .0,
        202
    );
    assert_eq!(
        stub.commands.recv_timeout(Duration::from_secs(5)).unwrap()["type"],
        "close_position"
    );
    let (status, body) = server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_D));
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (409, Some("conflict"))
    );
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn panic_close_evicted_id_conflicts_with_every_order_command() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let alice = "dev-alice";
    // Finish one CLX and 64 more so the first reply leaves the cache.
    for n in 0..65 {
        let id = uuid(n);
        std::thread::scope(|scope| {
            let request = scope.spawn(|| server.post(CLX_ACCOUNT, alice, &panic_body(&id)));
            expect_clx(&stub, &id, &["SIM-001"]);
            clx_ack(&mut stub, &id, false);
            clx_summary(&mut stub, &id, vec![], true);
            assert_eq!(
                request.join().unwrap(),
                (
                    200,
                    json!({"command_id":id,"accounts":[CLX_PATH],"complete":true,"results":[]})
                )
            );
        });
    }
    let evicted = uuid(0);
    let evicted_reply = (
        200,
        json!({"command_id":evicted,"accounts":[CLX_PATH],"complete":false,"results":[],
            "reason":"the reply is no longer kept; nothing was resent"}),
    );
    assert_eq!(
        server.post(CLX_ACCOUNT, alice, &panic_body(&evicted)),
        evicted_reply
    );
    assert!(stub.commands.try_recv().is_err());

    // Both targets would otherwise accept a command.
    stub_accepted(&server, &mut stub, ID_A);
    stub.send(&stub_position(PositionEventKind::Opened, "P-1", "4"));
    wait_positions(&server, POSITIONS, alice, |p| p.len() == 1);
    let orders = server.get(ORDERS, Some(alice));
    let positions = server.get(POSITIONS, Some(alice));
    let order_path = order_url(ID_A);
    let position_path = format!("{POSITIONS}/P-1");
    for (path, body) in [
        (
            ORDERS,
            json!({"op":"submit","command_id":"0B9c3f2e-5d4a-4e1b-9c7a-000000000000",
            "instrument":"cfd/SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75"}),
        ),
        (
            order_path.as_str(),
            json!({"op":"cancel","command_id":"0b9C3f2e-5d4a-4e1b-9c7a-000000000000"}),
        ),
        (
            order_path.as_str(),
            json!({"op":"modify","command_id":"0b9c3F2e-5d4a-4e1b-9c7a-000000000000","price":"99.50"}),
        ),
        (
            position_path.as_str(),
            json!({"op":"close","command_id":"0b9c3f2E-5d4a-4e1b-9c7a-000000000000"}),
        ),
    ] {
        assert_eq!(
            body["command_id"].as_str().unwrap().to_ascii_lowercase(),
            evicted
        );
        assert_eq!(
            server.post(path, alice, &body),
            (
                409,
                json!({"error":{"code":"conflict","message":"command_id is already in use for another command"}})
            ),
            "{body}"
        );
        assert_eq!(
            stub.commands.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout),
            "{body} reached the engine"
        );
        assert_eq!(server.get(ORDERS, Some(alice)), orders);
        assert_eq!(server.get(POSITIONS, Some(alice)), positions);
    }
    assert_eq!(
        server.post(CLX_ACCOUNT, alice, &panic_body(&evicted)),
        evicted_reply
    );
    assert_eq!(
        stub.commands.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
}

#[test]
fn restored_order_snapshot_is_owned_visible_and_cancelable_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    stub.send(&stub_event(
        OrderEventKind::Accepted,
        OrderStatus::Accepted,
        ID_B,
        None,
    ));
    let snapshot_value = json!({
        "v":1,"type":"order_snapshot","command_id":ID_A,"account":"SIM-001","symbol":"SYN",
        "client_order_id":"O-restored","venue_order_id":"V-restored","side":"buy","order_type":"limit",
        "quantity":"10","price":"99.75","trigger_price":null,"status":"partially_filled",
        "filled_qty":"2","avg_px":"99.75","custody":"venue","stop_in_market":null,
        "reduce_only":false,"closes_position":null,"ts_event":42,"ts_init":43
    });
    let mut unconfigured = snapshot_value.clone();
    unconfigured["account"] = json!("SIM-999");
    unconfigured["command_id"] = json!(ID_D);
    let unconfigured_snapshot: EngineMessage = serde_json::from_value(unconfigured).unwrap();
    stub.send(&unconfigured_snapshot);
    let snapshot = serde_json::from_value(snapshot_value).unwrap();
    stub.send(&snapshot);
    server.wait_order("dev-alice", "SIM-001", ID_A, |o| {
        o["state"] == "partially_filled"
    });
    let (status, list) = server.get(&orders_path("SIM-001"), Some("dev-alice"));
    assert_eq!(status, 200);
    assert_eq!(list["orders"].as_array().unwrap().len(), 1, "{list}");
    assert_eq!(list["orders"][0]["command_id"], ID_A);
    assert_eq!(list["orders"][0]["state"], "partially_filled");
    assert_eq!(list["orders"][0]["filled_quantity"], "2");
    assert_eq!(
        list["orders"][0]["path"],
        "adapter:/sim/TickBrew/sim/SIM-001"
    );
    assert_eq!(
        server.get(&orders_path("SIM-002"), Some("dev-bob")),
        (200, json!({"orders":[]}))
    );
    let (status, body) = std::thread::scope(|scope| {
        let request = scope.spawn(|| server.get(&order_url(ID_D), Some("dev-alice")));
        let query = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(query["type"], "query_command");
        assert_eq!(query["command_id"], ID_D);
        assert_eq!(query["account"], "SIM-001");
        stub.send(&unconfigured_snapshot);
        stub.send(&EngineMessage::CommandStatus {
            command_id: ID_D.into(),
            account: "SIM-999".into(),
            state: CommandState::InProgress,
            code: None,
            message: None,
        });
        request.join().unwrap()
    });
    assert_eq!(
        (status, body["error"]["code"].as_str()),
        (404, Some("not_found"))
    );
    let reply_text = body.to_string();
    assert!(!reply_text.contains("SIM-999"), "{reply_text}");
    assert!(!reply_text.contains("O-restored"), "{reply_text}");
    let (list_status, list_after) = server.get(&orders_path("SIM-001"), Some("dev-alice"));
    assert_eq!(list_status, 200);
    assert_eq!(
        list_after["orders"].as_array().unwrap().len(),
        1,
        "{list_after}"
    );
    // The valid snapshot follows the unconfigured snapshot on the same socket, so it is a processing barrier.
    for path in [
        order_url(ID_A),
        format!("{}/{}", orders_path("SIM-002"), ID_A),
    ] {
        let is_sim1 = path == order_url(ID_A);
        let expected_post = if is_sim1 {
            (403, Some("forbidden"))
        } else {
            (404, Some("not_found"))
        };
        if is_sim1 {
            let (status, body) = server.get(&path, Some("dev-bob"));
            assert_eq!((status, body["error"]["code"].as_str()), expected_post);
        } else {
            let (status, body) = std::thread::scope(|scope| {
                let request = scope.spawn(|| server.get(&path, Some("dev-bob")));
                let query = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(query["type"], "query_command");
                assert_eq!(query["command_id"], ID_A);
                assert_eq!(query["account"], "SIM-002");
                stub.send(&EngineMessage::CommandStatus {
                    command_id: ID_A.into(),
                    account: "SIM-002".into(),
                    state: CommandState::NotReceived,
                    code: None,
                    message: None,
                });
                request.join().unwrap()
            });
            assert_eq!(
                (status, body["error"]["code"].as_str()),
                (404, Some("not_received"))
            );
        }
        for body in [
            json!({"op":"cancel","command_id":ID_C}),
            json!({"op":"modify","command_id":ID_B,"price":"99.50"}),
        ] {
            let (status, reply) = server.post(&path, "dev-bob", &body);
            assert_eq!((status, reply["error"]["code"].as_str()), expected_post);
        }
    }
    assert!(stub.commands.try_recv().is_err());
    let (status, body) = server.post(
        &order_url(ID_A),
        "dev-alice",
        &json!({"op":"modify","command_id":ID_B,"price":"99.50"}),
    );
    assert_eq!(status, 202, "{body}");
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["type"], "modify_order");
    assert_eq!(sent["command_id"], ID_B);
    assert_eq!(sent["order_command_id"], ID_A);
    assert_eq!(sent["price"], "99.50");
    let (status, body) = server.post(
        &order_url(ID_A),
        "dev-alice",
        &json!({"op":"cancel","command_id":ID_C}),
    );
    assert_eq!(status, 202, "{body}");
    let sent = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(sent["type"], "cancel_order");
    assert_eq!(sent["command_id"], ID_C);
    assert_eq!(sent["order_command_id"], ID_A);
}

const SETTINGS: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/settings";

fn settings_announcement(stub: &mut Stub, id: Option<&str>) {
    stub.send(&EngineMessage::AccountSettings {
        account: "SIM-001".into(),
        command_id: id.map(str::to_owned),
        persisted: true,
        settings: tickbrew_proto::AccountSettings::default(),
    });
}

#[test]
fn settings_read_and_watch_report_engine_values_and_noop_updates() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), false, None);
    assert_eq!(server.get(SETTINGS, Some("dev-alice")).0, 404);
    let mut ws = server.ws(SETTINGS, "dev-alice");
    settings_announcement(&mut stub, None);
    let first = ws.next_of_type("settings", Duration::from_secs(2));
    assert_eq!(first["path"], "adapter:/sim/TickBrew/sim/SIM-001");
    assert_eq!(first["persisted"], true);
    let defaults = serde_json::to_value(tickbrew_proto::AccountSettings::default()).unwrap();
    for (key, value) in defaults.as_object().unwrap() {
        assert_eq!(
            first["settings"][key],
            json!({"value":value,"default":true})
        );
    }
    let mut read = first.clone();
    read.as_object_mut().unwrap().remove("type");
    assert_eq!(server.get(SETTINGS, Some("dev-alice")), (200, read.clone()));
    let mut initial = server.ws(SETTINGS, "dev-alice");
    assert_eq!(
        initial.next_of_type("settings", Duration::from_secs(2)),
        first
    );
    settings_announcement(&mut stub, None);
    assert_eq!(ws.next_of_type("settings", Duration::from_secs(2)), first);
    assert_eq!(
        initial.next_of_type("settings", Duration::from_secs(2)),
        first
    );
    assert_eq!(
        server
            .get(&format!("{SETTINGS}/child"), Some("dev-alice"))
            .0,
        404
    );
}

#[test]
fn settings_owner_guard_precedes_body_parsing_for_read_grantees() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = clx_stub_config(dir.path(), false, None);
    assert_eq!(server.get(SETTINGS, Some("dev-bob")).0, 403);
    assert_eq!(
        server
            .get(
                "/v1/ns/adapter/sim/TickBrew/sim/missing/settings",
                Some("dev-bob")
            )
            .0,
        403
    );
    assert_eq!(
        server
            .post(
                CLX_ACCOUNT,
                "dev-alice",
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    for body in [
        "not json",
        r#"{"op":"set","command_id":"bad","settings":{}}"#,
        r#"{"op":"grant","user":"bob","rights":["read"]}"#,
    ] {
        assert_eq!(
            http(server.addr, "POST", SETTINGS, Some("dev-bob"), Some(body)).0,
            403
        );
    }
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn settings_invalid_requests_are_never_forwarded() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = clx_stub_config(dir.path(), false, None);
    for body in [
        json!({"op":"set","settings":{"warnings_confirm":"off"}}),
        json!({"op":"set","command_id":"bad","settings":{"warnings_confirm":"off"}}),
        json!({"op":"set","command_id":ID_A}),
        json!({"op":"set","command_id":ID_A,"settings":{}}),
        json!({"op":"set","command_id":ID_A,"settings":[]}),
        json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":false}}),
        json!({"op":"other","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
        json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"x".repeat(tickbrew_proto::MAX_LINE_BYTES)}}),
    ] {
        assert_eq!(server.post(SETTINGS, "dev-alice", &body).0, 400);
        assert!(stub.commands.try_recv().is_err());
    }
}

#[test]
fn settings_set_answers_and_reserves_ids_case_insensitively() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), false, None);
    std::thread::scope(|scope| {
        let request = scope.spawn(|| {
            server.post(
                SETTINGS,
                "dev-alice",
                &json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"on"}}),
            )
        });
        assert_eq!(
            unexpiring(stub.commands.recv_timeout(Duration::from_secs(2)).unwrap()),
            json!({"v":1,"type":"set_account_settings","account":"SIM-001","command_id":ID_A,"settings":{"warnings_confirm":"on"}})
        );
        settings_announcement(&mut stub, Some(ID_A));
        let (status, body) = request.join().unwrap();
        assert_eq!(status, 200);
        assert_eq!(body["command_id"], ID_A);
        assert_eq!(
            body["settings"]["warnings_confirm"],
            json!({"value":"on","default":true})
        );
    });
    for id in [ID_A.to_owned(), ID_A.to_uppercase()] {
        assert_eq!(
            server
                .post(
                    SETTINGS,
                    "dev-alice",
                    &json!({"op":"set","command_id":id,"settings":{"warnings_confirm":"off"}})
                )
                .0,
            409
        );
        assert_eq!(
            server.post(CLX_ACCOUNT, "dev-alice", &panic_body(&id)).0,
            409
        );
        assert_eq!(server.submit("dev-alice", "SIM-001", &id, "99.75").0, 409);
        assert!(stub.commands.try_recv().is_err());
    }
}

#[test]
fn settings_engine_errors_preserve_messages_and_status() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), false, None);
    for (n, code, status, api_code) in [
        (1, "invalid_value", 400, "invalid"),
        (2, "unsupported_setting", 400, "invalid"),
        (3, "unknown_account", 404, "not_found"),
        (4, "settings_not_saved", 500, "settings_not_saved"),
        (5, "future_code", 400, "invalid"),
    ] {
        let id = format!("00000000-0000-4000-8000-{n:012}");
        std::thread::scope(|scope| {
            let request = scope.spawn(|| {
                server.post(
                    SETTINGS,
                    "dev-alice",
                    &json!({"op":"set","command_id":id,"settings":{"warnings_confirm":"off"}}),
                )
            });
            let command = stub.commands.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_eq!(command["command_id"], id);
            writeln!(stub.writer, "{}", json!({"v":1,"type":"error","command_id":id,"code":code,"message":"unchanged engine reason"})).unwrap();
            assert_eq!(
                request.join().unwrap(),
                (
                    status,
                    json!({"error":{"code":api_code,"message":"unchanged engine reason"}})
                )
            );
        });
        assert!(stub.commands.try_recv().is_err());
    }
}

#[test]
fn settings_timeout_is_unknown_and_never_resent() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = clx_stub_config(dir.path(), false, None);
    let start = Instant::now();
    let (status, body) = server.post(
        SETTINGS,
        "dev-alice",
        &json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
    );
    assert_eq!(status, 202);
    assert!(start.elapsed() >= Duration::from_millis(5000));
    assert_eq!(
        body,
        json!({"command_id":ID_A,"state":"unknown","path":"adapter:/sim/TickBrew/sim/SIM-001","reason":"no answer from the engine; nothing was resent"})
    );
    assert_eq!(
        stub.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
        ID_A
    );
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn settings_read_grantee_and_rename_keep_wire_values_including_future_keys() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), false, None);
    assert_eq!(
        server
            .post(
                CLX_ACCOUNT,
                "dev-alice",
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    let mut watch = server.ws(SETTINGS, "dev-bob");
    let settings = json!({"warnings_confirm":"off","future_setting":"future_value"});
    writeln!(stub.writer, "{}", json!({"v":1,"type":"account_settings","account":"SIM-001","command_id":null,"persisted":false,"settings":settings})).unwrap();
    let message = watch.next_of_type("settings", Duration::from_secs(2));
    assert_eq!(
        message["settings"],
        json!({"warnings_confirm":{"value":"off","default":false},"future_setting":{"value":"future_value","default":null}})
    );
    assert_eq!(server.get(SETTINGS, Some("dev-bob")).0, 200);
    let mut account = EngineConfig::dev().account_infos().remove(0);
    account.broker = "Renamed".into();
    stub.send(&EngineMessage::AccountUpdate {
        account,
        instruments: EngineConfig::dev().instrument_infos(),
    });
    let new_path = "/v1/ns/adapter/sim/Renamed/sim/SIM-001/settings";
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let (status, body) = server.get(new_path, Some("dev-bob"));
        if status == 200 {
            assert_eq!(body["path"], "adapter:/sim/Renamed/sim/SIM-001");
            assert_eq!(body["persisted"], false);
            assert_eq!(body["settings"], message["settings"]);
            break;
        }
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn settings_registry_rejects_order_ids_and_pending_sets_on_other_accounts() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), true, None);
    assert_eq!(server.submit("dev-alice", "SIM-001", ID_B, "99.75").0, 202);
    stub.commands.recv_timeout(Duration::from_secs(2)).unwrap();
    let (_, before) = server.get(&order_url(ID_B), Some("dev-alice"));
    assert_eq!(
        server
            .post(
                SETTINGS,
                "dev-alice",
                &json!({"op":"set","command_id":ID_B,"settings":{"warnings_confirm":"off"}})
            )
            .0,
        409
    );
    std::thread::scope(|scope| {
        let request = scope.spawn(|| {
            server.post(
                SETTINGS,
                "dev-alice",
                &json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
            )
        });
        assert_eq!(
            stub.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
            ID_A
        );
        assert_eq!(server.post("/v1/ns/adapter/sim/TickBrew/sim/SIM-002/settings", "dev-alice", &json!({"op":"set","command_id":ID_A.to_uppercase(),"settings":{"warnings_confirm":"off"}})).0, 409);
        stub.send(&EngineMessage::Error {
            command_id: Some(ID_A.into()),
            code: tickbrew_proto::ErrorCode::InvalidValue,
            message: "settings only".into(),
        });
        assert_eq!(request.join().unwrap().0, 400);
    });
    assert_eq!(
        server.get(&order_url(ID_B), Some("dev-alice")),
        (200, before)
    );
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn settings_link_loss_is_unknown_then_new_sets_are_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = clx_stub_config(dir.path(), false, None);
    std::thread::scope(|scope| {
        let request = scope.spawn(|| {
            server.post(
                SETTINGS,
                "dev-alice",
                &json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
            )
        });
        assert_eq!(
            stub.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
            ID_A
        );
        stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
        let (status, body) = request.join().unwrap();
        assert_eq!(status, 202);
        assert_eq!(
            body,
            json!({"command_id":ID_A,"state":"unknown","path":"adapter:/sim/TickBrew/sim/SIM-001","reason":"no answer from the engine; nothing was resent"})
        );
    });
    let (status, body) = server.post(
        SETTINGS,
        "dev-alice",
        &json!({"op":"set","command_id":ID_B,"settings":{"warnings_confirm":"off"}}),
    );
    assert_eq!(status, 503);
    assert_eq!(body["error"]["code"], "engine_unavailable");
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn serve_settings_survive_restart_and_state_lock_names_the_file() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let state = tempfile::tempdir().unwrap();
    let args = vec!["--state-dir".into(), state.path().to_str().unwrap().into()];
    let mut first = Server::start(&args);
    let mut watch = first.ws(SETTINGS, "dev-alice");
    watch.next_of_type("settings", Duration::from_secs(10));
    let (status, body) = first.post(
        SETTINGS,
        "dev-alice",
        &json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
    );
    assert_eq!(status, 200);
    assert_eq!(body["persisted"], true);
    assert_eq!(
        body["settings"]["warnings_confirm"],
        json!({"value":"off","default":false})
    );
    assert!(state.path().join("account-settings.json").exists());
    let other = tempfile::tempdir().unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .args(["serve", "--listen", "127.0.0.1:0", "--runtime-dir"])
        .arg(other.path().join("rt"))
        .arg("--state-dir")
        .arg(state.path())
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    // The server waits for whoever holds the file and names it; it starts no engine.
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains(state.path().join("account-settings.json").to_str().unwrap()),
        "{said}"
    );
    assert!(said.contains("its settings file is in use"), "{said}");
    assert!(!other.path().join("rt/engine.log").exists());
    first.terminate();
    let second = Server::start(&args);
    let mut watch = second.ws(SETTINGS, "dev-alice");
    let message = watch.next_of_type("settings", Duration::from_secs(10));
    assert_eq!(message["settings"], body["settings"]);
    assert_eq!(message["persisted"], true);
}

#[test]
fn settings_error_does_not_complete_another_pending_clx() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = clx_stub_config(dir.path(), false, None);
    std::thread::scope(|scope| {
        let clx = scope.spawn(|| server.post(CLX_ACCOUNT, "dev-alice", &panic_body(ID_C)));
        expect_clx(&stub, ID_C, &["SIM-001"]);
        let set = scope.spawn(|| {
            server.post(
                SETTINGS,
                "dev-alice",
                &json!({"op":"set","command_id":ID_A,"settings":{"warnings_confirm":"off"}}),
            )
        });
        assert_eq!(
            stub.commands.recv_timeout(Duration::from_secs(2)).unwrap()["command_id"],
            ID_A
        );
        stub.send(&EngineMessage::Error {
            command_id: Some(ID_A.into()),
            code: tickbrew_proto::ErrorCode::InvalidValue,
            message: "settings refusal".into(),
        });
        assert_eq!(
            set.join().unwrap(),
            (
                400,
                json!({"error":{"code":"invalid","message":"settings refusal"}})
            )
        );
        clx_summary(&mut stub, ID_C, vec![], true);
        let (status, body) = clx.join().unwrap();
        assert_eq!(status, 200);
        assert_eq!(
            body,
            json!({"command_id":ID_C,"accounts":["adapter:/sim/TickBrew/sim/SIM-001"],"complete":true,"results":[]})
        );
    });
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn settings_body_limit_only_classifies_the_account_settings_resource() {
    let dir = tempfile::tempdir().unwrap();
    let (server, stub, _listener) = stub_server(dir.path());
    let body = "x".repeat(70_000);
    for path in [
        "/v1/ns/adapter/settings",
        "/v1/ns/users/settings",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders/settings",
        "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/positions/settings",
    ] {
        assert_eq!(
            http(server.addr, "POST", path, Some("dev-alice"), Some(&body)).0,
            413,
            "{path}"
        );
    }
    assert_eq!(
        http(
            server.addr,
            "POST",
            SETTINGS,
            Some("dev-alice"),
            Some(&body)
        )
        .0,
        400
    );
    assert_eq!(
        http(server.addr, "POST", SETTINGS, Some("dev-bob"), Some(&body)).0,
        403
    );
    assert!(stub.commands.try_recv().is_err());
}

#[test]
fn serve_refuses_trailing_slash_symlinks_for_private_directories() {
    for flag in ["--runtime-dir", "--state-dir"] {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .args(["serve", "--listen", "127.0.0.1:0", "--runtime-dir"])
            .arg(dir.path().join("rt"))
            .arg("--state-dir")
            .arg(dir.path().join("state"))
            .arg(flag)
            .arg(format!("{}/", link.display()))
            .arg("--engine-socket")
            .arg(dir.path().join("missing/engine.sock"))
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{flag}: {stderr}");
        assert!(
            stderr.contains("not a directory owned by the current user"),
            "{flag}: {stderr}"
        );
        assert!(!dir.path().join("rt/engine.log").exists());
    }
}

/// The CLI and the Gateway execute against a real hedging simulator, with no broker connection.
#[test]
fn netting_cli_end_to_end_on_a_hedging_simulator() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(&config, CONFIG_FILE).unwrap();
    let server = Server::start_in(dir, &["--config".into(), config.to_str().unwrap().into()]);
    let account = "adapter:/sim/TickBrew/sim/ACC-1";
    let positions = "/v1/ns/adapter/sim/TickBrew/sim/ACC-1/positions";
    let raw_positions = "/v1/ns/adapter/sim/TickBrew/sim/ACC-1/raw_positions";
    let virtual_path = format!("{account}/positions/virtual-AAA");
    let cli = |command: &str, path: &str, body: Option<Value>, exit: i32| -> Value {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tickbrew"));
        cmd.args([command, path])
            .env("TICKBREW_SERVER", format!("http://{}", server.addr))
            .env("TICKBREW_TOKEN", "tok-carol")
            .stdin(Stdio::null());
        if let Some(body) = body {
            cmd.arg(body.to_string());
        }
        let out = cmd.output().unwrap();
        assert_eq!(out.status.code(), Some(exit), "{out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        if command == "clx" {
            assert_eq!(lines.last().unwrap()["type"], "clx_done");
            assert_eq!(lines.last().unwrap()["complete"], true);
            assert!(lines.iter().take(lines.len() - 1).all(|l| matches!(
                l["outcome"].as_str(),
                Some("closed" | "canceled" | "filled")
            )));
        } else {
            assert_eq!(lines.len(), 1, "{text}");
        }
        lines.last().unwrap().clone()
    };
    let set = |settings: Value| {
        let reply = cli(
            "exec",
            &format!("{account}/settings"),
            Some(json!({"op":"set","settings":settings})),
            0,
        );
        for (key, value) in settings.as_object().unwrap() {
            assert_eq!(&reply["settings"][key]["value"], value);
        }
    };
    let submit = |side: &str, quantity: &str| {
        cli(
            "exec",
            &format!("{account}/orders"),
            Some(
                json!({"op":"submit","instrument":"cfd/AAA","side":side,"quantity":quantity,"order_type":"market"}),
            ),
            0,
        )
    };
    let virtual_position = |state: &str, side: &str, quantity: &str| {
        let list = wait_positions(&server, positions, "tok-carol", |p| {
            p.iter().filter(|p| p["state"] != "closed").count() == 1
                && p.iter()
                    .any(|p| p["state"] == state && p["side"] == side && p["quantity"] == quantity)
        });
        let position = list.iter().find(|p| p["state"] == state).unwrap();
        assert_eq!(position["virtual"], true);
        assert_eq!(position["position_id"], "virtual-AAA");
        position.clone()
    };
    set(
        json!({"position_mode":"netting","netting_entries":"one_per_entry","warnings_confirm":"off"}),
    );
    for _ in 0..2 {
        assert_eq!(submit("buy", "10")["order"]["netting"]["status"], "filled");
    }
    let position = virtual_position("open", "long", "20");
    assert_eq!(position["position_ids"].as_array().unwrap().len(), 2);
    let read = cli("read", &format!("{account}/positions"), None, 0);
    assert_eq!(read["positions"].as_array().unwrap().len(), 1);
    assert_eq!(read["positions"][0]["quantity"], "20");
    submit("sell", "5");
    virtual_position("open", "long", "15");
    let cut = submit("sell", "20");
    assert_eq!(cut["order"]["netting"]["plan"]["cut"], "5");
    wait_positions(&server, positions, "tok-carol", |p| {
        !p.is_empty() && p.iter().all(|p| p["state"] == "closed")
    });
    set(json!({"reversal":"on"}));
    submit("buy", "10");
    let reversal = submit("sell", "15");
    assert_eq!(reversal["order"]["netting"]["status"], "filled");
    assert!(
        reversal["order"]["netting"]["plan"]["legs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|l| l["after_closes"] == true)
    );
    virtual_position("open", "short", "5");
    // An already crossed local buy stop triggers against the current short and closes it.
    let stop = cli(
        "exec",
        &format!("{account}/orders"),
        Some(
            json!({"op":"submit","instrument":"cfd/AAA","side":"buy","quantity":"5","order_type":"stop","trigger_price":"40.00"}),
        ),
        0,
    );
    let stop_id = stop["order"]["command_id"].as_str().unwrap();
    let filled = server.wait_order("tok-carol", "ACC-1", stop_id, |o| {
        o["netting"]["status"] == "filled"
    });
    assert_eq!(filled["netting"]["plan"]["origin"], "trigger");
    wait_positions(&server, positions, "tok-carol", |p| {
        !p.is_empty() && p.iter().all(|p| p["state"] == "closed")
    });
    // Raw hedging retains both sides, then switching joins them into one mixed position.
    set(json!({"position_mode":"raw"}));
    for (side, quantity) in [("buy", "10"), ("sell", "5")] {
        let order = submit(side, quantity);
        assert!(order["order"].get("netting").is_none());
        server.wait_order(
            "tok-carol",
            "ACC-1",
            order["order"]["command_id"].as_str().unwrap(),
            |o| o["state"] == "filled",
        );
    }
    let raw = wait_positions(&server, positions, "tok-carol", |p| {
        p.iter().filter(|p| p["state"] == "open").count() == 2
    });
    assert!(raw.iter().all(|p| p.get("virtual").is_none()));
    set(json!({"position_mode":"netting"}));
    let mixed = wait_positions(&server, positions, "tok-carol", |p| {
        p.iter().any(|p| p["state"] == "mixed")
    });
    let mixed = mixed.iter().find(|p| p["state"] == "mixed").unwrap();
    assert_eq!(mixed["sides"]["long"]["quantity"], "10");
    assert_eq!(mixed["sides"]["short"]["quantity"], "5");
    let refused = cli(
        "exec",
        &format!("{account}/orders"),
        Some(
            json!({"op":"submit","instrument":"cfd/AAA","side":"buy","quantity":"5","order_type":"market"}),
        ),
        6,
    );
    assert_eq!(refused["order"]["state"], "refused");
    assert!(refused.to_string().contains("mixed_position"));
    let keep = cli(
        "exec",
        &virtual_path,
        Some(json!({"op":"keep","side":"long"})),
        0,
    );
    assert!(tickbrew_proto::is_uuid(
        keep["order"]["command_id"].as_str().unwrap()
    ));
    assert_eq!(keep["order"]["netting"]["status"], "filled");
    virtual_position("open", "long", "10");
    // Exercise virtual close through the CLI as well as panic close.
    let closed = cli("exec", &virtual_path, Some(json!({"op":"close"})), 0);
    assert_eq!(closed["order"]["netting"]["status"], "filled");
    wait_positions(&server, positions, "tok-carol", |p| {
        !p.is_empty() && p.iter().all(|p| p["state"] == "closed")
    });
    submit("buy", "5");
    virtual_position("open", "long", "5");
    cli("clx", account, None, 0);
    wait_positions(&server, raw_positions, "tok-carol", |p| {
        p.iter().all(|p| p["state"] == "closed")
    });
    set(json!({"position_mode":"raw"}));
    let final_raw = cli("read", &format!("{account}/positions"), None, 0);
    let underlying = cli("read", &format!("{account}/raw_positions"), None, 0);
    assert_eq!(final_raw, underlying);
    assert!(
        final_raw["positions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|p| p["state"] == "closed" && p.get("virtual").is_none())
    );
}

#[test]
fn unknown_settings_child_matches_other_unknown_paths_before_dispatch() {
    let server = Server::real(None);
    for child in ["settings/child", "balance/child", "unknown/child"] {
        let path = format!("/v1/ns/adapter/sim/TickBrew/sim/SIM-001/{child}");
        let (status, body) = http(
            server.addr,
            "POST",
            &path,
            Some("dev-alice"),
            Some("not json"),
        );
        assert_eq!(status, 400, "{path}: {body}");
        assert_eq!(server.post(&path, "dev-alice", &json!({"op":"set"})).0, 404);
    }
    assert_eq!(lines_in(&server.command_log()), 0);
}

#[test]
#[ignore = "requires an empty Valkey server; set TICKBREW_TEST_VALKEY=host:port and run with --ignored"]
fn serve_cache_database_restores_resting_and_local_orders_over_http() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let addr = std::env::var("TICKBREW_TEST_VALKEY").expect("set TICKBREW_TEST_VALKEY=host:port");
    let (host, port) = addr.rsplit_once(':').expect("host:port");
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port: u16 = port.parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(&config, json!({
        "users":[{"name":"alice","token":"dev-alice"}],
        "accounts":[{"id":"SIM-001","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000000"}],
        "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}],
        "cache_database":{"type":"redis","host":host,"port":port}
    }).to_string()).unwrap();
    let args = vec![
        "--config".into(),
        config.to_str().unwrap().into(),
        "--state-dir".into(),
        dir.path().join("state").to_str().unwrap().into(),
    ];
    let mut first = Server::start(&args);
    assert_eq!(first.submit("dev-alice", "SIM-001", ID_A, "50.00").0, 202);
    first.wait_order("dev-alice", "SIM-001", ID_A, |o| o["state"] == "accepted");
    let orders = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";
    assert_eq!(first.post(orders, "dev-alice", &json!({"op":"submit","command_id":ID_B,"instrument":"cfd/SYN","side":"buy","order_type":"stop","quantity":"1","trigger_price":"150.00","custody":"local"})).0, 202);
    first.wait_order("dev-alice", "SIM-001", ID_B, |o| o["state"] == "emulated");
    first.terminate();
    let second = Server::start(&args);
    // The Gateway starts after hello; retained snapshots are consumed by its link task.
    second.wait_order("dev-alice", "SIM-001", ID_A, |o| o["state"] == "accepted");
    second.wait_order("dev-alice", "SIM-001", ID_B, |o| o["state"] == "emulated");
    let (status, body) = second.get(orders, Some("dev-alice"));
    assert_eq!(status, 200);
    let restored = body["orders"].as_array().unwrap();
    assert_eq!(restored.len(), 2, "{body}");
    for (id, custody, state) in [(ID_A, "venue", "accepted"), (ID_B, "local", "emulated")] {
        let order = restored
            .iter()
            .find(|o| o["command_id"] == id)
            .expect("restored command_id");
        assert_eq!(order["custody"], custody);
        assert_eq!(order["state"], state);
    }
    assert_eq!(
        second
            .post(
                &format!("{orders}/{ID_A}"),
                "dev-alice",
                &json!({"op":"cancel","command_id":ID_C})
            )
            .0,
        202
    );
    second.wait_order("dev-alice", "SIM-001", ID_A, |o| o["state"] == "canceled");
    let (_, body) = second.get(orders, Some("dev-alice"));
    assert_eq!(body["orders"].as_array().unwrap().len(), 2);
    assert!(
        body["orders"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["command_id"] == ID_B && o["state"] == "emulated")
    );
}

#[test]
fn clx_own_and_full_simulator_close_every_tickbrew_position() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    for authority in ["own", "full"] {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("gateway.json");
        std::fs::write(&config, CONFIG_FILE).unwrap();
        let server = Server::start_in(dir, &["--config".into(), config.to_str().unwrap().into()]);
        let path = "/v1/ns/adapter/sim/TickBrew/sim/ACC-1";
        assert_eq!(
            server
                .post(
                    &format!("{path}/settings"),
                    "tok-carol",
                    &json!({"op":"set", "command_id":ID_A, "settings":{"authority":authority}})
                )
                .0,
            200
        );
        market(&server, "tok-carol", "ACC-1", "AAA", "buy", "5", ID_B);
        let rows = wait_positions(&server, &format!("{path}/positions"), "tok-carol", |p| {
            !p.is_empty()
        });
        assert_eq!(rows[0]["owner"], "tickbrew");
        let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .args(["clx", "adapter:/sim/TickBrew/sim/ACC-1", "--yes"])
            .env("TICKBREW_SERVER", format!("http://{}", server.addr))
            .env("TICKBREW_TOKEN", "tok-carol")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        let lines: Vec<Value> = String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["outcome"], "closed");
        assert_eq!(lines[1]["type"], "clx_done");
        assert_eq!(lines[1]["counts"], json!({"closed":1}));
        let rows = wait_positions(&server, &format!("{path}/positions"), "tok-carol", |p| {
            p[0]["state"] == "closed"
        });
        assert_eq!(rows[0]["owner"], "tickbrew");
        assert_eq!(rows[0]["venue_avg_px_open"], Value::Null);
    }
}

#[test]
fn clx_cli_reports_left_counts_and_preserves_full_and_future_results() {
    for (outcomes, exit, expected_stderr) in [
        (
            vec![
                "left_unknown_owner",
                "left_external",
                "left_unknown_owner",
                "left_external",
            ],
            6,
            "tickbrew clx: left_unknown_owner: 1 positions and 1 orders stay open\ntickbrew clx: left_external: 1 positions and 1 orders stay open\n",
        ),
        (
            vec!["left_external"],
            0,
            "tickbrew clx: left_external: 1 positions and 0 orders stay open\n",
        ),
        (vec!["closed", "canceled", "filled"], 0, ""),
        (
            vec!["left_unknown_owner", "unknown"],
            5,
            "tickbrew clx: left_unknown_owner: 1 positions and 0 orders stay open\ntickbrew clx: the outcome is unknown; nothing was resent\n",
        ),
        (
            vec!["future_outcome"],
            5,
            "tickbrew clx: the outcome is unknown; nothing was resent\n",
        ),
    ] {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let results: Vec<Value> = outcomes.iter().enumerate().map(|(i, o)| json!({"account":CLX_PATH,"target":if i < 2 {"position"} else {"order"},"target_id":i.to_string(),"symbol":"SYN","child_command_id":"","outcome":o})).collect();
        std::thread::scope(|scope| {
            let expected = &results;
            let reply = scope.spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" { break; }
                    if let Some((key, value)) = line.split_once(':')
                        && key.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse::<usize>().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(request["op"], "panic_close");
                let body = json!({"command_id":request["command_id"],"accounts":[CLX_PATH],"complete":true,"results":expected}).to_string();
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
            });
            let out = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
                .env("TICKBREW_TOKEN", "test")
                .args([
                    "clx",
                    CLX_PATH,
                    "--yes",
                    "--server",
                    &format!("http://{addr}"),
                ])
                .output()
                .unwrap();
            reply.join().unwrap();
            assert_eq!(out.status.code(), Some(exit), "{out:?}");
            assert_eq!(String::from_utf8(out.stderr).unwrap(), expected_stderr);
            let lines: Vec<Value> = String::from_utf8(out.stdout)
                .unwrap()
                .lines()
                .map(|l| serde_json::from_str(l).unwrap())
                .collect();
            let offset = usize::from(exit == 5);
            assert_eq!(&lines[offset..offset + results.len()], results);
            assert_eq!(lines.len(), offset + results.len() + 1);
            assert_eq!(lines.last().unwrap()["type"], "clx_done");
        });
    }
}

#[test]
fn external_orders_cli_and_gateway_outcomes_and_auth() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("stub-ext.sock");
    let (_listener, stubs) = Stub::start(&socket);
    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    let mut stub = stubs.recv_timeout(Duration::from_secs(10)).unwrap();
    let account = "adapter:/sim/TickBrew/sim/SIM-001";
    let http_base = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001";

    let send_ext = |stub: &mut Stub,
                    id: &str,
                    state: tickbrew_proto::ExternalOrderState,
                    ts: u64,
                    cancel: Option<tickbrew_proto::ExternalCancel>| {
        stub.send(&EngineMessage::ExternalOrder {
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            order_id: id.into(),
            venue_order_id: Some(format!("V-{id}")),
            owner: tickbrew_proto::Owner::External,
            side: tickbrew_proto::Side::Buy,
            order_type: "limit".into(),
            quantity: "5".into(),
            filled_qty: "0".into(),
            price: Some("99.50".into()),
            trigger_price: None,
            state,
            reduce_only: false,
            cancel,
            ts_event: ts,
        });
    };

    // Announce 5 external orders to test every CLI outcome (canceled, rejected, refused, filled, unknown).
    for (id, ts) in [
        ("EXT-C", 100),
        ("EXT-R", 200),
        ("EXT-E", 300),
        ("EXT-F", 400),
        ("EXT-U", 500),
    ] {
        send_ext(
            &mut stub,
            id,
            tickbrew_proto::ExternalOrderState::Working,
            ts,
            None,
        );
    }

    // Wait until Gateway reports all 5 on read.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (status, body) = server.get(&format!("{http_base}/external_orders"), Some("dev-alice"));
        if status == 200
            && body["external_orders"]
                .as_array()
                .is_some_and(|a| a.len() == 5)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "external_orders not ready: {status} {body}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // `<account>/orders` stays empty.
    let (status, orders_body) = server.get(&format!("{http_base}/orders"), Some("dev-alice"));
    assert_eq!((status, orders_body["orders"].clone()), (200, json!([])));

    // Watch authorization through HTTP upgrade before bob has read right: anonymous -> 401, bob -> 403.
    let ws_upgrade_status = |path: &str, token: Option<&str>| -> u16 {
        let mut stream = std::net::TcpStream::connect(server.addr).unwrap();
        let protocols = match token {
            Some(t) => format!("tickbrew.v1, bearer.{t}"),
            None => "tickbrew.v1".to_owned(),
        };
        let req = format!(
            "GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: Upgrade\r\nupgrade: websocket\r\n\
             sec-websocket-version: 13\r\nsec-websocket-key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             sec-websocket-protocol: {protocols}\r\n\r\n"
        );
        stream.write_all(req.as_bytes()).unwrap();
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).unwrap();
        line.split(' ').nth(1).unwrap().parse().unwrap()
    };
    assert_eq!(
        ws_upgrade_status(&format!("{http_base}/external_orders"), None),
        401
    );
    assert_eq!(
        ws_upgrade_status(&format!("{http_base}/external_orders/EXT-C"), None),
        401
    );
    assert_eq!(
        ws_upgrade_status(&format!("{http_base}/external_orders"), Some("dev-bob")),
        403
    );
    assert_eq!(
        ws_upgrade_status(
            &format!("{http_base}/external_orders/EXT-C"),
            Some("dev-bob")
        ),
        403
    );

    // Grant bob read-only and verify authorization before dispatch.
    assert_eq!(
        server
            .post(
                http_base,
                "dev-alice",
                &json!({"op":"grant","user":"bob","rights":["read"]})
            )
            .0,
        200
    );
    assert_eq!(
        ws_upgrade_status(&format!("{http_base}/external_orders"), Some("dev-bob")),
        101
    );
    assert_eq!(
        ws_upgrade_status(
            &format!("{http_base}/external_orders/EXT-C"),
            Some("dev-bob")
        ),
        101
    );
    assert_eq!(
        server.get(&format!("{http_base}/external_orders"), None).0,
        401
    );
    assert_eq!(
        http(
            server.addr,
            "POST",
            &format!("{http_base}/external_orders/EXT-C"),
            None,
            Some(r#"{"op":"cancel","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01"}"#),
        )
        .0,
        401
    );
    assert_eq!(
        server
            .get(&format!("{http_base}/external_orders"), Some("dev-bob"))
            .0,
        200
    );
    assert_eq!(
        server
            .post(
                &format!("{http_base}/external_orders/EXT-C"),
                "dev-bob",
                &json!({"op":"cancel","command_id":ID_A})
            )
            .0,
        403
    );
    assert!(
        stub.commands.try_recv().is_err(),
        "denied exec must never reach the engine"
    );

    let run_cancel = |id: &str| {
        Command::new(env!("CARGO_BIN_EXE_tickbrew"))
            .args([
                "exec",
                "--timeout",
                "10",
                &format!("{account}/external_orders/{id}"),
                r#"{"op":"cancel"}"#,
            ])
            .env("TICKBREW_SERVER", format!("http://{}", server.addr))
            .env("TICKBREW_TOKEN", "dev-alice")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };

    // 1. canceled -> exit 0, order leaves list.
    let child = run_cancel("EXT-C");
    let cmd = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(cmd["type"], "cancel_external_order");
    assert_eq!(cmd["order_id"], "EXT-C");
    let cid = cmd["command_id"].as_str().unwrap().to_owned();
    assert!(tickbrew_proto::is_uuid(&cid));
    send_ext(
        &mut stub,
        "EXT-C",
        tickbrew_proto::ExternalOrderState::Canceled,
        150,
        Some(tickbrew_proto::ExternalCancel {
            command_id: cid,
            state: tickbrew_proto::ExternalCancelState::Pending,
            reason: None,
        }),
    );
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["external_order"]["state"], "canceled");

    // 2. rejected -> exit 6.
    let child = run_cancel("EXT-R");
    let cmd = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    let cid = cmd["command_id"].as_str().unwrap().to_owned();
    send_ext(
        &mut stub,
        "EXT-R",
        tickbrew_proto::ExternalOrderState::Working,
        250,
        Some(tickbrew_proto::ExternalCancel {
            command_id: cid,
            state: tickbrew_proto::ExternalCancelState::Rejected,
            reason: Some("venue refused".into()),
        }),
    );
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(6), "{out:?}");
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["external_order"]["cancel"]["state"], "rejected");

    // 3. refused (engine error) -> exit 6.
    let child = run_cancel("EXT-E");
    let cmd = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    let cid = cmd["command_id"].as_str().unwrap().to_owned();
    stub.send(&EngineMessage::Error {
        command_id: Some(cid),
        code: tickbrew_proto::ErrorCode::NotOwned,
        message: "order EXT-E is not owned by TickBrew".into(),
    });
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(6), "{out:?}");
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["external_order"]["cancel"]["state"], "refused");

    // 4. filled first -> exit 6.
    let child = run_cancel("EXT-F");
    let cmd = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    let cid = cmd["command_id"].as_str().unwrap().to_owned();
    send_ext(
        &mut stub,
        "EXT-F",
        tickbrew_proto::ExternalOrderState::Filled,
        450,
        Some(tickbrew_proto::ExternalCancel {
            command_id: cid,
            state: tickbrew_proto::ExternalCancelState::Pending,
            reason: None,
        }),
    );
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(6), "{out:?}");
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["external_order"]["state"], "filled");

    // 5. unknown (3 s Gateway deadline expires with no answer) -> exit 5, nothing resent.
    let child = run_cancel("EXT-U");
    let cmd_a = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    let cid_a = cmd_a["command_id"].as_str().unwrap().to_owned();
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(5), "{out:?}");
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["state"], "unknown");
    assert!(
        stub.commands.try_recv().is_err(),
        "nothing resent after unknown"
    );

    // Manual retry B after unknown A: engine refuses B with invalid_state (first cancel has no answer).
    // Gateway restores A as unknown with the engine's text, and the CLI that sent B exits 5 (never 6).
    let child = run_cancel("EXT-U");
    let cmd_b = stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    let cid_b = cmd_b["command_id"].as_str().unwrap().to_owned();
    assert_ne!(cid_b, cid_a);
    stub.send(&EngineMessage::Error {
        command_id: Some(cid_b),
        code: tickbrew_proto::ErrorCode::InvalidState,
        message: "order EXT-U is closed or a cancel is already in flight".into(),
    });
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(5), "{out:?}");
    let body: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(body["state"], "unknown");
    let (status, ext_u) = server.get(
        &format!("{http_base}/external_orders/EXT-U"),
        Some("dev-alice"),
    );
    assert_eq!(status, 200);
    assert_eq!(ext_u["external_order"]["cancel"]["command_id"], cid_a);
    assert_eq!(ext_u["external_order"]["cancel"]["state"], "unknown");
    assert_eq!(
        ext_u["external_order"]["cancel"]["reason"],
        "invalid_state: order EXT-U is closed or a cancel is already in flight"
    );

    // Venue answers A later -> order ends canceled and leaves the list.
    send_ext(
        &mut stub,
        "EXT-U",
        tickbrew_proto::ExternalOrderState::Canceled,
        550,
        Some(tickbrew_proto::ExternalCancel {
            command_id: cid_a,
            state: tickbrew_proto::ExternalCancelState::Pending,
            reason: None,
        }),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (status, ext_u) = server.get(
            &format!("{http_base}/external_orders/EXT-U"),
            Some("dev-alice"),
        );
        if status == 200 && ext_u["external_order"]["state"] == "canceled" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "EXT-U did not become canceled: {status} {ext_u}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // Ended orders (EXT-C, EXT-F, EXT-U) left the list; only EXT-R and EXT-E remain.
    let (status, list) = server.get(&format!("{http_base}/external_orders"), Some("dev-alice"));
    assert_eq!(status, 200);
    let ids: Vec<&str> = list["external_orders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["order_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["EXT-R", "EXT-E"]);

    // Link loss turns remaining external orders into `unknown`.
    stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
    drop(stub);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (status, list) = server.get(&format!("{http_base}/external_orders"), Some("dev-alice"));
        if status == 200
            && list["external_orders"]
                .as_array()
                .is_some_and(|a| a.len() == 2 && a.iter().all(|o| o["state"] == "unknown"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "did not become unknown after link loss: {list}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn cli_command(addr: std::net::SocketAddr, token: &str, args: &[&str]) -> std::process::Command {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_tickbrew"));
    cmd.args(args)
        .env_remove("TICKBREW_SERVER")
        .env_remove("TICKBREW_TOKEN")
        .env("TICKBREW_SERVER", format!("http://{addr}"))
        .env("TICKBREW_TOKEN", token)
        .stdin(std::process::Stdio::null());
    cmd
}

fn cli_run(addr: std::net::SocketAddr, token: &str, args: &[&str]) -> std::process::Output {
    let out = cli_command(addr, token, args)
        .output()
        .expect("run tickbrew");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!err.contains("panicked"), "the CLI panicked: {err}");
    out
}

fn one_json_line(bytes: &[u8], stream: &str) -> Value {
    let text = String::from_utf8_lossy(bytes);
    assert_eq!(
        text.lines().count(),
        1,
        "one {stream} line expected: {text:?}"
    );
    serde_json::from_str(text.trim()).unwrap()
}

struct CliWatch {
    child: std::process::Child,
    lines: std::sync::mpsc::Receiver<String>,
}

impl CliWatch {
    fn start(addr: std::net::SocketAddr, token: &str, path: &str) -> Self {
        let mut child = cli_command(addr, token, &["watch", path])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn tickbrew watch");
        let stdout = child.stdout.take().unwrap();
        let (tx, lines) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            use std::io::BufRead;
            for line in std::io::BufReader::new(stdout)
                .lines()
                .map_while(Result::ok)
            {
                let _ = tx.send(line);
            }
        });
        Self { child, lines }
    }

    fn next(&self) -> Value {
        let line = self
            .lines
            .recv_timeout(Duration::from_secs(10))
            .expect("watch line within 10 s");
        serde_json::from_str(&line).unwrap_or_else(|_| panic!("not JSON: {line:?}"))
    }
}

impl Drop for CliWatch {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn cli_read_of_a_simulated_account_link_reports_not_found() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);

    let link = cli_run(
        server.addr,
        "dev-alice",
        &["read", "adapter:/sim/TickBrew/sim/SIM-001/link"],
    );
    let other_404 = cli_run(
        server.addr,
        "dev-alice",
        &[
            "read",
            "adapter:/sim/TickBrew/sim/SIM-001/instruments/cfd/XYZ/quotes",
        ],
    );

    assert_eq!(link.status.code(), Some(3), "{link:?}");
    assert_eq!(link.status.code(), other_404.status.code());
    assert!(link.stdout.is_empty(), "{link:?}");
    assert!(other_404.stdout.is_empty(), "{other_404:?}");

    let link_err = one_json_line(&link.stderr, "stderr");
    let other_err = one_json_line(&other_404.stderr, "stderr");
    assert_eq!(
        link_err,
        json!({"error":{"code":"not_found","message":"no link reported yet"}})
    );
    assert_eq!(link_err["error"]["code"], other_err["error"]["code"]);
    let keys = |v: &Value| {
        v.as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<String>>()
    };
    assert_eq!(keys(&link_err), keys(&other_err));
    assert_eq!(keys(&link_err["error"]), keys(&other_err["error"]));
}

#[test]
fn cli_reads_and_watches_venue_link_and_sees_link_loss() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let account = "adapter:/sim/TickBrew/sim/SIM-001";
    let cli_path = "adapter:/sim/TickBrew/sim/SIM-001/link";
    let http_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";

    writeln!(
        stub.writer,
        "{}",
        json!({"v":1,"type":"account_link","account":"SIM-001","state":"catching_up","connected":true,"ts_event":5})
    )
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if server.get(http_path, Some("dev-alice")).0 == 200 {
            break;
        }
        assert!(Instant::now() < deadline, "initial link was not applied");
        std::thread::sleep(Duration::from_millis(10));
    }

    let initial_read = cli_run(server.addr, "dev-alice", &["read", cli_path]);
    assert_eq!(initial_read.status.code(), Some(0), "{initial_read:?}");
    assert!(initial_read.stderr.is_empty(), "{initial_read:?}");
    assert_eq!(
        one_json_line(&initial_read.stdout, "stdout"),
        json!({"path":account,"state":"catching_up","connected":true,"ts_event":5})
    );

    let mut watch = CliWatch::start(server.addr, "dev-alice", cli_path);
    assert_eq!(
        watch.next(),
        json!({"type":"link","path":account,"state":"catching_up","connected":true,"ts_event":5})
    );

    writeln!(
        stub.writer,
        "{}",
        json!({"v":1,"type":"account_link","account":"SIM-001","state":"current","connected":true,"ts_event":6})
    )
    .unwrap();
    assert_eq!(
        watch.next(),
        json!({"type":"link","path":account,"state":"current","connected":true,"ts_event":6})
    );

    stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
    drop(stub);
    assert_eq!(
        watch.next(),
        json!({"type":"link","path":account,"state":"unknown","connected":false,"ts_event":6})
    );

    let lost_read = cli_run(server.addr, "dev-alice", &["read", cli_path]);
    assert_eq!(lost_read.status.code(), Some(0), "{lost_read:?}");
    assert!(lost_read.stderr.is_empty(), "{lost_read:?}");
    assert_eq!(
        one_json_line(&lost_read.stdout, "stdout"),
        json!({"path":account,"state":"unknown","connected":false,"ts_event":6})
    );
    assert!(
        watch.child.try_wait().unwrap().is_none(),
        "watch exited unexpectedly"
    );
    assert!(
        watch.lines.try_recv().is_err(),
        "expected no extra link message after unknown"
    );
}

#[test]
fn cli_reads_and_watches_venue_link_after_an_account_rename() {
    let dir = tempfile::tempdir().unwrap();
    let (server, mut stub, _listener) = stub_server(dir.path());
    let old_cli_path = "adapter:/sim/TickBrew/sim/SIM-001/link";
    let account = "adapter:/sim/Renamed/sim/SIM-001";
    let cli_path = "adapter:/sim/Renamed/sim/SIM-001/link";
    let old_http_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/link";
    let http_path = "/v1/ns/adapter/sim/Renamed/sim/SIM-001/link";
    let wait_for_200 = |path: &str| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while server.get(path, Some("dev-alice")).0 != 200 {
            assert!(Instant::now() < deadline, "{path} was not served");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let link_line = |state: &str, ts_event: u64| json!({"v":1,"type":"account_link","account":"SIM-001","state":state,"connected":true,"ts_event":ts_event});

    writeln!(stub.writer, "{}", link_line("catching_up", 5)).unwrap();
    wait_for_200(old_http_path);
    let mut old_watch = CliWatch::start(server.addr, "dev-alice", old_cli_path);
    assert_eq!(
        old_watch.next(),
        json!({"type":"link","path":"adapter:/sim/TickBrew/sim/SIM-001","state":"catching_up","connected":true,"ts_event":5})
    );
    let mut renamed = EngineConfig::dev().account_infos().remove(0);
    renamed.broker = "Renamed".into();
    stub.send(&EngineMessage::AccountUpdate {
        account: renamed,
        instruments: EngineConfig::dev().instrument_infos(),
    });
    wait_for_200(http_path);

    // The watch that was open on the old name is told the new one, and ends well.
    assert_eq!(
        old_watch.next(),
        json!({"type":"closed","reason":"renamed","path":account})
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = old_watch.child.try_wait().unwrap() {
            break status;
        }
        assert!(Instant::now() < deadline, "the old watch did not exit");
        std::thread::sleep(Duration::from_millis(10));
    };
    assert_eq!(status.code(), Some(0));
    assert!(
        old_watch
            .lines
            .recv_timeout(Duration::from_secs(5))
            .is_err(),
        "a line after the closing message"
    );

    let kept = cli_run(server.addr, "dev-alice", &["read", cli_path]);
    assert_eq!(kept.status.code(), Some(0), "{kept:?}");
    assert!(kept.stderr.is_empty(), "{kept:?}");
    assert_eq!(
        one_json_line(&kept.stdout, "stdout"),
        json!({"path":account,"state":"catching_up","connected":true,"ts_event":5})
    );

    // Nobody owns the old name any more, and authorization runs before the account is looked up: `forbidden`,
    // as for any unknown account, so names cannot be enumerated.
    let old = cli_run(server.addr, "dev-alice", &["read", old_cli_path]);
    assert_eq!(old.status.code(), Some(3), "{old:?}");
    assert!(old.stdout.is_empty(), "{old:?}");
    assert_eq!(
        one_json_line(&old.stderr, "stderr")["error"]["code"],
        "forbidden"
    );

    let mut watch = CliWatch::start(server.addr, "dev-alice", cli_path);
    assert_eq!(
        watch.next(),
        json!({"type":"link","path":account,"state":"catching_up","connected":true,"ts_event":5})
    );
    writeln!(stub.writer, "{}", link_line("current", 6)).unwrap();
    assert_eq!(
        watch.next(),
        json!({"type":"link","path":account,"state":"current","connected":true,"ts_event":6})
    );

    stub.writer.shutdown(std::net::Shutdown::Both).unwrap();
    drop(stub);
    assert_eq!(
        watch.next(),
        json!({"type":"link","path":account,"state":"unknown","connected":false,"ts_event":6})
    );
    let lost = cli_run(server.addr, "dev-alice", &["read", cli_path]);
    assert_eq!(lost.status.code(), Some(0), "{lost:?}");
    assert!(lost.stderr.is_empty(), "{lost:?}");
    assert_eq!(
        one_json_line(&lost.stdout, "stdout"),
        json!({"path":account,"state":"unknown","connected":false,"ts_event":6})
    );
    assert!(
        watch.child.try_wait().unwrap().is_none(),
        "watch exited unexpectedly"
    );
}

#[test]
fn a_gateway_starting_against_a_running_engine_shows_existing_simulated_positions_once() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("engine.sock");
    let mut engine = std::process::Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("engine")
        .arg("--socket")
        .arg(&socket)
        .args(["--interval-ms", "50"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn engine");

    // Wait for the engine socket and connect as a raw client before the Gateway starts.
    let deadline = Instant::now() + Duration::from_secs(30);
    let stream = loop {
        if let Ok(s) = UnixStream::connect(&socket) {
            break s;
        }
        assert!(Instant::now() < deadline, "engine socket never appeared");
        std::thread::sleep(Duration::from_millis(50));
    };
    stream
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    let mut read_until = |pred: &dyn Fn(&[EngineMessage]) -> bool| -> Vec<EngineMessage> {
        let mut all = Vec::new();
        let limit = Instant::now() + Duration::from_secs(15);
        let mut line = String::new();
        while Instant::now() < limit {
            match reader.read_line(&mut line) {
                Ok(n) if n > 0 && line.ends_with('\n') => {
                    all.push(tickbrew_proto::decode_engine(&line).unwrap());
                    line.clear();
                    if pred(&all) {
                        return all;
                    }
                }
                _ => {}
            }
        }
        all
    };
    let send = |w: &mut UnixStream, msg: &tickbrew_proto::GatewayMessage| {
        writeln!(w, "{}", tickbrew_proto::encode_gateway(msg).unwrap()).unwrap();
    };
    read_until(&|m| m.iter().any(|x| matches!(x, EngineMessage::Quote { .. })));

    // Open a position on SIM-001 (stays open) and open+close a position on SIM-002.
    let market =
        |id: &str, account: &str, side: &str| tickbrew_proto::GatewayMessage::SubmitOrder {
            expires_at: None,
            command_id: id.into(),
            account: account.into(),
            symbol: "SYN".into(),
            side: side.into(),
            order_type: "market".into(),
            quantity: "1".into(),
            price: None,
            trigger_price: None,
            stop_in_market: tickbrew_proto::StopInMarket::Reject,
            custody: tickbrew_proto::Custody::Venue,
        };
    send(&mut writer, &market(ID_A, "SIM-001", "buy"));
    let opened1 = read_until(&|m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::PositionEvent {
                    account,
                    event: tickbrew_proto::PositionEventKind::Opened,
                    ..
                } if account == "SIM-001"
            )
        })
    });
    assert!(opened1.iter().any(|x| matches!(
        x,
        EngineMessage::PositionEvent {
            account,
            event: tickbrew_proto::PositionEventKind::Opened,
            ..
        } if account == "SIM-001"
    )));
    send(&mut writer, &market(ID_B, "SIM-002", "buy"));
    read_until(&|m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::PositionEvent {
                    account,
                    event: tickbrew_proto::PositionEventKind::Opened,
                    ..
                } if account == "SIM-002"
            )
        })
    });
    send(&mut writer, &market(ID_C, "SIM-002", "sell"));
    let closed2 = read_until(&|m| {
        m.iter().any(|x| {
            matches!(
                x,
                EngineMessage::PositionEvent {
                    account,
                    event: tickbrew_proto::PositionEventKind::Closed,
                    ..
                } if account == "SIM-002"
            )
        })
    });
    assert!(closed2.iter().any(|x| matches!(
        x,
        EngineMessage::PositionEvent {
            account,
            event: tickbrew_proto::PositionEventKind::Closed,
            ..
        } if account == "SIM-002"
    )));
    drop(reader);
    drop(writer);
    std::thread::sleep(Duration::from_millis(150));

    // Now start the Gateway against the already-running engine.
    let server = Server::start(&[
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    let sim1_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/positions";
    let sim2_path = "/v1/ns/adapter/sim/TickBrew/sim/SIM-002/positions";
    let deadline = Instant::now() + Duration::from_secs(5);
    let sim1 = loop {
        let (status, body) = server.get(sim1_path, Some("dev-alice"));
        if status == 200 && !body["positions"].as_array().is_some_and(Vec::is_empty)
            || Instant::now() >= deadline
        {
            break body;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let sim1_list = sim1["positions"].as_array().unwrap();
    assert_eq!(
        sim1_list.len(),
        1,
        "expected 1 SIM-001 position once: {sim1}"
    );
    assert_eq!(sim1_list[0]["state"], "open");
    assert_eq!(sim1_list[0]["side"], "long");
    assert_eq!(sim1_list[0]["quantity"], "1");

    let (status, sim2) = server.get(sim2_path, Some("dev-bob"));
    assert_eq!(status, 200, "{sim2}");
    let sim2_list = sim2["positions"].as_array().unwrap();
    assert_eq!(
        sim2_list.len(),
        1,
        "expected 1 closed SIM-002 position: {sim2}"
    );
    assert_eq!(
        sim2_list[0]["state"], "closed",
        "closed position must never show as open: {sim2}"
    );
    assert_eq!(sim2_list[0]["side"], "flat");
    assert_eq!(sim2_list[0]["quantity"], "0");

    // Closing SIM-001 through the Gateway updates the same record without creating a duplicate.
    let pos_id = sim1_list[0]["position_id"].as_str().unwrap().to_owned();
    let close_id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b99";
    let (status, body) = server.post(
        &format!("{sim1_path}/{pos_id}"),
        "dev-alice",
        &json!({"op":"close","command_id":close_id}),
    );
    assert_eq!(status, 202, "{body}");
    let deadline = Instant::now() + Duration::from_secs(10);
    let after = loop {
        let (_, body) = server.get(sim1_path, Some("dev-alice"));
        if body["positions"]
            .as_array()
            .is_some_and(|p| p.len() == 1 && p[0]["state"] == "closed")
            || Instant::now() >= deadline
        {
            break body;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(after["positions"].as_array().unwrap().len(), 1, "{after}");
    assert_eq!(after["positions"][0]["state"], "closed", "{after}");

    let _ = engine.kill();
    let _ = engine.wait();
}
