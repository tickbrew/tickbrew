//! Namespace v2 (`docs/namespace-v2.md`) through the public HTTP and WebSocket interface: a real `tickbrew serve`
//! in front of a stub engine whose `hello` announces accounts the way an adapter other than `sim` would (name
//! parts with spaces, a venue symbol with a slash), so nothing here depends on the simulated naming.
//!
//! Scratch state lives in `tempfile` directories under the system temp dir.

mod common;

use std::{
    io::{BufRead, BufReader, Write},
    os::unix::net::{UnixListener, UnixStream},
    path::Path,
    sync::mpsc,
    time::Duration,
};

use common::*;
use serde_json::{Value, json};
use tickbrew_proto::{AccountInfo, EngineMessage, InstrumentInfo, encode_engine};

const ALICE: &str = "tok-alice";
const BOB: &str = "tok-bob";
const CONFIG: &str = r#"{
  "users":[{"name":"alice","token":"tok-alice"},{"name":"bob","token":"tok-bob"}],
  "accounts":[
    {"id":"CT-1","owner":"alice","oms":"hedging","currency":"USD","starting_balance":"1000"},
    {"id":"CT-2","owner":"bob","oms":"netting","currency":"USD","starting_balance":"1000"},
    {"id":"SIM-9","owner":"alice","oms":"netting","currency":"USD","starting_balance":"1000"}],
  "instruments":[
    {"symbol":"EURUSD","tick_size":"0.00001","size_increment":"1000","quote_currency":"USD",
     "start_price":"1.08000","top_size":"1000000"}]}"#;

const CT1: &str = "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/10161651";
const CT2: &str = "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/20000002";
const SIM9: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-9";
const CT1_NAME: &str = "adapter:/cTrader/Fusion%20Markets/demo/10161651";

fn account(id: &str, adapter: &str, broker: &str, environment: &str, number: &str) -> AccountInfo {
    AccountInfo {
        account: id.into(),
        adapter: adapter.into(),
        broker: broker.into(),
        environment: environment.into(),
        number: number.into(),
        oms: if id == "CT-1" { "hedging" } else { "netting" }.into(),
        currency: "USD".into(),
    }
}

fn instrument(symbol: &str, kind: &str, description: Option<&str>, accounts: &[&str]) -> InstrumentInfo {
    InstrumentInfo {
        symbol: symbol.into(),
        kind: kind.into(),
        tick_size: "0.00001".into(),
        price_precision: 5,
        size_increment: "1000".into(),
        size_precision: 0,
        quote_currency: "USD".into(),
        lot_size: Some("100000".into()),
        description: description.map(str::to_owned),
        attributes: description
            .map(|_| {
                [
                    ("asset_class".to_owned(), "Forex".to_owned()),
                    ("category".to_owned(), "Majors".to_owned()),
                ]
                .into()
            })
            .unwrap_or_default(),
        accounts: accounts.iter().map(|a| (*a).to_owned()).collect(),
    }
}

fn hello() -> EngineMessage {
    EngineMessage::Hello {
        engine: "stub".into(),
        version: "0".into(),
        nautilus: "0".into(),
        accounts: vec![
            account("CT-1", "cTrader", "Fusion Markets", "demo", "10161651"),
            account("CT-2", "cTrader", "Fusion Markets", "demo", "20000002"),
            account("SIM-9", "sim", "TickBrew", "sim", "SIM-9"),
        ],
        instruments: vec![instrument(
            "EURUSD",
            "cfd",
            Some("Euro vs US Dollar"),
            &["CT-1", "CT-2", "SIM-9"],
        )],
    }
}

/// A stub engine: says `hello`, records the commands it gets and sends whatever a test tells it to.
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
            writeln!(writer, "{}", encode_engine(&hello()).unwrap()).unwrap();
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
                    Some("submit_order" | "cancel_order" | "modify_order")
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

    fn quote(&mut self, account: Option<&str>, bid: &str, ask: &str) {
        self.send(&EngineMessage::Quote {
            account: account.map(str::to_owned),
            symbol: "EURUSD".into(),
            bid: bid.into(),
            ask: ask.into(),
            bid_size: "1000000".into(),
            ask_size: "1000000".into(),
            ts_event: 1_765_000_000_000_000_000,
        });
    }
}

struct Setup {
    server: Server,
    stub: Stub,
    _dir: tempfile::TempDir,
    _listener: UnixListener,
}

fn setup() -> Setup {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("gateway.json");
    std::fs::write(&config, CONFIG).unwrap();
    let socket = dir.path().join("stub.sock");
    let (listener, stubs) = Stub::start(&socket);
    let server = Server::start(&[
        "--config".into(),
        config.to_str().unwrap().into(),
        "--no-spawn-engine".into(),
        "--engine-socket".into(),
        socket.to_str().unwrap().into(),
    ]);
    let stub = stubs.recv_timeout(Duration::from_secs(10)).unwrap();
    Setup {
        server,
        stub,
        _dir: dir,
        _listener: listener,
    }
}

fn code(body: &Value) -> Option<&str> {
    body["error"]["code"].as_str()
}

/// An `account_update` that gives CT-1 more instruments (a venue symbol with a slash among them) and keeps
/// its name; what an adapter sends once it has resolved the account's symbols.
fn grow_ct1(stub: &mut Stub, broker: &str) {
    let ids = ["CT-1"];
    stub.send(&EngineMessage::AccountUpdate {
        account: account("CT-1", "cTrader", broker, "demo", "10161651"),
        instruments: vec![
            instrument("EURUSD", "cfd", Some("Euro vs US Dollar"), &ids),
            instrument("EUR", "cfd", Some("Euro index"), &ids),
            instrument("XEUR", "cfd", None, &ids),
            instrument("BTC/USD", "currency_pair", Some("Bitcoin vs US Dollar"), &ids),
        ],
    });
}

fn wait_status(server: &Server, path: &str, token: &str, want: u16) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = server.get(path, Some(token));
        if status == want {
            return body;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{path}: wanted {want}, last {status} {body}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn listing_levels_show_only_children_that_lead_to_a_readable_account() {
    let s = setup();
    let get = |path: &str, token: &str| s.server.get(path, Some(token));
    // The root and every level above an account list only what the caller can read.
    assert_eq!(
        get("/v1/ns/adapter", ALICE),
        (
            200,
            json!({"path":"adapter:/","children":[
                {"name":"cTrader","path":"adapter:/cTrader"},
                {"name":"sim","path":"adapter:/sim"}]})
        )
    );
    assert_eq!(get("/v1/ns/adapter/", ALICE).1["path"], "adapter:/", "the root with a trailing slash");
    assert_eq!(
        get("/v1/ns/adapter/cTrader", ALICE).1,
        json!({"path":"adapter:/cTrader","children":[
            {"name":"Fusion Markets","path":"adapter:/cTrader/Fusion%20Markets"}]})
    );
    assert_eq!(
        get("/v1/ns/adapter/cTrader/Fusion%20Markets", ALICE).1,
        json!({"path":"adapter:/cTrader/Fusion%20Markets","children":[
            {"name":"demo","path":"adapter:/cTrader/Fusion%20Markets/demo"}]})
    );
    assert_eq!(
        get("/v1/ns/adapter/cTrader/Fusion%20Markets/demo", ALICE).1,
        json!({"path":"adapter:/cTrader/Fusion%20Markets/demo","children":[
            {"name":"10161651","path":"adapter:/cTrader/Fusion%20Markets/demo/10161651"}]}),
        "alice does not see bob's account 20000002"
    );
    // Bob sees his own account and nothing of alice's.
    assert_eq!(
        get("/v1/ns/adapter", BOB).1,
        json!({"path":"adapter:/","children":[{"name":"cTrader","path":"adapter:/cTrader"}]})
    );
    assert_eq!(
        get("/v1/ns/adapter/cTrader/Fusion%20Markets/demo", BOB).1["children"],
        json!([{"name":"20000002","path":"adapter:/cTrader/Fusion%20Markets/demo/20000002"}])
    );
    // A level nobody can read is empty, whether or not it exists: nothing to enumerate.
    for path in ["/v1/ns/adapter/sim", "/v1/ns/adapter/nothing/here"] {
        assert_eq!(get(path, BOB).1["children"], json!([]), "{path}");
    }
    // A grant makes the account (and the levels above it) visible.
    let (status, _) = s.server.post(
        SIM9,
        ALICE,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    assert_eq!(
        get("/v1/ns/adapter", BOB).1["children"],
        json!([{"name":"cTrader","path":"adapter:/cTrader"},{"name":"sim","path":"adapter:/sim"}])
    );
    // Listing levels are read only.
    let (status, err) = s.server.post("/v1/ns/adapter/cTrader", ALICE, &json!({"op":"submit"}));
    assert_eq!((status, code(&err)), (404, Some("not_found")));
}

#[test]
fn segments_are_percent_encoded_and_decoded_to_one_canonical_name() {
    let mut s = setup();
    grow_ct1(&mut s.stub, "Fusion Markets");
    let btc = format!("{CT1}/instruments/currency_pair/BTC%2FUSD");
    let entry = wait_status(&s.server, &btc, ALICE, 200);
    assert_eq!(
        entry,
        json!({"path":format!("{CT1_NAME}/instruments/currency_pair/BTC%2FUSD"),
               "symbol":"BTC/USD","kind":"currency_pair","description":"Bitcoin vs US Dollar",
               "quote_currency":"USD","price_precision":5,"tick_size":"0.00001","size_increment":"1000",
               "lot_size":"100000",
               "attributes":{"asset_class":"Forex","category":"Majors"}})
    );
    // Another spelling of the same segments (lower-case hex, an escaped unreserved letter) is the same object.
    for spelling in [
        "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/10161651/instruments/currency_pair/BTC%2fUSD",
        "/v1/ns/adapter/%63Trader/Fusion%20Markets/demo/10161651/instruments/currency_pair/BTC%2FUSD",
    ] {
        assert_eq!(s.server.get(spelling, Some(ALICE)), (200, entry.clone()), "{spelling}");
    }
    // A raw slash splits the segment: that names another (unknown) object.
    let (status, _) = s.server.get(
        &format!("{CT1}/instruments/currency_pair/BTC/USD"),
        Some(ALICE),
    );
    assert_eq!(status, 404);
    // Empty segments and malformed escapes are 400 invalid, for every operation.
    for path in [
        "/v1/ns/adapter//cTrader",
        "/v1/ns/adapter/cTrader//demo",
        "/v1/ns/adapter/cTrader/",
        "/v1/ns/adapter/cTrader/%zz",
        "/v1/ns/adapter/cTrader/%FF",
    ] {
        let (status, body) = s.server.get(path, Some(ALICE));
        assert_eq!((status, code(&body)), (400, Some("invalid")), "{path}");
        let (status, body) = s.server.post(path, ALICE, &json!({"op":"submit"}));
        assert_eq!((status, code(&body)), (400, Some("invalid")), "POST {path}");
    }
    // The account name itself, as the account read reports it.
    let (_, info) = s.server.get(CT1, Some(ALICE));
    assert_eq!(
        info,
        json!({"path":CT1_NAME,"adapter":"cTrader","broker":"Fusion Markets","environment":"demo",
               "account":"10161651","owner":"alice","oms":"hedging","currency":"USD","grants":[]})
    );
}

#[test]
fn instruments_list_and_entries_omit_what_the_adapter_did_not_report() {
    let mut s = setup();
    grow_ct1(&mut s.stub, "Fusion Markets");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let list = loop {
        let (_, l) = s.server.get(&format!("{CT1}/instruments"), Some(ALICE));
        if l["instruments"].as_array().is_some_and(|i| i.len() == 4) || std::time::Instant::now() > deadline {
            break l;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let symbols: Vec<_> = list["instruments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["symbol"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(symbols, ["EURUSD", "EUR", "XEUR", "BTC/USD"]);
    let xeur = s.server.get(&format!("{CT1}/instruments/cfd/XEUR"), Some(ALICE));
    assert_eq!(
        xeur,
        (
            200,
            json!({"path":format!("{CT1_NAME}/instruments/cfd/XEUR"),"symbol":"XEUR","kind":"cfd",
                   "quote_currency":"USD","price_precision":5,"tick_size":"0.00001",
                   "size_increment":"1000","lot_size":"100000"}),
        ),
        "no description and no attributes are invented"
    );
    for tail in ["instruments/cfd/NOPE", "instruments/future/EURUSD"] {
        let (status, err) = s.server.get(&format!("{CT1}/{tail}"), Some(ALICE));
        assert_eq!((status, code(&err)), (404, Some("not_found")), "{tail}");
    }
    // Instruments are read only, for bob without a grant they are 403.
    assert_eq!(s.server.get(&format!("{CT1}/instruments"), Some(BOB)).0, 403);
    let (status, _) = s.server.post(&format!("{CT1}/instruments"), ALICE, &json!({"op":"submit"}));
    assert_eq!(status, 400, "an op that does not belong to the path");
}

#[test]
fn quotes_belong_to_the_account_that_trades_the_instrument_and_need_its_read_right() {
    let mut s = setup();
    let ct1_quotes = format!("{CT1}/instruments/cfd/EURUSD/quotes");
    let ct2_quotes = format!("{CT2}/instruments/cfd/EURUSD/quotes");
    // Before the first quote: 404; the instrument is known, so it is not a 403 or an unknown instrument.
    let (status, err) = s.server.get(&ct1_quotes, Some(ALICE));
    assert_eq!((status, code(&err)), (404, Some("not_found")));
    // A watch gets the quote that arrives, with the canonical name of the instrument.
    let mut watch = s.server.ws(&ct1_quotes, ALICE);
    s.stub.quote(Some("CT-1"), "1.08000", "1.08010");
    let quote = watch.next_of_type("quote", Duration::from_secs(10));
    assert_eq!(
        quote,
        json!({"type":"quote","path":format!("{CT1_NAME}/instruments/cfd/EURUSD"),
               "bid":"1.08000","ask":"1.08010","bid_size":"1000000","ask_size":"1000000",
               "ts_event":1_765_000_000_000_000_000u64})
    );
    let last = wait_status(&s.server, &ct1_quotes, ALICE, 200);
    assert_eq!(last["bid"], "1.08000");
    // A quote that names its account does not reach the others.
    assert_eq!(s.server.get(&ct2_quotes, Some(BOB)).0, 404);
    // Zero spread is valid; a quote that names no account applies to every account trading the symbol.
    s.stub.quote(None, "1.08500", "1.08500");
    let last = loop {
        let (status, body) = s.server.get(&ct2_quotes, Some(BOB));
        if status == 200 {
            break body;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!((last["bid"].clone(), last["ask"].clone()), (json!("1.08500"), json!("1.08500")));
    assert_eq!(
        last["path"],
        "adapter:/cTrader/Fusion%20Markets/demo/20000002/instruments/cfd/EURUSD"
    );
    // No public market data: bob cannot read alice's quotes until she grants him her account.
    let (status, err) = s.server.get(&ct1_quotes, Some(BOB));
    assert_eq!((status, code(&err)), (403, Some("forbidden")));
    assert!(matches!(
        Ws::open(s.server.addr, &ct1_quotes, BOB),
        Err(tungstenite::Error::Http(r)) if r.status() == 403
    ));
    let (status, _) = s.server.post(CT1, ALICE, &json!({"op":"grant","user":"bob","rights":["read"]}));
    assert_eq!(status, 200);
    let mut bob_watch = s.server.ws(&ct1_quotes, BOB);
    assert_eq!(bob_watch.next_of_type("quote", Duration::from_secs(5))["type"], "quote");
    assert_eq!(s.server.get(&ct1_quotes, Some(BOB)).0, 200, "a grantee reads the quotes");
    // Revoking closes the grantee's quote watch.
    let (status, _) = s.server.post(CT1, ALICE, &json!({"op":"revoke","user":"bob"}));
    assert_eq!(status, 200);
    let mut closed = false;
    for _ in 0..10 {
        match bob_watch.next(Duration::from_secs(2)) {
            Frame::Json(v) if v["type"] == "closed" => {
                assert_eq!(v["reason"], "grant_revoked");
                closed = true;
            }
            Frame::Close(code) => {
                assert_eq!(code, Some(4403));
                break;
            }
            _ => {}
        }
    }
    assert!(closed, "the revoked watch got the closing message");
    // Quotes are not executable, and an unknown instrument is 404.
    let (status, _) = s.server.post(&ct1_quotes, ALICE, &json!({"op":"submit"}));
    assert_eq!(status, 400);
    assert_eq!(
        s.server.get(&format!("{CT1}/instruments/cfd/NOPE/quotes"), Some(ALICE)).0,
        404
    );
}

#[test]
fn balance_is_read_and_watched_once_the_engine_reports_it() {
    let mut s = setup();
    let balance = format!("{CT1}/balance");
    let (status, err) = s.server.get(&balance, Some(ALICE));
    assert_eq!((status, code(&err)), (404, Some("not_found")), "absent until reported");
    let mut watch = s.server.ws(&balance, ALICE);
    s.stub.send(&EngineMessage::AccountBalance {
        account: "CT-1".into(),
        currency: "USD".into(),
        balance: "1000.00".into(),
        ts_event: 7,
    });
    assert_eq!(
        watch.next_of_type("balance", Duration::from_secs(10)),
        json!({"type":"balance","path":CT1_NAME,"currency":"USD","balance":"1000.00","ts_event":7})
    );
    assert_eq!(
        wait_status(&s.server, &balance, ALICE, 200),
        json!({"path":CT1_NAME,"currency":"USD","balance":"1000.00","ts_event":7})
    );
    // A watch that opens later starts with the last balance; a change is delivered.
    let mut late = s.server.ws(&balance, ALICE);
    assert_eq!(late.next_of_type("balance", Duration::from_secs(5))["balance"], "1000.00");
    s.stub.send(&EngineMessage::AccountBalance {
        account: "CT-1".into(),
        currency: "USD".into(),
        balance: "1010.50".into(),
        ts_event: 9,
    });
    assert_eq!(late.next_of_type("balance", Duration::from_secs(10))["balance"], "1010.50");
    // It is alice's: bob gets 403 for it, and the balance of another account stays separate.
    assert_eq!(s.server.get(&balance, Some(BOB)).0, 403);
    assert_eq!(s.server.get(&format!("{CT2}/balance"), Some(BOB)).0, 404);
    // Balances are read and watched only.
    let (status, _) = s.server.post(&balance, ALICE, &json!({"op":"submit"}));
    assert_eq!(status, 400);
}

#[test]
fn search_ranks_filters_limits_and_only_finds_what_the_caller_can_read() {
    let mut s = setup();
    grow_ct1(&mut s.stub, "Fusion Markets");
    let search = |query: &str, token: &str| s.server.get(&format!("/v1/ns/search?{query}"), Some(token));
    let paths = |body: &Value| -> Vec<String> {
        body["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["path"].as_str().unwrap().to_owned())
            .collect()
    };
    // Wait for the update: the BTC/USD instrument exists.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while paths(&search("q=btc", ALICE).1).is_empty() {
        assert!(std::time::Instant::now() < deadline, "the account update never arrived");
        std::thread::sleep(Duration::from_millis(50));
    }
    // Ranking: exact (EUR), then prefix (EURUSD on two accounts, by path), then substring (XEUR).
    let (status, body) = search("q=eur&kind=instrument", ALICE);
    assert_eq!(status, 200);
    assert_eq!(
        paths(&body),
        [
            format!("{CT1_NAME}/instruments/cfd/EUR"),
            format!("{CT1_NAME}/instruments/cfd/EURUSD"),
            "adapter:/sim/TickBrew/sim/SIM-9/instruments/cfd/EURUSD".to_owned(),
            format!("{CT1_NAME}/instruments/cfd/XEUR"),
        ]
    );
    assert_eq!(body["truncated"], false);
    assert_eq!(
        body["results"][1],
        json!({"path":format!("{CT1_NAME}/instruments/cfd/EURUSD"),"kind":"instrument",
               "title":"EURUSD \u{2014} Euro vs US Dollar","adapter":"cTrader","broker":"Fusion Markets",
               "environment":"demo"})
    );
    // Case-insensitive, and a match in the title counts (the description names the dollar).
    assert_eq!(paths(&search("q=EUR&kind=instrument", ALICE).1), paths(&body));
    assert!(paths(&search("q=bitcoin", ALICE).1).iter().any(|p| p.ends_with("BTC%2FUSD")));
    // An empty q lists everything readable of the filtered kinds, accounts first by path.
    let (_, all) = search("", ALICE);
    assert_eq!(
        paths(&all).iter().filter(|p| !p.contains("/instruments/")).collect::<Vec<_>>(),
        [CT1_NAME, "adapter:/sim/TickBrew/sim/SIM-9"]
    );
    // Filters are exact and optional.
    let kinds = |body: &Value| -> Vec<String> {
        body["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["kind"].as_str().unwrap().to_owned())
            .collect()
    };
    assert!(kinds(&search("kind=account", ALICE).1).iter().all(|k| k == "account"));
    assert_eq!(paths(&search("kind=account", ALICE).1), [CT1_NAME, "adapter:/sim/TickBrew/sim/SIM-9"]);
    assert!(
        paths(&search("kind=instrument&adapter=sim", ALICE).1)
            .iter()
            .all(|p| p.starts_with("adapter:/sim/"))
    );
    assert_eq!(paths(&search("kind=account&environment=sim", ALICE).1), ["adapter:/sim/TickBrew/sim/SIM-9"]);
    assert_eq!(
        paths(&search("instrument_kind=currency_pair", ALICE).1),
        [format!("{CT1_NAME}/instruments/currency_pair/BTC%2FUSD")]
    );
    assert_eq!(paths(&search("adapter=CTRADER", ALICE).1), Vec::<String>::new(), "exact, case-sensitive");
    // limit and truncated.
    let (_, limited) = search("q=eur&kind=instrument&limit=2", ALICE);
    assert_eq!(paths(&limited).len(), 2);
    assert_eq!(limited["truncated"], true);
    assert_eq!(paths(&limited), paths(&body)[..2]);
    let (_, exact) = search("q=eur&kind=instrument&limit=4", ALICE);
    assert_eq!((paths(&exact).len(), exact["truncated"].clone()), (4, json!(false)));
    assert_eq!(search("limit=200", ALICE).0, 200);
    assert_eq!(search("limit=1", ALICE).0, 200);
    for bad in ["limit=0", "limit=201", "limit=-1", "limit=abc", "limit=", "limit=1.5", "kind=order"] {
        let (status, err) = search(bad, ALICE);
        assert_eq!((status, code(&err)), (400, Some("invalid")), "{bad}");
    }
    // Only readable results: bob finds his account and its instrument, nothing of alice's.
    let (_, bob) = search("", BOB);
    assert_eq!(
        paths(&bob),
        [
            "adapter:/cTrader/Fusion%20Markets/demo/20000002".to_owned(),
            "adapter:/cTrader/Fusion%20Markets/demo/20000002/instruments/cfd/EURUSD".to_owned(),
        ]
    );
    assert!(paths(&search("q=btc", BOB).1).is_empty());
    assert!(paths(&search("q=10161651", BOB).1).is_empty(), "another user's account number is not found");
    // A grant makes the account (and its instruments) findable.
    let (status, _) = s.server.post(CT1, ALICE, &json!({"op":"grant","user":"bob","rights":["read"]}));
    assert_eq!(status, 200);
    assert!(paths(&search("q=btc", BOB).1).iter().any(|p| p.ends_with("BTC%2FUSD")));
    // Search is read only and needs a token.
    assert_eq!(s.server.get("/v1/ns/search", None).0, 401);
    let (status, _) = s.server.post("/v1/ns/search", ALICE, &json!({"op":"submit"}));
    assert_eq!(status, 404);
    assert_eq!(s.server.get("/v1/ns/search/x", Some(ALICE)).0, 404);
}

#[test]
fn an_unknown_account_and_a_foreign_one_are_the_same_403() {
    let s = setup();
    let unknown = "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/99999999";
    for tail in ["", "/balance", "/orders", "/positions", "/instruments", "/instruments/cfd/EURUSD/quotes"] {
        let foreign = s.server.get(&format!("{CT1}{tail}"), Some(BOB));
        let missing = s.server.get(&format!("{unknown}{tail}"), Some(BOB));
        assert_eq!(foreign.0, 403, "{tail}");
        assert_eq!(foreign.1["error"]["code"], "forbidden");
        // The message differs only by the path it echoes.
        let message = |r: &(u16, Value), name: &str| {
            r.1["error"]["message"].as_str().unwrap().replace(name, "<NAME>")
        };
        assert_eq!(
            message(&foreign, "/adapter/cTrader/Fusion%20Markets/demo/10161651"),
            message(&missing, "/adapter/cTrader/Fusion%20Markets/demo/99999999"),
            "{tail}"
        );
        // The owner of nothing is refused too: nobody owns an unknown name.
        assert_eq!(s.server.get(&format!("{unknown}{tail}"), Some(ALICE)).0, 403, "{tail}");
    }
    // Exec and watch alike, with a body that would otherwise be invalid.
    for path in [CT1, unknown] {
        let (status, err) = s.server.post(&format!("{path}/orders"), BOB, &json!({"x":1}));
        assert_eq!((status, code(&err)), (403, Some("forbidden")), "{path}");
        assert!(matches!(
            Ws::open(s.server.addr, &format!("{path}/orders"), BOB),
            Err(tungstenite::Error::Http(r)) if r.status() == 403
        ));
    }
}

#[test]
fn v1_paths_are_gone_and_users_me_names_the_caller() {
    let s = setup();
    for path in [
        "/v1/ns/accounts",
        "/v1/ns/accounts/CT-1",
        "/v1/ns/accounts/CT-1/orders",
        "/v1/ns/accounts/CT-1/positions",
        "/v1/ns/market/EURUSD/quotes",
    ] {
        let (status, err) = s.server.get(path, Some(ALICE));
        assert_eq!((status, code(&err)), (404, Some("not_found")), "{path}");
        let (status, _) = s.server.post(path, ALICE, &json!({"op":"submit"}));
        assert_eq!(status, 404, "POST {path}");
    }
    assert_eq!(s.server.get("/v1/ns/users/me", Some(ALICE)), (200, json!({"user":"alice"})));
    assert_eq!(s.server.get("/v1/whoami", Some(ALICE)), (200, json!({"user":"alice"})));
    assert_eq!(s.server.get("/v1/ns/users", Some(ALICE)).0, 404);
    assert_eq!(s.server.get("/v1/ns/users/bob", Some(ALICE)).0, 404);
    assert_eq!(s.server.get("/v1/ns/users/me", None).0, 401);
    let (status, _) = s.server.post("/v1/ns/users/me", ALICE, &json!({"op":"submit"}));
    assert_eq!(status, 404);
}

#[test]
fn submit_names_the_instrument_relative_to_the_account_and_records_carry_the_account_path() {
    let mut s = setup();
    grow_ct1(&mut s.stub, "Fusion Markets");
    wait_status(&s.server, &format!("{CT1}/instruments/currency_pair/BTC%2FUSD"), ALICE, 200);
    let orders = format!("{CT1}/orders");
    let id = ID_A;
    let submit = |fields: Value| {
        let mut body = json!({"op":"submit","command_id":id,"side":"buy","order_type":"limit",
                              "quantity":"1000","price":"1.08000"});
        body.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
        s.server.post(&orders, ALICE, &body)
    };
    // The v1 `symbol` field is gone; the kind must be the one the account's instrument has; the symbol is one
    // percent-encoded segment.
    for bad in [
        json!({"symbol":"EURUSD"}),
        json!({"instrument":"EURUSD"}),
        json!({"instrument":"currency_pair/EURUSD"}),
        json!({"instrument":"cfd/NOPE"}),
        json!({"instrument":"cfd/"}),
        json!({"instrument":"/EURUSD"}),
        json!({"instrument":"currency_pair/BTC/USD"}),
        json!({"instrument":"cfd/EURUSD","price":"1.080001"}),
    ] {
        let (status, err) = submit(bad.clone());
        assert_eq!((status, code(&err)), (400, Some("invalid")), "{bad}");
    }
    assert!(s.stub.commands.try_recv().is_err(), "refused submits never reached the engine");
    // A venue symbol with a slash travels as the raw symbol to the engine, with the account id of the wire.
    let (status, body) = submit(json!({"instrument":"currency_pair/BTC%2FUSD"}));
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["order"]["path"], CT1_NAME);
    assert_eq!(body["order"]["symbol"], "BTC/USD");
    assert!(body["order"].get("account").is_none(), "the v1 `account` field is replaced by `path`");
    let sent = s.stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        (sent["type"].clone(), sent["account"].clone(), sent["symbol"].clone()),
        (json!("submit_order"), json!("CT-1"), json!("BTC/USD"))
    );
    // The order lives under the account's canonical name; another account does not see it.
    let (_, list) = s.server.get(&orders, Some(ALICE));
    assert_eq!(list["orders"][0]["path"], CT1_NAME);
    let (status, one) = s.server.get(&format!("{orders}/{id}"), Some(ALICE));
    assert_eq!((status, one["order"]["command_id"].clone()), (200, json!(id)));
    assert_eq!(s.server.get(&format!("{CT2}/orders/{id}"), Some(BOB)).0, 404);
    // Cancel travels with the account id of the wire as well.
    let (status, _) = s.server.post(
        &format!("{orders}/{id}"),
        ALICE,
        &json!({"op":"cancel","command_id":ID_B}),
    );
    assert_eq!(status, 202);
    let sent = s.stub.commands.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!((sent["type"].clone(), sent["account"].clone()), (json!("cancel_order"), json!("CT-1")));
}

#[test]
fn an_account_update_renames_the_account_and_the_old_name_stops_existing() {
    let mut s = setup();
    assert_eq!(s.server.get(&format!("{CT1}/instruments"), Some(ALICE)).0, 200);
    let renamed = "/v1/ns/adapter/cTrader/Fusion%20Markets%20Ltd/demo/10161651";
    assert_eq!(s.server.get(renamed, Some(ALICE)).0, 403, "not announced yet: it does not exist");
    grow_ct1(&mut s.stub, "Fusion Markets Ltd");
    wait_status(&s.server, renamed, ALICE, 200);
    // The old name is nobody's now, for its owner too; the new one is alice's, with the same grants rules.
    let (status, err) = s.server.get(CT1, Some(ALICE));
    assert_eq!((status, code(&err)), (403, Some("forbidden")));
    let (_, info) = s.server.get(renamed, Some(ALICE));
    assert_eq!(
        info["path"],
        "adapter:/cTrader/Fusion%20Markets%20Ltd/demo/10161651"
    );
    assert_eq!(
        s.server.get("/v1/ns/adapter/cTrader", Some(ALICE)).1["children"],
        json!([{"name":"Fusion Markets Ltd","path":"adapter:/cTrader/Fusion%20Markets%20Ltd"}])
    );
    let (status, _) = s.server.post(
        renamed,
        ALICE,
        &json!({"op":"grant","user":"bob","rights":["read"]}),
    );
    assert_eq!(status, 200);
    assert_eq!(s.server.get(&format!("{renamed}/orders"), Some(BOB)).0, 200);
}
