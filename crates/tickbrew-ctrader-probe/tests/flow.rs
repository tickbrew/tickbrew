mod common;

use std::time::Duration;

use common::*;
use ctrader_probe::{Options, ProbeError, run};
use serde_json::Value;
use tickbrew_ctrader::pb::*;

fn opts(s: &Server) -> Options {
    Options {
        url: s.url.clone(),
        spot_window: Duration::from_millis(300),
        timeout: Duration::from_millis(400),
        heartbeat: Duration::from_secs(10),
        ..Options::default()
    }
}

async fn go(
    mock: Mock,
    tweak: impl FnOnce(&mut Options),
) -> (
    Server,
    Result<ctrader_probe::Summary, ProbeError>,
    Vec<Value>,
) {
    let dir = scratch();
    let s = spawn(mock).await;
    let mut o = opts(&s);
    tweak(&mut o);
    let mut out = Vec::new();
    let r = run(&o, &creds(&dir), &mut out).await;
    let lines = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    (s, r, lines)
}

fn events<'a>(l: &'a [Value], name: &str) -> Vec<&'a Value> {
    l.iter().filter(|v| v["event"] == name).collect()
}

#[tokio::test]
async fn handshake_lists_accounts_and_stops_without_account() {
    let (s, r, l) = go(Mock::default(), |_| {}).await;
    r.unwrap();
    assert_eq!(
        s.types(),
        vec![
            P::ProtoOaApplicationAuthReq as u32,
            P::ProtoOaGetAccountsByAccessTokenReq as u32
        ]
    );
    let app: Vec<ProtoOaApplicationAuthReq> = s.requests(P::ProtoOaApplicationAuthReq);
    assert_eq!(
        (app[0].client_id.as_str(), app[0].client_secret.as_str()),
        ("CID-SECRET", "CSEC-SECRET")
    );
    assert_eq!(events(&l, "application_authenticated").len(), 1);
    assert_eq!(events(&l, "account")[0]["ctidTraderAccountId"], 1);
    assert!(
        s.log
            .lock()
            .unwrap()
            .iter()
            .all(|m| m.client_msg_id.is_some())
    );
}

#[tokio::test]
async fn live_account_is_refused_and_never_authenticated() {
    let mock = Mock {
        accounts: vec![(1, Some(false)), (2, Some(true))],
        ..Mock::default()
    };
    let (s, r, l) = go(mock.clone(), |_| {}).await;
    r.unwrap();
    assert_eq!(events(&l, "account_refused")[0]["ctidTraderAccountId"], 2);
    assert_eq!(events(&l, "account").len(), 1);
    // Even when passed with --account.
    let (s2, r2, _) = go(mock, |o| o.account = Some(2)).await;
    assert!(matches!(r2, Err(ProbeError::Refused(_))));
    assert_eq!(
        s.count(P::ProtoOaAccountAuthReq) + s2.count(P::ProtoOaAccountAuthReq),
        0
    );
}

#[tokio::test]
async fn an_account_without_is_live_counts_as_live_and_is_never_authenticated() {
    let mock = Mock {
        accounts: vec![(1, None)],
        ..Mock::default()
    };
    let (s, r, l) = go(mock.clone(), |_| {}).await;
    r.unwrap();
    assert_eq!(events(&l, "account_refused").len(), 1);
    assert_eq!(events(&l, "account").len(), 0);
    let (s2, r2, _) = go(mock, |o| o.account = Some(1)).await;
    assert!(matches!(r2, Err(ProbeError::Refused(_))));
    assert_eq!(
        s.count(P::ProtoOaAccountAuthReq) + s2.count(P::ProtoOaAccountAuthReq),
        0
    );
}

#[tokio::test]
async fn account_flow_converts_spots_symbol_trader_and_deals() {
    let (s, r, l) = go(Mock::default(), |o| o.account = Some(1)).await;
    r.unwrap();
    let spots = events(&l, "spot");
    assert_eq!(spots.len(), 2);
    assert_eq!(
        (spots[0]["bid"].as_str(), spots[0]["ask"].as_str()),
        (Some("1.10000"), Some("1.10020"))
    );
    assert_eq!(spots[0]["ts_ns"], 1_700_000_000_000_000_000i64);
    let t = events(&l, "trader")[0];
    assert_eq!(
        (
            t["accountType"].as_str(),
            t["balance"].as_str(),
            t["moneyDigits"].as_u64()
        ),
        (Some("HEDGED"), Some("100.53099944"), Some(8))
    );
    let sym = events(&l, "symbol")[0];
    assert_eq!(
        (sym["digits"].as_i64(), sym["minVolume"].as_str()),
        (Some(5), Some("1000.00"))
    );
    assert_eq!(events(&l, "reconcile").len(), 1);
    assert_eq!(events(&l, "deal")[0]["price"], "1.10000");
    assert_eq!(events(&l, "deal_offsets")[0]["offsetBy"][0]["dealId"], 9);
    assert_eq!(
        s.count(P::ProtoOaNewOrderReq),
        0,
        "no order without --trade"
    );
}

#[tokio::test]
async fn trade_places_far_limit_amends_one_tick_and_cancels() {
    let (s, r, l) = go(Mock::default(), |o| {
        o.account = Some(1);
        o.trade = true;
    })
    .await;
    r.unwrap();
    let new: Vec<ProtoOaNewOrderReq> = s.requests(P::ProtoOaNewOrderReq);
    assert_eq!(new.len(), 1);
    let n = &new[0];
    assert_eq!(
        (n.order_type, n.trade_side, n.volume),
        (
            ProtoOaOrderType::Limit as i32,
            ProtoOaTradeSide::Buy as i32,
            100_000
        )
    );
    // Last bid is 1.10010: 10% below, truncated to 5 digits.
    assert_eq!(n.limit_price, Some(0.99009));
    assert!(
        n.client_order_id
            .as_deref()
            .is_some_and(|c| !c.is_empty() && c.len() <= 50)
    );
    let amend: Vec<ProtoOaAmendOrderReq> = s.requests(P::ProtoOaAmendOrderReq);
    assert_eq!(
        (amend[0].order_id, amend[0].limit_price),
        (42, Some(0.99008))
    );
    let cancel: Vec<ProtoOaCancelOrderReq> = s.requests(P::ProtoOaCancelOrderReq);
    assert_eq!(cancel[0].order_id, 42);
    let kinds: Vec<_> = events(&l, "execution")
        .iter()
        .map(|e| e["executionType"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(
        kinds,
        ["ORDER_ACCEPTED", "ORDER_REPLACED", "ORDER_CANCELLED"]
    );
    let types = s.types();
    let pos = |p: P| types.iter().position(|&t| t == p as u32).unwrap();
    assert!(
        pos(P::ProtoOaNewOrderReq) < pos(P::ProtoOaAmendOrderReq)
            && pos(P::ProtoOaAmendOrderReq) < pos(P::ProtoOaCancelOrderReq)
    );
}

#[tokio::test]
async fn trade_is_refused_unless_the_server_reports_a_demo_account() {
    let mock = Mock {
        accounts: vec![(1, None)],
        ..Mock::default()
    };
    let (s, r, _) = go(mock, |o| {
        o.account = Some(1);
        o.trade = true;
    })
    .await;
    assert!(matches!(r, Err(ProbeError::Refused(_))));
    assert_eq!(s.count(P::ProtoOaNewOrderReq), 0);
}

#[tokio::test]
async fn missing_response_is_unknown_and_never_resent() {
    let mock = Mock {
        silent: vec![P::ProtoOaTraderReq as u32],
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |o| o.account = Some(1)).await;
    assert_eq!(r.unwrap().unknown, 1);
    let u = events(&l, "unknown");
    assert_eq!((u[0]["request"].as_str(), u.len()), (Some("Trader"), 1));
    assert_eq!(s.count(P::ProtoOaTraderReq), 1);
}

#[tokio::test]
async fn unanswered_order_is_unknown_and_the_sequence_stops() {
    let mock = Mock {
        silent: vec![P::ProtoOaNewOrderReq as u32],
        ..Mock::default()
    };
    let (s, r, l) = go(mock, |o| {
        o.account = Some(1);
        o.trade = true;
    })
    .await;
    assert_eq!(r.unwrap().unknown, 1);
    assert_eq!(events(&l, "unknown")[0]["request"], "NewOrder");
    assert_eq!(
        (
            s.count(P::ProtoOaNewOrderReq),
            s.count(P::ProtoOaAmendOrderReq),
            s.count(P::ProtoOaCancelOrderReq)
        ),
        (1, 0, 0)
    );
}

#[tokio::test]
async fn token_invalidation_stops_with_a_refresh_message() {
    let mock = Mock {
        invalidate_on: Some(P::ProtoOaSubscribeSpotsReq as u32),
        ..Mock::default()
    };
    let (_, r, _) = go(mock, |o| o.account = Some(1)).await;
    let e = r.unwrap_err();
    assert!(matches!(e, ProbeError::TokenInvalidated(_)));
    assert_eq!(e.exit_code(), 3);
    assert!(e.to_string().contains("refresh"));
    assert!(!e.to_string().contains("SECRET"));
}

#[tokio::test]
async fn heartbeats_are_sent_while_waiting() {
    let (s, r, _) = go(Mock::default(), |o| {
        o.account = Some(1);
        o.heartbeat = Duration::from_millis(60);
    })
    .await;
    r.unwrap();
    assert!(
        s.types()
            .contains(&(ProtoPayloadType::HeartbeatEvent as u32))
    );
}

fn trade_opts(o: &mut Options) {
    o.account = Some(1);
    o.trade = true;
}

// Item 1: proxy-level ProtoErrorRes (payload type 50) and response type checking.
#[tokio::test]
async fn proxy_error_on_application_auth_is_not_authenticated() {
    let mock = Mock {
        proto_error: vec![(
            P::ProtoOaApplicationAuthReq as u32,
            "CH_CLIENT_AUTH_FAILURE".into(),
        )],
        ..Mock::default()
    };
    let (_, r, l) = go(mock, |_| {}).await;
    assert!(
        matches!(r, Err(ProbeError::Remote { ref code, .. }) if code == "CH_CLIENT_AUTH_FAILURE")
    );
    assert!(events(&l, "application_authenticated").is_empty());
}

#[tokio::test]
async fn proxy_token_error_on_account_list_exits_as_token_invalidated() {
    let mock = Mock {
        proto_error: vec![(
            P::ProtoOaGetAccountsByAccessTokenReq as u32,
            "CH_ACCESS_TOKEN_INVALID".into(),
        )],
        ..Mock::default()
    };
    let (_, r, _) = go(mock, |_| {}).await;
    let e = r.unwrap_err();
    assert!(matches!(e, ProbeError::TokenInvalidated(_)));
    assert_eq!(e.exit_code(), 3);
}

#[tokio::test]
async fn proxy_error_during_an_order_wait_is_the_error_not_unknown() {
    let mock = Mock {
        proto_error: vec![(P::ProtoOaNewOrderReq as u32, "TRADING_BAD_VOLUME".into())],
        ..Mock::default()
    };
    let (_, r, l) = go(mock, trade_opts).await;
    assert!(matches!(r, Err(ProbeError::Remote { ref code, .. }) if code == "TRADING_BAD_VOLUME"));
    assert!(events(&l, "unknown").is_empty());
}

#[tokio::test]
async fn response_of_the_wrong_type_is_a_protocol_error() {
    let mock = Mock {
        wrong_reply: Some(P::ProtoOaTraderReq as u32),
        ..Mock::default()
    };
    let (_, r, _) = go(mock, |o| o.account = Some(1)).await;
    assert!(matches!(r, Err(ProbeError::Protocol(_))));
}

// Item 2: only the demo endpoint and loopback test servers.
#[tokio::test]
async fn disallowed_urls_are_refused_before_any_connection() {
    for url in [
        "wss://live.ctraderapi.com:5036",
        "ws://demo.ctraderapi.com:5035",
        "ws://example.com:80",
        "wss://127.0.0.1:5035",
        "ws://127.0.0.1",
        "wss://demo.ctraderapi.com.evil.com",
        "wss://demo.ctraderapi.com@evil.com",
        "http://127.0.0.1:1",
        "ws://localhost:1",
    ] {
        let dir = scratch();
        let o = Options {
            url: url.into(),
            ..Options::default()
        };
        let e = run(&o, &creds(&dir), &mut Vec::new()).await.unwrap_err();
        assert!(matches!(e, ProbeError::BadUrl(_)), "{url}");
        assert_eq!(e.exit_code(), 2);
    }
    for url in [
        "wss://demo.ctraderapi.com",
        "wss://demo.ctraderapi.com:5035",
        "ws://127.0.0.1:9",
        "ws://[::1]:9",
    ] {
        ctrader_probe::validate_url(url).unwrap_or_else(|_| panic!("{url}"));
    }
}

// Item 3: events of other orders never resolve the wait.
#[tokio::test]
async fn unrelated_order_events_do_not_resolve_the_probes_waits() {
    let (s, r, l) = go(
        Mock {
            noise: true,
            ..Mock::default()
        },
        trade_opts,
    )
    .await;
    r.unwrap();
    let amend: Vec<ProtoOaAmendOrderReq> = s.requests(P::ProtoOaAmendOrderReq);
    let cancel: Vec<ProtoOaCancelOrderReq> = s.requests(P::ProtoOaCancelOrderReq);
    assert_eq!((amend[0].order_id, cancel[0].order_id), (42, 42));
    // The noise is still printed.
    assert!(events(&l, "execution").iter().any(|e| e["orderId"] == 99));
}

// Item 4: one-sided spots.
#[tokio::test]
async fn one_sided_spots_still_price_the_trade_from_the_last_bid() {
    let (s, r, _) = go(
        Mock {
            split_spots: true,
            ..Mock::default()
        },
        trade_opts,
    )
    .await;
    r.unwrap();
    let new: Vec<ProtoOaNewOrderReq> = s.requests(P::ProtoOaNewOrderReq);
    assert_eq!(new[0].limit_price, Some(0.99));
}

// Item 5: bounds, no panics.
#[tokio::test]
async fn out_of_range_values_are_refused_without_panicking() {
    let (_, r, _) = go(
        Mock {
            digits: 40,
            ..Mock::default()
        },
        |o| o.account = Some(1),
    )
    .await;
    assert!(matches!(r, Err(ProbeError::Refused(_))));
    for mock in [
        Mock {
            min_volume: 0,
            ..Mock::default()
        },
        Mock {
            bid: 0,
            split_spots: true,
            ..Mock::default()
        },
        Mock {
            bid: 1,
            split_spots: true,
            ..Mock::default()
        },
    ] {
        let (s, r, _) = go(mock, trade_opts).await;
        assert!(matches!(r, Err(ProbeError::Refused(_))), "{r:?}");
        assert_eq!(s.count(P::ProtoOaNewOrderReq), 0);
    }
}

// Item 7: each symbol's own digits.
#[tokio::test]
async fn deals_of_other_symbols_use_their_own_digits() {
    let (s, r, l) = go(Mock::default(), |o| o.account = Some(1)).await;
    r.unwrap();
    let deals = events(&l, "deal");
    assert_eq!(
        (deals[0]["price"].as_str(), deals[1]["price"].as_str()),
        (Some("1.10000"), Some("1.500"))
    );
    let by_id: Vec<ProtoOaSymbolByIdReq> = s.requests(P::ProtoOaSymbolByIdReq);
    assert_eq!(
        by_id.len(),
        2,
        "one extra request for the distinct unknown symbol ids"
    );
}

// Item 8: the connect is bounded by the timeout.
#[tokio::test]
async fn connect_is_bounded_by_the_timeout() {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", l.local_addr().unwrap());
    let _hold = tokio::spawn(async move {
        let _c = l.accept().await;
        tokio::time::sleep(Duration::from_secs(30)).await;
    });
    let dir = scratch();
    let o = Options {
        url,
        timeout: Duration::from_millis(300),
        ..Options::default()
    };
    let t = std::time::Instant::now();
    let e = run(&o, &creds(&dir), &mut Vec::new()).await.unwrap_err();
    assert!(matches!(e, ProbeError::Connect(_)) && t.elapsed() < Duration::from_secs(5));
}

// Item 9: a rejected amend still cancels; an unknown amend does not.
#[tokio::test]
async fn rejected_amend_still_cancels_the_order() {
    let (s, r, _) = go(
        Mock {
            reject_amend: true,
            ..Mock::default()
        },
        trade_opts,
    )
    .await;
    r.unwrap();
    assert_eq!(
        (
            s.count(P::ProtoOaAmendOrderReq),
            s.count(P::ProtoOaCancelOrderReq)
        ),
        (1, 1)
    );
}

#[tokio::test]
async fn unknown_amend_stops_without_cancelling() {
    let (s, r, _) = go(
        Mock {
            silent: vec![P::ProtoOaAmendOrderReq as u32],
            ..Mock::default()
        },
        trade_opts,
    )
    .await;
    assert_eq!(r.unwrap().unknown, 1);
    assert_eq!(
        (
            s.count(P::ProtoOaAmendOrderReq),
            s.count(P::ProtoOaCancelOrderReq)
        ),
        (1, 0)
    );
}
