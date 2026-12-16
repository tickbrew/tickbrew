use tickbrew_ctrader::url::{UrlNotAllowed, validate_url};

#[test]
fn only_the_demo_endpoint_and_loopback_are_allowed() {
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
        "ws://127.0.0.1:99999",
        "wss://demo.ctraderapi.com:",
    ] {
        assert_eq!(
            validate_url(url),
            Err(UrlNotAllowed(url.to_string())),
            "{url}"
        );
    }
    for url in [
        "wss://demo.ctraderapi.com",
        "wss://demo.ctraderapi.com:5035",
        "wss://DEMO.ctraderapi.com:5035/",
        "ws://127.0.0.1:9",
        "ws://[::1]:9",
    ] {
        validate_url(url).unwrap_or_else(|e| panic!("{url}: {e}"));
    }
}

#[test]
fn the_message_names_the_allowed_endpoints() {
    let e = validate_url("wss://live.ctraderapi.com:5036").unwrap_err();
    assert_eq!(
        e.to_string(),
        "url not allowed: wss://live.ctraderapi.com:5036 (only wss://demo.ctraderapi.com[:port], ws://127.0.0.1:<port> or ws://[::1]:<port>)"
    );
}

#[test]
fn url_probes() {
    use tickbrew_ctrader::url::validate_url;
    for bad in [
        "wss://demo.ctraderapi.com@evil.com",
        "wss://evil.com@demo.ctraderapi.com",
        "wss://demo.ctraderapi.com.evil.com",
        "wss://demo.ctraderapi.com.",
        "WSS://demo.ctraderapi.com",
        "ws://demo.ctraderapi.com",
        "wss://live.ctraderapi.com:5036",
        "ws://localhost:1",
        "ws://127.0.0.1",
        "ws://127.0.0.1:1@evil:80",
        "ws://127.0.0.1:80/x",
        "ws://127.0.0.1.evil.com:80",
        "ws://0.0.0.0:80",
        "ws://[::1]x:5",
        "wss://[::1]:5",
        "wss://demo.ctraderapi.com:70000",
        "wss://demo.ctraderapi.com/evil",
        "wss://demo.ctraderapi.com?x",
        "wss://demo.ctraderapi.com:5035\\@evil",
        " wss://demo.ctraderapi.com",
        "wss://demo.ctraderapi.com:",
        "http://127.0.0.1:1",
        "wss://DEMO.ctraderapi.com@evil",
        "ws://127.0.0.2:5",
        "ws://127.1:5",
    ] {
        assert!(validate_url(bad).is_err(), "should refuse {bad}");
    }
    for ok in [
        "wss://demo.ctraderapi.com:5035",
        "wss://DEMO.CTRADERAPI.COM",
        "ws://127.0.0.1:9",
        "ws://[::1]:9",
    ] {
        assert!(validate_url(ok).is_ok(), "{ok}");
    }
}
