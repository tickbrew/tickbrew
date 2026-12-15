use crate::ClientError;

/// `http://host[:port]` to `host:port` (default port 80). TLS is not supported in v1.
pub fn parse_base(url: &str) -> Result<String, ClientError> {
    let invalid = |m: &str| ClientError::InvalidServer(format!("{m}: {url:?}"));
    let lower = url.to_ascii_lowercase();
    if lower.starts_with("https://") {
        return Err(invalid("TLS is not supported yet, use plain http://"));
    }
    if !lower.starts_with("http://") {
        return Err(invalid("expected http://host[:port]"));
    }
    let rest = &url["http://".len()..];
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    if rest.is_empty()
        || rest.contains(['/', '?', '#', '@'])
        || rest.contains(|c: char| c.is_whitespace() || c.is_control() || !c.is_ascii())
    {
        return Err(invalid("expected http://host[:port]"));
    }
    let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
        // An IPv6 literal.
        let Some((addr, tail)) = bracketed.split_once(']') else {
            return Err(invalid("unterminated IPv6 literal"));
        };
        if addr.parse::<std::net::Ipv6Addr>().is_err() {
            return Err(invalid("not an IPv6 address"));
        }
        let port = match tail {
            "" => None,
            _ => Some(
                tail.strip_prefix(':')
                    .ok_or_else(|| invalid("expected :port after the IPv6 literal"))?,
            ),
        };
        (format!("[{addr}]"), port)
    } else {
        match rest.split_once(':') {
            None => (rest.to_owned(), None),
            Some((host, port)) => (host.to_owned(), Some(port)),
        }
    };
    if host.is_empty() {
        return Err(invalid("expected http://host[:port]"));
    }
    let authority = match port {
        None => format!("{host}:80"),
        Some(port) => {
            if port.is_empty()
                || !port.bytes().all(|b| b.is_ascii_digit())
                || port.parse::<u16>().is_err()
            {
                return Err(invalid("the port must be a number from 0 to 65535"));
            }
            format!("{host}:{port}")
        }
    };
    if format!("http://{authority}/").parse::<http::Uri>().is_err() {
        return Err(invalid("not a valid host:port"));
    }
    Ok(authority)
}

/// RFC 7230 `tchar`: valid in a header value and as a subprotocol.
pub fn check_token(token: &str) -> Result<(), ClientError> {
    let tchar = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
    if token.is_empty() || !token.chars().all(tchar) {
        return Err(ClientError::InvalidToken);
    }
    Ok(())
}

/// The request path of a namespace path: the canonical `<scheme>:/<rest>` (`adapter:/sim/...`, `search:?q=eur`,
/// `users:/me`) or its HTTP form, with or without a leading `/`, becomes `/v1/ns/<scheme>/<rest>`. Segments stay
/// percent-encoded as given and a query follows the path.
pub fn request_path(path: &str) -> Result<String, ClientError> {
    let http = match canonical_form(path) {
        Some(http) => http,
        None => path.trim_start_matches('/').to_owned(),
    };
    let bad = |c: char| c.is_whitespace() || c.is_control() || c == '#';
    let segments = http.split('?').next().unwrap_or_default();
    if http.is_empty() || segments.is_empty() || http.contains(bad) {
        return Err(ClientError::InvalidPath(format!("{path:?}")));
    }
    let full = format!("/v1/ns/{http}");
    if full.parse::<http::Uri>().is_err() {
        return Err(ClientError::InvalidPath(format!("{path:?}")));
    }
    Ok(full)
}

/// `<scheme>:/<rest>` to `<scheme>/<rest>`, `<scheme>:?<query>` to `<scheme>?<query>`, `<scheme>:` and `<scheme>:/`
/// to `<scheme>`; `<scheme>` is lower-case letters only. Any other text is `None`.
fn canonical_form(path: &str) -> Option<String> {
    let (scheme, rest) = path.split_once(':')?;
    if scheme.is_empty() || !scheme.bytes().all(|b| b.is_ascii_lowercase()) {
        return None;
    }
    match rest {
        "" | "/" => Some(scheme.to_owned()),
        _ if rest.starts_with('?') => Some(format!("{scheme}{rest}")),
        _ => match rest.strip_prefix('/') {
            Some(tail) if !tail.starts_with('/') => Some(format!("{scheme}/{tail}")),
            _ => None,
        },
    }
}

/// `request_path` without its `conflate_ms` query parameter (a watch-only option, which a plain read refuses); every
/// other part of the path and query stays as it was, and a query left empty is dropped with its `?`.
#[cfg_attr(not(any(test, target_arch = "wasm32")), allow(dead_code))]
pub(crate) fn without_conflate(path: &str) -> String {
    let Some((head, query)) = path.split_once('?') else {
        return path.to_owned();
    };
    let kept: Vec<&str> = query
        .split('&')
        .filter(|pair| pair.split('=').next() != Some("conflate_ms"))
        .collect();
    if kept.is_empty() {
        head.to_owned()
    } else {
        format!("{head}?{}", kept.join("&"))
    }
}

/// Percent-encodes one path segment (RFC 3986 unreserved characters stay).
pub fn encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conflate_ms_is_stripped_and_everything_else_stays() {
        for (given, want) in [
            ("/v1/ns/quotes/EURUSD", "/v1/ns/quotes/EURUSD"),
            (
                "/v1/ns/quotes/EURUSD?conflate_ms=250",
                "/v1/ns/quotes/EURUSD",
            ),
            (
                "/v1/ns/quotes/EURUSD?conflate_ms=250&a=1",
                "/v1/ns/quotes/EURUSD?a=1",
            ),
            (
                "/v1/ns/quotes/EURUSD?a=1&conflate_ms=250&b=2",
                "/v1/ns/quotes/EURUSD?a=1&b=2",
            ),
            ("/v1/ns/search?q=conflate_ms", "/v1/ns/search?q=conflate_ms"),
            ("/v1/ns/x?conflate_msx=1", "/v1/ns/x?conflate_msx=1"),
        ] {
            assert_eq!(without_conflate(given), want, "{given}");
        }
    }

    #[test]
    fn canonical_and_http_forms_give_the_same_request_path() {
        for (given, want) in [
            (
                "adapter:/sim/TickBrew/sim/SIM-001/orders",
                "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders",
            ),
            ("/adapter/sim", "/v1/ns/adapter/sim"),
            ("adapter:/", "/v1/ns/adapter"),
            ("users:/me", "/v1/ns/users/me"),
            (
                "search:?q=eur&kind=instrument",
                "/v1/ns/search?q=eur&kind=instrument",
            ),
            (
                "adapter:/cTrader/Fusion%20Markets/demo/1",
                "/v1/ns/adapter/cTrader/Fusion%20Markets/demo/1",
            ),
        ] {
            assert_eq!(request_path(given).as_deref(), Ok(want), "{given}");
        }
    }

    #[test]
    fn empty_and_malformed_paths_are_refused() {
        for bad in ["", "/", "adapter/a b", "adapter/x#y"] {
            assert!(
                matches!(request_path(bad), Err(ClientError::InvalidPath(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn base_urls() {
        assert_eq!(
            parse_base("http://127.0.0.1:7600").as_deref(),
            Ok("127.0.0.1:7600")
        );
        assert_eq!(
            parse_base("http://localhost/").as_deref(),
            Ok("localhost:80")
        );
        assert!(matches!(
            parse_base("https://x"),
            Err(ClientError::InvalidServer(_))
        ));
        assert!(matches!(
            parse_base("ftp://x"),
            Err(ClientError::InvalidServer(_))
        ));
        assert!(matches!(
            parse_base("http://x/y"),
            Err(ClientError::InvalidServer(_))
        ));
        for bad in ["http://127.0.0.1:", "http://[::1]:", "http://[bad]:7600"] {
            assert!(
                matches!(parse_base(bad), Err(ClientError::InvalidServer(_))),
                "{bad}"
            );
        }
        assert_eq!(parse_base("http://[::1]:7600").as_deref(), Ok("[::1]:7600"));
        assert_eq!(parse_base("http://[::1]").as_deref(), Ok("[::1]:80"));
    }

    #[test]
    fn tokens_must_be_tchars() {
        assert!(check_token("dev-alice").is_ok());
        assert_eq!(check_token("a b"), Err(ClientError::InvalidToken));
        assert_eq!(check_token(""), Err(ClientError::InvalidToken));
    }

    #[test]
    fn segments_are_percent_encoded() {
        assert_eq!(encode_segment("BTC/USD"), "BTC%2FUSD");
        assert_eq!(encode_segment("Fusion Markets"), "Fusion%20Markets");
    }
}
