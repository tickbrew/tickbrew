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
    let authority = if rest.starts_with('[') {
        // An IPv6 literal.
        if rest.contains("]:") {
            rest.to_owned()
        } else {
            format!("{rest}:80")
        }
    } else if rest.contains(':') {
        rest.to_owned()
    } else {
        format!("{rest}:80")
    };
    if format!("http://{authority}/")
        .parse::<hyper::Uri>()
        .is_err()
    {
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
    if full.parse::<hyper::Uri>().is_err() {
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
