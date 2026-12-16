//! URL allow-list for Open API connections: only the demo endpoint and loopback test servers.

use std::fmt;

/// The URL is not on the allow-list. Carries the refused URL (URLs hold no secrets).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UrlNotAllowed(pub String);

impl fmt::Display for UrlNotAllowed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "url not allowed: {} (only wss://demo.ctraderapi.com[:port], ws://127.0.0.1:<port> or ws://[::1]:<port>)",
            self.0
        )
    }
}

impl std::error::Error for UrlNotAllowed {}

/// Only the demo endpoint and loopback test servers are allowed; plaintext is loopback-only.
pub fn validate_url(url: &str) -> Result<(), UrlNotAllowed> {
    let bad = || UrlNotAllowed(url.to_string());
    let (tls, rest) = if let Some(r) = url.strip_prefix("wss://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("ws://") {
        (false, r)
    } else {
        return Err(bad());
    };
    let auth = rest.strip_suffix('/').unwrap_or(rest);
    let (host, port) = match auth.strip_prefix('[') {
        Some(v6) => {
            let (h, p) = v6.split_once(']').ok_or_else(bad)?;
            (format!("[{h}]"), p.strip_prefix(':'))
        }
        None => match auth.split_once(':') {
            Some((h, p)) => (h.to_string(), Some(p)),
            None => (auth.to_string(), None),
        },
    };
    let port_ok = port.is_none_or(|p| {
        !p.is_empty()
            && p.len() <= 5
            && p.bytes().all(|b| b.is_ascii_digit())
            && p.parse::<u16>().is_ok()
    });
    let ok = if tls {
        host.eq_ignore_ascii_case("demo.ctraderapi.com")
    } else {
        (host == "127.0.0.1" || host == "[::1]") && port.is_some()
    };
    if ok && port_ok { Ok(()) } else { Err(bad()) }
}
