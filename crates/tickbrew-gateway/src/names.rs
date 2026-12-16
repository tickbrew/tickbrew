//! Canonical names (`docs/namespace-v2.md` § Syntax): `<scheme>:/<segment>/<segment>/...`.
//!
//! A segment is the string an adapter delivered, case-sensitive, percent-encoded per RFC 3986 (everything outside
//! the unreserved characters is `%XX`, with upper-case hex). Encoding is canonical: one string has exactly one
//! encoded form, so a canonical name can be compared, used as a map key and as an authorization path.

use crate::error::ApiError;

fn unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~')
}

/// Encodes one segment canonically.
pub fn encode_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for b in segment.bytes() {
        if unreserved(b) {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Decodes one percent-encoded segment (`None` for a malformed escape or bytes that are not UTF-8). The query
/// form `+` is not a space here: a path segment keeps it.
pub fn decode_segment(segment: &str) -> Option<String> {
    percent_decode(segment, false)
}

/// Decodes one query component, where `+` is a space.
pub fn decode_query_component(component: &str) -> Option<String> {
    percent_decode(component, true)
}

fn percent_decode(text: &str, plus_is_space: bool) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                // Exactly two ASCII hex digits: `from_str_radix` alone would also take a sign (`%+A`).
                let hex = bytes.get(i + 1..i + 3)?;
                if !hex.iter().all(u8::is_ascii_hexdigit) {
                    return None;
                }
                let hex = std::str::from_utf8(hex).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' if plus_is_space => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

/// The canonical segments of the part of a request path after `/v1/ns/` (still percent-encoded, as it was sent).
///
/// Every segment is decoded and encoded again, so `%7e` and `~` name the same object. An empty segment is `400`
/// `invalid`; a malformed escape is `400` `invalid`; a segment that decodes to `.` or `..` is `404`, as it can
/// never name an object. The only tolerated empty segment is the one after the scheme (`adapter/` is the root
/// `adapter:/`).
pub fn canonical_segments(raw: &str) -> Result<Vec<String>, ApiError> {
    let mut parts: Vec<&str> = raw.split('/').collect();
    if parts.len() == 2 && parts[1].is_empty() {
        parts.pop();
    }
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        if part.is_empty() {
            return Err(ApiError::invalid("a path segment is empty"));
        }
        let decoded = decode_segment(part).ok_or_else(|| {
            ApiError::invalid("a path segment is not valid percent-encoded UTF-8")
        })?;
        if decoded == "." || decoded == ".." {
            return Err(ApiError::not_found("no such path"));
        }
        out.push(encode_segment(&decoded));
    }
    Ok(out)
}

/// The canonical name `adapter:/<a>/<b>/...` of an adapter object from its decoded segments.
pub fn adapter_name<S: AsRef<str>>(segments: &[S]) -> String {
    if segments.is_empty() {
        return "adapter:/".into();
    }
    let encoded: Vec<String> = segments
        .iter()
        .map(|s| encode_segment(s.as_ref()))
        .collect();
    format!("adapter:/{}", encoded.join("/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segments_encode_canonically_and_round_trip() {
        assert_eq!(encode_segment("Fusion Markets"), "Fusion%20Markets");
        assert_eq!(encode_segment("BTC/USD"), "BTC%2FUSD");
        assert_eq!(encode_segment("SIM-001"), "SIM-001");
        assert_eq!(encode_segment("a~b.c_d"), "a~b.c_d");
        assert_eq!(encode_segment("é"), "%C3%A9");
        for text in ["Fusion Markets", "BTC/USD", "é€", "a+b", "100%"] {
            assert_eq!(decode_segment(&encode_segment(text)).as_deref(), Some(text));
        }
        assert_eq!(decode_segment("a+b").as_deref(), Some("a+b"));
        assert_eq!(decode_query_component("a+b%20c").as_deref(), Some("a b c"));
        assert_eq!(decode_segment("%zz"), None);
        assert_eq!(decode_segment("%2"), None);
        assert_eq!(decode_segment("%FF"), None, "not UTF-8");
        for bad in ["%+A", "%A+", "%-A", "%+1", "% A", "%+%"] {
            assert_eq!(decode_segment(bad), None, "{bad}");
            assert_eq!(decode_query_component(bad), None, "{bad}");
        }
        assert_eq!(decode_segment("%2f%2F").as_deref(), Some("//"));
    }

    #[test]
    fn a_request_path_is_canonicalized_segment_by_segment() {
        assert_eq!(
            canonical_segments("adapter/cTrader/Fusion%20Markets/demo/1/instruments/cfd/BTC%2fUSD")
                .unwrap(),
            [
                "adapter",
                "cTrader",
                "Fusion%20Markets",
                "demo",
                "1",
                "instruments",
                "cfd",
                "BTC%2FUSD"
            ]
        );
        assert_eq!(
            canonical_segments("adapter/%7ea").unwrap(),
            ["adapter", "~a"]
        );
        assert_eq!(canonical_segments("adapter/").unwrap(), ["adapter"]);
        for bad in ["adapter//x", "adapter/x/", "adapter/%zz", "/adapter"] {
            assert_eq!(
                canonical_segments(bad).unwrap_err().code,
                "invalid",
                "{bad}"
            );
        }
        for bad in ["adapter/..", "adapter/%2e%2E/x", "adapter/."] {
            assert_eq!(
                canonical_segments(bad).unwrap_err().code,
                "not_found",
                "{bad}"
            );
        }
    }

    #[test]
    fn adapter_names_are_built_from_decoded_segments() {
        assert_eq!(adapter_name::<&str>(&[]), "adapter:/");
        assert_eq!(
            adapter_name(&["cTrader", "Fusion Markets"]),
            "adapter:/cTrader/Fusion%20Markets"
        );
    }
}
