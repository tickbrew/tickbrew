//! TickBrew engine protocol v1 (see `docs/protocol-v1.md`).
//!
//! Newline-delimited JSON messages exchanged between the Gateway and the engine. Every message carries
//! `"v": 1` and a `"type"`. Prices, quantities and money are decimal strings; timestamps are integer
//! nanoseconds. This crate has no NautilusTrader dependency.

pub mod config;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Protocol version carried in every message.
pub const PROTOCOL_VERSION: u64 = 1;

/// Maximum size of one NDJSON line, excluding the trailing newline.
pub const MAX_LINE_BYTES: usize = 64 * 1024;

/// Protocol-level error codes (`error.code`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Malformed,
    UnsupportedVersion,
    UnknownType,
    UnknownAccount,
    UnknownSymbol,
    InvalidValue,
    Busy,
}

/// The NautilusTrader order events the engine translates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderEventKind {
    Submitted,
    Accepted,
    Filled,
    Denied,
    Rejected,
    Canceled,
    Expired,
}

/// Account description sent in `hello`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountInfo {
    pub account: String,
    /// `netting` or `hedging`.
    pub oms: String,
    pub currency: String,
}

/// Instrument description sent in `hello`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentInfo {
    pub symbol: String,
    pub tick_size: String,
    pub price_precision: u8,
    pub size_increment: String,
    pub size_precision: u8,
    pub quote_currency: String,
}

/// Messages sent by the engine to the Gateway.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EngineMessage {
    Hello {
        engine: String,
        version: String,
        nautilus: String,
        accounts: Vec<AccountInfo>,
        instruments: Vec<InstrumentInfo>,
    },
    Quote {
        symbol: String,
        bid: String,
        ask: String,
        bid_size: String,
        ask_size: String,
        ts_event: u64,
    },
    CommandReceived {
        command_id: String,
        client_order_id: String,
        duplicate: bool,
    },
    OrderEvent {
        event: OrderEventKind,
        command_id: String,
        account: String,
        symbol: String,
        client_order_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        venue_order_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_px: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_qty: Option<String>,
        #[serde(default)]
        reason: Option<String>,
        ts_event: u64,
        ts_init: u64,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
        code: ErrorCode,
        message: String,
    },
    Pong {
        nonce: u64,
    },
}

/// Messages sent by the Gateway to the engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GatewayMessage {
    SubmitOrder {
        command_id: String,
        account: String,
        symbol: String,
        side: String,
        order_type: String,
        quantity: String,
        price: String,
    },
    Ping {
        nonce: u64,
    },
}

/// Order side on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "buy" => Some(Self::Buy),
            "sell" => Some(Self::Sell),
            _ => None,
        }
    }
}

/// Why a line could not be decoded; maps one-to-one to an `error` message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeError {
    pub code: ErrorCode,
    pub message: String,
    /// Present when the line was valid enough to carry a `command_id`.
    pub command_id: Option<String>,
}

impl DecodeError {
    fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            command_id: None,
        }
    }

    /// The `error` message the engine answers with.
    pub fn to_message(&self) -> EngineMessage {
        EngineMessage::Error {
            command_id: self.command_id.clone(),
            code: self.code,
            message: self.message.clone(),
        }
    }

    /// Whether the connection must be closed after answering (`unsupported_version`).
    pub fn closes_connection(&self) -> bool {
        self.code == ErrorCode::UnsupportedVersion
    }
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for DecodeError {}

/// Encoding failure (only the line limit can fail).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodeError(pub String);

impl std::fmt::Display for EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EncodeError {}

fn encode<T: Serialize>(msg: &T) -> Result<String, EncodeError> {
    // Internally tagged enums serialize `"type"` first; `"v"` is prepended so every line starts with both.
    let body = serde_json::to_string(msg).map_err(|e| EncodeError(e.to_string()))?;
    let rest = body
        .strip_prefix('{')
        .ok_or_else(|| EncodeError("message is not an object".into()))?;
    let line = format!("{{\"v\":{PROTOCOL_VERSION},{rest}");
    if line.len() > MAX_LINE_BYTES {
        return Err(EncodeError(format!(
            "line of {} bytes exceeds the {MAX_LINE_BYTES} byte limit",
            line.len()
        )));
    }
    Ok(line)
}

/// Encodes an engine message as one NDJSON line (without the trailing newline).
pub fn encode_engine(msg: &EngineMessage) -> Result<String, EncodeError> {
    encode(msg)
}

/// Encodes a Gateway message as one NDJSON line (without the trailing newline).
pub fn encode_gateway(msg: &GatewayMessage) -> Result<String, EncodeError> {
    encode(msg)
}

/// Strips one trailing `\n` and then an optional `\r`: the line terminator is not part of the line.
fn strip_terminator(line: &str) -> &str {
    let line = line.strip_suffix('\n').unwrap_or(line);
    line.strip_suffix('\r').unwrap_or(line)
}

fn envelope(line: &str) -> Result<Map<String, Value>, DecodeError> {
    let line = strip_terminator(line);
    if line.len() > MAX_LINE_BYTES {
        return Err(DecodeError::new(
            ErrorCode::Malformed,
            format!("line exceeds the {MAX_LINE_BYTES} byte limit"),
        ));
    }
    let value: Value = serde_json::from_str(line)
        .map_err(|e| DecodeError::new(ErrorCode::Malformed, format!("invalid JSON: {e}")))?;
    let Value::Object(mut obj) = value else {
        return Err(DecodeError::new(
            ErrorCode::Malformed,
            "message is not a JSON object",
        ));
    };
    match obj.remove("v") {
        Some(Value::Number(n)) if n.as_u64() == Some(PROTOCOL_VERSION) => {}
        Some(other) => {
            return Err(DecodeError::new(
                ErrorCode::UnsupportedVersion,
                format!("unsupported protocol version {other}, expected {PROTOCOL_VERSION}"),
            ));
        }
        None => return Err(DecodeError::new(ErrorCode::Malformed, "missing \"v\"")),
    }
    Ok(obj)
}

fn command_id_of(obj: &Map<String, Value>) -> Option<String> {
    obj.get("command_id")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// Decodes one line sent by the Gateway, enforcing version, known type and value rules.
pub fn decode_gateway(line: &str) -> Result<GatewayMessage, DecodeError> {
    let obj = envelope(line)?;
    let command_id = command_id_of(&obj);
    let ty = match obj.get("type") {
        Some(Value::String(t)) => t.clone(),
        _ => {
            return Err(DecodeError {
                command_id,
                ..DecodeError::new(ErrorCode::Malformed, "missing \"type\"")
            });
        }
    };
    if !matches!(ty.as_str(), "submit_order" | "ping") {
        return Err(DecodeError {
            command_id,
            ..DecodeError::new(
                ErrorCode::UnknownType,
                format!("unknown message type {ty:?}"),
            )
        });
    }
    let msg: GatewayMessage =
        serde_json::from_value(Value::Object(obj)).map_err(|e| DecodeError {
            command_id: command_id.clone(),
            ..DecodeError::new(ErrorCode::Malformed, format!("invalid {ty}: {e}"))
        })?;
    if let GatewayMessage::SubmitOrder { .. } = &msg {
        validate_submit(&msg).map_err(|message| DecodeError {
            command_id,
            ..DecodeError::new(ErrorCode::InvalidValue, message)
        })?;
    }
    Ok(msg)
}

/// Decodes one line sent by the engine (used by clients and tests).
pub fn decode_engine(line: &str) -> Result<EngineMessage, DecodeError> {
    let obj = envelope(line)?;
    serde_json::from_value(Value::Object(obj))
        .map_err(|e| DecodeError::new(ErrorCode::Malformed, format!("invalid engine message: {e}")))
}

/// Value rules for `submit_order`: UUID `command_id`, side, order type, positive decimal strings.
fn validate_submit(msg: &GatewayMessage) -> Result<(), String> {
    let GatewayMessage::SubmitOrder {
        command_id,
        side,
        order_type,
        quantity,
        price,
        ..
    } = msg
    else {
        return Ok(());
    };
    if !is_uuid(command_id) {
        return Err(format!("command_id {command_id:?} is not a UUID"));
    }
    if Side::parse(side).is_none() {
        return Err(format!("side must be \"buy\" or \"sell\", got {side:?}"));
    }
    if order_type != "limit" {
        return Err(format!("order_type must be \"limit\", got {order_type:?}"));
    }
    if !is_positive_decimal(quantity) {
        return Err(format!(
            "quantity {quantity:?} is not a positive decimal string"
        ));
    }
    if !is_positive_decimal(price) {
        return Err(format!("price {price:?} is not a positive decimal string"));
    }
    Ok(())
}

/// `true` for strings like `1`, `0.25`, `100.25` that are strictly greater than zero, with at most
/// [`config::MAX_SCALE`] decimals and 30 digits (see [`config::Dec::parse`]).
pub fn is_positive_decimal(s: &str) -> bool {
    config::Dec::parse(s).is_some_and(|d| !d.is_zero())
}

/// `true` for the canonical 8-4-4-4-12 hexadecimal UUID form.
pub fn is_uuid(s: &str) -> bool {
    let parts: Vec<&str> = s.split('-').collect();
    parts.len() == 5
        && [8, 4, 4, 4, 12]
            .iter()
            .zip(&parts)
            .all(|(n, p)| p.len() == *n && p.bytes().all(|b| b.is_ascii_hexdigit()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b6a";

    fn submit() -> GatewayMessage {
        GatewayMessage::SubmitOrder {
            command_id: ID.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: "99.75".into(),
        }
    }

    #[test]
    fn gateway_round_trip_carries_v_and_type_first() {
        for msg in [submit(), GatewayMessage::Ping { nonce: 7 }] {
            let line = encode_gateway(&msg).unwrap();
            assert!(line.starts_with("{\"v\":1,\"type\":\""), "{line}");
            assert!(!line.contains('\n'));
            assert_eq!(decode_gateway(&line).unwrap(), msg);
        }
    }

    #[test]
    fn engine_round_trip_for_every_message() {
        let msgs = vec![
            EngineMessage::Hello {
                engine: "tickbrew-engine".into(),
                version: "0.1.0".into(),
                nautilus: "0.69.0".into(),
                accounts: vec![
                    AccountInfo {
                        account: "SIM-001".into(),
                        oms: "netting".into(),
                        currency: "USD".into(),
                    },
                    AccountInfo {
                        account: "SIM-002".into(),
                        oms: "hedging".into(),
                        currency: "USD".into(),
                    },
                ],
                instruments: vec![InstrumentInfo {
                    symbol: "SYN".into(),
                    tick_size: "0.25".into(),
                    price_precision: 2,
                    size_increment: "1".into(),
                    size_precision: 0,
                    quote_currency: "USD".into(),
                }],
            },
            EngineMessage::Quote {
                symbol: "SYN".into(),
                bid: "100.00".into(),
                ask: "100.25".into(),
                bid_size: "10".into(),
                ask_size: "10".into(),
                ts_event: 1_765_000_000_000_000_000,
            },
            EngineMessage::CommandReceived {
                command_id: ID.into(),
                client_order_id: "O-1".into(),
                duplicate: false,
            },
            EngineMessage::OrderEvent {
                event: OrderEventKind::Filled,
                command_id: ID.into(),
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                client_order_id: "O-1".into(),
                venue_order_id: Some("SIM1-1".into()),
                last_px: Some("99.75".into()),
                last_qty: Some("1".into()),
                reason: None,
                ts_event: 1_765_000_000_250_000_000,
                ts_init: 1_765_000_000_250_000_000,
            },
            EngineMessage::OrderEvent {
                event: OrderEventKind::Denied,
                command_id: ID.into(),
                account: "SIM-001".into(),
                symbol: "SYN".into(),
                client_order_id: "O-2".into(),
                venue_order_id: None,
                last_px: None,
                last_qty: None,
                reason: Some("some reason".into()),
                ts_event: 1,
                ts_init: 2,
            },
            EngineMessage::Error {
                command_id: Some(ID.into()),
                code: ErrorCode::UnknownAccount,
                message: "m".into(),
            },
            EngineMessage::Error {
                command_id: None,
                code: ErrorCode::Busy,
                message: "m".into(),
            },
            EngineMessage::Pong { nonce: 7 },
        ];
        for msg in msgs {
            let line = encode_engine(&msg).unwrap();
            assert_eq!(decode_engine(&line).unwrap(), msg, "{line}");
        }
    }

    #[test]
    fn order_event_wire_shape_matches_the_contract() {
        let msg = EngineMessage::OrderEvent {
            event: OrderEventKind::Accepted,
            command_id: ID.into(),
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            client_order_id: "O-1".into(),
            venue_order_id: Some("V-1".into()),
            last_px: None,
            last_qty: None,
            reason: None,
            ts_event: 5,
            ts_init: 6,
        };
        let v: Value = serde_json::from_str(&encode_engine(&msg).unwrap()).unwrap();
        assert_eq!(v["v"], 1);
        assert_eq!(v["type"], "order_event");
        assert_eq!(v["event"], "accepted");
        assert_eq!(v["reason"], Value::Null);
        assert!(v.get("last_px").is_none() && v.get("last_qty").is_none());
        assert_eq!(v["ts_event"], 5);
    }

    #[test]
    fn wrong_version_is_unsupported_version_and_closes() {
        for line in [
            r#"{"v":0,"type":"ping","nonce":1}"#,
            r#"{"v":"1","type":"ping","nonce":1}"#,
        ] {
            let err = decode_gateway(line).unwrap_err();
            assert_eq!(err.code, ErrorCode::UnsupportedVersion, "{line}");
            assert!(err.closes_connection());
        }
        assert_eq!(
            decode_gateway(r#"{"type":"ping","nonce":1}"#)
                .unwrap_err()
                .code,
            ErrorCode::Malformed
        );
    }

    #[test]
    fn malformed_input_is_rejected() {
        for line in [
            "",
            "not json",
            "[]",
            "42",
            r#"{"v":1}"#,
            r#"{"v":1,"type":"ping"}"#,
            r#"{"v":1,"type":7}"#,
        ] {
            let err = decode_gateway(line).unwrap_err();
            assert_eq!(err.code, ErrorCode::Malformed, "{line}");
            assert!(!err.closes_connection());
        }
    }

    #[test]
    fn unknown_type_keeps_the_command_id() {
        let err = decode_gateway(&format!(
            r#"{{"v":1,"type":"cancel_order","command_id":"{ID}"}}"#
        ))
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::UnknownType);
        assert_eq!(err.command_id.as_deref(), Some(ID));
    }

    #[test]
    fn invalid_values_are_invalid_value_with_command_id() {
        let base = encode_gateway(&submit()).unwrap();
        for (from, to) in [
            ("\"buy\"", "\"hold\""),
            ("\"limit\"", "\"market\""),
            ("\"1\"", "\"0\""),
            ("\"1\"", "\"-1\""),
            ("\"99.75\"", "\"99.\""),
            ("\"99.75\"", "\"abc\""),
            (ID, "not-a-uuid"),
        ] {
            let line = base.replace(from, to);
            let err = decode_gateway(&line).unwrap_err();
            assert_eq!(err.code, ErrorCode::InvalidValue, "{line}");
        }
        let line = base.replace("\"99.75\"", "\"abc\"");
        assert_eq!(
            decode_gateway(&line).unwrap_err().command_id.as_deref(),
            Some(ID)
        );
    }

    #[test]
    fn json_numbers_are_not_accepted_as_decimals() {
        let line = format!(
            r#"{{"v":1,"type":"submit_order","command_id":"{ID}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":1,"price":99.75}}"#
        );
        assert_eq!(
            decode_gateway(&line).unwrap_err().code,
            ErrorCode::Malformed
        );
    }

    #[test]
    fn line_limit_is_enforced_both_ways() {
        let big = GatewayMessage::SubmitOrder {
            command_id: ID.into(),
            account: "A".repeat(MAX_LINE_BYTES),
            symbol: "SYN".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: "1".into(),
            price: "1".into(),
        };
        assert!(encode_gateway(&big).is_err());
        let long = format!(
            "{{\"v\":1,\"type\":\"ping\",\"nonce\":1,\"pad\":\"{}\"}}",
            "x".repeat(MAX_LINE_BYTES)
        );
        assert_eq!(
            decode_gateway(&long).unwrap_err().code,
            ErrorCode::Malformed
        );
        // Exactly at the limit decodes.
        let head = "{\"v\":1,\"type\":\"ping\",\"nonce\":1,\"pad\":\"";
        let pad = "x".repeat(MAX_LINE_BYTES - head.len() - 2);
        let exact = format!("{head}{pad}\"}}");
        assert_eq!(exact.len(), MAX_LINE_BYTES);
        assert!(decode_gateway(&exact).is_ok());
        // The terminator does not count towards the limit.
        assert!(decode_gateway(&format!("{exact}\n")).is_ok());
        assert!(decode_gateway(&format!("{exact}\r\n")).is_ok());
        assert_eq!(
            decode_gateway(&format!("{exact} \n")).unwrap_err().code,
            ErrorCode::Malformed
        );
    }

    #[test]
    fn decimal_helper_rules() {
        for ok in ["1", "0.25", "100.25", "0.0001", "10"] {
            assert!(is_positive_decimal(ok), "{ok}");
        }
        for bad in [
            "",
            "0",
            "0.00",
            ".5",
            "1.",
            "-1",
            "1e3",
            "1,5",
            " 1",
            "+1",
            "0.0000000001",
            "1234567890123456789012345678901",
        ] {
            assert!(!is_positive_decimal(bad), "{bad}");
        }
    }

    #[test]
    fn an_over_long_decimal_is_invalid_value() {
        let line = encode_gateway(&submit())
            .unwrap()
            .replace("\"99.75\"", "\"99.7500000001\"");
        assert_eq!(
            decode_gateway(&line).unwrap_err().code,
            ErrorCode::InvalidValue
        );
    }

    #[test]
    fn decode_tolerates_a_trailing_newline() {
        assert!(decode_gateway("{\"v\":1,\"type\":\"ping\",\"nonce\":1}\r\n").is_ok());
    }
}
