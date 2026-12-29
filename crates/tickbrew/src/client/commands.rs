//! `read`, `watch`, `exec` and `clx`.

use std::{
    cell::Cell,
    io::{IsTerminal, Read},
    time::{Duration, Instant},
};

use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, client::IntoClientRequest};

use super::{
    Config, DENIED, OK, REFUSED, TRANSPORT, UNAVAILABLE, UNKNOWN, USAGE,
    http::{self, Fault},
    out_line, refusal,
};

const SUBPROTOCOL: &str = "tickbrew.v1";

fn uri(path: &str) -> String {
    format!("/v1/ns/{path}")
}

pub async fn read(config: &Config, path: &str) -> i32 {
    read_named("read", config, path).await
}

pub async fn engine_status(config: &Config) -> i32 {
    read_named("engine-status", config, "engine").await
}

async fn read_named(command: &str, config: &Config, path: &str) -> i32 {
    let connected = Cell::new(false);
    let reply = match http::send(
        &config.server,
        config.token.as_deref(),
        "GET",
        &uri(path),
        None,
        &connected,
    )
    .await
    {
        Ok(r) => r,
        Err(Fault::NotSent(m)) => {
            eprintln!("tickbrew {command}: {m}");
            return UNAVAILABLE;
        }
        Err(Fault::Lost(m)) => {
            eprintln!("tickbrew {command}: {m}");
            return TRANSPORT;
        }
    };
    if let Some(code) = refusal(reply.status, &reply.body) {
        return code;
    }
    match serde_json::from_slice::<Value>(&reply.body) {
        Ok(v) if (200..300).contains(&reply.status) => out_line(&v.to_string()).err().unwrap_or(OK),
        _ => {
            eprintln!(
                "tickbrew {command}: unexpected reply (HTTP {}): {}",
                reply.status,
                String::from_utf8_lossy(&reply.body).trim()
            );
            TRANSPORT
        }
    }
}

pub async fn engine_start(config: &Config, timeout: Duration) -> i32 {
    let connected = Cell::new(false);
    let work = async {
        let payload = json!({"op": "start"}).to_string().into_bytes();
        let reply = match http::send(
            &config.server,
            config.token.as_deref(),
            "POST",
            &uri("engine"),
            Some(payload),
            &connected,
        )
        .await
        {
            Ok(r) => r,
            Err(Fault::NotSent(m)) => {
                eprintln!("tickbrew engine-start: {m}; nothing was sent");
                return UNAVAILABLE;
            }
            Err(Fault::Lost(m)) => {
                eprintln!("tickbrew engine-start: {m}; the outcome is unknown");
                return unknown_line("engine:/", None);
            }
        };
        if let Some(code) = refusal(reply.status, &reply.body) {
            return code;
        }
        match serde_json::from_slice::<Value>(&reply.body) {
            Ok(v) if (200..300).contains(&reply.status) => {
                out_line(&v.to_string()).err().unwrap_or(OK)
            }
            _ => {
                eprintln!(
                    "tickbrew engine-start: unexpected reply (HTTP {}); the outcome is unknown",
                    reply.status
                );
                unknown_line("engine:/", None)
            }
        }
    };
    match tokio::time::timeout(timeout, work).await {
        Ok(code) => code,
        Err(_) if connected.get() => {
            eprintln!("tickbrew engine-start: the client deadline expired; the outcome is unknown");
            unknown_line("engine:/", None)
        }
        Err(_) => {
            eprintln!(
                "tickbrew engine-start: the client deadline expired before the server was reached"
            );
            UNAVAILABLE
        }
    }
}

pub async fn watch(config: &Config, path: &str) -> i32 {
    // Everything that can be validated is, before the connection is opened.
    let url = format!("ws://{}{}", config.server, uri(path));
    let mut request = match url.as_str().into_client_request() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("tickbrew watch: invalid server URL or path ({url}): {e}");
            return USAGE;
        }
    };
    let protocols = match &config.token {
        Some(token) => format!("{SUBPROTOCOL}, bearer.{token}"),
        None => SUBPROTOCOL.to_owned(),
    };
    match protocols.parse() {
        Ok(value) => {
            request
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", value);
        }
        Err(_) => {
            eprintln!("tickbrew watch: the token cannot be sent as a WebSocket subprotocol");
            return USAGE;
        }
    }
    let stream = match tokio::net::TcpStream::connect(&config.server).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("tickbrew watch: cannot connect to {}: {e}", config.server);
            return UNAVAILABLE;
        }
    };
    // After the TCP connection exists, every handshake failure is a transport failure (1), never "not forwarded".
    let mut socket = match tokio_tungstenite::client_async(request, stream).await {
        Ok((socket, response)) => {
            let selected = response
                .headers()
                .get("Sec-WebSocket-Protocol")
                .and_then(|v| v.to_str().ok());
            if selected != Some(SUBPROTOCOL) {
                eprintln!(
                    "tickbrew watch: the server did not select the {SUBPROTOCOL} subprotocol"
                );
                return TRANSPORT;
            }
            socket
        }
        Err(WsError::Http(response)) => {
            let status = response.status().as_u16();
            let body = response.body().clone().unwrap_or_default();
            return refusal(status, &body).unwrap_or_else(|| {
                eprintln!("tickbrew watch: unexpected HTTP {status}");
                TRANSPORT
            });
        }
        Err(e) => {
            eprintln!("tickbrew watch: {e}");
            return TRANSPORT;
        }
    };
    while let Some(frame) = socket.next().await {
        let text = match frame {
            Ok(Message::Text(t)) => t,
            Ok(Message::Close(_)) => break,
            Ok(_) => continue,
            Err(e) => {
                eprintln!("tickbrew watch: connection lost: {e}");
                return TRANSPORT;
            }
        };
        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
            eprintln!("tickbrew watch: the server sent a frame that is not JSON");
            return TRANSPORT;
        };
        if let Err(code) = out_line(&value.to_string()) {
            return code;
        }
        if value["type"] == "closed" {
            return if value["reason"] == "grant_revoked" {
                REFUSED
            } else {
                OK
            };
        }
    }
    eprintln!("tickbrew watch: the stream ended without a closing message");
    TRANSPORT
}

/// The request body of `exec`: the argument, or stdin for `-` or no argument. A `submit`, `cancel`, `modify`
/// or `close`/`keep` (on `<account>/positions/<position_id>`), or settings `set` without `command_id` gets one.
pub fn exec_body(arg: Option<&str>) -> Result<Value, String> {
    let text = match arg {
        Some(a) if a != "-" => a.to_owned(),
        _ => {
            let mut stdin = std::io::stdin();
            if arg.is_none() && stdin.is_terminal() {
                return Err("missing <json> body (pass it as an argument or on stdin)".into());
            }
            let mut text = String::new();
            stdin
                .read_to_string(&mut text)
                .map_err(|e| format!("cannot read the body from stdin: {e}"))?;
            text
        }
    };
    let mut body: Value =
        serde_json::from_str(&text).map_err(|e| format!("the body is not valid JSON: {e}"))?;
    let Some(object) = body.as_object_mut() else {
        return Err("the body must be a JSON object".into());
    };
    if matches!(
        object.get("op").and_then(Value::as_str),
        Some("submit" | "cancel" | "modify" | "close" | "keep" | "set")
    ) && !object.contains_key("command_id")
    {
        object.insert("command_id".into(), uuid::Uuid::new_v4().to_string().into());
    }
    Ok(body)
}

fn unknown_line(path: &str, command_id: Option<&str>) -> i32 {
    let mut line = json!({"state": "unknown", "path": path});
    if let Some(id) = command_id {
        line["command_id"] = id.into();
    }
    // Whatever happens to stdout (closed pipe, write error), the outcome is unknown: always 5.
    let _ = out_line(&line.to_string());
    UNKNOWN
}

/// How long a stop that NautilusTrader refused is waited for before it is taken as not converted: the engine's
/// `conversion` follows the refusal within a few milliseconds, but the Gateway publishes the two separately.
const CONVERSION_GRACE: Duration = Duration::from_secs(1);

/// The path of the order `command_id` of the same account as `path`
/// (`adapter/<adapter>/<broker>/<environment>/<number>`: five segments).
fn order_path(path: &str, command_id: &str) -> String {
    let segments: Vec<&str> = path.trim_start_matches('/').split('/').take(5).collect();
    format!("{}/orders/{command_id}", segments.join("/"))
}

/// Reads one order at `path`; `None` unless the Gateway answered `200` with an order.
async fn read_order(
    config: &Config,
    token: Option<&str>,
    path: &str,
    connected: &Cell<bool>,
) -> Option<Value> {
    let reply = http::send(&config.server, token, "GET", &uri(path), None, connected)
        .await
        .ok()
        .filter(|r| r.status == 200)?;
    let single: Value = serde_json::from_slice(&reply.body).ok()?;
    single["order"].is_object().then(|| single["order"].clone())
}

/// A submitted stop that NautilusTrader refused and whose choice is `market`: the engine converts it, so a
/// `converted_to` follows the refusal.
fn conversion_expected(order: &Value) -> bool {
    order["state"] == "rejected"
        && order["stop_in_market"] == "market"
        && matches!(order["order_type"].as_str(), Some("stop" | "stop_limit"))
}

/// Follows the market order `market_id` of a converted stop until it leaves `forwarded`/`received`, prints
/// `{"order":<stop>,"market_order":<market>}` (plus `"command"` for a modify) and returns the exit code of the
/// market order.
async fn follow_market(
    config: &Config,
    path: &str,
    market_id: &str,
    stop: &Value,
    command: Option<&Value>,
    connected: &Cell<bool>,
    command_id: Option<&str>,
) -> i32 {
    let token = config.token.as_deref();
    let market_path = order_path(path, market_id);
    let market = loop {
        match read_order(config, token, &market_path, connected).await {
            Some(order) if !in_flight(&order) => break order,
            Some(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            None => {
                eprintln!(
                    "tickbrew exec: the market order can no longer be followed; the outcome is unknown"
                );
                return unknown_line(path, command_id);
            }
        }
    };
    if market["state"] == "unknown" {
        eprintln!(
            "tickbrew exec: the market order is unknown ({}); nothing was resent",
            market["unknown_reason"]
                .as_str()
                .unwrap_or("no reason given")
        );
        return unknown_line(path, command_id);
    }
    // The stop as it is now: a converted modify cancels it after the conversion started.
    let stop_id = stop["command_id"].as_str().unwrap_or_default();
    let stop = read_order(config, token, &order_path(path, stop_id), connected)
        .await
        .unwrap_or_else(|| stop.clone());
    let mut line = json!({"order": stop, "market_order": market});
    if let Some(command) = command {
        line["command"] = command["command_id"]
            .as_str()
            .and_then(|id| {
                stop["commands"]
                    .as_array()?
                    .iter()
                    .find(|c| c["command_id"].as_str() == Some(id))
                    .cloned()
            })
            .unwrap_or_else(|| command.clone());
    }
    let printed = out_line(&line.to_string());
    if matches!(
        market["state"].as_str(),
        Some("denied" | "rejected" | "refused")
    ) {
        return DENIED;
    }
    printed.err().unwrap_or(OK)
}

/// Whether a modify command still has a conversion step to wait for: a `rejected` modify whose choice is
/// `market` (the conversion follows within `CONVERSION_GRACE`), or a `converted` one that has neither a market
/// order (`converted_to`) nor an abort reason yet.
fn awaiting_conversion(
    order: &Value,
    command: &Value,
    rejected_since: &mut Option<Instant>,
) -> bool {
    // Only a stop or stop-limit is ever converted; an order that became `unknown` ends the wait (the caller
    // reports it as an unknown outcome).
    if !matches!(order["order_type"].as_str(), Some("stop" | "stop_limit"))
        || order["state"] == "unknown"
    {
        return false;
    }
    match command["state"].as_str() {
        Some("rejected")
            if command["op"] == "modify" && command["requested"]["stop_in_market"] == "market" =>
        {
            rejected_since.get_or_insert_with(Instant::now).elapsed() < CONVERSION_GRACE
        }
        Some("converted") => order["converted_to"].is_null() && command["reason"].is_null(),
        _ => false,
    }
}

/// Whether the stop became `unknown` while a conversion was still expected of its modify: the outcome of the
/// conversion cannot be established.
fn conversion_unknown(order: &Value, command: &Value) -> bool {
    order["state"] == "unknown"
        && matches!(order["order_type"].as_str(), Some("stop" | "stop_limit"))
        && match command["state"].as_str() {
            Some("rejected") => {
                command["op"] == "modify" && command["requested"]["stop_in_market"] == "market"
            }
            Some("converted") => order["converted_to"].is_null() && command["reason"].is_null(),
            _ => false,
        }
}

fn in_flight(order: &Value) -> bool {
    if order["netting"].is_object() {
        return !matches!(
            order["netting"]["status"].as_str(),
            Some("filled" | "incomplete" | "unknown")
        );
    }
    matches!(order["state"].as_str(), Some("forwarded" | "received"))
}

fn command_open(command: &Value) -> bool {
    matches!(
        command["state"].as_str(),
        Some("forwarded" | "received" | "pending")
    )
}

fn external_cancel_in_flight(order: &Value, command_id: &str) -> bool {
    order["state"] == "working"
        && order["cancel"]["command_id"]
            .as_str()
            .is_some_and(|c| c.eq_ignore_ascii_case(command_id))
        && order["cancel"]["state"] == "pending"
}

fn external_cancel_outcome(order: &Value, command_id: &str) -> i32 {
    match order["state"].as_str() {
        Some("canceled") => OK,
        Some("filled" | "expired" | "rejected") => DENIED,
        Some("working")
            if order["cancel"]["command_id"]
                .as_str()
                .is_some_and(|c| c.eq_ignore_ascii_case(command_id)) =>
        {
            match order["cancel"]["state"].as_str() {
                Some("rejected" | "refused") => DENIED,
                _ => UNKNOWN,
            }
        }
        _ => UNKNOWN,
    }
}

/// Sends the request once. A submit, close or keep follows `netting.status` when present, otherwise
/// until the order leaves `forwarded`/`received`. A cancel or modify reads the order until its command leaves
/// `forwarded`/`received`/`pending`, because the Gateway only decides `unknown` after its own deadline.
pub async fn exec(config: &Config, path: &str, body: Value, timeout: Duration) -> i32 {
    let command_id = body["command_id"].as_str().map(str::to_owned);
    let connected = Cell::new(false);
    let work = async {
        let payload = body.to_string().into_bytes();
        let token = config.token.as_deref();
        let reply = match http::send(
            &config.server,
            token,
            "POST",
            &uri(path),
            Some(payload),
            &connected,
        )
        .await
        {
            Ok(r) => r,
            Err(Fault::NotSent(m)) => {
                eprintln!("tickbrew exec: {m}; nothing was sent");
                return UNAVAILABLE;
            }
            Err(Fault::Lost(m)) => {
                eprintln!("tickbrew exec: {m}; the outcome is unknown and nothing was resent");
                return unknown_line(path, command_id.as_deref());
            }
        };
        if let Some(code) = refusal(reply.status, &reply.body) {
            return code;
        }
        let parsed = serde_json::from_slice::<Value>(&reply.body).ok();
        let Some(mut reply_json) = parsed.filter(|_| (200..300).contains(&reply.status)) else {
            eprintln!(
                "tickbrew exec: unexpected reply (HTTP {}); the outcome is unknown and nothing was resent",
                reply.status
            );
            return unknown_line(path, command_id.as_deref());
        };
        if reply.status == 202
            && (reply_json["state"] == "unknown"
                || (!reply_json["order"].is_object()
                    && !reply_json["command"].is_object()
                    && !reply_json["external_order"].is_object()))
        {
            eprintln!("tickbrew exec: the outcome is unknown; nothing was resent");
            return unknown_line(path, command_id.as_deref());
        }
        if let (Some(id), true) = (&command_id, reply_json["external_order"].is_object()) {
            while external_cancel_in_flight(&reply_json["external_order"], id) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let poll =
                    http::send(&config.server, token, "GET", &uri(path), None, &connected).await;
                let followed = poll.ok().filter(|r| r.status == 200).and_then(|r| {
                    let single: Value = serde_json::from_slice(&r.body).ok()?;
                    single["external_order"]
                        .is_object()
                        .then(|| single["external_order"].clone())
                });
                let Some(external_order) = followed else {
                    eprintln!(
                        "tickbrew exec: the external order can no longer be followed; the outcome is unknown"
                    );
                    return unknown_line(path, command_id.as_deref());
                };
                reply_json = json!({"external_order": external_order});
            }
            let code = external_cancel_outcome(&reply_json["external_order"], id);
            if code == UNKNOWN {
                eprintln!(
                    "tickbrew exec: the external order cancel outcome is unknown; nothing was resent"
                );
                return unknown_line(path, command_id.as_deref());
            }
            let printed = out_line(&reply_json.to_string());
            return if code == DENIED {
                DENIED
            } else {
                printed.err().unwrap_or(OK)
            };
        }
        if let (Some(id), true, false) = (
            &command_id,
            reply_json["order"].is_object(),
            reply_json["command"].is_object(),
        ) {
            while in_flight(&reply_json["order"]) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let order = if matches!(body["op"].as_str(), Some("close" | "keep")) {
                    read_order(config, token, &order_path(path, id), &connected).await
                } else {
                    let poll =
                        http::send(&config.server, token, "GET", &uri(path), None, &connected)
                            .await;
                    poll.ok().filter(|r| r.status == 200).and_then(|r| {
                        let list: Value = serde_json::from_slice(&r.body).ok()?;
                        list["orders"]
                            .as_array()?
                            .iter()
                            .find(|o| {
                                o["command_id"]
                                    .as_str()
                                    .is_some_and(|c| c.eq_ignore_ascii_case(id))
                            })
                            .cloned()
                    })
                };
                let Some(order) = order else {
                    eprintln!(
                        "tickbrew exec: the order can no longer be followed; the outcome is unknown"
                    );
                    return unknown_line(path, command_id.as_deref());
                };
                reply_json = json!({"order": order});
            }
            if reply_json["order"]["netting"].is_object() {
                let status = reply_json["order"]["netting"]["status"].as_str();
                if status == Some("unknown") {
                    eprintln!("tickbrew exec: the netting outcome is unknown; nothing was resent");
                    return unknown_line(path, command_id.as_deref());
                }
                let printed = out_line(&reply_json.to_string());
                return if status == Some("incomplete") {
                    DENIED
                } else {
                    printed.err().unwrap_or(OK)
                };
            }
            if reply_json["order"]["state"] == "unknown" {
                eprintln!(
                    "tickbrew exec: the order is unknown ({}); nothing was resent",
                    reply_json["order"]["unknown_reason"]
                        .as_str()
                        .unwrap_or("no reason given")
                );
                return unknown_line(path, command_id.as_deref());
            }
            // A stop in the market with the choice `market` is converted: follow the market order instead.
            let stop_path = order_path(path, id);
            let waited = Instant::now();
            while conversion_expected(&reply_json["order"])
                && reply_json["order"]["converted_to"].is_null()
                && waited.elapsed() < CONVERSION_GRACE
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let Some(order) = read_order(config, token, &stop_path, &connected).await else {
                    eprintln!(
                        "tickbrew exec: the order can no longer be followed; the outcome is unknown"
                    );
                    return unknown_line(path, command_id.as_deref());
                };
                reply_json = json!({"order": order});
            }
            if reply_json["order"]["state"] == "unknown" {
                eprintln!(
                    "tickbrew exec: the order is unknown ({}); nothing was resent",
                    reply_json["order"]["unknown_reason"]
                        .as_str()
                        .unwrap_or("no reason given")
                );
                return unknown_line(path, command_id.as_deref());
            }
            if let Some(market_id) = reply_json["order"]["converted_to"].as_str() {
                return follow_market(
                    config,
                    path,
                    market_id,
                    &reply_json["order"],
                    None,
                    &connected,
                    command_id.as_deref(),
                )
                .await;
            }
        }
        if let (Some(id), true) = (&command_id, reply_json["command"].is_object()) {
            let mut rejected_since = None;
            while command_open(&reply_json["command"])
                || awaiting_conversion(
                    &reply_json["order"],
                    &reply_json["command"],
                    &mut rejected_since,
                )
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let poll =
                    http::send(&config.server, token, "GET", &uri(path), None, &connected).await;
                let followed = poll.ok().filter(|r| r.status == 200).and_then(|r| {
                    let single: Value = serde_json::from_slice(&r.body).ok()?;
                    let order = single["order"].clone();
                    let command = order["commands"]
                        .as_array()?
                        .iter()
                        .find(|c| {
                            c["command_id"]
                                .as_str()
                                .is_some_and(|c| c.eq_ignore_ascii_case(id))
                        })
                        .cloned()?;
                    Some((order, command))
                });
                let Some((order, command)) = followed else {
                    eprintln!(
                        "tickbrew exec: the command can no longer be followed; the outcome is unknown"
                    );
                    return unknown_line(path, command_id.as_deref());
                };
                reply_json = json!({"order": order, "command": command});
            }
            if reply_json["command"]["state"] == "unknown" {
                eprintln!(
                    "tickbrew exec: the command is unknown ({}); nothing was resent",
                    reply_json["command"]["unknown_reason"]
                        .as_str()
                        .unwrap_or("no reason given")
                );
                return unknown_line(path, command_id.as_deref());
            }
            if conversion_unknown(&reply_json["order"], &reply_json["command"]) {
                eprintln!(
                    "tickbrew exec: the order is unknown ({}); the conversion outcome is unknown and nothing was resent",
                    reply_json["order"]["unknown_reason"]
                        .as_str()
                        .unwrap_or("no reason given")
                );
                return unknown_line(path, command_id.as_deref());
            }
            if reply_json["command"]["state"] == "converted" {
                if let Some(market_id) = reply_json["order"]["converted_to"].as_str() {
                    return follow_market(
                        config,
                        path,
                        market_id,
                        &reply_json["order"],
                        Some(&reply_json["command"]),
                        &connected,
                        command_id.as_deref(),
                    )
                    .await;
                }
                // Aborted: no market order was sent; the command says why.
                let _ = out_line(&reply_json.to_string());
                return DENIED;
            }
            let printed = out_line(&reply_json.to_string());
            if matches!(
                reply_json["command"]["state"].as_str(),
                Some("rejected" | "superseded" | "refused")
            ) {
                return DENIED;
            }
            return printed.err().unwrap_or(OK);
        }
        let printed = out_line(&reply_json.to_string());
        if matches!(
            reply_json["order"]["state"].as_str(),
            Some("denied" | "rejected" | "refused")
        ) {
            return DENIED;
        }
        printed.err().unwrap_or(OK)
    };
    match tokio::time::timeout(timeout, work).await {
        Ok(code) => code,
        Err(_) if connected.get() => {
            eprintln!(
                "tickbrew exec: the client deadline expired; the outcome is unknown and nothing was resent"
            );
            unknown_line(path, command_id.as_deref())
        }
        Err(_) => {
            eprintln!("tickbrew exec: the client deadline expired before the server was reached");
            UNAVAILABLE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{exec_body, order_path};

    #[test]
    fn close_exec_body_generates_a_command_id_only_when_absent() {
        let first = exec_body(Some(r#"{"op":"close"}"#)).unwrap();
        let second = exec_body(Some(r#"{"op":"close"}"#)).unwrap();
        assert!(uuid::Uuid::parse_str(first["command_id"].as_str().unwrap()).is_ok());
        assert_ne!(first["command_id"], second["command_id"]);
        let explicit = r#"{"op":"close","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a"}"#;
        assert_eq!(
            exec_body(Some(explicit)).unwrap(),
            serde_json::from_str::<serde_json::Value>(explicit).unwrap()
        );
    }

    #[test]
    fn the_order_path_uses_the_orders_collection_even_for_a_close() {
        let account = "adapter/sim/TickBrew/sim/SIM-001";
        let expected = format!("{account}/orders/id");
        for suffix in ["orders", "orders/other", "positions/P%2F1"] {
            assert_eq!(order_path(&format!("{account}/{suffix}"), "id"), expected);
        }
    }

    #[test]
    fn external_cancel_in_flight_and_outcome_mapping() {
        use super::{
            DENIED, OK, UNKNOWN, external_cancel_in_flight, external_cancel_outcome, json,
        };
        let id = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0a";
        let pending =
            json!({"state":"working","cancel":{"command_id":id,"state":"pending","reason":null}});
        assert!(external_cancel_in_flight(&pending, &id.to_uppercase()));

        for (record, expected) in [
            (
                json!({"state":"canceled","cancel":{"command_id":id,"state":"pending","reason":null}}),
                OK,
            ),
            (
                json!({"state":"working","cancel":{"command_id":id,"state":"rejected","reason":"no"}}),
                DENIED,
            ),
            (
                json!({"state":"working","cancel":{"command_id":id,"state":"refused","reason":"not_owned: no"}}),
                DENIED,
            ),
            (
                json!({"state":"filled","cancel":{"command_id":id,"state":"pending","reason":null}}),
                DENIED,
            ),
            (
                json!({"state":"expired","cancel":{"command_id":id,"state":"pending","reason":null}}),
                DENIED,
            ),
            (
                json!({"state":"rejected","cancel":{"command_id":id,"state":"pending","reason":null}}),
                DENIED,
            ),
            (
                json!({"state":"working","cancel":{"command_id":id,"state":"unknown","reason":null}}),
                UNKNOWN,
            ),
            (
                json!({"state":"unknown","cancel":{"command_id":id,"state":"unknown","reason":null}}),
                UNKNOWN,
            ),
            (
                json!({"state":"working","cancel":{"command_id":"11111111-1111-4111-8111-111111111111","state":"unknown","reason":"invalid_state: cancel already in flight"}}),
                UNKNOWN,
            ),
        ] {
            assert!(!external_cancel_in_flight(&record, id), "{record}");
            assert_eq!(external_cancel_outcome(&record, id), expected, "{record}");
        }
    }
}

/// Unknown takes precedence over a known failure, including a missing final summary or unchecked accounts.
fn clx_exit_code(reply: &Value) -> i32 {
    let Some(results) = reply["results"].as_array() else {
        return UNKNOWN;
    };
    let has_incomplete_accounts = match reply.get("incomplete_accounts") {
        None => false,
        Some(Value::Array(items)) => !items.is_empty(),
        Some(_) => true,
    };
    if reply["complete"] != true
        || has_incomplete_accounts
        || results.iter().any(|r| {
            !matches!(
                r["outcome"].as_str(),
                Some(
                    "canceled"
                        | "closed"
                        | "filled"
                        | "left_external"
                        | "left_unknown_owner"
                        | "rejected"
                        | "not_closed"
                )
            )
        })
    {
        UNKNOWN
    } else if results.iter().any(|r| {
        matches!(
            r["outcome"].as_str(),
            Some("rejected" | "not_closed" | "left_unknown_owner")
        )
    }) {
        DENIED
    } else {
        OK
    }
}

/// Only an explicit warnings_confirm=off snapshot skips confirmation; every read failure keeps it enabled.
pub async fn clx_confirmation_settings(
    config: &Config,
    path: &str,
    timeout: Duration,
) -> (bool, Option<String>) {
    let connected = Cell::new(false);
    let settings_uri = uri(&format!("{path}/settings"));
    let request = http::send(
        &config.server,
        config.token.as_deref(),
        "GET",
        &settings_uri,
        None,
        &connected,
    );
    match tokio::time::timeout(timeout, request).await {
        Ok(Ok(reply)) if reply.status == 200 => serde_json::from_slice::<Value>(&reply.body)
            .map(|v| {
                (
                    v["settings"]["warnings_confirm"]["value"] == "off",
                    v["settings"]["authority"]["value"]
                        .as_str()
                        .map(str::to_owned),
                )
            })
            .unwrap_or_default(),
        _ => (false, None),
    }
}

fn write_out_line(
    out: &mut dyn std::io::Write,
    err: &mut dyn std::io::Write,
    line: &str,
) -> Result<(), i32> {
    match writeln!(out, "{line}").and_then(|()| out.flush()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Err(OK),
        Err(e) => {
            let _ = writeln!(err, "tickbrew: cannot write to stdout: {e}");
            Err(TRANSPORT)
        }
    }
}

fn write_unknown_line(
    out: &mut dyn std::io::Write,
    err: &mut dyn std::io::Write,
    path: &str,
    command_id: Option<&str>,
) -> i32 {
    let mut line = json!({"state": "unknown", "path": path});
    if let Some(id) = command_id {
        line["command_id"] = id.into();
    }
    let _ = write_out_line(out, err, &line.to_string());
    UNKNOWN
}

pub async fn clx(config: &Config, path: &str, timeout: Duration) -> i32 {
    clx_with_io(
        config,
        path,
        timeout,
        &mut std::io::stdout(),
        &mut std::io::stderr(),
    )
    .await
}

async fn clx_with_io(
    config: &Config,
    path: &str,
    timeout: Duration,
    out: &mut dyn std::io::Write,
    err: &mut dyn std::io::Write,
) -> i32 {
    let id = uuid::Uuid::new_v4().to_string();
    let connected = Cell::new(false);
    let request_uri = uri(path);
    let request = http::send(
        &config.server,
        config.token.as_deref(),
        "POST",
        &request_uri,
        Some(
            json!({"op":"panic_close","command_id":id})
                .to_string()
                .into_bytes(),
        ),
        &connected,
    );
    let reply = match tokio::time::timeout(timeout, request).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(Fault::NotSent(m))) => {
            let _ = writeln!(err, "tickbrew clx: {m}; nothing was sent");
            return UNAVAILABLE;
        }
        Err(_) if !connected.get() => {
            let _ = writeln!(
                err,
                "tickbrew clx: deadline expired before connecting; nothing was sent"
            );
            return UNAVAILABLE;
        }
        fault => {
            let message = match fault {
                Ok(Err(Fault::Lost(m))) => m,
                _ => "client deadline expired".into(),
            };
            let _ = writeln!(
                err,
                "tickbrew clx: {message}; the outcome is unknown and nothing was resent"
            );
            return write_unknown_line(out, err, path, Some(&id));
        }
    };
    if let Some(code) = refusal(reply.status, &reply.body) {
        return code;
    }
    let parsed = serde_json::from_slice::<Value>(&reply.body).ok();
    let Some(reply) = parsed.filter(|v| {
        (200..300).contains(&reply.status)
            && v["command_id"].as_str() == Some(&id)
            && v["accounts"]
                .as_array()
                .is_some_and(|a| a.iter().all(Value::is_string))
            && v["complete"].is_boolean()
            && v["results"].is_array()
            && v.get("incomplete_accounts").is_none_or(|a| {
                a.as_array().is_some_and(|items| {
                    items
                        .iter()
                        .all(|item| item["account"].is_string() && item["reason"].is_string())
                })
            })
    }) else {
        let _ = writeln!(
            err,
            "tickbrew clx: unexpected reply; the outcome is unknown and nothing was resent"
        );
        return write_unknown_line(out, err, path, Some(&id));
    };
    let code = clx_exit_code(&reply);
    for outcome in ["left_unknown_owner", "left_external"] {
        let results = reply["results"].as_array().unwrap();
        let count = |target: &str| {
            results
                .iter()
                .filter(|r| r["outcome"] == outcome && r["target"] == target)
                .count()
        };
        let positions = count("position");
        let orders = count("order");
        if positions + orders > 0 {
            let _ = writeln!(
                err,
                "tickbrew clx: {outcome}: {positions} positions and {orders} orders stay open"
            );
        }
    }
    let incomplete_accounts = reply
        .get("incomplete_accounts")
        .and_then(Value::as_array)
        .filter(|a| !a.is_empty());
    if let Some(incomplete) = incomplete_accounts {
        for entry in incomplete {
            let account = entry["account"].as_str().unwrap_or_default();
            let reason = entry["reason"].as_str().unwrap_or_default();
            let _ = writeln!(
                err,
                "tickbrew clx: account could not be checked: {account} ({reason})"
            );
        }
    }
    if code == UNKNOWN {
        let _ = writeln!(
            err,
            "tickbrew clx: the outcome is unknown; nothing was resent"
        );
        // Keep clx_done as the final line when a Gateway summary is available.
        let _ = write_unknown_line(out, err, path, Some(&id));
    }
    let mut counts = serde_json::Map::new();
    for result in reply["results"].as_array().unwrap() {
        if let Some(outcome) = result["outcome"].as_str() {
            let count = counts.entry(outcome).or_insert(json!(0));
            *count = json!(count.as_u64().unwrap() + 1);
        }
        if let Err(write_code) = write_out_line(out, err, &result.to_string()) {
            return if code == OK { write_code } else { code };
        }
    }
    let mut done = json!({"type":"clx_done","command_id":id,"accounts":reply["accounts"],
        "complete":reply["complete"],"counts":counts});
    if let Some(reason) = reply.get("reason") {
        done["reason"] = reason.clone();
    }
    if let Some(incomplete) = incomplete_accounts {
        done["incomplete_accounts"] = Value::Array(incomplete.clone());
    }
    if let Err(write_code) = write_out_line(out, err, &done.to_string()) {
        return if code == OK { write_code } else { code };
    }
    code
}

#[cfg(test)]
mod clx_tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    async fn run_clx_against_reply(mut body_template: Value) -> (i32, Vec<Value>, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut length = 0usize;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).await.unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    length = v.trim().parse().unwrap();
                }
            }
            let mut req_body = vec![0u8; length];
            reader.read_exact(&mut req_body).await.unwrap();
            let req: Value = serde_json::from_slice(&req_body).unwrap();
            body_template["command_id"] = req["command_id"].clone();
            let resp = body_template.to_string();
            let http_resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                resp.len(),
                resp
            );
            stream.write_all(http_resp.as_bytes()).await.unwrap();
        });
        let config = Config {
            server: addr.to_string(),
            token: Some("test".into()),
        };
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = clx_with_io(
            &config,
            "adapter",
            Duration::from_secs(5),
            &mut out,
            &mut err,
        )
        .await;
        server.await.unwrap();
        let lines = String::from_utf8(out)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .collect();
        (code, lines, String::from_utf8(err).unwrap())
    }

    #[test]
    fn clx_exit_mapping_unknown_wins_over_rejection() {
        for (complete, outcomes, expected) in [
            (true, vec!["canceled", "closed", "filled"], OK),
            (true, vec![], OK),
            (true, vec!["left_external", "closed"], OK),
            (true, vec!["left_unknown_owner", "left_external"], DENIED),
            (true, vec!["left_unknown_owner", "unknown"], UNKNOWN),
            (true, vec!["future_outcome"], UNKNOWN),
            (true, vec!["rejected"], DENIED),
            (true, vec!["not_closed"], DENIED),
            (true, vec!["rejected", "unknown"], UNKNOWN),
            (false, vec!["rejected"], UNKNOWN),
            (false, vec![], UNKNOWN),
        ] {
            let results: Vec<Value> = outcomes.iter().map(|o| json!({"outcome":o})).collect();
            assert_eq!(
                clx_exit_code(&json!({"complete":complete,"results":results})),
                expected
            );
        }
        // Any non-empty incomplete_accounts exits 5 even if complete were true.
        assert_eq!(
            clx_exit_code(&json!({
                "complete": true,
                "results": [{"outcome": "closed"}],
                "incomplete_accounts": [{"account": "adapter:/cTrader/Fusion%20Markets/demo/10161651", "reason": "catching up after a lost link"}]
            })),
            UNKNOWN
        );
    }

    #[tokio::test]
    async fn clx_copies_incomplete_accounts_to_clx_done_warns_on_stderr_and_exits_5() {
        let acc1 = "adapter:/cTrader/Fusion%20Markets/demo/10161651";
        let acc2 = "adapter:/cTrader/Demo/demo/20202020";
        let incomplete = json!([
            {"account": acc1, "reason": "catching up after a lost link"},
            {"account": acc2, "reason": "reconciliation incomplete"}
        ]);
        let reply = json!({
            "command_id": "",
            "accounts": [acc1, acc2],
            "complete": false,
            "reason": format!("accounts could not be checked: {acc1} (catching up after a lost link), {acc2} (reconciliation incomplete)"),
            "incomplete_accounts": incomplete,
            "results": [
                {"account": acc1, "target": "position", "target_id": "P-1", "symbol": "EURUSD", "child_command_id": "c.1", "outcome": "closed"}
            ]
        });
        let (code, lines, stderr) = run_clx_against_reply(reply).await;
        assert_eq!(code, UNKNOWN);
        assert_eq!(lines.len(), 3, "{lines:?}");
        assert_eq!(lines[0]["state"], "unknown");
        assert_eq!(lines[1]["outcome"], "closed");
        assert_eq!(lines[2]["type"], "clx_done");
        assert_eq!(lines[2]["complete"], false);
        assert_eq!(lines[2]["incomplete_accounts"], incomplete);
        assert!(stderr.contains(acc1), "stderr must name {acc1}: {stderr}");
        assert!(
            stderr.contains("catching up after a lost link"),
            "stderr must include reason: {stderr}"
        );
        assert!(stderr.contains(acc2), "stderr must name {acc2}: {stderr}");
        assert!(
            stderr.contains("reconciliation incomplete"),
            "stderr must include reason: {stderr}"
        );
    }

    #[tokio::test]
    async fn clx_without_incomplete_accounts_behaves_as_today() {
        let acc = "adapter:/sim/TickBrew/sim/SIM-001";
        let reply = json!({
            "command_id": "",
            "accounts": [acc],
            "complete": true,
            "results": [
                {"account": acc, "target": "position", "target_id": "P-1", "symbol": "SYN", "child_command_id": "c.1", "outcome": "closed"}
            ]
        });
        let (code, lines, stderr) = run_clx_against_reply(reply).await;
        assert_eq!(code, OK);
        assert_eq!(stderr, "");
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert_eq!(lines[1]["type"], "clx_done");
        assert_eq!(lines[1]["complete"], true);
        assert!(lines[1].get("incomplete_accounts").is_none());
        assert!(lines[1].get("reason").is_none());
    }
}
