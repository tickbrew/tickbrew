//! `read`, `watch` and `exec`.

use std::{
    cell::Cell,
    io::{IsTerminal, Read},
    time::Duration,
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
            eprintln!("tickbrew read: {m}");
            return UNAVAILABLE;
        }
        Err(Fault::Lost(m)) => {
            eprintln!("tickbrew read: {m}");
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
                "tickbrew read: unexpected reply (HTTP {}): {}",
                reply.status,
                String::from_utf8_lossy(&reply.body).trim()
            );
            TRANSPORT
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

/// The request body of `exec`: the argument, or stdin for `-` or no argument. A `submit`, `cancel` or `modify` without `command_id` gets one.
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
        Some("submit" | "cancel" | "modify")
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

fn in_flight(order: &Value) -> bool {
    matches!(order["state"].as_str(), Some("forwarded" | "received"))
}

fn command_open(command: &Value) -> bool {
    matches!(
        command["state"].as_str(),
        Some("forwarded" | "received" | "pending")
    )
}

/// Sends the request once. A submit is then followed (by reading the order list) until the order leaves
/// `forwarded`/`received`, and a cancel or modify (by reading the order) until its command leaves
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
        if let (Some(id), true, false) = (
            &command_id,
            reply_json["order"].is_object(),
            reply_json["command"].is_object(),
        ) {
            while in_flight(&reply_json["order"]) {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let poll =
                    http::send(&config.server, token, "GET", &uri(path), None, &connected).await;
                let order = poll.ok().filter(|r| r.status == 200).and_then(|r| {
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
                });
                let Some(order) = order else {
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
        }
        if let (Some(id), true) = (&command_id, reply_json["command"].is_object()) {
            while command_open(&reply_json["command"]) {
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
            Some("denied" | "rejected")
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
