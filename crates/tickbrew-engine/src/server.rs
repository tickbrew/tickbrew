//! Unix-socket NDJSON server (protocol v0): one client at a time, command log, idempotency, fault switch.

use std::{
    collections::HashMap,
    fs::OpenOptions,
    io::Write,
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use tickbrew_proto::{
    EngineMessage, ErrorCode, GatewayMessage, InstrumentInfo, MAX_LINE_BYTES, Side, decode_gateway,
    encode_engine,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::mpsc,
};

use crate::{
    args::Fault,
    node::{
        self, ACCOUNTS, NAUTILUS_VERSION, NodeCommand, PRICE_PRECISION, QUOTE_CURRENCY, SYMBOL,
        SubmitSpec, TICK_SIZE,
    },
};

/// State shared by every connection for the lifetime of the process.
pub struct Shared {
    node: mpsc::UnboundedSender<NodeCommand>,
    /// `command_id` -> `client_order_id` (idempotency for the process lifetime).
    commands: Mutex<HashMap<String, String>>,
    sequence: AtomicU64,
    command_log: Option<Mutex<std::fs::File>>,
    fault: Option<Fault>,
    fault_fired: AtomicBool,
    exit: mpsc::UnboundedSender<i32>,
    client: Mutex<Option<mpsc::UnboundedSender<String>>>,
    busy: AtomicBool,
}

impl Shared {
    pub fn new(
        node: mpsc::UnboundedSender<NodeCommand>,
        command_log: Option<&Path>,
        fault: Option<Fault>,
        exit: mpsc::UnboundedSender<i32>,
    ) -> std::io::Result<Arc<Self>> {
        let command_log = command_log
            .map(|p| {
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(p)
                    .map(Mutex::new)
            })
            .transpose()?;
        Ok(Arc::new(Self {
            node,
            commands: Mutex::default(),
            sequence: AtomicU64::new(0),
            command_log,
            fault,
            fault_fired: AtomicBool::new(false),
            exit,
            client: Mutex::new(None),
            busy: AtomicBool::new(false),
        }))
    }

    /// Forwards a node message (quote or order event) to the connected client, if any.
    pub fn forward(&self, msg: &EngineMessage) {
        if let Some(tx) = self.client.lock().unwrap().as_ref()
            && let Ok(line) = encode_engine(msg)
        {
            let _ = tx.send(line);
        }
    }

    fn log_command(&self, line: &str) {
        if let Some(log) = &self.command_log {
            let mut file = log.lock().unwrap();
            let _ = writeln!(file, "{}", line.trim_end());
            let _ = file.flush();
        }
    }

    fn next_client_order_id(&self) -> String {
        let seq = self.sequence.fetch_add(1, Ordering::SeqCst) + 1;
        format!("O-{}-{seq:06}", utc_date())
    }
}

/// `YYYYMMDD` of the current UTC day.
fn utc_date() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let z = i64::try_from(secs / 86_400).unwrap_or(0) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}")
}

/// Binds the socket (removing a stale file first) with mode 0600.
pub fn bind(path: &Path) -> std::io::Result<UnixListener> {
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

fn hello() -> EngineMessage {
    EngineMessage::Hello {
        engine: "tickbrew-engine".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        nautilus: NAUTILUS_VERSION.into(),
        accounts: ACCOUNTS.iter().map(|a| a.name.to_owned()).collect(),
        instruments: vec![InstrumentInfo {
            symbol: SYMBOL.into(),
            tick_size: TICK_SIZE.into(),
            price_precision: PRICE_PRECISION,
            quote_currency: QUOTE_CURRENCY.into(),
        }],
    }
}

/// Accepts connections forever; a second concurrent connection gets `busy`.
pub async fn accept_loop(listener: UnixListener, shared: Arc<Shared>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        if shared.busy.swap(true, Ordering::SeqCst) {
            tokio::spawn(refuse_busy(stream));
            continue;
        }
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            handle_connection(stream, &shared).await;
            *shared.client.lock().unwrap() = None;
            shared.busy.store(false, Ordering::SeqCst);
        });
    }
}

async fn refuse_busy(mut stream: UnixStream) {
    let msg = EngineMessage::Error {
        command_id: None,
        code: ErrorCode::Busy,
        message: "another client is already connected".into(),
    };
    if let Ok(line) = encode_engine(&msg) {
        let _ = stream.write_all(format!("{line}\n").as_bytes()).await;
    }
    let _ = stream.shutdown().await;
}

enum Line {
    Text(String),
    TooLong,
    Eof,
}

/// Reads one line of at most [`MAX_LINE_BYTES`] bytes (excluding the newline).
async fn read_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> std::io::Result<Line> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if buf.is_empty() {
                Line::Eof
            } else {
                Line::Text(String::from_utf8_lossy(&buf).into_owned())
            });
        }
        match available.iter().position(|b| *b == b'\n') {
            Some(i) => {
                buf.extend_from_slice(&available[..i]);
                reader.consume(i + 1);
                if buf.len() > MAX_LINE_BYTES {
                    return Ok(Line::TooLong);
                }
                return Ok(Line::Text(String::from_utf8_lossy(&buf).into_owned()));
            }
            None => {
                let n = available.len();
                buf.extend_from_slice(available);
                reader.consume(n);
                if buf.len() > MAX_LINE_BYTES {
                    return Ok(Line::TooLong);
                }
            }
        }
    }
}

async fn handle_connection(stream: UnixStream, shared: &Arc<Shared>) {
    let (read_half, mut write_half) = stream.into_split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let writer = tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            if write_half
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_err()
            {
                break;
            }
        }
        let _ = write_half.shutdown().await;
    });

    // `hello` is queued before the connection is registered for quotes and order events.
    if let Ok(line) = encode_engine(&hello()) {
        let _ = tx.send(line);
    }
    *shared.client.lock().unwrap() = Some(tx.clone());

    let send = |msg: &EngineMessage| {
        if let Ok(line) = encode_engine(msg) {
            let _ = tx.send(line);
        }
    };
    let mut reader = BufReader::new(read_half);
    loop {
        let line = match read_line(&mut reader).await {
            Ok(Line::Text(l)) => l,
            Ok(Line::TooLong) => {
                send(&EngineMessage::Error {
                    command_id: None,
                    code: ErrorCode::Malformed,
                    message: format!("line exceeds the {MAX_LINE_BYTES} byte limit"),
                });
                break;
            }
            Ok(Line::Eof) | Err(_) => break,
        };
        if line.trim().is_empty() {
            continue;
        }
        match decode_gateway(&line) {
            Err(e) => {
                send(&e.to_message());
                if e.closes_connection() {
                    break;
                }
            }
            Ok(GatewayMessage::Ping { nonce }) => send(&EngineMessage::Pong { nonce }),
            Ok(msg @ GatewayMessage::SubmitOrder { .. }) => {
                if !handle_submit(shared, &line, msg, &send) {
                    return; // fault: the process is exiting, no further answers
                }
            }
        }
    }
    *shared.client.lock().unwrap() = None;
    drop(tx);
    let _ = writer.await;
}

/// Returns `false` when the fault switch fired.
fn handle_submit(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let GatewayMessage::SubmitOrder {
        command_id,
        account,
        symbol,
        side,
        quantity,
        price,
        ..
    } = msg
    else {
        return true;
    };
    shared.log_command(raw);
    if shared.fault == Some(Fault::ExitAfterReceive)
        && !shared.fault_fired.swap(true, Ordering::SeqCst)
    {
        let _ = shared.exit.send(70);
        return false;
    }
    let error = |code, message: String| {
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    let Some(account_def) = node::find_account(&account) else {
        error(
            ErrorCode::UnknownAccount,
            format!("account {account} is not configured"),
        );
        return true;
    };
    if symbol != SYMBOL {
        error(
            ErrorCode::UnknownSymbol,
            format!("symbol {symbol} is not configured"),
        );
        return true;
    }
    let (Some(side), Ok(price), Ok(quantity)) = (
        Side::parse(&side),
        node::parse_price(&price),
        node::parse_quantity(&quantity),
    ) else {
        error(
            ErrorCode::InvalidValue,
            "side, price or quantity cannot be represented".into(),
        );
        return true;
    };

    let mut commands = shared.commands.lock().unwrap();
    if let Some(existing) = commands.get(&command_id) {
        send(&EngineMessage::CommandReceived {
            command_id: command_id.clone(),
            client_order_id: existing.clone(),
            duplicate: true,
        });
        return true;
    }
    let client_order_id = shared.next_client_order_id();
    commands.insert(command_id.clone(), client_order_id.clone());
    // `command_received` is queued before the node can emit any order event for this command.
    send(&EngineMessage::CommandReceived {
        command_id: command_id.clone(),
        client_order_id: client_order_id.clone(),
        duplicate: false,
    });
    let _ = shared.node.send(NodeCommand::Submit(SubmitSpec {
        command_id,
        client_order_id,
        account: account_def,
        side,
        quantity,
        price,
    }));
    true
}
