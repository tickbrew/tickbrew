//! Unix-socket NDJSON server (protocol v1): one client at a time, command log, idempotency, fault switch.

use std::{
    fs::OpenOptions,
    io::Write,
    os::unix::{fs::FileTypeExt, fs::PermissionsExt, net::UnixStream as StdUnixStream},
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use tickbrew_proto::{
    EngineMessage, ErrorCode, GatewayMessage, MAX_LINE_BYTES, OrderType, Side,
    config::EngineConfig, decode_gateway, encode_engine,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::mpsc,
    task::JoinSet,
};

use crate::{
    args::Fault,
    node::{self, AccountDef, Commands, NAUTILUS_VERSION, NodeCommand, SubmitSpec},
};

/// State shared by every connection for the lifetime of the process.
pub struct Shared {
    config: EngineConfig,
    accounts: Vec<AccountDef>,
    node: mpsc::UnboundedSender<NodeCommand>,
    /// Lower-case `command_id` -> `client_order_id` (idempotency for the process lifetime).
    commands: Commands,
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
        config: EngineConfig,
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
            accounts: node::account_defs(&config),
            config,
            node,
            commands: Commands::default(),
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

/// Refuses to start over anything but a stale socket: a regular file or symlink is an error, a socket that
/// still accepts connections belongs to a live engine, and only a refused connection allows unlinking.
fn clear_stale_socket(path: &Path) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind};
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    if !meta.file_type().is_socket() {
        return Err(Error::new(
            ErrorKind::AlreadyExists,
            format!(
                "{} exists and is not a socket; refusing to remove it",
                path.display()
            ),
        ));
    }
    match StdUnixStream::connect(path) {
        Ok(_) => Err(Error::new(
            ErrorKind::AddrInUse,
            format!(
                "address in use: another engine is listening on {}",
                path.display()
            ),
        )),
        Err(e) if e.kind() == ErrorKind::ConnectionRefused => std::fs::remove_file(path),
        Err(e) => Err(e),
    }
}

/// Binds the socket with mode 0600 and no permission window: it is created inside a fresh 0700 directory
/// next to the target, chmod'ed, then published with a hard link. Unlike a rename, the link fails with
/// `AlreadyExists` when something appeared at the target concurrently, so nothing is ever replaced silently.
/// A stale socket is removed first; anything else refuses.
pub fn bind(path: &Path) -> std::io::Result<UnixListener> {
    use std::os::unix::fs::DirBuilderExt;
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);

    clear_stale_socket(path)?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => std::path::PathBuf::from("."),
    };
    // Short names: a Unix socket path is limited to about 108 bytes.
    let tmp_dir = loop {
        let seq = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let dir = parent.join(format!(".tb-{}-{seq}", std::process::id()));
        match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
            Ok(()) => break dir,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    };
    let tmp_socket = tmp_dir.join("s");
    let result = (|| {
        let listener = UnixListener::bind(&tmp_socket)?;
        std::fs::set_permissions(&tmp_socket, std::fs::Permissions::from_mode(0o600))?;
        std::fs::hard_link(&tmp_socket, path)?;
        Ok(listener)
    })();
    let _ = std::fs::remove_file(&tmp_socket);
    let _ = std::fs::remove_dir(&tmp_dir);
    result
}

fn hello(config: &EngineConfig) -> EngineMessage {
    EngineMessage::Hello {
        engine: "tickbrew-engine".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        nautilus: NAUTILUS_VERSION.into(),
        accounts: config.account_infos(),
        instruments: config.instrument_infos(),
    }
}

/// Releases the single-client slot when a connection ends, even if its task panics or is aborted.
/// After the fault switch fired the slot is never released: the process is about to exit.
struct ConnectionGuard(Arc<Shared>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        *self.0.client.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if !self.0.fault_fired.load(Ordering::SeqCst) {
            self.0.busy.store(false, Ordering::SeqCst);
        }
    }
}

/// Aborts the wrapped task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Accepts connections forever; a second concurrent connection gets `busy`. Dropping the future aborts every
/// connection task.
pub async fn accept_loop(listener: UnixListener, shared: Arc<Shared>) {
    let mut tasks = JoinSet::new();
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            }
        };
        while tasks.try_join_next().is_some() {}
        if shared.fault_fired.load(Ordering::SeqCst) {
            continue; // the engine is about to exit: accept nothing
        }
        if shared.busy.swap(true, Ordering::SeqCst) {
            tasks.spawn(refuse_busy(stream));
            continue;
        }
        let guard = ConnectionGuard(Arc::clone(&shared));
        tasks.spawn(async move {
            handle_connection(stream, &guard.0).await;
            drop(guard);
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
    InvalidUtf8,
    TooLong,
    Eof,
}

/// Reads one line of at most [`MAX_LINE_BYTES`] bytes, not counting the `\n` or `\r\n` terminator.
async fn read_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> std::io::Result<Line> {
    let finish = |mut buf: Vec<u8>| {
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        if buf.len() > MAX_LINE_BYTES {
            return Line::TooLong;
        }
        match String::from_utf8(buf) {
            Ok(text) => Line::Text(text),
            Err(_) => Line::InvalidUtf8,
        }
    };
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(if buf.is_empty() {
                Line::Eof
            } else {
                finish(buf)
            });
        }
        match available.iter().position(|b| *b == b'\n') {
            Some(i) => {
                buf.extend_from_slice(&available[..i]);
                reader.consume(i + 1);
                return Ok(finish(buf));
            }
            None => {
                let n = available.len();
                buf.extend_from_slice(available);
                reader.consume(n);
                // One extra byte of room for a `\r` that precedes the terminator.
                if buf.len() > MAX_LINE_BYTES + 1 {
                    return Ok(Line::TooLong);
                }
            }
        }
    }
}

async fn handle_connection(stream: UnixStream, shared: &Arc<Shared>) {
    let (read_half, mut write_half) = stream.into_split();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    // Aborted when this connection ends or its task is dropped (for example when `run` returns), so the
    // detached writer never outlives the connection.
    let writer = AbortOnDrop(tokio::spawn(async move {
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
    }));

    // `hello` is queued before the connection is registered for quotes and order events.
    if let Ok(line) = encode_engine(&hello(&shared.config)) {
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
            Ok(Line::InvalidUtf8) => {
                send(&EngineMessage::Error {
                    command_id: None,
                    code: ErrorCode::Malformed,
                    message: "line is not valid UTF-8".into(),
                });
                continue;
            }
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
    // Let the writer drain what is queued and shut the socket down; the guard aborts it if we are dropped.
    let mut writer = writer;
    let _ = (&mut writer.0).await;
}

/// Handles a decoded `submit_order`. Returns `false` when the fault switch fired.
///
/// The idempotency check-and-reserve is atomic. `command_received` is not sent here for a new command: the
/// node thread sends it right before handing the order to NautilusTrader, or sends `error` and releases the
/// reservation. Duplicates are answered here.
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
        order_type,
        quantity,
        price,
        trigger_price,
    } = msg
    else {
        return true;
    };
    if shared.fault == Some(Fault::ExitAfterReceive) {
        // Only the first command is logged; after the fault fired nothing is accepted.
        if shared.fault_fired.swap(true, Ordering::SeqCst) {
            return false;
        }
        shared.log_command(raw);
        let _ = shared.exit.send(70);
        return false;
    }
    shared.log_command(raw);
    let error = |code, message: String| {
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    let Some(account_def) = shared.accounts.iter().find(|a| a.name == account).cloned() else {
        error(
            ErrorCode::UnknownAccount,
            format!("account {account} is not configured"),
        );
        return true;
    };
    let Some(instrument) = shared.config.instrument(&symbol) else {
        error(
            ErrorCode::UnknownSymbol,
            format!("symbol {symbol} is not configured"),
        );
        return true;
    };
    let Some(order_type) = OrderType::parse(&order_type) else {
        error(
            ErrorCode::InvalidValue,
            format!("order_type {order_type:?} is not supported"),
        );
        return true;
    };
    if let Err(message) = instrument.check_order(
        order_type,
        &quantity,
        price.as_deref(),
        trigger_price.as_deref(),
    ) {
        error(ErrorCode::InvalidValue, message);
        return true;
    }
    // Normalized to the instrument's precision, so NautilusTrader sees values it can represent.
    let parse_price = |value: &Option<String>| -> Result<Option<_>, ()> {
        value
            .as_deref()
            .map(|p| {
                instrument
                    .normalize_price(p)
                    .ok_or(())
                    .and_then(|p| node::parse_price(&p).map_err(|_| ()))
            })
            .transpose()
    };
    let (Some(side), Ok(price), Ok(trigger_price), Ok(quantity)) = (
        Side::parse(&side),
        parse_price(&price),
        parse_price(&trigger_price),
        instrument
            .normalize_quantity(&quantity)
            .ok_or(())
            .and_then(|q| node::parse_quantity(&q).map_err(|_| ())),
    ) else {
        error(
            ErrorCode::InvalidValue,
            "side, price, trigger_price or quantity cannot be represented".into(),
        );
        return true;
    };

    let key = node::command_key(&command_id);
    let client_order_id = {
        let mut commands = shared.commands.lock().unwrap();
        if let Some(existing) = commands.get(&key) {
            send(&EngineMessage::CommandReceived {
                command_id: command_id.clone(),
                client_order_id: existing.clone(),
                duplicate: true,
            });
            return true;
        }
        let client_order_id = shared.next_client_order_id();
        commands.insert(key.clone(), client_order_id.clone());
        client_order_id
    };
    let spec = SubmitSpec {
        command_id: command_id.clone(),
        client_order_id,
        account: account_def,
        symbol,
        side,
        order_type,
        quantity,
        price,
        trigger_price,
        commands: Arc::clone(&shared.commands),
    };
    if shared.node.send(NodeCommand::Submit(spec)).is_err() {
        shared.commands.lock().unwrap().remove(&key);
        error(
            ErrorCode::InvalidValue,
            "the NautilusTrader node is not running".into(),
        );
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use tickbrew_proto::decode_gateway;

    const ID1: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";

    fn line(id: &str) -> String {
        format!(
            r#"{{"v":1,"type":"submit_order","command_id":"{id}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75"}}"#
        )
    }

    #[test]
    fn after_the_fault_fired_nothing_is_logged_or_dispatched() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log.ndjson");
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Some(&log),
            Some(Fault::ExitAfterReceive),
            exit_tx,
        )
        .unwrap();
        let sent = std::cell::Cell::new(0);
        let send = |_: &EngineMessage| sent.set(sent.get() + 1);
        for id in [ID1, "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02"] {
            let raw = line(id);
            let msg = decode_gateway(&raw).unwrap();
            assert!(!handle_submit(&shared, &raw, msg, &send));
        }
        assert_eq!(std::fs::read_to_string(&log).unwrap().lines().count(), 1);
        assert_eq!(exit_rx.try_recv().ok(), Some(70));
        assert!(exit_rx.try_recv().is_err(), "exit is requested once");
        assert!(node_rx.try_recv().is_err(), "nothing dispatched");
        assert_eq!(sent.get(), 0, "nothing answered");
    }

    #[test]
    fn a_dead_node_channel_answers_error_and_releases_the_reservation() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        drop(node_rx);
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(EngineConfig::dev(), node_tx, None, None, exit_tx).unwrap();
        let replies = std::cell::RefCell::new(Vec::new());
        let send = |m: &EngineMessage| replies.borrow_mut().push(m.clone());
        for _ in 0..2 {
            let raw = line(ID1);
            let msg = decode_gateway(&raw).unwrap();
            assert!(handle_submit(&shared, &raw, msg, &send));
        }
        let replies = replies.into_inner();
        assert_eq!(replies.len(), 2, "{replies:?}");
        for r in replies {
            assert!(
                matches!(
                    r,
                    EngineMessage::Error {
                        code: ErrorCode::InvalidValue,
                        ..
                    }
                ),
                "only error, never command_received or a duplicate: {r:?}"
            );
        }
        assert!(shared.commands.lock().unwrap().is_empty());
    }
}

#[cfg(test)]
mod bind_tests {
    use super::*;

    #[tokio::test]
    async fn bind_publishes_a_0600_socket_and_leaves_no_temp_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("engine.sock");
        let _listener = bind(&path).unwrap();
        let meta = std::fs::symlink_metadata(&path).unwrap();
        assert!(meta.file_type().is_socket());
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .filter(|n| n.to_string_lossy().starts_with(".tb-"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
    }
}
