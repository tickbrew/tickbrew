//! The engine link: one owner task connects to the engine socket, checks `hello` against the
//! configuration, replays state until `replay_done`, serves live messages, declares loss when the
//! connection ends, and retries every `LinkTiming::retry_interval` for the life of the Gateway.
//! NautilusTrader (through the engine) is the only authority; a lost link makes orders `unknown`.

use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, RwLock},
    time::Duration,
};

use anyhow::{Context, bail};
use tickbrew_proto::{
    AccountInfo, EngineMessage, ErrorCode, GatewayMessage, InstrumentInfo, MAX_LINE_BYTES,
    PositionSide, config::EngineConfig, decode_engine, encode_gateway,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixStream, unix::OwnedWriteHalf},
    sync::{Notify, mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    clx::ClxBook,
    directory::Directory,
    engine_process::{EngineProcess, EngineProcessState},
    external_orders::ExternalOrderBook,
    market::Market,
    orders::{NewOrder, OrderBook, QueryAnswer, schedule_deadline},
    positions::PositionBook,
};

/// Timing of the link; the defaults match `docs/gateway-api-v1.md`.
#[derive(Debug, Clone, Copy)]
pub struct LinkTiming {
    /// How long to wait for the first connection and replay during startup.
    pub connect_timeout: Duration,
    /// How long to wait for `hello` after the Unix socket connects.
    pub hello_timeout: Duration,
    /// Delay between failed connection, mismatch, or reconnect attempts.
    pub retry_interval: Duration,
    /// Interval between `ping` messages.
    pub ping_interval: Duration,
    /// Silence (no engine line at all) after which the link is declared lost.
    pub idle_timeout: Duration,
}

impl Default for LinkTiming {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(180),
            hello_timeout: Duration::from_secs(30),
            retry_interval: Duration::from_millis(500),
            ping_interval: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(10),
        }
    }
}

/// How long `asking` and on-demand order reads wait for `command_status`.
const QUERY_TIMEOUT: Duration = Duration::from_secs(3);

/// Maximum number of unanswered on-demand read queries allowed in flight on the engine link.
pub const MAX_READ_QUERIES: usize = 64;

/// Maximum number of queued on-demand read queries drained per reader-loop turn before reading
/// the next engine line, so read queries cannot starve under continuous engine traffic without
/// delaying engine lines either.
const MAX_READ_QUERIES_PER_TURN: usize = 8;

/// Lifecycle state of the Gateway's link to the engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineLinkState {
    Lost,
    Replaying,
    Asking,
    Live,
}

/// Shared state of the engine link, readable as one value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkStatus {
    pub state: EngineLinkState,
    /// `run_id` of the latest matching `hello`, kept across losses.
    pub run_id: Option<String>,
    /// `started_at` of the latest matching `hello`, if reported.
    pub started_at: Option<u64>,
    /// Monotonic connection number, incremented each time a matching `hello` begins replay.
    pub(crate) conn_id: u64,
}

impl Default for LinkStatus {
    fn default() -> Self {
        Self {
            state: EngineLinkState::Lost,
            run_id: None,
            started_at: None,
            conn_id: 0,
        }
    }
}

/// What `hello` told us.
#[derive(Debug, Clone)]
pub struct EngineInfo {
    pub run_id: String,
    pub started_at: Option<u64>,
    pub accounts: Vec<AccountInfo>,
    pub instruments: Vec<InstrumentInfo>,
}

/// Outcome of an on-demand `query_command` issued by `read` of `<account>/orders/<command_id>`.
#[derive(Debug, Clone)]
pub(crate) enum ReadQueryOutcome {
    AlreadyInBook,
    CommandStatus {
        command_id: String,
        state: tickbrew_proto::CommandState,
        code: Option<ErrorCode>,
        message: Option<String>,
        started_at: Option<u64>,
    },
    NotAnOrder,
    WrongAccount,
}

/// Why an on-demand `query_command` did not yield an engine answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadQueryError {
    LinkUnavailable,
    TooManyQueries,
    Timeout,
}

struct ReadQueryRequest {
    command_id: String,
    account_wire: String,
    account_key: String,
    is_simulated: bool,
    reply: oneshot::Sender<Result<ReadQueryOutcome, ReadQueryError>>,
}

/// Owns the lifetime of the link owner task: dropping it stops the owner and any active link tasks.
pub(crate) struct LinkHandle {
    stop: watch::Sender<bool>,
    link: EngineLink,
}

impl Drop for LinkHandle {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
        self.link.shutdown();
    }
}

struct LinkSender {
    tx: mpsc::UnboundedSender<String>,
    /// `true` once the link is `Live` (ordinary commands accepted); `false` during `Asking` (only
    /// `panic_close` and link-internal queries are allowed).
    live: bool,
    /// Channel to the link owner for on-demand `query_command` reads while `Live`.
    read_queries: Option<mpsc::UnboundedSender<ReadQueryRequest>>,
}

/// Write side and observable state of the link. Starts detached (`EngineLinkState::Lost`) until the
/// link owner finishes a replay (`replay_done`).
#[derive(Clone)]
pub struct EngineLink {
    tx: Arc<Mutex<Option<LinkSender>>>,
    gate: Arc<RwLock<()>>,
    status: Arc<watch::Sender<LinkStatus>>,
    clx: Arc<ClxBook>,
    settings: Arc<crate::settings::SettingsBook>,
    idle_timeout: Arc<OnceLock<Duration>>,
}

impl Default for EngineLink {
    fn default() -> Self {
        let (status, _) = watch::channel(LinkStatus::default());
        Self {
            tx: Arc::new(Mutex::new(None)),
            gate: Arc::new(RwLock::new(())),
            status: Arc::new(status),
            clx: Arc::new(ClxBook::default()),
            settings: Arc::new(crate::settings::SettingsBook::default()),
            idle_timeout: Arc::default(),
        }
    }
}

impl EngineLink {
    /// A link with no engine behind it: every send fails.
    pub fn detached() -> Self {
        Self::default()
    }

    /// The silence after which the link is declared lost: the owner's [`LinkTiming`], or its default with no
    /// owner.
    pub(crate) fn idle_timeout(&self) -> Duration {
        *self
            .idle_timeout
            .get()
            .unwrap_or(&LinkTiming::default().idle_timeout)
    }

    /// Current link state and latest `run_id`.
    pub fn status(&self) -> LinkStatus {
        self.status.borrow().clone()
    }

    /// Current lifecycle state (`Lost`, `Replaying`, or `Live`).
    pub fn state(&self) -> EngineLinkState {
        self.status.borrow().state
    }

    /// `run_id` of the latest matching `hello`, if any.
    pub fn run_id(&self) -> Option<String> {
        self.status.borrow().run_id.clone()
    }

    /// `started_at` of the latest matching `hello`, if reported.
    pub fn started_at(&self) -> Option<u64> {
        self.status.borrow().started_at
    }

    /// Subscribes to transitions of the link state.
    pub fn subscribe_status(&self) -> watch::Receiver<LinkStatus> {
        self.status.subscribe()
    }

    /// Shared lock held across book recording and `send_line` so link teardown cannot detach `tx`
    /// between a book accepting a command and queueing its wire line.
    pub(crate) fn send_gate(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        self.gate.read().unwrap_or_else(|e| e.into_inner())
    }

    fn transition_gate(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        self.gate.write().unwrap_or_else(|e| e.into_inner())
    }

    fn set_replaying(&self, run_id: String, started_at: Option<u64>) {
        let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
        *guard = None;
        self.status.send_modify(|s| {
            s.state = EngineLinkState::Replaying;
            s.run_id = Some(run_id);
            s.started_at = started_at;
            s.conn_id += 1;
        });
    }

    fn attach_asking_tx(&self, tx: mpsc::UnboundedSender<String>) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(LinkSender {
            tx,
            live: false,
            read_queries: None,
        });
    }

    fn publish_asking(&self) {
        self.status.send_modify(|s| {
            s.state = EngineLinkState::Asking;
        });
    }

    fn attach_tx(
        &self,
        tx: mpsc::UnboundedSender<String>,
        read_queries: Option<mpsc::UnboundedSender<ReadQueryRequest>>,
    ) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(LinkSender {
            tx,
            live: true,
            read_queries,
        });
    }

    fn publish_live(&self) {
        self.status.send_modify(|s| {
            s.state = EngineLinkState::Live;
        });
    }

    #[cfg(test)]
    fn set_live(&self, tx: mpsc::UnboundedSender<String>) {
        self.attach_tx(tx, None);
        self.publish_live();
    }

    fn detach_tx(&self) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }

    fn set_lost_on_shutdown(&self) {
        {
            let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            *guard = None;
            self.status.send_modify(|s| {
                s.state = EngineLinkState::Lost;
            });
        }
        self.clx.shutdown();
    }

    pub(crate) fn shutdown(&self) {
        self.set_lost_on_shutdown();
    }

    #[cfg(test)]
    pub(crate) fn attach_for_test(&self) -> mpsc::UnboundedReceiver<String> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.set_replaying("00000000-0000-4000-8000-000000000000".into(), None);
        self.set_live(tx);
        rx
    }

    #[cfg(test)]
    pub(crate) fn set_replaying_for_test(&self) {
        self.set_replaying("00000000-0000-4000-8000-000000000000".into(), None);
    }

    #[cfg(test)]
    pub(crate) fn set_live_for_test(&self) -> mpsc::UnboundedReceiver<String> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.set_live(tx);
        rx
    }

    #[cfg(test)]
    pub(crate) fn set_lost_for_test(&self) {
        self.link_lost();
    }

    pub(crate) fn clx(&self) -> &ClxBook {
        &self.clx
    }

    pub(crate) fn settings(&self) -> &crate::settings::SettingsBook {
        &self.settings
    }

    fn link_lost(&self) {
        {
            let mut guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            *guard = None;
            self.status.send_modify(|s| {
                s.state = EngineLinkState::Lost;
            });
        }
        self.settings.link_lost();
        self.clx.link_lost();
    }

    /// Queues an already encoded command line for the engine when the link is `Live`. Never retried.
    pub fn send_line(&self, line: String) -> bool {
        self.tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|sender| sender.live && sender.tx.send(line).is_ok())
    }

    /// Queues a `panic_close` line when the link is `Asking` or `Live`. Never retried.
    pub(crate) fn send_clx_line(&self, line: String) -> bool {
        self.tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|sender| sender.tx.send(line).is_ok())
    }

    /// Asks the live engine about `command_id` on `account_wire` and waits at most [`QUERY_TIMEOUT`]
    /// for its complete answer. Reuses the link owner's `PendingAnswer` buffer and application.
    pub(crate) async fn query_order(
        &self,
        account_wire: String,
        account_key: String,
        command_id: String,
        is_simulated: bool,
    ) -> Result<ReadQueryOutcome, ReadQueryError> {
        let read_queries = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .as_ref()
                .filter(|s| s.live)
                .and_then(|s| s.read_queries.clone())
        }
        .ok_or(ReadQueryError::LinkUnavailable)?;
        let (reply_tx, reply_rx) = oneshot::channel();
        read_queries
            .send(ReadQueryRequest {
                command_id,
                account_wire,
                account_key,
                is_simulated,
                reply: reply_tx,
            })
            .map_err(|_| ReadQueryError::LinkUnavailable)?;
        match tokio::time::timeout(QUERY_TIMEOUT, reply_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(ReadQueryError::LinkUnavailable),
            Err(_) => Err(ReadQueryError::Timeout),
        }
    }
}

enum Line {
    Text(String),
    Eof,
}

/// Reads one line of at most [`MAX_LINE_BYTES`] bytes into `buf`, preserving bytes already read if
/// an earlier call was cancelled mid-line.
async fn read_line_into<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
) -> anyhow::Result<Line> {
    let limit = (MAX_LINE_BYTES + 2).saturating_sub(buf.len()) as u64;
    let n = reader.take(limit).read_until(b'\n', buf).await?;
    if n == 0 && buf.is_empty() {
        return Ok(Line::Eof);
    }
    if buf.last() != Some(&b'\n') && buf.len() > MAX_LINE_BYTES {
        buf.clear();
        bail!("engine line exceeds {MAX_LINE_BYTES} bytes");
    }
    let bytes = std::mem::take(buf);
    Ok(Line::Text(
        String::from_utf8(bytes).context("engine line is not UTF-8")?,
    ))
}

/// Reads one line of at most [`MAX_LINE_BYTES`] bytes.
async fn read_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> anyhow::Result<Line> {
    let mut buf = Vec::new();
    read_line_into(reader, &mut buf).await
}

/// After a failed write, the lines already received are still read; none for this long means none is left. It is
/// not zero so that bytes the socket holds but the runtime has not reported yet are not missed.
const DRAIN_QUIET: Duration = Duration::from_millis(20);
/// The longest the lines are read after a failed write, even if the engine keeps sending.
const DRAIN_LIMIT: Duration = Duration::from_secs(1);

enum NextLine {
    Text(String),
    Eof,
    IdleTimeout,
    ReadError(anyhow::Error),
    WriteFailed,
}

/// The next engine line, or why reading ended: EOF, a read error, an oversized line, silence for
/// `idle`, or, once `write_failed` was notified (which sets `drain_until`), no further line at hand.
/// Any bytes already read into `buf` survive if the caller cancels this future (for example at the
/// `asking` deadline); `buf` is dropped only when the link ends.
async fn next_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    idle_deadline: tokio::time::Instant,
    write_failed: &Notify,
    drain_until: &mut Option<tokio::time::Instant>,
) -> NextLine {
    use tokio::time::{Instant, timeout_at};
    let read = read_line_into(reader, buf);
    tokio::pin!(read);
    if drain_until.is_none() {
        tokio::select! {
            biased;
            () = write_failed.notified() => *drain_until = Some(Instant::now() + DRAIN_LIMIT),
            line = timeout_at(idle_deadline, &mut read) => {
                return match line {
                    Err(_) => NextLine::IdleTimeout,
                    Ok(Ok(Line::Text(text))) => NextLine::Text(text),
                    Ok(Ok(Line::Eof)) => NextLine::Eof,
                    Ok(Err(err)) => NextLine::ReadError(err),
                };
            }
        }
    }
    let Some(until) = *drain_until else {
        return NextLine::WriteFailed;
    };
    let now = Instant::now();
    if now >= until {
        return NextLine::WriteFailed;
    }
    match timeout_at(until.min(now + DRAIN_QUIET), read).await {
        Err(_) => NextLine::WriteFailed,
        Ok(Ok(Line::Text(text))) => NextLine::Text(text),
        Ok(Ok(Line::Eof)) => NextLine::Eof,
        Ok(Err(err)) => NextLine::ReadError(err),
    }
}

/// What the listener on the engine socket says first, for `serve` to decide before it takes an engine back.
#[derive(Debug)]
pub enum Greeting {
    Hello(EngineIdentity),
    /// The engine has another client.
    Busy,
    /// The connection ended before a line.
    Closed,
    /// What came is not a `hello`.
    NotAnEngine(String),
}

/// The fields of `hello` that say which engine it is.
#[derive(Debug)]
pub struct EngineIdentity {
    pub run_id: String,
    pub version: String,
    pub outlives: bool,
    pub config_digest: Option<String>,
}

/// Reads the first line of a connection to the engine socket, with the limits and the decoding of the link. The
/// caller bounds the wait.
pub async fn read_greeting<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Greeting {
    let text = match read_line(reader).await {
        Ok(Line::Text(text)) => text,
        Ok(Line::Eof) => return Greeting::Closed,
        Err(err) if err.is::<std::io::Error>() => return Greeting::Closed,
        Err(err) => return Greeting::NotAnEngine(err.to_string()),
    };
    match decode_engine(&text) {
        Ok(EngineMessage::Hello {
            run_id,
            version,
            outlives,
            config_digest,
            ..
        }) => Greeting::Hello(EngineIdentity {
            run_id,
            version,
            outlives: outlives == Some(true),
            config_digest,
        }),
        Ok(EngineMessage::Error {
            code: ErrorCode::Busy,
            ..
        }) => Greeting::Busy,
        Ok(_) => Greeting::NotAnEngine("its first line is not a hello".to_owned()),
        // An engine from before `run_id`: it is one, and none of those outlives its parent.
        Err(err) => match hello_without_run_id(&text) {
            Some(info) => Greeting::Hello(EngineIdentity {
                run_id: info.run_id,
                version: String::new(),
                outlives: false,
                config_digest: None,
            }),
            None => Greeting::NotAnEngine(err.to_string()),
        },
    }
}

/// Checks an engine's `hello`: required UUID `run_id` plus configured accounts and instruments.
pub(crate) fn check_hello(engine: &EngineConfig, info: &EngineInfo) -> Result<(), String> {
    let mut diffs = Vec::new();
    if info.run_id.is_empty() {
        diffs.push("run_id: missing".to_owned());
    } else if !tickbrew_proto::is_uuid(&info.run_id) {
        diffs.push(format!("run_id: {:?} is not a UUID", info.run_id));
    }
    if let Err(diff) = engine.check_hello(&info.accounts, &info.instruments) {
        diffs.push(diff);
    }
    if diffs.is_empty() {
        Ok(())
    } else {
        Err(diffs.join("; "))
    }
}

/// Recovers `accounts` and `instruments` from a `v: 1` `hello` that omitted `run_id`, so the Gateway can log
/// it as a mismatch and keep retrying instead of aborting startup.
fn hello_without_run_id(text: &str) -> Option<EngineInfo> {
    let mut value = serde_json::from_str::<serde_json::Value>(text).ok()?;
    let obj = value.as_object_mut()?;
    if obj.get("v").and_then(serde_json::Value::as_u64) != Some(tickbrew_proto::PROTOCOL_VERSION)
        || obj.get("type").and_then(serde_json::Value::as_str) != Some("hello")
    {
        return None;
    }
    match obj.get("run_id") {
        None | Some(serde_json::Value::Null) => {
            obj.insert("run_id".into(), serde_json::Value::String(String::new()));
        }
        Some(_) => return None,
    }
    obj.remove("v");
    match serde_json::from_value::<EngineMessage>(value).ok()? {
        EngineMessage::Hello {
            started_at,
            accounts,
            instruments,
            ..
        } => Some(EngineInfo {
            run_id: String::new(),
            started_at,
            accounts,
            instruments,
        }),
        _ => None,
    }
}

fn parse_hello_attempt(
    first: Result<anyhow::Result<Line>, tokio::time::error::Elapsed>,
) -> Result<EngineInfo, String> {
    let line = match first {
        Err(_) => return Err("engine did not send hello".to_owned()),
        Ok(Err(err)) => return Err(format!("reading hello: {err}")),
        Ok(Ok(Line::Eof)) => return Err("engine closed the connection before hello".to_owned()),
        Ok(Ok(Line::Text(text))) => text,
    };
    match decode_engine(&line) {
        Ok(EngineMessage::Hello {
            run_id,
            started_at,
            accounts,
            instruments,
            ..
        }) => Ok(EngineInfo {
            run_id,
            started_at,
            accounts,
            instruments,
        }),
        Ok(EngineMessage::Error { code, message, .. }) => Err(format!(
            "engine refused the connection: {code:?}: {message}"
        )),
        Ok(other) => Err(format!("expected hello, got {other:?}")),
        Err(err) => match hello_without_run_id(&line) {
            Some(info) => Ok(info),
            None => Err(err.to_string()),
        },
    }
}

/// Tells the position book which engine account goes by which canonical name, as the directory accepted it.
fn name_account(directory: &Directory, positions: &PositionBook, wire_id: &str) {
    if let Some(account) = directory.by_wire(wire_id) {
        positions.name_account(&account.key, &account.wire_id);
    }
}

async fn wait_stop(stop_rx: &mut watch::Receiver<bool>) {
    while !*stop_rx.borrow_and_update() {
        if stop_rx.changed().await.is_err() {
            return;
        }
    }
}

/// Sleeps `dur`, returning `false` if the Gateway was dropped first.
async fn sleep_retry(dur: Duration, stop_rx: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        () = wait_stop(stop_rx) => false,
        () = tokio::time::sleep(dur) => true,
    }
}

fn log_failure(
    last_failure: &mut Option<String>,
    key: String,
    format_msg: impl FnOnce() -> String,
) {
    if last_failure.as_deref() != Some(&key) {
        eprintln!("{}", format_msg());
        *last_failure = Some(key);
    }
}

async fn handle_startup_or_retry(
    ready_tx: &mut Option<oneshot::Sender<anyhow::Result<()>>>,
    startup_deadline: tokio::time::Instant,
    retry_interval: Duration,
    stop_rx: &mut watch::Receiver<bool>,
    reason: &str,
) -> bool {
    if ready_tx.is_some() {
        let now = tokio::time::Instant::now();
        if now >= startup_deadline {
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Err(anyhow::anyhow!("{reason}")));
            }
            return false;
        }
        let wait = retry_interval.min(startup_deadline.saturating_duration_since(now));
        if !sleep_retry(wait, stop_rx).await {
            return false;
        }
        if tokio::time::Instant::now() >= startup_deadline {
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Err(anyhow::anyhow!("{reason}")));
            }
            return false;
        }
        true
    } else {
        sleep_retry(retry_interval, stop_rx).await
    }
}

fn spawn_writer(
    mut write_half: OwnedWriteHalf,
    mut rx: mpsc::UnboundedReceiver<String>,
    orders: Arc<OrderBook>,
    external_orders: Arc<ExternalOrderBook>,
    link: EngineLink,
    write_failed: Arc<Notify>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            if write_half
                .write_all(format!("{line}\n").as_bytes())
                .await
                .is_err()
            {
                // The books first, so that no command is recorded that cannot be sent; then the queue,
                // closed before the reader hears of it: from there every send reports the failure.
                {
                    let _gate = link.transition_gate();
                    orders.set_link_down();
                    external_orders.set_link_down();
                    link.detach_tx();
                    rx.close();
                }
                write_failed.notify_one();
                return;
            }
        }
    })
}

fn spawn_pinger(tx: mpsc::UnboundedSender<String>, ping_interval: Duration) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut nonce = 0u64;
        let mut tick = tokio::time::interval(ping_interval);
        tick.tick().await;
        loop {
            tick.tick().await;
            nonce += 1;
            let Ok(line) = encode_gateway(&GatewayMessage::Ping { nonce }) else {
                return;
            };
            if tx.send(line).is_err() {
                return;
            }
        }
    })
}

/// Buffered lines for one `query_command` on the current connection until `command_status` arrives.
struct PendingAnswer {
    command_id: String,
    expected_account: String,
    expected_account_key: String,
    is_simulated: bool,
    from_read: bool,
    started_at: Option<u64>,
    wrong_account: bool,
    answer_started: bool,
    waiters: Vec<oneshot::Sender<Result<ReadQueryOutcome, ReadQueryError>>>,
    /// `netting_plan`, `conversion`, or `netting_status` lines seen before any `order_snapshot`
    /// or `command_status`. Because `answer_query` emits an answer uninterrupted, any other line
    /// arriving before `command_status` proves these were live events to apply in arrival order.
    speculative: Vec<EngineMessage>,
    plans: Vec<EngineMessage>,
    conversions: Vec<EngineMessage>,
    live_before: Vec<(EngineMessage, Option<NewOrder>)>,
    snapshots: Vec<(EngineMessage, Option<NewOrder>)>,
    netting_statuses: Vec<EngineMessage>,
    live_during: Vec<(EngineMessage, Option<NewOrder>)>,
}

impl PendingAnswer {
    fn new(
        command_id: String,
        expected_account: String,
        expected_account_key: String,
        is_simulated: bool,
        started_at: Option<u64>,
    ) -> Self {
        Self {
            command_id,
            expected_account,
            expected_account_key,
            is_simulated,
            from_read: false,
            started_at,
            wrong_account: false,
            answer_started: false,
            waiters: Vec::new(),
            speculative: Vec::new(),
            plans: Vec::new(),
            conversions: Vec::new(),
            live_before: Vec::new(),
            snapshots: Vec::new(),
            netting_statuses: Vec::new(),
            live_during: Vec::new(),
        }
    }

    fn new_read(
        command_id: String,
        expected_account: String,
        expected_account_key: String,
        is_simulated: bool,
        started_at: Option<u64>,
    ) -> Self {
        Self {
            from_read: true,
            ..Self::new(
                command_id,
                expected_account,
                expected_account_key,
                is_simulated,
                started_at,
            )
        }
    }

    fn notify_waiters(&mut self, outcome: ReadQueryOutcome) {
        for tx in self.waiters.drain(..) {
            let _ = tx.send(Ok(outcome.clone()));
        }
    }
}

fn is_other_account_live_msg(
    pending: &PendingAnswer,
    account: &str,
    command_id: &str,
    orders: &OrderBook,
) -> bool {
    !pending.answer_started
        && account != pending.expected_account
        && orders
            .order_account(command_id)
            .is_some_and(|owner| owner != pending.expected_account_key)
}

fn msg_account(msg: &EngineMessage) -> Option<&str> {
    match msg {
        EngineMessage::NettingPlan { account, .. }
        | EngineMessage::Conversion { account, .. }
        | EngineMessage::OrderSnapshot { account, .. }
        | EngineMessage::NettingStatus { account, .. }
        | EngineMessage::CommandStatus { account, .. }
        | EngineMessage::OrderEvent { account, .. } => Some(account.as_str()),
        _ => None,
    }
}

fn answer_phase(msg: &EngineMessage) -> Option<u8> {
    match msg {
        EngineMessage::NettingPlan { .. } => Some(1),
        EngineMessage::Conversion { .. } => Some(2),
        EngineMessage::OrderSnapshot { .. } => Some(3),
        EngineMessage::NettingStatus { .. } => Some(4),
        EngineMessage::CommandStatus { .. } => Some(5),
        _ => None,
    }
}

fn flush_speculative(
    pending: &mut PendingAnswer,
    orders: &Arc<OrderBook>,
    order_deadline: Duration,
) {
    if pending.speculative.is_empty() {
        return;
    }
    for live_msg in std::mem::take(&mut pending.speculative) {
        for id in orders.apply_engine(&live_msg) {
            let orders = Arc::clone(orders);
            schedule_deadline(order_deadline, move || {
                orders.deadline_expired(&id);
            });
        }
    }
}

fn flush_other_speculative(
    outstanding: &mut HashMap<String, PendingAnswer>,
    keep_key: Option<&str>,
    orders: &Arc<OrderBook>,
    order_deadline: Duration,
) {
    for (k, pending) in outstanding.iter_mut() {
        if keep_key != Some(k.as_str()) {
            flush_speculative(pending, orders, order_deadline);
        }
    }
}

fn promote_speculative(pending: &mut PendingAnswer) {
    for msg in std::mem::take(&mut pending.speculative) {
        if msg_account(&msg) != Some(pending.expected_account.as_str()) {
            pending.wrong_account = true;
            continue;
        }
        match msg {
            EngineMessage::NettingPlan { .. } => pending.plans.push(msg),
            EngineMessage::Conversion { .. } => pending.conversions.push(msg),
            EngineMessage::NettingStatus { .. } => pending.netting_statuses.push(msg),
            _ => {}
        }
    }
}

fn snapshot_reported_order(directory: &Directory, msg: &EngineMessage) -> Option<NewOrder> {
    let EngineMessage::OrderSnapshot {
        account,
        command_id,
        symbol,
        side,
        order_type,
        quantity,
        price,
        trigger_price,
        stop_in_market,
        custody,
        closes_position,
        ..
    } = msg
    else {
        return None;
    };
    directory.by_wire(account).map(|account| {
        let kind = account
            .instruments
            .iter()
            .find(|i| i.symbol == *symbol)
            .map(|i| i.kind.clone())
            .unwrap_or_default();
        NewOrder {
            command_id: command_id.clone(),
            account: account.key,
            symbol: symbol.clone(),
            kind,
            side: match side {
                tickbrew_proto::Side::Buy => "buy",
                tickbrew_proto::Side::Sell => "sell",
            }
            .into(),
            order_type: order_type.as_str().into(),
            quantity: quantity.clone(),
            price: price.clone(),
            trigger_price: trigger_price.clone(),
            stop_in_market: *stop_in_market,
            custody: *custody,
            closes_position: closes_position.clone(),
        }
    })
}

fn event_reported_close(
    reader_link: &EngineLink,
    directory: &Directory,
    positions: &PositionBook,
    msg: &EngineMessage,
) -> Option<NewOrder> {
    let EngineMessage::OrderEvent {
        account,
        command_id,
        symbol,
        closes_position,
        custody,
        ..
    } = msg
    else {
        return None;
    };
    closes_position
        .clone()
        .inspect(|position| {
            reader_link
                .clx()
                .closing_position(account, command_id, position);
        })
        .and_then(|position_id| {
            let account = directory.by_wire(account)?;
            let side = positions
                .position_of_account(&account.key, &position_id)
                .map(|p| match p.side {
                    PositionSide::Long => "sell",
                    PositionSide::Short => "buy",
                    PositionSide::Flat => "",
                })
                .unwrap_or_default();
            let kind = account
                .instruments
                .iter()
                .find(|i| i.symbol == *symbol)
                .map(|i| i.kind.clone())
                .unwrap_or_default();
            Some(NewOrder {
                command_id: command_id.clone(),
                account: account.key,
                symbol: symbol.clone(),
                kind,
                side: side.to_owned(),
                order_type: "market".into(),
                quantity: String::new(),
                price: None,
                trigger_price: None,
                stop_in_market: None,
                custody: *custody,
                closes_position: Some(position_id),
            })
        })
}

fn snapshot_target_key(
    outstanding: &HashMap<String, PendingAnswer>,
    command_id: &str,
) -> Option<String> {
    let lower = command_id.to_ascii_lowercase();
    if outstanding.contains_key(&lower) {
        return Some(lower);
    }
    if let Some(base) = lower.strip_suffix(".m")
        && outstanding.contains_key(base)
    {
        return Some(base.to_owned());
    }
    None
}

enum LineOutcome {
    Other,
    ReplayDone,
    QueryAnswered(String),
}

/// Applies one decoded engine line to the books; buffers `query_command` answer lines until
/// `command_status` arrives.
#[allow(clippy::too_many_arguments)]
fn apply_engine_line(
    line: &str,
    reader_link: &EngineLink,
    orders: &Arc<OrderBook>,
    external_orders: &Arc<ExternalOrderBook>,
    positions: &Arc<PositionBook>,
    market: &Arc<Market>,
    directory: &Arc<Directory>,
    order_deadline: Duration,
    replaying: bool,
    asking: bool,
    outstanding: &mut HashMap<String, PendingAnswer>,
) -> LineOutcome {
    if line.trim().is_empty() {
        return LineOutcome::Other;
    }
    // Decode the wire JSON once. Settings inspect the same value before typed routing,
    // so future setting keys and error codes survive without reparsing quote traffic.
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(line) else {
        return LineOutcome::Other;
    };
    if !value.is_object() || value["v"].as_u64() != Some(1) {
        return LineOutcome::Other;
    }
    if !replaying
        && !matches!(
            value.get("type").and_then(serde_json::Value::as_str),
            Some(
                "netting_plan"
                    | "conversion"
                    | "order_snapshot"
                    | "netting_status"
                    | "command_status"
            )
        )
    {
        flush_other_speculative(outstanding, None, orders, order_deadline);
    }
    if reader_link
        .settings()
        .apply_value(&value, directory, positions)
    {
        return LineOutcome::Other;
    }
    value.as_object_mut().expect("checked object").remove("v");
    let decoded = serde_json::from_value::<EngineMessage>(value);
    if !replaying {
        let answer_key = decoded.as_ref().ok().and_then(|msg| match msg {
            EngineMessage::NettingPlan {
                command_id,
                account,
                ..
            } => {
                let k = command_id.to_ascii_lowercase();
                outstanding
                    .get(&k)
                    .filter(|p| !is_other_account_live_msg(p, account, command_id, orders))
                    .map(|_| (k, 1u8))
            }
            EngineMessage::Conversion {
                order_command_id,
                account,
                ..
            } => {
                let k = order_command_id.to_ascii_lowercase();
                outstanding
                    .get(&k)
                    .filter(|p| !is_other_account_live_msg(p, account, order_command_id, orders))
                    .map(|_| (k, 2u8))
            }
            EngineMessage::OrderSnapshot { command_id, .. } => {
                snapshot_target_key(outstanding, command_id).map(|k| (k, 3u8))
            }
            EngineMessage::NettingStatus {
                command_id,
                account,
                ..
            } => {
                let k = command_id.to_ascii_lowercase();
                outstanding
                    .get(&k)
                    .filter(|p| !is_other_account_live_msg(p, account, command_id, orders))
                    .map(|_| (k, 4u8))
            }
            EngineMessage::CommandStatus { command_id, .. } => {
                let k = command_id.to_ascii_lowercase();
                outstanding.contains_key(&k).then_some((k, 5u8))
            }
            _ => None,
        });
        flush_other_speculative(
            outstanding,
            answer_key.as_ref().map(|(k, _)| k.as_str()),
            orders,
            order_deadline,
        );
        if let Some((ref k, phase)) = answer_key
            && let Some(pending) = outstanding.get_mut(k)
            && pending
                .speculative
                .last()
                .and_then(answer_phase)
                .is_some_and(|prev| prev > phase)
        {
            flush_speculative(pending, orders, order_deadline);
        }
    }
    match decoded {
        Ok(ref msg @ EngineMessage::ExternalOrder { ref account, .. }) => {
            if let Some(known) = directory.by_wire(account) {
                external_orders.apply_engine(&known.key, msg);
            }
        }
        Ok(msg @ EngineMessage::Quote { .. }) => {
            market.apply_engine(&msg, directory);
        }
        Ok(EngineMessage::AccountUpdate {
            account,
            instruments,
        }) => {
            directory.announce(&account, &instruments);
            name_account(directory, positions, &account.account);
        }
        Ok(EngineMessage::AccountBalance {
            account,
            currency,
            balance,
            ts_event,
        }) => {
            directory.set_balance(&account, &currency, &balance, ts_event);
        }
        Ok(EngineMessage::AccountLink {
            account,
            state,
            connected,
            ts_event,
        }) => {
            if let Some(key) = directory.set_link(&account, state, connected, ts_event) {
                positions.account_link_current(&key);
                external_orders.account_link_current(&key);
            }
        }
        Ok(EngineMessage::PositionEvent {
            virtual_id,
            account: wire_id,
            event,
            symbol,
            position_id,
            owner,
            side,
            quantity,
            avg_px_open,
            venue_avg_px_open,
            avg_px_close,
            realized_pnl,
            currency,
            ts_opened,
            ts_closed,
            ts_event,
            ts_init,
        }) => {
            // The book files positions by the account's canonical name.
            if let Some(account) = directory.by_wire(&wire_id) {
                positions.apply_engine(&EngineMessage::PositionEvent {
                    virtual_id,
                    account: account.key,
                    event,
                    symbol,
                    position_id,
                    owner,
                    side,
                    quantity,
                    avg_px_open,
                    venue_avg_px_open,
                    avg_px_close,
                    realized_pnl,
                    currency,
                    ts_opened,
                    ts_closed,
                    ts_event,
                    ts_init,
                });
            }
        }
        Ok(mut msg @ EngineMessage::VirtualPosition { .. }) => {
            if let EngineMessage::VirtualPosition { account, .. } = &mut msg
                && let Some(known) = directory.by_wire(account)
            {
                *account = known.key;
                positions.apply_virtual(&msg);
            }
        }
        Ok(msg @ EngineMessage::NettingPlan { .. }) => {
            if !replaying
                && let EngineMessage::NettingPlan {
                    ref command_id,
                    ref account,
                    ..
                } = msg
                && let Some(pending) = outstanding.get_mut(&command_id.to_ascii_lowercase())
                && !is_other_account_live_msg(pending, account, command_id, orders)
            {
                if pending.answer_started {
                    if account == &pending.expected_account {
                        pending.plans.push(msg);
                    } else {
                        pending.wrong_account = true;
                    }
                } else {
                    pending.speculative.push(msg);
                }
                return LineOutcome::Other;
            }
            orders.apply_engine(&msg);
        }
        Ok(msg @ EngineMessage::NettingStatus { .. }) => {
            if !replaying
                && let EngineMessage::NettingStatus {
                    ref command_id,
                    ref account,
                    ..
                } = msg
                && let Some(pending) = outstanding.get_mut(&command_id.to_ascii_lowercase())
                && !is_other_account_live_msg(pending, account, command_id, orders)
            {
                if pending.answer_started {
                    if account == &pending.expected_account {
                        pending.netting_statuses.push(msg);
                    } else {
                        pending.wrong_account = true;
                    }
                } else {
                    pending.speculative.push(msg);
                }
                return LineOutcome::Other;
            }
            orders.apply_engine(&msg);
        }
        Ok(msg @ (EngineMessage::ClxPlan { .. } | EngineMessage::ClxSummary { .. })) => {
            reader_link.clx().apply_engine(&msg);
        }
        Ok(msg @ EngineMessage::OrderSnapshot { .. }) => {
            let reported = snapshot_reported_order(directory, &msg);
            if !replaying
                && let EngineMessage::OrderSnapshot {
                    ref command_id,
                    ref account,
                    ..
                } = msg
                && let Some(target_key) = snapshot_target_key(outstanding, command_id)
                && let Some(pending) = outstanding.get_mut(&target_key)
            {
                promote_speculative(pending);
                pending.answer_started = true;
                if account == &pending.expected_account {
                    pending.snapshots.push((msg, reported));
                } else {
                    pending.wrong_account = true;
                }
                return LineOutcome::Other;
            }
            orders.apply_engine_with_close(&msg, reported);
        }
        Ok(msg @ EngineMessage::OrderEvent { .. }) => {
            let close = event_reported_close(reader_link, directory, positions, &msg);
            if !replaying
                && let EngineMessage::OrderEvent {
                    ref command_id,
                    ref account,
                    ..
                } = msg
                && let Some(target_key) = snapshot_target_key(outstanding, command_id)
                && let Some(pending) = outstanding.get_mut(&target_key)
                && account == &pending.expected_account
            {
                if pending.answer_started {
                    pending.live_during.push((msg, close));
                    return LineOutcome::Other;
                }
                if asking || pending.from_read {
                    pending.live_before.push((msg, close));
                    return LineOutcome::Other;
                }
            }
            orders.apply_engine_with_close(&msg, close);
        }
        Ok(msg @ EngineMessage::Conversion { .. }) => {
            if !replaying
                && let EngineMessage::Conversion {
                    ref order_command_id,
                    ref account,
                    ..
                } = msg
                && let Some(pending) = outstanding.get_mut(&order_command_id.to_ascii_lowercase())
                && !is_other_account_live_msg(pending, account, order_command_id, orders)
            {
                if pending.answer_started {
                    if account == &pending.expected_account {
                        pending.conversions.push(msg);
                    } else {
                        pending.wrong_account = true;
                    }
                } else {
                    pending.speculative.push(msg);
                }
                return LineOutcome::Other;
            }
            for id in orders.apply_engine(&msg) {
                let orders = Arc::clone(orders);
                schedule_deadline(order_deadline, move || {
                    orders.deadline_expired(&id);
                });
            }
        }
        Ok(EngineMessage::CommandStatus {
            command_id,
            account,
            state,
            code,
            message,
        }) => {
            let answered_key = command_id.to_ascii_lowercase();
            if !replaying && let Some(mut pending) = outstanding.remove(&answered_key) {
                promote_speculative(&mut pending);
                if pending.wrong_account || account != pending.expected_account {
                    for (ev, close) in pending
                        .live_before
                        .drain(..)
                        .chain(pending.live_during.drain(..))
                    {
                        orders.apply_engine_with_close(&ev, close);
                    }
                    pending.notify_waiters(ReadQueryOutcome::WrongAccount);
                    return LineOutcome::QueryAnswered(answered_key);
                }
                let started_at = pending.started_at;
                let owned_by_other = pending.from_read
                    && orders
                        .order_account(&command_id)
                        .is_some_and(|owner| owner != pending.expected_account_key);
                let skip_book_mutation =
                    pending.from_read && (pending.snapshots.is_empty() || owned_by_other);
                if skip_book_mutation {
                    for (ev, close) in pending
                        .live_before
                        .drain(..)
                        .chain(pending.live_during.drain(..))
                    {
                        orders.apply_engine_with_close(&ev, close);
                    }
                } else {
                    let qa = QueryAnswer {
                        command_id: pending.command_id.clone(),
                        is_simulated: pending.is_simulated,
                        from_read: pending.from_read,
                        plans: std::mem::take(&mut pending.plans),
                        conversions: std::mem::take(&mut pending.conversions),
                        live_before: std::mem::take(&mut pending.live_before),
                        snapshots: std::mem::take(&mut pending.snapshots),
                        netting_statuses: std::mem::take(&mut pending.netting_statuses),
                        live_during: std::mem::take(&mut pending.live_during),
                        state,
                        code,
                        message: message.clone(),
                    };
                    for id in orders.apply_query_answer(qa) {
                        let orders = Arc::clone(orders);
                        schedule_deadline(order_deadline, move || {
                            orders.deadline_expired(&id);
                        });
                    }
                }
                pending.notify_waiters(ReadQueryOutcome::CommandStatus {
                    command_id,
                    state,
                    code,
                    message,
                    started_at,
                });
                return LineOutcome::QueryAnswered(answered_key);
            }
        }
        Ok(msg @ (EngineMessage::CommandReceived { .. } | EngineMessage::Error { .. })) => {
            if !replaying
                && let EngineMessage::Error {
                    command_id: Some(ref command_id),
                    code,
                    ..
                } = msg
            {
                let answered_key = command_id.to_ascii_lowercase();
                let consumes = outstanding.get(&answered_key).is_some_and(|pending| {
                    if pending.from_read
                        && (orders.order_account(command_id).is_some()
                            || orders.has_sub_command_of_other_account(
                                &pending.expected_account_key,
                                command_id,
                            ))
                    {
                        return false;
                    }
                    code == ErrorCode::InvalidState
                        || (pending.from_read && code == ErrorCode::UnknownAccount)
                });
                if consumes && let Some(mut pending) = outstanding.remove(&answered_key) {
                    for (ev, close) in pending
                        .live_before
                        .drain(..)
                        .chain(pending.live_during.drain(..))
                    {
                        orders.apply_engine_with_close(&ev, close);
                    }
                    pending.notify_waiters(ReadQueryOutcome::NotAnOrder);
                    return LineOutcome::QueryAnswered(answered_key);
                }
            }
            if reader_link.clx().apply_engine(&msg) {
                return LineOutcome::Other;
            }
            if external_orders.apply_error(&msg) {
                return LineOutcome::Other;
            }
            for id in orders.apply_engine(&msg) {
                let orders = Arc::clone(orders);
                schedule_deadline(order_deadline, move || {
                    orders.deadline_expired(&id);
                });
            }
        }
        Ok(EngineMessage::ReplayDone) => return LineOutcome::ReplayDone,
        Ok(EngineMessage::Pong { .. }) | Ok(_) | Err(_) => {}
    }
    LineOutcome::Other
}

/// Completes transition to `Live` in strict order under `transition_gate`:
/// sender installed first -> accounts & books opened -> `Live` published last.
#[allow(clippy::too_many_arguments)]
fn transition_to_live(
    link: &EngineLink,
    tx: &mpsc::UnboundedSender<String>,
    read_query_tx: &mpsc::UnboundedSender<ReadQueryRequest>,
    orders: &Arc<OrderBook>,
    external_orders: &Arc<ExternalOrderBook>,
    positions: &Arc<PositionBook>,
    directory: &Arc<Directory>,
    ready_tx: &mut Option<oneshot::Sender<anyhow::Result<()>>>,
) -> bool {
    let _gate = link.transition_gate();
    if tx.is_closed() {
        return false;
    }
    link.attach_tx(tx.clone(), Some(read_query_tx.clone()));
    let current = directory.replay_done();
    for key in current {
        positions.account_link_current(&key);
        external_orders.account_link_current(&key);
    }
    external_orders.set_link_up();
    orders.set_link_up();
    link.publish_live();
    if let Some(ready) = ready_tx.take() {
        let _ = ready.send(Ok(()));
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn handle_read_query(
    req: ReadQueryRequest,
    tx: &mpsc::UnboundedSender<String>,
    drain_until: Option<tokio::time::Instant>,
    orders: &Arc<OrderBook>,
    started_at: Option<u64>,
    outstanding: &mut HashMap<String, PendingAnswer>,
    deferred: &mut VecDeque<ReadQueryRequest>,
) {
    if drain_until.is_some() || tx.is_closed() {
        let _ = req.reply.send(Err(ReadQueryError::LinkUnavailable));
        return;
    }
    if orders
        .order_of_account(&req.account_key, &req.command_id)
        .is_some()
    {
        let _ = req.reply.send(Ok(ReadQueryOutcome::AlreadyInBook));
        return;
    }
    let key = req.command_id.to_ascii_lowercase();
    if let Some(pending) = outstanding.get_mut(&key) {
        if pending.expected_account == req.account_wire {
            pending.waiters.retain(|tx| !tx.is_closed());
            pending.waiters.push(req.reply);
            return;
        }
        let in_flight = outstanding.values().filter(|p| p.from_read).count() + deferred.len();
        if in_flight >= MAX_READ_QUERIES {
            let _ = req.reply.send(Err(ReadQueryError::TooManyQueries));
            return;
        }
        deferred.push_back(req);
        return;
    }
    let in_flight = outstanding.values().filter(|p| p.from_read).count() + deferred.len();
    if in_flight >= MAX_READ_QUERIES {
        let _ = req.reply.send(Err(ReadQueryError::TooManyQueries));
        return;
    }
    let Ok(encoded) = encode_gateway(&GatewayMessage::QueryCommand {
        command_id: req.command_id.clone(),
        account: req.account_wire.clone(),
    }) else {
        let _ = req.reply.send(Ok(ReadQueryOutcome::NotAnOrder));
        return;
    };
    if tx.send(encoded).is_err() {
        let _ = req.reply.send(Err(ReadQueryError::LinkUnavailable));
        return;
    }
    let mut pending = PendingAnswer::new_read(
        req.command_id,
        req.account_wire,
        req.account_key,
        req.is_simulated,
        started_at,
    );
    pending.waiters.push(req.reply);
    outstanding.insert(key, pending);
}

/// Starts the single link owner task for the life of the Gateway (unsupervised / external engine).
///
/// The returned `ready` channel resolves `Ok(())` once the first matching connection finishes
/// `replay_done`, or immediately upon a first mismatching `hello` (while the owner keeps retrying);
/// it resolves `Err(...)` if `timing.connect_timeout` expires before either happens.
/// Dropping the returned [`LinkHandle`] stops the owner task and any active link tasks.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_owner(
    socket: PathBuf,
    engine_config: EngineConfig,
    timing: LinkTiming,
    order_deadline: Duration,
    orders: Arc<OrderBook>,
    external_orders: Arc<ExternalOrderBook>,
    positions: Arc<PositionBook>,
    market: Arc<Market>,
    directory: Arc<Directory>,
    link: EngineLink,
) -> (LinkHandle, oneshot::Receiver<anyhow::Result<()>>) {
    spawn_owner_with_process(
        socket,
        engine_config,
        timing,
        order_deadline,
        orders,
        external_orders,
        positions,
        market,
        directory,
        link,
        crate::engine_process::EngineProcessControl::external().watch,
    )
}

/// Like [`spawn_owner`], enforcing peer PID matching against `engine_process` whenever the engine
/// is managed by `serve` (any state other than [`EngineProcessState::External`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_owner_with_process(
    socket: PathBuf,
    engine_config: EngineConfig,
    timing: LinkTiming,
    order_deadline: Duration,
    orders: Arc<OrderBook>,
    external_orders: Arc<ExternalOrderBook>,
    positions: Arc<PositionBook>,
    market: Arc<Market>,
    directory: Arc<Directory>,
    link: EngineLink,
    engine_process: watch::Receiver<EngineProcess>,
) -> (LinkHandle, oneshot::Receiver<anyhow::Result<()>>) {
    let (stop_tx, stop_rx) = watch::channel(false);
    let (ready_tx, ready_rx) = oneshot::channel();
    // Set before anyone can send.
    let _ = link.idle_timeout.set(timing.idle_timeout);
    let handle_link = link.clone();
    tokio::spawn(run_owner(
        socket,
        engine_config,
        timing,
        order_deadline,
        orders,
        external_orders,
        positions,
        market,
        directory,
        link,
        engine_process,
        stop_rx,
        Some(ready_tx),
    ));
    (
        LinkHandle {
            stop: stop_tx,
            link: handle_link,
        },
        ready_rx,
    )
}

/// Verifies that the connected Unix socket peer belongs to the supervised engine process.
///
/// With [`EngineProcessState::External`] (`--no-spawn-engine`), any peer on the socket is accepted.
/// For a supervised engine, an unknown peer PID or a PID different from `process.pid` is refused.
fn check_peer_pid(process: &EngineProcess, peer_pid: Option<i32>) -> Result<(), String> {
    if process.state == EngineProcessState::External {
        return Ok(());
    }
    let Some(peer) = peer_pid.and_then(|pid| u32::try_from(pid).ok()) else {
        return Err("foreign engine on socket: peer pid is unknown".to_owned());
    };
    match process.pid {
        Some(expected) if expected == peer => Ok(()),
        Some(expected) => Err(format!(
            "foreign engine on socket: peer pid {peer} does not match supervised engine pid {expected}"
        )),
        None => Err(format!(
            "foreign engine on socket: peer pid {peer} while no supervised engine is running"
        )),
    }
}

fn startup_connect_error(
    socket: &Path,
    ever_connected: bool,
    err: std::io::Error,
) -> anyhow::Error {
    let context = if ever_connected {
        format!(
            "engine socket {} became unreachable during startup",
            socket.display()
        )
    } else {
        format!(
            "engine socket {} never became connectable",
            socket.display()
        )
    };
    anyhow::Error::new(err).context(context)
}

#[allow(clippy::too_many_arguments)]
async fn run_owner(
    socket: PathBuf,
    engine_config: EngineConfig,
    timing: LinkTiming,
    order_deadline: Duration,
    orders: Arc<OrderBook>,
    external_orders: Arc<ExternalOrderBook>,
    positions: Arc<PositionBook>,
    market: Arc<Market>,
    directory: Arc<Directory>,
    link: EngineLink,
    engine_process: watch::Receiver<EngineProcess>,
    mut stop_rx: watch::Receiver<bool>,
    mut ready_tx: Option<oneshot::Sender<anyhow::Result<()>>>,
) {
    let startup_deadline = tokio::time::Instant::now() + timing.connect_timeout;
    let mut last_failure: Option<String> = None;
    let mut last_startup_cause: Option<String> = None;
    let mut last_run_id: Option<String> = None;
    let mut ever_connected = false;

    loop {
        if *stop_rx.borrow_and_update() {
            link.set_lost_on_shutdown();
            return;
        }

        // 1. Connect to the engine Unix socket.
        let stream = match connect_once(&socket, &mut stop_rx).await {
            ConnectStep::Stopped => {
                link.set_lost_on_shutdown();
                return;
            }
            ConnectStep::Connected(stream) => stream,
            ConnectStep::Failed(err) => {
                let err_text = err.to_string();
                if ready_tx.is_some() {
                    if ever_connected {
                        log_failure(&mut last_failure, format!("connect:{err_text}"), || {
                            format!(
                                "tickbrew: engine link attempt failed ({}): {err_text}",
                                socket.display()
                            )
                        });
                    }
                    let now = tokio::time::Instant::now();
                    if now >= startup_deadline {
                        if let Some(tx) = ready_tx.take() {
                            let _ =
                                tx.send(Err(startup_connect_error(&socket, ever_connected, err)));
                        }
                        return;
                    }
                    let step = if ever_connected {
                        timing.retry_interval
                    } else {
                        timing.retry_interval.min(Duration::from_millis(100))
                    };
                    let wait = step.min(startup_deadline.saturating_duration_since(now));
                    if !sleep_retry(wait, &mut stop_rx).await {
                        link.set_lost_on_shutdown();
                        return;
                    }
                    if tokio::time::Instant::now() >= startup_deadline {
                        if let Some(tx) = ready_tx.take() {
                            let _ =
                                tx.send(Err(startup_connect_error(&socket, ever_connected, err)));
                        }
                        return;
                    }
                } else {
                    log_failure(&mut last_failure, format!("connect:{err_text}"), || {
                        format!(
                            "tickbrew: engine link attempt failed ({}): {err_text}",
                            socket.display()
                        )
                    });
                    if !sleep_retry(timing.retry_interval, &mut stop_rx).await {
                        link.set_lost_on_shutdown();
                        return;
                    }
                }
                continue;
            }
        };

        // 1b. When supervised by `serve`, verify the socket peer is our child before reading or
        // sending a single byte.
        {
            let proc = engine_process.borrow().clone();
            let peer_pid = stream.peer_cred().ok().and_then(|cred| cred.pid());
            if let Err(reason) = check_peer_pid(&proc, peer_pid) {
                drop(stream);
                last_startup_cause = Some(reason.clone());
                log_failure(&mut last_failure, format!("foreign:{reason}"), || {
                    format!("tickbrew: engine link attempt failed: {reason}")
                });
                if !handle_startup_or_retry(
                    &mut ready_tx,
                    startup_deadline,
                    timing.retry_interval,
                    &mut stop_rx,
                    &reason,
                )
                .await
                {
                    link.set_lost_on_shutdown();
                    return;
                }
                continue;
            }
        }
        ever_connected = true;

        // 2. Read and check `hello`.
        let (read_half, write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let remaining = startup_deadline.saturating_duration_since(tokio::time::Instant::now());
        let hello_truncated = ready_tx.is_some() && remaining < timing.hello_timeout;
        let hello_wait = if ready_tx.is_some() {
            timing.hello_timeout.min(remaining)
        } else {
            timing.hello_timeout
        };
        let first = tokio::select! {
            biased;
            () = wait_stop(&mut stop_rx) => {
                drop(reader);
                drop(write_half);
                link.set_lost_on_shutdown();
                return;
            }
            res = tokio::time::timeout(hello_wait, read_line(&mut reader)) => res,
        };
        let hello_timed_out = first.is_err();
        let info = match parse_hello_attempt(first) {
            Ok(info) => info,
            Err(reason) => {
                drop(reader);
                drop(write_half);
                let report_reason = if hello_timed_out && hello_truncated {
                    last_startup_cause.clone().unwrap_or(reason)
                } else {
                    last_startup_cause = Some(reason.clone());
                    reason
                };
                log_failure(
                    &mut last_failure,
                    format!("handshake:{report_reason}"),
                    || format!("tickbrew: engine link attempt failed: {report_reason}"),
                );
                if !handle_startup_or_retry(
                    &mut ready_tx,
                    startup_deadline,
                    timing.retry_interval,
                    &mut stop_rx,
                    &report_reason,
                )
                .await
                {
                    link.set_lost_on_shutdown();
                    return;
                }
                continue;
            }
        };
        if let Err(diff) = check_hello(&engine_config, &info) {
            drop(reader);
            drop(write_half);
            log_failure(&mut last_failure, format!("mismatch:{diff}"), || {
                format!(
                    "tickbrew: the engine's hello does not match the configuration; the engine stays unavailable.\n  {diff}\n  \
                     configuration: accounts {:?}, instruments {:?}\n  hello: run_id {:?}, accounts {:?}, instruments {:?}",
                    engine_config.account_infos(),
                    engine_config.instrument_infos(),
                    info.run_id,
                    info.accounts,
                    info.instruments,
                )
            });
            // On a first mismatching `hello`, `build` returns at once while the owner keeps trying.
            if let Some(tx) = ready_tx.take() {
                let _ = tx.send(Ok(()));
            }
            if !sleep_retry(timing.retry_interval, &mut stop_rx).await {
                link.set_lost_on_shutdown();
                return;
            }
            continue;
        }

        // 3. Matching `hello`: note any new `run_id`, announce accounts, enter `Replaying`.
        if let Some(prev) = &last_run_id
            && prev != &info.run_id
        {
            eprintln!(
                "tickbrew: engine reconnected with a new run_id {} (previous {})",
                info.run_id, prev
            );
        }
        // Said by a server that looks after its engine, so that its log tells which one it has.
        if last_run_id.is_none() && engine_process.borrow().state != EngineProcessState::External {
            eprintln!("tickbrew: connected to the engine, run_id {}", info.run_id);
        }
        last_run_id = Some(info.run_id.clone());

        directory.begin_replay();
        directory.announce_hello(&info.accounts, &info.instruments);
        for account in &info.accounts {
            name_account(&directory, &positions, &account.account);
        }
        let started_at = info.started_at;
        orders.set_run_id(info.run_id.clone());
        positions.begin_replay(info.run_id.clone());
        external_orders.begin_replay(info.run_id.clone());
        link.set_replaying(info.run_id, started_at);

        let (tx, rx) = mpsc::unbounded_channel::<String>();
        let (read_query_tx, mut read_query_rx) = mpsc::unbounded_channel::<ReadQueryRequest>();
        let write_failed = Arc::new(Notify::new());
        let writer = spawn_writer(
            write_half,
            rx,
            Arc::clone(&orders),
            Arc::clone(&external_orders),
            link.clone(),
            Arc::clone(&write_failed),
        );
        let pinger = spawn_pinger(tx.clone(), timing.ping_interval);

        // 4. Reader loop runs inline in the owner task: replay -> `replay_done` -> (asking ->) live -> lost.
        let mut replaying = true;
        let mut asking = false;
        let mut asking_deadline: Option<tokio::time::Instant> = None;
        let mut outstanding: HashMap<String, PendingAnswer> = HashMap::new();
        let mut deferred_reads: VecDeque<ReadQueryRequest> = VecDeque::new();
        let mut idle_deadline = tokio::time::Instant::now() + timing.idle_timeout;
        let mut saw_replay_done = false;
        let mut drain_until = None;
        let mut stopped = false;
        let mut replay_loss: Option<String> = None;
        let mut replay_loss_truncated = false;
        let mut line_buf = Vec::new();
        loop {
            // A buffered burst never touches the socket, so tokio's cooperative budget would
            // not force this task off the current-thread runtime and watch sessions (and their
            // conflation timers) would starve. Spend one budget unit per line: the task yields
            // when the budget runs out, in order and without dropping or resending anything.
            tokio::task::coop::consume_budget().await;
            let next = if ready_tx.is_some() {
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => {
                        stopped = true;
                        break;
                    }
                    () = tokio::time::sleep_until(startup_deadline) => {
                        replay_loss = Some("startup timeout before replay_done".to_owned());
                        replay_loss_truncated = true;
                        break;
                    }
                    line = next_line(&mut reader, &mut line_buf, idle_deadline, &write_failed, &mut drain_until) => Some(line),
                }
            } else if let Some(deadline) = asking_deadline {
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => {
                        stopped = true;
                        break;
                    }
                    () = tokio::time::sleep_until(deadline) => None,
                    line = next_line(&mut reader, &mut line_buf, idle_deadline, &write_failed, &mut drain_until) => Some(line),
                }
            } else {
                for _ in 0..MAX_READ_QUERIES_PER_TURN {
                    match read_query_rx.try_recv() {
                        Ok(req) => handle_read_query(
                            req,
                            &tx,
                            drain_until,
                            &orders,
                            started_at,
                            &mut outstanding,
                            &mut deferred_reads,
                        ),
                        Err(_) => break,
                    }
                }
                tokio::select! {
                    biased;
                    () = wait_stop(&mut stop_rx) => {
                        stopped = true;
                        break;
                    }
                    line = next_line(&mut reader, &mut line_buf, idle_deadline, &write_failed, &mut drain_until) => Some(line),
                    Some(req) = read_query_rx.recv() => {
                        handle_read_query(
                            req,
                            &tx,
                            drain_until,
                            &orders,
                            started_at,
                            &mut outstanding,
                            &mut deferred_reads,
                        );
                        continue;
                    }
                }
            };
            let Some(next) = next else {
                // 3 s asking timeout elapsed: become live, flush buffered live events for queries
                // whose answers have not started, and keep `outstanding` so late answers on this
                // connection still apply.
                asking = false;
                asking_deadline = None;
                for pending in outstanding.values_mut() {
                    if !pending.answer_started {
                        for (ev, close) in std::mem::take(&mut pending.live_before) {
                            orders.apply_engine_with_close(&ev, close);
                        }
                    }
                }
                if drain_until.is_none() {
                    let _ = transition_to_live(
                        &link,
                        &tx,
                        &read_query_tx,
                        &orders,
                        &external_orders,
                        &positions,
                        &directory,
                        &mut ready_tx,
                    );
                }
                continue;
            };
            let line = match next {
                NextLine::Text(line) => {
                    idle_deadline = tokio::time::Instant::now() + timing.idle_timeout;
                    line
                }
                NextLine::Eof => {
                    replay_loss = Some(if saw_replay_done && drain_until.is_some() {
                        "writing to the engine failed; replay_done arrived while draining"
                            .to_owned()
                    } else {
                        "engine closed the connection before replay_done".to_owned()
                    });
                    break;
                }
                NextLine::IdleTimeout => {
                    replay_loss = Some("engine went idle before replay_done".to_owned());
                    break;
                }
                NextLine::ReadError(err) => {
                    replay_loss = Some(format!("reading engine replay: {err}"));
                    break;
                }
                NextLine::WriteFailed => {
                    replay_loss = Some(if saw_replay_done {
                        "writing to the engine failed; replay_done arrived while draining"
                            .to_owned()
                    } else {
                        "writing to the engine failed before replay_done".to_owned()
                    });
                    break;
                }
            };
            let outcome = apply_engine_line(
                &line,
                &link,
                &orders,
                &external_orders,
                &positions,
                &market,
                &directory,
                order_deadline,
                replaying,
                asking,
                &mut outstanding,
            );
            match outcome {
                LineOutcome::ReplayDone => {
                    saw_replay_done = true;
                    if replaying && drain_until.is_none() {
                        let is_sim = |account_key: &str| {
                            directory
                                .by_key(account_key)
                                .is_some_and(|a| a.is_simulated())
                        };
                        positions.finish_replay(is_sim);
                        external_orders.settle_replay(is_sim);

                        let queries: Vec<(String, String, String, bool)> = orders
                            .unknown_commands()
                            .into_iter()
                            .filter_map(|(cmd_id, account_key)| {
                                let acc = directory.by_key(&account_key)?;
                                let sim = acc.is_simulated();
                                Some((cmd_id, acc.wire_id, account_key, sim))
                            })
                            .collect();

                        if queries.is_empty() {
                            if transition_to_live(
                                &link,
                                &tx,
                                &read_query_tx,
                                &orders,
                                &external_orders,
                                &positions,
                                &directory,
                                &mut ready_tx,
                            ) {
                                replaying = false;
                                last_failure = None;
                            }
                        } else {
                            let _gate = link.transition_gate();
                            if !tx.is_closed() {
                                replaying = false;
                                asking = true;
                                asking_deadline = Some(tokio::time::Instant::now() + QUERY_TIMEOUT);
                                last_failure = None;
                                for (cmd_id, wire_id, account_key, is_simulated) in queries {
                                    if let Ok(encoded) =
                                        encode_gateway(&GatewayMessage::QueryCommand {
                                            command_id: cmd_id.clone(),
                                            account: wire_id.clone(),
                                        })
                                        && tx.send(encoded).is_ok()
                                    {
                                        outstanding.insert(
                                            cmd_id.to_ascii_lowercase(),
                                            PendingAnswer::new(
                                                cmd_id,
                                                wire_id,
                                                account_key,
                                                is_simulated,
                                                started_at,
                                            ),
                                        );
                                    }
                                }
                                link.attach_asking_tx(tx.clone());
                                link.publish_asking();
                                if let Some(ready) = ready_tx.take() {
                                    let _ = ready.send(Ok(()));
                                }
                            }
                        }
                    }
                }
                LineOutcome::QueryAnswered(answered_key) => {
                    if !deferred_reads.is_empty() {
                        let mut remaining = VecDeque::with_capacity(deferred_reads.len());
                        let mut ready_now = Vec::new();
                        while let Some(req) = deferred_reads.pop_front() {
                            if req.command_id.eq_ignore_ascii_case(&answered_key) {
                                ready_now.push(req);
                            } else {
                                remaining.push_back(req);
                            }
                        }
                        deferred_reads = remaining;
                        for req in ready_now {
                            handle_read_query(
                                req,
                                &tx,
                                drain_until,
                                &orders,
                                started_at,
                                &mut outstanding,
                                &mut deferred_reads,
                            );
                        }
                    }
                    if asking && outstanding.is_empty() {
                        asking = false;
                        asking_deadline = None;
                        if drain_until.is_none() {
                            let _ = transition_to_live(
                                &link,
                                &tx,
                                &read_query_tx,
                                &orders,
                                &external_orders,
                                &positions,
                                &directory,
                                &mut ready_tx,
                            );
                        }
                    }
                }
                LineOutcome::Other => {}
            }
        }

        // Drop any half-received query answer without applying it, and wake any waiting readers.
        outstanding.clear();
        deferred_reads.clear();

        // 5. End every task of the old link before declaring loss or starting the next connection.
        // Both books refuse before either marks anything: no command is recorded in between.
        {
            let _gate = link.transition_gate();
            orders.set_link_down();
            external_orders.set_link_down();
            link.detach_tx();
        }
        drop(tx);
        drop(reader);
        pinger.abort();
        writer.abort();
        let _ = pinger.await;
        let _ = writer.await;

        if stopped {
            link.set_lost_on_shutdown();
            return;
        }

        // The account link first: whoever sees a record turn `unknown` already reads the account as unknown.
        directory.links_lost();
        orders.link_lost();
        external_orders.link_lost();
        positions.link_lost();
        link.link_lost();

        if replaying {
            let raw_reason = replay_loss
                .as_deref()
                .unwrap_or("engine link lost before replay_done");
            let report_reason = if replay_loss_truncated {
                last_startup_cause.as_deref().unwrap_or(raw_reason)
            } else {
                last_startup_cause = Some(raw_reason.to_owned());
                raw_reason
            };
            log_failure(
                &mut last_failure,
                format!("replay_lost:{report_reason}"),
                || format!("tickbrew: {report_reason}"),
            );
            if !handle_startup_or_retry(
                &mut ready_tx,
                startup_deadline,
                timing.retry_interval,
                &mut stop_rx,
                report_reason,
            )
            .await
            {
                link.set_lost_on_shutdown();
                return;
            }
        } else if !sleep_retry(timing.retry_interval, &mut stop_rx).await {
            link.set_lost_on_shutdown();
            return;
        }
    }
}

enum ConnectStep {
    Connected(UnixStream),
    Failed(std::io::Error),
    Stopped,
}

async fn connect_once(path: &Path, stop_rx: &mut watch::Receiver<bool>) -> ConnectStep {
    tokio::select! {
        biased;
        () = wait_stop(stop_rx) => ConnectStep::Stopped,
        res = UnixStream::connect(path) => match res {
            Ok(stream) => ConnectStep::Connected(stream),
            Err(err) => ConnectStep::Failed(err),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{access::AccessControl, module::Hub};
    use std::collections::HashMap;
    use tickbrew_proto::{ErrorCode, encode_engine};
    use tokio::net::UnixListener;

    const RUN_1: &str = "11111111-1111-4111-8111-111111111111";
    const RUN_2: &str = "22222222-2222-4222-8222-222222222222";

    fn dev_hello(run_id: &str) -> String {
        let cfg = EngineConfig::dev();
        encode_engine(&EngineMessage::Hello {
            engine: "fake".into(),
            version: "0".into(),
            nautilus: "0".into(),
            run_id: run_id.into(),
            accounts: cfg.account_infos(),
            instruments: cfg.instrument_infos(),
            outlives: None,
            started_at: None,
            config_digest: None,
        })
        .unwrap()
    }

    #[tokio::test]
    async fn link_state_transitions_run_id_and_first_replay_refuses_commands() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let listener = UnixListener::bind(&socket).unwrap();

        let hub = Hub::default();
        let access = Arc::new(AccessControl::new(HashMap::new()));
        let directory = Arc::new(Directory::new(
            hub.clone(),
            access,
            HashMap::from([("SIM-001".into(), "alice".into())]),
        ));
        let orders = Arc::new(OrderBook::new(hub.clone()));
        let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
        let positions = Arc::new(PositionBook::new(hub.clone()));
        let market = Arc::new(Market::new(hub));
        let link = EngineLink::detached();
        assert_eq!(link.state(), EngineLinkState::Lost);
        assert_eq!(link.run_id(), None);

        let timing = LinkTiming {
            connect_timeout: Duration::from_secs(5),
            hello_timeout: Duration::from_millis(200),
            retry_interval: Duration::from_millis(15),
            ping_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(60),
        };
        let (handle, ready) = spawn_owner(
            socket,
            EngineConfig::dev(),
            timing,
            Duration::from_secs(3),
            Arc::clone(&orders),
            Arc::clone(&external_orders),
            positions,
            market,
            directory,
            link.clone(),
        );

        let (mut s1, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        s1.write_all(format!("{}\n", dev_hello(RUN_1)).as_bytes())
            .await
            .unwrap();

        let mut status_rx = link.subscribe_status();
        tokio::time::timeout(Duration::from_secs(2), async {
            while status_rx.borrow_and_update().state != EngineLinkState::Replaying {
                status_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(link.run_id().as_deref(), Some(RUN_1));
        assert!(
            !orders.link_is_up(),
            "ordinary commands must be refused during first connection replay"
        );
        assert!(!link.send_line("{}".into()));

        // Send replay_done -> Live and `ready` resolves.
        s1.write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), ready)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(link.state(), EngineLinkState::Live);
        assert_eq!(link.run_id().as_deref(), Some(RUN_1));
        assert!(orders.link_is_up());

        // Cut link -> Lost (keeps last run_id), reconnect with RUN_2 -> Replaying -> Live.
        drop(s1);
        tokio::time::timeout(Duration::from_secs(2), async {
            while status_rx.borrow_and_update().state != EngineLinkState::Lost {
                status_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(link.run_id().as_deref(), Some(RUN_1));

        let (mut s2, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        s2.write_all(
            format!(
                "{}\n{{\"v\":1,\"type\":\"replay_done\"}}\n",
                dev_hello(RUN_2)
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while status_rx.borrow_and_update().state != EngineLinkState::Live {
                status_rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        assert_eq!(link.run_id().as_deref(), Some(RUN_2));

        drop(handle);
    }

    #[tokio::test]
    async fn failed_attempts_log_once_per_cause_and_new_run_id_is_logged() {
        const MARKER: &str = "TICKBREW_LINK_LOG_DEDUP_CHILD";
        if std::env::var_os(MARKER).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "link::tests::failed_attempts_log_once_per_cause_and_new_run_id_is_logged",
                    "--nocapture",
                ])
                .env(MARKER, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "stdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let stderr = String::from_utf8(output.stderr).unwrap();
            let busy_lines = stderr.lines().filter(|l| l.contains("Busy")).count();
            let silent_lines = stderr
                .lines()
                .filter(|l| l.contains("did not send hello"))
                .count();
            let missing_lines = stderr
                .lines()
                .filter(|l| l.contains("No such file") || l.contains("engine.sock"))
                .count();
            assert_eq!(busy_lines, 1, "busy must log once:\n{stderr}");
            assert_eq!(silent_lines, 1, "silent engine must log once:\n{stderr}");
            assert_eq!(missing_lines, 1, "missing socket must log once:\n{stderr}");
            assert!(
                stderr.contains(RUN_2) && stderr.contains(RUN_1),
                "new run_id must be logged:\n{stderr}"
            );
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let listener = UnixListener::bind(&socket).unwrap();

        let hub = Hub::default();
        let access = Arc::new(AccessControl::new(HashMap::new()));
        let directory = Arc::new(Directory::new(
            hub.clone(),
            access,
            HashMap::from([("SIM-001".into(), "alice".into())]),
        ));
        let orders = Arc::new(OrderBook::new(hub.clone()));
        let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
        let positions = Arc::new(PositionBook::new(hub.clone()));
        let market = Arc::new(Market::new(hub));
        let link = EngineLink::detached();
        let timing = LinkTiming {
            connect_timeout: Duration::from_secs(5),
            hello_timeout: Duration::from_millis(60),
            retry_interval: Duration::from_millis(20),
            ping_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(60),
        };
        let (handle, ready) = spawn_owner(
            socket.clone(),
            EngineConfig::dev(),
            timing,
            Duration::from_secs(3),
            orders,
            external_orders,
            positions,
            market,
            directory,
            link.clone(),
        );

        // 3 consecutive `busy` answers -> should log ONCE.
        let busy = encode_engine(&EngineMessage::Error {
            command_id: None,
            code: ErrorCode::Busy,
            message: "busy".into(),
        })
        .unwrap();
        for _ in 0..3 {
            let (mut s, _) = listener.accept().await.unwrap();
            s.write_all(format!("{busy}\n").as_bytes()).await.unwrap();
        }
        // 2 consecutive silent connections -> should log ONCE.
        for _ in 0..2 {
            let (s, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(80)).await;
            drop(s);
        }
        // Good connection with RUN_1.
        let (mut s1, _) = listener.accept().await.unwrap();
        s1.write_all(
            format!(
                "{}\n{{\"v\":1,\"type\":\"replay_done\"}}\n",
                dev_hello(RUN_1)
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        ready.await.unwrap().unwrap();

        // Remove socket and cut connection -> multiple missing-socket retries should log ONCE.
        drop(listener);
        std::fs::remove_file(&socket).unwrap();
        drop(s1);
        tokio::time::sleep(Duration::from_millis(120)).await;

        // Rebind and send RUN_2 -> new run_id must be logged.
        let listener2 = UnixListener::bind(&socket).unwrap();
        let (mut s2, _) = listener2.accept().await.unwrap();
        s2.write_all(
            format!(
                "{}\n{{\"v\":1,\"type\":\"replay_done\"}}\n",
                dev_hello(RUN_2)
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        let mut rx = link.subscribe_status();
        tokio::time::timeout(Duration::from_secs(2), async {
            while rx.borrow_and_update().state != EngineLinkState::Live {
                rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
        drop(handle);
    }

    #[tokio::test]
    async fn replay_done_installs_sender_before_opening_books() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let listener = UnixListener::bind(&socket).unwrap();

        let hub = Hub::default();
        let access = Arc::new(AccessControl::new(HashMap::new()));
        let directory = Arc::new(Directory::new(
            hub.clone(),
            access,
            HashMap::from([("SIM-001".into(), "alice".into())]),
        ));
        let orders = Arc::new(OrderBook::new(hub.clone()));
        let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
        let positions = Arc::new(PositionBook::new(hub.clone()));
        let market = Arc::new(Market::new(hub));
        let link = EngineLink::detached();

        let timing = LinkTiming {
            connect_timeout: Duration::from_secs(5),
            hello_timeout: Duration::from_millis(500),
            retry_interval: Duration::from_millis(5),
            ping_interval: Duration::from_secs(60),
            idle_timeout: Duration::from_secs(60),
        };
        let (handle, ready) = spawn_owner(
            socket,
            EngineConfig::dev(),
            timing,
            Duration::from_secs(3),
            Arc::clone(&orders),
            Arc::clone(&external_orders),
            positions,
            market,
            Arc::clone(&directory),
            link.clone(),
        );

        let (mut s0, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        s0.write_all(
            format!(
                "{}\n{{\"v\":1,\"type\":\"replay_done\"}}\n",
                dev_hello(RUN_1)
            )
            .as_bytes(),
        )
        .await
        .unwrap();
        ready.await.unwrap().unwrap();
        drop(s0);

        let armed = Arc::new(AtomicBool::new(false));
        let stop_spinner = Arc::new(AtomicBool::new(false));
        let race_seen = Arc::new(AtomicBool::new(false));
        let spinner = {
            let armed = Arc::clone(&armed);
            let stop_spinner = Arc::clone(&stop_spinner);
            let race_seen = Arc::clone(&race_seen);
            let orders = Arc::clone(&orders);
            let link = link.clone();
            std::thread::spawn(move || {
                while !stop_spinner.load(Ordering::Relaxed) {
                    if armed.load(Ordering::Acquire) && orders.link_is_up() {
                        if !link.send_line("{\"v\":1,\"type\":\"ping\",\"nonce\":1}".into()) {
                            race_seen.store(true, Ordering::Release);
                        }
                        armed.store(false, Ordering::Release);
                    }
                    std::hint::spin_loop();
                }
            })
        };

        let mut status_rx = link.subscribe_status();
        for _ in 0..80 {
            let (mut s, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
                .await
                .unwrap()
                .unwrap();
            s.write_all(format!("{}\n", dev_hello(RUN_1)).as_bytes())
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while status_rx.borrow_and_update().state != EngineLinkState::Replaying {
                    status_rx.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert!(!orders.link_is_up());

            armed.store(true, Ordering::Release);
            s.write_all(b"{\"v\":1,\"type\":\"replay_done\"}\n")
                .await
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while status_rx.borrow_and_update().state != EngineLinkState::Live {
                    status_rx.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            armed.store(false, Ordering::Release);
            if race_seen.load(Ordering::Acquire) {
                break;
            }
            drop(s);
            tokio::time::timeout(Duration::from_secs(2), async {
                while status_rx.borrow_and_update().state != EngineLinkState::Lost {
                    status_rx.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
        }

        stop_spinner.store(true, Ordering::Release);
        spinner.join().unwrap();
        drop(handle);
        assert!(
            !race_seen.load(Ordering::Acquire),
            "orders book opened before link sender was installed at replay_done"
        );
    }

    #[test]
    fn check_peer_pid_accepts_external_and_matching_pid_and_refuses_unknown_or_foreign() {
        let external = EngineProcess::external();
        assert!(check_peer_pid(&external, None).is_ok());
        assert!(check_peer_pid(&external, Some(9999)).is_ok());

        let starting = EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(1234),
        };
        assert!(check_peer_pid(&starting, Some(1234)).is_ok());
        assert!(
            check_peer_pid(&starting, Some(9999))
                .unwrap_err()
                .contains("foreign")
        );
        assert!(
            check_peer_pid(&starting, None)
                .unwrap_err()
                .contains("unknown")
        );
        assert!(
            check_peer_pid(&starting, Some(-1))
                .unwrap_err()
                .contains("unknown")
        );

        let waiting = EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: Some(10),
            pid: None,
        };
        assert!(
            check_peer_pid(&waiting, Some(1234))
                .unwrap_err()
                .contains("foreign")
        );

        let stopped = EngineProcess {
            state: EngineProcessState::Stopped,
            cause: Some("stopped".into()),
            exits: Vec::new(),
            next_start_at: None,
            pid: None,
        };
        assert!(
            check_peer_pid(&stopped, Some(1234))
                .unwrap_err()
                .contains("foreign")
        );
    }

    #[tokio::test]
    async fn foreign_peer_is_logged_once_and_receives_no_bytes() {
        const MARKER: &str = "TICKBREW_FOREIGN_PEER_LOG_CHILD";
        if std::env::var_os(MARKER).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "link::tests::foreign_peer_is_logged_once_and_receives_no_bytes",
                    "--nocapture",
                ])
                .env(MARKER, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "stdout:\n{}\nstderr:\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let stderr = String::from_utf8(output.stderr).unwrap();
            let foreign_lines = stderr
                .lines()
                .filter(|l| l.contains("foreign engine on socket"))
                .count();
            assert_eq!(
                foreign_lines, 1,
                "foreign engine must be logged once:\n{stderr}"
            );
            return;
        }

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let listener = UnixListener::bind(&socket).unwrap();

        let hub = Hub::default();
        let access = Arc::new(AccessControl::new(HashMap::new()));
        let directory = Arc::new(Directory::new(
            hub.clone(),
            access,
            HashMap::from([("SIM-001".into(), "alice".into())]),
        ));
        let orders = Arc::new(OrderBook::new(hub.clone()));
        let external_orders = Arc::new(ExternalOrderBook::new(hub.clone()));
        let positions = Arc::new(PositionBook::new(hub.clone()));
        let market = Arc::new(Market::new(hub));
        let link = EngineLink::detached();
        let (_sup, control) = crate::engine_process::channel(EngineProcess {
            state: EngineProcessState::Starting,
            cause: None,
            exits: Vec::new(),
            next_start_at: None,
            pid: Some(std::process::id().wrapping_add(1).max(1)),
        });
        let timing = LinkTiming {
            connect_timeout: Duration::from_millis(180),
            hello_timeout: Duration::from_millis(100),
            retry_interval: Duration::from_millis(25),
            ping_interval: Duration::from_millis(50),
            idle_timeout: Duration::from_secs(60),
        };
        let (handle, ready) = spawn_owner_with_process(
            socket,
            EngineConfig::dev(),
            timing,
            Duration::from_secs(3),
            orders,
            external_orders,
            positions,
            market,
            directory,
            link,
            control.watch,
        );

        let total_bytes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bytes_bg = Arc::clone(&total_bytes);
        let accept_task = tokio::spawn(async move {
            loop {
                if let Ok((mut s, _)) = listener.accept().await {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf).await {
                        bytes_bg.fetch_add(n, std::sync::atomic::Ordering::SeqCst);
                    }
                }
            }
        });

        let err = ready.await.unwrap().unwrap_err();
        assert!(err.to_string().contains("foreign"), "{err}");
        accept_task.abort();
        let _ = accept_task.await;
        assert_eq!(
            total_bytes.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "foreign peer must receive zero bytes"
        );
        drop(handle);
    }
}
