//! The engine link: connect to the engine socket, read `hello`, ping, forward commands and map engine
//! messages. NautilusTrader (through the engine) is the only authority; a lost link makes orders `unknown`.

use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use tickbrew_proto::{
    AccountInfo, EngineMessage, GatewayMessage, InstrumentInfo, MAX_LINE_BYTES, PositionSide,
    decode_engine, encode_gateway,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::{Notify, mpsc},
};

use crate::{
    clx::ClxBook,
    directory::Directory,
    external_orders::ExternalOrderBook,
    market::Market,
    orders::{NewOrder, OrderBook, schedule_deadline},
    positions::PositionBook,
};

/// Timing of the link; the defaults match `docs/gateway-api-v1.md`.
#[derive(Debug, Clone, Copy)]
pub struct LinkTiming {
    /// How long to retry the socket while the engine starts.
    pub connect_timeout: Duration,
    /// Interval between `ping` messages.
    pub ping_interval: Duration,
    /// Silence (no engine line at all) after which the link is declared lost.
    pub idle_timeout: Duration,
}

impl Default for LinkTiming {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(180),
            ping_interval: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(10),
        }
    }
}

/// What `hello` told us.
#[derive(Debug, Clone)]
pub struct EngineInfo {
    pub run_id: String,
    pub accounts: Vec<AccountInfo>,
    pub instruments: Vec<InstrumentInfo>,
}

/// Write side of the link. It starts detached (no engine connected yet, or none whose `hello` matched the
/// configuration) and is attached by [`Handshake::run`].
#[derive(Clone, Default)]
pub struct EngineLink {
    tx: Arc<Mutex<Option<mpsc::UnboundedSender<String>>>>,
    clx: Arc<ClxBook>,
    settings: Arc<crate::settings::SettingsBook>,
}

impl EngineLink {
    /// A link with no engine behind it: every send fails.
    pub fn detached() -> Self {
        Self::default()
    }

    fn attach(&self, tx: mpsc::UnboundedSender<String>) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    }

    #[cfg(test)]
    pub(crate) fn attach_for_test(&self) -> mpsc::UnboundedReceiver<String> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.attach(tx);
        rx
    }

    pub(crate) fn clx(&self) -> &ClxBook {
        &self.clx
    }

    pub(crate) fn settings(&self) -> &crate::settings::SettingsBook {
        &self.settings
    }

    fn link_lost(&self) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.settings.link_lost();
        self.clx.link_lost();
    }

    /// Queues an already encoded command line for the engine. Never retried.
    pub fn send_line(&self, line: String) -> bool {
        self.tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|tx| tx.send(line).is_ok())
    }
}

enum Line {
    Text(String),
    Eof,
}

/// Reads one line of at most [`MAX_LINE_BYTES`] bytes.
async fn read_line<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> anyhow::Result<Line> {
    let mut buf = Vec::new();
    let n = reader
        .take(MAX_LINE_BYTES as u64 + 2)
        .read_until(b'\n', &mut buf)
        .await?;
    if n == 0 {
        return Ok(Line::Eof);
    }
    if buf.last() != Some(&b'\n') && n > MAX_LINE_BYTES {
        bail!("engine line exceeds {MAX_LINE_BYTES} bytes");
    }
    Ok(Line::Text(
        String::from_utf8(buf).context("engine line is not UTF-8")?,
    ))
}

/// After a failed write, the lines already received are still read; none for this long means none is left. It is
/// not zero so that bytes the socket holds but the runtime has not reported yet are not missed.
const DRAIN_QUIET: Duration = Duration::from_millis(20);
/// The longest the lines are read after a failed write, even if the engine keeps sending.
const DRAIN_LIMIT: Duration = Duration::from_secs(1);

/// The next engine line, or `None` when the link is lost: EOF, a read error, an oversized line, silence for
/// `idle`, or, once `write_failed` was notified (which sets `drain_until`), no further line at hand.
async fn next_line<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
    idle: Duration,
    write_failed: &Notify,
    drain_until: &mut Option<tokio::time::Instant>,
) -> Option<String> {
    use tokio::time::{Instant, timeout, timeout_at};
    // A read dropped half-way loses the bytes it took: it is only dropped when `None` follows.
    let read = read_line(reader);
    tokio::pin!(read);
    if drain_until.is_none() {
        tokio::select! {
            biased;
            () = write_failed.notified() => *drain_until = Some(Instant::now() + DRAIN_LIMIT),
            line = timeout(idle, &mut read) => return text(line.ok()?),
        }
    }
    let until = (*drain_until)?;
    let now = Instant::now();
    if now >= until {
        return None;
    }
    text(timeout_at(until.min(now + DRAIN_QUIET), read).await.ok()?)
}

fn text(line: anyhow::Result<Line>) -> Option<String> {
    match line {
        Ok(Line::Text(line)) => Some(line),
        Ok(Line::Eof) | Err(_) => None,
    }
}

async fn connect_socket(path: &Path, timeout: Duration) -> anyhow::Result<UnixStream> {
    let deadline = Instant::now() + timeout;
    loop {
        match UnixStream::connect(path).await {
            Ok(stream) => return Ok(stream),
            Err(e) if Instant::now() < deadline => {
                let _ = e;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => {
                return Err(e).with_context(|| {
                    format!("engine socket {} never became connectable", path.display())
                });
            }
        }
    }
}

/// A connected engine that has said `hello` but is not being served yet.
pub struct Handshake {
    reader: BufReader<OwnedReadHalf>,
    write_half: OwnedWriteHalf,
    pub info: EngineInfo,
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
            accounts,
            instruments,
            ..
        } => Some(EngineInfo {
            run_id: String::new(),
            accounts,
            instruments,
        }),
        _ => None,
    }
}

/// Connects (retrying while the engine starts) and reads `hello`.
pub async fn handshake(socket: &Path, timing: LinkTiming) -> anyhow::Result<Handshake> {
    let stream = connect_socket(socket, timing.connect_timeout).await?;
    let (read_half, write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let first = tokio::time::timeout(Duration::from_secs(30), read_line(&mut reader))
        .await
        .context("engine did not send hello")??;
    let Line::Text(text) = first else {
        bail!("engine closed the connection before hello");
    };
    let info = match decode_engine(&text) {
        Ok(EngineMessage::Hello {
            run_id,
            accounts,
            instruments,
            ..
        }) => EngineInfo {
            run_id,
            accounts,
            instruments,
        },
        Ok(EngineMessage::Error { code, message, .. }) => {
            bail!("engine refused the connection: {code:?}: {message}")
        }
        Ok(other) => bail!("expected hello, got {other:?}"),
        Err(err) => match hello_without_run_id(&text) {
            Some(info) => info,
            None => bail!("{err}"),
        },
    };
    Ok(Handshake {
        reader,
        write_half,
        info,
    })
}

/// Tells the position book which engine account goes by which canonical name, as the directory accepted it.
fn name_account(directory: &Directory, positions: &PositionBook, wire_id: &str) {
    if let Some(account) = directory.by_wire(wire_id) {
        positions.name_account(&account.key, &account.wire_id);
    }
}

impl Handshake {
    /// Announces the accounts of `hello` in `directory`, starts the link tasks and attaches them to `link`.
    /// Engine `account_update` and `account_balance` messages feed `directory`; `quote`, `command_received`,
    /// `order_event`, `position_event` and `error` messages are applied to `market`, `orders` and `positions`
    /// (the books file by the account's canonical name); when the connection ends every non-terminal order and
    /// every open position becomes `unknown`. The reader task alone declares that loss, once, after the last line
    /// it applied; a failed write only makes new commands be refused and tells the reader to finish. A market
    /// order a conversion creates gets the same `order_deadline` as a submit, counted from its creation.
    #[allow(clippy::too_many_arguments)]
    pub fn run(
        self,
        timing: LinkTiming,
        order_deadline: Duration,
        orders: Arc<OrderBook>,
        external_orders: Arc<ExternalOrderBook>,
        positions: Arc<PositionBook>,
        market: Arc<Market>,
        directory: Arc<Directory>,
        link: &EngineLink,
    ) {
        let Self {
            mut reader,
            mut write_half,
            info,
        } = self;
        directory.engine_connected();
        directory.announce_hello(&info.accounts, &info.instruments);
        for account in &info.accounts {
            name_account(&directory, &positions, &account.account);
        }
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        link.attach(tx.clone());
        orders.set_link_up();
        external_orders.begin_replay();

        let reader_link = link.clone();
        let write_failed = Arc::new(Notify::new());
        let report_failure = Arc::clone(&write_failed);
        let writer_orders = Arc::clone(&orders);
        let writer_external_orders = Arc::clone(&external_orders);
        let writer = tokio::spawn(async move {
            while let Some(line) = rx.recv().await {
                if write_half
                    .write_all(format!("{line}\n").as_bytes())
                    .await
                    .is_err()
                {
                    // The books first, so that no command is recorded that cannot be sent; then the queue,
                    // closed before the reader hears of it: from there every send reports the failure.
                    writer_orders.set_link_down();
                    writer_external_orders.set_link_down();
                    rx.close();
                    report_failure.notify_one();
                    return;
                }
            }
        });

        let pinger_tx = tx.clone();
        let pinger = tokio::spawn(async move {
            let mut nonce = 0u64;
            let mut tick = tokio::time::interval(timing.ping_interval);
            tick.tick().await;
            loop {
                tick.tick().await;
                nonce += 1;
                let Ok(line) = encode_gateway(&GatewayMessage::Ping { nonce }) else {
                    return;
                };
                if pinger_tx.send(line).is_err() {
                    return;
                }
            }
        });

        tokio::spawn(async move {
            let mut drain_until = None;
            loop {
                // A buffered burst never touches the socket, so tokio's cooperative budget would
                // not force this task off the current-thread runtime and watch sessions (and their
                // conflation timers) would starve. Spend one budget unit per line: the task yields
                // when the budget runs out, in order and without dropping or resending anything.
                tokio::task::coop::consume_budget().await;
                let next = next_line(
                    &mut reader,
                    timing.idle_timeout,
                    &write_failed,
                    &mut drain_until,
                );
                let Some(line) = next.await else {
                    break;
                };
                if line.trim().is_empty() {
                    continue;
                }
                // Decode the wire JSON once. Settings inspect the same value before typed routing,
                // so future setting keys and error codes survive without reparsing quote traffic.
                let Ok(mut value) = serde_json::from_str::<serde_json::Value>(&line) else {
                    continue;
                };
                if !value.is_object() || value["v"].as_u64() != Some(1) {
                    continue;
                }
                let is_settings_replay = value["type"].as_str() == Some("account_settings")
                    && value
                        .get("command_id")
                        .is_none_or(serde_json::Value::is_null);
                if reader_link
                    .settings()
                    .apply_value(&value, &directory, &positions)
                {
                    external_orders.note_other_message(is_settings_replay);
                    continue;
                }
                value.as_object_mut().expect("checked object").remove("v");
                match serde_json::from_value::<EngineMessage>(value) {
                    Ok(ref msg @ EngineMessage::ExternalOrder { ref account, .. }) => {
                        if let Some(known) = directory.by_wire(account) {
                            external_orders.apply_engine(&known.key, msg);
                        }
                    }
                    Ok(msg @ EngineMessage::Quote { .. }) => {
                        external_orders.note_other_message(false);
                        market.apply_engine(&msg, &directory);
                    }
                    Ok(EngineMessage::AccountUpdate {
                        account,
                        instruments,
                    }) => {
                        external_orders.note_other_message(true);
                        directory.announce(&account, &instruments);
                        name_account(&directory, &positions, &account.account);
                    }
                    Ok(EngineMessage::AccountBalance {
                        account,
                        currency,
                        balance,
                        ts_event,
                    }) => {
                        external_orders.note_other_message(true);
                        directory.set_balance(&account, &currency, &balance, ts_event);
                    }
                    Ok(EngineMessage::AccountLink {
                        account,
                        state,
                        connected,
                        ts_event,
                    }) => {
                        // Part of the replay, before the external orders, like the balance.
                        external_orders.note_other_message(true);
                        directory.set_link(&account, state, connected, ts_event);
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
                        external_orders.note_other_message(true);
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
                        external_orders.note_other_message(true);
                        if let EngineMessage::VirtualPosition { account, .. } = &mut msg
                            && let Some(known) = directory.by_wire(account)
                        {
                            *account = known.key;
                            positions.apply_virtual(&msg);
                        }
                    }
                    Ok(
                        msg @ (EngineMessage::NettingPlan { .. }
                        | EngineMessage::NettingStatus { .. }),
                    ) => {
                        external_orders.note_other_message(false);
                        orders.apply_engine(&msg);
                    }
                    Ok(
                        msg @ (EngineMessage::ClxPlan { .. } | EngineMessage::ClxSummary { .. }),
                    ) => {
                        external_orders.note_other_message(false);
                        reader_link.clx().apply_engine(&msg);
                    }
                    Ok(msg @ EngineMessage::OrderSnapshot { .. }) => {
                        external_orders.note_other_message(true);
                        if let EngineMessage::OrderSnapshot {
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
                        } = &msg
                        {
                            let reported = directory.by_wire(account).map(|account| {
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
                            });
                            orders.apply_engine_with_close(&msg, reported);
                        }
                    }
                    Ok(msg @ EngineMessage::OrderEvent { .. }) => {
                        external_orders.note_other_message(false);
                        if let EngineMessage::OrderEvent {
                            account,
                            command_id,
                            symbol,
                            closes_position,
                            custody,
                            ..
                        } = &msg
                        {
                            let close = closes_position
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
                                });
                            orders.apply_engine_with_close(&msg, close);
                        }
                    }
                    Ok(
                        msg @ (EngineMessage::CommandReceived { .. }
                        | EngineMessage::Conversion { .. }
                        | EngineMessage::Error { .. }),
                    ) => {
                        external_orders.note_other_message(false);
                        if reader_link.clx().apply_engine(&msg) {
                            continue;
                        }
                        if external_orders.apply_error(&msg) {
                            continue;
                        }
                        for id in orders.apply_engine(&msg) {
                            let orders = Arc::clone(&orders);
                            schedule_deadline(order_deadline, move || {
                                orders.deadline_expired(&id);
                            });
                        }
                    }
                    Ok(EngineMessage::ReplayDone | EngineMessage::CommandStatus { .. }) => {}
                    Ok(EngineMessage::Pong { .. }) => {
                        external_orders.note_other_message(false);
                    }
                    Ok(_) | Err(_) => {}
                }
            }
            // Both books refuse before either marks anything: no command is recorded in between.
            orders.set_link_down();
            external_orders.set_link_down();
            // The account link first: whoever sees a record turn `unknown` already reads the account as unknown.
            directory.links_lost();
            orders.link_lost();
            external_orders.link_lost();
            positions.link_lost();
            reader_link.link_lost();
            pinger.abort();
            writer.abort();
        });
    }
}
