//! Unix-socket NDJSON server (protocol v1): one client at a time, command log, idempotency, fault switch.

use std::{
    fs::OpenOptions,
    io::Write,
    os::unix::{
        fs::{FileTypeExt, MetadataExt, PermissionsExt},
        net::UnixStream as StdUnixStream,
    },
    path::Path,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use tickbrew_proto::{
    CommandState, EngineMessage, ErrorCode, GatewayMessage, MAX_LINE_BYTES, NettingLegStatus,
    OrderType, Side, config::EngineConfig, decode_gateway, encode_engine,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::mpsc,
    task::JoinSet,
};

use crate::{
    args::Fault,
    node::{
        self, AccountDef, CancelSpec, CloseOrigin, CloseSpec, CommandEntry, CommandKind, Commands,
        ModifySpec, NAUTILUS_VERSION, NodeCommand, OrderRecord, PanicSpec, SubmitSpec,
    },
};

/// Connection output state protected by `Shared.client`.
enum ClientSlot {
    None,
    /// Connected and sent `hello`, waiting for the replay barrier to pass through the node and forwarder.
    /// Live reports update `retained` only and are not sent to this client until the barrier completes.
    Waiting(mpsc::UnboundedSender<String>),
    /// Replay and `replay_done` have been queued; live reports are forwarded in order.
    Live(mpsc::UnboundedSender<String>),
}

/// Identity fields reported in `hello` once configured by `run`.
struct HelloIdentity {
    outlives: bool,
    started_at: u64,
    config_digest: String,
}

/// Device and inode of the Unix socket this engine bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SocketId {
    dev: u64,
    ino: u64,
}

/// State shared by every connection for the lifetime of the process.
pub struct Shared {
    config: EngineConfig,
    run_id: String,
    identity: OnceLock<HelloIdentity>,
    settings: Mutex<crate::settings::SettingsStore>,
    accounts: Vec<AccountDef>,
    node: mpsc::UnboundedSender<NodeCommand>,
    /// Idempotency table and order records (for the process lifetime).
    commands: Commands,
    command_log: Option<Mutex<std::fs::File>>,
    fault: Option<Fault>,
    fault_fired: AtomicBool,
    exit: mpsc::UnboundedSender<i32>,
    client: Mutex<ClientSlot>,
    /// The last account announcement and balance of every account, replayed to a connection that comes later.
    /// Lock order: `client`, then `retained`.
    retained: Mutex<Retained>,
    busy: AtomicBool,
    /// The host clock `expires_at` is compared with where the server is the last to check it (settings).
    clock: fn() -> u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RememberedKind {
    Queryable,
    Other,
}

#[derive(Debug, Clone)]
enum RefusalScope {
    Any,
    One(String),
    Many(Vec<String>),
}

impl RefusalScope {
    fn matches(&self, account: &str) -> bool {
        match self {
            Self::Any => true,
            Self::One(a) => a == account,
            Self::Many(list) => list.iter().any(|a| a == account),
        }
    }
}

#[derive(Debug, Clone)]
struct RememberedRefusal {
    scope: RefusalScope,
    kind: RememberedKind,
    code: ErrorCode,
    message: String,
}

#[derive(Debug, Clone)]
struct RememberedNettingStatus {
    command_id: String,
    account: String,
    legs: Vec<tickbrew_proto::NettingStatusLeg>,
    stopped: Option<String>,
    ts_event: u64,
}

#[derive(Debug, Default, Clone)]
struct RememberedCommand {
    /// Set once a command with this id started; later repeats or conflicts never overwrite it.
    started: bool,
    refusal: Option<RememberedRefusal>,
    /// Account of an accepted `set_account_settings` command (not tracked in `registry.commands`).
    settings_account: Option<String>,
    netting_plans: Vec<EngineMessage>,
    netting_status: Option<RememberedNettingStatus>,
    conversions: Vec<EngineMessage>,
}

/// What NautilusTrader and the adapters reported that a later connection must still learn: an account announced
/// after `hello`, and the last balance of each account. Keyed by account id, in first-seen order.
#[derive(Default)]
struct Retained {
    updates: Vec<(String, EngineMessage)>,
    balances: Vec<(String, EngineMessage)>,
    /// The last venue link state of each account that has a link.
    links: Vec<(String, EngineMessage)>,
    /// The last event of each position cycle (all accounts, simulated and cTrader), in first-seen order,
    /// indexed by `(account, position_id, ts_opened)` so updates stay O(1) while replay preserves order.
    positions: Vec<EngineMessage>,
    position_index: std::collections::HashMap<(String, String, u64), usize>,
    virtuals: Vec<((String, String, u64), EngineMessage)>,
    orders: Vec<(String, EngineMessage)>,
    external_orders: Vec<((String, String), EngineMessage)>,
    restart_denials: Vec<[EngineMessage; 2]>,
    settings: Vec<(String, EngineMessage)>,
    /// Process-lifetime facts per lower-case `command_id` for `query_command`.
    remembered: std::collections::HashMap<String, RememberedCommand>,
}

impl Retained {
    fn record_refusal(
        &mut self,
        command_id: &str,
        scope: RefusalScope,
        kind: RememberedKind,
        code: ErrorCode,
        message: &str,
    ) {
        let entry = self
            .remembered
            .entry(node::command_key(command_id))
            .or_default();
        if entry.started {
            return;
        }
        if kind == RememberedKind::Other
            && entry
                .refusal
                .as_ref()
                .is_some_and(|r| r.kind == RememberedKind::Queryable)
        {
            return;
        }
        entry.refusal = Some(RememberedRefusal {
            scope,
            kind,
            code,
            message: message.to_owned(),
        });
    }

    fn keep_remembered(&mut self, msg: &EngineMessage) {
        match msg {
            EngineMessage::CommandReceived {
                command_id,
                duplicate: false,
                ..
            }
            | EngineMessage::OrderEvent { command_id, .. }
            | EngineMessage::OrderSnapshot { command_id, .. } => {
                let entry = self
                    .remembered
                    .entry(node::command_key(command_id))
                    .or_default();
                entry.started = true;
                entry.refusal = None;
                entry.settings_account = None;
            }
            EngineMessage::AccountSettings {
                command_id: Some(command_id),
                account,
                ..
            } => {
                let entry = self
                    .remembered
                    .entry(node::command_key(command_id))
                    .or_default();
                if !entry.started {
                    entry.refusal = None;
                    entry.settings_account = Some(account.clone());
                }
            }
            EngineMessage::NettingPlan { command_id, .. } => {
                let entry = self
                    .remembered
                    .entry(node::command_key(command_id))
                    .or_default();
                entry.started = true;
                entry.refusal = None;
                entry.settings_account = None;
                if !entry.netting_plans.contains(msg) {
                    entry.netting_plans.push(msg.clone());
                }
            }
            EngineMessage::NettingStatus {
                command_id,
                account,
                legs,
                stopped,
                ts_event,
            } => {
                let entry = self
                    .remembered
                    .entry(node::command_key(command_id))
                    .or_default();
                entry.started = true;
                entry.refusal = None;
                entry.settings_account = None;
                let status = entry
                    .netting_status
                    .get_or_insert_with(|| RememberedNettingStatus {
                        command_id: command_id.clone(),
                        account: account.clone(),
                        legs: Vec::new(),
                        stopped: None,
                        ts_event: *ts_event,
                    });
                status.ts_event = *ts_event;
                for leg in legs {
                    match status
                        .legs
                        .iter_mut()
                        .find(|l| l.client_order_id == leg.client_order_id)
                    {
                        Some(existing) => existing.status = leg.status,
                        None => status.legs.push(leg.clone()),
                    }
                }
                if stopped.is_some() {
                    status.stopped = stopped.clone();
                }
            }
            EngineMessage::Conversion {
                order_command_id,
                stage,
                ..
            } => {
                let entry = self
                    .remembered
                    .entry(node::command_key(order_command_id))
                    .or_default();
                entry.started = true;
                entry.refusal = None;
                entry.settings_account = None;
                match entry.conversions.iter_mut().find(|existing| {
                    matches!(existing, EngineMessage::Conversion { stage: s, .. } if s == stage)
                }) {
                    Some(existing) => *existing = msg.clone(),
                    None => entry.conversions.push(msg.clone()),
                }
            }
            _ => {}
        }
    }

    fn keep(&mut self, msg: &EngineMessage) {
        self.keep_remembered(msg);
        if let EngineMessage::ExternalOrder {
            account,
            order_id,
            state,
            ..
        } = msg
        {
            let key = (account.clone(), order_id.clone());
            self.external_orders.retain(|(k, _)| k != &key);
            if *state == tickbrew_proto::ExternalOrderState::Working {
                self.external_orders.push((key, msg.clone()));
            }
            return;
        }
        if let EngineMessage::VirtualPosition {
            account,
            virtual_id,
            ts_opened,
            ..
        } = msg
        {
            let key = (account.clone(), virtual_id.clone(), *ts_opened);
            match self.virtuals.iter_mut().find(|(k, _)| *k == key) {
                Some(entry) => entry.1 = msg.clone(),
                None => self.virtuals.push((key, msg.clone())),
            }
            return;
        }
        if matches!(msg, EngineMessage::PositionEvent { .. }) {
            self.keep_position(msg);
            return;
        }
        if let EngineMessage::AccountSettings {
            account, settings, ..
        } = msg
            && settings.position_mode == tickbrew_proto::settings::PositionMode::Raw
        {
            self.virtuals.retain(|((a, _, _), m)| {
                a != account
                    || matches!(
                        m,
                        EngineMessage::VirtualPosition {
                            state: tickbrew_proto::VirtualState::Closed,
                            ..
                        }
                    )
            });
            for message in &mut self.positions {
                if let EngineMessage::PositionEvent {
                    account: a,
                    position_id,
                    virtual_id,
                    ts_opened,
                    ts_closed,
                    ..
                } = message
                    && a == account
                {
                    let retained_closed = self.virtuals.iter().any(|((va, _, _), cycle)| {
                        va == account && matches!(cycle, EngineMessage::VirtualPosition {
                            virtual_id: id, position_ids, ts_opened: start, ts_closed: Some(end), state: tickbrew_proto::VirtualState::Closed, ..
                        } if Some(id) == virtual_id.as_ref() && position_ids.contains(position_id)
                            && *ts_opened >= *start && ts_closed.is_some_and(|closed| closed <= *end))
                    });
                    if !retained_closed {
                        *virtual_id = None;
                    }
                }
            }
        }
        if let EngineMessage::OrderSnapshot {
            client_order_id,
            status,
            ..
        } = msg
        {
            self.orders.retain(|(id, _)| id != client_order_id);
            if !matches!(
                status,
                tickbrew_proto::OrderStatus::Filled
                    | tickbrew_proto::OrderStatus::Canceled
                    | tickbrew_proto::OrderStatus::Denied
                    | tickbrew_proto::OrderStatus::Rejected
                    | tickbrew_proto::OrderStatus::Expired
            ) {
                self.orders.push((client_order_id.clone(), msg.clone()));
            }
            return;
        }
        let (list, id) = match msg {
            EngineMessage::AccountUpdate { account, .. } => {
                (&mut self.updates, account.account.clone())
            }
            EngineMessage::AccountBalance { account, .. } => (&mut self.balances, account.clone()),
            EngineMessage::AccountLink { account, .. } => (&mut self.links, account.clone()),
            EngineMessage::AccountSettings { account, .. } => (&mut self.settings, account.clone()),
            _ => return,
        };
        let mut retained = msg.clone();
        if let EngineMessage::AccountSettings { command_id, .. } = &mut retained {
            *command_id = None;
        }
        match list.iter_mut().find(|(k, _)| *k == id) {
            Some(entry) => entry.1 = retained,
            None => list.push((id, retained)),
        }
    }

    fn keep_position(&mut self, msg: &EngineMessage) {
        let EngineMessage::PositionEvent {
            account,
            position_id,
            ts_opened,
            ..
        } = msg
        else {
            return;
        };
        let key = (account.clone(), position_id.clone(), *ts_opened);
        if let Some(&idx) = self.position_index.get(&key) {
            self.positions[idx] = msg.clone();
        } else {
            let idx = self.positions.len();
            self.positions.push(msg.clone());
            self.position_index.insert(key, idx);
        }
    }

    fn replay(&self) -> impl Iterator<Item = &EngineMessage> {
        self.updates
            .iter()
            .chain(&self.balances)
            .chain(&self.links)
            .map(|(_, m)| m)
            .chain(self.positions.iter())
            .chain(self.virtuals.iter().map(|(_, m)| m))
            .chain(self.settings.iter().map(|(_, m)| m))
            .chain(self.orders.iter().map(|(_, m)| m))
            .chain(self.external_orders.iter().map(|(_, m)| m))
            .chain(self.restart_denials.iter().flatten())
    }
}

/// Opens `--command-log` for appending, creating it if absent.
pub fn open_command_log(path: &Path) -> std::io::Result<std::fs::File> {
    OpenOptions::new().create(true).append(true).open(path)
}

impl Shared {
    pub fn new(
        config: EngineConfig,
        node: mpsc::UnboundedSender<NodeCommand>,
        commands: Commands,
        command_log: Option<&Path>,
        fault: Option<Fault>,
        exit: mpsc::UnboundedSender<i32>,
    ) -> std::io::Result<Arc<Self>> {
        let command_log = command_log.map(open_command_log).transpose()?;
        Ok(Self::with_command_log(
            config,
            node,
            commands,
            command_log,
            fault,
            exit,
        ))
    }

    pub(crate) fn with_command_log(
        config: EngineConfig,
        node: mpsc::UnboundedSender<NodeCommand>,
        commands: Commands,
        command_log: Option<std::fs::File>,
        fault: Option<Fault>,
        exit: mpsc::UnboundedSender<i32>,
    ) -> Arc<Self> {
        let command_log = command_log.map(Mutex::new);
        let settings = crate::settings::SettingsStore::load(
            None,
            node::account_defs(&config).into_iter().map(|a| a.name),
        )
        .expect("in-memory defaults");
        let mut retained = Retained::default();
        for msg in settings.messages() {
            retained.keep(&msg);
        }
        Arc::new(Self {
            run_id: nautilus_core::UUID4::new().to_string(),
            identity: OnceLock::new(),
            settings: Mutex::new(settings),
            accounts: node::account_defs(&config),
            config,
            node,
            commands,
            command_log,
            fault,
            fault_fired: AtomicBool::new(false),
            exit,
            client: Mutex::new(ClientSlot::None),
            retained: Mutex::new(retained),
            busy: AtomicBool::new(false),
            clock: tickbrew_proto::host_clock_ns,
        })
    }

    /// Installs settings loaded before the node started, before binding the server.
    pub(crate) fn install_settings(&self, settings: crate::settings::SettingsStore) {
        let mut current = self.settings.lock().unwrap();
        let mut retained = self.retained.lock().unwrap();
        for msg in settings.messages() {
            retained.keep(&msg);
        }
        *current = settings;
    }

    /// Sets the `hello` identity fields once, before accepting connections.
    pub(crate) fn set_identity(&self, outlives: bool, started_at: u64, config_digest: String) {
        let _ = self.identity.set(HelloIdentity {
            outlives,
            started_at,
            config_digest,
        });
    }

    pub(crate) fn run_id(&self) -> &str {
        &self.run_id
    }

    /// Records a refusal of a command that never started. Does not overwrite a command that already started.
    fn record_refusal(
        &self,
        command_id: &str,
        scope: RefusalScope,
        kind: RememberedKind,
        code: ErrorCode,
        message: &str,
    ) {
        self.retained
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_refusal(command_id, scope, kind, code, message);
    }

    /// Forwards a node event (report, refusal, replay barrier or query answer) to the connected client, if any.
    /// Account announcements, balances and remembered command state are kept even when no client is connected.
    pub(crate) fn forward_report(&self, event: impl Into<node::NodeEvent>) {
        match event.into() {
            node::NodeEvent::Report(mut report) => {
                if matches!(report.message, EngineMessage::ReplayDone) {
                    if let Some(reply) = report.acknowledgement.take() {
                        let mut client = self.client.lock().unwrap();
                        if !reply.is_closed() && matches!(*client, ClientSlot::Waiting(_)) {
                            let ClientSlot::Waiting(tx) =
                                std::mem::replace(&mut *client, ClientSlot::None)
                            else {
                                unreachable!();
                            };
                            let retained = self.retained.lock().unwrap_or_else(|e| e.into_inner());
                            for msg in retained.replay() {
                                if let Ok(line) = encode_engine(msg) {
                                    let _ = tx.send(line);
                                }
                            }
                            if let Ok(line) = encode_engine(&EngineMessage::ReplayDone) {
                                let _ = tx.send(line);
                            }
                            *client = ClientSlot::Live(tx);
                        }
                        drop(client);
                        let _ = reply.send(());
                    }
                    return;
                }
                self.forward(&*report);
                if let Some(reply) = report.acknowledgement.take() {
                    let _ = reply.send(());
                }
            }
            node::NodeEvent::Refusal { message, meta } => {
                let client = self.client.lock().unwrap();
                {
                    let mut retained = self.retained.lock().unwrap_or_else(|e| e.into_inner());
                    if let EngineMessage::Error {
                        command_id: Some(ref id),
                        code,
                        message: ref text,
                    } = *message
                    {
                        let kind = match meta.kind {
                            CommandKind::Submit | CommandKind::ClosePosition => {
                                RememberedKind::Queryable
                            }
                            _ => RememberedKind::Other,
                        };
                        retained.record_refusal(
                            id,
                            RefusalScope::Many(meta.accounts),
                            kind,
                            code,
                            text,
                        );
                    }
                }
                if let ClientSlot::Live(tx) = &*client
                    && let Ok(line) = encode_engine(&message)
                {
                    let _ = tx.send(line);
                }
            }
            node::NodeEvent::Query(answer) => {
                self.answer_query(*answer);
            }
        }
    }

    /// Combines node-side query facts with remembered server state and sends the whole answer atomically
    /// under `self.client` so no live line can interleave between its parts.
    fn answer_query(&self, answer: node::QueryAnswer) {
        let client = self.client.lock().unwrap();
        let ClientSlot::Live(tx) = &*client else {
            return;
        };
        let lines = {
            let retained = self.retained.lock().unwrap_or_else(|e| e.into_inner());
            build_query_lines(&retained, answer)
        };
        for msg in lines {
            if let Ok(line) = encode_engine(&msg) {
                let _ = tx.send(line);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn test_query_lines(&self, answer: node::QueryAnswer) -> Vec<EngineMessage> {
        let retained = self.retained.lock().unwrap_or_else(|e| e.into_inner());
        build_query_lines(&retained, answer)
    }

    pub fn forward(&self, report: &impl node::ReportView) {
        let (msg, snapshot) = report.parts();
        let client = self.client.lock().unwrap();
        let live = match &*client {
            ClientSlot::Live(tx) => Some(tx),
            ClientSlot::None | ClientSlot::Waiting(_) => None,
        };
        {
            let mut retained = self.retained.lock().unwrap_or_else(|e| e.into_inner());
            if live.is_none()
                && let EngineMessage::OrderEvent {
                    client_order_id,
                    event: tickbrew_proto::OrderEventKind::Denied,
                    reason: Some(reason),
                    ..
                } = msg
                && reason == "stopped: restart"
                && let Some((_, before)) =
                    retained.orders.iter().find(|(id, _)| id == client_order_id)
            {
                let pair = [before.clone(), msg.clone()];
                retained.restart_denials.push(pair);
            }
            retained.keep(msg);
            if let Some(snapshot) = snapshot {
                retained.keep(snapshot);
            }
        }
        if !matches!(
            msg,
            EngineMessage::OrderSnapshot { .. } | EngineMessage::ReplayDone
        ) && let Some(tx) = live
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

    /// The instrument `symbol` of `account` as its grid is checked: a simulated account trades the configured
    /// instruments; a cTrader account trades what its venue announced in its `account_update`.
    fn instrument(
        &self,
        account: &AccountDef,
        symbol: &str,
    ) -> Option<tickbrew_proto::InstrumentInfo> {
        if !account.ctrader {
            return self.config.instrument(symbol).map(|i| i.info());
        }
        let retained = self.retained.lock().unwrap_or_else(|e| e.into_inner());
        retained.updates.iter().find_map(|(id, msg)| match msg {
            EngineMessage::AccountUpdate { instruments, .. } if *id == account.name => {
                instruments.iter().find(|i| i.symbol == symbol).cloned()
            }
            _ => None,
        })
    }

    fn registry(&self) -> std::sync::MutexGuard<'_, node::Registry> {
        self.commands.lock().unwrap_or_else(|e| e.into_inner())
    }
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

/// The fail-fast part of [`bind`]: a live engine or a file that is not a socket at `path` is an error, a stale
/// socket is removed. Nothing is bound, so the check can run before the node starts and [`bind`] after it is
/// ready.
///
/// The socket's parent directory must exist, as [`bind`] needs it: a missing one is the same `NotFound` error.
pub fn check_free(path: &Path) -> std::io::Result<()> {
    let parent = socket_parent(path);
    if !std::fs::metadata(&parent)?.is_dir() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotADirectory,
            format!("{} is not a directory", parent.display()),
        ));
    }
    clear_stale_socket(path)
}

fn socket_parent(path: &Path) -> std::path::PathBuf {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => std::path::PathBuf::from("."),
    }
}

/// Binds the socket with mode 0600 and no permission window: it is created inside a fresh 0700 directory
/// next to the target, chmod'ed, then published with a hard link. Unlike a rename, the link fails with
/// `AlreadyExists` when something appeared at the target concurrently, so nothing is ever replaced silently.
/// A stale socket is removed first; anything else refuses.
pub fn bind(path: &Path) -> std::io::Result<UnixListener> {
    bind_with_id(path).map(|(listener, _)| listener)
}

/// Like [`bind`], also returning the device and inode captured from the newly bound socket before it is linked.
pub fn bind_with_id(path: &Path) -> std::io::Result<(UnixListener, SocketId)> {
    use std::os::unix::fs::DirBuilderExt;
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);

    clear_stale_socket(path)?;
    let parent = socket_parent(path);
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
        let meta = std::fs::symlink_metadata(&tmp_socket)?;
        let id = SocketId {
            dev: meta.dev(),
            ino: meta.ino(),
        };
        std::fs::hard_link(&tmp_socket, path)?;
        Ok((listener, id))
    })();
    let _ = std::fs::remove_file(&tmp_socket);
    let _ = std::fs::remove_dir(&tmp_dir);
    result
}

/// Removes `path` only if it still refers to the same device and inode as `id`.
pub fn remove_if_same(path: &Path, id: SocketId) {
    if let Ok(meta) = std::fs::symlink_metadata(path)
        && meta.dev() == id.dev
        && meta.ino() == id.ino
    {
        let _ = std::fs::remove_file(path);
    }
}

fn hello(shared: &Shared) -> EngineMessage {
    let (outlives, started_at, config_digest) = match shared.identity.get() {
        Some(id) => (
            id.outlives.then_some(true),
            Some(id.started_at),
            Some(id.config_digest.clone()),
        ),
        None => (None, None, None),
    };
    EngineMessage::Hello {
        engine: "tickbrew-engine".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        nautilus: NAUTILUS_VERSION.into(),
        run_id: shared.run_id.clone(),
        accounts: shared.config.account_infos(),
        instruments: shared.config.instrument_infos(),
        outlives,
        started_at,
        config_digest,
    }
}

/// Releases the single-client slot when a connection ends, even if its task panics or is aborted.
/// After the fault switch fired the slot is never released: the process is about to exit.
struct ConnectionGuard(Arc<Shared>);

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        *self.0.client.lock().unwrap_or_else(|e| e.into_inner()) = ClientSlot::None;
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
            let closing = converse(stream, &guard.0).await;
            // Freed before the client can see the end of its connection, which waits for what is queued to be
            // read: nothing more is read from it or addressed to it.
            drop(guard);
            if let Some(closing) = closing {
                closing.finish().await;
            }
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

/// A conversation that is over on a connection that is still open.
struct Closing {
    queue: mpsc::UnboundedSender<String>,
    writer: AbortOnDrop,
}

impl Closing {
    /// Lets the writer send what is queued and shut the socket down; it is aborted if this is dropped.
    async fn finish(self) {
        drop(self.queue);
        let mut writer = self.writer;
        let _ = (&mut writer.0).await;
    }
}

/// One client from start to end, without the single-client slot, for tests.
#[cfg(test)]
async fn handle_connection(stream: UnixStream, shared: &Arc<Shared>) {
    if let Some(closing) = converse(stream, shared).await {
        closing.finish().await;
    }
}

/// Serves one client until no more is to be read from it. `None` when the fault switch fired.
async fn converse(stream: UnixStream, shared: &Arc<Shared>) -> Option<Closing> {
    let (mut read_half, mut write_half) = stream.into_split();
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

    // `hello` is queued at once, before waiting on the barrier.
    if let Ok(line) = encode_engine(&hello(shared)) {
        let _ = tx.send(line);
    }

    // Pass a mark through the node command queue and output forwarder before taking the replay and
    // registering the client for live lines. Bytes sent by the client meanwhile are buffered without loss
    // and processed after `replay_done`.
    *shared.client.lock().unwrap() = ClientSlot::Waiting(tx.clone());
    let (reply, mut barrier_rx) = tokio::sync::oneshot::channel();
    if shared
        .node
        .send(NodeCommand::ReplayBarrier { reply })
        .is_err()
    {
        *shared.client.lock().unwrap() = ClientSlot::None;
        return Some(Closing { queue: tx, writer });
    }

    let mut pre_read = Vec::new();
    let mut read_buf = [0u8; 4096];
    let mut read_eof = false;
    let mut abort_connection = false;
    loop {
        tokio::select! {
            biased;
            res = &mut barrier_rx => {
                if res.is_err() {
                    abort_connection = true;
                }
                break;
            }
            read = read_half.read(&mut read_buf), if !read_eof && pre_read.len() <= MAX_LINE_BYTES => {
                match read {
                    Ok(0) | Err(_) => {
                        if pre_read.is_empty() {
                            abort_connection = true;
                            break;
                        }
                        read_eof = true;
                    }
                    Ok(n) => pre_read.extend_from_slice(&read_buf[..n]),
                }
            }
        }
    }
    if abort_connection {
        *shared.client.lock().unwrap() = ClientSlot::None;
        return Some(Closing { queue: tx, writer });
    }

    let send = |msg: &EngineMessage| {
        let _guard = shared.client.lock().unwrap();
        if let Ok(line) = encode_engine(msg) {
            let _ = tx.send(line);
        }
    };
    let tail = read_half.take(if read_eof { 0 } else { u64::MAX });
    let mut reader = BufReader::new(std::io::Cursor::new(pre_read).chain(tail));
    loop {
        // A buffered burst never touches the socket, so tokio's cooperative budget would not force
        // this task off the current-thread runtime. Spend one budget unit per line: the task yields
        // when the budget runs out, in order and without dropping or resending anything.
        tokio::task::coop::consume_budget().await;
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
                record_decode_refusal(shared, &line, &e);
                send(&e.to_message());
                if e.closes_connection() {
                    break;
                }
            }
            Ok(GatewayMessage::Ping { nonce }) => send(&EngineMessage::Pong { nonce }),
            Ok(GatewayMessage::QueryCommand {
                command_id,
                account,
            }) => {
                shared.log_command(&line);
                if shared
                    .node
                    .send(NodeCommand::QueryCommand {
                        command_id,
                        account,
                    })
                    .is_err()
                {
                    break;
                }
            }
            Ok(msg @ GatewayMessage::SetAccountSettings { .. }) => {
                if !handle_settings(shared, &line, msg, &send).await {
                    break;
                }
            }
            Ok(
                msg @ (GatewayMessage::SubmitOrder { .. }
                | GatewayMessage::CancelOrder { .. }
                | GatewayMessage::CancelExternalOrder { .. }
                | GatewayMessage::ModifyOrder { .. }
                | GatewayMessage::ClosePosition { .. }
                | GatewayMessage::KeepSide { .. }
                | GatewayMessage::PanicClose { .. }),
            ) => {
                if !handle_command(shared, &line, msg, &send) {
                    return None; // fault: the process is exiting, no further answers
                }
            }
        }
    }
    *shared.client.lock().unwrap() = ClientSlot::None;
    Some(Closing { queue: tx, writer })
}

/// Assembles the ordered wire lines answering a `query_command`:
/// `netting_plan` -> `conversion` -> `order_snapshot` -> `netting_status` -> `command_status`.
fn build_query_lines(retained: &Retained, answer: node::QueryAnswer) -> Vec<EngineMessage> {
    if answer.other_account {
        return vec![EngineMessage::CommandStatus {
            command_id: answer.command_id,
            account: answer.account,
            state: CommandState::NotReceived,
            code: None,
            message: None,
        }];
    }
    if answer.wrong_kind {
        return vec![EngineMessage::Error {
            command_id: Some(answer.command_id),
            code: ErrorCode::InvalidState,
            message: "query_command applies only to submit_order, close_position and keep_side"
                .into(),
        }];
    }

    let key = node::command_key(&answer.command_id);
    let entry = (!answer.is_market_query)
        .then(|| retained.remembered.get(&key))
        .flatten();
    let plans: Vec<EngineMessage> = entry
        .map(|e| {
            e.netting_plans
                .iter()
                .filter(|m| {
                    matches!(m, EngineMessage::NettingPlan { account, .. } if account == &answer.account)
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let conversions: Vec<EngineMessage> = entry
        .map(|e| {
            e.conversions
                .iter()
                .filter(|m| {
                    matches!(m, EngineMessage::Conversion { account, .. } if account == &answer.account)
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();

    let has_command_data = !answer.snapshots.is_empty()
        || answer.in_progress
        || answer.reserved_for_account
        || !plans.is_empty()
        || !conversions.is_empty();

    if has_command_data {
        let mut lines = Vec::new();
        // 1. netting_plan lines
        let plan_leg_order: Vec<String> = plans
            .iter()
            .flat_map(|p| match p {
                EngineMessage::NettingPlan { legs, .. } => legs
                    .iter()
                    .map(|l| l.client_order_id.clone())
                    .collect::<Vec<_>>(),
                _ => Vec::new(),
            })
            .collect();
        let has_plans = !plans.is_empty();
        lines.extend(plans);
        // 2. conversion lines of a stop
        lines.extend(conversions);
        // 3. order_snapshot lines (ordered by plan leg order when a plan exists)
        let mut snapshots = answer.snapshots;
        if !plan_leg_order.is_empty() {
            snapshots.sort_by_key(|m| match m {
                EngineMessage::OrderSnapshot {
                    client_order_id, ..
                } => plan_leg_order
                    .iter()
                    .position(|id| id == client_order_id)
                    .unwrap_or(usize::MAX),
                _ => usize::MAX,
            });
        }
        let has_snapshots = !snapshots.is_empty();
        lines.extend(snapshots);
        // 4. netting_status when a leg is unknown or was not sent, or the plan stopped
        const RESTART_INCOMPLETE_STOP: &str = "engine restarted before every leg was sent";
        let restart_incomplete = !has_plans && answer.missing_plan_legs;
        let mut emitted_status = false;
        if let Some(status) = entry
            .and_then(|e| e.netting_status.as_ref())
            .filter(|s| s.account == answer.account)
        {
            let legs: Vec<tickbrew_proto::NettingStatusLeg> = status
                .legs
                .iter()
                .filter(|leg| {
                    leg.status == NettingLegStatus::NotSent
                        || !answer
                            .closed_orders
                            .iter()
                            .any(|closed| closed == &leg.client_order_id)
                })
                .cloned()
                .collect();
            let stopped = status
                .stopped
                .clone()
                .or_else(|| restart_incomplete.then(|| RESTART_INCOMPLETE_STOP.into()));
            if !legs.is_empty() || stopped.is_some() {
                lines.push(EngineMessage::NettingStatus {
                    command_id: status.command_id.clone(),
                    account: status.account.clone(),
                    legs,
                    stopped,
                    ts_event: status.ts_event,
                });
                emitted_status = true;
            }
        }
        if !emitted_status && restart_incomplete {
            lines.push(EngineMessage::NettingStatus {
                command_id: answer.command_id.clone(),
                account: answer.account.clone(),
                legs: Vec::new(),
                stopped: Some(RESTART_INCOMPLETE_STOP.into()),
                ts_event: answer.last_ts_event,
            });
        }
        // 5. command_status
        let state = if answer.in_progress
            || (answer.reserved_for_account && !has_snapshots && lines.is_empty())
        {
            CommandState::InProgress
        } else {
            CommandState::Done
        };
        lines.push(EngineMessage::CommandStatus {
            command_id: answer.command_id,
            account: answer.account,
            state,
            code: None,
            message: None,
        });
        return lines;
    }

    if let Some(settings_acc) = entry.and_then(|e| e.settings_account.as_deref()) {
        return if settings_acc == answer.account {
            vec![EngineMessage::Error {
                command_id: Some(answer.command_id),
                code: ErrorCode::InvalidState,
                message: "query_command applies only to submit_order, close_position and keep_side"
                    .into(),
            }]
        } else {
            vec![EngineMessage::CommandStatus {
                command_id: answer.command_id,
                account: answer.account,
                state: CommandState::NotReceived,
                code: None,
                message: None,
            }]
        };
    }

    if let Some(refusal) = entry.and_then(|e| e.refusal.as_ref()) {
        if !refusal.scope.matches(&answer.account) {
            return vec![EngineMessage::CommandStatus {
                command_id: answer.command_id,
                account: answer.account,
                state: CommandState::NotReceived,
                code: None,
                message: None,
            }];
        }
        return match refusal.kind {
            RememberedKind::Other => vec![EngineMessage::Error {
                command_id: Some(answer.command_id),
                code: ErrorCode::InvalidState,
                message: "query_command applies only to submit_order, close_position and keep_side"
                    .into(),
            }],
            RememberedKind::Queryable => vec![EngineMessage::CommandStatus {
                command_id: answer.command_id,
                account: answer.account,
                state: CommandState::Refused,
                code: Some(refusal.code),
                message: Some(refusal.message.clone()),
            }],
        };
    }

    vec![EngineMessage::CommandStatus {
        command_id: answer.command_id,
        account: answer.account,
        state: CommandState::NotReceived,
        code: None,
        message: None,
    }]
}

/// Records a decode-level refusal of a non-query command when its `command_id` is not already reserved.
fn record_decode_refusal(shared: &Arc<Shared>, line: &str, err: &tickbrew_proto::DecodeError) {
    let Some(ref id) = err.command_id else {
        return;
    };
    let obj = serde_json::from_str::<serde_json::Value>(line)
        .ok()
        .and_then(|v| match v {
            serde_json::Value::Object(map) => Some(map),
            _ => None,
        });
    let ty = obj
        .as_ref()
        .and_then(|m| m.get("type"))
        .and_then(serde_json::Value::as_str);
    if ty == Some("query_command") {
        return;
    }
    if shared
        .registry()
        .commands
        .contains_key(&node::command_key(id))
    {
        return;
    }
    let kind = match ty {
        Some("submit_order" | "close_position" | "keep_side") => RememberedKind::Queryable,
        _ => RememberedKind::Other,
    };
    let scope = match ty {
        Some("panic_close") => obj
            .as_ref()
            .and_then(|m| m.get("accounts"))
            .and_then(serde_json::Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .filter(|v| !v.is_empty())
            .map_or(RefusalScope::Any, RefusalScope::Many),
        _ => obj
            .as_ref()
            .and_then(|m| m.get("account"))
            .and_then(serde_json::Value::as_str)
            .filter(|a| !a.is_empty())
            .map_or(RefusalScope::Any, |a| RefusalScope::One(a.to_owned())),
    };
    shared.record_refusal(id, scope, kind, err.code, &err.message);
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
        stop_in_market,
        custody,
        expires_at,
    } = msg
    else {
        return true;
    };
    if !admit(shared, raw) {
        return false;
    }
    let error = |code, message: String| {
        shared.record_refusal(
            &command_id,
            RefusalScope::One(account.clone()),
            RememberedKind::Queryable,
            code,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    let key = node::command_key(&command_id);
    if repeat_before_target(
        shared,
        &key,
        CommandKind::Submit,
        &command_id,
        &account,
        &command_id,
        send,
    ) {
        return true;
    }
    let Some(account_def) = shared.accounts.iter().find(|a| a.name == account).cloned() else {
        error(
            ErrorCode::UnknownAccount,
            format!("account {account} is not configured"),
        );
        return true;
    };
    let Some(instrument) = shared.instrument(&account_def, &symbol) else {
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

    let client_order_id = {
        let mut registry = shared.registry();
        // Recheck atomically with reservation: a command could have claimed the id during validation.
        let target = registry.locate(&command_id, &account).unwrap_or_default();
        if answer_repeat(
            &registry,
            &key,
            CommandKind::Submit,
            &target,
            &command_id,
            send,
        ) {
            return true;
        }
        let client_order_id = registry.next_client_order_id();
        registry.commands.insert(
            key.clone(),
            CommandEntry {
                kind: CommandKind::Submit,
                client_order_id: client_order_id.clone(),
            },
        );
        registry.orders.insert(
            client_order_id.clone(),
            OrderRecord {
                account: account_def.name.clone(),
                symbol: symbol.clone(),
                order_type,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: None,
                close_origin: CloseOrigin::Client,
                command_id: command_id.clone(),
            },
        );
        client_order_id
    };
    let spec = SubmitSpec {
        command_id: command_id.clone(),
        client_order_id: client_order_id.clone(),
        account: account_def,
        symbol,
        side,
        order_type,
        quantity,
        price,
        trigger_price,
        stop_in_market,
        custody,
        expires_at,
        commands: Arc::clone(&shared.commands),
    };
    if shared.node.send(NodeCommand::Submit(spec)).is_err() {
        let mut registry = shared.registry();
        registry.commands.remove(&key);
        registry.orders.remove(&client_order_id);
        drop(registry);
        error(
            ErrorCode::InvalidValue,
            "the NautilusTrader node is not running".into(),
        );
    }
    true
}

/// Logs a command before dispatch. `false` when the fault switch fired: only the first command is logged, the
/// process is about to exit and nothing is answered or accepted any more.
fn admit(shared: &Arc<Shared>, raw: &str) -> bool {
    if shared.fault == Some(Fault::ExitAfterReceive) {
        if shared.fault_fired.swap(true, Ordering::SeqCst) {
            return false;
        }
        shared.log_command(raw);
        let _ = shared.exit.send(70);
        return false;
    }
    shared.log_command(raw);
    true
}

/// Handles a decoded order command. Returns `false` when the fault switch fired.
fn handle_command(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    match msg {
        GatewayMessage::SubmitOrder { .. } => handle_submit(shared, raw, msg, send),
        GatewayMessage::CancelExternalOrder { .. } => {
            handle_external_cancel(shared, raw, msg, send)
        }
        GatewayMessage::CancelOrder { .. } => handle_cancel(shared, raw, msg, send),
        GatewayMessage::ModifyOrder { .. } => handle_modify(shared, raw, msg, send),
        GatewayMessage::ClosePosition { .. } | GatewayMessage::KeepSide { .. } => {
            handle_close_position(shared, raw, msg, send)
        }
        GatewayMessage::PanicClose { .. } => handle_panic_close(shared, raw, msg, send),
        GatewayMessage::SetAccountSettings { .. } => {
            unreachable!("settings use the asynchronous path")
        }
        GatewayMessage::QueryCommand { .. } | GatewayMessage::Ping { .. } => true,
    }
}

/// The connection awaits both phases so its next command cannot overtake the committed settings.
async fn handle_settings(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &(dyn Fn(&EngineMessage) + Sync),
) -> bool {
    if !admit(shared, raw) {
        return false;
    }
    let GatewayMessage::SetAccountSettings {
        command_id,
        account,
        settings,
        expires_at,
    } = msg
    else {
        unreachable!()
    };
    let prepared = shared.settings.lock().unwrap().prepare(&account, &settings);
    let record_settings_refusal = |code, message: &str| {
        if !shared
            .registry()
            .commands
            .contains_key(&node::command_key(&command_id))
        {
            shared.record_refusal(
                &command_id,
                RefusalScope::One(account.clone()),
                RememberedKind::Other,
                code,
                message,
            );
        }
    };
    let candidate = match prepared {
        Ok(candidate) => candidate,
        Err((code, message)) => {
            record_settings_refusal(code, &message);
            send(&EngineMessage::Error {
                command_id: Some(command_id),
                code,
                message,
            });
            return true;
        }
    };
    let (reply, received) = tokio::sync::oneshot::channel();
    if shared
        .node
        .send(NodeCommand::PrepareSettings {
            account: account.clone(),
            candidate,
            reply,
        })
        .is_err()
    {
        return false;
    }
    match received.await {
        Ok(Ok(())) => {}
        Ok(Err((code, message))) => {
            record_settings_refusal(code, &message);
            send(&EngineMessage::Error {
                command_id: Some(command_id),
                code,
                message,
            });
            return true;
        }
        Err(_) => return false,
    }
    // The save is the first effect of the command, so this is where it can still expire: after the wait in the
    // node's queue and for the node's answer. A refusal here discards the node's candidate like a failed save.
    let saved = {
        let mut settings = shared.settings.lock().unwrap();
        if expires_at.is_some_and(|at| (shared.clock)() > at) {
            Err((ErrorCode::Expired, node::EXPIRED.to_owned()))
        } else {
            settings.save_and_apply(&account, candidate)
        }
    };
    let (reply, received) = tokio::sync::oneshot::channel();
    match saved {
        Ok(mut message) => {
            if let EngineMessage::AccountSettings { command_id: id, .. } = &mut message {
                *id = Some(command_id);
            }
            if shared
                .node
                .send(NodeCommand::FinishSettings {
                    committed: Some(message),
                    reply,
                })
                .is_err()
            {
                return false;
            }
        }
        Err((code, message)) => {
            if shared
                .node
                .send(NodeCommand::FinishSettings {
                    committed: None,
                    reply,
                })
                .is_err()
            {
                return false;
            }
            if received.await.is_err() {
                return false;
            }
            record_settings_refusal(code, &message);
            send(&EngineMessage::Error {
                command_id: Some(command_id),
                code,
                message,
            });
            return true;
        }
    }
    received.await.is_ok()
}

/// A price of a modify rewritten to the instrument's precision, as NautilusTrader sees it.
fn modify_price(
    instrument: &tickbrew_proto::InstrumentInfo,
    value: &Option<String>,
) -> Result<Option<nautilus_model::types::Price>, ()> {
    value
        .as_deref()
        .map(|p| {
            instrument
                .normalize_price(p)
                .ok_or(())
                .and_then(|p| node::parse_price(&p).map_err(|_| ()))
        })
        .transpose()
}

/// A reused `command_id` is settled before any target or order-type refusal: the same kind on the same order
/// is a duplicate; any other kind or target is `invalid_value`. Returns `true` when `key` was already used.
fn repeat_before_target(
    shared: &Arc<Shared>,
    key: &str,
    kind: CommandKind,
    order_command_id: &str,
    account: &str,
    command_id: &str,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let registry = shared.registry();
    if let Some(owner) = registry
        .netting_commands
        .get(&node::command_key(order_command_id))
    {
        if owner == account && kind != CommandKind::Submit && !registry.commands.contains_key(key) {
            let message =
                "cancel_order and modify_order cannot change a released netting intent".to_owned();
            shared.record_refusal(
                command_id,
                RefusalScope::One(account.to_owned()),
                RememberedKind::Other,
                ErrorCode::InvalidState,
                &message,
            );
            send(&EngineMessage::Error {
                command_id: Some(command_id.to_owned()),
                code: ErrorCode::InvalidState,
                message,
            });
            return true;
        }
        if owner != account && registry.commands.contains_key(key) {
            return answer_repeat(&registry, key, kind, "different account", command_id, send);
        }
    }
    // A reservation made before planning still targets the first leg after the command
    // stops naming an order. Preserve that target for an in-flight repeat.
    if let Some(existing) = registry.commands.get(key)
        && let Some(order) = registry.orders.get(&existing.client_order_id)
        && order.account == account
        && node::command_key(&order.command_id) == node::command_key(order_command_id)
    {
        return answer_repeat(
            &registry,
            key,
            kind,
            &existing.client_order_id,
            command_id,
            send,
        );
    }
    // An order that is not this account's (or not known) never matches the recorded target.
    let target = registry
        .locate(order_command_id, account)
        .unwrap_or_default();
    answer_repeat(&registry, key, kind, &target, command_id, send)
}

/// Answers an idempotent repeat of an order command, or refuses a `command_id` used for something else.
/// Returns `true` when `key` was already used (and answered).
fn answer_repeat(
    registry: &node::Registry,
    key: &str,
    kind: CommandKind,
    client_order_id: &str,
    command_id: &str,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let Some(existing) = registry.commands.get(key) else {
        return false;
    };
    if existing.kind == kind && existing.client_order_id == client_order_id {
        send(&EngineMessage::CommandReceived {
            command_id: command_id.to_owned(),
            client_order_id: client_order_id.to_owned(),
            duplicate: true,
        });
    } else {
        send(&EngineMessage::Error {
            command_id: Some(command_id.to_owned()),
            code: ErrorCode::InvalidValue,
            message: "command_id is already used by another command or order".into(),
        });
    }
    true
}

/// Reserves `command_id` as the order's command in flight, or answers why it cannot be: a closed order or a
/// command of the same kind already in flight is `invalid_state`. Atomic with the idempotency check.
#[allow(clippy::too_many_arguments)]
fn reserve(
    shared: &Arc<Shared>,
    registry: &mut node::Registry,
    key: &str,
    kind: CommandKind,
    account: &str,
    client_order_id: &str,
    command_id: &str,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let state_error = |message: String| {
        shared.record_refusal(
            command_id,
            RefusalScope::One(account.to_owned()),
            RememberedKind::Other,
            ErrorCode::InvalidState,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.to_owned()),
            code: ErrorCode::InvalidState,
            message,
        });
    };
    let Some(record) = registry.orders.get_mut(client_order_id) else {
        let message = format!("order {client_order_id} is not known");
        shared.record_refusal(
            command_id,
            RefusalScope::One(account.to_owned()),
            RememberedKind::Other,
            ErrorCode::UnknownOrder,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.to_owned()),
            code: ErrorCode::UnknownOrder,
            message,
        });
        return false;
    };
    if record.closed {
        state_error(format!("order {client_order_id} is closed"));
        return false;
    }
    if record.converting {
        state_error(node::converting_message(client_order_id));
        return false;
    }
    let (slot, name) = match kind {
        CommandKind::Cancel => (&mut record.cancel, "cancel"),
        _ => (&mut record.modify, "modify"),
    };
    if slot.is_some() {
        state_error(format!(
            "a {name} of order {client_order_id} is already in flight"
        ));
        return false;
    }
    *slot = Some(command_id.to_owned());
    registry.commands.insert(
        key.to_owned(),
        CommandEntry {
            kind,
            client_order_id: client_order_id.to_owned(),
        },
    );
    true
}

/// Takes a reservation back when the node thread cannot be reached.
fn release(shared: &Arc<Shared>, key: &str, kind: CommandKind, client_order_id: &str, id: &str) {
    let mut registry = shared.registry();
    registry.commands.remove(key);
    if let Some(record) = registry.orders.get_mut(client_order_id) {
        let slot = match kind {
            CommandKind::Cancel => &mut record.cancel,
            _ => &mut record.modify,
        };
        if slot.as_deref() == Some(id) {
            *slot = None;
        }
    }
}

fn handle_external_cancel(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let GatewayMessage::CancelExternalOrder {
        command_id,
        account,
        order_id,
    } = msg
    else {
        return true;
    };
    if !admit(shared, raw) {
        return false;
    }
    let error = |code, message: String| {
        shared.record_refusal(
            &command_id,
            RefusalScope::One(account.clone()),
            RememberedKind::Other,
            code,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        })
    };
    let key = node::command_key(&command_id);
    // Include the account in the identity; ids from different accounts are different targets.
    let target = serde_json::to_string(&(&account, &order_id)).expect("string tuple");
    let account_def = {
        let mut r = shared.registry();
        if answer_repeat(
            &r,
            &key,
            CommandKind::CancelExternal,
            &target,
            &command_id,
            &|message| {
                let mut message = message.clone();
                if let EngineMessage::CommandReceived {
                    client_order_id, ..
                } = &mut message
                {
                    *client_order_id = order_id.clone();
                }
                send(&message);
            },
        ) {
            return true;
        }
        let Some(account_def) = shared.accounts.iter().find(|a| a.name == account).cloned() else {
            error(
                ErrorCode::UnknownAccount,
                format!("account {account} is not configured"),
            );
            return true;
        };
        r.commands.insert(
            key.clone(),
            CommandEntry {
                kind: CommandKind::CancelExternal,
                client_order_id: target,
            },
        );
        account_def
    };
    if shared
        .node
        .send(NodeCommand::CancelExternal(CancelSpec {
            command_id: command_id.clone(),
            client_order_id: order_id,
            account: account_def,
            commands: shared.commands.clone(),
        }))
        .is_err()
    {
        shared.registry().commands.remove(&key);
        error(
            ErrorCode::InvalidValue,
            "the NautilusTrader node is not running".into(),
        );
    }
    true
}

/// Handles a decoded `cancel_order`. Returns `false` when the fault switch fired.
///
/// Everything the protocol can decide without NautilusTrader is decided here: the account, the order, a
/// repeated `command_id`, a closed order and a cancel already in flight. `command_received` for a new command
/// is sent by the node thread right before it hands the command to NautilusTrader, or it sends `error`.
fn handle_cancel(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let GatewayMessage::CancelOrder {
        command_id,
        account,
        order_command_id,
    } = msg
    else {
        return true;
    };
    if !admit(shared, raw) {
        return false;
    }
    let error = |code, message: String| {
        shared.record_refusal(
            &command_id,
            RefusalScope::One(account.clone()),
            RememberedKind::Other,
            code,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    let key = node::command_key(&command_id);
    let Some(account_def) = shared.accounts.iter().find(|a| a.name == account).cloned() else {
        let message = format!("account {account} is not configured");
        if !shared.registry().commands.contains_key(&key) {
            shared.record_refusal(
                &command_id,
                RefusalScope::One(account.clone()),
                RememberedKind::Other,
                ErrorCode::UnknownAccount,
                &message,
            );
        }
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code: ErrorCode::UnknownAccount,
            message,
        });
        return true;
    };
    if repeat_before_target(
        shared,
        &key,
        CommandKind::Cancel,
        &order_command_id,
        &account,
        &command_id,
        send,
    ) {
        return true;
    }
    let client_order_id = {
        let mut registry = shared.registry();
        let Some(client_order_id) = registry.locate(&order_command_id, &account) else {
            error(
                ErrorCode::UnknownOrder,
                format!("account {account} has no order {order_command_id}"),
            );
            return true;
        };
        if answer_repeat(
            &registry,
            &key,
            CommandKind::Cancel,
            &client_order_id,
            &command_id,
            send,
        ) || !reserve(
            shared,
            &mut registry,
            &key,
            CommandKind::Cancel,
            &account,
            &client_order_id,
            &command_id,
            send,
        ) {
            return true;
        }
        client_order_id
    };
    let spec = CancelSpec {
        command_id: command_id.clone(),
        client_order_id: client_order_id.clone(),
        account: account_def,
        commands: Arc::clone(&shared.commands),
    };
    if shared.node.send(NodeCommand::Cancel(spec)).is_err() {
        release(
            shared,
            &key,
            CommandKind::Cancel,
            &client_order_id,
            &command_id,
        );
        error(
            ErrorCode::InvalidValue,
            "the NautilusTrader node is not running".into(),
        );
    }
    true
}

/// Handles a decoded `close_position`. Returns `false` when the fault switch fired.
///
/// The server decides what it can without NautilusTrader: the account, a repeated `command_id` and a close of
/// the position already in flight. The position itself lives in NautilusTrader's cache, so the node thread
/// answers `unknown_position`, `invalid_state` (closed) and `not_owned`, or `command_received` right before it
/// hands the closing order over.
fn handle_close_position(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let (command_id, account, position_id, keep, expires_at) = match msg {
        GatewayMessage::ClosePosition {
            command_id,
            account,
            position_id,
            expires_at,
        } => (command_id, account, position_id, None, expires_at),
        GatewayMessage::KeepSide {
            command_id,
            account,
            virtual_id,
            side,
            expires_at,
        } => (command_id, account, virtual_id, Some(side), expires_at),
        _ => return true,
    };
    if !admit(shared, raw) {
        return false;
    }
    let error = |code, message: String| {
        shared.record_refusal(
            &command_id,
            RefusalScope::One(account.clone()),
            RememberedKind::Queryable,
            code,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    // Membership is decided on the node, including when a member already has a close in flight.
    let netting = shared
        .settings
        .lock()
        .unwrap()
        .get(&account)
        .is_some_and(|s| s.position_mode == tickbrew_proto::settings::PositionMode::Netting);
    let key = node::command_key(&command_id);
    let (client_order_id, account_def) = {
        let mut registry = shared.registry();
        if let Some(existing) = registry.commands.get(&key) {
            let closes_here = match registry.close_keys.get(&key) {
                Some(identity) => identity == &(account.clone(), position_id.clone(), keep),
                // Phase 1 closes restored from the cache retain their real target in the order record.
                None => {
                    keep.is_none()
                        && registry
                            .orders
                            .get(&existing.client_order_id)
                            .is_some_and(|o| {
                                o.account == account
                                    && o.closes_position.as_deref() == Some(position_id.as_str())
                            })
                }
            };
            if existing.kind == CommandKind::ClosePosition && closes_here {
                send(&EngineMessage::CommandReceived {
                    command_id: command_id.clone(),
                    client_order_id: if keep.is_some()
                        || (netting && position_id.starts_with("virtual-"))
                    {
                        String::new()
                    } else {
                        existing.client_order_id.clone()
                    },
                    duplicate: true,
                });
            } else {
                send(&EngineMessage::Error {
                    command_id: Some(command_id.clone()),
                    code: ErrorCode::InvalidValue,
                    message: "command_id is already used by another command".into(),
                });
            }
            return true;
        }
        let Some(account_def) = shared.accounts.iter().find(|a| a.name == account).cloned() else {
            error(
                ErrorCode::UnknownAccount,
                format!("account {account} is not configured"),
            );
            return true;
        };
        if !netting
            && keep.is_none()
            && !position_id.starts_with("virtual-")
            && registry.orders.values().any(|o| {
                !o.closed
                    && o.account == account_def.name
                    && o.closes_position.as_deref() == Some(position_id.as_str())
            })
        {
            error(
                ErrorCode::InvalidState,
                format!("a close of position {position_id} is already in flight"),
            );
            return true;
        }
        let client_order_id = registry.next_client_order_id();
        registry.commands.insert(
            key.clone(),
            CommandEntry {
                kind: CommandKind::ClosePosition,
                client_order_id: client_order_id.clone(),
            },
        );
        registry
            .close_keys
            .insert(key.clone(), (account.clone(), position_id.clone(), keep));
        // The symbol is the position's; the node thread fills it in once it has found the position.
        registry.orders.insert(
            client_order_id.clone(),
            OrderRecord {
                account: account_def.name.clone(),
                symbol: String::new(),
                order_type: OrderType::Market,
                closed: false,
                cancel: None,
                modify: None,
                converting: false,
                closes_position: (!netting
                    && keep.is_none()
                    && !position_id.starts_with("virtual-"))
                .then(|| position_id.clone()),
                close_origin: CloseOrigin::Client,
                command_id: command_id.clone(),
            },
        );
        (client_order_id, account_def)
    };
    let spec = CloseSpec {
        command_id: command_id.clone(),
        client_order_id: client_order_id.clone(),
        account: account_def,
        position_id,
        expires_at,
        commands: Arc::clone(&shared.commands),
    };
    let command = NodeCommand::ClosePosition(spec);
    if shared.node.send(command).is_err() {
        let mut registry = shared.registry();
        registry.commands.remove(&key);
        registry.close_keys.remove(&key);
        registry.orders.remove(&client_order_id);
        drop(registry);
        error(
            ErrorCode::InvalidValue,
            "the NautilusTrader node is not running".into(),
        );
    }
    true
}

/// Handles a decoded `panic_close`. Returns `false` when the fault switch fired.
///
/// The server decides what it can without NautilusTrader: every listed account is configured, and a repeated
/// `command_id` (a duplicate for the same accounts, `invalid_value` for anything else). The node thread finds the
/// working orders and the open positions in NautilusTrader's cache and runs the two phases; it answers
/// `command_received` and the plan once it has them.
fn handle_panic_close(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let GatewayMessage::PanicClose {
        command_id,
        accounts,
        expires_at,
    } = msg
    else {
        return true;
    };
    if !admit(shared, raw) {
        return false;
    }
    let error = |code, message: String| {
        shared.record_refusal(
            &command_id,
            RefusalScope::Many(accounts.clone()),
            RememberedKind::Other,
            code,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    let key = node::command_key(&command_id);
    let mut defs = Vec::with_capacity(accounts.len());
    {
        let mut registry = shared.registry();
        if let Some(existing) = registry.commands.get(&key) {
            let mut listed = accounts.clone();
            listed.sort();
            let same = existing.kind == CommandKind::PanicClose
                && registry.clx_accounts.get(&key) == Some(&listed);
            if same {
                send(&EngineMessage::CommandReceived {
                    command_id: command_id.clone(),
                    client_order_id: String::new(),
                    duplicate: true,
                });
            } else {
                send(&EngineMessage::Error {
                    command_id: Some(command_id.clone()),
                    code: ErrorCode::InvalidValue,
                    message: "command_id is already used by another command".into(),
                });
            }
            return true;
        }
        for account in &accounts {
            let Some(def) = shared.accounts.iter().find(|a| a.name == *account) else {
                error(
                    ErrorCode::UnknownAccount,
                    format!("account {account} is not configured"),
                );
                return true;
            };
            defs.push(def.clone());
        }
        registry.commands.insert(
            key.clone(),
            CommandEntry {
                kind: CommandKind::PanicClose,
                client_order_id: String::new(),
            },
        );
        let mut listed = accounts.clone();
        listed.sort();
        registry.clx_accounts.insert(key.clone(), listed);
    }
    let spec = PanicSpec {
        command_id: command_id.clone(),
        accounts: defs,
        expires_at,
        commands: Arc::clone(&shared.commands),
    };
    if shared.node.send(NodeCommand::PanicClose(spec)).is_err() {
        let mut registry = shared.registry();
        registry.commands.remove(&key);
        registry.clx_accounts.remove(&key);
        drop(registry);
        error(
            ErrorCode::InvalidValue,
            "the NautilusTrader node is not running".into(),
        );
    }
    true
}

/// Handles a decoded `modify_order`; see [`handle_cancel`]. A market order cannot be modified
/// (`invalid_state`); the values must suit the order's type and the instrument (`invalid_value`).
fn handle_modify(
    shared: &Arc<Shared>,
    raw: &str,
    msg: GatewayMessage,
    send: &dyn Fn(&EngineMessage),
) -> bool {
    let GatewayMessage::ModifyOrder {
        command_id,
        account,
        order_command_id,
        quantity,
        price,
        trigger_price,
        stop_in_market,
        expires_at,
    } = msg
    else {
        return true;
    };
    if !admit(shared, raw) {
        return false;
    }
    let error = |code, message: String| {
        shared.record_refusal(
            &command_id,
            RefusalScope::One(account.clone()),
            RememberedKind::Other,
            code,
            &message,
        );
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code,
            message,
        });
    };
    let key = node::command_key(&command_id);
    let Some(account_def) = shared.accounts.iter().find(|a| a.name == account).cloned() else {
        let message = format!("account {account} is not configured");
        if !shared.registry().commands.contains_key(&key) {
            shared.record_refusal(
                &command_id,
                RefusalScope::One(account.clone()),
                RememberedKind::Other,
                ErrorCode::UnknownAccount,
                &message,
            );
        }
        send(&EngineMessage::Error {
            command_id: Some(command_id.clone()),
            code: ErrorCode::UnknownAccount,
            message,
        });
        return true;
    };
    if repeat_before_target(
        shared,
        &key,
        CommandKind::Modify,
        &order_command_id,
        &account,
        &command_id,
        send,
    ) {
        return true;
    }
    let (client_order_id, order_type, symbol) = {
        let registry = shared.registry();
        let Some(client_order_id) = registry.locate(&order_command_id, &account) else {
            error(
                ErrorCode::UnknownOrder,
                format!("account {account} has no order {order_command_id}"),
            );
            return true;
        };
        let record = &registry.orders[&client_order_id];
        (client_order_id, record.order_type, record.symbol.clone())
    };
    if order_type == tickbrew_proto::OrderType::Market {
        error(
            ErrorCode::InvalidState,
            "a market order cannot be modified".into(),
        );
        return true;
    }
    let Some(instrument) = shared.instrument(&account_def, &symbol) else {
        error(
            ErrorCode::UnknownSymbol,
            format!("symbol {symbol} is not configured"),
        );
        return true;
    };
    let instrument = &instrument;
    if let Err(message) = instrument.check_modify(
        order_type,
        quantity.as_deref(),
        price.as_deref(),
        trigger_price.as_deref(),
    ) {
        error(ErrorCode::InvalidValue, message);
        return true;
    }
    let (Ok(price), Ok(trigger_price), Ok(quantity)) = (
        modify_price(instrument, &price),
        modify_price(instrument, &trigger_price),
        quantity
            .as_deref()
            .map(|q| {
                instrument
                    .normalize_quantity(q)
                    .ok_or(())
                    .and_then(|q| node::parse_quantity(&q).map_err(|_| ()))
            })
            .transpose(),
    ) else {
        error(
            ErrorCode::InvalidValue,
            "price, trigger_price or quantity cannot be represented".into(),
        );
        return true;
    };
    {
        let mut registry = shared.registry();
        if answer_repeat(
            &registry,
            &key,
            CommandKind::Modify,
            &client_order_id,
            &command_id,
            send,
        ) || !reserve(
            shared,
            &mut registry,
            &key,
            CommandKind::Modify,
            &account,
            &client_order_id,
            &command_id,
            send,
        ) {
            return true;
        }
    }
    let spec = ModifySpec {
        command_id: command_id.clone(),
        client_order_id: client_order_id.clone(),
        account: account_def,
        quantity,
        price,
        trigger_price,
        stop_in_market,
        expires_at,
        commands: Arc::clone(&shared.commands),
    };
    if shared.node.send(NodeCommand::Modify(spec)).is_err() {
        release(
            shared,
            &key,
            CommandKind::Modify,
            &client_order_id,
            &command_id,
        );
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
            r#"{{"v":1,"type":"submit_order","command_id":"{id}","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"limit","quantity":"1","price":"99.75","stop_in_market":"reject"}}"#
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
            Commands::default(),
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

    const ORDER: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0f";
    const CLIENT_ORDER: &str = "O-1";

    fn shared_with_open_order() -> (Arc<Shared>, mpsc::UnboundedReceiver<NodeCommand>) {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        {
            let mut registry = shared.registry();
            registry.commands.insert(
                node::command_key(ORDER),
                CommandEntry {
                    kind: CommandKind::Submit,
                    client_order_id: CLIENT_ORDER.into(),
                },
            );
            registry.orders.insert(
                CLIENT_ORDER.into(),
                OrderRecord {
                    account: "SIM-001".into(),
                    symbol: "SYN".into(),
                    order_type: tickbrew_proto::OrderType::Limit,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: None,
                    close_origin: CloseOrigin::Client,
                    command_id: ORDER.into(),
                },
            );
        }
        (shared, node_rx)
    }

    /// Runs `msg` through the command handler and returns the answers.
    fn answers(shared: &Arc<Shared>, msg: &tickbrew_proto::GatewayMessage) -> Vec<EngineMessage> {
        let raw = tickbrew_proto::encode_gateway(msg).unwrap();
        let replies = std::cell::RefCell::new(Vec::new());
        let send = |m: &EngineMessage| replies.borrow_mut().push(m.clone());
        assert!(handle_command(
            shared,
            &raw,
            decode_gateway(&raw).unwrap(),
            &send
        ));
        replies.into_inner()
    }

    #[test]
    fn node_registry_writes_after_startup_are_visible_without_attach() {
        let commands = Commands::default();
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Arc::clone(&commands),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        {
            let mut r = commands.lock().unwrap();
            r.seed_sequence(41);
            r.commands.insert(
                node::command_key(ORDER),
                CommandEntry {
                    kind: CommandKind::Submit,
                    client_order_id: CLIENT_ORDER.into(),
                },
            );
            r.orders.insert(
                CLIENT_ORDER.into(),
                OrderRecord {
                    account: "SIM-001".into(),
                    symbol: "SYN".into(),
                    order_type: OrderType::Limit,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: None,
                    close_origin: CloseOrigin::Client,
                    command_id: ORDER.into(),
                },
            );
        }
        let replies = answers(&shared, &decode_gateway(&line(ORDER)).unwrap());
        assert!(
            matches!(&replies[..], [EngineMessage::CommandReceived { duplicate: true, client_order_id, .. }] if client_order_id == CLIENT_ORDER)
        );
        assert!(node_rx.try_recv().is_err());
        let replies = answers(
            &shared,
            &GatewayMessage::CancelOrder {
                command_id: ORDER.into(),
                account: "SIM-001".into(),
                order_command_id: ORDER.into(),
            },
        );
        assert_eq!(code_of(&replies), [ErrorCode::InvalidValue]);
        let mut config = EngineConfig::dev();
        let mut second = config.accounts[0].clone();
        second.id = "SIM-002".into();
        config.accounts.push(second);
        let (tx, _) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let other = Shared::new(config, tx, Arc::clone(&commands), None, None, exit).unwrap();
        let mut value: serde_json::Value = serde_json::from_str(&line(ORDER)).unwrap();
        value["account"] = "SIM-002".into();
        let replies = answers(&other, &decode_gateway(&value.to_string()).unwrap());
        assert_eq!(code_of(&replies), [ErrorCode::InvalidValue]);
        let replies = answers(&shared, &decode_gateway(&line(ID1)).unwrap());
        assert!(replies.is_empty(), "the node acknowledges a fresh submit");
        let NodeCommand::Submit(spec) = node_rx.try_recv().unwrap() else {
            panic!("submit dispatched");
        };
        assert_eq!(spec.client_order_id.split('-').nth(2), Some("000042"));
        assert!(node_rx.try_recv().is_err());
    }

    #[test]
    fn a_restored_close_refuses_a_second_close_of_its_position() {
        let (shared, mut node_rx) = shared_with_open_order();
        let snapshot = tickbrew_proto::decode_engine(r#"{"v":1,"type":"order_snapshot","command_id":"restored-close","account":"SIM-001","symbol":"SYN","client_order_id":"O-restored","venue_order_id":null,"side":"sell","order_type":"market","quantity":"1","price":null,"trigger_price":null,"status":"submitted","filled_qty":"0","avg_px":null,"custody":"venue","stop_in_market":null,"reduce_only":true,"closes_position":"P-1","ts_event":1,"ts_init":2}"#).unwrap();
        shared.forward(&snapshot);
        {
            let mut r = shared.registry();
            r.orders.insert(
                "O-restored".into(),
                OrderRecord {
                    account: "SIM-001".into(),
                    symbol: "SYN".into(),
                    order_type: OrderType::Market,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: Some("P-1".into()),
                    close_origin: CloseOrigin::Client,
                    command_id: "restored-close".into(),
                },
            );
        }
        let replies = answers(
            &shared,
            &GatewayMessage::ClosePosition {
                expires_at: None,
                command_id: ID1.into(),
                account: "SIM-001".into(),
                position_id: "P-1".into(),
            },
        );
        assert_eq!(code_of(&replies), [ErrorCode::InvalidState]);
        assert!(
            matches!(&replies[0], EngineMessage::Error { command_id: Some(id), message, .. } if id == ID1 && message.contains("P-1"))
        );
        assert!(
            node_rx.try_recv().is_err(),
            "no second close was dispatched"
        );
    }

    #[test]
    fn virtual_repeat_before_planning_has_no_primary_order_id() {
        for keep in [None, Some(tickbrew_proto::PositionSide::Long)] {
            let (shared, mut node_rx) = shared_with_open_order();
            let mut settings = shared.settings.lock().unwrap().get("SIM-001").unwrap();
            settings.position_mode = tickbrew_proto::settings::PositionMode::Netting;
            shared
                .settings
                .lock()
                .unwrap()
                .save_and_apply("SIM-001", settings)
                .unwrap();
            let msg = if let Some(side) = keep {
                GatewayMessage::KeepSide {
                    expires_at: None,
                    command_id: ID1.into(),
                    account: "SIM-001".into(),
                    virtual_id: "virtual-SYN".into(),
                    side,
                }
            } else {
                GatewayMessage::ClosePosition {
                    expires_at: None,
                    command_id: ID1.into(),
                    account: "SIM-001".into(),
                    position_id: "virtual-SYN".into(),
                }
            };
            assert!(answers(&shared, &msg).is_empty());
            assert!(matches!(
                node_rx.try_recv().unwrap(),
                NodeCommand::ClosePosition(_)
            ));
            let reply = answers(&shared, &msg);
            assert!(
                matches!(&reply[..], [EngineMessage::CommandReceived { duplicate: true, client_order_id, .. }] if client_order_id.is_empty()),
                "{reply:?}"
            );
            assert!(node_rx.try_recv().is_err());
        }
    }

    #[test]
    fn member_close_with_an_open_close_reaches_the_node() {
        let (shared, mut node_rx) = shared_with_open_order();
        let mut settings = shared.settings.lock().unwrap().get("SIM-001").unwrap();
        settings.position_mode = tickbrew_proto::settings::PositionMode::Netting;
        shared
            .settings
            .lock()
            .unwrap()
            .save_and_apply("SIM-001", settings)
            .unwrap();
        shared
            .registry()
            .orders
            .values_mut()
            .next()
            .unwrap()
            .closes_position = Some("P-1".into());
        assert!(
            answers(
                &shared,
                &GatewayMessage::ClosePosition {
                    expires_at: None,
                    command_id: ID1.into(),
                    account: "SIM-001".into(),
                    position_id: "P-1".into()
                }
            )
            .is_empty()
        );
        let NodeCommand::ClosePosition(spec) = node_rx.try_recv().unwrap() else {
            panic!("close");
        };
        assert!(
            shared.registry().orders[&spec.client_order_id]
                .closes_position
                .is_none()
        );
    }
    #[test]
    fn refused_close_reservations_never_claim_a_position() {
        for netting in [false, true] {
            let (shared, mut node_rx) = shared_with_open_order();
            if netting {
                let mut settings = shared.settings.lock().unwrap().get("SIM-001").unwrap();
                settings.position_mode = tickbrew_proto::settings::PositionMode::Netting;
                shared
                    .settings
                    .lock()
                    .unwrap()
                    .save_and_apply("SIM-001", settings)
                    .unwrap();
            }
            let keep = GatewayMessage::KeepSide {
                expires_at: None,
                command_id: ID1.into(),
                account: "SIM-001".into(),
                virtual_id: "P-1".into(),
                side: tickbrew_proto::PositionSide::Long,
            };
            assert!(answers(&shared, &keep).is_empty());
            let NodeCommand::ClosePosition(spec) = node_rx.try_recv().unwrap() else {
                panic!("close");
            };
            assert!(
                shared.registry().orders[&spec.client_order_id]
                    .closes_position
                    .is_none()
            );
            assert!(
                matches!(&answers(&shared, &keep)[..], [EngineMessage::CommandReceived { client_order_id, duplicate:true,.. }] if client_order_id.is_empty())
            );
            assert!(
                answers(
                    &shared,
                    &GatewayMessage::ClosePosition {
                        expires_at: None,
                        command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02".into(),
                        account: "SIM-001".into(),
                        position_id: "P-1".into()
                    }
                )
                .is_empty()
            );
            assert!(matches!(
                node_rx.try_recv().unwrap(),
                NodeCommand::ClosePosition(_)
            ));
        }
    }
    #[test]
    fn close_idempotency_checks_the_position_and_preserves_cancel_lookup() {
        let (shared, mut node_rx) = shared_with_open_order();
        let close = |id: &str, position: &str| GatewayMessage::ClosePosition {
            expires_at: None,
            command_id: id.into(),
            account: "SIM-001".into(),
            position_id: position.into(),
        };
        assert!(answers(&shared, &close(ID1, "P-1")).is_empty());
        let NodeCommand::ClosePosition(spec) = node_rx.try_recv().unwrap() else {
            panic!("expected close dispatch");
        };
        assert!(matches!(answers(&shared, &close(ID1, "P-1")).as_slice(),
            [EngineMessage::CommandReceived { duplicate: true, client_order_id, .. }] if client_order_id == &spec.client_order_id));
        let replies = answers(&shared, &close(ID1, "P-2"));
        assert_eq!(code_of(&replies), [ErrorCode::InvalidValue]);
        assert!(node_rx.try_recv().is_err(), "reuses never dispatch");
        let cancel = GatewayMessage::CancelOrder {
            command_id: "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b07".into(),
            account: "SIM-001".into(),
            order_command_id: ID1.into(),
        };
        assert!(answers(&shared, &cancel).is_empty());
        assert!(
            matches!(node_rx.try_recv().unwrap(), NodeCommand::Cancel(cancel) if cancel.client_order_id == spec.client_order_id)
        );
    }

    #[test]
    fn close_and_submit_cannot_reuse_each_others_command_ids() {
        let (shared, mut node_rx) = shared_with_open_order();
        let close = |id: &str| GatewayMessage::ClosePosition {
            expires_at: None,
            command_id: id.into(),
            account: "SIM-001".into(),
            position_id: "P-1".into(),
        };
        assert_eq!(
            code_of(&answers(&shared, &close(ORDER))),
            [ErrorCode::InvalidValue]
        );
        assert!(node_rx.try_recv().is_err());
        assert!(answers(&shared, &close(ID1)).is_empty());
        assert!(matches!(
            node_rx.try_recv().unwrap(),
            NodeCommand::ClosePosition(_)
        ));
        let replies = answers(&shared, &decode_gateway(&line(ID1)).unwrap());
        assert_eq!(code_of(&replies), [ErrorCode::InvalidValue]);
        assert!(node_rx.try_recv().is_err());
    }

    fn cancel(command_id: &str) -> tickbrew_proto::GatewayMessage {
        tickbrew_proto::GatewayMessage::CancelOrder {
            command_id: command_id.into(),
            account: "SIM-001".into(),
            order_command_id: ORDER.into(),
        }
    }

    fn modify(command_id: &str) -> tickbrew_proto::GatewayMessage {
        tickbrew_proto::GatewayMessage::ModifyOrder {
            expires_at: None,
            command_id: command_id.into(),
            account: "SIM-001".into(),
            order_command_id: ORDER.into(),
            quantity: None,
            price: Some("99.50".into()),
            trigger_price: None,
            stop_in_market: tickbrew_proto::StopInMarket::Reject,
        }
    }

    fn code_of(replies: &[EngineMessage]) -> Vec<ErrorCode> {
        replies
            .iter()
            .filter_map(|r| match r {
                EngineMessage::Error { code, .. } => Some(*code),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_second_command_of_the_same_kind_waits_for_the_first_one_to_be_answered() {
        const A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
        const B: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12";
        const C: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b13";
        // The node thread never answers here, so the first command of each kind stays in flight.
        for (first, second, third) in [
            (
                cancel as fn(&str) -> _,
                cancel as fn(&str) -> _,
                modify as fn(&str) -> _,
            ),
            (modify, modify, cancel),
        ] {
            let (shared, mut node_rx) = shared_with_open_order();
            assert!(
                answers(&shared, &first(A)).is_empty(),
                "handed to the node, no answer yet"
            );
            assert!(node_rx.try_recv().is_ok());
            let replies = answers(&shared, &second(B));
            assert_eq!(code_of(&replies), [ErrorCode::InvalidState], "{replies:?}");
            assert!(
                node_rx.try_recv().is_err(),
                "the second one never reached the node"
            );
            // A command of the other kind is not blocked.
            assert!(answers(&shared, &third(C)).is_empty());
            assert!(node_rx.try_recv().is_ok());
            // Once the order's event answered the first one, the next of its kind goes through.
            {
                let mut registry = shared.registry();
                let record = registry.orders.get_mut(CLIENT_ORDER).unwrap();
                record.cancel = None;
                record.modify = None;
            }
            assert!(
                answers(&shared, &second(B)).is_empty(),
                "B was never reserved"
            );
            assert!(node_rx.try_recv().is_ok());
        }
    }

    #[test]
    fn a_stop_being_converted_refuses_cancel_and_modify_with_invalid_state() {
        const A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
        const B: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12";
        let (shared, mut node_rx) = shared_with_open_order();
        shared
            .registry()
            .orders
            .get_mut(CLIENT_ORDER)
            .unwrap()
            .converting = true;
        for (id, command) in [(A, cancel(A)), (B, modify(B))] {
            let replies = answers(&shared, &command);
            assert_eq!(code_of(&replies), [ErrorCode::InvalidState], "{replies:?}");
            assert!(node_rx.try_recv().is_err(), "{id}: never reached the node");
            assert!(
                !shared
                    .registry()
                    .commands
                    .contains_key(&node::command_key(id)),
                "{id}: nothing was reserved"
            );
        }
        // Once the stop is terminal the refusal is the closed one, and the conversion flag is gone.
        shared
            .registry()
            .orders
            .get_mut(CLIENT_ORDER)
            .unwrap()
            .converting = false;
        assert!(answers(&shared, &cancel(A)).is_empty());
        assert!(node_rx.try_recv().is_ok());
    }

    #[test]
    fn restored_intent_identities_repeat_without_dispatch_and_refuse_changes() {
        for identity in [
            None,
            Some(None),
            Some(Some(tickbrew_proto::PositionSide::Long)),
            Some(Some(tickbrew_proto::PositionSide::Short)),
        ] {
            let (shared, mut rx) = shared_with_open_order();
            {
                let mut r = shared.registry();
                let entry = r.commands.get_mut(&node::command_key(ORDER)).unwrap();
                entry.client_order_id.clear();
                entry.kind = if identity.is_none() {
                    CommandKind::Submit
                } else {
                    CommandKind::ClosePosition
                };
                r.netting_commands
                    .insert(node::command_key(ORDER), "SIM-001".into());
                if let Some(side) = identity {
                    r.close_keys.insert(
                        node::command_key(ORDER),
                        ("SIM-001".into(), "virtual-SYN".into(), side),
                    );
                }
            }
            let repeat = match identity {
                None => decode_gateway(&line(ORDER)).unwrap(),
                Some(None) => GatewayMessage::ClosePosition {
                    expires_at: None,
                    command_id: ORDER.into(),
                    account: "SIM-001".into(),
                    position_id: "virtual-SYN".into(),
                },
                Some(Some(side)) => GatewayMessage::KeepSide {
                    expires_at: None,
                    command_id: ORDER.into(),
                    account: "SIM-001".into(),
                    virtual_id: "virtual-SYN".into(),
                    side,
                },
            };
            // Virtual close duplicate replies use the persisted account mode.
            shared
                .settings
                .lock()
                .unwrap()
                .save_and_apply(
                    "SIM-001",
                    tickbrew_proto::AccountSettings {
                        position_mode: tickbrew_proto::settings::PositionMode::Netting,
                        ..Default::default()
                    },
                )
                .unwrap();
            let replies = answers(&shared, &repeat);
            assert!(
                matches!(replies.as_slice(), [EngineMessage::CommandReceived {duplicate:true,client_order_id,..}] if client_order_id.is_empty()),
                "{replies:?}"
            );
            for action in [cancel(ID1), modify("0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12")] {
                assert_eq!(
                    code_of(&answers(&shared, &action)),
                    [ErrorCode::InvalidState]
                );
            }
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn a_reserved_cancel_or_modify_repeats_after_the_target_becomes_an_intent() {
        const A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
        for action in [cancel as fn(&str) -> GatewayMessage, modify] {
            let (shared, mut rx) = shared_with_open_order();
            assert!(answers(&shared, &action(A)).is_empty());
            assert!(rx.try_recv().is_ok());
            {
                let mut r = shared.registry();
                r.commands
                    .get_mut(&node::command_key(ORDER))
                    .unwrap()
                    .client_order_id
                    .clear();
                r.netting_commands
                    .insert(node::command_key(ORDER), "SIM-001".into());
            }
            let replies = answers(&shared, &action(A));
            assert!(
                matches!(replies.as_slice(), [EngineMessage::CommandReceived {
                duplicate: true, client_order_id, ..}] if client_order_id == CLIENT_ORDER),
                "{replies:?}"
            );
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn a_closed_order_refuses_cancel_and_modify_but_not_a_repeat() {
        const A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
        const B: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b12";
        let (shared, mut node_rx) = shared_with_open_order();
        assert!(answers(&shared, &cancel(A)).is_empty());
        assert!(node_rx.try_recv().is_ok());
        shared
            .registry()
            .orders
            .get_mut(CLIENT_ORDER)
            .unwrap()
            .closed = true;
        let replies = answers(&shared, &modify(B));
        assert_eq!(code_of(&replies), [ErrorCode::InvalidState], "{replies:?}");
        // Idempotency wins over the closed order.
        let replies = answers(&shared, &cancel(A));
        assert!(
            matches!(
                replies.as_slice(),
                [EngineMessage::CommandReceived { duplicate: true, client_order_id, .. }] if client_order_id == CLIENT_ORDER
            ),
            "{replies:?}"
        );
        assert!(node_rx.try_recv().is_err());
    }

    #[test]
    fn a_dead_node_channel_gives_the_cancel_slot_back() {
        const A: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b11";
        let (shared, node_rx) = shared_with_open_order();
        drop(node_rx);
        for _ in 0..2 {
            let replies = answers(&shared, &cancel(A));
            assert_eq!(code_of(&replies), [ErrorCode::InvalidValue], "{replies:?}");
        }
        let registry = shared.registry();
        assert!(registry.orders[CLIENT_ORDER].cancel.is_none());
        assert!(!registry.commands.contains_key(&node::command_key(A)));
    }

    #[test]
    fn a_dead_node_channel_answers_error_and_releases_the_reservation() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        drop(node_rx);
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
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
        assert!(shared.registry().is_empty());
    }

    #[test]
    fn a_dead_node_channel_answers_a_panic_close_with_error_and_releases_its_reservation() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        drop(node_rx);
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let replies = std::cell::RefCell::new(Vec::new());
        let send = |m: &EngineMessage| replies.borrow_mut().push(m.clone());
        let raw = format!(
            r#"{{"v":1,"type":"panic_close","command_id":"{ID1}","accounts":["SIM-001"]}}"#
        );
        for _ in 0..2 {
            let msg = decode_gateway(&raw).unwrap();
            assert!(handle_panic_close(&shared, &raw, msg, &send));
        }
        let replies = replies.into_inner();
        assert_eq!(replies.len(), 2, "{replies:?}");
        assert!(
            replies.iter().all(|r| matches!(
                r,
                EngineMessage::Error {
                    code: ErrorCode::InvalidValue,
                    ..
                }
            )),
            "only error, never command_received or a duplicate: {replies:?}"
        );
        assert!(shared.registry().is_empty());
    }
}

#[cfg(test)]
mod replay_tests {
    use super::*;
    use tickbrew_proto::{AccountInfo, decode_engine};

    fn update(number: &str) -> EngineMessage {
        EngineMessage::AccountUpdate {
            account: AccountInfo {
                account: "CT-1".into(),
                adapter: "cTrader".into(),
                broker: "Fusion Markets".into(),
                environment: "demo".into(),
                number: number.into(),
                oms: "hedging".into(),
                currency: "USD".into(),
            },
            instruments: Vec::new(),
        }
    }

    fn default_settings(account: &str) -> EngineMessage {
        EngineMessage::AccountSettings {
            account: account.into(),
            command_id: None,
            persisted: false,
            settings: tickbrew_proto::AccountSettings::default(),
        }
    }

    /// The messages a new connection receives before it sends anything: `n` lines.
    async fn first_lines(shared: &Arc<Shared>, n: usize) -> Vec<EngineMessage> {
        let (ours, theirs) = UnixStream::pair().unwrap();
        let shared = Arc::clone(shared);
        let task = tokio::spawn(async move { handle_connection(theirs, &shared).await });
        let mut reader = BufReader::new(ours);
        let mut out = Vec::new();
        for _ in 0..n {
            let mut line = String::new();
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                reader.read_line(&mut line),
            )
            .await
            .expect("a line within 5 s")
            .unwrap();
            out.push(decode_engine(line.trim_end()).unwrap());
        }
        task.abort();
        out
    }

    /// Drives `NodeCommand::ReplayBarrier` through `forward_report` for tests without a real node.
    fn spawn_barrier_node(shared: &Arc<Shared>, mut rx: mpsc::UnboundedReceiver<NodeCommand>) {
        let shared = Arc::clone(shared);
        tokio::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                if let NodeCommand::ReplayBarrier { reply } = cmd {
                    shared.forward_report(node::NodeReport {
                        message: EngineMessage::ReplayDone,
                        snapshot: None,
                        acknowledgement: Some(reply),
                    });
                }
            }
        });
    }

    #[tokio::test]
    async fn a_retained_account_update_is_sent_again_right_after_hello_on_a_new_connection() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        spawn_barrier_node(&shared, node_rx);
        // Announced while nobody is connected, then updated: only the last announcement of the id is kept.
        shared.forward(&update("1"));
        shared.forward(&update("10161651"));
        for _ in 0..2 {
            let lines = first_lines(&shared, 2).await;
            assert!(
                matches!(lines[0], EngineMessage::Hello { .. }),
                "hello comes first"
            );
            assert_eq!(
                lines[1],
                update("10161651"),
                "then the retained account_update"
            );
        }
    }

    #[tokio::test]
    async fn the_newest_account_link_is_sent_after_the_account_update_on_a_new_connection() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        spawn_barrier_node(&shared, node_rx);
        let link = |state, connected| EngineMessage::AccountLink {
            account: "CT-1".into(),
            state,
            connected,
            ts_event: 1,
        };
        // The link is reported first: the replay still puts the account's announcement before it.
        shared.forward(&link(tickbrew_proto::LinkState::Current, true));
        shared.forward(&update("1"));
        shared.forward(&link(tickbrew_proto::LinkState::CatchingUp, false));
        for _ in 0..2 {
            let lines = first_lines(&shared, 3).await;
            assert!(matches!(lines[0], EngineMessage::Hello { .. }));
            assert_eq!(lines[1], update("1"));
            assert_eq!(lines[2], link(tickbrew_proto::LinkState::CatchingUp, false));
        }
    }

    #[tokio::test]
    async fn external_replay_keeps_working_only_after_order_snapshot_for_both_account_kinds() {
        for account in ["SIM-001", "CT-1"] {
            let (node_tx, node_rx) = mpsc::unbounded_channel();
            let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
            let shared = Shared::new(
                EngineConfig::dev(),
                node_tx,
                Commands::default(),
                None,
                None,
                exit_tx,
            )
            .unwrap();
            spawn_barrier_node(&shared, node_rx);
            let make = |id: &str, state: &str, ts: u64| {
                tickbrew_proto::decode_engine(&format!(
                r#"{{"v":1,"type":"external_order","account":"{account}","symbol":"SYN","order_id":"{id}","venue_order_id":null,"owner":"external","side":"buy","order_type":"trailing_stop_market","quantity":"2","filled_qty":"0","price":null,"trigger_price":"50","state":"{state}","reduce_only":true,"cancel":null,"ts_event":{ts}}}"#
            )).unwrap()
            };
            shared.forward(&make("working", "working", 1));
            shared.forward(&make("ended", "working", 1));
            shared.forward(&make("working", "working", 2));
            shared.forward(&make("ended", "filled", 3));
            let snapshot = tickbrew_proto::decode_engine(r#"{"v":1,"type":"order_snapshot","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","venue_order_id":null,"side":"buy","order_type":"limit","quantity":"1","price":"50","trigger_price":null,"status":"accepted","filled_qty":"0","avg_px":null,"custody":"venue","reduce_only":false,"closes_position":null,"ts_event":1,"ts_init":1}"#).unwrap();
            shared.forward(&snapshot);
            for _ in 0..2 {
                let lines = first_lines(&shared, 5).await;
                assert!(matches!(lines[3], EngineMessage::OrderSnapshot { .. }));
                assert_eq!(lines[4], make("working", "working", 2));
            }
        }
    }

    #[tokio::test]
    async fn open_order_snapshots_follow_retained_messages_and_closed_orders_disappear() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let mut config = EngineConfig::dev();
        config.ctrader.push(tickbrew_proto::config::CtraderConfig {
            id: "CT-1".into(),
            credentials: "/unused".into(),
            ctid_trader_account_id: 1,
            symbols: vec!["EURUSD".into()],
            url: None,
        });
        let shared =
            Shared::new(config, node_tx, Commands::default(), None, None, exit_tx).unwrap();
        spawn_barrier_node(&shared, node_rx);
        let snapshot = tickbrew_proto::decode_engine(r#"{"v":1,"type":"order_snapshot","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","venue_order_id":null,"side":"buy","order_type":"limit","quantity":"1","price":"50.00","trigger_price":null,"status":"accepted","filled_qty":"0","avg_px":null,"custody":"venue","stop_in_market":null,"reduce_only":false,"closes_position":null,"ts_event":1,"ts_init":2}"#).unwrap();
        shared.forward(&snapshot);
        let mut other = snapshot.clone();
        if let EngineMessage::OrderSnapshot {
            command_id,
            client_order_id,
            ..
        } = &mut other
        {
            *command_id = "cmd2".into();
            *client_order_id = "O-2".into();
        }
        shared.forward(&other);
        shared.forward(&update("10161651"));
        let balance = EngineMessage::AccountBalance {
            account: "CT-1".into(),
            currency: "USD".into(),
            balance: "10.00".into(),
            ts_event: 7,
        };
        let pos = position("CT-1", "P-1", tickbrew_proto::PositionSide::Long);
        shared.forward(&balance);
        shared.forward(&pos);
        for _ in 0..2 {
            let lines = first_lines(&shared, 9).await;
            assert!(matches!(lines[0], EngineMessage::Hello { .. }));
            assert_eq!(lines[1], update("10161651"));
            assert_eq!(lines[2], balance);
            assert_eq!(lines[3], pos);
            assert_eq!(lines[4], default_settings("CT-1"));
            assert_eq!(lines[5], default_settings("SIM-001"));
            assert_eq!(lines[6], default_settings("SIM-002"));
            assert_eq!(lines[8], other);
            assert_eq!(lines[7], snapshot);
        }
        let mut closed = snapshot;
        if let EngineMessage::OrderSnapshot { status, .. } = &mut closed {
            *status = tickbrew_proto::OrderStatus::Canceled;
        }
        shared.forward(&closed);
        let lines = first_lines(&shared, 9).await;
        assert_eq!(lines[4], default_settings("CT-1"));
        assert_eq!(lines[5], default_settings("SIM-001"));
        assert_eq!(lines[6], default_settings("SIM-002"));
        assert!(
            matches!(&lines[7], EngineMessage::OrderSnapshot { command_id, .. } if command_id == "cmd2")
        );
        assert_eq!(lines[8], EngineMessage::ReplayDone);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(200),
                first_lines(&shared, 10)
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn restart_denial_replays_snapshot_then_event_beside_open_sibling() {
        for sibling in [false, true] {
            let (node_tx, node_rx) = mpsc::unbounded_channel();
            let (exit_tx, _) = mpsc::unbounded_channel();
            let shared = Shared::new(
                EngineConfig::dev(),
                node_tx,
                Commands::default(),
                None,
                None,
                exit_tx,
            )
            .unwrap();
            spawn_barrier_node(&shared, node_rx);
            let snapshot = decode_engine(r#"{"v":1,"type":"order_snapshot","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"primary","venue_order_id":null,"side":"sell","order_type":"market","quantity":"1","price":null,"trigger_price":null,"status":"released","filled_qty":"0","avg_px":null,"custody":"venue","stop_in_market":null,"reduce_only":false,"ts_event":2,"ts_init":2}"#).unwrap();
            shared.forward_report(node::NodeReport {
                message: snapshot.clone(),
                snapshot: None,
                acknowledgement: None,
            });
            if sibling {
                let mut value = serde_json::to_value(&snapshot).unwrap();
                value["client_order_id"] = "close".into();
                value["status"] = "accepted".into();
                value["closes_position"] = "P-1".into();
                shared.forward_report(node::NodeReport {
                    message: serde_json::from_value(value).unwrap(),
                    snapshot: None,
                    acknowledgement: None,
                });
            }
            let event = decode_engine(r#"{"v":1,"type":"order_event","event":"denied","status":"denied","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"primary","reason":"stopped: restart","ts_event":3,"ts_init":3}"#).unwrap();
            let mut terminal = serde_json::to_value(&snapshot).unwrap();
            terminal["status"] = "denied".into();
            shared.forward_report(node::NodeReport {
                message: event.clone(),
                snapshot: Some(serde_json::from_value(terminal).unwrap()),
                acknowledgement: None,
            });
            for _ in 0..2 {
                let lines = first_lines(&shared, 6 + usize::from(sibling)).await;
                let primary: Vec<_> = lines.iter().filter(|m| matches!(m, EngineMessage::OrderSnapshot {client_order_id,..} | EngineMessage::OrderEvent {client_order_id,..} if client_order_id == "primary")).cloned().collect();
                assert_eq!(primary, vec![snapshot.clone(), event.clone()]);
                if sibling {
                    assert!(lines.iter().any(|m| matches!(m, EngineMessage::OrderSnapshot { client_order_id, .. } if client_order_id == "close")));
                }
                assert_eq!(
                    lines.last(),
                    Some(&EngineMessage::ReplayDone),
                    "replay_done must follow restart denials"
                );
                assert_eq!(
                    lines
                        .iter()
                        .filter(|m| matches!(m, EngineMessage::ReplayDone))
                        .count(),
                    1
                );
            }
        }
    }

    #[tokio::test]
    async fn an_order_report_delivers_one_live_event_and_replays_only_its_latest_state() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        spawn_barrier_node(&shared, node_rx);
        let snapshot = decode_engine(r#"{"v":1,"type":"order_snapshot","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","venue_order_id":null,"side":"buy","order_type":"limit","quantity":"1","price":"51.00","trigger_price":null,"status":"accepted","filled_qty":"0","avg_px":null,"custody":"venue","stop_in_market":null,"reduce_only":false,"closes_position":null,"ts_event":2,"ts_init":2}"#).unwrap();
        let event = decode_engine(r#"{"v":1,"type":"order_event","event":"updated","status":"accepted","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","quantity":"1","price":"51.00","ts_event":2,"ts_init":2}"#).unwrap();
        let (socket, peer) = UnixStream::pair().unwrap();
        let owner = Arc::clone(&shared);
        let task = tokio::spawn(async move { handle_connection(socket, &owner).await });
        let mut reader = BufReader::new(peer);
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert!(matches!(
            decode_engine(&line).unwrap(),
            EngineMessage::Hello { .. }
        ));
        for account in ["SIM-001", "SIM-002"] {
            line.clear();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(decode_engine(&line).unwrap(), default_settings(account));
        }
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(decode_engine(&line).unwrap(), EngineMessage::ReplayDone);
        shared.forward(&node::NodeReport {
            message: event.clone(),
            snapshot: Some(snapshot),
            acknowledgement: None,
        });
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(decode_engine(&line).unwrap(), event);
        line.clear();
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                reader.read_line(&mut line)
            )
            .await
            .is_err(),
            "no live snapshot or duplicate event"
        );
        task.abort();
        let lines = first_lines(&shared, 5).await;
        assert_eq!(lines[1], default_settings("SIM-001"));
        assert_eq!(lines[2], default_settings("SIM-002"));
        assert!(
            matches!(&lines[3], EngineMessage::OrderSnapshot { price, ts_event: 2, ts_init: 2, .. } if price.as_deref() == Some("51.00"))
        );
        assert_eq!(lines[4], EngineMessage::ReplayDone);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(100),
                first_lines(&shared, 6)
            )
            .await
            .is_err(),
            "the historical event is not replayed"
        );
    }

    fn position(account: &str, id: &str, side: tickbrew_proto::PositionSide) -> EngineMessage {
        EngineMessage::PositionEvent {
            owner: tickbrew_proto::Owner::Tickbrew,
            virtual_id: None,
            event: tickbrew_proto::PositionEventKind::Opened,
            account: account.into(),
            symbol: "EURUSD".into(),
            position_id: id.into(),
            side,
            quantity: "1000".into(),
            avg_px_open: "1.10123".into(),
            venue_avg_px_open: None,
            avg_px_close: None,
            realized_pnl: "0.00".into(),
            currency: "USD".into(),
            ts_opened: 1,
            ts_closed: None,
            ts_event: 1,
            ts_init: 1,
        }
    }

    #[tokio::test]
    async fn the_positions_of_both_venue_and_simulated_accounts_are_replayed() {
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let mut config = EngineConfig::dev();
        config.ctrader.push(tickbrew_proto::config::CtraderConfig {
            id: "CT-1".into(),
            credentials: "/x/c.toml".into(),
            ctid_trader_account_id: 1,
            symbols: vec!["EURUSD".into()],
            url: None,
        });
        let shared =
            Shared::new(config, node_tx, Commands::default(), None, None, exit_tx).unwrap();
        spawn_barrier_node(&shared, node_rx);
        use tickbrew_proto::PositionSide::{Long, Short};
        shared.forward(&position("CT-1", "701", Long));
        shared.forward(&position("CT-1", "702", Short));
        shared.forward(&position("CT-1", "701", Short));
        shared.forward(&position("SIM-001", "SYN.SIM1", Long));
        let lines = first_lines(&shared, 8).await;
        assert!(matches!(lines[0], EngineMessage::Hello { .. }));
        assert_eq!(
            lines[1],
            position("CT-1", "701", Short),
            "the last event of each position"
        );
        assert_eq!(lines[2], position("CT-1", "702", Short));
        assert_eq!(lines[3], position("SIM-001", "SYN.SIM1", Long));
        assert_eq!(lines[4], default_settings("CT-1"));
        assert_eq!(lines[5], default_settings("SIM-001"));
        assert_eq!(lines[6], default_settings("SIM-002"));
        assert_eq!(lines[7], EngineMessage::ReplayDone);
        let more = tokio::time::timeout(
            std::time::Duration::from_millis(300),
            first_lines(&shared, 9),
        )
        .await;
        assert!(more.is_err(), "no line follows replay_done");
    }

    #[tokio::test]
    async fn a_netting_cycle_that_closed_is_not_overwritten_by_the_next_one_of_the_same_id() {
        use tickbrew_proto::{PositionEventKind, PositionSide::Long};
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let mut config = EngineConfig::dev();
        config.ctrader.push(tickbrew_proto::config::CtraderConfig {
            id: "CT-1".into(),
            credentials: "/x/c.toml".into(),
            ctid_trader_account_id: 1,
            symbols: vec!["EURUSD".into()],
            url: None,
        });
        let shared =
            Shared::new(config, node_tx, Commands::default(), None, None, exit_tx).unwrap();
        spawn_barrier_node(&shared, node_rx);
        let cycle = |event, ts_opened, ts_closed| {
            let mut msg = position("CT-1", "701", Long);
            if let EngineMessage::PositionEvent {
                event: e,
                ts_opened: o,
                ts_closed: c,
                ..
            } = &mut msg
            {
                (*e, *o, *c) = (event, ts_opened, ts_closed);
            }
            msg
        };
        let closed = cycle(PositionEventKind::Closed, 1, Some(5));
        let reopened = cycle(PositionEventKind::Opened, 7, None);
        shared.forward(&closed);
        shared.forward(&reopened);
        let lines = first_lines(&shared, 3).await;
        assert!(matches!(lines[0], EngineMessage::Hello { .. }));
        assert_eq!(lines[1], closed, "the closed cycle comes first");
        assert_eq!(lines[2], reopened, "then the cycle that reopened it");
    }
    #[tokio::test]
    async fn virtual_cycles_replay_in_order_for_all_accounts_and_raw_keeps_only_closed() {
        let (tx, rx) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let mut config = EngineConfig::dev();
        config.ctrader.push(tickbrew_proto::config::CtraderConfig {
            id: "CT-1".into(),
            credentials: "/unused".into(),
            ctid_trader_account_id: 1,
            symbols: vec!["EURUSD".into()],
            url: None,
        });
        let shared = Shared::new(config, tx, Commands::default(), None, None, exit).unwrap();
        spawn_barrier_node(&shared, rx);
        let cycle = |account: &str, opened: u64, state: &str| {
            tickbrew_proto::decode_engine(
            &serde_json::json!({"v":1,"type":"virtual_position","account":account,"symbol":"EURUSD",
                "virtual_id":"virtual-EURUSD","state":state,"side":"flat","quantity":"0",
                "avg_px_open":null,"realized_pnl":"0","unrealized_pnl":null,"currency":"USD",
                "position_ids":["P"],"unknown":false,"ts_opened":opened,
                "ts_closed":if state=="closed" {Some(5)} else {None},"ts_event":7}).to_string()).unwrap()
        };
        shared.forward(&update("1"));
        shared.forward(&EngineMessage::AccountBalance {
            account: "CT-1".into(),
            currency: "USD".into(),
            balance: "10".into(),
            ts_event: 1,
        });
        shared.forward(&position("CT-1", "P", tickbrew_proto::PositionSide::Long));
        let closed = cycle("SIM-001", 1, "closed");
        let open = cycle("SIM-001", 6, "open");
        let other = cycle("CT-1", 6, "open");
        for message in [&closed, &open, &other] {
            shared.forward(message);
        }
        let mut latest = other.clone();
        if let EngineMessage::VirtualPosition { realized_pnl, .. } = &mut latest {
            *realized_pnl = "3".into();
        }
        shared.forward(&latest);
        let lines = first_lines(&shared, 10).await;
        assert!(matches!(lines[1], EngineMessage::AccountUpdate { .. }));
        assert!(matches!(lines[2], EngineMessage::AccountBalance { .. }));
        assert!(matches!(lines[3], EngineMessage::PositionEvent { .. }));
        assert_eq!(lines[4], closed);
        assert_eq!(lines[5], open);
        assert_eq!(lines[6], latest);
        assert!(
            lines[7..]
                .iter()
                .all(|m| matches!(m, EngineMessage::AccountSettings { .. }))
        );
        shared.forward(&default_settings("SIM-001"));
        let lines = first_lines(&shared, 9).await;
        assert_eq!(lines[4], closed);
        assert_eq!(lines[5], latest);
        assert!(!lines.contains(&open));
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

#[cfg(test)]
mod settings_tests {
    use super::*;
    use std::collections::BTreeMap;
    const ID: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";

    fn shared() -> Arc<Shared> {
        shared_with_state().0
    }

    type NodeSettings = Arc<Mutex<BTreeMap<String, tickbrew_proto::AccountSettings>>>;
    pub(super) fn shared_with_state() -> (Arc<Shared>, NodeSettings) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            tx,
            Commands::default(),
            None,
            None,
            exit,
        )
        .unwrap();
        let forward = Arc::clone(&shared);
        let (output, mut reports) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(report) = reports.recv().await {
                forward.forward_report(report);
            }
        });
        let state = Arc::new(Mutex::new(shared.settings.lock().unwrap().snapshot()));
        let node_state = state.clone();
        tokio::spawn(async move {
            let mut pending = None;
            while let Some(command) = rx.recv().await {
                match command {
                    NodeCommand::PrepareSettings {
                        account,
                        candidate,
                        reply,
                    } => {
                        let result = node::check_settings_oms(
                            tickbrew_proto::config::Oms::Netting,
                            candidate,
                        );
                        if result.is_ok() {
                            pending = Some((account, candidate));
                        }
                        let _ = reply.send(result);
                    }
                    NodeCommand::FinishSettings { committed, reply } => {
                        node::finish_settings(
                            &mut pending,
                            committed,
                            reply,
                            &node::Output::Node(output.clone()),
                            |account, candidate| {
                                node_state.lock().unwrap().insert(account, candidate);
                            },
                        );
                    }
                    NodeCommand::ReplayBarrier { reply } => {
                        let _ = output.send(
                            node::NodeReport {
                                message: EngineMessage::ReplayDone,
                                snapshot: None,
                                acknowledgement: Some(reply),
                            }
                            .into(),
                        );
                    }
                    other => panic!("unexpected command: {other:?}"),
                }
            }
        });
        (shared, state)
    }
    #[tokio::test]
    async fn settings_are_saved_at_exactly_their_expires_at_and_refused_past_it() {
        static NOW: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        const EXPIRES_AT: u64 = 100;
        for (on_save, saved) in [(EXPIRES_AT, true), (EXPIRES_AT + 1, false)] {
            NOW.store(1, Ordering::SeqCst);
            let (tx, mut commands) = mpsc::unbounded_channel();
            let (exit, _exit_rx) = mpsc::unbounded_channel();
            let mut shared = Shared::new(
                EngineConfig::dev(),
                tx,
                Commands::default(),
                None,
                None,
                exit,
            )
            .unwrap();
            Arc::get_mut(&mut shared).unwrap().clock = || NOW.load(Ordering::SeqCst);
            let before = shared.settings.lock().unwrap().snapshot();
            let raw = serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID,"account":"SIM-001","settings":{"warnings_confirm":"off"},"expires_at":EXPIRES_AT}).to_string();
            let node = tokio::spawn(async move {
                let Some(NodeCommand::PrepareSettings { reply, .. }) = commands.recv().await else {
                    panic!("prepare first")
                };
                // The command waits between the node's answer and the save.
                NOW.store(on_save, Ordering::SeqCst);
                reply.send(Ok(())).unwrap();
                let Some(NodeCommand::FinishSettings { committed, reply }) = commands.recv().await
                else {
                    panic!("finish second")
                };
                reply.send(()).unwrap();
                committed
            });
            let sent = Mutex::new(Vec::new());
            let handled = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                handle_settings(&shared, &raw, decode_gateway(&raw).unwrap(), &|m| {
                    sent.lock().unwrap().push(m.clone());
                }),
            )
            .await
            .expect("settings were not answered");
            assert!(handled);
            let committed = tokio::time::timeout(std::time::Duration::from_secs(5), node)
                .await
                .unwrap()
                .unwrap();
            let after = shared.settings.lock().unwrap().snapshot();
            let sent = sent.into_inner().unwrap();
            assert_eq!(committed.is_some(), saved);
            assert_eq!(after != before, saved);
            if saved {
                assert!(
                    sent.is_empty(),
                    "the node delivers account_settings: {sent:?}"
                );
            } else {
                assert_eq!(
                    sent,
                    [EngineMessage::Error {
                        command_id: Some(ID.into()),
                        code: ErrorCode::Expired,
                        message: node::EXPIRED.into(),
                    }]
                );
            }
        }
    }

    pub(super) async fn set(
        shared: &Arc<Shared>,
        account: &str,
        values: &[(&str, &str)],
    ) -> Vec<EngineMessage> {
        let raw = serde_json::json!({"v":1,"type":"set_account_settings","command_id":ID,"account":account,"settings":values.iter().map(|(k,v)|(k.to_string(),v.to_string())).collect::<BTreeMap<_,_>>()}).to_string();
        let (tx, mut rx) = mpsc::unbounded_channel();
        *shared.client.lock().unwrap() = ClientSlot::Live(tx.clone());
        assert!(
            handle_settings(shared, &raw, decode_gateway(&raw).unwrap(), &|m| {
                tx.send(encode_engine(m).unwrap()).unwrap();
            })
            .await
        );
        let mut out = Vec::new();
        while let Ok(line) = rx.try_recv() {
            out.push(tickbrew_proto::decode_engine(&line).unwrap());
        }
        out
    }
    fn retained(shared: &Shared) -> Vec<EngineMessage> {
        shared.retained.lock().unwrap().replay().cloned().collect()
    }
    #[tokio::test]
    async fn settings_defaults_success_and_retained_answer() {
        let s = shared();
        let before = retained(&s);
        assert_eq!(before.len(), s.accounts.len());
        for m in &before {
            let value = serde_json::to_value(m).unwrap();
            assert_eq!(value["persisted"], false);
            assert!(value["command_id"].is_null());
            assert_eq!(value["settings"].as_object().unwrap().len(), 8);
            assert_eq!(value["settings"]["warnings_confirm"], "on");
        }
        let replies = set(&s, "SIM-001", &[("warnings_confirm", "off")]).await;
        assert_eq!(replies.len(), 1);
        let value = serde_json::to_value(&replies[0]).unwrap();
        assert_eq!(value["type"], "account_settings");
        assert_eq!(value["command_id"], ID);
        assert_eq!(value["settings"]["warnings_confirm"], "off");
        assert_eq!(value["settings"].as_object().unwrap().len(), 8);
        let replay = retained(&s);
        let value = serde_json::to_value(&replay[0]).unwrap();
        assert!(value["command_id"].is_null());
        assert_eq!(value["settings"]["warnings_confirm"], "off");
    }
    #[tokio::test]
    async fn invalid_settings_are_atomic_and_ordered() {
        let s = shared();
        for (account, values, code, key) in [
            (
                "missing",
                vec![("bad", "bad")],
                ErrorCode::UnknownAccount,
                "missing",
            ),
            (
                "SIM-001",
                vec![("unknown", "off"), ("warnings_confirm", "off")],
                ErrorCode::InvalidValue,
                "unknown",
            ),
            (
                "SIM-001",
                vec![("warnings_confirm", "bad")],
                ErrorCode::InvalidValue,
                "warnings_confirm",
            ),
            (
                "SIM-001",
                vec![("position_mode", "netting")],
                ErrorCode::UnsupportedSetting,
                "position_mode",
            ),
            (
                "SIM-001",
                vec![("virtual_stops", "venue")],
                ErrorCode::UnsupportedSetting,
                "virtual_stops",
            ),
            (
                "SIM-001",
                vec![("warnings_confirm", "bad"), ("external_positions", "bad")],
                ErrorCode::InvalidValue,
                "external_positions",
            ),
            (
                "SIM-001",
                vec![("position_mode", "netting"), ("warnings_confirm", "bad")],
                ErrorCode::InvalidValue,
                "warnings_confirm",
            ),
        ] {
            let before = retained(&s);
            let replies = set(&s, account, &values).await;
            assert_eq!(replies.len(), 1);
            assert!(
                matches!(&replies[0], EngineMessage::Error {command_id: Some(id),code:c,message} if id == ID && *c == code && message.contains(key))
            );
            assert_eq!(retained(&s), before);
        }
    }
}

#[cfg(test)]
mod settings_save_tests {
    use super::*;
    #[tokio::test]
    async fn failed_save_answers_once_and_changes_neither_file_nor_memory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, r#"{"v":1,"accounts":{}}"#).unwrap();
        let original = std::fs::read(&path).unwrap();
        let (shared, node_state) = super::settings_tests::shared_with_state();
        let store = crate::settings::SettingsStore::load(
            Some(&path),
            shared.accounts.iter().map(|a| a.name.clone()),
        )
        .unwrap();
        shared.install_settings(store);
        let before: Vec<_> = shared.retained.lock().unwrap().replay().cloned().collect();
        let blocked_tmp = dir.path().join("settings.json.tmp");
        std::fs::create_dir(&blocked_tmp).unwrap();
        let raw = r#"{"v":1,"type":"set_account_settings","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01","account":"SIM-001","settings":{"warnings_confirm":"off"}}"#;
        let replies = Mutex::new(Vec::new());
        let handled = handle_settings(&shared, raw, decode_gateway(raw).unwrap(), &|m| {
            replies.lock().unwrap().push(m.clone())
        })
        .await;
        std::fs::remove_dir(blocked_tmp).unwrap();
        assert!(handled);
        let replies = replies.into_inner().unwrap();
        assert_eq!(replies.len(), 1);
        assert!(
            matches!(&replies[0], EngineMessage::Error {command_id:Some(id),code:ErrorCode::SettingsNotSaved,message} if id == "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01" && message.contains(&path.display().to_string()))
        );
        assert_eq!(
            shared.settings.lock().unwrap().get("SIM-001"),
            Some(tickbrew_proto::AccountSettings::default())
        );
        assert_eq!(
            shared
                .retained
                .lock()
                .unwrap()
                .replay()
                .cloned()
                .collect::<Vec<_>>(),
            before
        );
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert_eq!(
            node_state.lock().unwrap()["SIM-001"],
            tickbrew_proto::AccountSettings::default()
        );
        let replies =
            super::settings_tests::set(&shared, "SIM-001", &[("warnings_confirm", "off")]).await;
        assert_eq!(replies.len(), 1);
        assert!(
            matches!(&replies[0], EngineMessage::AccountSettings {command_id:Some(_),settings,persisted:true,..} if settings.warnings_confirm == tickbrew_proto::settings::Warnings::Off)
        );
        let applied = shared.settings.lock().unwrap().get("SIM-001").unwrap();
        assert_eq!(node_state.lock().unwrap()["SIM-001"], applied);
        assert_ne!(std::fs::read(path).unwrap(), original);
    }
}

#[cfg(test)]
mod settings_order_tests {
    use super::*;
    use std::time::Duration;
    use tickbrew_proto::decode_engine;

    const SET: &str = r#"{"v":1,"type":"set_account_settings","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b02","account":"SIM-001","settings":{"warnings_confirm":"off"}}"#;
    const SUBMIT: &str = r#"{"v":1,"type":"submit_order","command_id":"0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01","account":"SIM-001","symbol":"SYN","side":"buy","order_type":"market","quantity":"1","stop_in_market":"reject"}"#;

    async fn line(
        reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    ) -> Option<EngineMessage> {
        let mut line = String::new();
        let n = tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut line))
            .await
            .unwrap()
            .unwrap();
        (n != 0).then(|| decode_engine(&line).unwrap())
    }

    async fn pass_barrier(
        shared: &Arc<Shared>,
        commands: &mut mpsc::UnboundedReceiver<NodeCommand>,
    ) {
        let Some(NodeCommand::ReplayBarrier { reply }) =
            tokio::time::timeout(Duration::from_secs(3), commands.recv())
                .await
                .unwrap()
        else {
            panic!("expected replay barrier");
        };
        shared.forward_report(node::NodeReport {
            message: EngineMessage::ReplayDone,
            snapshot: None,
            acknowledgement: Some(reply),
        });
    }

    #[tokio::test]
    async fn settings_dropped_forwarder_ends_connection() {
        let (node, mut commands) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node,
            Commands::default(),
            None,
            None,
            exit,
        )
        .unwrap();
        let owner = shared.clone();
        let (peer, socket) = UnixStream::pair().unwrap();
        let task = tokio::spawn(async move { handle_connection(socket, &owner).await });
        let (read, mut write) = peer.into_split();
        let mut read = BufReader::new(read);
        assert!(matches!(
            line(&mut read).await,
            Some(EngineMessage::Hello { .. })
        ));
        pass_barrier(&shared, &mut commands).await;
        for _ in 0..shared.accounts.len() {
            assert!(line(&mut read).await.is_some());
        }
        assert_eq!(line(&mut read).await, Some(EngineMessage::ReplayDone));
        write
            .write_all(format!("{SET}\n").as_bytes())
            .await
            .unwrap();
        let Some(NodeCommand::PrepareSettings {
            account,
            candidate,
            reply,
        }) = commands.recv().await
        else {
            panic!("prepare")
        };
        reply.send(Ok(())).unwrap();
        let Some(NodeCommand::FinishSettings { committed, reply }) = commands.recv().await else {
            panic!("finish")
        };
        let (output, reports) = mpsc::unbounded_channel();
        node::finish_settings(
            &mut Some((account, candidate)),
            committed,
            reply,
            &node::Output::Node(output),
            |_, _| {},
        );
        drop(reports);
        assert_eq!(line(&mut read).await, None);
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn settings_save_failure_sends_drop_command() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let (node, mut commands) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node,
            Commands::default(),
            None,
            None,
            exit,
        )
        .unwrap();
        shared.install_settings(
            crate::settings::SettingsStore::load(
                Some(&path),
                shared.accounts.iter().map(|a| a.name.clone()),
            )
            .unwrap(),
        );
        std::fs::create_dir(dir.path().join("settings.json.tmp")).unwrap();
        let owner = shared.clone();
        let task = tokio::spawn(async move {
            let replies = Mutex::new(Vec::new());
            assert!(
                handle_settings(&owner, SET, decode_gateway(SET).unwrap(), &|m| replies
                    .lock()
                    .unwrap()
                    .push(m.clone()))
                .await
            );
            replies.into_inner().unwrap()
        });
        let Some(NodeCommand::PrepareSettings { reply, .. }) = commands.recv().await else {
            panic!("prepare")
        };
        reply.send(Ok(())).unwrap();
        let Some(NodeCommand::FinishSettings { committed, reply }) = commands.recv().await else {
            panic!("drop command")
        };
        assert!(
            committed.is_none(),
            "save failure must send the drop command"
        );
        reply.send(()).unwrap();
        let replies = task.await.unwrap();
        assert!(matches!(
            replies.as_slice(),
            [EngineMessage::Error {
                code: ErrorCode::SettingsNotSaved,
                ..
            }]
        ));
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn settings_real_forwarder_orders_ping_half_close_and_reconnect() {
        for (half_close, disconnect) in [(false, false), (true, false), (false, true)] {
            let (node, mut commands) = mpsc::unbounded_channel();
            let (exit, _) = mpsc::unbounded_channel();
            let shared = Shared::new(
                EngineConfig::dev(),
                node,
                Commands::default(),
                None,
                None,
                exit,
            )
            .unwrap();
            let owner = shared.clone();
            let (peer, socket) = UnixStream::pair().unwrap();
            let connection = tokio::spawn(async move { handle_connection(socket, &owner).await });
            let (read, mut write) = peer.into_split();
            let mut read = BufReader::new(read);
            assert!(matches!(
                line(&mut read).await,
                Some(EngineMessage::Hello { .. })
            ));
            pass_barrier(&shared, &mut commands).await;
            for _ in 0..shared.accounts.len() {
                assert!(line(&mut read).await.is_some());
            }
            assert_eq!(line(&mut read).await, Some(EngineMessage::ReplayDone));
            write
                .write_all(
                    format!("{SET}\n{{\"v\":1,\"type\":\"ping\",\"nonce\":88}}\n").as_bytes(),
                )
                .await
                .unwrap();
            if half_close {
                write.shutdown().await.unwrap();
            }
            let Some(NodeCommand::PrepareSettings {
                account,
                candidate,
                reply,
            }) = commands.recv().await
            else {
                panic!("prepare")
            };
            reply.send(Ok(())).unwrap();
            let Some(NodeCommand::FinishSettings {
                committed: Some(message),
                reply,
            }) = commands.recv().await
            else {
                panic!("commit")
            };
            let (output, mut reports) = mpsc::unbounded_channel();
            let mut pending = Some((account, candidate));
            node::finish_settings(
                &mut pending,
                Some(message.clone()),
                reply,
                &node::Output::Node(output),
                |_, _| {},
            );
            // Hold the real output queue: a direct pong or EOF must not overtake the queued report.
            tokio::task::yield_now().await;
            let mut premature = String::new();
            assert!(
                tokio::time::timeout(Duration::from_millis(30), read.read_line(&mut premature))
                    .await
                    .is_err(),
                "overtook settings: {premature:?}"
            );
            if disconnect {
                drop(read);
                drop(write);
                shared.forward_report(reports.recv().await.unwrap());
            } else {
                shared.forward_report(reports.recv().await.unwrap());
                assert_eq!(line(&mut read).await, Some(message));
                assert_eq!(
                    line(&mut read).await,
                    Some(EngineMessage::Pong { nonce: 88 })
                );
                write.shutdown().await.unwrap();
                assert_eq!(line(&mut read).await, None);
            }
            tokio::time::timeout(Duration::from_secs(3), connection)
                .await
                .unwrap()
                .unwrap();
            let owner = shared.clone();
            let (peer, socket) = UnixStream::pair().unwrap();
            let connection = tokio::spawn(async move { handle_connection(socket, &owner).await });
            let (read, mut write) = peer.into_split();
            let mut read = BufReader::new(read);
            assert!(matches!(
                line(&mut read).await,
                Some(EngineMessage::Hello { .. })
            ));
            pass_barrier(&shared, &mut commands).await;
            for _ in &shared.accounts {
                let m = line(&mut read).await.unwrap();
                assert!(matches!(
                    m,
                    EngineMessage::AccountSettings {
                        command_id: None,
                        ..
                    }
                ));
                if let EngineMessage::AccountSettings {
                    account, settings, ..
                } = m
                    && account == "SIM-001"
                {
                    assert_eq!(settings, candidate);
                }
            }
            assert_eq!(line(&mut read).await, Some(EngineMessage::ReplayDone));
            write.shutdown().await.unwrap();
            assert_eq!(line(&mut read).await, None);
            connection.await.unwrap();
        }
    }

    #[tokio::test]
    async fn settings_burst_waits_for_commit_and_node_output_precedes_reply() {
        let (node, mut commands) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node,
            Commands::default(),
            None,
            None,
            exit,
        )
        .unwrap();
        let owner = shared.clone();
        let (peer, socket) = UnixStream::pair().unwrap();
        let task = tokio::spawn(async move {
            handle_connection(socket, &owner).await;
        });
        let (read, mut write) = peer.into_split();
        let mut read = BufReader::new(read);
        assert!(matches!(
            line(&mut read).await,
            Some(EngineMessage::Hello { .. })
        ));
        pass_barrier(&shared, &mut commands).await;
        for _ in &shared.accounts {
            assert!(matches!(
                line(&mut read).await,
                Some(EngineMessage::AccountSettings {
                    command_id: None,
                    ..
                })
            ));
        }
        assert_eq!(line(&mut read).await, Some(EngineMessage::ReplayDone));
        let after = SUBMIT.replace("5b01", "5b03");
        write
            .write_all(format!("{SUBMIT}\n{SET}\n{after}\n").as_bytes())
            .await
            .unwrap();
        // A test node handles exactly the same FIFO that the driver drains.
        assert!(matches!(
            commands.recv().await,
            Some(NodeCommand::Submit(_))
        ));
        let Some(NodeCommand::PrepareSettings {
            candidate, reply, ..
        }) = commands.recv().await
        else {
            panic!("candidate after submit")
        };
        assert_eq!(
            candidate.warnings_confirm,
            tickbrew_proto::settings::Warnings::Off
        );
        assert!(
            commands.try_recv().is_err(),
            "next submit cannot overtake prepare"
        );
        let (output, mut reports) = mpsc::unbounded_channel();
        let forward = shared.clone();
        let forwarder = tokio::spawn(async move {
            while let Some(message) = reports.recv().await {
                forward.forward_report(message);
            }
        });
        output
            .send(
                node::NodeReport {
                    message: EngineMessage::Pong { nonce: 441 },
                    snapshot: None,
                    acknowledgement: None,
                }
                .into(),
            )
            .unwrap();
        reply.send(Ok(())).unwrap();
        let Some(NodeCommand::FinishSettings {
            committed: Some(message),
            reply,
        }) = commands.recv().await
        else {
            panic!("commit")
        };
        assert!(
            commands.try_recv().is_err(),
            "next submit waits for application acknowledgement"
        );
        let EngineMessage::AccountSettings {
            settings: applied,
            command_id: Some(_),
            ..
        } = &message
        else {
            panic!("{message:?}")
        };
        assert_eq!(*applied, candidate);
        node::finish_settings(
            &mut Some(("SIM-001".into(), candidate)),
            Some(message.clone()),
            reply,
            &node::Output::Node(output.clone()),
            |_, _| {},
        );
        assert!(matches!(
            commands.recv().await,
            Some(NodeCommand::Submit(_))
        ));
        assert_eq!(
            line(&mut read).await,
            Some(EngineMessage::Pong { nonce: 441 })
        );
        assert_eq!(line(&mut read).await, Some(message));
        assert!(shared.retained.lock().unwrap().settings.iter().any(|(_,m)| matches!(m, EngineMessage::AccountSettings {command_id:None,settings,..} if *settings == candidate)));
        drop(write);
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
        drop(output);
        forwarder.await.unwrap();
    }

    #[tokio::test]
    async fn settings_closed_node_ends_connection_without_an_answer() {
        let (node, mut commands) = mpsc::unbounded_channel();
        let (exit, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node,
            Commands::default(),
            None,
            None,
            exit,
        )
        .unwrap();
        let (peer, socket) = UnixStream::pair().unwrap();
        let count = shared.accounts.len();
        let owner = Arc::clone(&shared);
        let task = tokio::spawn(async move {
            handle_connection(socket, &owner).await;
        });
        let (read, mut write) = peer.into_split();
        let mut read = BufReader::new(read);
        assert!(matches!(
            line(&mut read).await,
            Some(EngineMessage::Hello { .. })
        ));
        pass_barrier(&shared, &mut commands).await;
        for _ in 0..count {
            assert!(matches!(
                line(&mut read).await,
                Some(EngineMessage::AccountSettings {
                    command_id: None,
                    ..
                })
            ));
        }
        assert_eq!(line(&mut read).await, Some(EngineMessage::ReplayDone));
        drop(commands);
        write
            .write_all(format!("{SET}\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(line(&mut read).await, None);
        tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .unwrap()
            .unwrap();
    }
    #[test]
    fn raw_replay_clears_only_discarded_cycle_membership_even_with_reused_ids() {
        let mut retained = Retained::default();
        for (opened, closed) in [(1, Some(2)), (3, None)] {
            let position: EngineMessage = serde_json::from_value(serde_json::json!({
                "v":1,"type":"position_event","event":if closed.is_some(){"closed"}else{"opened"},
                "account":"CT-1","symbol":"SYN","position_id":"P","virtual_id":"virtual-SYN","owner":"tickbrew",
                "side":if closed.is_some(){"flat"}else{"long"},"quantity":if closed.is_some(){"0"}else{"1"},
                "avg_px_open":"100","avg_px_close":null,"realized_pnl":"0","currency":"USD",
                "ts_opened":opened,"ts_closed":closed,"ts_event":opened,"ts_init":opened
            })).unwrap();
            retained.keep_position(&position);
            let cycle: EngineMessage = serde_json::from_value(serde_json::json!({
                "v":1,"type":"virtual_position","account":"CT-1","symbol":"SYN","virtual_id":"virtual-SYN",
                "state":if closed.is_some(){"closed"}else{"open"},"side":"long","quantity":"1",
                "avg_px_open":"100","realized_pnl":"0","unrealized_pnl":null,"currency":"USD",
                "position_ids":["P"],"unknown":false,"ts_opened":opened,"ts_closed":closed,"ts_event":opened
            })).unwrap();
            retained.keep(&cycle);
        }
        retained.keep(&EngineMessage::AccountSettings {
            account: "CT-1".into(),
            command_id: None,
            settings: Default::default(),
            persisted: false,
        });
        let positions: Vec<_> = retained
            .replay()
            .filter_map(|m| match m {
                EngineMessage::PositionEvent {
                    ts_opened,
                    virtual_id,
                    ..
                } => Some((*ts_opened, virtual_id.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(positions, vec![(1, Some("virtual-SYN".into())), (3, None)]);
        assert_eq!(retained.virtuals.len(), 1);
    }

    #[tokio::test]
    async fn barrier_waits_for_node_before_replay_done() {
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let owner = Arc::clone(&shared);
        let (peer, socket) = UnixStream::pair().unwrap();
        let task = tokio::spawn(async move { handle_connection(socket, &owner).await });
        let (read, _write) = peer.into_split();
        let mut read = BufReader::new(read);
        assert!(matches!(
            line(&mut read).await,
            Some(EngineMessage::Hello { .. })
        ));
        // Before the node handles the barrier, `replay_done` (and the replay) must not arrive.
        let mut premature = String::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(80), read.read_line(&mut premature))
                .await
                .is_err(),
            "replay arrived before the node passed the barrier: {premature:?}"
        );
        assert!(
            node_rx.try_recv().is_ok(),
            "expected barrier command on node channel"
        );
        task.abort();
    }

    #[test]
    fn simulated_positions_open_and_closed_are_replayed_in_order_and_indexed() {
        use tickbrew_proto::{PositionEventKind, PositionSide};
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let make =
            |account: &str, id: &str, event, side, qty: &str, opened: u64, closed: Option<u64>| {
                EngineMessage::PositionEvent {
                    owner: tickbrew_proto::Owner::Tickbrew,
                    virtual_id: None,
                    event,
                    account: account.into(),
                    symbol: "SYN".into(),
                    position_id: id.into(),
                    side,
                    quantity: qty.into(),
                    avg_px_open: "100.25".into(),
                    venue_avg_px_open: None,
                    avg_px_close: closed.map(|_| "100.50".into()),
                    realized_pnl: "0.00".into(),
                    currency: "USD".into(),
                    ts_opened: opened,
                    ts_closed: closed,
                    ts_event: closed.unwrap_or(opened),
                    ts_init: closed.unwrap_or(opened),
                }
            };
        let open1 = make(
            "SIM-001",
            "P-1",
            PositionEventKind::Opened,
            PositionSide::Long,
            "1",
            10,
            None,
        );
        let open2 = make(
            "SIM-002",
            "P-2",
            PositionEventKind::Opened,
            PositionSide::Long,
            "2",
            20,
            None,
        );
        let closed1 = make(
            "SIM-001",
            "P-1",
            PositionEventKind::Closed,
            PositionSide::Flat,
            "0",
            10,
            Some(30),
        );
        let changed2 = make(
            "SIM-002",
            "P-2",
            PositionEventKind::Changed,
            PositionSide::Long,
            "3",
            20,
            None,
        );
        let reopened1 = make(
            "SIM-001",
            "P-1",
            PositionEventKind::Opened,
            PositionSide::Short,
            "1",
            40,
            None,
        );
        for m in [&open1, &open2, &closed1, &changed2, &reopened1] {
            shared.forward(m);
        }
        let positions: Vec<_> = shared
            .retained
            .lock()
            .unwrap()
            .replay()
            .filter(|m| matches!(m, EngineMessage::PositionEvent { .. }))
            .cloned()
            .collect();
        assert_eq!(positions, vec![closed1, changed2, reopened1]);
    }

    #[tokio::test]
    async fn barrier_orders_prior_reports_live_events_and_buffered_client_lines() {
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel();
        let forward = Arc::clone(&shared);
        let forwarder = tokio::spawn(async move {
            while let Some(report) = out_rx.recv().await {
                forward.forward_report(report);
            }
        });

        let owner = Arc::clone(&shared);
        let (peer, socket) = UnixStream::pair().unwrap();
        let conn = tokio::spawn(async move { handle_connection(socket, &owner).await });
        let (read, mut write) = peer.into_split();
        let mut read = BufReader::new(read);

        assert!(matches!(
            line(&mut read).await,
            Some(EngineMessage::Hello { .. })
        ));
        // Client sends a ping while the barrier is still waiting; it must not be lost and must be
        // answered only after `replay_done`.
        write
            .write_all(b"{\"v\":1,\"type\":\"ping\",\"nonce\":55}\n")
            .await
            .unwrap();

        let Some(NodeCommand::ReplayBarrier { reply }) =
            tokio::time::timeout(Duration::from_secs(3), node_rx.recv())
                .await
                .unwrap()
        else {
            panic!("expected barrier command");
        };

        // Report before the barrier (from a prior command/event) must be in the replay; live quote
        // queued right after the barrier must arrive once, after `replay_done`.
        let balance_before = EngineMessage::AccountBalance {
            account: "SIM-001".into(),
            currency: "USD".into(),
            balance: "999999.00".into(),
            ts_event: 10,
        };
        let live_quote = EngineMessage::Quote {
            symbol: "SYN".into(),
            account: None,
            bid: "100.00".into(),
            ask: "100.25".into(),
            bid_size: Some("10".into()),
            ask_size: Some("10".into()),
            ts_event: 20,
            ts_init: Some(20),
        };
        out_tx
            .send(node::NodeReport {
                message: balance_before.clone(),
                snapshot: None,
                acknowledgement: None,
            })
            .unwrap();
        out_tx
            .send(node::NodeReport {
                message: EngineMessage::ReplayDone,
                snapshot: None,
                acknowledgement: Some(reply),
            })
            .unwrap();
        out_tx
            .send(node::NodeReport {
                message: live_quote.clone(),
                snapshot: None,
                acknowledgement: None,
            })
            .unwrap();

        let mut received = Vec::new();
        for _ in 0..6 {
            received.push(line(&mut read).await.expect("expected line"));
        }
        assert_eq!(received[0], balance_before);
        assert!(matches!(
            received[1],
            EngineMessage::AccountSettings {
                command_id: None,
                ..
            }
        ));
        assert!(matches!(
            received[2],
            EngineMessage::AccountSettings {
                command_id: None,
                ..
            }
        ));
        assert_eq!(received[3], EngineMessage::ReplayDone);
        assert_eq!(received[4], live_quote);
        assert_eq!(received[5], EngineMessage::Pong { nonce: 55 });

        // Ensure no duplicate live event arrives.
        let mut extra = String::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(80), read.read_line(&mut extra))
                .await
                .is_err(),
            "unexpected extra line: {extra:?}"
        );
        drop(write);
        conn.await.unwrap();
        drop(out_tx);
        forwarder.await.unwrap();
    }

    #[tokio::test]
    async fn barrier_ends_on_dead_node_and_releases_slot_when_client_leaves_during_wait() {
        // 1. Node is gone before connection: hello then EOF (no replay_done), slot released.
        let (node_tx, node_rx) = mpsc::unbounded_channel();
        drop(node_rx);
        let (exit_tx, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let sock = dir.path().join("dead.sock");
        let listener = bind(&sock).unwrap();
        let acceptor = tokio::spawn(accept_loop(listener, Arc::clone(&shared)));
        let stream = UnixStream::connect(&sock).await.unwrap();
        let mut reader = BufReader::new(stream);
        let mut first = String::new();
        tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut first))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            decode_engine(&first).unwrap(),
            EngineMessage::Hello { .. }
        ));
        let mut second = String::new();
        let n = tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut second))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 0, "dead node must close without replay_done: {second:?}");
        acceptor.abort();

        // 2. Client disconnects while waiting on the barrier: single-client slot is released, and
        // its stale barrier never completes a later client's replay prematurely.
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let sock2 = dir.path().join("leave.sock");
        let listener = bind(&sock2).unwrap();
        let acceptor = tokio::spawn(accept_loop(listener, Arc::clone(&shared)));

        let client1 = UnixStream::connect(&sock2).await.unwrap();
        let mut r1 = BufReader::new(client1);
        let mut buf = String::new();
        r1.read_line(&mut buf).await.unwrap();
        assert!(matches!(
            decode_engine(&buf).unwrap(),
            EngineMessage::Hello { .. }
        ));
        let Some(NodeCommand::ReplayBarrier { reply: stale_reply }) =
            tokio::time::timeout(Duration::from_secs(3), node_rx.recv())
                .await
                .unwrap()
        else {
            panic!("expected client 1 barrier");
        };
        drop(r1);

        // Wait for the single-client slot to be released and connect client 2.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let mut r2 = loop {
            assert!(
                tokio::time::Instant::now() < deadline,
                "single-client slot was never released after client 1 left during barrier"
            );
            let s = UnixStream::connect(&sock2).await.unwrap();
            let mut r = BufReader::new(s);
            let mut l = String::new();
            r.read_line(&mut l).await.unwrap();
            match decode_engine(&l).unwrap() {
                EngineMessage::Error {
                    code: ErrorCode::Busy,
                    ..
                } => tokio::time::sleep(Duration::from_millis(10)).await,
                EngineMessage::Hello { .. } => break r,
                other => panic!("unexpected greeting: {other:?}"),
            }
        };
        let Some(NodeCommand::ReplayBarrier { reply: reply2 }) =
            tokio::time::timeout(Duration::from_secs(3), node_rx.recv())
                .await
                .unwrap()
        else {
            panic!("expected client 2 barrier");
        };

        // Forwarding client 1's stale barrier must NOT complete client 2's replay.
        shared.forward_report(node::NodeReport {
            message: EngineMessage::ReplayDone,
            snapshot: None,
            acknowledgement: Some(stale_reply),
        });
        let mut early = String::new();
        assert!(
            tokio::time::timeout(Duration::from_millis(60), r2.read_line(&mut early))
                .await
                .is_err(),
            "stale barrier completed client 2 early: {early:?}"
        );

        // Now complete client 2's own barrier.
        shared.forward_report(node::NodeReport {
            message: EngineMessage::ReplayDone,
            snapshot: None,
            acknowledgement: Some(reply2),
        });
        let mut lines = Vec::new();
        for _ in 0..3 {
            let mut l = String::new();
            tokio::time::timeout(Duration::from_secs(3), r2.read_line(&mut l))
                .await
                .unwrap()
                .unwrap();
            lines.push(decode_engine(&l).unwrap());
        }
        assert_eq!(lines.last(), Some(&EngineMessage::ReplayDone));
        acceptor.abort();
    }

    #[tokio::test]
    async fn replay_done_appears_once_last_with_empty_populated_and_restart_denials() {
        // 1. Fresh engine with no extra records (only default account_settings).
        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        let driver_shared = Arc::clone(&shared);
        let driver = tokio::spawn(async move {
            while let Some(cmd) = node_rx.recv().await {
                if let NodeCommand::ReplayBarrier { reply } = cmd {
                    driver_shared.forward_report(node::NodeReport {
                        message: EngineMessage::ReplayDone,
                        snapshot: None,
                        acknowledgement: Some(reply),
                    });
                }
            }
        });

        let read_replay = |shared: Arc<Shared>| async move {
            let (peer, socket) = UnixStream::pair().unwrap();
            let conn = tokio::spawn(async move { handle_connection(socket, &shared).await });
            let mut reader = BufReader::new(peer);
            let mut msgs = Vec::new();
            loop {
                let mut l = String::new();
                tokio::time::timeout(Duration::from_secs(3), reader.read_line(&mut l))
                    .await
                    .unwrap()
                    .unwrap();
                let msg = decode_engine(&l).unwrap();
                let done = msg == EngineMessage::ReplayDone;
                msgs.push(msg);
                if done {
                    break;
                }
            }
            let mut extra = String::new();
            assert!(
                tokio::time::timeout(Duration::from_millis(60), reader.read_line(&mut extra))
                    .await
                    .is_err(),
                "unexpected message after replay_done: {extra:?}"
            );
            drop(reader);
            tokio::time::timeout(Duration::from_secs(3), conn)
                .await
                .unwrap()
                .unwrap();
            msgs
        };

        let empty = read_replay(Arc::clone(&shared)).await;
        assert!(matches!(empty.first(), Some(EngineMessage::Hello { .. })));
        assert_eq!(empty.last(), Some(&EngineMessage::ReplayDone));
        assert_eq!(
            empty
                .iter()
                .filter(|m| matches!(m, EngineMessage::ReplayDone))
                .count(),
            1
        );

        // 2. Populated with balance, position, order_snapshot, external_order.
        shared.forward(&EngineMessage::AccountBalance {
            account: "SIM-001".into(),
            currency: "USD".into(),
            balance: "1000000.00".into(),
            ts_event: 1,
        });
        shared.forward(&EngineMessage::PositionEvent {
            owner: tickbrew_proto::Owner::Tickbrew,
            virtual_id: None,
            event: tickbrew_proto::PositionEventKind::Opened,
            account: "SIM-001".into(),
            symbol: "SYN".into(),
            position_id: "P-1".into(),
            side: tickbrew_proto::PositionSide::Long,
            quantity: "1".into(),
            avg_px_open: "100.25".into(),
            venue_avg_px_open: None,
            avg_px_close: None,
            realized_pnl: "0.00".into(),
            currency: "USD".into(),
            ts_opened: 2,
            ts_closed: None,
            ts_event: 2,
            ts_init: 2,
        });
        let populated = read_replay(Arc::clone(&shared)).await;
        assert_eq!(populated.last(), Some(&EngineMessage::ReplayDone));
        assert_eq!(
            populated
                .iter()
                .filter(|m| matches!(m, EngineMessage::ReplayDone))
                .count(),
            1
        );
        assert!(
            populated
                .iter()
                .any(|m| matches!(m, EngineMessage::PositionEvent { .. }))
        );

        // 3. With a startup `stopped: restart` denial pair, replay_done comes right after it.
        let primary_snap = decode_engine(r#"{"v":1,"type":"order_snapshot","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"primary","venue_order_id":null,"side":"sell","order_type":"market","quantity":"1","price":null,"trigger_price":null,"status":"released","filled_qty":"0","avg_px":null,"custody":"venue","stop_in_market":null,"reduce_only":false,"ts_event":2,"ts_init":2}"#).unwrap();
        let primary_denied = decode_engine(r#"{"v":1,"type":"order_event","event":"denied","status":"denied","command_id":"cmd","account":"SIM-001","symbol":"SYN","client_order_id":"primary","reason":"stopped: restart","ts_event":3,"ts_init":3}"#).unwrap();
        let mut terminal_snap = serde_json::to_value(&primary_snap).unwrap();
        terminal_snap["status"] = "denied".into();
        shared.forward_report(node::NodeReport {
            message: primary_snap.clone(),
            snapshot: None,
            acknowledgement: None,
        });
        shared.forward_report(node::NodeReport {
            message: primary_denied.clone(),
            snapshot: Some(serde_json::from_value(terminal_snap).unwrap()),
            acknowledgement: None,
        });

        let with_denials = read_replay(Arc::clone(&shared)).await;
        assert_eq!(with_denials.last(), Some(&EngineMessage::ReplayDone));
        assert_eq!(
            with_denials
                .iter()
                .filter(|m| matches!(m, EngineMessage::ReplayDone))
                .count(),
            1
        );
        let len = with_denials.len();
        assert_eq!(with_denials[len - 3], primary_snap);
        assert_eq!(with_denials[len - 2], primary_denied);
        assert_eq!(with_denials[len - 1], EngineMessage::ReplayDone);
        driver.abort();
    }

    #[tokio::test]
    async fn cancel_order_buffered_before_reset_during_barrier_is_handled() {
        const ORDER: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b0f";
        const CANCEL: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b01";
        const CLIENT_ORDER: &str = "O-1";

        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        {
            let mut registry = shared.registry();
            registry.commands.insert(
                node::command_key(ORDER),
                CommandEntry {
                    kind: CommandKind::Submit,
                    client_order_id: CLIENT_ORDER.into(),
                },
            );
            registry.orders.insert(
                CLIENT_ORDER.into(),
                OrderRecord {
                    account: "SIM-001".into(),
                    symbol: "SYN".into(),
                    order_type: tickbrew_proto::OrderType::Limit,
                    closed: false,
                    cancel: None,
                    modify: None,
                    converting: false,
                    closes_position: None,
                    close_origin: CloseOrigin::Client,
                    command_id: ORDER.into(),
                },
            );
        }
        let owner = Arc::clone(&shared);
        let (mut peer, socket) = UnixStream::pair().unwrap();
        let conn = tokio::spawn(async move { handle_connection(socket, &owner).await });

        let Some(NodeCommand::ReplayBarrier { reply }) =
            tokio::time::timeout(Duration::from_secs(3), node_rx.recv())
                .await
                .unwrap()
        else {
            panic!("expected barrier command");
        };
        // Wait until `hello` is sitting unread in the peer's receive buffer so closing the peer
        // delivers ECONNRESET rather than a clean EOF after the buffered cancel line.
        tokio::time::timeout(Duration::from_secs(3), peer.readable())
            .await
            .unwrap()
            .unwrap();

        let cancel = tickbrew_proto::encode_gateway(&GatewayMessage::CancelOrder {
            command_id: CANCEL.into(),
            account: "SIM-001".into(),
            order_command_id: ORDER.into(),
        })
        .unwrap();
        peer.write_all(format!("{cancel}\n").as_bytes())
            .await
            .unwrap();
        peer.flush().await.unwrap();
        drop(peer);

        // Let the connection task read both the cancel line and the reset error before the barrier passes.
        tokio::time::sleep(Duration::from_millis(50)).await;

        shared.forward_report(node::NodeReport {
            message: EngineMessage::ReplayDone,
            snapshot: None,
            acknowledgement: Some(reply),
        });

        let cmd = tokio::time::timeout(Duration::from_secs(3), node_rx.recv())
            .await
            .expect("cancel_order must be dispatched after barrier")
            .expect("node channel stays open");
        assert!(
            matches!(
                cmd,
                NodeCommand::Cancel(ref spec)
                    if spec.command_id == CANCEL && spec.client_order_id == CLIENT_ORDER
            ),
            "expected NodeCommand::Cancel for {CANCEL}/{CLIENT_ORDER}, got {cmd:?}"
        );
        tokio::time::timeout(Duration::from_secs(3), conn)
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn remembered_state_replaces_refusal_on_acceptance_and_never_grows_on_repeats() {
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        const CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b61";
        // Refused twice with no client connected -> still one entry with latest refusal.
        shared.forward_report(node::NodeEvent::Refusal {
            message: Box::new(EngineMessage::Error {
                command_id: Some(CMD.into()),
                code: ErrorCode::UnknownSymbol,
                message: "first refusal".into(),
            }),
            meta: node::RefusalMeta {
                accounts: vec!["SIM-001".into()],
                kind: CommandKind::Submit,
            },
        });
        shared.forward_report(node::NodeEvent::Refusal {
            message: Box::new(EngineMessage::Error {
                command_id: Some(CMD.into()),
                code: ErrorCode::MixedPosition,
                message: "second refusal".into(),
            }),
            meta: node::RefusalMeta {
                accounts: vec!["SIM-001".into()],
                kind: CommandKind::Submit,
            },
        });
        assert_eq!(shared.retained.lock().unwrap().remembered.len(), 1);
        let ans = shared.test_query_lines(node::QueryAnswer {
            command_id: CMD.into(),
            account: "SIM-001".into(),
            is_market_query: false,
            wrong_kind: false,
            other_account: false,
            reserved_for_account: false,
            in_progress: false,
            snapshots: Vec::new(),
            closed_orders: Vec::new(),
            missing_plan_legs: false,
            last_ts_event: 0,
        });
        assert!(
            matches!(
                ans.as_slice(),
                [EngineMessage::CommandStatus {
                    state: CommandState::Refused,
                    code: Some(ErrorCode::MixedPosition),
                    message: Some(m),
                    ..
                }] if m == "second refusal"
            ),
            "{ans:?}"
        );

        // Now accepted -> refusal cleared; repeated netting_status/conversion lines never grow history.
        shared.forward(&EngineMessage::CommandReceived {
            command_id: CMD.into(),
            client_order_id: String::new(),
            duplicate: false,
        });
        // A later refusal call (e.g. a conflicting command reusing CMD) never overwrites the started command.
        shared.record_refusal(
            CMD,
            RefusalScope::One("SIM-001".into()),
            RememberedKind::Queryable,
            ErrorCode::InvalidValue,
            "conflict must not overwrite",
        );
        for ts in [10u64, 20, 30] {
            shared.forward(&EngineMessage::NettingStatus {
                command_id: CMD.into(),
                account: "SIM-001".into(),
                legs: vec![
                    tickbrew_proto::NettingStatusLeg {
                        client_order_id: "O-1".into(),
                        status: NettingLegStatus::Unknown,
                    },
                    tickbrew_proto::NettingStatusLeg {
                        client_order_id: "O-2".into(),
                        status: NettingLegStatus::NotSent,
                    },
                ],
                stopped: Some("deadline".into()),
                ts_event: ts,
            });
        }
        {
            let retained = shared.retained.lock().unwrap();
            let entry = &retained.remembered[&node::command_key(CMD)];
            assert!(entry.refusal.is_none());
            assert_eq!(entry.netting_status.as_ref().unwrap().legs.len(), 2);
            assert_eq!(entry.netting_status.as_ref().unwrap().ts_event, 30);
        }

        // When O-1 is now closed (settled), query omits O-1 from netting_status and keeps O-2 (NotSent) + stopped.
        let closed_snap = tickbrew_proto::decode_engine(&format!(
            r#"{{"v":1,"type":"order_snapshot","command_id":"{CMD}","account":"SIM-001","symbol":"SYN","client_order_id":"O-1","venue_order_id":null,"side":"sell","order_type":"market","quantity":"1","price":null,"trigger_price":null,"status":"filled","filled_qty":"1","avg_px":"100.00","custody":"venue","stop_in_market":null,"reduce_only":true,"closes_position":"P-1","ts_event":31,"ts_init":31}}"#
        ))
        .unwrap();
        let settled = shared.test_query_lines(node::QueryAnswer {
            command_id: CMD.into(),
            account: "SIM-001".into(),
            is_market_query: false,
            wrong_kind: false,
            other_account: false,
            reserved_for_account: true,
            in_progress: false,
            snapshots: vec![closed_snap],
            closed_orders: vec!["O-1".into()],
            missing_plan_legs: false,
            last_ts_event: 0,
        });
        assert!(
            matches!(
                settled.as_slice(),
                [
                    EngineMessage::OrderSnapshot { client_order_id, .. },
                    EngineMessage::NettingStatus { legs, stopped: Some(stopped), .. },
                    EngineMessage::CommandStatus { state: CommandState::Done, .. }
                ] if client_order_id == "O-1"
                    && legs.len() == 1
                    && legs[0].client_order_id == "O-2"
                    && legs[0].status == NettingLegStatus::NotSent
                    && stopped == "deadline"
            ),
            "{settled:?}"
        );

        // Reserved and not started yet -> in_progress.
        const RESERVED: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b62";
        let reserved = shared.test_query_lines(node::QueryAnswer {
            command_id: RESERVED.into(),
            account: "SIM-001".into(),
            is_market_query: false,
            wrong_kind: false,
            other_account: false,
            reserved_for_account: true,
            in_progress: false,
            snapshots: Vec::new(),
            closed_orders: Vec::new(),
            missing_plan_legs: false,
            last_ts_event: 0,
        });
        assert_eq!(
            reserved,
            vec![EngineMessage::CommandStatus {
                command_id: RESERVED.into(),
                account: "SIM-001".into(),
                state: CommandState::InProgress,
                code: None,
                message: None,
            }]
        );
    }

    #[test]
    fn non_queryable_refusal_never_replaces_remembered_submit_refusal() {
        let (node_tx, _node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();
        const CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b83";

        // Submit X is refused.
        shared.record_refusal(
            CMD,
            RefusalScope::One("SIM-001".into()),
            RememberedKind::Queryable,
            ErrorCode::UnknownSymbol,
            "symbol BAD is not configured",
        );
        // Cancel with the same id X is then refused (both directly and via NodeEvent::Refusal).
        shared.record_refusal(
            CMD,
            RefusalScope::One("SIM-001".into()),
            RememberedKind::Other,
            ErrorCode::UnknownOrder,
            "unknown order",
        );
        shared.forward_report(node::NodeEvent::Refusal {
            message: Box::new(EngineMessage::Error {
                command_id: Some(CMD.into()),
                code: ErrorCode::InvalidState,
                message: "order is closed".into(),
            }),
            meta: node::RefusalMeta {
                accounts: vec!["SIM-001".into()],
                kind: CommandKind::Cancel,
            },
        });

        let ans = shared.test_query_lines(node::QueryAnswer {
            command_id: CMD.into(),
            account: "SIM-001".into(),
            is_market_query: false,
            wrong_kind: false,
            other_account: false,
            reserved_for_account: false,
            in_progress: false,
            snapshots: Vec::new(),
            closed_orders: Vec::new(),
            missing_plan_legs: false,
            last_ts_event: 0,
        });
        assert_eq!(
            ans,
            vec![EngineMessage::CommandStatus {
                command_id: CMD.into(),
                account: "SIM-001".into(),
                state: CommandState::Refused,
                code: Some(ErrorCode::UnknownSymbol),
                message: Some("symbol BAD is not configured".into()),
            }]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connection_send_does_not_interleave_query_command_answer() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

        let (node_tx, mut node_rx) = mpsc::unbounded_channel();
        let (exit_tx, _exit_rx) = mpsc::unbounded_channel();
        let shared = Shared::new(
            EngineConfig::dev(),
            node_tx,
            Commands::default(),
            None,
            None,
            exit_tx,
        )
        .unwrap();

        let node_shared = Arc::clone(&shared);
        let node_task = tokio::spawn(async move {
            while let Some(cmd) = node_rx.recv().await {
                if let NodeCommand::ReplayBarrier { reply } = cmd {
                    node_shared.forward_report(node::NodeReport {
                        message: EngineMessage::ReplayDone,
                        snapshot: None,
                        acknowledgement: Some(reply),
                    });
                }
            }
        });

        let (client_stream, server_stream) = UnixStream::pair().unwrap();
        let conn_shared = Arc::clone(&shared);
        let conn_task = tokio::spawn(async move {
            handle_connection(server_stream, &conn_shared).await;
        });

        let (client_read, mut client_write) = client_stream.into_split();
        let mut reader = BufReader::new(client_read);
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await.unwrap();
            assert!(n > 0, "connection closed before replay_done");
            if matches!(
                tickbrew_proto::decode_engine(&line).unwrap(),
                EngineMessage::ReplayDone
            ) {
                break;
            }
        }

        // Phase 1 (deterministic): hold `shared.client` on an OS thread (never across an `.await`
        // on a Tokio worker) for 100 ms while sending a Ping. Because the connection's `send`
        // closure acquires `shared.client`, the Pong cannot arrive until the lock is released.
        {
            let lock_shared = Arc::clone(&shared);
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            let holder = std::thread::spawn(move || {
                let _guard = lock_shared.client.lock().unwrap();
                let _ = locked_tx.send(());
                std::thread::sleep(Duration::from_millis(100));
            });
            locked_rx.await.unwrap();
            let started = std::time::Instant::now();
            let ping = format!(
                "{}\n",
                tickbrew_proto::encode_gateway(&GatewayMessage::Ping { nonce: 1 }).unwrap()
            );
            client_write.write_all(ping.as_bytes()).await.unwrap();
            line.clear();
            let n = tokio::time::timeout(Duration::from_secs(2), reader.read_line(&mut line))
                .await
                .expect("pong after releasing lock")
                .unwrap();
            let elapsed = started.elapsed();
            holder.join().unwrap();
            assert!(n > 0);
            assert_eq!(
                tickbrew_proto::decode_engine(&line).unwrap(),
                EngineMessage::Pong { nonce: 1 }
            );
            assert!(
                elapsed >= Duration::from_millis(60),
                "connection send returned Pong in {elapsed:?} while shared.client lock was held for 100ms"
            );
        }

        // Phase 2 (concurrent race): flood Pings through the connection's `send` while another OS
        // thread emits multi-line `answer_query` responses; no Pong may ever land between the lines
        // of an answer.
        const CMD: &str = "0b9c3f2e-5d4a-4e1b-9c7a-1f2e3d4c5b84";
        const SNAPS_PER_ANSWER: usize = 24;
        const ANSWERS: usize = 100;
        const PINGS: u64 = 400;
        let template_snaps: Vec<EngineMessage> = (0..SNAPS_PER_ANSWER)
            .map(|i| {
                tickbrew_proto::decode_engine(&format!(
                    r#"{{"v":1,"type":"order_snapshot","command_id":"{CMD}","account":"SIM-001","symbol":"SYN","client_order_id":"O-{i:02}","venue_order_id":null,"side":"buy","order_type":"market","quantity":"1","price":null,"trigger_price":null,"status":"filled","filled_qty":"1","avg_px":"100.00","custody":"venue","stop_in_market":null,"reduce_only":false,"closes_position":null,"ts_event":10,"ts_init":10}}"#
                ))
                .unwrap()
            })
            .collect();

        let query_shared = Arc::clone(&shared);
        let query_thread = std::thread::spawn(move || {
            for _ in 0..ANSWERS {
                query_shared.answer_query(node::QueryAnswer {
                    command_id: CMD.into(),
                    account: "SIM-001".into(),
                    is_market_query: false,
                    wrong_kind: false,
                    other_account: false,
                    reserved_for_account: false,
                    in_progress: false,
                    snapshots: template_snaps.clone(),
                    closed_orders: Vec::new(),
                    missing_plan_legs: false,
                    last_ts_event: 10,
                });
            }
        });

        let mut ping_payload = String::new();
        for nonce in 1000..1000 + PINGS {
            ping_payload.push_str(
                &tickbrew_proto::encode_gateway(&GatewayMessage::Ping { nonce }).unwrap(),
            );
            ping_payload.push('\n');
        }
        let writer_task = tokio::spawn(async move {
            client_write
                .write_all(ping_payload.as_bytes())
                .await
                .unwrap();
            client_write
        });

        let mut seen_answers = 0usize;
        let mut seen_pongs = 0u64;
        let mut in_answer_snaps = 0usize;
        while seen_answers < ANSWERS || seen_pongs < PINGS {
            line.clear();
            let n = tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut line))
                .await
                .expect("timed out reading concurrent lines")
                .unwrap();
            assert!(n > 0, "socket closed early");
            match tickbrew_proto::decode_engine(&line).unwrap() {
                EngineMessage::OrderSnapshot { command_id, .. } if command_id == CMD => {
                    in_answer_snaps += 1;
                }
                EngineMessage::CommandStatus {
                    command_id,
                    state: CommandState::Done,
                    ..
                } if command_id == CMD => {
                    assert_eq!(
                        in_answer_snaps, SNAPS_PER_ANSWER,
                        "expected {SNAPS_PER_ANSWER} snapshots before command_status"
                    );
                    in_answer_snaps = 0;
                    seen_answers += 1;
                }
                EngineMessage::Pong { .. } => {
                    assert_eq!(
                        in_answer_snaps, 0,
                        "connection send interleaved a Pong after {in_answer_snaps} snapshots inside a query_command answer"
                    );
                    seen_pongs += 1;
                }
                other => panic!("unexpected wire line: {other:?}"),
            }
        }

        query_thread.join().unwrap();
        let client_write = writer_task.await.unwrap();
        drop(client_write);
        drop(reader);
        let _ = conn_task.await;
        node_task.abort();
    }
}
