//! Append-only JSONL audit record (`control.jsonl`) shared across processes (`docs/client-control.md` § Record).
//!
//! All record types are closed or strictly validated so no token, request body, or view content
//! can be written to the record.

use std::{
    fmt, io,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use super::{
    rights::{ControlOperation, RequiredRight},
    settings::AgentName,
};

const MAX_VIEW_ID_LEN: usize = 64;
const MAX_WORKSPACE_SEGMENT_LEN: usize = 512;
/// A path with this many hex digits in a row may carry the confirmation of a panic close, which has 32, or a token,
/// which has 64. What the client itself names has fewer: a hyphenated UUID has 12.
const HEX_RUN_LIMIT: usize = 32;

/// Event class of a control record line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordEvent {
    Connection,
    Refusal,
    Dispatched,
    Outcome,
    /// Lines that a client could not keep while they waited to be written.
    Lost,
}

/// Closed set of recordable control operations (cannot carry bodies or arbitrary strings).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordOperation {
    Connect,
    Read,
    Watch,
    Apply,
    SelectAccount,
    Retry,
    FocusView,
    SelectLinkGroup,
    SetTheme,
    SetInterval,
    SetOrderFilter,
    SetShowClosed,
    DismissRestartNotice,
    CloseSymbolSearch,
    CloseConnectForm,
    SetRange,
    FollowLatest,
    ClxOpen,
    ClxCancel,
    ClxConfirm,
    ClxDismiss,
    Unknown,
}

impl From<ControlOperation> for RecordOperation {
    fn from(op: ControlOperation) -> Self {
        match op {
            ControlOperation::ReadRoot
            | ControlOperation::ReadSession
            | ControlOperation::ReadWindow
            | ControlOperation::ReadWorkspace
            | ControlOperation::ReadWorkspaceView
            | ControlOperation::ReadView(_)
            | ControlOperation::ReadClx
            | ControlOperation::ReadScreenTree
            | ControlOperation::ReadScreenFrame => Self::Read,
            ControlOperation::SelectAccount => Self::SelectAccount,
            ControlOperation::Retry => Self::Retry,
            ControlOperation::FocusView => Self::FocusView,
            ControlOperation::SelectLinkGroup => Self::SelectLinkGroup,
            ControlOperation::SetTheme => Self::SetTheme,
            ControlOperation::SetInterval => Self::SetInterval,
            ControlOperation::SetOrderFilter => Self::SetOrderFilter,
            ControlOperation::SetShowClosed => Self::SetShowClosed,
            ControlOperation::DismissRestartNotice => Self::DismissRestartNotice,
            ControlOperation::CloseSymbolSearch => Self::CloseSymbolSearch,
            ControlOperation::CloseConnectForm => Self::CloseConnectForm,
            ControlOperation::SetRange => Self::SetRange,
            ControlOperation::FollowLatest => Self::FollowLatest,
            ControlOperation::ClxOpen => Self::ClxOpen,
            ControlOperation::ClxCancel => Self::ClxCancel,
            ControlOperation::ClxConfirm => Self::ClxConfirm,
            ControlOperation::ClxDismiss => Self::ClxDismiss,
        }
    }
}

/// Closed set of recordable results/outcomes (cannot carry response content or secrets).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordResult {
    Connected,
    Dispatched,
    Ok,
    Forbidden,
    Conflict,
    Invalid,
    Unsupported,
    Unavailable,
    Unknown,
    AuthFailed,
    SettingsInvalid,
    SettingsMissing,
    RateLimited,
    RecordFailed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordPathInner {
    ClientRoot,
    ClientSession,
    ClientWindow,
    ClientClx,
    ClientScreenTree,
    ClientScreenFrame,
    ClientView(String),
    Workspace {
        owner: String,
        name: String,
    },
    WorkspaceView {
        owner: String,
        name: String,
        view_id: String,
    },
    Unknown,
}

/// Strictly validated control path for audit lines.
///
/// Unrecognized or malformed paths collapse to [`RecordPath::unknown`] so arbitrary strings,
/// tokens, or request bodies cannot leak into `control.jsonl`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordPath(RecordPathInner);

fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Returns `true` if `text` contains a contiguous run of [`HEX_RUN_LIMIT`] or more ASCII hex digits
/// (in any letter case) after percent-decoding `%XX` escapes.
fn contains_hex_run(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0;
    let mut run = 0usize;
    while i < bytes.len() {
        let decoded = if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                decode_hex_nibble(bytes[i + 1]),
                decode_hex_nibble(bytes[i + 2]),
            ) {
            i += 3;
            (hi << 4) | lo
        } else {
            let b = bytes[i];
            i += 1;
            b
        };
        if decoded.is_ascii_hexdigit() {
            run += 1;
            if run >= HEX_RUN_LIMIT {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

fn is_valid_view_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_VIEW_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        && !contains_hex_run(id)
}

fn is_valid_workspace_segment(seg: &str) -> bool {
    !seg.is_empty()
        && seg.len() <= MAX_WORKSPACE_SEGMENT_LEN
        && seg != "."
        && seg != ".."
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'%'))
        && !contains_hex_run(seg)
}

impl RecordPath {
    pub const fn client_root() -> Self {
        Self(RecordPathInner::ClientRoot)
    }

    pub const fn client_session() -> Self {
        Self(RecordPathInner::ClientSession)
    }

    pub const fn client_window() -> Self {
        Self(RecordPathInner::ClientWindow)
    }

    pub const fn client_clx() -> Self {
        Self(RecordPathInner::ClientClx)
    }

    pub const fn client_screen_tree() -> Self {
        Self(RecordPathInner::ClientScreenTree)
    }

    pub const fn client_screen_frame() -> Self {
        Self(RecordPathInner::ClientScreenFrame)
    }

    pub fn client_view(view_id: &str) -> Option<Self> {
        if is_valid_view_id(view_id) {
            Some(Self(RecordPathInner::ClientView(view_id.to_owned())))
        } else {
            None
        }
    }

    pub fn workspace(owner: &str, name: &str) -> Option<Self> {
        if is_valid_workspace_segment(owner) && is_valid_workspace_segment(name) {
            Some(Self(RecordPathInner::Workspace {
                owner: owner.to_owned(),
                name: name.to_owned(),
            }))
        } else {
            None
        }
    }

    pub fn workspace_view(owner: &str, name: &str, view_id: &str) -> Option<Self> {
        if is_valid_workspace_segment(owner)
            && is_valid_workspace_segment(name)
            && is_valid_view_id(view_id)
        {
            Some(Self(RecordPathInner::WorkspaceView {
                owner: owner.to_owned(),
                name: name.to_owned(),
                view_id: view_id.to_owned(),
            }))
        } else {
            None
        }
    }

    pub const fn unknown() -> Self {
        Self(RecordPathInner::Unknown)
    }

    /// Parses a wire path into a [`RecordPath`], collapsing any unrecognized or invalid path to `Unknown`.
    pub fn parse(raw: &str) -> Self {
        match raw {
            "client:/" => return Self::client_root(),
            "client:/session" => return Self::client_session(),
            "client:/window" => return Self::client_window(),
            "client:/clx" => return Self::client_clx(),
            "client:/screen/tree" => return Self::client_screen_tree(),
            "client:/screen/frame" => return Self::client_screen_frame(),
            _ => {}
        }

        if let Some(view_id) = raw.strip_prefix("client:/views/") {
            return Self::client_view(view_id).unwrap_or_else(Self::unknown);
        }

        if let Some(rest) = raw.strip_prefix("workspaces:/") {
            let parts: Vec<&str> = rest.split('/').collect();
            return match parts.as_slice() {
                [owner, name] => Self::workspace(owner, name).unwrap_or_else(Self::unknown),
                [owner, name, "views", view_id] => {
                    Self::workspace_view(owner, name, view_id).unwrap_or_else(Self::unknown)
                }
                _ => Self::unknown(),
            };
        }

        Self::unknown()
    }
}

impl fmt::Display for RecordPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            RecordPathInner::ClientRoot => f.write_str("client:/"),
            RecordPathInner::ClientSession => f.write_str("client:/session"),
            RecordPathInner::ClientWindow => f.write_str("client:/window"),
            RecordPathInner::ClientClx => f.write_str("client:/clx"),
            RecordPathInner::ClientScreenTree => f.write_str("client:/screen/tree"),
            RecordPathInner::ClientScreenFrame => f.write_str("client:/screen/frame"),
            RecordPathInner::ClientView(id) => write!(f, "client:/views/{id}"),
            RecordPathInner::Workspace { owner, name } => {
                write!(f, "workspaces:/{owner}/{name}")
            }
            RecordPathInner::WorkspaceView {
                owner,
                name,
                view_id,
            } => write!(f, "workspaces:/{owner}/{name}/views/{view_id}"),
            RecordPathInner::Unknown => f.write_str("<unknown>"),
        }
    }
}

impl Serialize for RecordPath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for RecordPath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        if raw == "<unknown>" {
            return Ok(Self::unknown());
        }
        let parsed = Self::parse(&raw);
        if matches!(parsed.0, RecordPathInner::Unknown) {
            return Err(de::Error::custom("invalid record path"));
        }
        Ok(parsed)
    }
}

/// One audit record entry written as a single JSON line in `control.jsonl`.
///
/// Contains only structured metadata: no token, no request body, and no response content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordEntry {
    /// Wall-clock timestamp in integer nanoseconds since Unix epoch.
    pub time: u64,
    /// Client process ID (`std::process::id()`).
    pub client: u32,
    /// Event kind (`connection`, `refusal`, `dispatched`, `outcome`).
    pub event: RecordEvent,
    /// Authenticated agent name, or `None` for unauthenticated connection refusals.
    pub agent: Option<AgentName>,
    /// Target path, or `None` for connection-level events.
    pub path: Option<RecordPath>,
    /// Named control operation.
    pub operation: RecordOperation,
    /// Rights required/used by the operation.
    pub rights_used: Vec<RequiredRight>,
    /// Result or outcome of the event.
    pub result: RecordResult,
    /// Of a [`RecordEvent::Lost`] line: how many lines are not in the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lost: Option<u64>,
}

impl RecordEntry {
    /// Current wall-clock time in integer nanoseconds since Unix epoch.
    pub fn now_ns() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
            .unwrap_or(0)
    }

    pub fn connection(
        time: u64,
        client: u32,
        agent: Option<AgentName>,
        result: RecordResult,
    ) -> Self {
        Self {
            time,
            client,
            event: RecordEvent::Connection,
            agent,
            path: None,
            operation: RecordOperation::Connect,
            rights_used: Vec::new(),
            result,
            lost: None,
        }
    }

    pub fn refusal(
        time: u64,
        client: u32,
        agent: Option<AgentName>,
        path: Option<RecordPath>,
        operation: RecordOperation,
        rights_used: Vec<RequiredRight>,
        result: RecordResult,
    ) -> Self {
        Self {
            time,
            client,
            event: RecordEvent::Refusal,
            agent,
            path,
            operation,
            rights_used,
            result,
            lost: None,
        }
    }

    pub fn dispatched(
        time: u64,
        client: u32,
        agent: AgentName,
        path: RecordPath,
        operation: RecordOperation,
        rights_used: Vec<RequiredRight>,
    ) -> Self {
        Self {
            time,
            client,
            event: RecordEvent::Dispatched,
            agent: Some(agent),
            path: Some(path),
            operation,
            rights_used,
            result: RecordResult::Dispatched,
            lost: None,
        }
    }

    pub fn outcome(
        time: u64,
        client: u32,
        agent: AgentName,
        path: RecordPath,
        operation: RecordOperation,
        rights_used: Vec<RequiredRight>,
        result: RecordResult,
    ) -> Self {
        Self {
            time,
            client,
            event: RecordEvent::Outcome,
            agent: Some(agent),
            path: Some(path),
            operation,
            rights_used,
            result,
            lost: None,
        }
    }
}

impl RecordEntry {
    /// Says that `count` lines of a client are not in the record.
    pub fn lost(time: u64, client: u32, count: u64) -> Self {
        Self {
            time,
            client,
            event: RecordEvent::Lost,
            agent: None,
            path: None,
            operation: RecordOperation::Unknown,
            rights_used: Vec::new(),
            result: RecordResult::RecordFailed,
            lost: Some(count),
        }
    }
}

/// Error returned when appending to `control.jsonl`.
#[derive(Debug)]
pub enum RecordError {
    /// File or directory failed owner, mode, symlink, or regular-file checks.
    Invalid(String),
    /// Control record files are not supported on this platform.
    Unsupported,
    /// An underlying OS I/O or serialization error.
    Io(io::Error),
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(msg) => write!(f, "invalid control record: {msg}"),
            Self::Unsupported => {
                f.write_str("control record file is not supported on this platform")
            }
            Self::Io(err) => write!(f, "control record I/O error: {err}"),
        }
    }
}

impl std::error::Error for RecordError {}

/// Multi-process locked writer for `control.jsonl`.
#[derive(Debug, Clone)]
pub struct ControlRecord {
    path: PathBuf,
}

impl ControlRecord {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one complete JSON line under a cross-process exclusive lock, waiting for the lock.
    ///
    /// - Enforces the same directory and file owner/mode/no-link rules as `control.json`.
    /// - If the existing file ends without a trailing `\n` (a line cut by a crash), writes a
    ///   separating `\n` first so the new line is never spoiled.
    /// - When `entry.event == RecordEvent::Dispatched`, calls `sync_all()` on the file (and syncs
    ///   the parent directory if newly created) and returns any error so the caller can refuse.
    #[cfg(unix)]
    pub fn append(&self, entry: &RecordEntry) -> Result<(), RecordError> {
        use std::os::fd::AsFd;

        use super::unix_fs::acquire_private_lock;

        let (dir_fd, lock_name) = self.open_for_lock()?;
        let lock = acquire_private_lock(dir_fd.as_fd(), &lock_name, "control record")
            .map_err(map_fs_err)?;
        LockedRecord {
            record: self,
            dir_fd,
            _lock: lock,
        }
        .append(entry)
    }

    /// Takes the lock of the record without waiting for it: `None` while another holds it. With the lock held, what
    /// is left to do is to write.
    #[cfg(unix)]
    pub fn try_lock(&self) -> Result<Option<LockedRecord<'_>>, RecordError> {
        use std::os::fd::AsFd;

        use super::unix_fs::try_acquire_private_lock;

        let (dir_fd, lock_name) = self.open_for_lock()?;
        let lock = try_acquire_private_lock(dir_fd.as_fd(), &lock_name, "control record")
            .map_err(map_fs_err)?;
        Ok(lock.map(|lock| LockedRecord {
            record: self,
            dir_fd,
            _lock: lock,
        }))
    }

    /// The directory of the record, checked, and the name of its lock file.
    #[cfg(unix)]
    fn open_for_lock(&self) -> Result<(std::os::fd::OwnedFd, std::ffi::OsString), RecordError> {
        use super::unix_fs::ensure_private_dir;
        use crate::workspace_file::parent_dir;

        let Some(file_name) = self.path.file_name() else {
            return Err(RecordError::Invalid(
                "control record path must have a file name".to_owned(),
            ));
        };
        let (dir_fd, _dir_stat) =
            ensure_private_dir(parent_dir(&self.path), "control record").map_err(map_fs_err)?;
        let mut lock_name = file_name.to_owned();
        lock_name.push(".lock");
        Ok((dir_fd, lock_name))
    }

    #[cfg(not(unix))]
    pub fn append(&self, _entry: &RecordEntry) -> Result<(), RecordError> {
        Err(RecordError::Unsupported)
    }
}

/// The record with its lock held.
#[cfg(unix)]
#[derive(Debug)]
pub struct LockedRecord<'a> {
    record: &'a ControlRecord,
    dir_fd: std::os::fd::OwnedFd,
    _lock: std::fs::File,
}

#[cfg(unix)]
impl LockedRecord<'_> {
    /// Writes one line and releases the lock, as [`ControlRecord::append`] does.
    pub fn append(self, entry: &RecordEntry) -> Result<(), RecordError> {
        use std::io::{Read, Seek, SeekFrom, Write};
        use std::os::fd::AsFd;

        use super::unix_fs::open_or_create_private_rw_file;
        use crate::workspace_file::{parent_dir, sync_dir_result};

        let Some(file_name) = self.record.path.file_name() else {
            return Err(RecordError::Invalid(
                "control record path must have a file name".to_owned(),
            ));
        };
        let parent = parent_dir(&self.record.path);

        let (mut file, stat, created) =
            open_or_create_private_rw_file(self.dir_fd.as_fd(), file_name, "control record")
                .map_err(map_fs_err)?;

        let needs_leading_newline = if stat.st_size > 0 {
            file.seek(SeekFrom::End(-1)).map_err(RecordError::Io)?;
            let mut last = [0u8; 1];
            file.read_exact(&mut last).map_err(RecordError::Io)?;
            last[0] != b'\n'
        } else {
            false
        };

        let json = serde_json::to_vec(entry)
            .map_err(|e| RecordError::Io(io::Error::new(io::ErrorKind::InvalidData, e)))?;
        let mut buf = Vec::with_capacity(json.len() + 2);
        if needs_leading_newline {
            buf.push(b'\n');
        }
        buf.extend_from_slice(&json);
        buf.push(b'\n');

        file.seek(SeekFrom::End(0)).map_err(RecordError::Io)?;
        file.write_all(&buf).map_err(RecordError::Io)?;

        if entry.event == RecordEvent::Dispatched {
            file.sync_all().map_err(RecordError::Io)?;
            if created {
                sync_dir_result(parent).map_err(RecordError::Io)?;
            }
        } else if created {
            let _ = sync_dir_result(parent);
        }

        Ok(())
    }
}

#[cfg(unix)]
fn map_fs_err(err: super::unix_fs::FsCheckError) -> RecordError {
    match err {
        super::unix_fs::FsCheckError::Invalid(reason) => RecordError::Invalid(reason),
        super::unix_fs::FsCheckError::Io(io_err) => RecordError::Io(io_err),
    }
}
