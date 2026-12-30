//! Modules, `rwx` rights, per-operation required rights, and `apply` permission evaluation.
//!
//! Pure logic with no platform `cfg` gates.

use std::{collections::BTreeMap, fmt, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::{Workspace, WorkspaceError, WorkspaceOp};

/// The nine control modules defined in `docs/client-control.md` § Permissions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ControlModule {
    Workspace,
    Chart,
    Watchlist,
    Positions,
    Orders,
    Account,
    Clx,
    Session,
    Screen,
}

impl ControlModule {
    /// All nine control modules in canonical order.
    pub const ALL: [Self; 9] = [
        Self::Workspace,
        Self::Chart,
        Self::Watchlist,
        Self::Positions,
        Self::Orders,
        Self::Account,
        Self::Clx,
        Self::Session,
        Self::Screen,
    ];

    /// Canonical wire/settings name of the module.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Chart => "chart",
            Self::Watchlist => "watchlist",
            Self::Positions => "positions",
            Self::Orders => "orders",
            Self::Account => "account",
            Self::Clx => "clx",
            Self::Session => "session",
            Self::Screen => "screen",
        }
    }

    /// Parses a canonical module name.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "workspace" => Some(Self::Workspace),
            "chart" => Some(Self::Chart),
            "watchlist" => Some(Self::Watchlist),
            "positions" => Some(Self::Positions),
            "orders" => Some(Self::Orders),
            "account" => Some(Self::Account),
            "clx" => Some(Self::Clx),
            "session" => Some(Self::Session),
            "screen" => Some(Self::Screen),
            _ => None,
        }
    }

    /// Maps a workspace view `kind` to its corresponding control module.
    ///
    /// Only the five workspace view kinds (`chart`, `watchlist`, `positions`, `orders`, `account`)
    /// map to a module; non-view modules and unknown view kinds return `None`.
    pub fn from_view_kind(kind: &str) -> Option<Self> {
        match kind {
            "chart" => Some(Self::Chart),
            "watchlist" => Some(Self::Watchlist),
            "positions" => Some(Self::Positions),
            "orders" => Some(Self::Orders),
            "account" => Some(Self::Account),
            _ => None,
        }
    }
}

impl fmt::Display for ControlModule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownModuleError(String);

impl fmt::Display for UnknownModuleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "unknown control module {:?}", self.0)
    }
}

impl std::error::Error for UnknownModuleError {}

impl FromStr for ControlModule {
    type Err = UnknownModuleError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_name(s).ok_or_else(|| UnknownModuleError(s.to_owned()))
    }
}

/// One of the three independent UNIX-style rights per module.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ControlRight {
    Read,
    Write,
    Execute,
}

impl ControlRight {
    pub const fn as_char(self) -> char {
        match self {
            Self::Read => 'r',
            Self::Write => 'w',
            Self::Execute => 'x',
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "r",
            Self::Write => "w",
            Self::Execute => "x",
        }
    }
}

impl fmt::Display for ControlRight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned when parsing a `ControlRights` text string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RightsParseError;

impl fmt::Display for RightsParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("malformed rights: expected 3 characters matching [r-][w-][x-]")
    }
}

impl std::error::Error for RightsParseError {}

/// Three independent permission bits (`r`, `w`, `x`) for one module.
///
/// No right implies another. Its text form is always exactly three characters in fixed order
/// (`[r-][w-][x-]`).
#[derive(Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct ControlRights(u8);

impl ControlRights {
    const READ_BIT: u8 = 0b001;
    const WRITE_BIT: u8 = 0b010;
    const EXEC_BIT: u8 = 0b100;

    pub const NONE: Self = Self(0);
    pub const READ: Self = Self(Self::READ_BIT);
    pub const WRITE: Self = Self(Self::WRITE_BIT);
    pub const EXECUTE: Self = Self(Self::EXEC_BIT);
    pub const ALL: Self = Self(Self::READ_BIT | Self::WRITE_BIT | Self::EXEC_BIT);

    pub const fn new(read: bool, write: bool, execute: bool) -> Self {
        let mut bits = 0u8;
        if read {
            bits |= Self::READ_BIT;
        }
        if write {
            bits |= Self::WRITE_BIT;
        }
        if execute {
            bits |= Self::EXEC_BIT;
        }
        Self(bits)
    }

    pub const fn from_right(right: ControlRight) -> Self {
        match right {
            ControlRight::Read => Self::READ,
            ControlRight::Write => Self::WRITE,
            ControlRight::Execute => Self::EXECUTE,
        }
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn has(self, right: ControlRight) -> bool {
        match right {
            ControlRight::Read => (self.0 & Self::READ_BIT) != 0,
            ControlRight::Write => (self.0 & Self::WRITE_BIT) != 0,
            ControlRight::Execute => (self.0 & Self::EXEC_BIT) != 0,
        }
    }

    pub const fn has_read(self) -> bool {
        self.has(ControlRight::Read)
    }

    pub const fn has_write(self) -> bool {
        self.has(ControlRight::Write)
    }

    pub const fn has_execute(self) -> bool {
        self.has(ControlRight::Execute)
    }

    pub const fn with(self, right: ControlRight) -> Self {
        Self(self.0 | Self::from_right(right).0)
    }

    pub const fn without(self, right: ControlRight) -> Self {
        Self(self.0 & !Self::from_right(right).0)
    }

    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    pub const fn as_str(self) -> &'static str {
        match self.0 {
            0b000 => "---",
            0b001 => "r--",
            0b010 => "-w-",
            0b011 => "rw-",
            0b100 => "--x",
            0b101 => "r-x",
            0b110 => "-wx",
            0b111 => "rwx",
            _ => unreachable!(),
        }
    }

    /// Parses strictly `[r-][w-][x-]` in fixed order; any other string is refused.
    pub fn parse(text: &str) -> Result<Self, RightsParseError> {
        let bytes = text.as_bytes();
        if bytes.len() != 3 {
            return Err(RightsParseError);
        }
        let r = match bytes[0] {
            b'r' => true,
            b'-' => false,
            _ => return Err(RightsParseError),
        };
        let w = match bytes[1] {
            b'w' => true,
            b'-' => false,
            _ => return Err(RightsParseError),
        };
        let x = match bytes[2] {
            b'x' => true,
            b'-' => false,
            _ => return Err(RightsParseError),
        };
        Ok(Self::new(r, w, x))
    }
}

impl fmt::Debug for ControlRights {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ControlRights({:?})", self.as_str())
    }
}

impl fmt::Display for ControlRights {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ControlRights {
    type Err = RightsParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for ControlRights {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ControlRights {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(de::Error::custom)
    }
}

/// A single `(module, right)` requirement for an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequiredRight {
    pub module: ControlModule,
    pub right: ControlRight,
}

impl RequiredRight {
    pub const fn new(module: ControlModule, right: ControlRight) -> Self {
        Self { module, right }
    }
}

impl fmt::Display for RequiredRight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.module.as_str(), self.right.as_str())
    }
}

impl Serialize for RequiredRight {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for RequiredRight {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        let Some((module_str, right_str)) = raw.split_once(':') else {
            return Err(de::Error::custom("expected <module>:<right>"));
        };
        let module = ControlModule::from_name(module_str)
            .ok_or_else(|| de::Error::custom(format!("unknown module {module_str:?}")))?;
        let right = match right_str {
            "r" => ControlRight::Read,
            "w" => ControlRight::Write,
            "x" => ControlRight::Execute,
            _ => return Err(de::Error::custom(format!("unknown right {right_str:?}"))),
        };
        Ok(Self { module, right })
    }
}

/// The per-module rights granted to one agent (carries no secret or token digest).
///
/// Modules absent from the map default to `ControlRights::NONE` (`---`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AgentGrant {
    modules: BTreeMap<ControlModule, ControlRights>,
}

impl AgentGrant {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn from_modules(modules: BTreeMap<ControlModule, ControlRights>) -> Self {
        let filtered = modules
            .into_iter()
            .filter(|(_, rights)| !rights.is_empty())
            .collect();
        Self { modules: filtered }
    }

    pub fn rights(&self, module: ControlModule) -> ControlRights {
        self.modules
            .get(&module)
            .copied()
            .unwrap_or(ControlRights::NONE)
    }

    pub fn modules(&self) -> &BTreeMap<ControlModule, ControlRights> {
        &self.modules
    }

    pub fn has(&self, module: ControlModule, right: ControlRight) -> bool {
        self.rights(module).has(right)
    }

    pub fn has_all(&self, required: &[RequiredRight]) -> bool {
        required.iter().all(|req| self.has(req.module, req.right))
    }

    pub fn with_rights(mut self, module: ControlModule, rights: ControlRights) -> Self {
        self.set_module_rights(module, rights);
        self
    }

    pub fn with_right(mut self, module: ControlModule, right: ControlRight) -> Self {
        let next = self.rights(module).with(right);
        self.set_module_rights(module, next);
        self
    }

    pub fn set_module_rights(&mut self, module: ControlModule, rights: ControlRights) {
        if rights.is_empty() {
            self.modules.remove(&module);
        } else {
            self.modules.insert(module, rights);
        }
    }

    pub fn revoke(&mut self, module: Option<ControlModule>) {
        match module {
            Some(m) => {
                self.modules.remove(&m);
            }
            None => self.modules.clear(),
        }
    }
}

/// Every named control operation with statically declared rights (`docs/client-control.md` § Requests).
///
/// `apply` on `workspaces:` is evaluated dynamically by [`required_rights_for_apply`] and
/// [`check_apply_rights`] because its required rights depend on the workspace and the operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ControlOperation {
    // Reads (and watches on watchable paths)
    ReadRoot,
    ReadSession,
    ReadWindow,
    ReadWorkspace,
    ReadWorkspaceView,
    ReadView(ControlModule),
    ReadClx,
    ReadScreenTree,
    ReadScreenFrame,
    // client:/session execs
    SelectAccount,
    Retry,
    // client:/window execs
    FocusView,
    SelectLinkGroup,
    SetTheme,
    SetInterval,
    SetOrderFilter,
    SetShowClosed,
    DismissRestartNotice,
    CloseSymbolSearch,
    CloseConnectForm,
    // client:/views/<id> execs
    SetRange,
    FollowLatest,
    // client:/clx execs
    ClxOpen,
    ClxCancel,
    ClxConfirm,
    ClxDismiss,
}

/// Single authoritative table of required `(module, right)` pairs for each named operation.
///
/// Matching on [`ControlOperation`] is exhaustive so an operation without declared rights does not compile.
pub fn required_rights(op: ControlOperation) -> Vec<RequiredRight> {
    use ControlModule as M;
    use ControlRight as R;

    let mut out = match op {
        ControlOperation::ReadRoot => vec![],
        ControlOperation::ReadSession => vec![RequiredRight::new(M::Session, R::Read)],
        ControlOperation::ReadWindow
        | ControlOperation::ReadWorkspace
        | ControlOperation::ReadWorkspaceView => {
            vec![RequiredRight::new(M::Workspace, R::Read)]
        }
        ControlOperation::ReadView(module) => vec![RequiredRight::new(module, R::Read)],
        ControlOperation::ReadClx => vec![RequiredRight::new(M::Clx, R::Read)],
        ControlOperation::ReadScreenTree | ControlOperation::ReadScreenFrame => M::ALL
            .into_iter()
            .map(|module| RequiredRight::new(module, R::Read))
            .collect(),
        ControlOperation::SelectAccount => vec![
            RequiredRight::new(M::Session, R::Write),
            RequiredRight::new(M::Workspace, R::Write),
        ],
        ControlOperation::Retry => vec![RequiredRight::new(M::Session, R::Execute)],
        ControlOperation::FocusView
        | ControlOperation::SelectLinkGroup
        | ControlOperation::SetTheme
        | ControlOperation::DismissRestartNotice
        | ControlOperation::CloseSymbolSearch => {
            vec![RequiredRight::new(M::Workspace, R::Write)]
        }
        ControlOperation::SetInterval => vec![
            RequiredRight::new(M::Chart, R::Write),
            RequiredRight::new(M::Workspace, R::Write),
        ],
        ControlOperation::SetOrderFilter => vec![RequiredRight::new(M::Orders, R::Write)],
        ControlOperation::SetShowClosed => vec![RequiredRight::new(M::Positions, R::Write)],
        ControlOperation::CloseConnectForm => vec![RequiredRight::new(M::Session, R::Write)],
        ControlOperation::SetRange | ControlOperation::FollowLatest => {
            vec![RequiredRight::new(M::Chart, R::Write)]
        }
        ControlOperation::ClxOpen | ControlOperation::ClxCancel | ControlOperation::ClxDismiss => {
            vec![RequiredRight::new(M::Clx, R::Write)]
        }
        ControlOperation::ClxConfirm => vec![RequiredRight::new(M::Clx, R::Execute)],
    };
    out.sort();
    out.dedup();
    out
}

/// Checks whether `grant` satisfies every requirement in `required`.
///
/// Returns `Ok(())` when all rights are present, or `Err(missing)` with the missing rights in canonical order.
pub fn check_rights(
    grant: &AgentGrant,
    required: &[RequiredRight],
) -> Result<(), Vec<RequiredRight>> {
    let mut missing: Vec<RequiredRight> = required
        .iter()
        .copied()
        .filter(|req| !grant.has(req.module, req.right))
        .collect();
    missing.sort();
    missing.dedup();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing)
    }
}

/// Computes required rights for `op` and checks `grant` against them.
///
/// Returns `Ok(required)` on pass (for recording `rights_used`) or `Err(missing)` on refusal.
pub fn check_operation(
    grant: &AgentGrant,
    op: ControlOperation,
) -> Result<Vec<RequiredRight>, Vec<RequiredRight>> {
    let required = required_rights(op);
    check_rights(grant, &required)?;
    Ok(required)
}

/// Why an `apply` batch was refused as forbidden.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyForbidden {
    /// The agent lacks one or more required rights.
    MissingRights(Vec<RequiredRight>),
    /// `set_privacy` is always forbidden for agents.
    SetPrivacy,
    /// A touched view has an unknown view kind that maps to no control module.
    UnknownViewKind(String),
    /// Refused based on workspace contents while the agent lacks `workspace:r`;
    /// reveals no view id, view kind, link group, or module name.
    Opaque,
}

impl fmt::Display for ApplyForbidden {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingRights(missing) => {
                write!(f, "missing required rights: ")?;
                for (i, r) in missing.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{r}")?;
                }
                Ok(())
            }
            Self::SetPrivacy => f.write_str("set_privacy is forbidden for agents"),
            Self::UnknownViewKind(kind) => {
                write!(
                    f,
                    "view kind {kind:?} has no control module and is forbidden"
                )
            }
            Self::Opaque => f.write_str("apply refused"),
        }
    }
}

/// Error returned by [`required_rights_for_apply`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyRightsError {
    /// Operation is never permitted for any agent (`set_privacy`, or a view of an unknown kind).
    Forbidden(ApplyForbidden),
    /// Operation is unsupported in this delivery (`set_window`).
    Unsupported(String),
    /// Batch is invalid or conflicts with the workspace (from [`Workspace::apply`]).
    Invalid(WorkspaceError),
}

impl fmt::Display for ApplyRightsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Forbidden(reason) => write!(f, "forbidden: {reason}"),
            Self::Unsupported(msg) => write!(f, "unsupported: {msg}"),
            Self::Invalid(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ApplyRightsError {}

/// Error returned by [`check_apply_rights`], separating forbidden, unsupported, and invalid batches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyCheckError {
    Forbidden(ApplyForbidden),
    Unsupported(String),
    Invalid(WorkspaceError),
}

impl fmt::Display for ApplyCheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Forbidden(reason) => write!(f, "forbidden: {reason}"),
            Self::Unsupported(msg) => write!(f, "unsupported: {msg}"),
            Self::Invalid(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ApplyCheckError {}

impl From<ApplyRightsError> for ApplyCheckError {
    fn from(err: ApplyRightsError) -> Self {
        match err {
            ApplyRightsError::Forbidden(reason) => Self::Forbidden(reason),
            ApplyRightsError::Unsupported(msg) => Self::Unsupported(msg),
            ApplyRightsError::Invalid(ws) => Self::Invalid(ws),
        }
    }
}

fn view_kind_write_right(kind: &str) -> Result<RequiredRight, ApplyRightsError> {
    match ControlModule::from_view_kind(kind) {
        Some(module) => Ok(RequiredRight::new(module, ControlRight::Write)),
        None => Err(ApplyRightsError::Forbidden(
            ApplyForbidden::UnknownViewKind(kind.to_owned()),
        )),
    }
}

/// Extra rights beyond `(Workspace, Write)` required for one `WorkspaceOp` against the current `copy`.
///
/// Exhaustive match on [`WorkspaceOp`] so new operations cannot bypass permission declarations.
fn extra_rights_for_op(
    copy: &Workspace,
    op: &WorkspaceOp,
) -> Result<Vec<RequiredRight>, ApplyRightsError> {
    match op {
        WorkspaceOp::SetPrivacy { .. } => {
            Err(ApplyRightsError::Forbidden(ApplyForbidden::SetPrivacy))
        }
        WorkspaceOp::SetWindow { .. } => Err(ApplyRightsError::Unsupported(
            "set_window is unsupported in this delivery".to_owned(),
        )),
        WorkspaceOp::Arrange { .. } => Ok(Vec::new()),
        WorkspaceOp::AddView { view, .. } => {
            if view.kind.is_empty() {
                // Let Workspace::apply report the validation error for empty kind.
                return Ok(Vec::new());
            }
            Ok(vec![view_kind_write_right(&view.kind)?])
        }
        WorkspaceOp::RemoveView { id }
        | WorkspaceOp::SetView { id, .. }
        | WorkspaceOp::SetLive { id, .. } => {
            // `set_view` changing `link_group` is `set_view`: only the view's own kind is required.
            if let Some(view) = copy.layout.views.iter().find(|v| v.id == *id) {
                Ok(vec![view_kind_write_right(&view.kind)?])
            } else {
                // Let Workspace::apply report invalid id or missing view conflict.
                Ok(Vec::new())
            }
        }
        WorkspaceOp::SetLinkGroup { id, color } => {
            if color.is_some() {
                return Ok(Vec::new());
            }
            let mut rights = Vec::new();
            for view in &copy.layout.views {
                if view.link_group.as_deref() == Some(id.as_str()) {
                    rights.push(view_kind_write_right(&view.kind)?);
                }
            }
            rights.sort();
            rights.dedup();
            Ok(rights)
        }
        WorkspaceOp::Bind { group, view, .. } => match (group, view) {
            (Some(group_id), None) => {
                let mut rights = Vec::new();
                for v in &copy.layout.views {
                    if v.link_group.as_deref() == Some(group_id.as_str()) {
                        rights.push(view_kind_write_right(&v.kind)?);
                    }
                }
                rights.sort();
                rights.dedup();
                Ok(rights)
            }
            (None, Some(view_id)) => {
                if let Some(v) = copy.layout.views.iter().find(|v| v.id == *view_id) {
                    Ok(vec![view_kind_write_right(&v.kind)?])
                } else {
                    Ok(Vec::new())
                }
            }
            _ => Ok(Vec::new()),
        },
    }
}

/// Computes the exact required rights for an `apply` batch by walking `ops` in order on a copy
/// using [`Workspace::apply`].
pub fn required_rights_for_apply(
    workspace: &Workspace,
    ops: &[WorkspaceOp],
) -> Result<Vec<RequiredRight>, ApplyRightsError> {
    let mut copy = workspace.clone();
    if ops.is_empty() {
        copy.apply(ops).map_err(ApplyRightsError::Invalid)?;
        unreachable!("Workspace::apply rejects empty ops");
    }

    let mut required = vec![RequiredRight::new(
        ControlModule::Workspace,
        ControlRight::Write,
    )];

    for op in ops {
        let extra = extra_rights_for_op(&copy, op)?;
        required.extend(extra);
        // Keep revision anchored so multi-op simulation matches the single +1 increment of Workspace::apply.
        copy.revision = workspace.revision;
        copy.apply(std::slice::from_ref(op))
            .map_err(ApplyRightsError::Invalid)?;
    }

    required.sort();
    required.dedup();
    Ok(required)
}

/// Evaluates an `apply` batch for `grant` by walking `ops` in order on a copy using [`Workspace::apply`].
///
/// Checks `(workspace, w)` first and checks each operation's rights before applying it to the copy,
/// refusing unauthorized batches without mutating `workspace`.
///
/// When `grant` lacks `workspace:r`, every refusal that depends on the contents of `workspace`
/// collapses to [`ApplyForbidden::Opaque`] without revealing view ids, kinds, link groups, or
/// modules. When `grant` has `workspace:r`, the detailed errors are returned.
pub fn check_apply_rights(
    grant: &AgentGrant,
    workspace: &Workspace,
    ops: &[WorkspaceOp],
) -> Result<Vec<RequiredRight>, ApplyCheckError> {
    let ws_write = RequiredRight::new(ControlModule::Workspace, ControlRight::Write);
    check_rights(grant, &[ws_write])
        .map_err(|missing| ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(missing)))?;

    if ops.is_empty() {
        return Err(ApplyCheckError::Invalid(WorkspaceError::Invalid(
            "ops must not be empty".to_owned(),
        )));
    }

    let has_ws_read = grant.has(ControlModule::Workspace, ControlRight::Read);

    if !has_ws_read {
        for op in ops {
            match op {
                WorkspaceOp::SetPrivacy { .. } => {
                    return Err(ApplyCheckError::Forbidden(ApplyForbidden::SetPrivacy));
                }
                WorkspaceOp::SetWindow { .. } => {
                    return Err(ApplyCheckError::Unsupported(
                        "set_window is unsupported in this delivery".to_owned(),
                    ));
                }
                WorkspaceOp::AddView { view, .. } if !view.kind.is_empty() => {
                    let right = view_kind_write_right(&view.kind)?;
                    check_rights(grant, &[right]).map_err(|missing| {
                        ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(missing))
                    })?;
                }
                _ => {}
            }
        }
    }

    let mut copy = workspace.clone();
    let mut required = vec![ws_write];

    for op in ops {
        let extra = match extra_rights_for_op(&copy, op) {
            Ok(extra) => extra,
            Err(_) if !has_ws_read => {
                return Err(ApplyCheckError::Forbidden(ApplyForbidden::Opaque));
            }
            Err(err) => return Err(err.into()),
        };
        if let Err(missing) = check_rights(grant, &extra) {
            return Err(if has_ws_read {
                ApplyCheckError::Forbidden(ApplyForbidden::MissingRights(missing))
            } else {
                ApplyCheckError::Forbidden(ApplyForbidden::Opaque)
            });
        }
        required.extend(extra);
        copy.revision = workspace.revision;
        if let Err(err) = copy.apply(std::slice::from_ref(op)) {
            return Err(if has_ws_read {
                ApplyCheckError::Invalid(err)
            } else {
                ApplyCheckError::Forbidden(ApplyForbidden::Opaque)
            });
        }
    }

    required.sort();
    required.dedup();
    Ok(required)
}
