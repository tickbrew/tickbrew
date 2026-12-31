//! The operations the channel serves, and the requests as they come on the wire. Anything not
//! matched by [`resolve`] is `forbidden`, like a path without rights.

use serde_json::{Map, Value};
use tickbrew_client_core::{
    WorkspaceOp,
    control::{
        AgentGrant, ControlModule, ControlOperation, ControlRight, RecordOperation, RequiredRight,
        check_operation, required_rights,
    },
};

use super::screen::Picture;
use crate::{
    rules::OrderFilter,
    state::{Action, AppState, INTERVALS},
    theme::ThemeMode,
};

pub(super) const ROOT: &str = "client:/";
pub(super) const SESSION: &str = "client:/session";
pub(super) const WINDOW: &str = "client:/window";
pub(super) const CLX: &str = "client:/clx";
pub(super) const TREE: &str = "client:/screen/tree";
pub(super) const FRAME: &str = "client:/screen/frame";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verb {
    Read,
    Watch,
    Exec,
}

impl Verb {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Watch => "watch",
            Self::Exec => "exec",
        }
    }
}

/// Resolved target path against the currently open workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Target {
    Root,
    Session,
    Window,
    Clx,
    Screen(Picture),
    Workspace,
    WorkspaceView(String),
    ClientView { id: String, module: ControlModule },
}

/// Resolved operation on a [`Target`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ResolvedOp {
    Static(ControlOperation),
    Apply,
}

impl ResolvedOp {
    pub(super) fn record_operation(self, verb: Verb) -> RecordOperation {
        match (verb, self) {
            (Verb::Watch, _) => RecordOperation::Watch,
            (_, Self::Static(op)) => op.into(),
            (_, Self::Apply) => RecordOperation::Apply,
        }
    }
}

#[derive(Debug)]
struct StaticServed {
    path: &'static str,
    verb: Verb,
    name: Option<&'static str>,
    operation: ControlOperation,
}

const fn static_served(
    path: &'static str,
    verb: Verb,
    name: Option<&'static str>,
    operation: ControlOperation,
) -> StaticServed {
    StaticServed {
        path,
        verb,
        name,
        operation,
    }
}

const STATIC_SERVED: &[StaticServed] = &[
    static_served(ROOT, Verb::Read, None, ControlOperation::ReadRoot),
    static_served(SESSION, Verb::Read, None, ControlOperation::ReadSession),
    static_served(SESSION, Verb::Watch, None, ControlOperation::ReadSession),
    static_served(
        SESSION,
        Verb::Exec,
        Some("select_account"),
        ControlOperation::SelectAccount,
    ),
    static_served(SESSION, Verb::Exec, Some("retry"), ControlOperation::Retry),
    static_served(WINDOW, Verb::Read, None, ControlOperation::ReadWindow),
    static_served(WINDOW, Verb::Watch, None, ControlOperation::ReadWindow),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("focus_view"),
        ControlOperation::FocusView,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("select_link_group"),
        ControlOperation::SelectLinkGroup,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("set_theme"),
        ControlOperation::SetTheme,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("set_interval"),
        ControlOperation::SetInterval,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("set_order_filter"),
        ControlOperation::SetOrderFilter,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("set_show_closed"),
        ControlOperation::SetShowClosed,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("dismiss_restart_notice"),
        ControlOperation::DismissRestartNotice,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("close_symbol_search"),
        ControlOperation::CloseSymbolSearch,
    ),
    static_served(
        WINDOW,
        Verb::Exec,
        Some("close_connect_form"),
        ControlOperation::CloseConnectForm,
    ),
    static_served(TREE, Verb::Read, None, ControlOperation::ReadScreenTree),
    static_served(FRAME, Verb::Read, None, ControlOperation::ReadScreenFrame),
    static_served(CLX, Verb::Read, None, ControlOperation::ReadClx),
    static_served(CLX, Verb::Watch, None, ControlOperation::ReadClx),
    static_served(CLX, Verb::Exec, Some("open"), ControlOperation::ClxOpen),
    static_served(CLX, Verb::Exec, Some("cancel"), ControlOperation::ClxCancel),
    static_served(
        CLX,
        Verb::Exec,
        Some("confirm"),
        ControlOperation::ClxConfirm,
    ),
    static_served(
        CLX,
        Verb::Exec,
        Some("dismiss"),
        ControlOperation::ClxDismiss,
    ),
];

/// What an agent asks of the panic close. It has no `Debug`: one of them carries a confirmation.
pub(super) enum ClxRequest<'a> {
    Open {
        account: &'a str,
    },
    Confirm {
        account: &'a str,
        confirmation: &'a str,
    },
    Cancel,
    Dismiss,
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Decodes one strictly percent-encoded path segment (RFC 3986 unreserved characters and `%XX`).
pub(super) fn decode_segment_strict(seg: &str) -> Option<String> {
    if seg.is_empty() || seg == "." || seg == ".." {
        return None;
    }
    let bytes = seg.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 >= bytes.len() {
                    return None;
                }
                let hi = hex_val(bytes[i + 1])?;
                let lo = hex_val(bytes[i + 2])?;
                out.push((hi << 4) | lo);
                i += 3;
            }
            b if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') => {
                out.push(b);
                i += 1;
            }
            _ => return None,
        }
    }
    let decoded = String::from_utf8(out).ok()?;
    if decoded.is_empty() || decoded == "." || decoded == ".." {
        return None;
    }
    Some(decoded)
}

fn open_workspace_pair(workspace_path: &str) -> Option<(String, String)> {
    let rest = workspace_path.strip_prefix("workspaces:/")?;
    let mut parts = rest.split('/');
    let owner = decode_segment_strict(parts.next()?)?;
    let name = decode_segment_strict(parts.next()?)?;
    if parts.next().is_some() {
        return None;
    }
    Some((owner, name))
}

/// One request of an agent.
pub(super) struct Request {
    pub id: u64,
    pub verb: Verb,
    pub path: String,
    pub body: Map<String, Value>,
}

impl Request {
    pub(super) fn is_clx_confirm(&self) -> bool {
        self.verb == Verb::Exec
            && self.path == CLX
            && self.body.get("op").and_then(Value::as_str) == Some("confirm")
    }
}

/// Without the body: that of a `confirm` carries the confirmation.
impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Request")
            .field("id", &self.id)
            .field("verb", &self.verb)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl Request {
    /// Reads the request of a JSON object whose `id` is `id`; the error says what is wrong with it.
    pub(super) fn parse(id: u64, mut object: Map<String, Value>) -> Result<Self, &'static str> {
        object.remove("id");
        let verb = match object.remove("op").as_ref().and_then(Value::as_str) {
            Some("read") => Verb::Read,
            Some("watch") => Verb::Watch,
            Some("exec") => Verb::Exec,
            _ => return Err("op must be read, watch or exec"),
        };
        let Some(Value::String(path)) = object.remove("path") else {
            return Err("path must be a text");
        };
        let body = match object.remove("body") {
            None => Map::new(),
            Some(Value::Object(body)) => body,
            Some(_) => return Err("body must be an object"),
        };
        if !object.is_empty() {
            return Err("a request has id, op, path and body only");
        }
        Ok(Self {
            id,
            verb,
            path,
            body,
        })
    }

    pub(super) fn exec_name(&self) -> Option<&str> {
        match self.verb {
            Verb::Exec => self.body.get("op")?.as_str(),
            Verb::Read | Verb::Watch => None,
        }
    }

    /// Resolves `(target, operation)` against the currently open workspace. Returns `None` for any
    /// unserved path, foreign workspace, unknown view, unknown view kind, or unserved operation.
    pub(super) fn resolve(&self, state: &AppState) -> Option<(Target, ResolvedOp)> {
        let name = match self.verb {
            Verb::Exec => Some(self.body.get("op")?.as_str()?),
            Verb::Read | Verb::Watch => None,
        };

        if let Some(s) = STATIC_SERVED
            .iter()
            .find(|s| s.path == self.path && s.verb == self.verb && s.name == name)
        {
            let target = match s.path {
                ROOT => Target::Root,
                SESSION => Target::Session,
                WINDOW => Target::Window,
                CLX => Target::Clx,
                TREE => Target::Screen(Picture::Tree),
                FRAME => Target::Screen(Picture::Frame),
                _ => return None,
            };
            return Some((target, ResolvedOp::Static(s.operation)));
        }

        if let Some(rest) = self.path.strip_prefix("workspaces:/") {
            let (open_owner, open_name) = open_workspace_pair(&state.workspace.path)?;
            let parts: Vec<&str> = rest.split('/').collect();
            match parts.as_slice() {
                [owner, ws] => {
                    let owner = decode_segment_strict(owner)?;
                    let ws = decode_segment_strict(ws)?;
                    if owner != open_owner || ws != open_name {
                        return None;
                    }
                    let op = match (self.verb, name) {
                        (Verb::Read | Verb::Watch, None) => {
                            ResolvedOp::Static(ControlOperation::ReadWorkspace)
                        }
                        (Verb::Exec, Some("apply")) => ResolvedOp::Apply,
                        _ => return None,
                    };
                    return Some((Target::Workspace, op));
                }
                [owner, ws, "views", view_seg] => {
                    let owner = decode_segment_strict(owner)?;
                    let ws = decode_segment_strict(ws)?;
                    if owner != open_owner || ws != open_name {
                        return None;
                    }
                    let view_id = decode_segment_strict(view_seg)?;
                    let view = state
                        .workspace
                        .layout
                        .views
                        .iter()
                        .find(|v| v.id == view_id)?;
                    match (self.verb, name) {
                        (Verb::Read | Verb::Watch, None) => {
                            return Some((
                                Target::WorkspaceView(view.id.clone()),
                                ResolvedOp::Static(ControlOperation::ReadWorkspaceView),
                            ));
                        }
                        _ => return None,
                    }
                }
                _ => return None,
            }
        }

        if let Some(view_seg) = self.path.strip_prefix("client:/views/") {
            if view_seg.contains('/') {
                return None;
            }
            let view_id = decode_segment_strict(view_seg)?;
            let view = state
                .workspace
                .layout
                .views
                .iter()
                .find(|v| v.id == view_id)?;
            let module = ControlModule::from_view_kind(&view.kind)?;
            let op = match (self.verb, name, module) {
                (Verb::Read | Verb::Watch, None, _) => {
                    ResolvedOp::Static(ControlOperation::ReadView(module))
                }
                (Verb::Exec, Some("set_range"), ControlModule::Chart) => {
                    ResolvedOp::Static(ControlOperation::SetRange)
                }
                (Verb::Exec, Some("follow_latest"), ControlModule::Chart) => {
                    ResolvedOp::Static(ControlOperation::FollowLatest)
                }
                _ => return None,
            };
            return Some((
                Target::ClientView {
                    id: view.id.clone(),
                    module,
                },
                op,
            ));
        }

        None
    }

    /// Syntactic classification used when `AppState` is unavailable (socket thread / queue expiry).
    pub(super) fn record_operation_static(&self) -> RecordOperation {
        let name = self.exec_name();
        if let Some(s) = STATIC_SERVED
            .iter()
            .find(|s| s.path == self.path && s.verb == self.verb && s.name == name)
        {
            return match self.verb {
                Verb::Watch => RecordOperation::Watch,
                _ => s.operation.into(),
            };
        }
        match self.verb {
            Verb::Watch => RecordOperation::Watch,
            Verb::Read => RecordOperation::Read,
            Verb::Exec => match name {
                Some("apply") if self.path.starts_with("workspaces:/") => RecordOperation::Apply,
                Some("set_range") if self.path.starts_with("client:/views/") => {
                    RecordOperation::SetRange
                }
                Some("follow_latest") if self.path.starts_with("client:/views/") => {
                    RecordOperation::FollowLatest
                }
                _ => RecordOperation::Unknown,
            },
        }
    }

    /// Static required rights when known without `AppState`.
    pub(super) fn static_required_rights(&self) -> Vec<RequiredRight> {
        let name = self.exec_name();
        if let Some(s) = STATIC_SERVED
            .iter()
            .find(|s| s.path == self.path && s.verb == self.verb && s.name == name)
        {
            return required_rights(s.operation);
        }
        if self.path.starts_with("workspaces:/") {
            let parts: Vec<&str> = self.path["workspaces:/".len()..].split('/').collect();
            return match (self.verb, name, parts.as_slice()) {
                (Verb::Read | Verb::Watch, None, [_, _]) => {
                    required_rights(ControlOperation::ReadWorkspace)
                }
                (Verb::Read | Verb::Watch, None, [_, _, "views", _]) => {
                    required_rights(ControlOperation::ReadWorkspaceView)
                }
                (Verb::Exec, Some("apply"), [_, _]) => {
                    vec![RequiredRight::new(
                        ControlModule::Workspace,
                        ControlRight::Write,
                    )]
                }
                _ => Vec::new(),
            };
        }
        if self.path.starts_with("client:/views/")
            && !self.path["client:/views/".len()..].contains('/')
        {
            return match (self.verb, name) {
                (Verb::Exec, Some("set_range")) => required_rights(ControlOperation::SetRange),
                (Verb::Exec, Some("follow_latest")) => {
                    required_rights(ControlOperation::FollowLatest)
                }
                _ => Vec::new(),
            };
        }
        Vec::new()
    }

    /// Parses the body of an `exec` on `client:/clx`. Exact field count is enforced.
    pub(super) fn clx(&self, operation: ControlOperation) -> Option<ClxRequest<'_>> {
        let text = |key| self.body.get(key).and_then(Value::as_str);
        match operation {
            ControlOperation::ClxOpen if self.body.len() == 2 => Some(ClxRequest::Open {
                account: text("account")?,
            }),
            ControlOperation::ClxConfirm if self.body.len() == 3 => Some(ClxRequest::Confirm {
                account: text("account")?,
                confirmation: text("confirmation")?,
            }),
            ControlOperation::ClxCancel if self.body.len() == 1 => Some(ClxRequest::Cancel),
            ControlOperation::ClxDismiss if self.body.len() == 1 => Some(ClxRequest::Dismiss),
            _ => None,
        }
    }

    /// Parses the body of a static `exec` into an [`Action`]. Exact field count is enforced.
    pub(super) fn action(&self, target: &Target, operation: ControlOperation) -> Option<Action> {
        match operation {
            ControlOperation::SelectAccount if self.body.len() == 2 => self
                .body
                .get("account")
                .and_then(Value::as_str)
                .map(|account| Action::SelectAccount(account.to_owned())),
            ControlOperation::Retry if self.body.len() == 1 => Some(Action::RetryConnect),
            ControlOperation::FocusView if self.body.len() == 2 => self
                .body
                .get("view")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|view_id| Action::FocusView {
                    view_id: view_id.to_owned(),
                }),
            ControlOperation::SelectLinkGroup if self.body.len() == 2 => self
                .body
                .get("group")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(|group| Action::SelectLinkGroup(group.to_owned())),
            ControlOperation::SetTheme if self.body.len() == 2 => {
                match self.body.get("theme").and_then(Value::as_str) {
                    Some("dark") => Some(Action::SetTheme(ThemeMode::Dark)),
                    Some("light") => Some(Action::SetTheme(ThemeMode::Light)),
                    _ => None,
                }
            }
            ControlOperation::SetInterval if self.body.len() == 2 => self
                .body
                .get("interval")
                .and_then(Value::as_str)
                .filter(|iv| INTERVALS.contains(iv))
                .map(|interval| Action::SetInterval {
                    interval: interval.to_owned(),
                }),
            ControlOperation::SetOrderFilter if self.body.len() == 2 => {
                match self.body.get("filter").and_then(Value::as_str) {
                    Some("working") => Some(Action::SetOrderFilter(OrderFilter::Working)),
                    Some("all") => Some(Action::SetOrderFilter(OrderFilter::All)),
                    _ => None,
                }
            }
            ControlOperation::SetShowClosed if self.body.len() == 2 => self
                .body
                .get("show")
                .and_then(Value::as_bool)
                .map(Action::SetShowClosedPositions),
            ControlOperation::DismissRestartNotice if self.body.len() == 1 => {
                Some(Action::DismissRestartNotice)
            }
            ControlOperation::CloseSymbolSearch if self.body.len() == 1 => {
                Some(Action::CloseSymbolSearch)
            }
            ControlOperation::CloseConnectForm if self.body.len() == 1 => {
                Some(Action::CloseConnectForm)
            }
            ControlOperation::SetRange if self.body.len() == 3 => {
                let Target::ClientView { id, .. } = target else {
                    return None;
                };
                let from_ns = self.body.get("from").and_then(Value::as_u64)?;
                let to_ns = self.body.get("to").and_then(Value::as_u64)?;
                if from_ns >= to_ns
                    || i64::try_from(from_ns).is_err()
                    || i64::try_from(to_ns).is_err()
                {
                    return None;
                }
                Some(Action::ChartSetRange {
                    view_id: id.clone(),
                    from_ns,
                    to_ns,
                })
            }
            ControlOperation::FollowLatest if self.body.len() == 1 => {
                let Target::ClientView { id, .. } = target else {
                    return None;
                };
                Some(Action::ChartFollowLatest {
                    view_id: id.clone(),
                })
            }
            _ => None,
        }
    }

    /// Parses the body of an `apply` exec (`{"op":"apply","ops":[...]}`).
    pub(super) fn parse_apply_ops(&self) -> Result<Vec<WorkspaceOp>, &'static str> {
        if self.body.len() != 2 {
            return Err("apply takes only op and ops");
        }
        let Some(ops_val) = self.body.get("ops") else {
            return Err("apply requires ops");
        };
        if !ops_val.is_array() {
            return Err("ops must be an array");
        }
        serde_json::from_value::<Vec<WorkspaceOp>>(ops_val.clone())
            .map_err(|_| "ops contains a malformed operation")
    }
}

fn op_entry(path: &str, verb: Verb, name: Option<&str>) -> Value {
    let mut entry = Map::new();
    entry.insert("path".to_owned(), path.into());
    entry.insert("op".to_owned(), verb.as_str().into());
    if let Some(name) = name {
        entry.insert("name".to_owned(), name.into());
    }
    Value::Object(entry)
}

/// The operations an agent with `grant` may use now, as `client:/` lists them. `clx` is `--control-clx`.
pub(super) fn permitted(grant: &AgentGrant, state: &AppState, clx: bool) -> Value {
    let mut operations: Vec<Value> = STATIC_SERVED
        .iter()
        .filter(|served| clx || served.operation != ControlOperation::ClxConfirm)
        .filter(|served| check_operation(grant, served.operation).is_ok())
        .map(|served| op_entry(served.path, served.verb, served.name))
        .collect();

    let ws_path = &state.workspace.path;
    if open_workspace_pair(ws_path).is_some() {
        if check_operation(grant, ControlOperation::ReadWorkspace).is_ok() {
            operations.push(op_entry(ws_path, Verb::Read, None));
            operations.push(op_entry(ws_path, Verb::Watch, None));
        }
        if grant.has(ControlModule::Workspace, ControlRight::Write) {
            operations.push(op_entry(ws_path, Verb::Exec, Some("apply")));
        }
        if check_operation(grant, ControlOperation::ReadWorkspaceView).is_ok() {
            for view in &state.workspace.layout.views {
                let path = format!("{ws_path}/views/{}", view.id);
                operations.push(op_entry(&path, Verb::Read, None));
                operations.push(op_entry(&path, Verb::Watch, None));
            }
        }
    }

    for view in &state.workspace.layout.views {
        let Some(module) = ControlModule::from_view_kind(&view.kind) else {
            continue;
        };
        let path = format!("client:/views/{}", view.id);
        if check_operation(grant, ControlOperation::ReadView(module)).is_ok() {
            operations.push(op_entry(&path, Verb::Read, None));
            operations.push(op_entry(&path, Verb::Watch, None));
        }
        if module == ControlModule::Chart {
            if check_operation(grant, ControlOperation::SetRange).is_ok() {
                operations.push(op_entry(&path, Verb::Exec, Some("set_range")));
            }
            if check_operation(grant, ControlOperation::FollowLatest).is_ok() {
                operations.push(op_entry(&path, Verb::Exec, Some("follow_latest")));
            }
        }
    }

    serde_json::json!({ "operations": operations })
}
