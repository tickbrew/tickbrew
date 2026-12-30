//! The control channel of the client, through a real socket (`docs/client-control.md`). The directories are temporary
//! and passed as values; nothing here reads or sets the environment. The window is driven by `run_logic` alone, which
//! is what `eframe` calls while it is hidden.

#![cfg(unix)]

use std::{
    collections::VecDeque,
    ffi::OsString,
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::{
        fs::{MetadataExt, PermissionsExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use egui::vec2;
use egui_kittest::{Harness, kittest::Queryable};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::{CliConfig, DEFAULT_SERVER, USAGE, parse_command_line},
    control::{ControlLimits, ControlMark, ControlOptions},
    layout::{active_tabs_from_tree, capture_active_views},
    rules::OrderFilter,
    state::{AccountOption, Action, AppState, ConnectionState, LiveData, SymbolSearchTarget},
    theme::ThemeMode,
};
use tickbrew_client_core::{
    AccountStore, AccountStream, Bar, BarsView, ClientError, EngineRestartLoss, QuoteStore,
    WatchEvent, Workspace,
    control::{AgentName, ControlModule, ControlRights, ControlSettingsFile},
    types::Instruments,
};

/// Only reached when something that should happen does not.
const PATIENCE: Duration = Duration::from_secs(20);
const SIM_1: &str = "adapter:/sim/demo/SIM-001";
const SIM_2: &str = "adapter:/sim/demo/SIM-002";

enum Event {
    Wake,
    Line(usize, String),
    Closed(usize),
}

struct Dirs {
    root: TempDir,
}

impl Dirs {
    fn new() -> Self {
        let root = TempDir::new().unwrap();
        fs::create_dir(root.path().join("run")).unwrap();
        Self { root }
    }

    fn options(&self) -> ControlOptions {
        let root = self.root.path().to_owned();
        ControlOptions::from_env(
            move |key| match key {
                "XDG_RUNTIME_DIR" => Some(root.join("run").into_os_string()),
                "XDG_CONFIG_HOME" => Some(root.join("config").into_os_string()),
                "XDG_STATE_HOME" => Some(root.join("state").into_os_string()),
                _ => None,
            },
            false,
        )
    }

    fn settings(&self) -> ControlSettingsFile {
        ControlSettingsFile::new(self.root.path().join("config/tickbrew/control.json"))
    }

    fn record_path(&self) -> PathBuf {
        self.root.path().join("state/tickbrew/control.jsonl")
    }

    fn record(&self) -> Vec<Value> {
        fs::read_to_string(self.record_path())
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// A new agent with the rights given, as `("session", "rw-")`; returns its token.
    fn agent(&self, name: &str, rights: &[(&str, &str)]) -> String {
        let name = AgentName::parse(name).unwrap();
        let token = self.settings().add_agent(&name).unwrap();
        for (module, bits) in rights {
            self.settings()
                .set_module_rights(
                    &name,
                    ControlModule::from_name(module).unwrap(),
                    ControlRights::parse(bits).unwrap(),
                )
                .unwrap();
        }
        token.as_str().to_owned()
    }
}

fn config() -> CliConfig {
    CliConfig {
        server: DEFAULT_SERVER.to_owned(),
        token: Some("gateway-token".to_owned()),
        workspace_path: None,
        help: false,
    }
}

fn account(path: &str) -> AccountOption {
    AccountOption {
        path: path.to_owned(),
        title: path.rsplit('/').next().unwrap().to_owned(),
        broker: None,
        environment: None,
        currency: None,
    }
}

/// A window with a connected session of two accounts, the first one selected, and a local workspace.
fn connected_window(dir: &Path) -> TickBrewApp {
    let mut state = AppState::from_workspace_file(dir.join("main.json"), config());
    state.connection = ConnectionState::Connected {
        server: DEFAULT_SERVER.to_owned(),
        user: "alice".to_owned(),
    };
    state.accounts = vec![account(SIM_1), account(SIM_2)];
    state.selected_account = Some(SIM_1.to_owned());
    state.show_connect_form = false;
    TickBrewApp::with_state(state)
}

struct Rig {
    dirs: Dirs,
    app: TickBrewApp,
    ctx: egui::Context,
    events: mpsc::Receiver<Event>,
    sender: mpsc::Sender<Event>,
    lines: VecDeque<(usize, Option<String>)>,
    agents: usize,
}

struct Agent {
    id: usize,
    stream: UnixStream,
}

impl Agent {
    fn send_raw(&mut self, line: &str) {
        // A connection the client has closed refuses the write, which the test then sees as closed.
        let _ = self.stream.write_all(format!("{line}\n").as_bytes());
    }

    fn send(&mut self, id: u64, op: &str, path: &str, body: Value) {
        self.send_raw(&json!({"id": id, "op": op, "path": path, "body": body}).to_string());
    }
}

impl Rig {
    fn new() -> Self {
        Self::with_limits(ControlLimits::default())
    }

    fn with_limits(limits: ControlLimits) -> Self {
        let dirs = Dirs::new();
        let app = connected_window(dirs.root.path());
        let (sender, events) = mpsc::channel();
        let mut rig = Self {
            dirs,
            app,
            ctx: egui::Context::default(),
            events,
            sender,
            lines: VecDeque::new(),
            agents: 0,
        };
        let mut options = rig.dirs.options();
        options.limits = limits;
        let wake = rig.sender.clone();
        rig.app
            .start_control(
                options,
                Arc::new(move || {
                    let _ = wake.send(Event::Wake);
                }),
            )
            .unwrap();
        rig
    }

    fn connect(&mut self) -> Agent {
        let stream = UnixStream::connect(self.app.control_socket().unwrap()).unwrap();
        self.agents += 1;
        let id = self.agents;
        let reader = stream.try_clone().unwrap();
        let sender = self.sender.clone();
        thread::spawn(move || {
            for line in BufReader::new(reader).lines().map_while(Result::ok) {
                if sender.send(Event::Line(id, line)).is_err() {
                    return;
                }
            }
            let _ = sender.send(Event::Closed(id));
        });
        Agent { id, stream }
    }

    fn hello(&mut self, token: &str) -> Agent {
        let mut agent = self.connect();
        agent.send_raw(&json!({"hello": 1, "token": token}).to_string());
        agent
    }

    /// Waits for one event; a line or an end is kept for later.
    fn event(&mut self) -> bool {
        match self
            .events
            .recv_timeout(PATIENCE)
            .expect("nothing happened")
        {
            Event::Wake => true,
            Event::Line(id, line) => {
                self.lines.push_back((id, Some(line)));
                false
            }
            Event::Closed(id) => {
                self.lines.push_back((id, None));
                false
            }
        }
    }

    /// The next thing `agent` receives, `None` for the end of its connection, while the window takes its queue.
    fn next(&mut self, agent: &Agent) -> Option<Value> {
        loop {
            if let Some(i) = self.lines.iter().position(|(id, _)| *id == agent.id) {
                let (_, line) = self.lines.remove(i).unwrap();
                return line.map(|line| serde_json::from_str(&line).unwrap());
            }
            // A frame for whatever woke the window, also for a wake that was already waited for.
            self.app.run_logic(&self.ctx);
            self.event();
        }
    }

    fn line(&mut self, agent: &Agent) -> Value {
        self.next(agent).expect("the connection was closed")
    }

    fn closed(&mut self, agent: &Agent) {
        assert_eq!(self.next(agent), None, "expected the connection to close");
    }

    fn ask(&mut self, agent: &mut Agent, id: u64, op: &str, path: &str, body: Value) -> Value {
        agent.send(id, op, path, body);
        let answer = self.line(agent);
        assert_eq!(answer["id"], id, "{answer}");
        answer
    }

    /// Waits for requests to be in the queue, without running the window.
    fn wait_queued(&mut self, count: usize) {
        while self.app.control_queued() != count {
            self.event();
        }
    }

    /// Runs the window until its mark counts `count` agents.
    fn wait_agents(&mut self, count: usize) {
        loop {
            self.app.run_logic(&self.ctx);
            if self.app.control_mark() == Some(ControlMark::Open { agents: count }) {
                return;
            }
            self.event();
        }
    }

    /// The record, once everything queued for it is written.
    fn record(&self) -> Vec<Value> {
        assert!(self.app.flush_control_record(PATIENCE), "not written");
        self.dirs.record()
    }

    /// Takes the lock of the record, as another process would.
    fn hold_record(&self) -> fs::File {
        let mut lock = self.dirs.record_path().into_os_string();
        lock.push(".lock");
        let held = fs::OpenOptions::new().write(true).open(lock).unwrap();
        rustix::fs::flock(&held, rustix::fs::FlockOperation::LockExclusive).unwrap();
        held
    }

    /// Counts the frames asked for at once from now on.
    fn repaints(&self) -> Arc<AtomicUsize> {
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&asked);
        self.ctx.set_request_repaint_callback(move |info| {
            if info.delay.is_zero() {
                counted.fetch_add(1, Ordering::SeqCst);
            }
        });
        asked
    }

    fn selected(&self) -> Option<&str> {
        self.app.state().selected_account.as_deref()
    }
}

fn code(answer: &Value) -> &str {
    answer["error"]["code"].as_str().unwrap_or_default()
}

fn select(account: &str) -> Value {
    json!({"op": "select_account", "account": account})
}

fn retry() -> Value {
    json!({"op": "retry"})
}

const SESSION: &str = "client:/session";
const EVERYTHING: &[(&str, &str)] = &[("session", "rwx"), ("workspace", "rw-")];

#[test]
fn without_the_option_there_is_no_channel() {
    let env = |_: &str| Err(std::env::VarError::NotPresent);
    let line = parse_command_line(Vec::<OsString>::new(), env).unwrap();
    assert!(!line.control && !line.control_clx);

    let line = parse_command_line(["--control", "--control-clx"].map(OsString::from), env).unwrap();
    assert!(line.control && line.control_clx);
    assert!(USAGE.contains("--control ") && USAGE.contains("--control-clx"));
    assert!(parse_command_line([OsString::from("--control=yes")], env).is_err());

    let dirs = Dirs::new();
    let mut app = connected_window(dirs.root.path());
    app.run_logic(&egui::Context::default());
    assert_eq!(app.control_socket(), None);
    assert_eq!(app.control_mark(), None);
    assert_eq!(
        fs::read_dir(dirs.root.path().join("run")).unwrap().count(),
        0
    );
}

#[test]
fn confirming_the_panic_close_without_the_channel_is_a_usage_error() {
    // It ends before any window, with the usage.
    let output = Command::new(env!("CARGO_BIN_EXE_tickbrew-client"))
        .arg("--control-clx")
        .env_clear()
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("--control-clx needs --control"), "{stderr}");
    assert!(stderr.contains("Usage: tickbrew-client"), "{stderr}");
}

#[test]
fn the_socket_is_private_and_removed_at_the_end() {
    let rig = Rig::new();
    let socket = rig.app.control_socket().unwrap().to_owned();
    let dir = socket.parent().unwrap();
    assert_eq!(dir, rig.dirs.root.path().join("run/tickbrew"));
    assert_eq!(
        socket.file_name().unwrap().to_str().unwrap(),
        format!("client-{}.sock", std::process::id())
    );
    assert_eq!(fs::metadata(dir).unwrap().mode() & 0o7777, 0o700);
    assert_eq!(fs::metadata(&socket).unwrap().mode() & 0o7777, 0o600);
    // Nothing is left of the directory it was bound in.
    assert_eq!(fs::read_dir(dir).unwrap().count(), 1);
    drop(rig.app);
    assert!(!socket.exists());
}

#[test]
fn only_the_socket_that_was_made_is_removed() {
    let rig = Rig::new();
    let socket = rig.app.control_socket().unwrap().to_owned();
    fs::remove_file(&socket).unwrap();
    fs::write(&socket, "another one").unwrap();
    drop(rig.app);
    assert_eq!(fs::read_to_string(&socket).unwrap(), "another one");
}

fn unavailable_cause(app: &mut TickBrewApp, options: ControlOptions) -> String {
    let cause = app.start_control(options, Arc::new(|| {})).unwrap_err();
    assert_eq!(
        app.control_mark(),
        Some(ControlMark::Unavailable {
            cause: cause.clone()
        })
    );
    assert_eq!(app.control_socket(), None);
    app.run_logic(&egui::Context::default());
    cause
}

#[test]
fn a_socket_that_cannot_be_made_is_said_and_the_client_goes_on() {
    let dirs = Dirs::new();
    let mut app = connected_window(dirs.root.path());

    let mut options = dirs.options();
    options.runtime_dir = None;
    assert!(unavailable_cause(&mut app, options).contains("XDG_RUNTIME_DIR"));

    // One that somebody listens on is left alone.
    let dir = dirs.root.path().join("run/tickbrew");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.join(format!("client-{}.sock", std::process::id()));
    let live = UnixListener::bind(&path).unwrap();
    let inode = fs::metadata(&path).unwrap().ino();
    assert!(unavailable_cause(&mut app, dirs.options()).contains("in use"));
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);

    // Nobody listens on it any more: it is replaced.
    drop(live);
    app.start_control(dirs.options(), Arc::new(|| {})).unwrap();
    assert_ne!(app.control_socket(), None);
    drop(app);

    // A directory that others can enter is not used.
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    let mut app = connected_window(dirs.root.path());
    assert!(unavailable_cause(&mut app, dirs.options()).contains("private directory"));
}

#[test]
fn a_connection_that_does_not_greet_as_it_should_is_closed() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[]);
    let wrong = "0".repeat(64);

    for first_line in [
        json!({"hello": 1, "token": wrong}).to_string(),
        json!({"hello": 2, "token": token}).to_string(),
        json!({"id": 1, "op": "read", "path": "client:/"}).to_string(),
        "not json".to_owned(),
    ] {
        let mut agent = rig.connect();
        agent.send_raw(&first_line);
        rig.closed(&agent);
    }
    let record = rig.record();
    assert_eq!(record.len(), 4);
    assert!(record.iter().all(|line| line["event"] == "refusal"
        && line["operation"] == "connect"
        && line["agent"] == Value::Null));
    assert_eq!(record[0]["result"], "auth_failed");

    // Once only.
    let mut agent = rig.hello(&token);
    agent.send_raw(&json!({"hello": 1, "token": token}).to_string());
    rig.closed(&agent);

    // Neither token is written.
    let text = fs::read_to_string(rig.dirs.record_path()).unwrap();
    assert!(!text.contains(&token) && !text.contains(&wrong));
}

#[test]
fn a_peer_that_never_greets_is_closed() {
    let mut rig = Rig::with_limits(ControlLimits {
        hello: Duration::from_millis(300),
        ..ControlLimits::default()
    });
    let silent = rig.connect();
    rig.closed(&silent);

    let record = rig.record();
    assert_eq!(record.len(), 1);
    assert_eq!(record[0]["event"], "refusal");
    assert_eq!(record[0]["operation"], "connect");
}

#[test]
fn a_line_longer_than_the_limit_is_answered_and_ends_the_connection() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[]);
    let mut agent = rig.hello(&token);
    let writer = agent.stream.try_clone().unwrap();
    let send = thread::spawn(move || {
        let _ = (&writer).write_all(&vec![b'x'; 1024 * 1024 + 2]);
    });
    let answer = rig.line(&agent);
    assert_eq!(code(&answer), "invalid", "{answer}");
    rig.closed(&agent);
    send.join().unwrap();

    // One of exactly the limit is read, whatever it says.
    agent = rig.hello(&token);
    let mut request = r#"{"id":1,"op":"read","path":"client:/""#.to_owned();
    request.push_str(&" ".repeat(1024 * 1024 - request.len() - 1));
    request.push('}');
    agent.send_raw(&request);
    assert_eq!(
        rig.line(&agent)["ok"],
        json!({"operations": [{"path": "client:/", "op": "read"}]})
    );
}

#[test]
fn an_agent_without_rights_learns_only_what_it_may_do() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[]);
    let mut agent = rig.hello(&token);

    let answer = rig.ask(&mut agent, 1, "read", "client:/", json!({}));
    assert_eq!(
        answer["ok"],
        json!({"operations": [{"path": "client:/", "op": "read"}]})
    );

    let mut refusals = Vec::new();
    for (id, op, path, body) in [
        (2, "read", SESSION, json!({})),
        (3, "watch", SESSION, json!({})),
        (4, "exec", SESSION, select(SIM_2)),
        (5, "exec", SESSION, retry()),
        // What does not exist, or is not served yet, is the same.
        (6, "read", "client:/window", json!({})),
        (7, "read", "client:/nothing", json!({})),
        (8, "exec", SESSION, json!({"op": "log_out"})),
        (9, "watch", "client:/", json!({})),
        // The rights are looked at before the body.
        (
            10,
            "exec",
            SESSION,
            json!({"op": "select_account", "account": 7}),
        ),
    ] {
        refusals.push(rig.ask(&mut agent, id, op, path, body)["error"].clone());
    }
    let forbidden = json!({"code": "forbidden", "message": "forbidden"});
    assert!(refusals.iter().all(|r| *r == forbidden), "{refusals:?}");
    assert_eq!(rig.selected(), Some(SIM_1));

    let record = rig.record();
    assert_eq!(
        record.len(),
        1 + refusals.len(),
        "one per connection and per refusal"
    );
    assert_eq!(record[0]["event"], "connection");
    assert_eq!(record[0]["agent"], "helper");
    assert_eq!(record[0]["result"], "connected");
    assert_eq!(record[3]["event"], "refusal");
    assert_eq!(record[3]["path"], SESSION);
    assert_eq!(record[3]["operation"], "select_account");
    assert_eq!(
        record[3]["rights_used"],
        json!(["workspace:w", "session:w"])
    );
    assert_eq!(record[3]["result"], "forbidden");
}

#[test]
fn client_root_lists_what_the_rights_allow() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[("session", "r-x")]);
    let mut agent = rig.hello(&token);
    let answer = rig.ask(&mut agent, 1, "read", "client:/", json!({}));
    assert_eq!(
        answer["ok"]["operations"],
        json!([
            {"path": "client:/", "op": "read"},
            {"path": SESSION, "op": "read"},
            {"path": SESSION, "op": "watch"},
            {"path": SESSION, "op": "exec", "name": "retry"},
        ])
    );
}

#[test]
fn selecting_an_account_changes_the_window_and_is_recorded() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    assert!(!rig.app.state().agent_selected_account());

    let answer = rig.ask(&mut agent, 1, "exec", SESSION, select(SIM_2));
    assert_eq!(answer["ok"], json!({}), "{answer}");
    assert_eq!(rig.selected(), Some(SIM_2));
    assert!(rig.app.state().agent_selected_account());

    let record = rig.record();
    let lines: Vec<Value> = record[1..]
        .iter()
        .map(|line| {
            json!([
                line["event"],
                line["agent"],
                line["path"],
                line["operation"],
                line["rights_used"],
                line["result"]
            ])
        })
        .collect();
    let rights = json!(["workspace:w", "session:w"]);
    assert_eq!(
        lines,
        [
            json!([
                "dispatched",
                "helper",
                SESSION,
                "select_account",
                rights,
                "dispatched"
            ]),
            json!(["outcome", "helper", SESSION, "select_account", rights, "ok"]),
        ]
    );
    assert_eq!(record[1]["client"], std::process::id());
    assert!(record[1]["time"].as_u64().unwrap() > 0);
    assert!(
        !fs::read_to_string(rig.dirs.record_path())
            .unwrap()
            .contains(SIM_2)
    );

    // A person who selects an account ends it.
    rig.app.dispatch(Action::SelectAccount(SIM_1.to_owned()));
    assert!(!rig.app.state().agent_selected_account());
}

#[test]
fn an_exec_that_does_not_fit_the_window_is_a_conflict_and_changes_nothing() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    let form = rig.app.state().show_connect_form;

    let unknown = rig.ask(
        &mut agent,
        1,
        "exec",
        SESSION,
        select("adapter:/sim/demo/SIM-009"),
    );
    assert_eq!(code(&unknown), "conflict");
    // Connected and healthy: there is nothing to retry.
    let nothing = rig.ask(&mut agent, 2, "exec", SESSION, retry());
    assert_eq!(code(&nothing), "conflict");
    for (id, body) in [
        (3, json!({"op": "select_account"})),
        (
            4,
            json!({"op": "select_account", "account": SIM_2, "now": true}),
        ),
        (5, json!({"op": "retry", "server": "http://elsewhere:1"})),
    ] {
        let answer = rig.ask(&mut agent, id, "exec", SESSION, body);
        assert_eq!(code(&answer), "invalid", "{answer}");
    }

    // While a panic close is on the screen.
    let other = connected_window(rig.dirs.root.path());
    rig.app.clx_mut().start(other.state(), None);
    let busy = rig.ask(&mut agent, 6, "exec", SESSION, select(SIM_2));
    assert_eq!(code(&busy), "conflict");
    assert!(
        busy["error"]["message"]
            .as_str()
            .unwrap()
            .contains("panic close")
    );
    rig.app.clx_mut().cancel();

    rig.app.state_mut().connection = ConnectionState::Disconnected;
    let offline = rig.ask(&mut agent, 7, "exec", SESSION, select(SIM_2));
    assert_eq!(code(&offline), "conflict");

    assert_eq!(rig.selected(), Some(SIM_1));
    assert_eq!(rig.app.state().connection, ConnectionState::Disconnected);
    assert_eq!(rig.app.state().show_connect_form, form);
    assert!(
        rig.record()[1..]
            .iter()
            .all(|line| line["event"] == "refusal")
    );
}

#[test]
fn retry_connects_again_only_to_the_server_of_the_token() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[("session", "--x")]);
    let mut agent = rig.hello(&token);
    let failed = |server: &str| ConnectionState::Failed {
        server: server.to_owned(),
        cause: "refused".to_owned(),
    };

    // A failure of a server that the token was not submitted to: nothing to retry, and no form.
    rig.app.state_mut().connection = failed("http://elsewhere:1");
    let answer = rig.ask(&mut agent, 1, "exec", SESSION, retry());
    assert_eq!(code(&answer), "conflict", "{answer}");
    assert!(!rig.app.state().show_connect_form);

    // Whatever a person has written in the form, the server is the one of the token.
    rig.app.state_mut().connection = failed(DEFAULT_SERVER);
    rig.app.state_mut().connect_server_input = "http://elsewhere:1".to_owned();
    let answer = rig.ask(&mut agent, 2, "exec", SESSION, retry());
    assert_eq!(answer["ok"], json!({}), "{answer}");
    assert_eq!(
        rig.app.state().connection,
        ConnectionState::Connecting {
            server: DEFAULT_SERVER.to_owned()
        }
    );
    assert!(!rig.app.state().show_connect_form);
    let record = rig.record();
    assert_eq!(record.last().unwrap()["operation"], "retry");
    assert_eq!(record.last().unwrap()["rights_used"], json!(["session:x"]));
}

#[test]
fn the_session_is_read_and_each_change_of_it_is_one_event() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[("session", "r--")]);
    let mut agent = rig.hello(&token);
    let session = json!({
        "server": DEFAULT_SERVER,
        "user": "alice",
        "link": "connected",
        "engine": null,
        "account": SIM_1,
        "workspace": {"path": "workspaces:/local/main", "save": "clean", "cause": null},
    });
    let read = rig.ask(&mut agent, 1, "read", SESSION, json!({}));
    assert_eq!(read["ok"], session);

    let first = rig.ask(&mut agent, 2, "watch", SESSION, json!({}));
    assert_eq!(first, json!({"id": 2, "event": session}));

    // Frames in which nothing changes send nothing.
    rig.app.run_logic(&rig.ctx);
    rig.app.run_logic(&rig.ctx);
    rig.app.dispatch(Action::SelectAccount(SIM_2.to_owned()));
    rig.app.run_logic(&rig.ctx);
    assert_eq!(rig.line(&agent)["event"]["account"], SIM_2);

    // An address that a client would not accept is never told.
    rig.app.state_mut().connection = ConnectionState::Failed {
        server: "http://alice:secret@host:1".to_owned(),
        cause: "http://alice:secret@host:1 refused".to_owned(),
    };
    rig.app.state_mut().workspace_status =
        tickbrew_client::state::WorkspaceStatus::SaveError("disk full".to_owned());
    rig.app.run_logic(&rig.ctx);
    let event = rig.line(&agent)["event"].clone();
    assert_eq!(event["server"], Value::Null);
    assert_eq!(event["link"], "failed");
    assert_eq!(event["account"], Value::Null);
    assert_eq!(event["workspace"]["save"], "error");
    assert_eq!(event["workspace"]["cause"], "disk full");
    assert!(!event.to_string().contains("secret"));

    // The right is revoked: the watch ends, and nothing more of the session is told.
    rig.dirs
        .settings()
        .revoke(&AgentName::parse("helper").unwrap(), None)
        .unwrap();
    assert_eq!(
        rig.line(&agent),
        json!({"id": 2, "closed": "grant_revoked"})
    );
    let read = rig.ask(&mut agent, 3, "read", SESSION, json!({}));
    assert_eq!(code(&read), "forbidden");
}

#[test]
fn a_right_revoked_while_the_request_waits_refuses_it() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    agent.send(1, "exec", SESSION, select(SIM_2));
    rig.wait_queued(1);
    rig.dirs
        .settings()
        .set_module_rights(
            &AgentName::parse("helper").unwrap(),
            ControlModule::Session,
            ControlRights::READ,
        )
        .unwrap();
    rig.app.run_logic(&rig.ctx);
    assert_eq!(code(&rig.line(&agent)), "forbidden");
    assert_eq!(rig.selected(), Some(SIM_1));
}

#[test]
fn a_request_the_window_does_not_take_is_withdrawn_and_never_applied() {
    let mut rig = Rig::with_limits(ControlLimits {
        request: Duration::from_millis(100),
        ..ControlLimits::default()
    });
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    agent.send(1, "exec", SESSION, select(SIM_2));

    // The window does not run.
    let answer = loop {
        if let Some((_, line)) = rig.lines.pop_front() {
            break serde_json::from_str::<Value>(&line.unwrap()).unwrap();
        }
        rig.event();
    };
    assert_eq!(code(&answer), "unavailable", "{answer}");
    assert_eq!(rig.app.control_queued(), 0);
    rig.app.run_logic(&rig.ctx);
    assert_eq!(rig.selected(), Some(SIM_1));

    let record = rig.record();
    assert_eq!(record.len(), 2);
    assert_eq!(record[1]["event"], "refusal");
    assert_eq!(record[1]["result"], "unavailable");
}

#[test]
fn a_request_of_a_connection_that_ended_before_it_was_taken_is_not_applied() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    agent.send(1, "exec", SESSION, select(SIM_2));
    rig.wait_queued(1);
    agent.stream.shutdown(std::net::Shutdown::Both).unwrap();
    rig.wait_queued(0);
    rig.app.run_logic(&rig.ctx);
    assert_eq!(rig.selected(), Some(SIM_1));
}

#[test]
fn settings_that_become_invalid_close_everything() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let other_token = rig.dirs.agent("other", EVERYTHING);
    let mut agent = rig.hello(&token);
    let other = rig.hello(&other_token);
    rig.wait_agents(2);
    rig.ask(&mut agent, 1, "watch", SESSION, json!({}));
    agent.send(2, "exec", SESSION, select(SIM_2));
    rig.wait_queued(1);

    let path = rig.dirs.settings().path().to_owned();
    let valid = fs::read(&path).unwrap();
    fs::write(&path, "{\"schema\":1}").unwrap();
    rig.app.run_logic(&rig.ctx);
    assert_eq!(rig.app.control_queued(), 0);
    rig.closed(&agent);
    rig.closed(&other);
    assert_eq!(rig.selected(), Some(SIM_1), "the queue is discarded");
    let Some(ControlMark::Refusing { cause }) = rig.app.control_mark() else {
        panic!("the window says why: {:?}", rig.app.control_mark());
    };
    assert!(cause.contains("agents"), "{cause}");
    assert_eq!(rig.record().last().unwrap()["result"], "settings_invalid");

    let late = rig.hello(&token);
    rig.closed(&late);

    // Missing is refused too, and said.
    fs::remove_file(&path).unwrap();
    rig.app.run_logic(&rig.ctx);
    let Some(ControlMark::Refusing { cause }) = rig.app.control_mark() else {
        panic!("the window says why");
    };
    assert!(cause.contains("control.json does not exist"), "{cause}");

    fs::write(&path, valid).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    rig.app.run_logic(&rig.ctx);
    let mut agent = rig.hello(&token);
    assert_eq!(rig.ask(&mut agent, 1, "read", SESSION, json!({}))["id"], 1);
}

#[test]
fn a_removed_agent_and_a_new_token_close_only_its_connections() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let other_token = rig.dirs.agent("other", EVERYTHING);
    let mut agent = rig.hello(&token);
    let mut other = rig.hello(&other_token);
    rig.wait_agents(2);
    rig.ask(&mut agent, 1, "watch", SESSION, json!({}));

    let helper = AgentName::parse("helper").unwrap();
    rig.dirs.settings().remove_agent(&helper).unwrap();
    rig.closed(&agent);
    rig.ask(&mut other, 1, "read", SESSION, json!({}));
    rig.wait_agents(1);

    // The same name with another token is another agent.
    let other_name = AgentName::parse("other").unwrap();
    rig.dirs.settings().remove_agent(&other_name).unwrap();
    rig.dirs.agent("other", EVERYTHING);
    rig.closed(&other);
}

#[test]
fn a_reader_that_falls_behind_loses_its_watch_and_blocks_nothing() {
    let mut rig = Rig::with_limits(ControlLimits {
        watch_backlog: 4,
        ..ControlLimits::default()
    });
    let token = rig.dirs.agent("helper", &[("session", "r--")]);
    let mut stream = UnixStream::connect(rig.app.control_socket().unwrap()).unwrap();
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    for line in [
        json!({"hello": 1, "token": token}),
        json!({"id": 1, "op": "watch", "path": SESSION}),
    ] {
        stream.write_all(format!("{line}\n").as_bytes()).unwrap();
    }
    rig.wait_queued(1);
    rig.app.run_logic(&rig.ctx);

    // Nobody reads while the session changes far more often than the socket can hold.
    for change in 0..4000 {
        let account = if change % 2 == 0 { SIM_2 } else { SIM_1 };
        rig.app.dispatch(Action::SelectAccount(account.to_owned()));
        rig.app.run_logic(&rig.ctx);
    }

    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut next = || {
        let mut line = String::new();
        assert!(reader.read_line(&mut line).unwrap() > 0, "closed");
        serde_json::from_str::<Value>(&line).unwrap()
    };
    let mut events = 0;
    let end = loop {
        let line = next();
        if line.get("event").is_none() {
            break line;
        }
        events += 1;
    };
    assert_eq!(end, json!({"id": 1, "closed": "lagged"}));
    assert!(events < 4000, "{events}");

    // The connection goes on, and the watch is over.
    stream
        .write_all(b"{\"id\":1,\"op\":\"read\",\"path\":\"client:/\"}\n")
        .unwrap();
    rig.wait_queued(1);
    rig.app.dispatch(Action::SelectAccount(SIM_2.to_owned()));
    rig.app.run_logic(&rig.ctx);
    assert!(next().get("ok").is_some());
}

#[test]
fn a_connection_has_a_limit_of_requests_and_of_watches() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[("session", "r--")]);
    let mut agent = rig.hello(&token);
    for id in 1..=17 {
        agent.send(id, "watch", SESSION, json!({}));
    }
    // The window has not run: the answer of the one too many does not wait for it.
    let over = loop {
        if let Some((_, line)) = rig.lines.pop_front() {
            break serde_json::from_str::<Value>(&line.unwrap()).unwrap();
        }
        rig.event();
    };
    assert_eq!(
        (over["id"].as_u64(), code(&over)),
        (Some(17), "rate_limited")
    );
    for id in 1..=16 {
        assert_eq!(rig.line(&agent)["id"], id);
    }

    // Sixteen watches are open: no seventeenth, but the other requests go on.
    let seventeenth = rig.ask(&mut agent, 18, "watch", SESSION, json!({}));
    assert_eq!(code(&seventeenth), "rate_limited", "{seventeenth}");
    let read = rig.ask(&mut agent, 19, "read", SESSION, json!({}));
    assert!(read.get("ok").is_some(), "{read}");
    let in_use = rig.ask(&mut agent, 1, "read", SESSION, json!({}));
    assert_eq!(code(&in_use), "invalid");
    assert_eq!(
        rig.dirs
            .record()
            .iter()
            .filter(|line| line["result"] == "rate_limited")
            .count(),
        2
    );
}

#[test]
fn a_request_in_the_wrong_shape_is_invalid() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[("session", "r--")]);
    let mut agent = rig.hello(&token);
    for request in [
        json!({"id": 1, "op": "write", "path": SESSION}),
        json!({"id": 1, "op": "read"}),
        json!({"id": 1, "op": "read", "path": SESSION, "body": 1}),
        json!({"id": 1, "op": "read", "path": SESSION, "extra": 1}),
        json!({"id": 1, "op": "read", "path": SESSION, "body": {"all": true}}),
    ] {
        agent.send_raw(&request.to_string());
        let answer = rig.line(&agent);
        assert_eq!(
            (answer["id"].as_u64(), code(&answer)),
            (Some(1), "invalid"),
            "{request}"
        );
    }
    agent.send_raw(r#"{"op":"read","path":"client:/"}"#);
    rig.closed(&agent);
}

#[test]
fn there_are_at_most_eight_connections() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[]);
    let mut agents: Vec<Agent> = (0..8).map(|_| rig.hello(&token)).collect();
    for agent in &mut agents {
        rig.ask(agent, 1, "read", "client:/", json!({}));
    }
    let ninth = rig.connect();
    assert_eq!(code(&rig.line(&ninth)), "rate_limited");
    rig.closed(&ninth);

    // The place of one that ends is taken again.
    let gone = agents.pop().unwrap();
    gone.stream.shutdown(std::net::Shutdown::Both).unwrap();
    rig.closed(&gone);
    let deadline = Instant::now() + PATIENCE;
    let mut again = loop {
        assert!(Instant::now() < deadline, "the place was not given back");
        let mut agent = rig.hello(&token);
        agent.send(1, "read", "client:/", json!({}));
        let line = rig.line(&agent);
        if line.get("ok").is_some() {
            break agent;
        }
    };
    rig.ask(&mut again, 2, "read", "client:/", json!({}));
}

#[test]
fn an_exec_that_cannot_be_recorded_changes_nothing() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    // The record cannot be written: something else has its name.
    fs::create_dir_all(rig.dirs.record_path()).unwrap();
    let mut agent = rig.hello(&token);
    let answer = rig.ask(&mut agent, 1, "exec", SESSION, select(SIM_2));
    assert_eq!(code(&answer), "unavailable", "{answer}");
    assert_eq!(rig.selected(), Some(SIM_1));
    assert!(!rig.app.state().agent_selected_account());
}

#[test]
fn a_record_that_is_held_stops_the_exec_and_not_the_window() {
    let mut rig = Rig::with_limits(ControlLimits {
        record: Duration::from_millis(100),
        ..ControlLimits::default()
    });
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    rig.wait_agents(1);
    rig.record();
    let held = rig.hold_record();

    let answer = rig.ask(&mut agent, 1, "exec", SESSION, select(SIM_2));
    assert_eq!(code(&answer), "unavailable", "{answer}");
    assert_eq!(rig.selected(), Some(SIM_1));
    drop(held);

    // What was given up is never written, also once the lock is free, and the next one works.
    rig.record();
    let answer = rig.ask(&mut agent, 2, "exec", SESSION, select(SIM_2));
    assert_eq!(answer["ok"], json!({}), "{answer}");
    let events: Vec<Value> = rig.record().iter().map(|l| l["event"].clone()).collect();
    assert_eq!(events, ["connection", "dispatched", "outcome"]);
}

#[test]
fn the_socket_thread_waits_for_no_file() {
    // Longer than the test waits: nothing on the thread of the sockets may wait for the record.
    let mut rig = Rig::with_limits(ControlLimits {
        record: PATIENCE * 3,
        ..ControlLimits::default()
    });
    let token = rig.dirs.agent("helper", &[]);
    let first = rig.hello(&token);
    rig.wait_agents(1);
    rig.record();
    let held = rig.hold_record();

    let mut agent = rig.hello(&token);
    for id in [1, 2] {
        // Answered, both a read and a line that is wrong, while the record takes nothing.
        agent.send(id, "read", "client:/", json!({}));
        assert_eq!(rig.line(&agent)["id"], id);
    }
    agent.send_raw(r#"{"id":3,"op":"write","path":"client:/"}"#);
    assert_eq!(code(&rig.line(&agent)), "invalid");
    drop(held);
    let record = rig.record();
    let results: Vec<Value> = record.iter().map(|l| l["result"].clone()).collect();
    assert_eq!(results, ["connected", "connected", "invalid"]);
    drop(first);
}

#[test]
fn a_frame_takes_a_limit_of_requests_and_asks_for_another() {
    for (limits, left) in [
        (
            ControlLimits {
                frame_requests: 2,
                frame_time: PATIENCE,
                ..ControlLimits::default()
            },
            3,
        ),
        // No time at all: one is still taken.
        (
            ControlLimits {
                frame_time: Duration::ZERO,
                ..ControlLimits::default()
            },
            4,
        ),
    ] {
        let mut rig = Rig::with_limits(limits);
        let token = rig.dirs.agent("helper", &[]);
        let mut agent = rig.hello(&token);
        for id in 1..=5 {
            agent.send(id, "read", "client:/", json!({}));
        }
        rig.wait_queued(5);
        let asked = rig.repaints();
        rig.app.run_logic(&rig.ctx);
        assert_eq!(rig.app.control_queued(), left);
        assert!(asked.load(Ordering::SeqCst) > 0, "no other frame");
        for id in 1..=5 {
            assert_eq!(rig.line(&agent)["id"], id);
        }
    }
}

#[test]
fn a_change_an_agent_made_asks_for_the_frame_that_follows_it() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    rig.wait_agents(1);
    agent.send(1, "exec", SESSION, select(SIM_2));
    rig.wait_queued(1);
    let asked = rig.repaints();
    rig.app.run_logic(&rig.ctx);
    assert_eq!(rig.selected(), Some(SIM_2));
    assert!(asked.load(Ordering::SeqCst) > 0, "no other frame");
}

#[test]
fn the_panic_close_is_brought_up_to_date_before_the_queue() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    // A confirmation of the first account is on its way when a person selects the other one: the frame gives it up.
    let other = connected_window(rig.dirs.root.path());
    rig.app.clx_mut().start(other.state(), None);
    rig.app.dispatch(Action::SelectAccount(SIM_2.to_owned()));
    agent.send(1, "exec", SESSION, select(SIM_1));
    rig.wait_queued(1);
    rig.app.run_logic(&rig.ctx);
    let answer = rig.line(&agent);
    assert_eq!(answer["ok"], json!({}), "{answer}");
    assert_eq!(rig.selected(), Some(SIM_1));
}

#[test]
fn a_watch_sees_what_a_frame_changed_once() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[("session", "r--")]);
    let mut agent = rig.hello(&token);
    agent.send(1, "watch", SESSION, json!({}));
    rig.wait_queued(1);
    // The same frame takes the watch and saves the workspace.
    rig.app.state_mut().save_debounce = Duration::ZERO;
    rig.app.dispatch(Action::AddModule {
        kind: "orders".to_owned(),
    });
    rig.app.run_logic(&rig.ctx);
    assert_eq!(rig.line(&agent)["event"]["workspace"]["save"], "saved");
    agent.send(2, "read", "client:/", json!({}));
    assert_eq!(rig.line(&agent)["id"], 2);
}

#[test]
fn an_agent_cannot_select_an_account_for_a_workspace_that_takes_no_change() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    rig.app.state_mut().save_blocked = true;
    let before = rig.app.state().workspace.clone();

    let answer = rig.ask(&mut agent, 1, "exec", SESSION, select(SIM_2));
    assert_eq!(code(&answer), "conflict", "{answer}");
    assert_eq!(rig.selected(), Some(SIM_1));
    assert!(!rig.app.state().agent_selected_account());
    assert!(!rig.app.state().is_pending_account_rebind());
    assert_eq!(rig.app.state().workspace, before);

    // A person still can.
    rig.app.dispatch(Action::SelectAccount(SIM_2.to_owned()));
    assert_eq!(rig.selected(), Some(SIM_2));
}

#[test]
fn a_directory_left_by_another_run_does_not_stop_the_socket() {
    let dirs = Dirs::new();
    let dir = dirs.root.path().join("run/tickbrew");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    for n in 0..1000 {
        fs::create_dir(dir.join(format!(".tb-{}-{n}", std::process::id()))).unwrap();
    }
    let mut app = connected_window(dirs.root.path());
    app.start_control(dirs.options(), Arc::new(|| {})).unwrap();
    assert_ne!(app.control_socket(), None);
}

#[test]
fn at_the_end_connections_are_closed_and_the_record_is_written() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", EVERYTHING);
    let mut agent = rig.hello(&token);
    agent.send(1, "exec", SESSION, select(SIM_2));
    rig.wait_queued(1);
    drop(rig.app);

    // Already there, with nothing left to wait for.
    let record = rig.dirs.record();
    assert_eq!(record.len(), 2, "{record:?}");
    assert_eq!(record[1]["operation"], "select_account");
    assert_eq!(record[1]["result"], "unavailable");
    loop {
        match rig.events.recv_timeout(PATIENCE).expect("still open") {
            Event::Closed(id) => break assert_eq!(id, agent.id),
            Event::Wake => {}
            Event::Line(_, line) => panic!("{line}"),
        }
    }
}

fn window(app: TickBrewApp) -> Harness<'static, TickBrewApp> {
    // The smallest size the window allows: the mark has to fit beside everything else.
    Harness::builder()
        .with_size(vec2(960.0, 600.0))
        .build_ui_state(|ui, app| app.render_ui(ui), app)
}

#[test]
fn the_top_bar_marks_the_open_channel_and_says_why_it_refuses() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("helper", &[]);
    let mut agent = rig.hello(&token);
    rig.ask(&mut agent, 1, "read", "client:/", json!({}));
    let path = rig.dirs.settings().path().to_owned();

    let mut harness = window(rig.app);
    harness.run();
    harness.get_by_label("Agent control open, 1 connected agent");
    harness
        .state_mut()
        .dispatch(Action::SetTheme(ThemeMode::Light));
    harness.run();
    harness.get_by_label("Agent control open, 1 connected agent");

    fs::write(&path, "nothing").unwrap();
    harness.run();
    let Some(ControlMark::Refusing { cause }) = harness.state().control_mark() else {
        panic!("the window says why");
    };
    // A long cause is cut to what is left of the bar, and covers none of it.
    let mark = harness
        .get_by_label(&format!("Agent control refuses every request: {cause}"))
        .rect();
    assert!(
        mark.left() >= harness.get_by_label("1D").rect().right(),
        "{mark:?}"
    );
    assert!(
        mark.right() <= harness.get_by_label("Account selector").rect().left(),
        "{mark:?}"
    );
    harness.get_by_label("Panic close SIM-001");
}

#[test]
fn the_top_bar_has_no_mark_without_the_option() {
    let dirs = Dirs::new();
    let mut harness = window(connected_window(dirs.root.path()));
    harness.run();
    assert!(harness.query_by_label_contains("Agent control").is_none());
}

const WINDOW: &str = "client:/window";
const CANON_ACC_1: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const CANON_ACC_2: &str = "adapter:/sim/TickBrew/sim/SIM-002";
const ALL_RIGHTS: &[(&str, &str)] = &[
    ("workspace", "rwx"),
    ("chart", "rwx"),
    ("watchlist", "rwx"),
    ("positions", "rwx"),
    ("orders", "rwx"),
    ("account", "rwx"),
    ("clx", "rwx"),
    ("session", "rwx"),
    ("screen", "rwx"),
];

fn view_id_of(app: &TickBrewApp, kind: &str) -> String {
    app.state()
        .workspace
        .layout
        .views
        .iter()
        .find(|v| v.kind == kind)
        .unwrap()
        .id
        .clone()
}

fn populate_sim1_live_data(app: &mut TickBrewApp, bar_count: usize) {
    app.state_mut().accounts = vec![account(CANON_ACC_1), account(CANON_ACC_2)];
    app.state_mut().selected_account = Some(CANON_ACC_1.to_owned());
    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    let gbp = format!("{CANON_ACC_1}/instruments/cfd/GBPUSD");
    let mut store = AccountStore::new(CANON_ACC_1);
    let instruments: Instruments = serde_json::from_value(json!({
        "instruments": [
            {"path": eur, "symbol": "EURUSD", "kind": "cfd", "quote_currency": "USD", "price_precision": 5, "tick_size": "0.00001", "size_increment": "1"},
            {"path": gbp, "symbol": "GBPUSD", "kind": "cfd", "quote_currency": "USD", "price_precision": 5, "tick_size": "0.00001", "size_increment": "1"}
        ]
    }))
    .unwrap();
    store.apply_instruments(Ok(instruments));
    store.apply(
        AccountStream::Balance,
        WatchEvent::Message(json!({
            "type": "balance",
            "path": CANON_ACC_1,
            "currency": "USD",
            "balance": "100000.00",
            "ts_event": 1_766_599_200_000_000_000_u64
        })),
    );
    store.apply(
        AccountStream::Link,
        WatchEvent::Message(json!({
            "type": "link",
            "path": CANON_ACC_1,
            "state": "current",
            "connected": true,
            "ts_event": 1_766_599_200_000_000_000_u64
        })),
    );
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "positions": [
                {
                    "position_id": "P-OPEN",
                    "path": CANON_ACC_1,
                    "symbol": "EURUSD",
                    "state": "open",
                    "side": "long",
                    "quantity": "10000",
                    "avg_px_open": "1.08500",
                    "unrealized_pnl": "25.40",
                    "realized_pnl": "0.00",
                    "currency": "USD",
                    "owner": "alice",
                    "ts_opened": 1_766_599_200_000_000_000_u64,
                    "ts_event": 1_766_599_200_000_000_000_u64
                },
                {
                    "position_id": "P-CLOSED",
                    "path": CANON_ACC_1,
                    "symbol": "GBPUSD",
                    "state": "closed",
                    "side": "short",
                    "quantity": "5000",
                    "avg_px_open": "1.27000",
                    "realized_pnl": "12.00",
                    "currency": "USD",
                    "owner": "alice",
                    "ts_opened": 1_766_598_000_000_000_000_u64,
                    "ts_closed": 1_766_598_600_000_000_000_u64,
                    "ts_event": 1_766_598_600_000_000_000_u64
                }
            ]
        })),
    );
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [
                {
                    "command_id": "O-WORK",
                    "path": CANON_ACC_1,
                    "symbol": "EURUSD",
                    "side": "buy",
                    "order_type": "limit",
                    "quantity": "10000",
                    "filled_quantity": "0",
                    "price": "1.08000",
                    "state": "accepted",
                    "custody": "venue",
                    "history": [{"state": "accepted", "ts_event": 1_766_599_210_000_000_000_u64}]
                },
                {
                    "command_id": "O-FILL",
                    "path": CANON_ACC_1,
                    "symbol": "GBPUSD",
                    "side": "sell",
                    "order_type": "market",
                    "quantity": "5000",
                    "filled_quantity": "5000",
                    "price": "1.27000",
                    "state": "filled",
                    "custody": "venue",
                    "history": [{"state": "filled", "ts_event": 1_766_599_205_000_000_000_u64}]
                }
            ]
        })),
    );
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "external_orders": []
        })),
    );

    let mut q_eur = QuoteStore::new(&format!("{eur}/quotes"));
    q_eur.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": eur,
        "bid": "1.08500",
        "ask": "1.08520",
        "ts_event": 1_766_599_200_000_000_000_u64
    })));
    let mut q_gbp = QuoteStore::new(&format!("{gbp}/quotes"));
    q_gbp.apply(WatchEvent::Message(json!({
        "type": "quote",
        "path": gbp,
        "bid": "1.26800",
        "ask": "1.26830",
        "ts_event": 1_766_599_200_000_000_000_u64
    })));

    let base_ns = 1_766_560_000_000_000_000_u64;
    let step_ns = 60_000_000_000_u64;
    let bars: Vec<Bar> = (0..bar_count as u64)
        .map(|i| {
            let p = rust_decimal::Decimal::new(108_500 + (i % 20) as i64, 5);
            Bar {
                start_ns: base_ns + i * step_ns,
                open: p,
                high: p + rust_decimal::Decimal::new(15, 5),
                low: p - rust_decimal::Decimal::new(10, 5),
                close: p + rust_decimal::Decimal::new(5, 5),
                partial: false,
            }
        })
        .collect();
    let bars_view = BarsView {
        interval_ns: step_ns,
        price_side: "bid",
        since_ns: bars.first().map(|b| b.start_ns),
        bars: Arc::new(bars),
        late: 0,
        unreadable: 0,
    };

    let mut quotes = std::collections::BTreeMap::new();
    quotes.insert(eur.clone(), q_eur.view());
    quotes.insert(gbp, q_gbp.view());
    let mut bars_map = std::collections::BTreeMap::new();
    if bar_count > 0 {
        bars_map.insert(eur.clone(), bars_view);
    }

    app.state_mut().set_live_data(LiveData {
        account_path: Some(CANON_ACC_1.to_owned()),
        account_view: Some(store.view()),
        quotes,
        bars: bars_map,
    });
    app.state_mut()
        .workspace
        .live
        .bindings
        .insert("A".to_owned(), eur);
}

#[test]
fn client_root_lists_variable_paths_for_each_right() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let orders_id = view_id_of(&rig.app, "orders");

    let ws_r_tok = rig.dirs.agent("ws-r", &[("workspace", "r--")]);
    let mut ws_r = rig.hello(&ws_r_tok);
    let ops = rig.ask(&mut ws_r, 1, "read", "client:/", json!({}))["ok"]["operations"].clone();
    let arr = ops.as_array().unwrap();
    assert!(arr.contains(&json!({"path": WINDOW, "op": "read"})));
    assert!(arr.contains(&json!({"path": WINDOW, "op": "watch"})));
    assert!(arr.contains(&json!({"path": ws_path, "op": "read"})));
    assert!(arr.contains(&json!({"path": ws_path, "op": "watch"})));
    assert!(arr.contains(&json!({"path": format!("{ws_path}/views/{chart_id}"), "op": "read"})));
    assert!(!arr.iter().any(|e| e["name"] == "apply"));
    assert!(
        !arr.iter()
            .any(|e| e["path"].as_str().unwrap().starts_with("client:/views/"))
    );

    // workspace:w without workspace:r sees apply and workspace-w window ops, never view ids.
    let ws_w_tok = rig.dirs.agent("ws-w", &[("workspace", "-w-")]);
    let mut ws_w = rig.hello(&ws_w_tok);
    let ops = rig.ask(&mut ws_w, 1, "read", "client:/", json!({}))["ok"]["operations"].clone();
    let arr = ops.as_array().unwrap();
    assert!(arr.contains(&json!({"path": ws_path, "op": "exec", "name": "apply"})));
    assert!(arr.contains(&json!({"path": WINDOW, "op": "exec", "name": "focus_view"})));
    assert!(
        !arr.iter()
            .any(|e| e["path"].as_str().unwrap().contains("/views/"))
    );

    // chart:rw sees only client:/views/<chart_id> (read, watch, set_range, follow_latest).
    let ch_tok = rig.dirs.agent("ch", &[("chart", "rw-")]);
    let mut ch = rig.hello(&ch_tok);
    let ops = rig.ask(&mut ch, 1, "read", "client:/", json!({}))["ok"]["operations"].clone();
    let arr = ops.as_array().unwrap();
    let chart_path = format!("client:/views/{chart_id}");
    assert!(arr.contains(&json!({"path": chart_path, "op": "read"})));
    assert!(arr.contains(&json!({"path": chart_path, "op": "watch"})));
    assert!(arr.contains(&json!({"path": chart_path, "op": "exec", "name": "set_range"})));
    assert!(arr.contains(&json!({"path": chart_path, "op": "exec", "name": "follow_latest"})));
    assert!(
        !arr.iter()
            .any(|e| e["path"] == format!("client:/views/{orders_id}"))
    );
    assert!(
        !arr.iter()
            .any(|e| e["path"].as_str().unwrap().starts_with("workspaces:/"))
    );

    // Even with rwx everywhere, client:/clx and client:/screen stay forbidden and unlisted.
    let all_tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut all = rig.hello(&all_tok);
    let ops = rig.ask(&mut all, 1, "read", "client:/", json!({}))["ok"]["operations"].clone();
    let arr = ops.as_array().unwrap();
    assert!(
        !arr.iter()
            .any(|e| e["path"].as_str().unwrap().starts_with("client:/clx"))
    );
    assert!(
        !arr.iter()
            .any(|e| e["path"].as_str().unwrap().starts_with("client:/screen"))
    );
    let forbidden = json!({"code": "forbidden", "message": "forbidden"});
    for (id, path) in [
        (2, "client:/clx"),
        (3, "client:/screen/tree"),
        (4, "client:/screen/frame"),
    ] {
        assert_eq!(
            rig.ask(&mut all, id, "read", path, json!({}))["error"],
            forbidden
        );
    }
}

#[test]
fn names_cannot_be_enumerated_and_percent_encoded_workspace_matches() {
    let mut rig = Rig::new();
    rig.app.state_mut().workspace = Workspace::first("alice smith", "desk/1");
    let ws_path = rig.app.state().workspace.path.clone();
    assert_eq!(ws_path, "workspaces:/alice%20smith/desk%2F1");
    let chart_id = view_id_of(&rig.app, "chart");
    let positions_id = view_id_of(&rig.app, "positions");

    // Agent with workspace:rw and chart:w (no chart:r, no positions:r).
    let tok = rig
        .dirs
        .agent("probe", &[("workspace", "rw-"), ("chart", "-w-")]);
    let mut agent = rig.hello(&tok);

    // Real encoded path works.
    let ok = rig.ask(&mut agent, 1, "read", &ws_path, json!({}));
    assert_eq!(ok["ok"]["path"], ws_path);
    let ok_v = rig.ask(
        &mut agent,
        2,
        "read",
        &format!("{ws_path}/views/{chart_id}"),
        json!({}),
    );
    assert_eq!(ok_v["ok"]["view"]["id"], chart_id);

    // Every unknown path, wrong user, wrong workspace, unencoded segment, unserved endpoint,
    // unknown view, view without rights, or wrong view kind returns the exact same forbidden.
    let forbidden = json!({"code": "forbidden", "message": "forbidden"});
    let cases = [
        ("read", "workspaces:/".to_owned(), json!({})),
        ("read", "workspaces:/alice%20smith".to_owned(), json!({})),
        ("read", "workspaces:/bob/desk%2F1".to_owned(), json!({})),
        (
            "read",
            "workspaces:/alice%20smith/other".to_owned(),
            json!({}),
        ),
        (
            "read",
            "workspaces:/alice%20smith/desk/1".to_owned(),
            json!({}),
        ),
        (
            "read",
            "workspaces:/alice smith/desk%2F1".to_owned(),
            json!({}),
        ),
        ("read", format!("{ws_path}/layout"), json!({})),
        ("read", format!("{ws_path}/views/no-such-view"), json!({})),
        ("exec", ws_path.clone(), json!({"op": "replace"})),
        ("exec", ws_path.clone(), json!({"op": "create"})),
        ("exec", ws_path.clone(), json!({"op": "delete"})),
        ("exec", ws_path.clone(), json!({"op": "grant"})),
        ("exec", ws_path.clone(), json!({"op": "revoke"})),
        ("read", "client:/views/no-such-view".to_owned(), json!({})),
        ("read", format!("client:/views/{chart_id}"), json!({})),
        ("read", format!("client:/views/{positions_id}"), json!({})),
        (
            "exec",
            format!("client:/views/{positions_id}"),
            json!({"op": "follow_latest"}),
        ),
        (
            "exec",
            "client:/views/no-such-view".to_owned(),
            json!({"op": "follow_latest"}),
        ),
    ];
    for (idx, (op, path, body)) in cases.into_iter().enumerate() {
        let ans = rig.ask(&mut agent, 10 + idx as u64, op, &path, body);
        assert_eq!(ans["error"], forbidden, "case {op} {path} gave {ans}");
    }
}

#[test]
fn workspaces_read_and_watch_document_and_view_with_closure_reasons() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let orders_id = view_id_of(&rig.app, "orders");
    let tok = rig.dirs.agent("helper", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    // Read document and view entry with exact contract fields.
    let doc = rig.ask(&mut agent, 1, "read", &ws_path, json!({}))["ok"].clone();
    assert_eq!(doc["path"], ws_path);
    assert_eq!(doc["schema"], 1);
    assert_eq!(doc["revision"], 1);
    assert!(doc["layout"]["views"].is_array());
    assert!(doc["live"]["bindings"].is_object());

    let view_path = format!("{ws_path}/views/{chart_id}");
    let view = rig.ask(&mut agent, 2, "read", &view_path, json!({}))["ok"].clone();
    assert_eq!(view["path"], view_path);
    assert_eq!(view["schema"], 1);
    assert_eq!(view["revision"], 1);
    assert_eq!(view["view"]["id"], chart_id);
    assert_eq!(view["view"]["kind"], "chart");
    assert!(view["instrument"].is_null());
    assert!(view["live"].is_null());
    assert_eq!(view["privacy"], json!({"masked": []}));

    // Start watches on document, workspace view (orders), and client view (orders).
    agent.send(10, "watch", &ws_path, json!({}));
    assert_eq!(rig.line(&agent)["event"]["revision"], 1);
    let orders_ws_path = format!("{ws_path}/views/{orders_id}");
    let orders_client_path = format!("client:/views/{orders_id}");
    agent.send(11, "watch", &orders_ws_path, json!({}));
    assert_eq!(rig.line(&agent)["event"]["view"]["id"], orders_id);
    agent.send(12, "watch", &orders_client_path, json!({}));
    assert_eq!(rig.line(&agent)["event"]["kind"], "orders");

    // Change an UNRELATED view (chart settings): document watch fires once, orders view watch does NOT.
    let apply_res = rig.ask(
        &mut agent,
        20,
        "exec",
        &ws_path,
        json!({
            "op": "apply",
            "ops": [{"op": "set_view", "id": chart_id, "settings": {"bars": {"type": "time", "size": "5m"}}}]
        }),
    );
    assert_eq!(apply_res["ok"], json!({"path": ws_path, "revision": 2}));
    let doc_ev = rig.line(&agent);
    assert_eq!(doc_ev["id"], 10);
    assert_eq!(doc_ev["event"]["revision"], 2);

    // Removing orders view closes both orders watches with `view_removed`, while doc watch gets rev 3.
    let rm = rig.ask(
        &mut agent,
        21,
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "remove_view", "id": orders_id}]}),
    );
    assert_eq!(rm["ok"]["revision"], 3);
    let mut got = std::collections::HashMap::new();
    for _ in 0..3 {
        let msg = rig.line(&agent);
        got.insert(msg["id"].as_u64().unwrap(), msg);
    }
    assert_eq!(got[&10]["event"]["revision"], 3);
    assert_eq!(got[&11]["closed"], "view_removed");
    assert_eq!(got[&12]["closed"], "view_removed");

    // Watch chart view too, then replace the workspace -> all three end with `workspace_changed`.
    agent.send(13, "watch", &view_path, json!({}));
    assert_eq!(rig.line(&agent)["event"]["view"]["id"], chart_id);
    agent.send(14, "watch", &format!("client:/views/{chart_id}"), json!({}));
    assert_eq!(rig.line(&agent)["event"]["kind"], "chart");

    rig.app
        .state_mut()
        .load_workspace_file(rig.dirs.root.path().join("second.json"), "bob");
    let mut closed = std::collections::HashMap::new();
    for _ in 0..3 {
        let msg = rig.line(&agent);
        closed.insert(msg["id"].as_u64().unwrap(), msg);
    }
    assert_eq!(closed[&10]["closed"], "workspace_changed");
    assert_eq!(closed[&13]["closed"], "workspace_changed");
    assert_eq!(closed[&14]["closed"], "workspace_changed");
}

#[test]
fn apply_operations_effects_atomicity_errors_and_record() {
    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 5);
    rig.app.state_mut().save_debounce = Duration::ZERO;
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let gbp = format!("{CANON_ACC_1}/instruments/cfd/GBPUSD");
    let foreign = format!("{CANON_ACC_2}/instruments/cfd/EURUSD");
    let unknown = format!("{CANON_ACC_1}/instruments/cfd/NOPE");

    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    // Full apply batch: add_view + set_link_group + bind + set_live + set_view.
    let ans = rig.ask(
        &mut agent,
        1,
        "exec",
        &ws_path,
        json!({
            "op": "apply",
            "ops": [
                {"op": "set_link_group", "id": "B", "color": "#22c55e"},
                {"op": "add_view", "view": {"id": "chart-2", "kind": "chart", "link_group": "B"}, "window": "w-main", "path": [0, 0]},
                {"op": "bind", "group": "B", "instrument": gbp},
                {"op": "set_live", "id": "chart-2", "live": {"visible_range": {"from": 100, "to": 200}}},
                {"op": "set_view", "id": chart_id, "settings": {"bars": {"type": "time", "size": "15m"}}}
            ]
        }),
    );
    assert_eq!(ans["ok"], json!({"path": ws_path, "revision": 2}));
    assert_eq!(rig.app.state().active_view_id.as_deref(), Some("chart-2"));
    assert_eq!(rig.app.state().active_link_group.as_deref(), Some("B"));
    assert!(rig.app.state().active_tabs.contains(&"chart-2".to_owned()));
    assert_eq!(
        capture_active_views(rig.app.tree())
            .get("chart-2")
            .map(String::as_str),
        Some("chart-2")
    );
    assert_eq!(rig.app.state().interval, "15m");
    assert_eq!(
        rig.app.state().workspace.instrument_of("chart-2"),
        Some(gbp.as_str())
    );
    // Automatic save persisted the change to disk.
    let saved_file = fs::read_to_string(rig.dirs.root.path().join("main.json")).unwrap();
    let saved: Workspace = Workspace::from_json_str(&saved_file).unwrap();
    assert_eq!(saved.revision, 2);
    assert!(saved.layout.views.iter().any(|v| v.id == "chart-2"));

    // Error classes: set_privacy -> forbidden, set_window -> unsupported, malformed -> invalid,
    // missing target -> conflict, non-bindable instrument -> conflict.
    let before_doc = rig.app.state().workspace.clone();
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            2,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_privacy", "masked": ["account_number"]}]})
        )),
        "forbidden"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            3,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_window", "window": "w-2", "arrangement": {"tabs": []}}]})
        )),
        "unsupported"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            4,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "bogus"}]})
        )),
        "invalid"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            5,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "remove_view", "id": "missing-id"}]})
        )),
        "conflict"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            6,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "bind", "group": "B", "instrument": foreign}]})
        )),
        "conflict"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            7,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "bind", "group": "B", "instrument": unknown}]})
        )),
        "conflict"
    );

    // Atomic refusal: valid op followed by refused op (missing right on second op) changes nothing.
    let partial_tok = rig
        .dirs
        .agent("only-chart", &[("workspace", "rw-"), ("chart", "rw-")]);
    let mut partial = rig.hello(&partial_tok);
    let positions_id = view_id_of(&rig.app, "positions");
    let refused = rig.ask(
        &mut partial,
        8,
        "exec",
        &ws_path,
        json!({
            "op": "apply",
            "ops": [
                {"op": "add_view", "view": {"id": "chart-atomic", "kind": "chart"}, "window": "w-main", "path": [0, 0]},
                {"op": "remove_view", "id": positions_id}
            ]
        }),
    );
    assert_eq!(code(&refused), "forbidden");
    assert_eq!(rig.app.state().workspace, before_doc);

    // Record contains dispatched + outcome for the accepted apply with exact rights.
    let record = rig.record();
    let dispatched = record
        .iter()
        .find(|l| l["event"] == "dispatched" && l["operation"] == "apply")
        .unwrap();
    assert_eq!(dispatched["path"], ws_path);
    assert_eq!(dispatched["rights_used"], json!(["workspace:w", "chart:w"]));
    let outcome = record
        .iter()
        .find(|l| l["event"] == "outcome" && l["operation"] == "apply")
        .unwrap();
    assert_eq!(outcome["result"], "ok");
}

#[test]
fn each_right_missing_on_its_own_refuses_its_operation() {
    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 5);
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let watchlist_id = view_id_of(&rig.app, "watchlist");
    let positions_id = view_id_of(&rig.app, "positions");
    let orders_id = view_id_of(&rig.app, "orders");
    let account_id = view_id_of(&rig.app, "account");
    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");

    // Helper: agent with rwx on every module EXCEPT one `(module, stripped_rights)`.
    let mut check_missing =
        |name: &str, missing_mod: &str, kept_bits: &str, verb: &str, path: &str, body: Value| {
            let mut grants: Vec<(&str, &str)> = ALL_RIGHTS
                .iter()
                .map(|&(m, b)| (m, if m == missing_mod { kept_bits } else { b }))
                .collect();
            grants.retain(|(_, b)| *b != "---");
            let tok = rig.dirs.agent(name, &grants);
            let mut ag = rig.hello(&tok);
            let ans = rig.ask(&mut ag, 1, verb, path, body);
            assert_eq!(
                ans["error"],
                json!({"code": "forbidden", "message": "forbidden"}),
                "{name}: missing {missing_mod} (kept {kept_bits}) on {verb} {path}"
            );
            let _ = ag.stream.shutdown(std::net::Shutdown::Both);
            rig.closed(&ag);
            rig.wait_agents(0);
        };

    // Missing workspace:r
    check_missing("no-ws-r-win", "workspace", "-wx", "read", WINDOW, json!({}));
    check_missing(
        "no-ws-r-doc",
        "workspace",
        "-wx",
        "read",
        &ws_path,
        json!({}),
    );
    check_missing(
        "no-ws-r-wsv",
        "workspace",
        "-wx",
        "read",
        &format!("{ws_path}/views/{chart_id}"),
        json!({}),
    );

    // Missing workspace:w for each workspace-w operation
    check_missing(
        "no-ws-w-apply",
        "workspace",
        "r-x",
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "Z", "color": "#fff"}]}),
    );
    check_missing(
        "no-ws-w-focus",
        "workspace",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "focus_view", "view": orders_id}),
    );
    check_missing(
        "no-ws-w-grp",
        "workspace",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "select_link_group", "group": "A"}),
    );
    check_missing(
        "no-ws-w-theme",
        "workspace",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "set_theme", "theme": "light"}),
    );
    check_missing(
        "no-ws-w-iv",
        "workspace",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "set_interval", "interval": "5m"}),
    );
    check_missing(
        "no-ws-w-rst",
        "workspace",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "dismiss_restart_notice"}),
    );
    check_missing(
        "no-ws-w-srch",
        "workspace",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "close_symbol_search"}),
    );

    // Missing kind:w for set_interval, set_order_filter, set_show_closed, close_connect_form,
    // set_range, follow_latest, and group bind / unlink in apply.
    check_missing(
        "no-ch-w-iv",
        "chart",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "set_interval", "interval": "5m"}),
    );
    check_missing(
        "no-ord-w-flt",
        "orders",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "set_order_filter", "filter": "all"}),
    );
    check_missing(
        "no-pos-w-cls",
        "positions",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "set_show_closed", "show": true}),
    );
    check_missing(
        "no-ses-w-cc",
        "session",
        "r-x",
        "exec",
        WINDOW,
        json!({"op": "close_connect_form"}),
    );
    check_missing(
        "no-ch-w-rng",
        "chart",
        "r-x",
        "exec",
        &format!("client:/views/{chart_id}"),
        json!({"op": "set_range", "from": 1, "to": 2}),
    );
    check_missing(
        "no-ch-w-flw",
        "chart",
        "r-x",
        "exec",
        &format!("client:/views/{chart_id}"),
        json!({"op": "follow_latest"}),
    );
    // Group A holds chart + watchlist: missing watchlist:w refuses bind of group A.
    check_missing(
        "no-wl-w-bind",
        "watchlist",
        "r-x",
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "bind", "group": "A", "instrument": eur}]}),
    );
    check_missing(
        "no-wl-w-rmgrp",
        "watchlist",
        "r-x",
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "A", "color": null}]}),
    );

    // Missing kind:r for each of the 5 client:/views/<id> reads.
    for (name, module, vid) in [
        ("no-ch-r", "chart", &chart_id),
        ("no-wl-r", "watchlist", &watchlist_id),
        ("no-pos-r", "positions", &positions_id),
        ("no-ord-r", "orders", &orders_id),
        ("no-acc-r", "account", &account_id),
    ] {
        check_missing(
            name,
            module,
            "-wx",
            "read",
            &format!("client:/views/{vid}"),
            json!({}),
        );
    }
}

#[test]
fn window_read_watch_and_all_nine_operations() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let orders_id = view_id_of(&rig.app, "orders");
    let account_id = view_id_of(&rig.app, "account");
    let positions_id = view_id_of(&rig.app, "positions");

    // Prepare restart notice, symbol search, connect form, and a second link group B.
    let mut store = AccountStore::new(SIM_1);
    store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
    );
    let mut av = store.view();
    av.restart_loss = Some(EngineRestartLoss {
        restart_id: 1,
        positions: 1,
        orders: 0,
    });
    rig.app.state_mut().set_live_data(LiveData {
        account_path: Some(SIM_1.to_owned()),
        account_view: Some(av),
        ..LiveData::default()
    });
    rig.app.dispatch(Action::OpenSymbolSearch(
        SymbolSearchTarget::BindLinkGroup {
            group_id: "A".to_owned(),
        },
    ));
    rig.app.dispatch(Action::OpenConnectForm);

    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    // Add link group B so select_link_group has a second group to pick.
    assert!(
        rig.ask(
            &mut agent,
            1,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "B", "color": "#22c55e"}]})
        )
        .get("ok")
        .is_some()
    );

    // Initial read and watch of client:/window.
    let initial = rig.ask(&mut agent, 2, "read", WINDOW, json!({}))["ok"].clone();
    assert_eq!(initial["theme"], "dark");
    assert_eq!(initial["interval"], "1m");
    assert_eq!(initial["order_filter"], "working");
    assert_eq!(initial["show_closed"], false);
    assert_eq!(initial["restart_notice"], true);
    assert_eq!(initial["symbol_search_open"], true);
    assert_eq!(initial["connect_form_open"], true);
    assert!(
        initial["active_tabs"]
            .as_array()
            .unwrap()
            .contains(&json!(positions_id))
    );

    agent.send(10, "watch", WINDOW, json!({}));
    assert_eq!(rig.line(&agent)["event"], initial);

    // 1. focus_view brings tab to front in state AND egui_tiles.
    assert!(
        rig.ask(
            &mut agent,
            11,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": orders_id})
        )
        .get("ok")
        .is_some()
    );
    let ev = rig.line(&agent)["event"].clone();
    assert_eq!(ev["focus"], orders_id);
    assert!(
        ev["active_tabs"]
            .as_array()
            .unwrap()
            .contains(&json!(orders_id))
    );
    assert_eq!(
        capture_active_views(rig.app.tree()).get(&orders_id),
        Some(&orders_id)
    );
    assert_eq!(
        rig.app.state().active_tabs,
        active_tabs_from_tree(rig.app.tree())
    );
    // Focus Account too.
    assert!(
        rig.ask(
            &mut agent,
            12,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": account_id})
        )
        .get("ok")
        .is_some()
    );
    let ev = rig.line(&agent)["event"].clone();
    assert_eq!(ev["focus"], account_id);
    assert_eq!(
        capture_active_views(rig.app.tree()).get(&account_id),
        Some(&account_id)
    );
    // Unknown view -> conflict.
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            13,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": "nope"})
        )),
        "conflict"
    );

    // 2. select_link_group
    assert!(
        rig.ask(
            &mut agent,
            14,
            "exec",
            WINDOW,
            json!({"op": "select_link_group", "group": "B"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["active_link_group"], "B");
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            15,
            "exec",
            WINDOW,
            json!({"op": "select_link_group", "group": "Z"})
        )),
        "conflict"
    );

    // 3. set_theme
    assert!(
        rig.ask(
            &mut agent,
            16,
            "exec",
            WINDOW,
            json!({"op": "set_theme", "theme": "light"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["theme"], "light");
    assert_eq!(rig.app.state().theme_mode, ThemeMode::Light);
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            17,
            "exec",
            WINDOW,
            json!({"op": "set_theme", "theme": "neon"})
        )),
        "invalid"
    );

    // 4. set_interval (also updates workspace chart settings & marks dirty)
    let rev_before = rig.app.state().workspace.revision;
    assert!(
        rig.ask(
            &mut agent,
            18,
            "exec",
            WINDOW,
            json!({"op": "set_interval", "interval": "15m"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["interval"], "15m");
    assert_eq!(rig.app.state().workspace.revision, rev_before + 1);
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            19,
            "exec",
            WINDOW,
            json!({"op": "set_interval", "interval": "2m"})
        )),
        "invalid"
    );

    // 5. set_order_filter
    assert!(
        rig.ask(
            &mut agent,
            20,
            "exec",
            WINDOW,
            json!({"op": "set_order_filter", "filter": "all"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["order_filter"], "all");
    assert_eq!(rig.app.state().order_filter, OrderFilter::All);

    // 6. set_show_closed
    assert!(
        rig.ask(
            &mut agent,
            21,
            "exec",
            WINDOW,
            json!({"op": "set_show_closed", "show": true})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["show_closed"], true);
    assert!(rig.app.state().show_closed_positions);

    // 7. dismiss_restart_notice
    assert!(
        rig.ask(
            &mut agent,
            22,
            "exec",
            WINDOW,
            json!({"op": "dismiss_restart_notice"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["restart_notice"], false);

    // 8. close_symbol_search
    assert!(
        rig.ask(
            &mut agent,
            23,
            "exec",
            WINDOW,
            json!({"op": "close_symbol_search"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["symbol_search_open"], false);

    // 9. close_connect_form
    assert!(
        rig.ask(
            &mut agent,
            24,
            "exec",
            WINDOW,
            json!({"op": "close_connect_form"})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.line(&agent)["event"]["connect_form_open"], false);

    // Extra field is invalid.
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            25,
            "exec",
            WINDOW,
            json!({"op": "close_connect_form", "extra": true})
        )),
        "invalid"
    );

    // Every accepted exec wrote dispatched + outcome to the record.
    let record = rig.record();
    for op in [
        "focus_view",
        "select_link_group",
        "set_theme",
        "set_interval",
        "set_order_filter",
        "set_show_closed",
        "dismiss_restart_notice",
        "close_symbol_search",
        "close_connect_form",
    ] {
        assert!(
            record
                .iter()
                .any(|l| l["event"] == "dispatched" && l["operation"] == op),
            "missing dispatched for {op}"
        );
        assert!(
            record
                .iter()
                .any(|l| l["event"] == "outcome" && l["operation"] == op && l["result"] == "ok"),
            "missing outcome for {op}"
        );
    }
}

#[test]
fn views_read_and_watch_all_five_kinds_with_and_without_data() {
    let mut rig = Rig::new();
    let chart_id = view_id_of(&rig.app, "chart");
    let watchlist_id = view_id_of(&rig.app, "watchlist");
    let positions_id = view_id_of(&rig.app, "positions");
    let orders_id = view_id_of(&rig.app, "orders");
    let account_id = view_id_of(&rig.app, "account");
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    // 1. Without data (selected account exists, no account_view yet -> loading / no_instrument, never empty []).
    let ch = rig.ask(
        &mut agent,
        1,
        "read",
        &format!("client:/views/{chart_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(ch["status"], "no_instrument");
    assert!(ch["bars"].is_null());
    assert!(ch.get("orders").is_none() && ch.get("positions").is_none());

    for (id, vid, field) in [
        (2, &watchlist_id, "rows"),
        (3, &positions_id, "rows"),
        (4, &orders_id, "rows"),
    ] {
        let v = rig.ask(
            &mut agent,
            id,
            "read",
            &format!("client:/views/{vid}"),
            json!({}),
        )["ok"]
            .clone();
        assert_eq!(v["status"], "loading", "{v}");
        assert!(v[field].is_null(), "loading must not return empty []: {v}");
    }
    let acc = rig.ask(
        &mut agent,
        5,
        "read",
        &format!("client:/views/{account_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(acc["status"], "loading");
    assert!(acc["balance"].is_null());

    // Without selected account -> no_account.
    rig.app.state_mut().selected_account = None;
    let pos_no_acc = rig.ask(
        &mut agent,
        6,
        "read",
        &format!("client:/views/{positions_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(pos_no_acc["status"], "no_account");
    assert!(pos_no_acc["rows"].is_null());
    rig.app.state_mut().selected_account = Some(SIM_1.to_owned());

    // 2. Populate live data with 520 bars (exceeds 500 bar limit) -> works purely from run_logic!
    populate_sim1_live_data(&mut rig.app, 520);

    let ch = rig.ask(
        &mut agent,
        10,
        "read",
        &format!("client:/views/{chart_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(ch["status"], "current");
    assert_eq!(ch["interval"], "1m");
    assert_eq!(ch["interval_ns"], 60_000_000_000_u64);
    assert_eq!(ch["bars_total"], 520);
    assert_eq!(ch["bars_truncated"], true);
    assert_eq!(ch["bars"].as_array().unwrap().len(), 500);
    assert!(ch["bars"][0]["open"].is_string());
    assert!(ch["bars"][0]["start_ns"].is_u64());
    assert_eq!(ch["quote"]["bid"], "1.08500");
    assert_eq!(ch["quote"]["ask"], "1.08520");
    assert!(ch["quote"]["ts_event"].is_u64());
    assert!(ch["visible_range"]["from"].is_u64());
    assert_eq!(ch["following_latest"], true);
    assert!(ch.get("orders").is_none() && ch.get("positions").is_none());

    // Watch chart: initial snapshot has `bars`; updating last bar + quote emits `delta` with only 1 bar!
    agent.send(20, "watch", &format!("client:/views/{chart_id}"), json!({}));
    let snap = rig.line(&agent)["event"].clone();
    assert_eq!(snap["update"], "snapshot");
    assert_eq!(snap["bars"].as_array().unwrap().len(), 500);
    assert_eq!(snap["bars_truncated"], true);

    // Tick the quote and last bar.
    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    {
        let mut q = QuoteStore::new(&format!("{eur}/quotes"));
        q.apply(WatchEvent::Message(json!({
            "type": "quote",
            "path": eur,
            "bid": "1.08610",
            "ask": "1.08630",
            "ts_event": 1_766_599_260_000_000_000_u64
        })));
        rig.app
            .state_mut()
            .live_data
            .quotes
            .insert(eur.clone(), q.view());
        let bv = rig.app.state_mut().live_data.bars.get_mut(&eur).unwrap();
        let bars_mut = Arc::make_mut(&mut bv.bars);
        bars_mut.last_mut().unwrap().close = rust_decimal::Decimal::new(108_610, 5);
    }
    let delta = rig.line(&agent)["event"].clone();
    assert_eq!(delta["update"], "delta", "{delta}");
    assert!(
        delta.get("bars").is_none(),
        "delta must not resend full bars"
    );
    assert_eq!(delta["bars_upserted"].as_array().unwrap().len(), 1);
    assert_eq!(delta["bars_upserted"][0]["close"], "1.08610");
    assert_eq!(delta["quote"]["bid"], "1.08610");

    // Positions (default show_closed=false -> 1 row; show_closed=true -> 2 rows).
    let pos = rig.ask(
        &mut agent,
        30,
        "read",
        &format!("client:/views/{positions_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(pos["status"], "current");
    assert_eq!(pos["show_closed"], false);
    assert_eq!(pos["rows"].as_array().unwrap().len(), 1);
    assert_eq!(pos["rows"][0]["position_id"], "P-OPEN");
    assert_eq!(pos["rows"][0]["avg_entry"], "1.08500");
    assert!(pos["rows"][0]["ts_opened"].is_u64());

    rig.ask(
        &mut agent,
        31,
        "exec",
        WINDOW,
        json!({"op": "set_show_closed", "show": true}),
    );
    let pos_all = rig.ask(
        &mut agent,
        32,
        "read",
        &format!("client:/views/{positions_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(pos_all["show_closed"], true);
    assert_eq!(pos_all["rows"].as_array().unwrap().len(), 2);

    // Orders (default filter=working -> 1 row; filter=all -> 2 rows).
    let ord = rig.ask(
        &mut agent,
        33,
        "read",
        &format!("client:/views/{orders_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(ord["status"], "current");
    assert_eq!(ord["filter"], "working");
    assert_eq!(ord["rows"].as_array().unwrap().len(), 1);
    assert_eq!(ord["rows"][0]["id"], "O-WORK");
    assert_eq!(ord["rows"][0]["price"], "1.08000");
    assert!(ord["rows"][0]["ts_ns"].is_u64());

    rig.ask(
        &mut agent,
        34,
        "exec",
        WINDOW,
        json!({"op": "set_order_filter", "filter": "all"}),
    );
    let ord_all = rig.ask(
        &mut agent,
        35,
        "read",
        &format!("client:/views/{orders_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(ord_all["filter"], "all");
    assert_eq!(ord_all["rows"].as_array().unwrap().len(), 2);

    // Watchlist rows with decimal bid/ask/spread and bound flag.
    let wl = rig.ask(
        &mut agent,
        36,
        "read",
        &format!("client:/views/{watchlist_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(wl["status"], "current");
    assert_eq!(wl["rows"].as_array().unwrap().len(), 2);
    assert_eq!(wl["rows"][0]["symbol"], "EURUSD");
    assert_eq!(wl["rows"][0]["bid"], "1.08610");
    assert_eq!(wl["rows"][0]["spread"], "0.00020");
    assert_eq!(wl["rows"][0]["bound"], true);

    // Account fields with decimal balance and counts.
    let acc = rig.ask(
        &mut agent,
        37,
        "read",
        &format!("client:/views/{account_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(acc["status"], "current");
    assert_eq!(acc["balance"], "100000.00");
    assert!(acc["balance_ts_ns"].is_u64());
    assert_eq!(acc["currency"], "USD");
    assert_eq!(acc["open_positions"], 1);
    assert_eq!(acc["working_orders"], 1);

    // Link lost keeps rows and says link_lost + stale: true.
    let mut lost_store = AccountStore::new(CANON_ACC_1);
    lost_store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
    );
    lost_store.apply(
        AccountStream::Positions,
        WatchEvent::Resyncing {
            cause: ClientError::Connect("drop".to_owned()),
            wait: Duration::from_secs(1),
        },
    );
    rig.app.state_mut().live_data.account_view = Some(lost_store.view());
    // Chart watch 20 stays open and emits a delta for the new link state.
    let lost_ev = rig.line(&agent);
    assert_eq!(lost_ev["id"], 20);
    assert_eq!(lost_ev["event"]["update"], "delta");
    let pos_lost = rig.ask(
        &mut agent,
        38,
        "read",
        &format!("client:/views/{positions_id}"),
        json!({}),
    )["ok"]
        .clone();
    assert_eq!(pos_lost["status"], "link_lost");
    assert_eq!(pos_lost["stale"], true);
}

#[test]
fn chart_set_range_and_follow_latest_with_limits_and_without_saving_document() {
    let mut rig = Rig::new();
    let chart_id = view_id_of(&rig.app, "chart");
    let chart_path = format!("client:/views/{chart_id}");
    let tok = rig.dirs.agent("chart", &[("chart", "rw-")]);
    let mut agent = rig.hello(&tok);

    // Without bars: conflict.
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            1,
            "exec",
            &chart_path,
            json!({"op": "set_range", "from": 100, "to": 200})
        )),
        "conflict"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            2,
            "exec",
            &chart_path,
            json!({"op": "follow_latest"})
        )),
        "conflict"
    );

    populate_sim1_live_data(&mut rig.app, 60);
    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    let bars = rig.app.state().live_data.bars[&eur].bars.clone();
    let first = bars[0].start_ns;
    let last = bars[bars.len() - 1].start_ns;
    let step = 60_000_000_000_u64;

    // Impossible ranges: invalid.
    for (id, from, to) in [
        (3, first + step, first + step),
        (4, first + 2 * step, first + step),
        (5, first - 5 * step, first - 2 * step),
        (6, last + 2 * step, last + 5 * step),
    ] {
        assert_eq!(
            code(&rig.ask(
                &mut agent,
                id,
                "exec",
                &chart_path,
                json!({"op": "set_range", "from": from, "to": to})
            )),
            "invalid"
        );
    }

    // Valid range works with window hidden, even when workspace is read-only, and never dirties doc.
    rig.app.state_mut().save_blocked = true;
    let rev_before = rig.app.state().workspace.revision;
    let status_before = rig.app.state().workspace_status.clone();
    let from = first + 5 * step;
    let to = first + 20 * step;
    assert!(
        rig.ask(
            &mut agent,
            7,
            "exec",
            &chart_path,
            json!({"op": "set_range", "from": from, "to": to})
        )
        .get("ok")
        .is_some()
    );
    assert_eq!(rig.app.state().workspace.revision, rev_before);
    assert_eq!(rig.app.state().workspace_status, status_before);

    let read = rig.ask(&mut agent, 8, "read", &chart_path, json!({}))["ok"].clone();
    assert_eq!(read["following_latest"], false);
    assert!(read["visible_range"]["to"].as_u64().unwrap() < last);

    // follow_latest brings chart back to latest.
    assert!(
        rig.ask(
            &mut agent,
            9,
            "exec",
            &chart_path,
            json!({"op": "follow_latest"})
        )
        .get("ok")
        .is_some()
    );
    let read2 = rig.ask(&mut agent, 10, "read", &chart_path, json!({}))["ok"].clone();
    assert_eq!(read2["following_latest"], true);
}

#[test]
fn revoking_one_right_closes_only_its_watches() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let positions_id = view_id_of(&rig.app, "positions");
    let tok = rig.dirs.agent(
        "watcher",
        &[
            ("session", "r--"),
            ("workspace", "rw-"),
            ("chart", "r--"),
            ("positions", "rw-"),
        ],
    );
    let mut agent = rig.hello(&tok);

    agent.send(1, "watch", SESSION, json!({}));
    assert_eq!(rig.line(&agent)["id"], 1);
    agent.send(2, "watch", WINDOW, json!({}));
    assert_eq!(rig.line(&agent)["id"], 2);
    agent.send(3, "watch", &ws_path, json!({}));
    assert_eq!(rig.line(&agent)["id"], 3);
    agent.send(4, "watch", &format!("client:/views/{chart_id}"), json!({}));
    assert_eq!(rig.line(&agent)["id"], 4);
    agent.send(
        5,
        "watch",
        &format!("client:/views/{positions_id}"),
        json!({}),
    );
    assert_eq!(rig.line(&agent)["id"], 5);

    // Revoke ONLY chart:r -> watch 4 closes; watches 1, 2, 3, 5 stay open!
    let name = AgentName::parse("watcher").unwrap();
    rig.dirs
        .settings()
        .set_module_rights(&name, ControlModule::Chart, ControlRights::NONE)
        .unwrap();
    let closed = rig.line(&agent);
    assert_eq!(closed, json!({"id": 4, "closed": "grant_revoked"}));

    // Trigger changes on positions and window to prove watches 2 and 5 are still alive.
    rig.ask(
        &mut agent,
        10,
        "exec",
        WINDOW,
        json!({"op": "set_show_closed", "show": true}),
    );
    let mut seen = std::collections::HashSet::new();
    for _ in 0..2 {
        let ev = rig.line(&agent);
        assert!(ev.get("event").is_some(), "{ev}");
        seen.insert(ev["id"].as_u64().unwrap());
    }
    assert!(seen.contains(&2) && seen.contains(&5), "{seen:?}");

    // Revoke ONLY workspace:r (keeping workspace:w) -> watches 2 & 3 close; 1 & 5 stay open.
    rig.dirs
        .settings()
        .set_module_rights(
            &name,
            ControlModule::Workspace,
            ControlRights::parse("-w-").unwrap(),
        )
        .unwrap();
    let mut revoked = std::collections::HashMap::new();
    for _ in 0..2 {
        let msg = rig.line(&agent);
        revoked.insert(msg["id"].as_u64().unwrap(), msg["closed"].clone());
    }
    assert_eq!(revoked.get(&2), Some(&json!("grant_revoked")));
    assert_eq!(revoked.get(&3), Some(&json!("grant_revoked")));

    // Watch 5 still receives changes.
    rig.ask(
        &mut agent,
        11,
        "exec",
        WINDOW,
        json!({"op": "set_show_closed", "show": false}),
    );
    let ev = rig.line(&agent);
    assert_eq!(ev["id"], 5);
    assert_eq!(ev["event"]["show_closed"], false);
}

#[test]
fn conflicts_drag_resize_read_only_panic_close_and_recovery() {
    // 1. Read-only and panic-close conflicts (headless via Rig).
    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 5);
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let orders_id = view_id_of(&rig.app, "orders");
    let gbp = format!("{CANON_ACC_1}/instruments/cfd/GBPUSD");
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    // Read-only workspace blocks apply and set_interval, not focus_view or set_theme.
    rig.app.state_mut().save_blocked = true;
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            1,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "R", "color": "#fff"}]})
        )),
        "conflict"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            2,
            "exec",
            WINDOW,
            json!({"op": "set_interval", "interval": "5m"})
        )),
        "conflict"
    );
    assert!(
        rig.ask(
            &mut agent,
            3,
            "exec",
            WINDOW,
            json!({"op": "set_theme", "theme": "light"})
        )
        .get("ok")
        .is_some()
    );
    rig.app.state_mut().save_blocked = false;
    assert!(
        rig.ask(
            &mut agent,
            4,
            "exec",
            WINDOW,
            json!({"op": "set_interval", "interval": "5m"})
        )
        .get("ok")
        .is_some()
    );

    // Panic close non-idle blocks apply that touches bindings, allows non-binding apply.
    let mut other = connected_window(rig.dirs.root.path());
    other.state_mut().accounts = vec![account(CANON_ACC_1), account(CANON_ACC_2)];
    other.state_mut().selected_account = Some(CANON_ACC_1.to_owned());
    rig.app.clx_mut().start(other.state(), None);
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            5,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "bind", "group": "A", "instrument": gbp}]})
        )),
        "conflict"
    );
    assert!(
        rig.ask(
            &mut agent,
            6,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_view", "id": chart_id, "settings": {"bars": {"type": "time", "size": "15m"}}}]})
        )
        .get("ok")
        .is_some()
    );
    // Return CLX to idle -> binding apply succeeds.
    rig.app.clx_mut().cancel();
    assert!(
        rig.ask(
            &mut agent,
            7,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "bind", "group": "A", "instrument": gbp}]})
        )
        .get("ok")
        .is_some()
    );

    // 2. Real egui_tiles drag & resize conflicts, recovery, and hidden-window expiry.
    let mut harness = window(rig.app);
    harness.run();

    let ask_in_harness = |harness: &mut Harness<'static, TickBrewApp>,
                          events: &mpsc::Receiver<Event>,
                          lines: &mut VecDeque<(usize, Option<String>)>,
                          agent: &mut Agent,
                          id: u64,
                          op: &str,
                          path: &str,
                          body: Value| {
        agent.send(id, op, path, body);
        loop {
            if let Some(i) = lines.iter().position(|(aid, _)| *aid == agent.id) {
                let (_, line) = lines.remove(i).unwrap();
                return serde_json::from_str::<Value>(&line.unwrap()).unwrap();
            }
            harness.step();
            match events.recv_timeout(PATIENCE).expect("nothing happened") {
                Event::Wake => {}
                Event::Line(aid, line) => lines.push_back((aid, Some(line))),
                Event::Closed(aid) => lines.push_back((aid, None)),
            }
        }
    };

    // Start dragging the Orders tab (do NOT drop yet).
    let tab_pos = harness.get_by_label("Orders").rect().center();
    harness.hover_at(tab_pos);
    harness.step();
    harness.drag_at(tab_pos);
    harness.step();
    harness.hover_at(egui::pos2(tab_pos.x + 80.0, tab_pos.y - 80.0));
    harness.step();

    // While dragging: apply and focus_view are conflict; set_theme is accepted.
    assert_eq!(
        code(&ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            20,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "D", "color": "#fff"}]})
        )),
        "conflict"
    );
    assert_eq!(
        code(&ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            21,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": orders_id})
        )),
        "conflict"
    );
    assert!(
        ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            22,
            "exec",
            WINDOW,
            json!({"op": "set_theme", "theme": "dark"})
        )
        .get("ok")
        .is_some()
    );

    // Hidden-window staleness guard: stop drawing and run logic only -> stale drag clears!
    let hidden_ctx = egui::Context::default();
    harness.state_mut().run_logic(&hidden_ctx);
    agent.send(
        23,
        "exec",
        WINDOW,
        json!({"op": "focus_view", "view": orders_id}),
    );
    let after_hide = loop {
        if let Some(i) = rig.lines.iter().position(|(aid, _)| *aid == agent.id) {
            let (_, line) = rig.lines.remove(i).unwrap();
            break serde_json::from_str::<Value>(&line.unwrap()).unwrap();
        }
        harness.state_mut().run_logic(&hidden_ctx);
        match rig.events.recv_timeout(PATIENCE).expect("nothing happened") {
            Event::Wake => {}
            Event::Line(aid, line) => rig.lines.push_back((aid, Some(line))),
            Event::Closed(aid) => rig.lines.push_back((aid, None)),
        }
    };
    assert!(
        after_hide.get("ok").is_some(),
        "stale drag blocked hidden window: {after_hide}"
    );

    // Drop the drag and verify both apply and focus_view succeed on the visible window too.
    harness.drop_at(tab_pos);
    harness.run();
    assert!(
        ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            24,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "D", "color": "#fff"}]})
        )
        .get("ok")
        .is_some()
    );
    assert!(
        ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            25,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": orders_id})
        )
        .get("ok")
        .is_some()
    );

    // Start resizing the horizontal border between Chart and Watchlist, verify conflict + recovery.
    let watchlist_id = view_id_of(harness.state(), "watchlist");
    let chart_rect = harness
        .state()
        .tree()
        .tiles
        .iter()
        .find_map(|(&tid, tile)| match tile {
            egui_tiles::Tile::Pane(id) if id == &chart_id => harness.state().tree().tiles.rect(tid),
            _ => None,
        })
        .unwrap();
    let wl_rect = harness
        .state()
        .tree()
        .tiles
        .iter()
        .find_map(|(&tid, tile)| match tile {
            egui_tiles::Tile::Pane(id) if id == &watchlist_id => {
                harness.state().tree().tiles.rect(tid)
            }
            _ => None,
        })
        .unwrap();
    let border = egui::pos2(
        (chart_rect.right() + wl_rect.left()) * 0.5,
        chart_rect.center().y,
    );
    harness.hover_at(border);
    harness.step();
    harness.drag_at(border);
    harness.step();
    harness.hover_at(egui::pos2(border.x - 40.0, border.y));
    harness.step();

    assert_eq!(
        code(&ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            26,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "E", "color": "#fff"}]})
        )),
        "conflict"
    );
    assert_eq!(
        code(&ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            27,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": orders_id})
        )),
        "conflict"
    );
    harness.drop_at(egui::pos2(border.x - 40.0, border.y));
    harness.run();
    assert!(
        ask_in_harness(
            &mut harness,
            &rig.events,
            &mut rig.lines,
            &mut agent,
            28,
            "exec",
            &ws_path,
            json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "E", "color": "#fff"}]})
        )
        .get("ok")
        .is_some()
    );
}

#[test]
fn chart_keeps_visible_range_across_disconnect_and_does_not_serve_stale_pane_while_empty() {
    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 60);
    let chart_id = view_id_of(&rig.app, "chart");
    let chart_path = format!("client:/views/{chart_id}");
    let tok = rig.dirs.agent("chart", &[("chart", "rw-")]);
    let mut agent = rig.hello(&tok);

    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    let saved_bars = rig.app.state().live_data.bars[&eur].clone();
    let first = saved_bars.bars[0].start_ns;
    let step = 60_000_000_000_u64;

    // Zoom/scroll to a historical slice.
    assert!(
        rig.ask(
            &mut agent,
            1,
            "exec",
            &chart_path,
            json!({"op": "set_range", "from": first + 5 * step, "to": first + 20 * step})
        )
        .get("ok")
        .is_some()
    );
    let before = rig.ask(&mut agent, 2, "read", &chart_path, json!({}))["ok"].clone();
    let range_before = before["visible_range"].clone();
    assert_eq!(before["following_latest"], false);
    assert!(range_before.is_object(), "{before}");

    // Lose connection / bars momentarily (both empty bars and missing selected account).
    let saved_account = rig.app.state().selected_account.clone();
    let saved_live = rig.app.state().live_data.clone();
    rig.app.state_mut().selected_account = None;
    rig.app.state_mut().set_live_data(LiveData::default());

    // While bars are absent: read must NOT serve the kept pane's range, and range ops are conflict.
    let while_empty = rig.ask(&mut agent, 3, "read", &chart_path, json!({}))["ok"].clone();
    assert!(while_empty["bars"].is_null(), "{while_empty}");
    assert!(while_empty["visible_range"].is_null(), "{while_empty}");
    assert!(while_empty["following_latest"].is_null(), "{while_empty}");
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            4,
            "exec",
            &chart_path,
            json!({"op": "set_range", "from": first + 5 * step, "to": first + 20 * step})
        )),
        "conflict"
    );
    assert_eq!(
        code(&rig.ask(
            &mut agent,
            5,
            "exec",
            &chart_path,
            json!({"op": "follow_latest"})
        )),
        "conflict"
    );

    // Recover connection with the same instrument and interval: visible range must be preserved!
    rig.app.state_mut().selected_account = saved_account;
    rig.app.state_mut().set_live_data(saved_live);

    let after = rig.ask(&mut agent, 6, "read", &chart_path, json!({}))["ok"].clone();
    assert_eq!(after["following_latest"], false, "{after}");
    assert_eq!(
        after["visible_range"], range_before,
        "reconnection lost the chart's visible range"
    );
}

#[test]
fn unfocused_window_keeps_drag_conflict_and_saves_resize_on_release() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let watchlist_id = view_id_of(&rig.app, "watchlist");
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    let mut harness = window(rig.app);
    harness.run();

    let arrangement_before = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();

    let chart_rect = harness
        .state()
        .tree()
        .tiles
        .iter()
        .find_map(|(&tid, tile)| match tile {
            egui_tiles::Tile::Pane(id) if id == &chart_id => harness.state().tree().tiles.rect(tid),
            _ => None,
        })
        .unwrap();
    let wl_rect = harness
        .state()
        .tree()
        .tiles
        .iter()
        .find_map(|(&tid, tile)| match tile {
            egui_tiles::Tile::Pane(id) if id == &watchlist_id => {
                harness.state().tree().tiles.rect(tid)
            }
            _ => None,
        })
        .unwrap();
    let border = egui::pos2(
        (chart_rect.right() + wl_rect.left()) * 0.5,
        chart_rect.center().y,
    );

    // Begin resizing the border.
    harness.hover_at(border);
    harness.step();
    harness.drag_at(border);
    harness.step();
    let target = egui::pos2(border.x - 60.0, border.y);
    harness.hover_at(target);
    harness.step();

    // Window loses focus (still visible, not minimized) while pointer is still held!
    harness
        .input_mut()
        .viewports
        .entry(egui::ViewportId::ROOT)
        .or_default()
        .focused = Some(false);
    harness.step();

    // An apply during a drag without focus must STILL be conflict.
    agent.send(
        1,
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "set_link_group", "id": "R", "color": "#fff"}]}),
    );
    let during_unfocused_drag = loop {
        if let Some(i) = rig.lines.iter().position(|(aid, _)| *aid == agent.id) {
            let (_, line) = rig.lines.remove(i).unwrap();
            break serde_json::from_str::<Value>(&line.unwrap()).unwrap();
        }
        harness
            .input_mut()
            .viewports
            .entry(egui::ViewportId::ROOT)
            .or_default()
            .focused = Some(false);
        harness.step();
        match rig.events.recv_timeout(PATIENCE).expect("nothing happened") {
            Event::Wake => {}
            Event::Line(aid, line) => rig.lines.push_back((aid, Some(line))),
            Event::Closed(aid) => rig.lines.push_back((aid, None)),
        }
    };
    assert_eq!(
        code(&during_unfocused_drag),
        "conflict",
        "apply during drag without focus was not conflict: {during_unfocused_drag}"
    );

    // Now release the pointer while unfocused: the resize must be committed to the workspace!
    harness
        .input_mut()
        .viewports
        .entry(egui::ViewportId::ROOT)
        .or_default()
        .focused = Some(false);
    harness.drop_at(target);
    harness.run();

    let arrangement_after = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    assert_ne!(
        arrangement_after, arrangement_before,
        "resize released after focus loss was lost instead of saved"
    );
}

#[test]
fn chart_set_range_matches_library_limits_on_gaps_and_session_gaps() {
    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 58);
    let chart_id = view_id_of(&rig.app, "chart");
    let chart_path = format!("client:/views/{chart_id}");
    let tok = rig.dirs.agent("chart", &[("chart", "rw-")]);
    let mut agent = rig.hello(&tok);

    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    let step = 60_000_000_000_u64;
    let mut bars: Vec<Bar> = (*rig.app.state().live_data.bars[&eur].bars).clone();
    let prev = bars.last().unwrap().clone();
    // Bar 58 after a 7-day gap, bar 59 after a 10-minute session gap.
    let gap_7d = 7 * 86_400 * 1_000_000_000_u64;
    let gap_10m = 10 * step;
    bars.push(Bar {
        start_ns: prev.start_ns + gap_7d,
        ..prev.clone()
    });
    let bar58_ns = prev.start_ns + gap_7d;
    let last_ns = bar58_ns + gap_10m;
    bars.push(Bar {
        start_ns: last_ns,
        ..prev.clone()
    });
    rig.app.state_mut().live_data.bars.insert(
        eur.clone(),
        BarsView {
            interval_ns: step,
            price_side: "bid",
            since_ns: Some(bars[0].start_ns),
            bars: Arc::new(bars.clone()),
            late: 0,
            unreadable: 0,
        },
    );

    let before = rig.ask(&mut agent, 1, "read", &chart_path, json!({}))["ok"].clone();
    let range_before = before["visible_range"].clone();

    // 1. Inside one gap between bars where both endpoints map to the same index in egui-charts:
    //    must be refused as invalid, never ok.
    let gap_ans = rig.ask(
        &mut agent,
        2,
        "exec",
        &chart_path,
        json!({"op": "set_range", "from": prev.start_ns + 1, "to": prev.start_ns + 2}),
    );
    assert_eq!(
        code(&gap_ans),
        "invalid",
        "gap range must be invalid: {gap_ans}"
    );
    assert_eq!(
        rig.ask(&mut agent, 3, "read", &chart_path, json!({}))["ok"]["visible_range"],
        range_before
    );

    // 2. Begins after the last bar and a 10-minute session gap (2m after last bar, which is
    //    < 10m last_step but >= base_idx + 1 in the 1m timeframe): must be invalid, never ok.
    let after_gap_ans = rig.ask(
        &mut agent,
        4,
        "exec",
        &chart_path,
        json!({"op": "set_range", "from": last_ns + 2 * step, "to": last_ns + 5 * step}),
    );
    assert_eq!(
        code(&after_gap_ans),
        "invalid",
        "range past last bar + session gap must be invalid: {after_gap_ans}"
    );
    assert_eq!(
        rig.ask(&mut agent, 5, "read", &chart_path, json!({}))["ok"]["visible_range"],
        range_before
    );

    // 3. Valid range moves the chart and returns ok.
    let valid_ans = rig.ask(
        &mut agent,
        6,
        "exec",
        &chart_path,
        json!({"op": "set_range", "from": bars[5].start_ns, "to": bars[20].start_ns}),
    );
    assert!(valid_ans.get("ok").is_some(), "{valid_ans}");
    let after_valid = rig.ask(&mut agent, 7, "read", &chart_path, json!({}))["ok"].clone();
    assert_eq!(after_valid["following_latest"], false);
    assert_ne!(after_valid["visible_range"], range_before);
}

#[test]
fn orders_status_is_current_only_when_both_streams_are_and_uses_worst_stream() {
    let mut rig = Rig::new();
    let orders_id = view_id_of(&rig.app, "orders");
    let orders_path = format!("client:/views/{orders_id}");
    let tok = rig.dirs.agent("ord", &[("orders", "r--")]);
    let mut agent = rig.hello(&tok);

    rig.app.state_mut().accounts = vec![account(CANON_ACC_1)];
    rig.app.state_mut().selected_account = Some(CANON_ACC_1.to_owned());

    // Case 1: orders stream is current with 1 row, external_orders is still Loading -> NOT current!
    let mut store = AccountStore::new(CANON_ACC_1);
    store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({
            "type": "snapshot",
            "orders": [{
                "command_id": "O-1",
                "path": CANON_ACC_1,
                "symbol": "EURUSD",
                "side": "buy",
                "order_type": "limit",
                "quantity": "1000",
                "filled_quantity": "0",
                "price": "1.08000",
                "state": "accepted",
                "custody": "venue",
                "history": [{"state": "accepted", "ts_event": 1_766_599_210_000_000_000_u64}]
            }]
        })),
    );
    rig.app.state_mut().set_live_data(LiveData {
        account_path: Some(CANON_ACC_1.to_owned()),
        account_view: Some(store.view()),
        ..Default::default()
    });
    let half = rig.ask(&mut agent, 1, "read", &orders_path, json!({}))["ok"].clone();
    assert_eq!(
        half["status"], "loading",
        "half-loaded orders said current: {half}"
    );
    assert_eq!(half["rows"].as_array().unwrap().len(), 1);

    // Case 2: orders is Removed (lower severity) and external_orders is Forbidden (worst):
    // status and notice must BOTH come from the worst stream (Forbidden).
    let mut store2 = AccountStore::new(CANON_ACC_1);
    store2.apply(AccountStream::Orders, WatchEvent::Removed);
    store2.apply(AccountStream::ExternalOrders, WatchEvent::Forbidden);
    rig.app.state_mut().set_live_data(LiveData {
        account_path: Some(CANON_ACC_1.to_owned()),
        account_view: Some(store2.view()),
        ..Default::default()
    });
    let worst = rig.ask(&mut agent, 2, "read", &orders_path, json!({}))["ok"].clone();
    assert_eq!(
        worst["status"], "forbidden",
        "status did not come from worst stream: {worst}"
    );
    assert_eq!(
        worst["notice"], "Access revoked",
        "notice did not match forbidden: {worst}"
    );
    assert!(worst["rows"].is_null(), "{worst}");

    // Case 3: both streams current -> current.
    store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    rig.app.state_mut().set_live_data(LiveData {
        account_path: Some(CANON_ACC_1.to_owned()),
        account_view: Some(store.view()),
        ..Default::default()
    });
    let ready = rig.ask(&mut agent, 3, "read", &orders_path, json!({}))["ok"].clone();
    assert_eq!(ready["status"], "current", "{ready}");
    assert!(ready["notice"].is_null(), "{ready}");
}

#[test]
fn tables_return_null_rows_when_empty_and_not_current_and_empty_array_when_current() {
    let mut rig = Rig::new();
    let wl_id = view_id_of(&rig.app, "watchlist");
    let pos_id = view_id_of(&rig.app, "positions");
    let ord_id = view_id_of(&rig.app, "orders");
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    rig.app.state_mut().accounts = vec![account(CANON_ACC_1)];
    rig.app.state_mut().selected_account = Some(CANON_ACC_1.to_owned());

    // Empty + LinkLost on all three table streams -> rows MUST be null, never [].
    let mut lost_store = AccountStore::new(CANON_ACC_1);
    lost_store.apply_instruments(Err(ClientError::Connect("lost".to_owned())));
    lost_store.apply(
        AccountStream::Positions,
        WatchEvent::Resyncing {
            cause: ClientError::Connect("lost".to_owned()),
            wait: Duration::from_secs(1),
        },
    );
    lost_store.apply(
        AccountStream::Orders,
        WatchEvent::Resyncing {
            cause: ClientError::Connect("lost".to_owned()),
            wait: Duration::from_secs(1),
        },
    );
    lost_store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Resyncing {
            cause: ClientError::Connect("lost".to_owned()),
            wait: Duration::from_secs(1),
        },
    );
    rig.app.state_mut().set_live_data(LiveData {
        account_path: Some(CANON_ACC_1.to_owned()),
        account_view: Some(lost_store.view()),
        ..Default::default()
    });

    for (id, view_id) in [(1, &wl_id), (2, &pos_id), (3, &ord_id)] {
        let res = rig.ask(
            &mut agent,
            id,
            "read",
            &format!("client:/views/{view_id}"),
            json!({}),
        )["ok"]
            .clone();
        assert_ne!(res["status"], "current", "{res}");
        assert!(
            res["rows"].is_null(),
            "empty non-current table must have rows: null, got {res}"
        );
    }

    // Empty + Current on all three table streams -> rows MUST be [].
    let mut cur_store = AccountStore::new(CANON_ACC_1);
    cur_store.apply_instruments(Ok(
        serde_json::from_value(json!({"instruments": []})).unwrap()
    ));
    cur_store.apply(
        AccountStream::Positions,
        WatchEvent::Message(json!({"type": "snapshot", "positions": []})),
    );
    cur_store.apply(
        AccountStream::Orders,
        WatchEvent::Message(json!({"type": "snapshot", "orders": []})),
    );
    cur_store.apply(
        AccountStream::ExternalOrders,
        WatchEvent::Message(json!({"type": "snapshot", "external_orders": []})),
    );
    rig.app.state_mut().set_live_data(LiveData {
        account_path: Some(CANON_ACC_1.to_owned()),
        account_view: Some(cur_store.view()),
        ..Default::default()
    });

    for (id, view_id) in [(4, &wl_id), (5, &pos_id), (6, &ord_id)] {
        let res = rig.ask(
            &mut agent,
            id,
            "read",
            &format!("client:/views/{view_id}"),
            json!({}),
        )["ok"]
            .clone();
        assert_eq!(res["status"], "current", "{res}");
        assert_eq!(
            res["rows"],
            json!([]),
            "empty current table must have rows: []"
        );
    }
}

#[test]
fn focus_view_and_select_link_group_do_not_reveal_ids_without_workspace_read() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let tok_w_only = rig.dirs.agent("wonly", &[("workspace", "-w-")]);
    let tok_rw = rig.dirs.agent("rw", &[("workspace", "rw-")]);
    let mut wonly = rig.hello(&tok_w_only);
    let mut rw = rig.hello(&tok_rw);

    // Baseline: how check_apply_rights answers an unknown view to the write-only agent.
    let apply_unknown = rig.ask(
        &mut wonly,
        1,
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "remove_view", "id": "nope"}]}),
    );
    assert_eq!(code(&apply_unknown), "forbidden");

    // Without workspace:r, unknown view/group must answer the same ("forbidden").
    assert_eq!(
        code(&rig.ask(
            &mut wonly,
            2,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": "nope"})
        )),
        "forbidden"
    );
    assert_eq!(
        code(&rig.ask(
            &mut wonly,
            3,
            "exec",
            WINDOW,
            json!({"op": "select_link_group", "group": "Z"})
        )),
        "forbidden"
    );

    // With workspace:r, unknown view/group stays "conflict".
    assert_eq!(
        code(&rig.ask(
            &mut rw,
            4,
            "exec",
            WINDOW,
            json!({"op": "focus_view", "view": "nope"})
        )),
        "conflict"
    );
    assert_eq!(
        code(&rig.ask(
            &mut rw,
            5,
            "exec",
            WINDOW,
            json!({"op": "select_link_group", "group": "Z"})
        )),
        "conflict"
    );
}

#[test]
fn chart_watch_reconstructs_exact_read_bars_across_all_mutations() {
    fn apply_event(bars: &mut Vec<Value>, ev: &Value) {
        match ev["update"].as_str().unwrap() {
            "snapshot" => {
                *bars = ev["bars"].as_array().cloned().unwrap_or_default();
            }
            "delta" => {
                for up in ev["bars_upserted"].as_array().unwrap() {
                    if let Some(slot) = bars.iter_mut().find(|b| b["start_ns"] == up["start_ns"]) {
                        *slot = up.clone();
                    } else {
                        bars.push(up.clone());
                    }
                }
            }
            other => panic!("unexpected update kind: {other}"),
        }
    }

    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 10);
    let chart_id = view_id_of(&rig.app, "chart");
    let chart_path = format!("client:/views/{chart_id}");
    let ws_path = rig.app.state().workspace.path.clone();
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);

    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    let gbp = format!("{CANON_ACC_1}/instruments/cfd/GBPUSD");
    let step = 60_000_000_000_u64;

    let mut reconstructed = Vec::new();
    agent.send(100, "watch", &chart_path, json!({}));
    let snap = rig.line(&agent)["event"].clone();
    assert_eq!(snap["update"], "snapshot");
    apply_event(&mut reconstructed, &snap);

    let mut req_id = 1_u64;
    let drain_and_check = |rig: &mut Rig,
                           agent: &mut Agent,
                           req_id: &mut u64,
                           reconstructed: &mut Vec<Value>,
                           label: &str|
     -> Vec<Value> {
        // One logic pass publishes any watch event from the latest state change first.
        rig.app.run_logic(&rig.ctx);
        *req_id += 1;
        let id = *req_id;
        agent.send(id, "read", &chart_path, json!({}));
        let mut events = Vec::new();
        let read = loop {
            let msg = rig.line(agent);
            if msg.get("id").and_then(Value::as_u64) == Some(100) {
                let ev = msg["event"].clone();
                apply_event(reconstructed, &ev);
                events.push(ev);
            } else if msg.get("id").and_then(Value::as_u64) == Some(id) {
                break msg["ok"].clone();
            }
        };
        assert_eq!(
            Value::Array(reconstructed.clone()),
            read["bars"],
            "reconstructed bars diverged from read at step: {label}"
        );
        events
    };
    drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "initial",
    );

    // 1. New bar appended -> delta.
    {
        let mut bars = (*rig.app.state().live_data.bars[&eur].bars).clone();
        let last = bars.last().unwrap().clone();
        bars.push(Bar {
            start_ns: last.start_ns + step,
            ..last
        });
        rig.app
            .state_mut()
            .live_data
            .bars
            .get_mut(&eur)
            .unwrap()
            .bars = Arc::new(bars);
    }
    let evs = drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "append",
    );
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0]["update"], "delta", "{evs:?}");

    // 2. Last bar updated -> delta.
    {
        let mut bars = (*rig.app.state().live_data.bars[&eur].bars).clone();
        bars.last_mut().unwrap().close = rust_decimal::Decimal::new(109_999, 5);
        rig.app
            .state_mut()
            .live_data
            .bars
            .get_mut(&eur)
            .unwrap()
            .bars = Arc::new(bars);
    }
    let evs = drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "update_last",
    );
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0]["update"], "delta", "{evs:?}");

    // 3. Old bar (index 2, neither first nor second-to-last) corrected in place, same count!
    {
        let mut bars = (*rig.app.state().live_data.bars[&eur].bars).clone();
        bars[2].close = rust_decimal::Decimal::new(111_111, 5);
        rig.app
            .state_mut()
            .live_data
            .bars
            .get_mut(&eur)
            .unwrap()
            .bars = Arc::new(bars);
    }
    let evs = drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "correct_old",
    );
    assert!(!evs.is_empty(), "correcting an older bar emitted no event");

    // 4. Interval changed -> snapshot.
    let step_5m = 300_000_000_000_u64;
    let base_ns = 1_766_560_000_000_000_000_u64;
    let bars_5m: Vec<Bar> = (0..5_u64)
        .map(|i| {
            let p = rust_decimal::Decimal::new(108_000 + i as i64 * 10, 5);
            Bar {
                start_ns: base_ns + i * step_5m,
                open: p,
                high: p,
                low: p,
                close: p,
                partial: false,
            }
        })
        .collect();
    rig.app.state_mut().live_data.bars.insert(
        eur.clone(),
        BarsView {
            interval_ns: step_5m,
            price_side: "bid",
            since_ns: Some(base_ns),
            bars: Arc::new(bars_5m),
            late: 0,
            unreadable: 0,
        },
    );
    req_id += 1;
    agent.send(
        req_id,
        "exec",
        WINDOW,
        json!({"op": "set_interval", "interval": "5m"}),
    );
    loop {
        let msg = rig.line(&agent);
        if msg.get("id").and_then(Value::as_u64) == Some(100) {
            apply_event(&mut reconstructed, &msg["event"]);
        } else if msg.get("id").and_then(Value::as_u64) == Some(req_id) {
            assert!(msg.get("ok").is_some(), "{msg}");
            break;
        }
    }
    drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "interval_changed",
    );

    // 5. Instrument changed -> snapshot.
    let bars_gbp: Vec<Bar> = (0..6_u64)
        .map(|i| {
            let p = rust_decimal::Decimal::new(126_000 + i as i64 * 10, 5);
            Bar {
                start_ns: base_ns + i * step_5m,
                open: p,
                high: p,
                low: p,
                close: p,
                partial: false,
            }
        })
        .collect();
    rig.app.state_mut().live_data.bars.insert(
        gbp.clone(),
        BarsView {
            interval_ns: step_5m,
            price_side: "bid",
            since_ns: Some(base_ns),
            bars: Arc::new(bars_gbp),
            late: 0,
            unreadable: 0,
        },
    );
    req_id += 1;
    agent.send(
        req_id,
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "bind", "group": "A", "instrument": gbp}]}),
    );
    loop {
        let msg = rig.line(&agent);
        if msg.get("id").and_then(Value::as_u64) == Some(100) {
            apply_event(&mut reconstructed, &msg["event"]);
        } else if msg.get("id").and_then(Value::as_u64) == Some(req_id) {
            assert!(msg.get("ok").is_some(), "{msg}");
            break;
        }
    }
    drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "instrument_changed",
    );

    // 6. History loaded again (prepended older bars) -> snapshot.
    {
        let mut bars = (*rig.app.state().live_data.bars[&gbp].bars).clone();
        let older = Bar {
            start_ns: base_ns - step_5m,
            open: rust_decimal::Decimal::new(125_500, 5),
            high: rust_decimal::Decimal::new(125_500, 5),
            low: rust_decimal::Decimal::new(125_500, 5),
            close: rust_decimal::Decimal::new(125_500, 5),
            partial: false,
        };
        bars.insert(0, older);
        rig.app
            .state_mut()
            .live_data
            .bars
            .get_mut(&gbp)
            .unwrap()
            .bars = Arc::new(bars);
    }
    let evs = drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "history_reloaded",
    );
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0]["update"], "snapshot", "{evs:?}");

    // 7. 500 limit reached while bars arrive (500 -> 501 -> update last at 501).
    let bars_500: Vec<Bar> = (0..500_u64)
        .map(|i| {
            let p = rust_decimal::Decimal::new(126_000 + (i % 50) as i64, 5);
            Bar {
                start_ns: base_ns + i * step_5m,
                open: p,
                high: p,
                low: p,
                close: p,
                partial: false,
            }
        })
        .collect();
    rig.app
        .state_mut()
        .live_data
        .bars
        .get_mut(&gbp)
        .unwrap()
        .bars = Arc::new(bars_500.clone());
    drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "at_500",
    );

    // Append bar 501: oldest bar leaves the 500-bar read window!
    let mut bars_501 = bars_500;
    let bar501 = Bar {
        start_ns: base_ns + 500 * step_5m,
        open: rust_decimal::Decimal::new(127_000, 5),
        high: rust_decimal::Decimal::new(127_000, 5),
        low: rust_decimal::Decimal::new(127_000, 5),
        close: rust_decimal::Decimal::new(127_000, 5),
        partial: false,
    };
    bars_501.push(bar501);
    rig.app
        .state_mut()
        .live_data
        .bars
        .get_mut(&gbp)
        .unwrap()
        .bars = Arc::new(bars_501.clone());
    drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "over_500_append",
    );

    // Update last bar while at 501 total: window start did not move -> delta!
    bars_501.last_mut().unwrap().close = rust_decimal::Decimal::new(127_123, 5);
    rig.app
        .state_mut()
        .live_data
        .bars
        .get_mut(&gbp)
        .unwrap()
        .bars = Arc::new(bars_501);
    let evs = drain_and_check(
        &mut rig,
        &mut agent,
        &mut req_id,
        &mut reconstructed,
        "over_500_update_last",
    );
    assert_eq!(evs.len(), 1);
    assert_eq!(evs[0]["update"], "delta", "{evs:?}");
}
