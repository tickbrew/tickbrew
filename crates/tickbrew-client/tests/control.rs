//! The control channel of the client, through a real socket (`docs/client-control.md`). The directories are temporary
//! and passed as values; nothing here reads or sets the environment. The window is driven by `run_logic` alone, which
//! is what `eframe` calls while it is hidden.

#![cfg(unix)]

mod common;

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
    clx::{ClxChange, Phase},
    config::{CliConfig, DEFAULT_SERVER, USAGE, parse_command_line},
    control::{ControlLimits, ControlMark, ControlOptions},
    layout::{active_tabs_from_tree, capture_active_views},
    rules::OrderFilter,
    state::{
        AccountOption, Action, AppState, Author, ConnectionState, LiveData, SymbolSearchTarget,
    },
    theme::ThemeMode,
};
use tickbrew_client_core::{
    AccountStore, AccountStream, Bar, BarsView, ClientError, EngineRestartLoss, QuoteStore,
    WatchEvent, Workspace,
    control::{AgentName, ControlModule, ControlRights, ControlSettingsFile},
    types::Instruments,
};

use common::gateway::{A, Answer, B, Gateway, report, row};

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

/// A connection to the socket of `app`, whose lines go to `sender` under `id`.
fn dial(app: &TickBrewApp, id: usize, sender: &mpsc::Sender<Event>) -> Agent {
    let stream = UnixStream::connect(app.control_socket().unwrap()).unwrap();
    let reader = stream.try_clone().unwrap();
    let sender = sender.clone();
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
        self.agents += 1;
        dial(&self.app, self.agents, &self.sender)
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
    start_person_close(&mut rig.app, &other);
    let busy = rig.ask(&mut agent, 6, "exec", SESSION, select(SIM_2));
    assert_eq!(code(&busy), "conflict");
    assert!(
        busy["error"]["message"]
            .as_str()
            .unwrap()
            .contains("panic close")
    );
    cancel_person_close(&mut rig.app, &other);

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
        rig.record()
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
    start_person_close(&mut rig.app, &other);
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

    // With rwx everywhere and without `--control-clx`, client:/clx is listed but not its `confirm`; client:/screen
    // is listed too: it has the read right of every module.
    let all_tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut all = rig.hello(&all_tok);
    let ops = rig.ask(&mut all, 1, "read", "client:/", json!({}))["ok"]["operations"].clone();
    let arr = ops.as_array().unwrap();
    let clx: Vec<&Value> = arr
        .iter()
        .filter(|e| e["path"].as_str().unwrap().starts_with("client:/clx"))
        .collect();
    assert_eq!(
        clx,
        [
            &json!({"path": "client:/clx", "op": "read"}),
            &json!({"path": "client:/clx", "op": "watch"}),
            &json!({"path": "client:/clx", "op": "exec", "name": "open"}),
            &json!({"path": "client:/clx", "op": "exec", "name": "cancel"}),
            &json!({"path": "client:/clx", "op": "exec", "name": "dismiss"}),
        ]
    );
    for path in ["client:/screen/tree", "client:/screen/frame"] {
        assert!(arr.contains(&json!({"path": path, "op": "read"})), "{path}");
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
    start_person_close(&mut rig.app, &other);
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
    cancel_person_close(&mut rig.app, &other);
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

/// A person's click on CLX, without a Gateway.
fn start_person_close(app: &mut TickBrewApp, other: &TickBrewApp) {
    assert!(
        app.clx_mut()
            .change(ClxChange::Start, &Author::User, other.state(), None)
    );
}

fn cancel_person_close(app: &mut TickBrewApp, other: &TickBrewApp) {
    app.clx_mut()
        .change(ClxChange::Cancel, &Author::User, other.state(), None);
}

// The panic close (`client:/clx`), with a real Gateway worker against a fake Gateway that counts every `POST`.

const CLX: &str = "client:/clx";
const CLX_AGENT: &[(&str, &str)] = &[("clx", "rwx"), ("session", "rw-"), ("workspace", "rw-")];

struct Close {
    gateway: Gateway,
    dirs: Dirs,
    window: Harness<'static, TickBrewApp>,
    /// The context of the frames that draw nothing.
    hidden: egui::Context,
    visible: bool,
    events: mpsc::Receiver<Event>,
    sender: mpsc::Sender<Event>,
    lines: VecDeque<(usize, Option<String>)>,
    agents: usize,
    id: u64,
}

impl Close {
    fn new() -> Self {
        Self::with(true, ControlLimits::default(), vec2(1440.0, 900.0))
    }

    /// `clx` is `--control-clx`. The window is connected, with SIM-001 selected, and the settings of the account ask
    /// for confirmation.
    fn with(clx: bool, limits: ControlLimits, size: egui::Vec2) -> Self {
        Self::stepping(clx, limits, size, 0.25)
    }

    /// `step` is the time of the window that passes in one frame.
    fn stepping(clx: bool, limits: ControlLimits, size: egui::Vec2, step: f32) -> Self {
        let gateway = Gateway::start();
        gateway.settings("on", "full");
        let dirs = Dirs::new();
        let mut app = TickBrewApp::new(CliConfig {
            server: gateway.url.clone(),
            token: Some("dev-alice".to_owned()),
            workspace_path: Some(dirs.root.path().join("main.json")),
            help: false,
        });
        let (sender, events) = mpsc::channel();
        let mut options = dirs.options();
        options.clx = clx;
        options.limits = limits;
        let wake = sender.clone();
        app.start_control(
            options,
            Arc::new(move || {
                let _ = wake.send(Event::Wake);
            }),
        )
        .unwrap();
        let window = Harness::builder()
            .with_size(size)
            .with_step_dt(step)
            .build_ui_state(|ui, app: &mut TickBrewApp| app.render_ui(ui), app);
        let mut close = Self {
            gateway,
            dirs,
            window,
            hidden: egui::Context::default(),
            visible: true,
            events,
            sender,
            lines: VecDeque::new(),
            agents: 0,
            id: 0,
        };
        close.wait_button("Panic close SIM-001");
        close
    }

    /// One frame: drawn while the window is visible, and only its logic while it is hidden.
    fn pump(&mut self) {
        if self.visible {
            self.window.step();
        } else {
            self.window.state_mut().run_logic(&self.hidden);
        }
        thread::sleep(Duration::from_millis(2));
    }

    fn settle(&mut self) {
        for _ in 0..40 {
            self.pump();
        }
    }

    fn until(&mut self, what: &str, mut done: impl FnMut(&mut Self) -> bool) {
        let deadline = Instant::now() + PATIENCE;
        while !done(self) {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            self.pump();
        }
    }

    fn button_enabled(&self, label: &str) -> bool {
        use egui_kittest::kittest::NodeT;
        self.window
            .query_by_label(label)
            .is_some_and(|node| !node.accesskit_node().is_disabled())
    }

    fn wait_button(&mut self, label: &str) {
        self.until(label, |c| c.button_enabled(label));
    }

    fn wait_label(&mut self, label: &str) {
        self.until(label, |c| c.window.query_by_label(label).is_some());
        self.pump();
    }

    /// A person's click.
    fn click(&mut self, label: &str) {
        self.window.get_by_label(label).click();
        self.window.step();
    }

    /// Every label and value of the accessibility tree.
    fn screen(&self) -> Vec<String> {
        use egui_kittest::kittest::NodeT;
        fn visit(node: egui_kittest::Node<'_>, out: &mut Vec<String>) {
            let data = node.accesskit_node();
            out.extend(data.label());
            out.extend(data.value());
            out.extend(data.description());
            for child in node.children() {
                visit(child, out);
            }
        }
        let mut out = Vec::new();
        visit(self.window.root(), &mut out);
        out
    }

    fn shows(&self, text: &str) -> bool {
        self.screen().iter().any(|s| s.contains(text))
    }

    fn phase(&mut self) -> &'static str {
        match self.window.state_mut().clx_mut().phase() {
            Phase::Idle => "idle",
            Phase::Reading(_) => "reading",
            Phase::Confirming { .. } => "confirming",
            Phase::Running { .. } => "running",
        }
    }

    fn wait_phase(&mut self, phase: &str) {
        self.until(phase, |c| c.phase() == phase);
    }

    fn posts(&self) -> usize {
        self.gateway.posts().len()
    }

    fn connect(&mut self, token: &str) -> Agent {
        self.agents += 1;
        let mut agent = dial(self.window.state(), self.agents, &self.sender);
        agent.send_raw(&json!({"hello": 1, "token": token}).to_string());
        // Waits for the greeting: it reads the settings, which the next agent writes.
        let id = self.send(&mut agent, "read", "client:/", json!({}));
        self.answer(&agent, id);
        agent
    }

    fn agent(&mut self, name: &str, rights: &[(&str, &str)]) -> Agent {
        let token = self.dirs.agent(name, rights);
        self.connect(&token)
    }

    fn next(&mut self, agent: &Agent) -> Option<Value> {
        let deadline = Instant::now() + PATIENCE;
        loop {
            while let Ok(event) = self.events.try_recv() {
                match event {
                    Event::Wake => {}
                    Event::Line(id, line) => self.lines.push_back((id, Some(line))),
                    Event::Closed(id) => self.lines.push_back((id, None)),
                }
            }
            if let Some(i) = self.lines.iter().position(|(id, _)| *id == agent.id) {
                let (_, line) = self.lines.remove(i).unwrap();
                return line.map(|line| serde_json::from_str(&line).unwrap());
            }
            assert!(Instant::now() < deadline, "the agent received nothing");
            self.pump();
        }
    }

    fn line(&mut self, agent: &Agent) -> Value {
        self.next(agent).expect("the connection was closed")
    }

    /// Sends a `client:/clx` request without a frame, so that the next one finds it queued.
    fn queue(&mut self, agent: &mut Agent, op: &str, body: Value) -> u64 {
        let take_in = |lines: &mut VecDeque<(usize, Option<String>)>, event| match event {
            Event::Wake => true,
            Event::Line(id, line) => {
                lines.push_back((id, Some(line)));
                false
            }
            Event::Closed(id) => {
                lines.push_back((id, None));
                false
            }
        };
        while let Ok(event) = self.events.try_recv() {
            take_in(&mut self.lines, event);
        }
        let id = self.send(agent, op, CLX, body);
        // A queued request asks for a frame.
        loop {
            let event = self
                .events
                .recv_timeout(PATIENCE)
                .expect("nothing was queued");
            if take_in(&mut self.lines, event) {
                break;
            }
        }
        thread::sleep(Duration::from_millis(100));
        id
    }

    /// Events of the pointer on the button `label`, all in the next frame.
    fn pointer(&mut self, label: &str, pressed: &[bool]) {
        let pos = self.window.get_by_label(label).rect().center();
        let events = &mut self.window.input_mut().events;
        events.push(egui::Event::PointerMoved(pos));
        for &pressed in pressed {
            events.push(egui::Event::PointerButton {
                pos,
                button: egui::PointerButton::Primary,
                pressed,
                modifiers: egui::Modifiers::default(),
            });
        }
        self.window.step();
    }

    fn key(&mut self, key: egui::Key) {
        self.window.input_mut().events.push(egui::Event::Key {
            key,
            physical_key: None,
            pressed: true,
            repeat: false,
            modifiers: egui::Modifiers::default(),
        });
        self.window.step();
    }

    /// Sends a request and returns its id.
    fn send(&mut self, agent: &mut Agent, op: &str, path: &str, body: Value) -> u64 {
        self.id += 1;
        agent.send(self.id, op, path, body);
        self.id
    }

    fn answer(&mut self, agent: &Agent, id: u64) -> Value {
        let answer = self.line(agent);
        assert_eq!(answer["id"], id, "{answer}");
        answer
    }

    fn exec(&mut self, agent: &mut Agent, body: Value) -> Value {
        let id = self.send(agent, "exec", CLX, body);
        self.answer(agent, id)
    }

    fn read(&mut self, agent: &mut Agent) -> Value {
        let id = self.send(agent, "read", CLX, json!({}));
        self.answer(agent, id)["ok"].clone()
    }

    /// An `open` of SIM-001 that is answered with its confirmation.
    fn open(&mut self, agent: &mut Agent) -> String {
        let answer = self.exec(agent, open_body(A));
        confirmation_of(&answer)
    }

    fn record(&self) -> Vec<Value> {
        assert!(
            self.window.state().flush_control_record(PATIENCE),
            "not written"
        );
        self.dirs.record()
    }

    /// The results of the record for one operation: `(event, agent, result)`.
    fn recorded(&self, operation: &str) -> Vec<(String, String, String)> {
        let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
        self.record()
            .iter()
            .filter(|line| line["operation"] == operation)
            .map(|line| {
                (
                    text(&line["event"]),
                    text(&line["agent"]),
                    text(&line["result"]),
                )
            })
            .collect()
    }

    fn hold_record(&self) -> fs::File {
        self.record();
        let mut lock = self.dirs.record_path().into_os_string();
        lock.push(".lock");
        let held = fs::OpenOptions::new().write(true).open(lock).unwrap();
        rustix::fs::flock(&held, rustix::fs::FlockOperation::LockExclusive).unwrap();
        held
    }

    fn rights(&self, agent: &str, module: ControlModule, bits: &str) {
        self.dirs
            .settings()
            .set_module_rights(
                &AgentName::parse(agent).unwrap(),
                module,
                ControlRights::parse(bits).unwrap(),
            )
            .unwrap();
    }
}

fn open_body(account: &str) -> Value {
    json!({"op": "open", "account": account})
}

fn confirm_body(account: &str, confirmation: &str) -> Value {
    json!({"op": "confirm", "account": account, "confirmation": confirmation})
}

fn cancel_body() -> Value {
    json!({"op": "cancel"})
}

fn dismiss_body() -> Value {
    json!({"op": "dismiss"})
}

fn confirmation_of(answer: &Value) -> String {
    let value = answer["ok"]["confirmation"]
        .as_str()
        .unwrap_or_else(|| panic!("no confirmation: {answer}"));
    assert_eq!(value.len(), 32, "{value}");
    assert!(
        value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
        "{value}"
    );
    value.to_owned()
}

fn line_of(event: &str, agent: &str, result: &str) -> (String, String, String) {
    (event.to_owned(), agent.to_owned(), result.to_owned())
}

fn one_row_report() -> String {
    report(json!({"results": [row("order", "O-1", "canceled")]}))
}

#[test]
fn an_agent_opens_a_confirmation_that_never_sends_by_itself() {
    let mut close = Close::new();
    // The settings of the account ask for no confirmation: a person's click would send at once.
    close.gateway.settings("off", "own");
    let mut agent = close.agent("alpha", CLX_AGENT);

    let answer = close.exec(&mut agent, open_body(A));
    let value = confirmation_of(&answer);
    let ok = answer["ok"].as_object().unwrap();
    assert_eq!(ok.len(), 3, "{answer}");
    assert_eq!(ok["account"], A);
    let expires = ok["expires_ns"].as_u64().unwrap();
    close.settle();
    assert_eq!(close.posts(), 0);

    let read = close.read(&mut agent);
    assert_eq!(read["phase"], "confirming");
    assert_eq!(read["account"], A);
    assert_eq!(read["author"], "agent:alpha");
    assert_eq!(read["closes_ns"], expires);
    assert_eq!(read["authority"], "own");
    assert_eq!(read["control_clx"], true);
    assert_eq!(read["results"], json!([]));
    assert!(!read.to_string().contains(&value));
    close.wait_label("Cancel");
    assert!(
        close.shows("Opened by the agent alpha."),
        "{:?}",
        close.screen()
    );
    assert_eq!(
        close.recorded("clx_open"),
        [
            line_of("dispatched", "alpha", "dispatched"),
            line_of("outcome", "alpha", "ok")
        ]
    );

    // Its cancel closes it, and the next one is another value.
    assert_eq!(close.exec(&mut agent, cancel_body())["ok"], json!({}));
    let read = close.read(&mut agent);
    assert_eq!(read["phase"], "idle");
    assert_eq!(read["account"], Value::Null);
    assert_eq!(read["author"], Value::Null);
    assert_eq!(read["closes_ns"], Value::Null);
    assert_ne!(close.open(&mut agent), value);
    assert_eq!(close.posts(), 0);
}

#[test]
fn an_open_needs_the_selected_account_and_the_panic_close_idle() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    for (body, expected) in [
        (open_body(B), "conflict"),
        (open_body("adapter:/sim/TickBrew/sim/NONE"), "conflict"),
        (json!({"op": "open"}), "invalid"),
        (json!({"op": "open", "account": A, "more": 1}), "invalid"),
        (json!({"op": "open", "account": 1}), "invalid"),
        (json!({"op": "cancel", "more": 1}), "invalid"),
        (json!({"op": "dismiss", "more": 1}), "invalid"),
        (json!({"op": "confirm", "account": A}), "invalid"),
        (cancel_body(), "conflict"),
        (dismiss_body(), "conflict"),
    ] {
        let answer = close.exec(&mut agent, body.clone());
        assert_eq!(code(&answer), expected, "{body}: {answer}");
        assert_eq!(close.phase(), "idle");
    }
    close.open(&mut agent);
    assert_eq!(code(&close.exec(&mut agent, open_body(A))), "conflict");
    assert_eq!(close.phase(), "confirming");

    // While it is not idle no account is selected and no binding changes.
    let id = close.send(&mut agent, "exec", SESSION, select(B));
    assert_eq!(code(&close.answer(&agent, id)), "conflict");
    assert_eq!(close.posts(), 0);

    // Offline there is nothing to open.
    close.exec(&mut agent, cancel_body());
    close.window.state_mut().state_mut().connection = ConnectionState::Disconnected;
    close.visible = false;
    assert_eq!(code(&close.exec(&mut agent, open_body(A))), "conflict");
}

#[test]
fn a_confirmation_sends_one_panic_close_and_answers_with_its_outcome() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    let release = close.gateway.hold(report(json!({
        "results": [row("order", "O-1", "canceled"), row("position", "P-1", "not_closed")],
        "incomplete_accounts": [{"account": A, "reason": "adapter_down"}],
        "complete": false,
        "reason": "half of it"
    })));
    let confirm = close.send(&mut agent, "exec", CLX, confirm_body(A, &value));
    close.until("the POST", |c| c.posts() == 1);

    // While it runs: said as running, not cancelled, not opened, not dismissed.
    let mut other = close.agent("reader", &[("clx", "rwx")]);
    let read = close.read(&mut other);
    assert_eq!(read["phase"], "running");
    assert_eq!(read["author"], "agent:alpha");
    assert_eq!(code(&close.exec(&mut agent, cancel_body())), "conflict");
    assert_eq!(code(&close.exec(&mut agent, open_body(A))), "conflict");
    assert_eq!(code(&close.exec(&mut agent, dismiss_body())), "conflict");
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );

    release.send(()).unwrap();
    let answer = close.answer(&agent, confirm);
    let ok = &answer["ok"];
    assert_eq!(ok["verdict"], "unknown", "{answer}");
    assert_eq!(ok["account"], A);
    assert_eq!(ok["author"], "agent:alpha");
    assert_eq!(ok["authority"], "full");
    assert_eq!(ok["session"], "current");
    assert_eq!(ok["complete"], false);
    assert_eq!(ok["reason"], "half of it");
    assert_eq!(ok["command_id"], close.gateway.posts()[0].1["command_id"]);
    assert_eq!(ok["rows"].as_array().unwrap().len(), 2, "{answer}");
    assert_eq!(ok["rows"][1]["target"], "position");
    assert_eq!(ok["rows"][1]["target_id"], "P-1");
    assert_eq!(ok["rows"][1]["outcome"], "not_closed");
    assert_eq!(ok["incomplete_accounts"][0]["reason"], "adapter_down");
    assert_eq!(close.posts(), 1);
    assert_eq!(close.gateway.posts()[0].0, A);
    assert_eq!(
        close.recorded("clx_confirm")[..2],
        [
            line_of("dispatched", "alpha", "dispatched"),
            line_of("refusal", "alpha", "conflict")
        ]
    );
    assert_eq!(
        close.recorded("clx_confirm").last(),
        Some(&line_of("outcome", "alpha", "unknown"))
    );

    // The result is read as it was answered, and the window shows it.
    let read = close.read(&mut other);
    assert_eq!(read["phase"], "idle");
    let mut result = read["results"][0].clone();
    assert_eq!(result["shown"], true);
    result.as_object_mut().unwrap().remove("shown");
    assert_eq!(&result, ok);
    close.wait_label("Panic close of SIM-001: Outcome unknown");

    // Used once; dismissed only by the agent that opened it, and once.
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );
    assert_eq!(code(&close.exec(&mut other, dismiss_body())), "conflict");
    assert_eq!(close.exec(&mut agent, dismiss_body())["ok"], json!({}));
    assert_eq!(close.read(&mut other)["results"], json!([]));
    assert_eq!(code(&close.exec(&mut agent, dismiss_body())), "conflict");
    assert_eq!(close.posts(), 1);
}

#[test]
fn each_verdict_is_answered_and_recorded() {
    let refusal = |status, code: &str| {
        let body = json!({"error": {"code": code, "message": "no right"}}).to_string();
        Answer::Reply(status, body)
    };
    for (reply, verdict, recorded) in [
        (Answer::Reply(200, one_row_report()), "done", "ok"),
        (
            Answer::Reply(
                200,
                report(json!({"results": [row("position", "P-1", "rejected")]})),
            ),
            "not_everything_closed",
            "conflict",
        ),
        (refusal(403, "forbidden"), "refused", "forbidden"),
        (refusal(409, "not_supported"), "refused", "conflict"),
        (refusal(503, "engine_unavailable"), "refused", "unavailable"),
        (refusal(500, "settings_not_saved"), "refused", "unavailable"),
        (refusal(400, "invalid"), "refused", "invalid"),
        // The reply is lost: unknown, as an answer and not as an error, and nothing is sent again.
        (Answer::Drop, "unknown", "unknown"),
    ] {
        let mut close = Close::new();
        let mut agent = close.agent("alpha", CLX_AGENT);
        let value = close.open(&mut agent);
        close.gateway.answer(reply);
        let answer = close.exec(&mut agent, confirm_body(A, &value));
        assert_eq!(answer["ok"]["verdict"], verdict, "{answer}");
        match verdict {
            "refused" => {
                assert!(answer["ok"]["code"].is_string(), "{answer}");
                assert_eq!(answer["ok"]["cause"], "no right");
                assert_eq!(answer["ok"]["rows"], Value::Null);
            }
            "unknown" => {
                assert_eq!(answer["ok"]["rows"], Value::Null);
                assert!(answer["ok"]["cause"].is_string(), "{answer}");
                assert_eq!(
                    answer["ok"]["command_id"],
                    close.gateway.posts()[0].1["command_id"]
                );
            }
            _ => assert_eq!(answer["ok"]["rows"].as_array().unwrap().len(), 1),
        }
        close.settle();
        assert_eq!(close.posts(), 1);
        assert_eq!(
            close.recorded("clx_confirm"),
            [
                line_of("dispatched", "alpha", "dispatched"),
                line_of("outcome", "alpha", recorded)
            ]
        );
    }
}

#[test]
fn a_confirmation_that_differs_sends_nothing() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let mut stranger = close.agent("beta", CLX_AGENT);

    // Another account, and another value: each spends the confirmation.
    for wrong in [
        |v: &str| confirm_body(B, v),
        |_: &str| confirm_body(A, "00000000000000000000000000000000"),
        |v: &str| confirm_body(A, &v.to_uppercase()),
        |v: &str| confirm_body(A, &v[..31]),
    ] {
        let value = close.open(&mut agent);
        let answer = close.exec(&mut agent, wrong(&value));
        assert_eq!(code(&answer), "conflict", "{answer}");
        assert!(!answer.to_string().contains(&value), "{answer}");
        assert_eq!(close.phase(), "idle");
        let again = close.exec(&mut agent, confirm_body(A, &value));
        assert_eq!(code(&again), "conflict", "{again}");
    }

    // Another agent and another connection of the same agent, with the right value: nothing changes for the owner.
    let token = close.dirs.agent("gamma", CLX_AGENT);
    let mut first = close.connect(&token);
    let mut second = close.connect(&token);
    let value = close.open(&mut first);
    assert_eq!(
        code(&close.exec(&mut stranger, confirm_body(A, &value))),
        "conflict"
    );
    assert_eq!(
        code(&close.exec(&mut second, confirm_body(A, &value))),
        "conflict"
    );
    assert_eq!(code(&close.exec(&mut stranger, cancel_body())), "conflict");
    assert_eq!(code(&close.exec(&mut stranger, open_body(A))), "conflict");
    assert_eq!(close.phase(), "confirming");
    assert_eq!(close.posts(), 0);
    let answer = close.exec(&mut first, confirm_body(A, &value));
    assert_eq!(answer["ok"]["verdict"], "done", "{answer}");
    assert_eq!(close.posts(), 1);

    // Its result is its own.
    assert_eq!(code(&close.exec(&mut stranger, dismiss_body())), "conflict");
    assert_eq!(close.exec(&mut first, dismiss_body())["ok"], json!({}));
    assert_eq!(close.posts(), 1);
}

#[test]
fn without_the_option_no_agent_confirms() {
    let mut close = Close::with(false, ControlLimits::default(), vec2(1440.0, 900.0));
    let mut agent = close.agent("alpha", CLX_AGENT);
    let id = close.send(&mut agent, "read", "client:/", json!({}));
    let root = close.answer(&agent, id);
    assert!(root.to_string().contains("\"open\""), "{root}");
    assert!(!root.to_string().contains("\"confirm\""), "{root}");
    let value = close.open(&mut agent);
    let answer = close.exec(&mut agent, confirm_body(A, &value));
    assert_eq!(code(&answer), "forbidden", "{answer}");
    assert_eq!(close.read(&mut agent)["control_clx"], false);
    assert_eq!(close.phase(), "idle");
    assert_eq!(close.posts(), 0);
}

#[test]
fn each_right_of_the_panic_close_is_its_own() {
    let mut close = Close::new();
    let mut reader = close.agent("reader", &[("clx", "r--")]);
    assert_eq!(close.read(&mut reader)["phase"], "idle");
    for body in [
        open_body(A),
        confirm_body(A, "00000000000000000000000000000000"),
        cancel_body(),
        dismiss_body(),
    ] {
        assert_eq!(code(&close.exec(&mut reader, body)), "forbidden");
    }
    let mut writer = close.agent("writer", &[("clx", "-w-")]);
    let id = close.send(&mut writer, "read", CLX, json!({}));
    assert_eq!(code(&close.answer(&writer, id)), "forbidden");
    let value = close.open(&mut writer);
    assert_eq!(
        code(&close.exec(&mut writer, confirm_body(A, &value))),
        "forbidden"
    );
    assert_eq!(code(&close.exec(&mut writer, cancel_body())), "conflict");
    let id = close.send(&mut reader, "read", "client:/", json!({}));
    let root = close.answer(&reader, id);
    assert!(!root.to_string().contains("\"exec\""), "{root}");
    assert_eq!(close.posts(), 0);
}

#[test]
fn a_person_takes_the_place_of_an_agent() {
    // While the agent's confirmation is on the screen.
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    close.wait_label("Cancel");
    assert!(close.button_enabled("Panic close SIM-001"));
    close.click("Panic close SIM-001");
    close.until("the person's confirmation", |c| {
        c.window.query_by_label("Cancel").is_some() && !c.shows("Opened by the agent")
    });
    assert_eq!(close.read(&mut agent)["author"], "user");
    assert_eq!(close.read(&mut agent)["closes_ns"], Value::Null);
    for body in [confirm_body(A, &value), cancel_body(), open_body(A)] {
        assert_eq!(code(&close.exec(&mut agent, body)), "conflict");
    }
    close.settle();
    assert_eq!(close.posts(), 0);
    close.click("Close everything");
    close.until("the result", |c| c.shows("Panic close of SIM-001: Done"));
    assert_eq!(close.posts(), 1);
    let read = close.read(&mut agent);
    assert_eq!(read["results"][0]["author"], "user");
    assert_eq!(code(&close.exec(&mut agent, dismiss_body())), "conflict");

    // While the agent's settings are being read: its `open` is answered `conflict`.
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let release = close.gateway.hold_settings();
    let open = close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("reading");
    close.pump();
    assert!(close.button_enabled("Panic close SIM-001"));
    close.click("Panic close SIM-001");
    let answer = close.answer(&agent, open);
    assert_eq!(code(&answer), "conflict", "{answer}");
    assert_eq!(
        close.recorded("clx_open"),
        [
            line_of("dispatched", "alpha", "dispatched"),
            line_of("outcome", "alpha", "conflict")
        ]
    );
    close.wait_label("Cancel");
    let _ = release.send(());
    close.settle();
    assert!(!close.shows("Opened by the agent"));
    assert_eq!(close.posts(), 0);

    // With settings that ask for none, the person's click sends at once, as always.
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    close.wait_label("Cancel");
    close.gateway.settings("off", "full");
    close.click("Panic close SIM-001");
    close.until("the POST", |c| c.posts() == 1);
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );
    close.settle();
    assert_eq!(close.posts(), 1);
}

#[test]
fn a_person_confirms_or_cancels_what_an_agent_opened() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    close.wait_label("Cancel");
    close.click("Cancel");
    assert_eq!(close.phase(), "idle");
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );
    assert_eq!(close.posts(), 0);

    let value = close.open(&mut agent);
    close.wait_label("Cancel");
    close.click("Close everything");
    close.until("the result", |c| c.shows("Panic close of SIM-001: Done"));
    assert_eq!(close.posts(), 1);
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );
    // It is the result of what the agent opened.
    assert_eq!(
        close.read(&mut agent)["results"][0]["author"],
        "agent:alpha"
    );
    assert_eq!(close.exec(&mut agent, dismiss_body())["ok"], json!({}));
    assert_eq!(close.posts(), 1);
}

#[test]
fn an_agent_takes_nothing_from_a_person() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    close.click("Panic close SIM-001");
    close.wait_label("Cancel");
    for body in [
        open_body(A),
        cancel_body(),
        confirm_body(A, "00000000000000000000000000000000"),
        dismiss_body(),
    ] {
        assert_eq!(code(&close.exec(&mut agent, body)), "conflict");
        assert_eq!(close.phase(), "confirming");
    }
    assert!(!close.shows("Opened by the agent"));
    assert_eq!(close.posts(), 0);
    let release = close.gateway.hold(report(json!({})));
    close.click("Close everything");
    close.until("the POST", |c| c.posts() == 1);
    assert_eq!(code(&close.exec(&mut agent, cancel_body())), "conflict");
    release.send(()).unwrap();
    close.until("the result", |c| c.shows("Panic close of SIM-001: Done"));
    assert_eq!(code(&close.exec(&mut agent, dismiss_body())), "conflict");
    assert_eq!(close.posts(), 1);
}

#[test]
fn a_confirmation_closes_by_itself() {
    let short = ControlLimits {
        clx_confirmation: Duration::from_millis(300),
        ..ControlLimits::default()
    };
    // After its time.
    let mut close = Close::with(true, short, vec2(1440.0, 900.0));
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    close.wait_phase("idle");
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );
    assert_eq!(close.posts(), 0);

    // When the account or the session changes, the right is lost or the settings are.
    let changes: [fn(&mut Close); 7] = [
        |c| {
            c.window
                .state_mut()
                .dispatch(Action::SelectAccount(B.to_owned()));
        },
        |c| {
            let state = c.window.state_mut().state_mut();
            let ConnectionState::Connected { server, .. } = state.connection.clone() else {
                panic!("connected");
            };
            state.connection = ConnectionState::Connected {
                server,
                user: "bob".to_owned(),
            };
        },
        |c| c.rights("alpha", ControlModule::Clx, "r-x"),
        |c| c.rights("alpha", ControlModule::Clx, "---"),
        |c| {
            c.dirs
                .settings()
                .remove_agent(&AgentName::parse("alpha").unwrap())
                .unwrap();
        },
        |c| fs::write(c.dirs.settings().path(), "not json").unwrap(),
        |c| fs::remove_file(c.dirs.settings().path()).unwrap(),
    ];
    for (i, change) in changes.into_iter().enumerate() {
        let mut close = Close::new();
        let mut agent = close.agent("alpha", CLX_AGENT);
        close.open(&mut agent);
        close.visible = false;
        change(&mut close);
        close.until(&format!("change {i}"), |c| c.phase() == "idle");
        assert_eq!(close.posts(), 0);
    }
}

#[test]
fn a_right_lost_or_a_connection_ended_while_reading_opens_nothing() {
    // The right is revoked while the settings are read.
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let release = close.gateway.hold_settings();
    let open = close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("reading");
    close.rights("alpha", ControlModule::Clx, "r--");
    let answer = close.answer(&agent, open);
    assert_eq!(code(&answer), "conflict", "{answer}");
    assert_eq!(close.phase(), "idle");
    let _ = release.send(());
    close.settle();
    assert_eq!(close.phase(), "idle");

    // The account changes while the settings are read.
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let _release = close.gateway.hold_settings();
    let open = close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("reading");
    close
        .window
        .state_mut()
        .dispatch(Action::SelectAccount(B.to_owned()));
    assert_eq!(code(&close.answer(&agent, open)), "conflict");
    assert_eq!(close.phase(), "idle");

    // The connection ends while the settings are read, and while the confirmation is up.
    for reading in [true, false] {
        let mut close = Close::new();
        let mut agent = close.agent("alpha", CLX_AGENT);
        let release = close.gateway.hold_settings();
        if !reading {
            release.send(()).unwrap();
        }
        close.send(&mut agent, "exec", CLX, open_body(A));
        close.wait_phase(if reading { "reading" } else { "confirming" });
        close.visible = false;
        agent.stream.shutdown(std::net::Shutdown::Both).unwrap();
        close.wait_phase("idle");
        assert_eq!(close.posts(), 0);
        assert_eq!(
            close.recorded("clx_open").last(),
            Some(&line_of(
                "outcome",
                "alpha",
                if reading { "unavailable" } else { "ok" }
            ))
        );
        drop(release);
    }
}

#[test]
fn settings_that_stop_being_valid_while_reading_are_said_in_the_record() {
    for missing in [false, true] {
        let mut close = Close::new();
        let mut agent = close.agent("alpha", CLX_AGENT);
        let release = close.gateway.hold_settings();
        close.send(&mut agent, "exec", CLX, open_body(A));
        close.wait_phase("reading");
        let settings = close.dirs.settings().path().to_owned();
        if missing {
            fs::remove_file(settings).unwrap();
        } else {
            fs::write(settings, "{").unwrap();
        }
        close.wait_phase("idle");
        let expected = if missing {
            "settings_missing"
        } else {
            "settings_invalid"
        };
        assert_eq!(
            close.recorded("clx_open").last(),
            Some(&line_of("outcome", "alpha", expected))
        );
        assert_eq!(close.posts(), 0);
        drop(release);
    }
}

#[test]
fn settings_that_are_never_answered_open_nothing() {
    let mut close = Close::with(
        true,
        ControlLimits {
            clx_opening: Duration::from_millis(200),
            ..ControlLimits::default()
        },
        vec2(1440.0, 900.0),
    );
    let mut agent = close.agent("alpha", CLX_AGENT);
    let release = close.gateway.hold_settings();
    let answer = close.exec(&mut agent, open_body(A));
    assert_eq!(code(&answer), "unavailable", "{answer}");
    assert_eq!(close.phase(), "idle");
    let _ = release.send(());
    close.settle();
    assert_eq!(close.phase(), "idle");
    assert_eq!(close.posts(), 0);
}

#[test]
fn a_panic_close_that_was_sent_goes_on_without_its_connection_or_right() {
    for way in 0..3 {
        let mut close = Close::new();
        let mut agent = close.agent("alpha", CLX_AGENT);
        let mut reader = close.agent("reader", &[("clx", "r--")]);
        let value = close.open(&mut agent);
        let release = close.gateway.hold(one_row_report());
        let confirm = close.send(&mut agent, "exec", CLX, confirm_body(A, &value));
        close.until("the POST", |c| c.posts() == 1);
        close.visible = false;
        match way {
            0 => agent.stream.shutdown(std::net::Shutdown::Both).unwrap(),
            1 => close.rights("alpha", ControlModule::Clx, "---"),
            _ => close
                .dirs
                .settings()
                .remove_agent(&AgentName::parse("alpha").unwrap())
                .unwrap(),
        }
        close.settle();
        assert_eq!(close.phase(), "running");
        release.send(()).unwrap();
        close.wait_phase("idle");
        if way == 1 {
            assert_eq!(close.answer(&agent, confirm)["ok"]["verdict"], "done");
        }
        assert_eq!(close.read(&mut reader)["results"][0]["verdict"], "done");
        assert_eq!(
            close.recorded("clx_confirm"),
            [
                line_of("dispatched", "alpha", "dispatched"),
                line_of("outcome", "alpha", "ok")
            ]
        );
        assert_eq!(close.posts(), 1);
    }
}

#[test]
fn what_the_record_cannot_say_is_not_sent_and_all_is_checked_again_after_it() {
    let limits = ControlLimits {
        record: Duration::from_millis(300),
        ..ControlLimits::default()
    };
    let mut close = Close::with(true, limits, vec2(1440.0, 900.0));
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    let held = close.hold_record();
    let answer = close.exec(&mut agent, confirm_body(A, &value));
    assert_eq!(code(&answer), "unavailable", "{answer}");
    drop(held);
    assert_eq!(close.posts(), 0);
    assert_eq!(close.phase(), "idle");
    // An `open` that cannot be recorded opens nothing either.
    let held = close.hold_record();
    assert_eq!(code(&close.exec(&mut agent, open_body(A))), "unavailable");
    drop(held);
    assert_eq!(close.phase(), "idle");

    // Between `dispatched` and the sending: the right, the option of the settings file, the time.
    let patient = |confirmation| ControlLimits {
        record: PATIENCE,
        clx_confirmation: confirmation,
        ..ControlLimits::default()
    };
    for (way, expected) in [
        (0, "forbidden"),
        (1, "forbidden"),
        (2, "conflict"),
        (3, "conflict"),
        (4, "settings_invalid"),
        (5, "settings_missing"),
        (6, "unavailable"),
    ] {
        let lifetime = Duration::from_millis(if way == 2 { 600 } else { 20_000 });
        let mut close = Close::with(true, patient(lifetime), vec2(1440.0, 900.0));
        let mut agent = close.agent("alpha", CLX_AGENT);
        let value = close.open(&mut agent);
        let held = close.hold_record();
        let settings = close.dirs.settings().path().to_owned();
        let stream = agent.stream.try_clone().unwrap();
        let meanwhile = thread::spawn(move || {
            let file = ControlSettingsFile::new(settings.clone());
            let name = AgentName::parse("alpha").unwrap();
            thread::sleep(Duration::from_millis(if way == 2 { 900 } else { 200 }));
            match way {
                0 => file
                    .set_module_rights(
                        &name,
                        ControlModule::Clx,
                        ControlRights::parse("rw-").unwrap(),
                    )
                    .unwrap(),
                1 => file.remove_agent(&name).unwrap(),
                // Without `w` the confirmation is closed, whatever `x` says.
                3 => file
                    .set_module_rights(
                        &name,
                        ControlModule::Clx,
                        ControlRights::parse("r-x").unwrap(),
                    )
                    .unwrap(),
                4 => fs::write(&settings, "{").unwrap(),
                5 => fs::remove_file(&settings).unwrap(),
                6 => stream.shutdown(std::net::Shutdown::Both).unwrap(),
                _ => {}
            }
            // The server has read the end of the connection before the record is let go.
            thread::sleep(Duration::from_millis(100));
            drop(held);
        });
        close.send(&mut agent, "exec", CLX, confirm_body(A, &value));
        close.visible = false;
        close.wait_phase("idle");
        meanwhile.join().unwrap();
        close.settle();
        assert_eq!(close.posts(), 0, "way {way}");
        assert_eq!(
            close.recorded("clx_confirm"),
            [
                line_of("dispatched", "alpha", "dispatched"),
                line_of("outcome", "alpha", expected)
            ],
            "way {way}"
        );
    }
}

#[test]
fn after_an_agent_selects_an_account_a_person_is_asked_to_confirm() {
    let mut close = Close::new();
    close.gateway.settings("off", "full");
    let mut agent = close.agent("alpha", CLX_AGENT);
    let choose = |close: &mut Close, agent: &mut Agent, account: &str| {
        let id = close.send(agent, "exec", SESSION, select(account));
        assert_eq!(close.answer(agent, id)["ok"], json!({}));
    };
    choose(&mut close, &mut agent, B);
    close.wait_button("Panic close SIM-002");

    // Cancelled by that confirmation: the next one sends at once.
    close.click("Panic close SIM-002");
    close.wait_label("Cancel");
    assert_eq!(close.posts(), 0);
    close.click("Cancel");
    close.click("Panic close SIM-002");
    close.until("the POST", |c| c.posts() == 1);
    close.wait_phase("idle");

    // Confirmed by it: the next one sends at once.
    choose(&mut close, &mut agent, A);
    close.wait_button("Panic close SIM-001");
    close.click("Panic close SIM-001");
    close.wait_label("Cancel");
    close.click("Close everything");
    close.until("the POST", |c| c.posts() == 2);
    close.wait_phase("idle");
    close.wait_button("Panic close SIM-001");
    close.click("Panic close SIM-001");
    close.until("the POST", |c| c.posts() == 3);
    close.wait_phase("idle");

    // What an agent does with an attempt of its own does not lift it, and neither does what a person does with an
    // agent's: after each, the person is still asked. An agent selects the account again before each, and a person's
    // Cancel of their own confirmation, which lifts it, closes the one of the check.
    let mut posts = 3;
    for way in [
        "an agent cancels its own",
        "an agent confirms its own",
        "a person confirms an agent's",
        "a person cancels an agent's",
    ] {
        choose(&mut close, &mut agent, A);
        let value = close.open(&mut agent);
        match way {
            "an agent cancels its own" => {
                close.exec(&mut agent, cancel_body());
            }
            "an agent confirms its own" => {
                let answer = close.exec(&mut agent, confirm_body(A, &value));
                assert_eq!(answer["ok"]["verdict"], "done", "{way}");
                posts += 1;
            }
            "a person confirms an agent's" => {
                close.wait_button("Close everything");
                close.click("Close everything");
                posts += 1;
            }
            _ => close.click("Cancel"),
        }
        close.until("the POST", |c| c.posts() == posts);
        close.wait_phase("idle");
        close.wait_button("Panic close SIM-001");
        close.click("Panic close SIM-001");
        close.wait_label("Cancel");
        assert_eq!(close.posts(), posts, "{way}");
        close.click("Cancel");
    }

    // A person's confirmation that is dropped without an answer, here because the session changed, leaves it on.
    choose(&mut close, &mut agent, B);
    close.wait_button("Panic close SIM-002");
    close.click("Panic close SIM-002");
    close.wait_label("Cancel");
    let server = close.gateway.url.clone();
    close.window.state_mut().dispatch(Action::SubmitConnect {
        server,
        token: "dev-alice".to_owned(),
    });
    close.wait_phase("idle");
    close.wait_button("Panic close SIM-002");
    close.click("Panic close SIM-002");
    close.wait_label("Cancel");
    assert_eq!(close.posts(), posts);
    assert_eq!(close.phase(), "confirming");
}

#[test]
fn the_panic_close_is_watched() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let mut watcher = close.agent("watcher", &[("clx", "r--")]);
    let watch = close.send(&mut watcher, "watch", CLX, json!({}));
    let first = close.answer(&watcher, watch)["event"].clone();
    assert_eq!(first["phase"], "idle");
    let next = |close: &mut Close, watcher: &Agent, phase: &str| loop {
        let event = close.line(watcher)["event"].clone();
        if event["phase"] == phase {
            return event;
        }
    };
    let value = close.open(&mut agent);
    let event = next(&mut close, &watcher, "confirming");
    assert!(event["closes_ns"].is_u64(), "{event}");
    assert_eq!(event["author"], "agent:alpha");
    close.gateway.answer(Answer::Reply(200, one_row_report()));
    close.exec(&mut agent, confirm_body(A, &value));
    let event = loop {
        let event = next(&mut close, &watcher, "idle");
        if event["results"][0].is_object() {
            break event;
        }
    };
    assert_eq!(event["results"][0]["verdict"], "done");
    // A person's dismiss is told too.
    close.wait_label("Dismiss result");
    close.click("Dismiss result");
    let event = next(&mut close, &watcher, "idle");
    assert_eq!(event["results"], json!([]));
}

#[test]
fn the_confirmation_value_is_only_in_the_answer_of_open() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let everything: &[(&str, &str)] = &[("clx", "rwx"), ("session", "r--"), ("workspace", "r--")];
    let mut watcher = close.agent("watcher", everything);
    let watch = close.send(&mut watcher, "watch", CLX, json!({}));
    let mut told = vec![close.answer(&watcher, watch).to_string()];
    let value = close.open(&mut agent);
    close.wait_label("Cancel");
    told.extend(close.screen());
    told.push(format!("{:?}", close.window.state().state()));
    for (op, path, body) in [
        ("read", CLX, json!({})),
        ("read", "client:/", json!({})),
        ("read", "client:/session", json!({})),
        ("read", "client:/window", json!({})),
        ("exec", CLX, open_body(A)),
        ("exec", CLX, cancel_body()),
    ] {
        let watcher_id = watcher.id;
        for who in [&mut agent, &mut watcher] {
            // The cancel of the owner would close what the other has still to ask about.
            if body == cancel_body() && who.id != watcher_id {
                continue;
            }
            let id = close.send(who, op, path, body.clone());
            loop {
                let line = close.line(who);
                told.push(line.to_string());
                if line["id"] == id {
                    break;
                }
            }
        }
    }
    let answer = close.exec(&mut watcher, confirm_body(A, &value));
    assert_eq!(code(&answer), "conflict", "{answer}");
    told.push(answer.to_string());
    let answer = close.exec(&mut agent, confirm_body(B, &value));
    assert_eq!(code(&answer), "conflict", "{answer}");
    told.push(answer.to_string());
    // The value given as part of a path: whole and with other text around it, in every kind of path.
    for text in &told {
        assert!(!text.contains(&value), "{text}");
    }
    let mut told = Vec::new();
    let value = close.open(&mut agent);
    let encoded = format!("%{:02x}{}", value.as_bytes()[0], &value[1..]);
    let mut paths = 0;
    for piece in [
        value.clone(),
        value.to_ascii_uppercase(),
        encoded.clone(),
        format!("pre-{value}-post"),
    ] {
        for path in [
            format!("client:/views/{piece}"),
            format!("workspaces:/alice/{piece}"),
            format!("workspaces:/{piece}/main"),
            format!("workspaces:/alice/main/views/{piece}"),
            format!("client:/screen/{piece}"),
            format!("client:/{piece}"),
            piece.clone(),
        ] {
            let id = close.send(&mut watcher, "read", &path, json!({}));
            loop {
                let line = close.line(&watcher);
                told.push(line.to_string());
                if line["id"] == id {
                    break;
                }
            }
            paths += 1;
        }
    }
    close.settle();
    while let Ok(Event::Line(_, line)) = close.events.try_recv() {
        told.push(line);
    }
    told.extend(close.lines.iter().filter_map(|(_, line)| line.clone()));
    let record = close.record();
    let refused = record
        .iter()
        .filter(|line| line["path"] == "<unknown>")
        .count();
    assert_eq!(refused, paths, "{record:?}");
    told.push(fs::read_to_string(close.dirs.record_path()).unwrap());
    for text in told {
        // Without its first digit, which the encoded form writes as `%XX`.
        assert!(!text.to_ascii_lowercase().contains(&value[1..]), "{text}");
    }
}

#[test]
fn a_person_wins_a_tie_with_the_confirm_of_an_agent() {
    for (gesture, frames, posts) in [
        ("Cancel", "one", 0),
        ("Cancel", "two", 0),
        ("Cancel", "accessibility", 0),
        ("Panic close SIM-001", "one", 0),
        ("Panic close SIM-001", "two", 0),
        ("Close everything", "one", 1),
        ("Close everything", "two", 1),
    ] {
        let way = format!("{gesture}, {frames}");
        let mut close = Close::new();
        let mut agent = close.agent("alpha", CLX_AGENT);
        let value = close.open(&mut agent);
        // The button that sends an agent's attempt takes no click at once.
        close.wait_button("Close everything");
        // The click is in the frame that finds the `confirm` queued: whole, or its release.
        if frames == "two" {
            close.pointer(gesture, &[true]);
        }
        let confirm = close.queue(&mut agent, "exec", confirm_body(A, &value));
        match frames {
            "one" => close.pointer(gesture, &[true, false]),
            "two" => close.pointer(gesture, &[false]),
            _ => {
                close.window.get_by_label(gesture).click_accesskit();
                close.window.step();
            }
        }
        let answer = close.answer(&agent, confirm);
        assert_eq!(code(&answer), "conflict", "{way}: {answer}");
        close.settle();
        assert_eq!(close.posts(), posts, "{way}");
        assert_eq!(
            close.recorded("clx_confirm"),
            [line_of("refusal", "alpha", "conflict")],
            "{way}"
        );
        let results = close.read(&mut agent)["results"].clone();
        match posts {
            0 => assert_eq!(results, json!([]), "{way}"),
            _ => assert_eq!(results[0]["author"], "agent:alpha", "{way}: {results}"),
        }
        assert_eq!(
            close.phase(),
            if gesture.starts_with("Panic") {
                "confirming"
            } else {
                "idle"
            },
            "{way}"
        );
    }
}

#[test]
fn a_person_who_keeps_typing_holds_a_confirm_back_one_frame_only() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    let confirm = close.queue(&mut agent, "exec", confirm_body(A, &value));
    let read = close.queue(&mut agent, "read", json!({}));
    close.key(egui::Key::A);
    assert_eq!(close.phase(), "confirming");
    // Neither the confirm nor what its connection asked after it was served.
    thread::sleep(Duration::from_millis(100));
    assert!(close.lines.is_empty(), "{:?}", close.lines);
    while let Ok(event) = close.events.try_recv() {
        assert!(matches!(event, Event::Wake), "something was answered");
    }
    close.key(egui::Key::A);
    let answer = close.answer(&agent, read);
    assert_eq!(answer["ok"]["phase"], "running", "{answer}");
    assert_eq!(close.answer(&agent, confirm)["ok"]["verdict"], "done");
    assert_eq!(close.posts(), 1);

    // The pointer that only moves holds nothing back.
    close.wait_phase("idle");
    let value = close.open(&mut agent);
    let confirm = close.queue(&mut agent, "exec", confirm_body(A, &value));
    close
        .window
        .input_mut()
        .events
        .push(egui::Event::PointerMoved(egui::pos2(5.0, 500.0)));
    close.window.step();
    assert_eq!(close.phase(), "running");
    assert_eq!(close.answer(&agent, confirm)["ok"]["verdict"], "done");
    assert_eq!(close.posts(), 2);
}

#[test]
fn the_button_that_sends_takes_nothing_while_an_agents_confirmation_appears() {
    const SEND: &str = "Close everything";
    // A click and an accessibility action in the first 500 ms, and a click whose press began in them. Each frame
    // here is 100 ms.
    let appearing = || {
        let mut close = Close::stepping(true, ControlLimits::default(), vec2(1440.0, 900.0), 0.1);
        let mut agent = close.agent("alpha", CLX_AGENT);
        close.send(&mut agent, "exec", CLX, open_body(A));
        close.wait_phase("confirming");
        // The first frame of a dialog only measures it.
        close.window.step();
        (close, agent)
    };
    for way in ["click", "accessibility", "early press"] {
        let (mut close, _agent) = appearing();
        assert!(!close.button_enabled(SEND), "{way}");
        match way {
            "click" => close.pointer(SEND, &[true, false]),
            "accessibility" => {
                close.window.get_by_label(SEND).click_accesskit();
                close.window.step();
            }
            _ => {
                close.pointer(SEND, &[true]);
                assert!(!close.button_enabled(SEND));
                for _ in 0..5 {
                    close.window.step();
                }
                assert!(close.button_enabled(SEND));
                close.pointer(SEND, &[false]);
            }
        }
        close.settle();
        assert_eq!(close.phase(), "confirming", "{way}");
        assert_eq!(close.posts(), 0, "{way}");
        close.wait_button(SEND);
        close.click(SEND);
        close.until("the POST", |c| c.posts() == 1);
    }

    // What is behind takes no click, and Cancel takes one at once.
    let (mut close, _agent) = appearing();
    close.pointer("Add symbol to watchlist", &[true, false]);
    close.window.step();
    assert!(close.window.state().state().symbol_search.is_none());
    assert_eq!(close.phase(), "confirming");
    close.pointer("Cancel", &[true, false]);
    assert_eq!(close.phase(), "idle");
    assert_eq!(close.posts(), 0);

    // A person's confirmation is as before: ready at once, with the focus on Cancel.
    let mut close = Close::new();
    close.click("Panic close SIM-001");
    close.wait_phase("confirming");
    close.window.step();
    assert!(close.button_enabled(SEND));
    close.key(egui::Key::Enter);
    assert_eq!(close.phase(), "idle");
    assert_eq!(close.posts(), 0);
}

#[test]
fn an_agents_confirmation_leaves_the_keyboard_where_the_person_has_it() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    close.click("Add symbol to watchlist");
    let query = |close: &mut Close| {
        close
            .window
            .state()
            .state()
            .symbol_search
            .as_ref()
            .map(|search| search.query.clone())
    };
    let types = |close: &mut Close, text: &str| {
        let events = &mut close.window.input_mut().events;
        events.push(egui::Event::Text(text.to_owned()));
        close.window.step();
    };
    close.window.step();
    types(&mut close, "eu");
    assert_eq!(query(&mut close).as_deref(), Some("eu"));

    close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("confirming");
    close.settle();
    types(&mut close, "r");
    assert_eq!(query(&mut close).as_deref(), Some("eur"));
    // Nor do the keys that press a button answer it.
    close.key(egui::Key::Enter);
    close.key(egui::Key::Space);
    close.settle();
    assert_eq!(close.phase(), "confirming");
    assert_eq!(close.posts(), 0);
    // The dialog is over the one the person was in.
    close.click("Cancel");
    assert_eq!(close.phase(), "idle");
    assert_eq!(query(&mut close).as_deref(), Some("eur"));
}

#[test]
fn a_hidden_window_opens_closes_and_sends() {
    let mut close = Close::with(
        true,
        ControlLimits {
            clx_confirmation: Duration::from_millis(400),
            ..ControlLimits::default()
        },
        vec2(1440.0, 900.0),
    );
    let mut agent = close.agent("alpha", CLX_AGENT);
    close.settle();
    close.visible = false;

    // The deadline asks for a frame by itself: only the frames that were asked for run, and no agent sends anything.
    close.open(&mut agent);
    while close.phase() != "idle" {
        match close
            .events
            .recv_timeout(PATIENCE)
            .expect("no frame was asked for")
        {
            Event::Wake => close.window.state_mut().run_logic(&close.hidden),
            Event::Line(id, line) => close.lines.push_back((id, Some(line))),
            Event::Closed(id) => close.lines.push_back((id, None)),
        }
    }

    // So does the reply of the Gateway.
    for _ in 0..3 {
        close.window.step();
    }
    let release = close.gateway.hold_settings();
    close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("reading");
    let (asked, repaint) = mpsc::channel();
    close.window.ctx.set_request_repaint_callback(move |info| {
        if info.delay.is_zero() {
            let _ = asked.send(());
        }
    });
    release.send(()).unwrap();
    repaint
        .recv_timeout(PATIENCE)
        .expect("the reply asked for no frame");
    let answer = close.line(&agent);
    let value = confirmation_of(&answer);
    let answer = close.exec(&mut agent, confirm_body(A, &value));
    assert_eq!(answer["ok"]["verdict"], "done", "{answer}");
    assert_eq!(close.posts(), 1);
}

#[test]
fn the_dialog_names_the_agent_at_the_minimum_width() {
    let mut close = Close::with(true, ControlLimits::default(), vec2(960.0, 600.0));
    let name = "an-agent-with-the-longest-name-0";
    assert_eq!(name.len(), 32);
    let mut agent = close.agent(name, CLX_AGENT);
    close.open(&mut agent);
    close.wait_label("Cancel");
    let label = format!("Opened by the agent {name}.");
    let rect = close.window.get_by_label(&label).rect();
    assert!(rect.left() >= 0.0 && rect.right() <= 960.0, "{rect:?}");
}

#[test]
fn a_resize_that_was_not_committed_is_kept_when_the_window_stops_being_drawn() {
    let mut rig = Rig::new();
    let ws_path = rig.app.state().workspace.path.clone();
    let chart_id = view_id_of(&rig.app, "chart");
    let watchlist_id = view_id_of(&rig.app, "watchlist");
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);
    let mut harness = window(rig.app);
    harness.run();

    let rect_of = |harness: &Harness<'static, TickBrewApp>, view: &str| {
        let tree = harness.state().tree();
        tree.tiles
            .iter()
            .find_map(|(&tid, tile)| match tile {
                egui_tiles::Tile::Pane(id) if id == view => tree.tiles.rect(tid),
                _ => None,
            })
            .unwrap()
    };
    let chart = rect_of(&harness, &chart_id);
    let watchlist = rect_of(&harness, &watchlist_id);
    let border = egui::pos2((chart.right() + watchlist.left()) * 0.5, chart.center().y);
    let before = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    harness.hover_at(border);
    harness.step();
    harness.drag_at(border);
    harness.step();
    harness.hover_at(egui::pos2(border.x - 60.0, border.y));
    harness.step();
    harness.step();
    let mut unresized = harness.state().state().workspace.clone();
    assert_eq!(
        harness.state().state().workspace.layout.windows[0].arrangement,
        before,
        "committed while the pointer is down"
    );

    // The window stops being drawn; an `apply` that rebuilds the tree comes.
    let hidden = egui::Context::default();
    harness.state_mut().run_logic(&hidden);
    let add = json!({"op": "add_view", "view": {"id": "chart-9", "kind": "chart"},
                     "window": "w-main", "path": [0, 0]});
    agent.send(1, "exec", &ws_path, json!({"op": "apply", "ops": [add]}));
    while harness.state().control_queued() != 1 {
        match rig.events.recv_timeout(PATIENCE).expect("not queued") {
            Event::Line(id, line) => rig.lines.push_back((id, Some(line))),
            Event::Closed(id) => rig.lines.push_back((id, None)),
            Event::Wake => {}
        }
    }
    harness.state_mut().run_logic(&hidden);
    let answer = loop {
        if let Event::Line(_, line) = rig.events.recv_timeout(PATIENCE).expect("nothing happened") {
            break serde_json::from_str::<Value>(&line).unwrap();
        }
    };
    assert!(answer.get("ok").is_some(), "{answer}");
    let after = harness.state().state().workspace.layout.windows[0]
        .arrangement
        .clone();
    // The view added to the tree without the resize would have the old sizes.
    unresized
        .apply(&[serde_json::from_value(add).unwrap()])
        .unwrap();
    assert_ne!(
        after, unresized.layout.windows[0].arrangement,
        "the resize was lost"
    );
}

#[test]
fn what_an_apply_adds_is_read_in_the_same_frame() {
    let mut rig = Rig::new();
    populate_sim1_live_data(&mut rig.app, 40);
    // Bars of the instrument the chart is bound to later.
    let eur = format!("{CANON_ACC_1}/instruments/cfd/EURUSD");
    let gbp = format!("{CANON_ACC_1}/instruments/cfd/GBPUSD");
    let mut bars = rig.app.state().live_data.bars[&eur].clone();
    bars.bars = Arc::new(bars.bars[..30].to_vec());
    rig.app.state_mut().live_data.bars.insert(gbp.clone(), bars);
    let ws_path = rig.app.state().workspace.path.clone();
    let tok = rig.dirs.agent("all", ALL_RIGHTS);
    let mut agent = rig.hello(&tok);
    rig.wait_agents(1);
    agent.send(
        1,
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [
            {"op": "add_view", "view": {"id": "chart-9", "kind": "chart", "link_group": "A"}, "window": "w-main", "path": [0, 0]}
        ]}),
    );
    let path = "client:/views/chart-9";
    agent.send(2, "read", path, json!({}));
    agent.send(3, "exec", path, json!({"op": "follow_latest"}));
    // A binding changes what the chart shows.
    agent.send(
        4,
        "exec",
        &ws_path,
        json!({"op": "apply", "ops": [{"op": "bind", "group": "A", "instrument": gbp}]}),
    );
    agent.send(5, "read", path, json!({}));
    agent.send(6, "exec", path, json!({"op": "follow_latest"}));
    rig.wait_queued(6);
    rig.app.run_logic(&rig.ctx);
    let answers: Vec<Value> = (0..6).map(|_| rig.line(&agent)).collect();
    assert!(answers[0].get("ok").is_some(), "{}", answers[0]);
    assert_eq!(
        answers[1]["ok"]["bars"].as_array().map(Vec::len),
        Some(40),
        "{}",
        answers[1]
    );
    assert_eq!(answers[2]["ok"], json!({}), "{}", answers[2]);
    assert!(answers[3].get("ok").is_some(), "{}", answers[3]);
    assert_eq!(
        answers[4]["ok"]["bars"].as_array().map(Vec::len),
        Some(30),
        "{}",
        answers[4]
    );
    assert_eq!(answers[5]["ok"], json!({}), "{}", answers[5]);
}

#[test]
fn an_agent_cancels_while_reading_and_dismisses_only_the_result_that_is_shown() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let release = close.gateway.hold_settings();
    let open = close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("reading");
    assert_eq!(close.read(&mut agent)["phase"], "reading");
    let cancel = close.send(&mut agent, "exec", CLX, cancel_body());
    let answers: Vec<Value> = (0..2).map(|_| close.line(&agent)).collect();
    let of = |id: u64| answers.iter().find(|a| a["id"] == id).unwrap();
    assert_eq!(of(cancel)["ok"], json!({}));
    assert_eq!(code(of(open)), "conflict");
    let _ = release.send(());
    close.settle();
    assert_eq!(close.phase(), "idle");
    assert_eq!(close.posts(), 0);

    // The agent's result is under the one of a person's panic close of the other account.
    let value = close.open(&mut agent);
    close.exec(&mut agent, confirm_body(A, &value));
    close
        .window
        .state_mut()
        .dispatch(Action::SelectAccount(B.to_owned()));
    close.wait_button("Panic close SIM-002");
    close.click("Panic close SIM-002");
    close.wait_label("Cancel");
    close.click("Close everything");
    close.until("the second result", |c| {
        c.shows("Panic close of SIM-002: Done")
    });
    let results = close.read(&mut agent)["results"].clone();
    assert_eq!(results[0]["shown"], false);
    assert_eq!(results[1]["shown"], true);
    assert_eq!(results[1]["author"], "user");
    assert_eq!(code(&close.exec(&mut agent, dismiss_body())), "conflict");
    close.click("Dismiss result");
    assert_eq!(close.exec(&mut agent, dismiss_body())["ok"], json!({}));
    assert_eq!(close.read(&mut agent)["results"], json!([]));
    assert_eq!(close.posts(), 2);
}

// The screen (`client:/screen/...`). The window is drawn on a context without a renderer, so the pictures it asks for
// are answered here with a known image, as `eframe` answers them after it painted a frame.

const FRAME: &str = "client:/screen/frame";
const TREE: &str = "client:/screen/tree";
const ALL_READS: &[(&str, &str)] = &[
    ("workspace", "r--"),
    ("chart", "r--"),
    ("watchlist", "r--"),
    ("positions", "r--"),
    ("orders", "r--"),
    ("account", "r--"),
    ("clx", "r--"),
    ("session", "r--"),
    ("screen", "r--"),
];

struct Screen {
    rig: Rig,
    input: egui::RawInput,
    /// Asked for and not answered yet.
    asked: Vec<egui::ScreenshotCallback>,
    /// How many were asked for.
    captures: usize,
    /// Whether the last frame made an accessibility tree for the system.
    tree_in_output: bool,
}

impl Screen {
    fn new() -> Self {
        Self::with_limits(ControlLimits::default())
    }

    fn with_limits(limits: ControlLimits) -> Self {
        let input = egui::RawInput {
            screen_rect: Some(egui::Rect::from_min_size(
                egui::Pos2::ZERO,
                vec2(960.0, 600.0),
            )),
            ..Default::default()
        };
        let mut screen = Self {
            rig: Rig::with_limits(limits),
            input,
            asked: Vec::new(),
            captures: 0,
            tree_in_output: false,
        };
        screen.draw();
        screen
    }

    /// One whole frame.
    fn draw(&mut self) {
        self.draw_with(|_| {}, |_| {});
    }

    /// One whole frame, with what runs in each of its passes before and after the window.
    fn draw_with(&mut self, before: impl Fn(&egui::Context), after: impl Fn(&mut egui::Ui)) {
        let app = &mut self.rig.app;
        let mut output = self.rig.ctx.run_ui(self.input.clone(), |ui| {
            before(ui.ctx());
            app.render_ui(ui);
            after(ui);
        });
        self.tree_in_output = output.platform_output.accesskit_update.is_some();
        for viewport in output.viewport_output.values_mut() {
            for command in viewport.commands.drain(..) {
                if let egui::ViewportCommand::Screenshot(callback) = command {
                    self.asked.push(callback);
                    self.captures += 1;
                }
            }
        }
        output.drop_without_applying_deltas();
    }

    /// The pictures asked for are painted.
    fn paint(&mut self, image: &Arc<egui::ColorImage>) {
        for callback in self.asked.drain(..) {
            callback.complete(Arc::clone(image));
        }
    }

    fn agent(&mut self, name: &str, rights: &[(&str, &str)]) -> Agent {
        let token = self.rig.dirs.agent(name, rights);
        let mut agent = self.rig.connect();
        agent.send_raw(&json!({"hello": 1, "token": token}).to_string());
        self.send(&mut agent, 1000, "client:/");
        self.line(&agent);
        agent
    }

    /// Sends a read and runs frames until the window has taken it.
    fn send(&mut self, agent: &mut Agent, id: u64, path: &str) {
        self.queue(agent, id, "read", path, json!({}));
        self.draw();
    }

    /// Sends a request and waits for it to be in the queue.
    fn queue(&mut self, agent: &mut Agent, id: u64, op: &str, path: &str, body: Value) {
        let before = self.rig.app.control_queued();
        agent.send(id, op, path, body);
        let deadline = Instant::now() + PATIENCE;
        while self.rig.app.control_queued() == before {
            assert!(Instant::now() < deadline, "nothing was queued");
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// What has arrived for `agent`, without a frame.
    fn arrived(&mut self, agent: &Agent) -> Option<Value> {
        while let Ok(event) = self.rig.events.try_recv() {
            match event {
                Event::Wake => {}
                Event::Line(id, line) => self.rig.lines.push_back((id, Some(line))),
                Event::Closed(id) => self.rig.lines.push_back((id, None)),
            }
        }
        let i = self.rig.lines.iter().position(|(id, _)| *id == agent.id)?;
        let (_, line) = self.rig.lines.remove(i).unwrap();
        line.map(|line| serde_json::from_str(&line).unwrap())
    }

    /// The next line of `agent`, while frames are drawn and no picture is painted.
    fn line(&mut self, agent: &Agent) -> Value {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(line) = self.arrived(agent) {
                return line;
            }
            assert!(Instant::now() < deadline, "the agent received nothing");
            self.draw();
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// The next line of `agent` while the window is hidden: only its logic runs.
    fn hidden_line(&mut self, agent: &Agent) -> Value {
        let deadline = Instant::now() + PATIENCE;
        loop {
            if let Some(line) = self.arrived(agent) {
                return line;
            }
            assert!(Instant::now() < deadline, "the agent received nothing");
            self.rig.app.run_logic(&self.rig.ctx);
            thread::sleep(Duration::from_millis(2));
        }
    }

    /// A frame request answered with `image`.
    fn picture(&mut self, agent: &mut Agent, id: u64, image: &Arc<egui::ColorImage>) -> Value {
        self.send(agent, id, FRAME);
        self.draw();
        self.paint(image);
        self.line(agent)
    }

    fn form(&mut self, open: bool) {
        self.rig.app.state_mut().show_connect_form = open;
    }

    /// The lines of the record of the screen: `(event, agent, path, result)`.
    fn recorded(&self) -> Vec<(String, String, String, String)> {
        let text = |v: &Value| v.as_str().unwrap_or_default().to_owned();
        self.rig
            .record()
            .iter()
            .filter(|line| text(&line["path"]).starts_with("client:/screen/"))
            .map(|line| {
                (
                    text(&line["event"]),
                    text(&line["agent"]),
                    text(&line["path"]),
                    text(&line["result"]),
                )
            })
            .collect()
    }
}

fn pixels(width: usize, height: usize) -> Arc<egui::ColorImage> {
    let pixels = (0..width * height)
        .map(|i| {
            // Noise, so that a large one is still large as a PNG.
            let n = (i as u32)
                .wrapping_mul(2_654_435_761)
                .rotate_left(13)
                .wrapping_mul(40_503);
            let [r, g, b, _] = n.to_le_bytes();
            egui::Color32::from_rgb(r, g, b)
        })
        .collect();
    Arc::new(egui::ColorImage::new([width, height], pixels))
}

fn decode_base64(text: &str) -> Vec<u8> {
    const ALPHABET: &str = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let (mut group, mut bits, mut bytes) = (0u32, 0, Vec::new());
    for c in text.trim_end_matches('=').chars() {
        group = (group << 6 | ALPHABET.find(c).expect("base64") as u32) & 0xffff;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push((group >> bits) as u8);
        }
    }
    bytes
}

/// The answer holds exactly `image`.
fn assert_picture(answer: &Value, image: &egui::ColorImage) {
    let ok = answer["ok"]
        .as_object()
        .unwrap_or_else(|| panic!("{answer:.200}"));
    let mut keys: Vec<&str> = ok.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        ["height", "pixels_per_point", "png", "taken_ns", "width"]
    );
    assert_eq!(ok["width"], image.size[0]);
    assert_eq!(ok["height"], image.size[1]);
    assert_eq!(ok["pixels_per_point"], 1.0);
    assert!(ok["taken_ns"].as_u64().unwrap() > 1_700_000_000_000_000_000);
    let bytes = decode_base64(ok["png"].as_str().unwrap());
    let mut reader = png::Decoder::new(std::io::Cursor::new(bytes))
        .read_info()
        .unwrap();
    let mut decoded = vec![0; reader.output_buffer_size().unwrap()];
    let info = reader.next_frame(&mut decoded).unwrap();
    assert_eq!(
        (info.color_type, info.bit_depth),
        (png::ColorType::Rgba, png::BitDepth::Eight)
    );
    let expected: Vec<u8> = image.pixels.iter().flat_map(|p| p.to_array()).collect();
    assert_eq!(&decoded[..info.buffer_size()], &expected[..]);
}

fn lines_of(
    event: &str,
    agent: &str,
    path: &str,
    result: &str,
) -> (String, String, String, String) {
    (
        event.to_owned(),
        agent.to_owned(),
        path.to_owned(),
        result.to_owned(),
    )
}

/// Every text of a tree answer, and its nodes by id; checks the form of the answer on the way.
fn tree_of(answer: &Value) -> (Vec<String>, std::collections::HashMap<String, Value>) {
    let ok = answer["ok"]
        .as_object()
        .unwrap_or_else(|| panic!("{answer}"));
    let mut keys: Vec<&str> = ok.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["focus", "nodes", "root", "taken_ns"]);
    assert!(ok["taken_ns"].as_u64().unwrap() > 1_700_000_000_000_000_000);
    let mut texts = Vec::new();
    let mut nodes = std::collections::HashMap::new();
    for node in ok["nodes"].as_array().unwrap() {
        let mut keys: Vec<&str> = node
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["bounds", "children", "id", "name", "role", "state", "value"]
        );
        let mut state: Vec<&str> = node["state"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        state.sort_unstable();
        assert_eq!(state, ["disabled", "expanded", "selected", "toggled"]);
        for key in ["name", "value"] {
            if let Some(text) = node[key].as_str() {
                texts.push(text.to_owned());
            }
        }
        let id = node["id"].as_str().unwrap().to_owned();
        assert!(nodes.insert(id, node.clone()).is_none(), "an id twice");
    }
    let root = ok["root"].as_str().unwrap();
    assert_eq!(nodes[root]["role"], "window");
    assert!(nodes.contains_key(ok["focus"].as_str().unwrap()));
    // Every node is the child of exactly one, but the root.
    let mut children: Vec<&str> = nodes
        .values()
        .flat_map(|node| node["children"].as_array().unwrap())
        .map(|id| id.as_str().unwrap())
        .collect();
    children.sort_unstable();
    let mut others: Vec<&str> = nodes
        .keys()
        .map(String::as_str)
        .filter(|id| *id != root)
        .collect();
    others.sort_unstable();
    assert_eq!(children, others);
    (texts, nodes)
}

fn named<'a>(nodes: &'a std::collections::HashMap<String, Value>, name: &str) -> &'a Value {
    nodes
        .values()
        .find(|node| node["name"] == name)
        .unwrap_or_else(|| panic!("no node {name}"))
}

#[test]
fn a_frame_is_the_picture_of_the_window_without_the_limit_of_a_line() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    let listed = screen_paths(&mut screen, &mut agent, 1001);
    assert_eq!(listed, [TREE, FRAME]);
    assert!(screen.asked.is_empty(), "nothing is captured unasked");

    let image = pixels(1024, 768);
    let answer = screen.picture(&mut agent, 1, &image);
    assert!(answer["ok"]["png"].as_str().unwrap().len() > 1024 * 1024);
    assert_eq!(answer["id"], 1);
    assert_picture(&answer, &image);
    assert_eq!(screen.captures, 1);
    for _ in 0..5 {
        screen.draw();
    }
    assert_eq!(screen.captures, 1);
    assert_eq!(
        screen.recorded(),
        [lines_of("outcome", "seer", FRAME, "ok")]
    );
    let record = fs::read_to_string(screen.rig.dirs.record_path()).unwrap();
    assert!(!record.contains("png") && record.len() < 4096, "{record}");
}

/// The paths of the screen that `client:/` lists.
fn screen_paths(screen: &mut Screen, agent: &mut Agent, id: u64) -> Vec<String> {
    screen.send(agent, id, "client:/");
    let answer = screen.line(agent);
    let mut paths: Vec<String> = answer["ok"]["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|op| op["path"].as_str().unwrap().starts_with("client:/screen"))
        .map(|op| {
            assert_eq!(op["op"], "read");
            op["path"].as_str().unwrap().to_owned()
        })
        .collect();
    paths.sort_by_key(|path| path.ends_with("frame"));
    paths
}

#[test]
fn the_screen_needs_the_read_right_of_every_module() {
    let mut screen = Screen::new();
    for (n, (missing, _)) in ALL_READS.iter().enumerate() {
        let rights: Vec<(&str, &str)> = ALL_READS
            .iter()
            .map(|&(module, _)| (module, if module == *missing { "-wx" } else { "rwx" }))
            .collect();
        let name = format!("agent-{n}");
        let mut agent = screen.agent(&name, &rights);
        assert_eq!(
            screen_paths(&mut screen, &mut agent, 1),
            Vec::<String>::new()
        );
        for (id, path) in [(2, FRAME), (3, TREE)] {
            screen.send(&mut agent, id, path);
            let answer = screen.line(&agent);
            assert_eq!(
                code(&answer),
                "forbidden",
                "{missing} {path}: {answer:.200}"
            );
        }
        drop(agent.stream.shutdown(std::net::Shutdown::Both));
        screen.rig.wait_agents(0);
        screen.draw();
    }
    assert_eq!(screen.captures, 0);
    assert!(!screen.tree_in_output);
    let recorded = screen.recorded();
    assert_eq!(recorded.len(), 2 * ALL_READS.len());
    assert!(
        recorded
            .iter()
            .all(|line| line.0 == "refusal" && line.3 == "forbidden")
    );
}

#[test]
fn the_screen_is_only_read_and_takes_no_body() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_RIGHTS);
    for (id, op, body, expected) in [
        (1, "watch", json!({}), "forbidden"),
        (2, "exec", json!({"op": "read"}), "forbidden"),
        (3, "read", json!({"scale": 2}), "invalid"),
    ] {
        for (n, path) in [FRAME, TREE].into_iter().enumerate() {
            screen.queue(&mut agent, id * 10 + n as u64, op, path, body.clone());
            let answer = screen.line(&agent);
            assert_eq!(code(&answer), expected, "{op} {path}: {answer}");
        }
    }
    assert_eq!(screen.captures, 0);
}

#[test]
fn a_right_lost_before_the_answer_drops_the_picture() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    for (id, path) in [(1, FRAME), (2, TREE)] {
        screen.send(&mut agent, id, path);
        screen
            .rig
            .dirs
            .settings()
            .set_module_rights(
                &AgentName::parse("seer").unwrap(),
                ControlModule::Chart,
                ControlRights::NONE,
            )
            .unwrap();
        if path == FRAME {
            screen.draw();
            screen.paint(&pixels(4, 3));
        }
        let answer = screen.line(&agent);
        assert_eq!(code(&answer), "forbidden", "{answer:.200}");
        assert!(answer.get("ok").is_none());
        screen
            .rig
            .dirs
            .settings()
            .set_module_rights(
                &AgentName::parse("seer").unwrap(),
                ControlModule::Chart,
                ControlRights::READ,
            )
            .unwrap();
    }
    assert_eq!(
        screen.recorded(),
        [
            lines_of("refusal", "seer", FRAME, "forbidden"),
            lines_of("refusal", "seer", TREE, "forbidden"),
        ]
    );
}

#[test]
fn what_changes_while_a_picture_is_encoded_refuses_it() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    // Large, so that it is not encoded within the frame that takes it.
    let image = pixels(1024, 768);
    for id in [1, 2] {
        screen.send(&mut agent, id, FRAME);
        screen.draw();
        screen.paint(&image);
        screen.draw();
        assert_eq!(screen.arrived(&agent), None);
        if id == 1 {
            screen.form(true);
        } else {
            screen
                .rig
                .dirs
                .settings()
                .set_module_rights(
                    &AgentName::parse("seer").unwrap(),
                    ControlModule::Screen,
                    ControlRights::NONE,
                )
                .unwrap();
        }
        let answer = screen.line(&agent);
        assert_eq!(code(&answer), "forbidden", "{answer:.200}");
        screen.form(false);
        screen.draw();
    }
}

#[test]
fn the_screen_is_forbidden_around_the_connect_form() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    let image = pixels(4, 3);

    // Open when asked.
    screen.form(true);
    screen.draw();
    for (id, path) in [(1, FRAME), (2, TREE)] {
        screen.send(&mut agent, id, path);
        assert_eq!(code(&screen.line(&agent)), "forbidden");
    }
    assert_eq!(screen.captures, 0);
    screen.form(false);
    screen.draw();

    // Opened between the request and the painting.
    screen.send(&mut agent, 3, FRAME);
    screen.form(true);
    screen.draw();
    screen.paint(&image);
    assert_eq!(code(&screen.line(&agent)), "forbidden");
    screen.form(false);
    screen.draw();

    // Closed, but the frame that was captured still drew it.
    screen.send(&mut agent, 4, FRAME);
    screen.form(true);
    screen.draw();
    screen.form(false);
    screen.paint(&image);
    assert_eq!(code(&screen.line(&agent)), "forbidden");

    // Opened after the picture was taken, before it is answered.
    screen.send(&mut agent, 5, FRAME);
    screen.draw();
    screen.paint(&image);
    screen.form(true);
    assert_eq!(code(&screen.line(&agent)), "forbidden");
    screen.form(false);
    screen.draw();

    // Closed again before the captured frame: nothing of it is in the picture.
    screen.send(&mut agent, 6, FRAME);
    screen.form(true);
    screen.form(false);
    screen.draw();
    screen.paint(&image);
    assert_picture(&screen.line(&agent), &image);
}

#[test]
fn the_token_is_in_no_tree_once_the_connect_form_closed() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    screen.form(true);
    screen.rig.app.state_mut().connect_token_input = "secret-gateway-token".to_owned();
    screen.draw();
    screen.draw();
    screen.form(false);
    screen.send(&mut agent, 1, TREE);
    let answer = screen.line(&agent);
    let (texts, _) = tree_of(&answer);
    assert!(!texts.is_empty());
    assert!(!answer.to_string().contains("secret-gateway-token"));
    assert!(!texts.iter().any(|text| text.contains("Connect to Gateway")));
}

#[test]
fn a_hidden_or_minimized_window_has_no_picture_and_has_one_again_when_shown() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    let image = pixels(4, 3);

    // Hidden: only the logic runs, and nothing is asked of the painting.
    for (id, path) in [(1, FRAME), (2, TREE)] {
        screen.queue(&mut agent, id, "read", path, json!({}));
        assert_eq!(code(&screen.hidden_line(&agent)), "unavailable");
    }
    assert_eq!(screen.captures, 0);

    // Hidden after the picture was asked for: it is withdrawn, and a late one is dropped.
    screen.draw();
    screen.send(&mut agent, 3, FRAME);
    assert_eq!(screen.captures, 1);
    assert_eq!(code(&screen.hidden_line(&agent)), "unavailable");
    screen.paint(&image);
    for _ in 0..5 {
        screen.draw();
    }
    assert_eq!(screen.arrived(&agent), None);

    // Shown again.
    let answer = screen.picture(&mut agent, 4, &image);
    assert_picture(&answer, &image);
    screen.send(&mut agent, 5, TREE);
    tree_of(&screen.line(&agent));

    // Minimized, as the system says it.
    let minimized = |screen: &mut Screen, minimized| {
        screen
            .input
            .viewports
            .get_mut(&egui::ViewportId::ROOT)
            .unwrap()
            .minimized = Some(minimized);
        screen.draw();
    };
    minimized(&mut screen, true);
    let captures = screen.captures;
    for (id, path) in [(6, FRAME), (7, TREE)] {
        screen.send(&mut agent, id, path);
        assert_eq!(code(&screen.line(&agent)), "unavailable");
    }
    assert_eq!(screen.captures, captures);
    minimized(&mut screen, false);
    assert_picture(&screen.picture(&mut agent, 8, &image), &image);
}

#[test]
fn a_picture_that_does_not_come_is_withdrawn() {
    let mut screen = Screen::with_limits(ControlLimits {
        frame: Duration::from_millis(100),
        ..ControlLimits::default()
    });
    let mut agent = screen.agent("seer", ALL_READS);
    let started = Instant::now();
    screen.send(&mut agent, 1, FRAME);
    assert_eq!(code(&screen.line(&agent)), "unavailable");
    assert!(started.elapsed() >= Duration::from_millis(100));
    assert_eq!(screen.captures, 1);
    screen.paint(&pixels(2, 2));
    for _ in 0..5 {
        screen.draw();
    }
    assert_eq!(screen.arrived(&agent), None);
    let image = pixels(4, 3);
    assert_picture(&screen.picture(&mut agent, 2, &image), &image);
    assert_eq!(screen.captures, 2);
    assert_eq!(
        screen.recorded(),
        [
            lines_of("refusal", "seer", FRAME, "unavailable"),
            lines_of("outcome", "seer", FRAME, "ok"),
        ]
    );
}

#[test]
fn agents_share_one_capture_and_a_connection_waits_for_one_picture() {
    let mut screen = Screen::new();
    let mut first = screen.agent("seer", ALL_READS);
    let mut second = screen.agent("other", ALL_READS);
    screen.queue(&mut first, 1, "read", FRAME, json!({}));
    screen.queue(&mut second, 1, "read", FRAME, json!({}));
    screen.draw();
    // A second one of the same connection, of either kind, while the first waits.
    for (id, path) in [(2, FRAME), (3, TREE)] {
        screen.send(&mut first, id, path);
        let answer = screen.line(&first);
        assert_eq!((&answer["id"], code(&answer)), (&json!(id), "rate_limited"));
    }
    assert_eq!(screen.captures, 1);
    let image = pixels(4, 3);
    screen.paint(&image);
    assert_picture(&screen.line(&first), &image);
    assert_picture(&screen.line(&second), &image);
    assert_eq!(screen.captures, 1);
    // Once it was sent, the next one is taken.
    assert_picture(&screen.picture(&mut first, 4, &image), &image);
}

#[test]
fn a_connection_that_ends_takes_its_picture_with_it() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    screen.send(&mut agent, 1, FRAME);
    drop(agent.stream.shutdown(std::net::Shutdown::Both));
    screen.rig.wait_agents(0);
    screen.draw();
    screen.paint(&pixels(4, 3));
    screen.draw();
    assert_eq!(
        screen.recorded(),
        [lines_of("refusal", "seer", FRAME, "unavailable")]
    );
    let mut agent = screen.agent("other", ALL_READS);
    let image = pixels(4, 3);
    assert_picture(&screen.picture(&mut agent, 1, &image), &image);
    assert_eq!(screen.captures, 2);
}

#[test]
fn accessibility_is_on_after_a_tree_only_if_it_was_before() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    assert!(!screen.tree_in_output);
    for id in [1, 2] {
        screen.queue(&mut agent, id, "read", TREE, json!({}));
        let (texts, _) = tree_of(&screen.line(&agent));
        assert!(texts.iter().any(|text| text == "Panic close SIM-001"));
        screen.draw();
        assert!(!screen.tree_in_output, "left on");
    }
    // A screen reader uses it.
    screen.rig.ctx.enable_accesskit();
    screen.draw();
    assert!(screen.tree_in_output);
    screen.send(&mut agent, 3, TREE);
    tree_of(&screen.line(&agent));
    screen.draw();
    assert!(screen.tree_in_output, "turned off under a screen reader");
}

/// Something else in the first pass of a frame asks for a second one.
fn discards_the_first_pass(ctx: &egui::Context) {
    if ctx.current_pass_index() == 0 {
        ctx.request_discard("the test");
    }
}

#[test]
fn a_screen_reader_that_starts_is_not_turned_off_after_a_frame_of_two_passes() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    // One before, so that what reads the tree is there from the first pass of a frame.
    screen.send(&mut agent, 1, TREE);
    tree_of(&screen.line(&agent));
    screen.draw();
    screen.queue(&mut agent, 2, "read", TREE, json!({}));
    // Taken in the first pass; the second one is the last of the frame.
    screen.draw_with(discards_the_first_pass, |_| {});
    // A screen reader starts before the next frame.
    screen.rig.ctx.enable_accesskit();
    tree_of(&screen.line(&agent));
    screen.draw();
    assert!(screen.tree_in_output, "turned off under a screen reader");
}

#[test]
fn a_tree_is_never_that_of_a_pass_that_is_not_shown() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    screen.rig.ctx.enable_accesskit();
    screen.draw();
    screen.queue(&mut agent, 1, "read", TREE, json!({}));
    screen.draw_with(discards_the_first_pass, |ui| {
        if ui.ctx().current_pass_index() == 1 {
            ui.label("shown pass");
        }
    });
    let (texts, _) = tree_of(&screen.line(&agent));
    assert!(texts.iter().any(|text| text == "shown pass"), "{texts:?}");
}

#[test]
fn a_tree_of_a_pass_that_drew_the_connect_form_is_forbidden() {
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    // Opened between the request and the pass, and closed before the answer or not.
    for (id, closed) in [(1, true), (2, false)] {
        screen.send(&mut agent, id, TREE);
        assert_eq!(screen.arrived(&agent), None);
        screen.form(true);
        screen.draw();
        if closed {
            screen.form(false);
        }
        let answer = screen.line(&agent);
        assert_eq!(code(&answer), "forbidden", "{answer:.200}");
        screen.form(false);
        screen.draw();
    }
}

#[test]
fn a_waiting_picture_goes_with_an_agent_that_is_no_longer_let_in() {
    for (case, result) in [
        ("removed", "forbidden"),
        ("token", "forbidden"),
        ("invalid", "settings_invalid"),
    ] {
        let mut screen = Screen::new();
        let mut agent = screen.agent("seer", ALL_READS);
        screen.send(&mut agent, 1, FRAME);
        let name = AgentName::parse("seer").unwrap();
        let settings = screen.rig.dirs.settings();
        match case {
            "removed" => settings.remove_agent(&name).unwrap(),
            "token" => {
                settings.remove_agent(&name).unwrap();
                screen.rig.dirs.agent("seer", ALL_READS);
            }
            _ => fs::write(settings.path(), "nothing").unwrap(),
        }
        screen.draw();
        screen.paint(&pixels(4, 3));
        for _ in 0..5 {
            screen.draw();
        }
        screen.rig.closed(&agent);
        assert_eq!(
            screen.recorded(),
            [lines_of("refusal", "seer", FRAME, result)],
            "{case}"
        );
    }
}

#[test]
fn accessibility_is_off_again_after_a_tree_is_withdrawn() {
    // Hidden.
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    screen.queue(&mut agent, 1, "read", TREE, json!({}));
    assert_eq!(code(&screen.hidden_line(&agent)), "unavailable");
    for _ in 0..3 {
        screen.draw();
        assert!(!screen.tree_in_output, "left on");
    }

    // No frame in time: withdrawn in the pass it was turned on for.
    let mut screen = Screen::with_limits(ControlLimits {
        frame: Duration::ZERO,
        ..ControlLimits::default()
    });
    let mut agent = screen.agent("seer", ALL_READS);
    screen.send(&mut agent, 1, TREE);
    assert_eq!(code(&screen.line(&agent)), "unavailable");
    for _ in 0..3 {
        screen.draw();
        assert!(!screen.tree_in_output, "left on");
    }

    // Its connection ends.
    let mut screen = Screen::new();
    let mut agent = screen.agent("seer", ALL_READS);
    screen.send(&mut agent, 1, TREE);
    drop(agent.stream.shutdown(std::net::Shutdown::Both));
    let deadline = Instant::now() + PATIENCE;
    while screen.rig.app.control_mark() != Some(ControlMark::Open { agents: 0 }) {
        assert!(Instant::now() < deadline, "not closed");
        thread::sleep(Duration::from_millis(1));
    }
    screen.draw();
    for _ in 0..3 {
        screen.draw();
        assert!(!screen.tree_in_output, "left on");
    }
}

#[test]
fn a_request_that_comes_after_the_capture_was_asked_shares_it() {
    let mut screen = Screen::new();
    let mut first = screen.agent("seer", ALL_READS);
    let mut second = screen.agent("other", ALL_READS);
    screen.send(&mut first, 1, FRAME);
    assert_eq!(screen.captures, 1);
    screen.send(&mut second, 1, FRAME);
    screen.draw();
    assert_eq!(screen.captures, 1);
    let image = pixels(4, 3);
    screen.paint(&image);
    assert_picture(&screen.line(&first), &image);
    assert_picture(&screen.line(&second), &image);
}

#[test]
fn a_tree_says_what_the_window_shows() {
    let mut rig = Rig::new();
    let token = rig.dirs.agent("seer", ALL_READS);
    let mut agent = rig.hello(&token);
    rig.ask(&mut agent, 1, "read", "client:/", json!({}));
    let events = std::mem::replace(&mut rig.events, mpsc::channel().1);
    let mut harness = window(rig.app);
    harness.run();
    agent.send(2, "read", TREE, json!({}));
    let deadline = Instant::now() + PATIENCE;
    let answer: Value = loop {
        assert!(Instant::now() < deadline, "no tree");
        harness.step();
        if let Ok(Event::Line(_, line)) = events.try_recv() {
            break serde_json::from_str(&line).unwrap();
        }
        thread::sleep(Duration::from_millis(2));
    };
    let (_, nodes) = tree_of(&answer);
    let button = named(&nodes, "Panic close SIM-001");
    assert_eq!(button["role"], "button");
    assert_eq!(button["state"]["disabled"], false);
    let shown = harness.get_by_label("Panic close SIM-001").rect();
    let bounds = &button["bounds"];
    for (key, expected) in [
        ("x", shown.left()),
        ("y", shown.top()),
        ("width", shown.width()),
        ("height", shown.height()),
    ] {
        assert!(
            (bounds[key].as_f64().unwrap() - f64::from(expected)).abs() < 0.01,
            "{key}: {bounds} {shown:?}"
        );
    }
    named(&nodes, "Account selector");
    drop(rig.dirs);
}

#[test]
fn a_tree_has_the_dialog_of_the_panic_close() {
    let mut close = Close::new();
    let mut agent = close.agent("seer", ALL_READS);
    let id = close.send(&mut agent, "read", TREE, json!({}));
    let (before, _) = tree_of(&close.answer(&agent, id));
    assert!(!before.iter().any(|text| text == "Cancel"));
    close.click("Panic close SIM-001");
    close.wait_phase("confirming");
    close.settle();
    let id = close.send(&mut agent, "read", TREE, json!({}));
    let (texts, nodes) = tree_of(&close.answer(&agent, id));
    named(&nodes, "Cancel");
    let dialog: Vec<&String> = texts.iter().filter(|text| !before.contains(text)).collect();
    assert!(
        dialog.iter().any(|text| text.contains("Close everything")),
        "{dialog:?}"
    );
    assert_eq!(close.posts(), 0);
}

#[test]
fn a_confirm_without_x_closes_the_confirmation() {
    let mut close = Close::new();
    let mut agent = close.agent("writer", &[("clx", "-w-")]);
    let value = close.open(&mut agent);
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "forbidden"
    );
    close.wait_phase("idle");

    // Granting `x` afterwards does not bring it back: the same value sends nothing.
    close.rights("writer", ControlModule::Clx, "-wx");
    assert_eq!(
        code(&close.exec(&mut agent, confirm_body(A, &value))),
        "conflict"
    );
    close.settle();
    assert_eq!(close.phase(), "idle");
    assert_eq!(close.posts(), 0);
    assert_eq!(
        close.recorded("clx_confirm"),
        [
            line_of("refusal", "writer", "forbidden"),
            line_of("refusal", "writer", "conflict")
        ]
    );
}

#[test]
fn a_confirm_without_the_option_closes_the_confirmation() {
    let mut close = Close::with(false, ControlLimits::default(), vec2(1440.0, 900.0));
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    for _ in 0..2 {
        let answer = close.exec(&mut agent, confirm_body(A, &value));
        assert_eq!(code(&answer), "forbidden", "{answer}");
        assert_eq!(close.phase(), "idle");
    }
    close.settle();
    assert_eq!(close.posts(), 0);
}

#[test]
fn a_refused_confirm_closes_it_whatever_was_refused() {
    // A wrong value or account, from an agent that has `x` and from one that has not.
    for rights in ["rwx", "rw-"] {
        for (account, wrong) in [(A, true), (B, false)] {
            let mut close = Close::new();
            let mut agent = close.agent("alpha", &[("clx", rights)]);
            let value = close.open(&mut agent);
            let sent = if wrong { "0".repeat(32) } else { value.clone() };
            let answer = close.exec(&mut agent, confirm_body(account, &sent));
            let expected = if rights == "rwx" {
                "conflict"
            } else {
                "forbidden"
            };
            assert_eq!(code(&answer), expected, "{rights}: {answer}");
            assert_eq!(close.phase(), "idle", "{rights}");
            close.rights("alpha", ControlModule::Clx, "rwx");
            let answer = close.exec(&mut agent, confirm_body(A, &value));
            assert_eq!(code(&answer), "conflict", "{answer}");
            assert_eq!(close.posts(), 0);
        }
    }
}

#[test]
fn a_confirm_that_is_invalid_or_of_another_changes_nothing() {
    let mut close = Close::new();
    let token = close.dirs.agent("writer", &[("clx", "-w-")]);
    let mut agent = close.connect(&token);
    let mut second = close.connect(&token);
    let mut other = close.agent("other", &[("clx", "-w-")]);
    let value = close.open(&mut agent);

    // Without `x`, a body that is not that of a `confirm` changes nothing.
    for body in [
        json!({"op": "confirm", "account": A}),
        json!({"op": "confirm", "account": A, "confirmation": value, "more": 1}),
        json!({"op": "confirm", "account": A, "confirmation": 1}),
    ] {
        let answer = close.exec(&mut agent, body);
        assert_eq!(code(&answer), "forbidden", "{answer}");
        assert_eq!(close.phase(), "confirming");
    }
    // Neither does a `confirm` of another agent or connection.
    for agent in [&mut second, &mut other] {
        let answer = close.exec(agent, confirm_body(A, &value));
        assert_eq!(code(&answer), "forbidden", "{answer}");
        assert_eq!(close.phase(), "confirming");
    }
    // With `x`, an invalid body changes nothing either, and the first one still sends.
    close.rights("writer", ControlModule::Clx, "-wx");
    let answer = close.exec(&mut agent, json!({"op": "confirm", "account": A}));
    assert_eq!(code(&answer), "invalid", "{answer}");
    assert_eq!(close.phase(), "confirming");
    let answer = close.exec(&mut agent, confirm_body(A, &value));
    assert_eq!(answer["ok"]["verdict"], "done", "{answer}");
    assert_eq!(close.posts(), 1);

    // What a person opened is never touched.
    let mut close = Close::new();
    let mut agent = close.agent("writer", &[("clx", "-w-")]);
    close.click("Panic close SIM-001");
    close.wait_phase("confirming");
    let answer = close.exec(&mut agent, confirm_body(A, &"0".repeat(32)));
    assert_eq!(code(&answer), "forbidden", "{answer}");
    close.settle();
    assert_eq!(close.phase(), "confirming");
    assert_eq!(close.posts(), 0);
}

#[test]
fn the_confirmation_closes_when_its_agent_loses_x() {
    let mut close = Close::new();
    let mut agent = close.agent("alpha", CLX_AGENT);
    let value = close.open(&mut agent);
    close.rights("alpha", ControlModule::Clx, "rw-");
    close.wait_phase("idle");
    close.rights("alpha", ControlModule::Clx, "rwx");
    let answer = close.exec(&mut agent, confirm_body(A, &value));
    assert_eq!(code(&answer), "conflict", "{answer}");
    assert_eq!(close.posts(), 0);

    // While the settings are read, the `open` that waits is told.
    let release = close.gateway.hold_settings();
    let open = close.send(&mut agent, "exec", CLX, open_body(A));
    close.wait_phase("reading");
    close.rights("alpha", ControlModule::Clx, "rw-");
    let answer = close.answer(&agent, open);
    assert_eq!(code(&answer), "conflict", "{answer}");
    assert_eq!(close.phase(), "idle");
    drop(release);
}

#[test]
fn a_confirmation_opened_without_the_means_to_confirm_stays() {
    // Without `x` at the opening: an unrelated change, `x` granted, and `x` taken back.
    let mut close = Close::new();
    let mut agent = close.agent("writer", &[("clx", "-w-")]);
    close.open(&mut agent);
    for (module, bits) in [
        (ControlModule::Session, "r--"),
        (ControlModule::Clx, "-wx"),
        (ControlModule::Clx, "-w-"),
    ] {
        close.rights("writer", module, bits);
        close.settle();
        assert_eq!(close.phase(), "confirming", "{module:?} {bits}");
    }
    // Without `--control-clx`.
    let mut close = Close::with(false, ControlLimits::default(), vec2(1440.0, 900.0));
    let mut agent = close.agent("alpha", CLX_AGENT);
    close.open(&mut agent);
    close.rights("alpha", ControlModule::Clx, "rw-");
    close.settle();
    assert_eq!(close.phase(), "confirming");
    assert_eq!(close.posts(), 0);
}

/// What happens to the agent while its `exec` waits for the `dispatched` line.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Meanwhile {
    Revoked(ControlModule, &'static str),
    Removed,
    Disconnected,
}

/// Lets `held` go once `how` happened to the agent `name`, while the window waits for the record.
fn meanwhile(
    settings: PathBuf,
    name: &str,
    how: Meanwhile,
    stream: &UnixStream,
    held: fs::File,
) -> thread::JoinHandle<()> {
    let name = AgentName::parse(name).unwrap();
    let stream = stream.try_clone().unwrap();
    thread::spawn(move || {
        let file = ControlSettingsFile::new(settings);
        thread::sleep(Duration::from_millis(200));
        match how {
            Meanwhile::Revoked(module, bits) => file
                .set_module_rights(&name, module, ControlRights::parse(bits).unwrap())
                .unwrap(),
            Meanwhile::Removed => file.remove_agent(&name).unwrap(),
            Meanwhile::Disconnected => stream.shutdown(std::net::Shutdown::Both).unwrap(),
        }
        // The server has read the end of the connection before the record is let go.
        thread::sleep(Duration::from_millis(100));
        drop(held);
    })
}

#[test]
fn a_right_lost_while_the_record_is_waited_for_changes_nothing() {
    for apply in [false, true] {
        let module = if apply {
            // A right of the operations of the batch, not that of `apply` itself.
            ControlModule::Chart
        } else {
            ControlModule::Session
        };
        for how in [
            Meanwhile::Revoked(module, "r--"),
            Meanwhile::Removed,
            // A request that was taken and whose connection ended is applied once.
            Meanwhile::Disconnected,
        ] {
            let mut rig = Rig::with_limits(ControlLimits {
                record: PATIENCE,
                ..ControlLimits::default()
            });
            let token = rig.dirs.agent(
                "helper",
                &[("session", "rw-"), ("workspace", "rw-"), ("chart", "rw-")],
            );
            let mut agent = rig.hello(&token);
            rig.wait_agents(1);
            let (path, body, operation) = if apply {
                let id = view_id_of(&rig.app, "chart");
                (
                    rig.app.state().workspace.path.clone(),
                    json!({"op": "apply", "ops": [{"op": "set_view", "id": id,
                        "settings": {"bars": {"type": "time", "size": "15m"}}}]}),
                    "apply",
                )
            } else {
                (SESSION.to_owned(), select(SIM_2), "select_account")
            };
            let before = rig.app.state().workspace.clone();
            rig.record();
            let held = rig.hold_record();
            agent.send(1, "exec", &path, body);
            rig.wait_queued(1);
            let settings = rig.dirs.settings().path().to_owned();
            let other = meanwhile(settings, "helper", how, &agent.stream, held);
            rig.app.run_logic(&rig.ctx);
            other.join().unwrap();

            let expected = match how {
                Meanwhile::Revoked(..) => {
                    let answer = rig.line(&agent);
                    assert_eq!(code(&answer), "forbidden", "{operation}: {answer}");
                    "forbidden"
                }
                Meanwhile::Removed => {
                    rig.closed(&agent);
                    "forbidden"
                }
                Meanwhile::Disconnected => "ok",
            };
            let changed = how == Meanwhile::Disconnected;
            if apply {
                assert_eq!(
                    rig.app.state().workspace != before,
                    changed,
                    "{operation} {how:?}"
                );
            } else {
                assert_eq!(
                    rig.selected(),
                    Some(if changed { SIM_2 } else { SIM_1 }),
                    "{how:?}"
                );
                assert_eq!(rig.app.state().agent_selected_account(), changed);
            }
            let lines: Vec<(Value, Value)> = rig
                .record()
                .iter()
                .filter(|line| line["operation"] == operation)
                .map(|line| (line["event"].clone(), line["result"].clone()))
                .collect();
            assert_eq!(
                lines,
                [
                    (json!("dispatched"), json!("dispatched")),
                    (json!("outcome"), json!(expected))
                ],
                "{operation} {how:?}"
            );
        }
    }
}

#[test]
fn a_right_lost_while_the_record_is_waited_for_touches_no_panic_close() {
    for (operation, how) in [
        ("clx_open", Meanwhile::Revoked(ControlModule::Clx, "r--")),
        ("clx_open", Meanwhile::Removed),
        ("clx_cancel", Meanwhile::Revoked(ControlModule::Clx, "r--")),
        ("clx_cancel", Meanwhile::Removed),
    ] {
        let patient = ControlLimits {
            record: PATIENCE,
            ..ControlLimits::default()
        };
        let mut close = Close::with(true, patient, vec2(1440.0, 900.0));
        let mut agent = close.agent("alpha", CLX_AGENT);
        let body = if operation == "clx_cancel" {
            close.open(&mut agent);
            cancel_body()
        } else {
            open_body(A)
        };
        let attempt = close.window.state_mut().clx_mut().attempt();
        let held = close.hold_record();
        let id = close.queue(&mut agent, "exec", body);
        let settings = close.dirs.settings().path().to_owned();
        let other = meanwhile(settings, "alpha", how, &agent.stream, held);
        close.visible = false;
        close.pump();
        other.join().unwrap();

        if how == Meanwhile::Removed {
            assert_eq!(close.next(&agent), None);
        } else {
            let answer = close.answer(&agent, id);
            assert_eq!(code(&answer), "forbidden", "{operation}: {answer}");
        }
        close.wait_phase("idle");
        if operation == "clx_open" {
            // Nothing was started, not even to be closed at once.
            assert_eq!(close.window.state_mut().clx_mut().attempt(), attempt);
        }
        assert_eq!(
            close.recorded(operation).last(),
            Some(&line_of("outcome", "alpha", "forbidden")),
            "{operation} {how:?}"
        );
        assert_eq!(close.posts(), 0);
    }
}
