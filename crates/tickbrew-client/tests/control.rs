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
    state::{AccountOption, Action, AppState, ConnectionState},
    theme::ThemeMode,
};
use tickbrew_client_core::control::{AgentName, ControlModule, ControlRights, ControlSettingsFile};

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
