//! `tickbrew control` through the program itself (`docs/client-control.md`). Every directory is temporary and given to
//! the program in its environment; the channel is the one of the client, run in this process by `run_logic` alone.

#![cfg(unix)]

#[path = "../../tickbrew-client/tests/common/gateway.rs"]
mod gateway;

use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        net::UnixListener,
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use gateway::{A, Gateway, report, row};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    clx::Phase,
    config::{CliConfig, DEFAULT_SERVER},
    control::ControlOptions,
    state::{AccountOption, Action, AppState, ConnectionState},
};

/// Only reached when something that should happen does not.
const PATIENCE: Duration = Duration::from_secs(20);
const SIM_1: &str = "adapter:/sim/demo/SIM-001";
const SIM_2: &str = "adapter:/sim/demo/SIM-002";
const SESSION: &str = "client:/session";
const TOKEN_VAR: &str = "TICKBREW_AGENT_TOKEN";

struct Dirs {
    root: TempDir,
}

impl Dirs {
    fn new() -> Self {
        let root = TempDir::new().unwrap();
        fs::create_dir(root.path().join("run")).unwrap();
        Self { root }
    }

    fn settings(&self) -> PathBuf {
        self.root.path().join("config/tickbrew/control.json")
    }

    fn sockets(&self) -> PathBuf {
        self.root.path().join("run/tickbrew")
    }

    fn command(&self, args: &[&str], token: Option<&str>) -> Command {
        let root = self.root.path();
        let mut command = Command::new(env!("CARGO_BIN_EXE_tickbrew"));
        command
            .arg("control")
            .args(args)
            .env_clear()
            .env("HOME", root.join("home"))
            .env("XDG_CONFIG_HOME", root.join("config"))
            .env("XDG_STATE_HOME", root.join("state"))
            .env("XDG_RUNTIME_DIR", root.join("run"))
            .stdin(Stdio::null());
        if let Some(token) = token {
            command.env(TOKEN_VAR, token);
        }
        command
    }

    /// An administration command, which needs no client.
    fn run(&self, args: &[&str]) -> Done {
        done(self.command(args, None).output().unwrap())
    }

    /// A new agent made with the program, with the rights given; returns its token.
    fn agent(&self, name: &str, rights: &[(&str, &str)]) -> String {
        let added = self.run(&["agent", "add", name]);
        assert_eq!(added.code, 0, "{}", added.err);
        for (module, bits) in rights {
            let granted = self.run(&["grant", name, module, bits]);
            assert_eq!(granted.code, 0, "{}", granted.err);
        }
        added.out.trim_end().to_owned()
    }

    /// A socket directory as the client makes it.
    fn socket_dir(&self) -> PathBuf {
        let dir = self.sockets();
        if !dir.exists() {
            fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        }
        dir
    }
}

struct Done {
    code: i32,
    out: String,
    err: String,
}

impl Done {
    fn json(&self) -> Value {
        assert_eq!(self.out.lines().count(), 1, "{:?} {:?}", self.out, self.err);
        serde_json::from_str(&self.out).unwrap()
    }

    fn error_code(&self) -> String {
        let value: Value = serde_json::from_str(self.err.trim_end()).expect(&self.err);
        value["error"]["code"].as_str().unwrap().to_owned()
    }
}

fn done(output: Output) -> Done {
    Done {
        code: output.status.code().expect("ended by a signal"),
        out: String::from_utf8(output.stdout).unwrap(),
        err: String::from_utf8(output.stderr).unwrap(),
    }
}

fn file(dirs: &Dirs) -> Value {
    serde_json::from_slice(&fs::read(dirs.settings()).unwrap()).unwrap()
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().mode() & 0o777
}

#[test]
fn an_added_agent_prints_its_token_once_and_has_no_right() {
    let dirs = Dirs::new();
    let added = dirs.run(&["agent", "add", "helper"]);
    assert_eq!(added.code, 0, "{}", added.err);
    let token = added.out.strip_suffix('\n').unwrap();
    assert_eq!(token.len(), 64);
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()), "{token}");
    assert!(added.err.contains(TOKEN_VAR), "{}", added.err);
    assert!(!added.err.contains(token));
    assert_eq!(mode(&dirs.settings()), 0o600);
    assert_eq!(mode(dirs.settings().parent().unwrap()), 0o700);
    let stored = file(&dirs);
    assert_eq!(stored["agents"]["helper"]["modules"], json!({}));
    assert!(!stored.to_string().contains(token));

    let listed = dirs.run(&["agent", "list"]);
    assert_eq!(listed.code, 0);
    let digest = stored["agents"]["helper"]["token_sha256"].as_str().unwrap();
    for text in [&listed.out, &listed.err] {
        assert!(!text.contains(token) && !text.contains(digest), "{text}");
    }
    assert_eq!(
        listed.json(),
        json!({"agent": "helper", "modules": {
            "workspace": "---", "chart": "---", "watchlist": "---", "positions": "---",
            "orders": "---", "account": "---", "clx": "---", "session": "---", "screen": "---",
        }})
    );
}

#[test]
fn rights_are_set_exactly_and_revoked() {
    let dirs = Dirs::new();
    dirs.agent("helper", &[("chart", "rw-"), ("clx", "--x")]);
    let modules = |dirs: &Dirs| file(dirs)["agents"]["helper"]["modules"].clone();
    assert_eq!(modules(&dirs), json!({"chart": "rw-", "clx": "--x"}));
    for bits in ["r--", "-w-", "-wx"] {
        let granted = dirs.run(&["grant", "helper", "chart", bits]);
        assert_eq!(
            (granted.code, granted.out.as_str()),
            (0, ""),
            "{}",
            granted.err
        );
        assert_eq!(modules(&dirs)["chart"], bits);
    }
    assert_eq!(dirs.run(&["grant", "helper", "chart", "---"]).code, 0);
    assert_eq!(modules(&dirs), json!({"clx": "--x"}));
    assert_eq!(dirs.run(&["grant", "helper", "chart", "r--"]).code, 0);
    assert_eq!(dirs.run(&["revoke", "helper", "chart"]).code, 0);
    assert_eq!(modules(&dirs), json!({"clx": "--x"}));
    assert_eq!(dirs.run(&["revoke", "helper"]).code, 0);
    assert_eq!(modules(&dirs), json!({}));
    assert_eq!(mode(&dirs.settings()), 0o600);

    let removed = dirs.run(&["agent", "remove", "helper"]);
    assert_eq!((removed.code, removed.out.as_str()), (0, ""));
    assert_eq!(file(&dirs)["agents"], json!({}));
    let listed = dirs.run(&["agent", "list"]);
    assert_eq!((listed.code, listed.out.as_str()), (0, ""));
}

#[test]
fn what_does_not_exist_or_exists_already_is_refused() {
    let dirs = Dirs::new();
    let nobody = [
        vec!["agent", "remove", "helper"],
        vec!["grant", "helper", "chart", "r--"],
        vec!["revoke", "helper"],
    ];
    // Without any directory yet, and then with a file that has another agent.
    for round in 0..2 {
        for args in &nobody {
            let refused = dirs.run(args);
            assert_eq!(refused.code, 3, "{round} {args:?} {}", refused.err);
            assert_eq!(refused.out, "");
            assert!(refused.err.contains("does not exist"), "{}", refused.err);
        }
        if round == 0 {
            assert!(!dirs.settings().exists());
            dirs.agent("other", &[]);
        }
    }
    let before = fs::read(dirs.settings()).unwrap();
    let again = dirs.run(&["agent", "add", "other"]);
    assert_eq!((again.code, again.out.as_str()), (3, ""));
    assert!(again.err.contains("already exists"), "{}", again.err);
    assert_eq!(fs::read(dirs.settings()).unwrap(), before);
}

#[test]
fn an_invalid_file_is_refused_with_its_reason_and_left_as_it_is() {
    let dirs = Dirs::new();
    dirs.agent("helper", &[]);
    let good = fs::read(dirs.settings()).unwrap();
    for (bytes, bits, reason) in [
        (b"{not json".to_vec(), 0o600, "key"),
        (good.clone(), 0o644, "mode"),
    ] {
        fs::write(dirs.settings(), &bytes).unwrap();
        fs::set_permissions(dirs.settings(), fs::Permissions::from_mode(bits)).unwrap();
        for args in [
            vec!["agent", "add", "other"],
            vec!["agent", "remove", "helper"],
            vec!["agent", "list"],
            vec!["grant", "helper", "chart", "r--"],
            vec!["revoke", "helper"],
        ] {
            let refused = dirs.run(&args);
            assert_eq!(refused.code, 3, "{args:?} {}", refused.err);
            assert_eq!(refused.out, "");
            assert!(
                refused.err.contains("invalid control settings"),
                "{}",
                refused.err
            );
            assert!(refused.err.contains(reason), "{}", refused.err);
            assert_eq!(fs::read(dirs.settings()).unwrap(), bytes);
            assert_eq!(mode(&dirs.settings()), bits);
        }
    }
}

#[test]
fn usage_errors_change_nothing_and_never_repeat_a_token() {
    let dirs = Dirs::new();
    let secret = "0123456789abcdef".repeat(4);
    let inline = format!("--token={secret}");
    for args in [
        vec![],
        vec!["nothing"],
        vec!["agent"],
        vec!["agent", "add"],
        vec!["agent", "add", "Bad_Name"],
        vec!["agent", "add", "user"],
        vec!["agent", "list", "extra"],
        vec!["grant", "helper", "chart"],
        vec!["grant", "helper", "charts", "r--"],
        vec!["grant", "helper", "chart", "rx"],
        vec!["revoke"],
        vec!["read"],
        vec!["read", SESSION, "--token", &secret],
        vec!["read", SESSION, &inline],
        vec!["read", SESSION, &secret],
        vec![&secret],
        vec!["exec", SESSION],
        vec!["exec", SESSION, "[1]"],
        vec!["exec", SESSION, "{\"no\":\"op\""],
        vec!["read", SESSION, "--client", "abc"],
        vec!["agent", "list", "--client", "1"],
        vec!["read", SESSION, "--timeout", "1"],
        vec!["exec", SESSION, "{}", "--timeout=1"],
    ] {
        let refused = done(dirs.command(&args, Some("t")).output().unwrap());
        assert_eq!(refused.code, 2, "{args:?} {}", refused.err);
        assert_eq!(refused.out, "");
        assert!(!refused.err.contains(&secret), "{}", refused.err);
    }
    let without = dirs.run(&["read", SESSION]);
    assert_eq!(without.code, 2);
    assert!(without.err.contains(TOKEN_VAR), "{}", without.err);
    assert!(!dirs.settings().exists());
}

#[test]
fn every_command_has_its_help() {
    let dirs = Dirs::new();
    for (args, text) in [
        (vec!["--help"], "tickbrew control"),
        (vec!["agent", "--help"], "agent add NAME"),
        (
            vec!["agent", "add", "-h"],
            "tickbrew control agent add NAME",
        ),
        (
            vec!["agent", "remove", "--help"],
            "tickbrew control agent remove NAME",
        ),
        (
            vec!["agent", "list", "--help"],
            "tickbrew control agent list",
        ),
        (vec!["grant", "--help"], "--control-clx"),
        (
            vec!["revoke", "--help"],
            "tickbrew control revoke NAME [MODULE]",
        ),
        (vec!["read", "--help"], TOKEN_VAR),
        (vec!["watch", "--help"], "SIGINT"),
        (vec!["exec", "--help"], "unknown outcome"),
        (vec!["exec", "--help"], r#"{"op":"confirm""#),
        (vec!["--help"], r#"{"op":"confirm""#),
        (vec!["watch", "--help"], "lagged"),
    ] {
        let help = dirs.run(&args);
        assert_eq!((help.code, help.err.as_str()), (0, ""), "{args:?}");
        assert!(help.out.contains(text), "{args:?} {}", help.out);
    }
    let top = Command::new(env!("CARGO_BIN_EXE_tickbrew"))
        .arg("--help")
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&top.stdout).contains("\n  control "));
    assert!(!dirs.settings().exists());
}

/// A window with a connected session of two accounts and its channel open, as `tickbrew-client --control`.
struct Client {
    app: TickBrewApp,
    ctx: egui::Context,
    wakes: mpsc::Receiver<()>,
}

impl Client {
    fn start(dirs: &Dirs) -> Self {
        let config = CliConfig {
            server: DEFAULT_SERVER.to_owned(),
            token: Some("gateway-token".to_owned()),
            workspace_path: None,
            help: false,
        };
        let mut state = AppState::from_workspace_file(dirs.root.path().join("main.json"), config);
        state.connection = ConnectionState::Connected {
            server: DEFAULT_SERVER.to_owned(),
            user: "alice".to_owned(),
        };
        state.accounts = [SIM_1, SIM_2]
            .map(|path| AccountOption {
                path: path.to_owned(),
                title: path.rsplit('/').next().unwrap().to_owned(),
                broker: None,
                environment: None,
                currency: None,
            })
            .to_vec();
        state.selected_account = Some(SIM_1.to_owned());
        state.show_connect_form = false;
        let app = TickBrewApp::with_state(state);
        Self::open(dirs, app, false)
    }

    /// A client connected to `gateway`, as `tickbrew-client --control --control-clx`, with SIM-001 selected.
    fn of_gateway(dirs: &Dirs, gateway: &Gateway) -> Self {
        let app = TickBrewApp::new(CliConfig {
            server: gateway.url.clone(),
            token: Some("dev-alice".to_owned()),
            workspace_path: Some(dirs.root.path().join("main.json")),
            help: false,
        });
        let mut client = Self::open(dirs, app, true);
        let started = Instant::now();
        while client.selected() != Some(A) || gateway.sessions() == 0 {
            client.app.run_logic(&client.ctx);
            assert!(started.elapsed() < PATIENCE, "not connected");
            thread::sleep(Duration::from_millis(5));
        }
        client
    }

    fn open(dirs: &Dirs, mut app: TickBrewApp, clx: bool) -> Self {
        let root = dirs.root.path().to_owned();
        let mut options = ControlOptions::from_env(
            move |key| match key {
                "XDG_RUNTIME_DIR" => Some(root.join("run").into_os_string()),
                "XDG_CONFIG_HOME" => Some(root.join("config").into_os_string()),
                "XDG_STATE_HOME" => Some(root.join("state").into_os_string()),
                _ => None,
            },
            false,
        );
        options.clx = clx;
        // A slow disk must not refuse an `exec` here: the record of the program waits 1 s. Below `PATIENCE`.
        options.limits.record = Duration::from_secs(10);
        let (sender, wakes) = mpsc::channel();
        app.start_control(
            options,
            Arc::new(move || {
                let _ = sender.send(());
            }),
        )
        .unwrap();
        Self {
            app,
            ctx: egui::Context::default(),
            wakes,
        }
    }

    /// Runs the window until `ready` says something.
    fn until<T>(&mut self, mut ready: impl FnMut() -> Option<T>) -> T {
        let started = Instant::now();
        loop {
            self.app.run_logic(&self.ctx);
            if let Some(value) = ready() {
                return value;
            }
            assert!(started.elapsed() < PATIENCE, "nothing happened");
            let _ = self.wakes.recv_timeout(Duration::from_millis(5));
        }
    }

    fn run(&mut self, dirs: &Dirs, args: &[&str], token: &str) -> Done {
        let child = piped(dirs.command(args, Some(token)));
        let (sender, ended) = mpsc::channel();
        thread::spawn(move || sender.send(child.wait_with_output().unwrap()));
        done(self.until(|| ended.try_recv().ok()))
    }

    /// Runs `command` while frames are drawn, each picture they ask for answered with `image`.
    fn drawing(&mut self, command: Command, image: &Arc<egui::ColorImage>) -> Done {
        let child = piped(command);
        let (sender, ended) = mpsc::channel();
        thread::spawn(move || sender.send(child.wait_with_output().unwrap()));
        let started = Instant::now();
        loop {
            if let Ok(output) = ended.try_recv() {
                return done(output);
            }
            assert!(started.elapsed() < PATIENCE, "no answer");
            let app = &mut self.app;
            let mut output = self
                .ctx
                .run_ui(egui::RawInput::default(), |ui| app.render_ui(ui));
            for viewport in output.viewport_output.values_mut() {
                for command in viewport.commands.drain(..) {
                    if let egui::ViewportCommand::Screenshot(callback) = command {
                        callback.complete(Arc::clone(image));
                    }
                }
            }
            output.drop_without_applying_deltas();
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn selected(&self) -> Option<&str> {
        self.app.state().selected_account.as_deref()
    }
}

fn piped(mut command: Command) -> Child {
    command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// A running command that stays, with its lines as they come.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Running {
    fn start(dirs: &Dirs, args: &[&str], token: &str) -> Self {
        let mut command = dirs.command(args, Some(token));
        command.stdin(Stdio::piped());
        let mut child = piped(command);
        let stdout = child.stdout.take().unwrap();
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = sender.send(line);
            }
        });
        Self { child, lines }
    }

    fn say(&mut self, body: &str) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{body}").unwrap();
    }

    fn line(&self, client: &mut Client) -> Value {
        serde_json::from_str(&client.until(|| self.lines.try_recv().ok())).unwrap()
    }

    /// Ends its stdin and waits for it; `out` is what it printed and was not read yet.
    fn end(mut self, client: &mut Client) -> Done {
        drop(self.child.stdin.take());
        client.until(|| self.child.try_wait().unwrap());
        let mut ended = done(self.child.wait_with_output().unwrap());
        ended.out = self.lines.iter().map(|line| line + "\n").collect();
        ended
    }
}

#[test]
fn a_running_client_is_read_and_driven() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("session", "rw-"), ("workspace", "-w-")]);
    let mut client = Client::start(&dirs);

    let read = client.run(&dirs, &["read", SESSION], &token);
    assert_eq!((read.code, read.err.as_str()), (0, ""));
    assert_eq!(read.json()["account"], SIM_1);

    let body = json!({"op": "select_account", "account": SIM_2}).to_string();
    let exec = client.run(&dirs, &["exec", SESSION, &body], &token);
    assert_eq!((exec.code, exec.err.as_str()), (0, ""));
    assert_eq!(exec.json(), json!({}));
    assert_eq!(client.selected(), Some(SIM_2));

    // The body may come from stdin, so that the value of a confirmation is not an argument.
    let body = json!({"op": "select_account", "account": SIM_1}).to_string();
    let mut command = dirs.command(&["exec", SESSION, "-"], Some(&token));
    command.stdin(Stdio::piped());
    let mut child = piped(command);
    child
        .stdin
        .take()
        .unwrap()
        .write_all(body.as_bytes())
        .unwrap();
    client.until(|| child.try_wait().unwrap());
    assert_eq!(done(child.wait_with_output().unwrap()).code, 0);
    assert_eq!(client.selected(), Some(SIM_1));

    let conflict = client.run(
        &dirs,
        &[
            "exec",
            SESSION,
            r#"{"op":"select_account","account":"adapter:/sim/demo/NONE"}"#,
        ],
        &token,
    );
    assert_eq!((conflict.code, conflict.out.as_str()), (3, ""));
    assert_eq!(conflict.error_code(), "conflict");

    let forbidden = client.run(&dirs, &["read", "client:/clx"], &token);
    assert_eq!((forbidden.code, forbidden.out.as_str()), (3, ""));
    assert_eq!(forbidden.error_code(), "forbidden");

    // A token that is no agent's: nothing is sent, and it is in no message.
    let wrong = "f".repeat(64);
    for args in [vec!["read", SESSION], vec!["exec", SESSION, &body]] {
        let refused = client.run(&dirs, &args, &wrong);
        assert_eq!(
            (refused.code, refused.out.as_str()),
            (3, ""),
            "{}",
            refused.err
        );
        assert!(
            refused.err.contains("closed the connection"),
            "{}",
            refused.err
        );
        assert!(!refused.err.contains(&wrong), "{}", refused.err);
    }
}

#[test]
fn a_request_the_window_does_not_take_is_unavailable() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("session", "r--")]);
    let _client = Client::start(&dirs);
    // The window is never run: the client withdraws the request by itself.
    let refused = done(
        dirs.command(&["read", SESSION], Some(&token))
            .output()
            .unwrap(),
    );
    assert_eq!(
        (refused.code, refused.out.as_str()),
        (4, ""),
        "{}",
        refused.err
    );
    assert_eq!(refused.error_code(), "unavailable");
}

#[test]
fn a_watch_ends_with_its_reason_or_with_success_at_sigint() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("session", "r--")]);
    let mut client = Client::start(&dirs);

    let watch = Running::start(&dirs, &["watch", SESSION], &token);
    assert_eq!(watch.line(&mut client)["account"], SIM_1);
    let cmdline = fs::read(format!("/proc/{}/cmdline", watch.child.id())).unwrap();
    let cmdline = String::from_utf8_lossy(&cmdline);
    assert!(cmdline.contains("watch") && !cmdline.contains(&token));
    let pid = rustix::process::Pid::from_child(&watch.child);
    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
    let ended = watch.end(&mut client);
    assert_eq!((ended.code, ended.err.as_str()), (0, ""));

    let watch = Running::start(&dirs, &["watch", SESSION], &token);
    assert_eq!(watch.line(&mut client)["account"], SIM_1);
    assert_eq!(dirs.run(&["revoke", "helper", "session"]).code, 0);
    assert_eq!(watch.line(&mut client), json!({"closed": "grant_revoked"}));
    let ended = watch.end(&mut client);
    assert_eq!((ended.code, ended.err.as_str()), (3, ""));
}

#[test]
fn without_a_client_it_says_how_to_start_one_and_leaves_a_stale_socket() {
    let dirs = Dirs::new();
    let none = done(
        dirs.command(&["read", SESSION], Some("t"))
            .output()
            .unwrap(),
    );
    assert_eq!((none.code, none.out.as_str()), (4, ""));
    assert!(none.err.contains("--control"), "{}", none.err);

    let stale = dirs.socket_dir().join("client-1.sock");
    drop(UnixListener::bind(&stale).unwrap());
    let none = done(
        dirs.command(&["read", SESSION], Some("t"))
            .output()
            .unwrap(),
    );
    assert_eq!(none.code, 4, "{}", none.err);
    assert!(none.err.contains("--control"), "{}", none.err);
    assert!(stale.exists());

    // Beside a live client, the stale one is passed over.
    let token = dirs.agent("helper", &[("session", "r--")]);
    let mut client = Client::start(&dirs);
    let read = client.run(&dirs, &["read", SESSION], &token);
    assert_eq!(read.code, 0, "{}", read.err);
    assert!(stale.exists());
}

#[test]
fn with_several_clients_one_is_chosen_by_its_process_id() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("session", "r--")]);
    let mut client = Client::start(&dirs);
    let _other = UnixListener::bind(dirs.sockets().join("client-1.sock")).unwrap();
    let own = std::process::id().to_string();

    let several = client.run(&dirs, &["read", SESSION], &token);
    assert_eq!((several.code, several.out.as_str()), (2, ""));
    assert!(
        several.err.contains(&format!("1, {own}")),
        "{}",
        several.err
    );
    assert!(several.err.contains("--client"), "{}", several.err);

    let chosen = client.run(&dirs, &["read", SESSION, "--client", &own], &token);
    assert_eq!(chosen.code, 0, "{}", chosen.err);
    assert_eq!(chosen.json()["account"], SIM_1);

    let absent = client.run(&dirs, &["read", "--client=999999999", SESSION], &token);
    assert_eq!(absent.code, 4, "{}", absent.err);
}

/// A listener in the place of a client, for one connection. It answers each of the lines after the greeting in turn,
/// `""` meaning no answer, and then closes its side. Returns everything it received, up to the end.
fn fake(
    listener: UnixListener,
    answers: Vec<String>,
) -> (mpsc::Receiver<()>, thread::JoinHandle<Vec<String>>) {
    let (taken, all_read) = mpsc::channel();
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream).lines();
        let mut got = vec![reader.next().unwrap().unwrap()];
        for answer in &answers {
            got.push(reader.next().unwrap().unwrap());
            if !answer.is_empty() {
                writeln!(writer, "{answer}").unwrap();
            }
        }
        let _ = taken.send(());
        // With an answer that is withheld for a signal, the connection stays open.
        if answers.last().is_none_or(|last| !last.is_empty()) {
            writer.shutdown(std::net::Shutdown::Write).unwrap();
        }
        got.extend(reader.map_while(Result::ok));
        got
    });
    (all_read, server)
}

/// The same, which closes its side also after an answer that was never given.
fn fake_that_ends(listener: UnixListener, answers: &[&str]) -> thread::JoinHandle<Vec<String>> {
    let answers: Vec<String> = answers.iter().map(|a| (*a).to_owned()).collect();
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream).lines();
        let mut got = vec![reader.next().unwrap().unwrap()];
        for answer in &answers {
            got.push(reader.next().unwrap().unwrap());
            if !answer.is_empty() {
                writeln!(writer, "{answer}").unwrap();
            }
        }
        writer.shutdown(std::net::Shutdown::Write).unwrap();
        got.extend(reader.map_while(Result::ok));
        got
    })
}

const GREETED: &str = r#"{"id":1,"ok":{}}"#;
const CONFIRM: [&str; 4] = ["exec", "client:/clx", r#"{"op":"confirm"}"#, ""];

#[test]
fn an_answer_that_never_comes_is_an_unknown_outcome_and_nothing_is_sent_again() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    // It answers the greeting and ends without answering the operation.
    for (args, code) in [
        (&CONFIRM[..3], 5),
        (&["read", SESSION][..], 1),
        (&["watch", SESSION][..], 1),
    ] {
        let server = fake_that_ends(UnixListener::bind(&path).unwrap(), &[GREETED, ""]);
        let ended = done(dirs.command(args, Some("t")).output().unwrap());
        assert_eq!(ended.code, code, "{args:?} {}", ended.err);
        let got = server.join().unwrap();
        assert_eq!(got.len(), 3, "{got:?}");
        assert_eq!(
            serde_json::from_str::<Value>(&got[0]).unwrap(),
            json!({"hello": 1, "token": "t"})
        );
        if code == 5 {
            assert_eq!(
                ended.json(),
                json!({"state": "unknown", "path": "client:/clx"})
            );
        }
        fs::remove_file(&path).unwrap();
    }
}

#[test]
fn the_verdict_of_a_confirmation_is_in_the_exit_code() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    for (ok, code) in [
        (r#"{"verdict":"done"}"#, 0),
        (r#"{"verdict":"unknown"}"#, 5),
        (r#"{"verdict":"not_everything_closed"}"#, 6),
        (r#"{"verdict":"refused","code":"forbidden"}"#, 3),
        (r#"{"verdict":"refused","code":"engine_unavailable"}"#, 4),
        (r#"{"verdict":"refused","code":"settings_not_saved"}"#, 3),
        (r#"{"verdict":"nothing_sent"}"#, 4),
    ] {
        let answer = format!(r#"{{"id":2,"ok":{ok}}}"#);
        let (_, server) = fake(
            UnixListener::bind(&path).unwrap(),
            vec![GREETED.to_owned(), answer],
        );
        let ended = done(dirs.command(&CONFIRM[..3], Some("t")).output().unwrap());
        assert_eq!(ended.code, code, "{ok} {}", ended.err);
        assert!(ended.json()["verdict"].is_string());
        assert_eq!(server.join().unwrap().len(), 3);
        fs::remove_file(&path).unwrap();
    }
}

#[test]
fn an_answer_that_cannot_be_read_says_why_and_a_long_one_is_whole() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    let deep = format!(r#"{{"id":2,"ok":{}{}}}"#, "[".repeat(200), "]".repeat(200));
    for (args, code) in [(&CONFIRM[..3], 5), (&["read", SESSION][..], 1)] {
        let answers = vec![GREETED.to_owned(), deep.clone()];
        let (_, server) = fake(UnixListener::bind(&path).unwrap(), answers);
        let ended = done(dirs.command(args, Some("t")).output().unwrap());
        assert_eq!(ended.code, code, "{}", ended.err);
        assert!(ended.err.contains("recursion limit"), "{}", ended.err);
        assert!(!ended.err.contains("no answer"), "{}", ended.err);
        server.join().unwrap();
        fs::remove_file(&path).unwrap();
    }
    let frame = "a".repeat(3 << 20);
    let answers = vec![
        GREETED.to_owned(),
        format!(r#"{{"id":2,"ok":{{"png":"{frame}"}}}}"#),
    ];
    let (_, server) = fake(UnixListener::bind(&path).unwrap(), answers);
    let ended = done(
        dirs.command(&["read", SESSION], Some("t"))
            .output()
            .unwrap(),
    );
    assert_eq!(ended.code, 0, "{}", ended.err);
    assert_eq!(ended.json()["png"], frame);
    server.join().unwrap();
}

#[test]
fn a_watch_that_lagged_lost_data_and_the_other_reasons_are_told() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    for (reason, code) in [
        ("lagged", 1),
        ("grant_revoked", 3),
        ("view_removed", 0),
        ("workspace_changed", 0),
    ] {
        let answers = vec![
            GREETED.to_owned(),
            format!(r#"{{"id":2,"closed":"{reason}"}}"#),
        ];
        let (_, server) = fake(UnixListener::bind(&path).unwrap(), answers);
        let ended = done(
            dirs.command(&["watch", SESSION], Some("t"))
                .output()
                .unwrap(),
        );
        assert_eq!(ended.code, code, "{reason} {}", ended.err);
        assert_eq!(ended.json(), json!({"closed": reason}));
        server.join().unwrap();
        fs::remove_file(&path).unwrap();
    }
}

/// The same program with SIGINT as a terminal leaves it: a test run that a shell started in the background ignores it,
/// and its children inherit that. `env` replaces itself with the program, so the process is the one signaled.
fn with_default_sigint(command: Command) -> Command {
    let mut env = Command::new("env");
    env.arg("--default-signal=INT")
        .arg(command.get_program())
        .args(command.get_args())
        .env_clear()
        .envs(
            command
                .get_envs()
                .filter_map(|(key, value)| Some((key, value?))),
        )
        .stdin(Stdio::null());
    env
}

fn interrupt(child: &Child) {
    let pid = rustix::process::Pid::from_child(child);
    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
}

#[test]
fn sigint_after_an_exec_was_sent_leaves_an_unknown_outcome() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    for args in [&CONFIRM[..3], &["exec", "client:/clx", "-"][..]] {
        let answers = vec![GREETED.to_owned(), String::new()];
        let (sent, server) = fake(UnixListener::bind(&path).unwrap(), answers);
        let mut command = dirs.command(args, Some("t"));
        command.stdin(Stdio::piped());
        let mut child = piped(command);
        let mut stdin = child.stdin.take().unwrap();
        if args[2] == "-" {
            writeln!(stdin, "{}", CONFIRM[2]).unwrap();
        }
        sent.recv_timeout(PATIENCE).unwrap();
        interrupt(&child);
        let ended = done(child.wait_with_output().unwrap());
        assert_eq!(ended.code, 5, "{}", ended.err);
        assert_eq!(
            ended.json(),
            json!({"state": "unknown", "path": "client:/clx"})
        );
        assert_eq!(server.join().unwrap().len(), 3);
        fs::remove_file(&path).unwrap();
    }

    // Before it was sent, SIGINT is what it is for every command.
    let listener = UnixListener::bind(&path).unwrap();
    let child = piped(with_default_sigint(dirs.command(&CONFIRM[..3], Some("t"))));
    let (stream, _) = listener.accept().unwrap();
    let mut lines = BufReader::new(stream).lines();
    lines.next().unwrap().unwrap();
    lines.next().unwrap().unwrap();
    interrupt(&child);
    let output = child.wait_with_output().unwrap();
    assert_eq!(output.status.signal(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(lines.next().is_none(), "the operation was sent");
}

#[test]
fn a_lost_connection_ends_a_session_and_nothing_more_is_sent() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    let server = fake_that_ends(
        UnixListener::bind(&path).unwrap(),
        &[GREETED, r#"{"id":2,"ok":{"n":1}}"#, ""],
    );
    let mut command = dirs.command(&["exec", SESSION, "-"], Some("t"));
    command.stdin(Stdio::piped());
    let mut child = piped(command);
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"{\"op\":\"a\"}\n{\"op\":\"b\"}\n{\"op\":\"c\"}\n{\"op\":\"d\"}\n")
        .unwrap();
    let ended = done(child.wait_with_output().unwrap());
    assert_eq!(ended.code, 5, "{}", ended.err);
    let lines: Vec<Value> = ended
        .out
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let not_sent = json!({"state": "not_sent", "path": SESSION});
    assert_eq!(
        lines,
        [
            json!({"n": 1}),
            json!({"state": "unknown", "path": SESSION}),
            not_sent.clone(),
            not_sent,
        ]
    );
    let got = server.join().unwrap();
    assert_eq!(got.len(), 4, "{got:?}");
}

#[test]
fn a_session_goes_on_after_a_refusal_and_after_a_line_that_is_no_object() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("session", "rw-"), ("workspace", "-w-")]);
    let mut client = Client::start(&dirs);
    let mut session = Running::start(&dirs, &["exec", SESSION, "-"], &token);

    session.say(r#"{"op":"select_account","account":"adapter:/sim/demo/NONE"}"#);
    assert_eq!(session.line(&mut client)["error"]["code"], "conflict");
    session.say("[1]");
    assert_eq!(session.line(&mut client)["error"]["code"], "usage");
    session.say(&json!({"op": "select_account", "account": SIM_2}).to_string());
    assert_eq!(session.line(&mut client), json!({}));
    assert_eq!(client.selected(), Some(SIM_2));
    let ended = session.end(&mut client);
    assert_eq!((ended.code, ended.out.as_str()), (0, ""), "{}", ended.err);
    // One connection for all of them.
    client.app.run_logic(&client.ctx);
    assert!(client.app.flush_control_record(PATIENCE));
    let record = fs::read_to_string(dirs.root.path().join("state/tickbrew/control.jsonl")).unwrap();
    assert_eq!(record.matches(r#""connected""#).count(), 1, "{record}");

    // The exit code is that of the last body.
    let mut session = Running::start(&dirs, &["exec", SESSION, "-"], &token);
    session.say("nothing");
    assert_eq!(session.line(&mut client)["error"]["code"], "usage");
    assert_eq!(session.end(&mut client).code, 2);
}

#[test]
fn the_panic_close_is_opened_and_confirmed_in_one_session() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("clx", "rwx")]);
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let mut client = Client::of_gateway(&dirs, &gateway);
    let open = json!({"op": "open", "account": A}).to_string();

    let mut session = Running::start(&dirs, &["exec", "client:/clx", "-"], &token);
    session.say(&open);
    let opened = session.line(&mut client);
    let value = opened["confirmation"]
        .as_str()
        .unwrap_or_else(|| panic!("a confirmation, not {opened}"));
    assert!(gateway.posts().is_empty());
    gateway.answer(gateway::Answer::Reply(
        200,
        report(json!({"results": [row("order", "O-1", "canceled")]})),
    ));
    session.say(&json!({"op": "confirm", "account": A, "confirmation": value}).to_string());
    assert_eq!(session.line(&mut client)["verdict"], "done");
    assert_eq!(gateway.posts().len(), 1);
    let ended = session.end(&mut client);
    assert_eq!((ended.code, ended.err.as_str()), (0, ""));

    // The end of stdin after `open` sends nothing, and the confirmation closes with the connection.
    let mut session = Running::start(&dirs, &["exec", "client:/clx", "-"], &token);
    session.say(&json!({"op": "dismiss"}).to_string());
    session.line(&mut client);
    session.say(&open);
    let reopened = session.line(&mut client);
    assert!(
        reopened["confirmation"].is_string(),
        "a confirmation, not {reopened}"
    );
    assert!(matches!(
        client.app.clx_mut().phase(),
        Phase::Confirming { .. }
    ));
    assert_eq!(session.end(&mut client).code, 0);
    let started = Instant::now();
    while !matches!(client.app.clx_mut().phase(), Phase::Idle) {
        client.app.run_logic(&client.ctx);
        assert!(started.elapsed() < PATIENCE, "still open");
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(gateway.posts().len(), 1);
}

#[test]
fn a_watch_into_a_pipe_that_ended_ends_quietly() {
    let dirs = Dirs::new();
    let token = dirs.agent("helper", &[("session", "r--")]);
    let mut client = Client::start(&dirs);
    let mut watch = piped(dirs.command(&["watch", SESSION], Some(&token)));
    let mut head = Command::new("head")
        .args(["-n", "1"])
        .stdin(watch.stdout.take().unwrap())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    client.until(|| head.try_wait().unwrap());
    client.app.dispatch(Action::SelectAccount(SIM_2.to_owned()));
    client.until(|| watch.try_wait().unwrap());
    let ended = done(watch.wait_with_output().unwrap());
    assert_eq!((ended.code, ended.err.as_str()), (0, ""));
}

#[test]
fn a_token_that_cannot_be_written_leaves_no_agent() {
    let dirs = Dirs::new();
    let full = fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let mut command = dirs.command(&["agent", "add", "helper"], None);
    command.stdout(full).stderr(Stdio::piped());
    let child = command.spawn().unwrap();
    let ended = done(child.wait_with_output().unwrap());
    assert_eq!(ended.code, 1, "{}", ended.err);
    assert!(ended.err.contains("removed"), "{}", ended.err);
    assert_eq!(file(&dirs)["agents"], json!({}));

    // With stdout closed nothing is added at all.
    let dirs = Dirs::new();
    let mut shell = Command::new("sh");
    let added = dirs.command(&["agent", "add", "helper"], None);
    shell
        .args(["-c", "exec \"$0\" \"$@\" >&-"])
        .arg(added.get_program())
        .args(added.get_args())
        .env_clear()
        .envs(
            added
                .get_envs()
                .filter_map(|(key, value)| Some((key, value?))),
        );
    let ended = done(shell.output().unwrap());
    assert_eq!(ended.code, 1, "{}", ended.err);
    assert!(ended.err.contains("stdout is closed"), "{}", ended.err);
    assert!(!dirs.settings().exists());
}

#[test]
fn a_socket_that_is_not_safe_gets_no_token() {
    let dirs = Dirs::new();
    let elsewhere = dirs.root.path().join("elsewhere.sock");
    let listener = UnixListener::bind(&elsewhere).unwrap();
    listener.set_nonblocking(true).unwrap();
    let link = dirs.socket_dir().join("client-5.sock");
    std::os::unix::fs::symlink(&elsewhere, &link).unwrap();
    let linked = done(
        dirs.command(&["read", SESSION], Some("t"))
            .output()
            .unwrap(),
    );
    assert_eq!(linked.code, 4, "{}", linked.err);

    fs::remove_file(&link).unwrap();
    let _inside = UnixListener::bind(&link).unwrap();
    fs::set_permissions(dirs.sockets(), fs::Permissions::from_mode(0o755)).unwrap();
    let open = done(
        dirs.command(&["read", SESSION], Some("t"))
            .output()
            .unwrap(),
    );
    assert_eq!(open.code, 4, "{}", open.err);
    assert!(open.err.contains("private directory"), "{}", open.err);
    assert!(listener.accept().is_err(), "the link was followed");
}

#[test]
fn the_picture_of_the_window_is_written_to_a_private_file_and_never_over_one() {
    let dirs = Dirs::new();
    let token = dirs.agent(
        "seer",
        &[
            ("workspace", "r--"),
            ("chart", "r--"),
            ("watchlist", "r--"),
            ("positions", "r--"),
            ("orders", "r--"),
            ("account", "r--"),
            ("clx", "r--"),
            ("session", "r--"),
            ("screen", "r--"),
        ],
    );
    let mut client = Client::start(&dirs);
    let picture = dirs.root.path().join("window.png");
    let path = picture.to_str().unwrap();
    const FRAME: &str = "client:/screen/frame";

    let image = Arc::new(egui::ColorImage::filled([3, 2], egui::Color32::RED));
    let command = dirs.command(&["read", FRAME, "--output", path], Some(&token));
    let written = client.drawing(command, &image);
    assert_eq!((written.code, written.err.as_str()), (0, ""));
    let rest = written.json();
    let mut keys: Vec<&str> = rest
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["height", "pixels_per_point", "taken_ns", "width"]);
    assert_eq!((&rest["width"], &rest["height"]), (&json!(3), &json!(2)));
    let png = fs::read(&picture).unwrap();
    assert_eq!(&png[..8], b"\x89PNG\r\n\x1a\n");
    assert_eq!(&png[png.len() - 8..png.len() - 4], b"IEND");
    assert_eq!(mode(&picture), 0o600);

    // Never over a file that is there: nothing is asked and nothing is changed.
    fs::write(&picture, "mine").unwrap();
    let again = client.run(&dirs, &["read", FRAME, "--output", path], &token);
    assert_eq!((again.code, again.out.as_str()), (2, ""));
    assert!(
        again.err.contains("--output never writes over a file"),
        "{}",
        again.err
    );
    assert_eq!(fs::read_to_string(&picture).unwrap(), "mine");

    // Not through a link to nowhere either.
    let link = dirs.root.path().join("link.png");
    let nowhere = dirs.root.path().join("nowhere.png");
    std::os::unix::fs::symlink(&nowhere, &link).unwrap();
    let args = ["read", FRAME, "--output", link.to_str().unwrap()];
    let refused = client.run(&dirs, &args, &token);
    assert_eq!((refused.code, refused.out.as_str()), (2, ""));
    assert!(!nowhere.exists());
    assert_eq!(fs::read_link(&link).unwrap(), nowhere);

    // A write that fails leaves nothing: here the program may write no more than one block to a file.
    let cut = dirs.root.path().join("cut.png");
    let args = ["read", FRAME, "--output", cut.to_str().unwrap()];
    let program = dirs.command(&args, Some(&token));
    let mut limited = Command::new("sh");
    limited
        .args(["-c", r#"trap "" XFSZ; ulimit -f 1; exec "$@""#, "sh"])
        .arg(program.get_program())
        .args(program.get_args())
        .env_clear()
        .envs(
            program
                .get_envs()
                .filter_map(|(key, value)| Some((key, value?))),
        )
        .stdin(Stdio::null());
    let noise = (0..256 * 256u32)
        .map(|i| {
            let [r, g, b, _] = i.wrapping_mul(2_654_435_761).rotate_left(13).to_le_bytes();
            egui::Color32::from_rgb(r, g, b)
        })
        .collect();
    let failed = client.drawing(limited, &Arc::new(egui::ColorImage::new([256, 256], noise)));
    assert_eq!(
        (failed.code, failed.out.as_str()),
        (1, ""),
        "{}",
        failed.err
    );
    assert!(failed.err.contains("cut.png"), "{}", failed.err);
    assert!(!cut.exists(), "half a picture is left");

    // Only for the picture.
    let other = dirs.root.path().join("other");
    let other = other.to_str().unwrap();
    for args in [
        ["read", SESSION, "--output", other],
        ["watch", FRAME, "--output", other],
    ] {
        let refused = client.run(&dirs, &args, &token);
        assert_eq!((refused.code, refused.out.as_str()), (2, ""), "{args:?}");
        assert!(
            refused
                .err
                .contains("--output is only for read client:/screen/frame"),
            "{}",
            refused.err
        );
    }
    let admin = dirs.run(&["agent", "list", "--output", other]);
    assert_eq!(admin.code, 2);
    assert!(!Path::new(other).exists());
    assert!(
        dirs.run(&["read", "--help"])
            .out
            .contains("--output <file>")
    );
}
