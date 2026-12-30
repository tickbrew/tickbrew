//! `tickbrew control` through the program itself (`docs/client-control.md`). Every directory is temporary and given to
//! the program in its environment; the channel is the one of the client, run in this process by `run_logic` alone.

#![cfg(unix)]

use std::{
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, PermissionsExt},
        net::UnixListener,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::{CliConfig, DEFAULT_SERVER},
    control::ControlOptions,
    state::{AccountOption, AppState, ConnectionState},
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
        let mut app = TickBrewApp::with_state(state);
        let root = dirs.root.path().to_owned();
        let options = ControlOptions::from_env(
            move |key| match key {
                "XDG_RUNTIME_DIR" => Some(root.join("run").into_os_string()),
                "XDG_CONFIG_HOME" => Some(root.join("config").into_os_string()),
                "XDG_STATE_HOME" => Some(root.join("state").into_os_string()),
                _ => None,
            },
            false,
        );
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

/// A running `watch`, with its lines as they come.
struct Watch {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Watch {
    fn start(dirs: &Dirs, path: &str, token: &str) -> Self {
        let mut child = piped(dirs.command(&["watch", path], Some(token)));
        let stdout = child.stdout.take().unwrap();
        let (sender, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                let _ = sender.send(line);
            }
        });
        Self { child, lines }
    }

    fn line(&self, client: &mut Client) -> Value {
        serde_json::from_str(&client.until(|| self.lines.try_recv().ok())).unwrap()
    }

    fn end(mut self, client: &mut Client) -> Done {
        client.until(|| self.child.try_wait().unwrap());
        done(self.child.wait_with_output().unwrap())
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

    let watch = Watch::start(&dirs, SESSION, &token);
    assert_eq!(watch.line(&mut client)["account"], SIM_1);
    let cmdline = fs::read(format!("/proc/{}/cmdline", watch.child.id())).unwrap();
    let cmdline = String::from_utf8_lossy(&cmdline);
    assert!(cmdline.contains("watch") && !cmdline.contains(&token));
    let pid = rustix::process::Pid::from_child(&watch.child);
    rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
    let ended = watch.end(&mut client);
    assert_eq!((ended.code, ended.err.as_str()), (0, ""));

    let watch = Watch::start(&dirs, SESSION, &token);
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

/// A listener in the place of a client; returns what it received from the one connection it takes.
fn fake(
    listener: UnixListener,
    answers: &'static [&'static str],
) -> thread::JoinHandle<Vec<String>> {
    thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream).lines();
        let mut got = vec![reader.next().unwrap().unwrap()];
        for answer in answers {
            got.push(reader.next().unwrap().unwrap());
            if !answer.is_empty() {
                writeln!(writer, "{answer}").unwrap();
            }
        }
        got
    })
}

#[test]
fn an_answer_that_never_comes_is_an_unknown_outcome_and_nothing_is_sent_again() {
    let dirs = Dirs::new();
    let path = dirs.socket_dir().join("client-7.sock");
    // It answers the greeting and ends without answering the operation.
    for (args, code) in [
        (vec!["exec", "client:/clx", r#"{"op":"confirm"}"#], 5),
        (vec!["read", SESSION], 1),
        (vec!["watch", SESSION], 1),
    ] {
        let server = fake(
            UnixListener::bind(&path).unwrap(),
            &[r#"{"id":1,"ok":{}}"#, ""],
        );
        let ended = done(dirs.command(&args, Some("t")).output().unwrap());
        assert_eq!(ended.code, code, "{args:?} {}", ended.err);
        let got = server.join().unwrap();
        assert_eq!(got.len(), 3);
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
    for (answer, code) in [
        (r#"{"id":2,"ok":{"verdict":"done"}}"#, 0),
        (r#"{"id":2,"ok":{"verdict":"unknown"}}"#, 5),
        (r#"{"id":2,"ok":{"verdict":"not_everything_closed"}}"#, 6),
        (r#"{"id":2,"ok":{"verdict":"refused"}}"#, 3),
        (r#"{"id":2,"ok":{"verdict":"nothing_sent"}}"#, 4),
    ] {
        let answers: &'static [&'static str] = Box::leak(Box::new([r#"{"id":1,"ok":{}}"#, answer]));
        let server = fake(UnixListener::bind(&path).unwrap(), answers);
        let args = ["exec", "client:/clx", r#"{"op":"confirm"}"#];
        let ended = done(dirs.command(&args, Some("t")).output().unwrap());
        assert_eq!(ended.code, code, "{answer} {}", ended.err);
        assert!(ended.json()["verdict"].is_string());
        server.join().unwrap();
        fs::remove_file(&path).unwrap();
    }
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
