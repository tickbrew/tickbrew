//! The panic close button of the window, against a fake Gateway on 127.0.0.1:0 that records every `POST`. Nothing
//! here leaves the loopback.

use std::{
    collections::VecDeque,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

use egui::{Key, Rect, Vec2, ViewportCommand, ViewportEvent, ViewportId, vec2};
use egui_kittest::{
    Harness,
    kittest::{NodeT, Queryable},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tickbrew_client::{
    app::TickBrewApp,
    config::CliConfig,
    state::{Action, AppState, ConnectionState, LiveData, SymbolSearchTarget},
};
use tickbrew_client_core::{AccountStore, AccountStream, ClientError, WatchEvent};

const A: &str = "adapter:/sim/TickBrew/sim/SIM-001";
const B: &str = "adapter:/sim/TickBrew/sim/SIM-002";
const BOUND: Duration = Duration::from_secs(10);

const FULL: &str = "Cancel every working order, then close every position of this account.";
const OWN: &str = "Cancel only working orders TickBrew opened, then close only positions TickBrew opened, of this account.";
const EITHER: &str = "With authority = own, cancel and close only what TickBrew opened; with authority = full, cancel every working order, then close every position.";

/// What the Gateway does with one `POST`. `$ID` and `$ACCOUNT` in a body are the request's.
enum Answer {
    Reply(u16, String),
    /// Answers once the test sends.
    Held(mpsc::Receiver<()>, String),
    /// Ends the connection without an answer.
    Drop,
}

#[derive(Default)]
struct Script {
    stopped: AtomicBool,
    settings: Mutex<Option<String>>,
    /// The next read of the settings answers once the test sends.
    held_settings: Mutex<Option<mpsc::Receiver<()>>>,
    /// Sessions that finished their discovery of the accounts.
    sessions: AtomicUsize,
    answers: Mutex<VecDeque<Answer>>,
    posts: Mutex<Vec<(String, Value)>>,
}

struct Gateway {
    address: SocketAddr,
    url: String,
    script: Arc<Script>,
}

impl Gateway {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let url = format!("http://{address}");
        let script = Arc::new(Script::default());
        let shared = Arc::clone(&script);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if shared.stopped.load(Ordering::SeqCst) {
                    break;
                }
                let script = Arc::clone(&shared);
                std::thread::spawn(move || serve(stream.unwrap(), &script));
            }
        });
        Self {
            address,
            url,
            script,
        }
    }

    /// Stops listening: the next connection is refused.
    fn stop(&self) {
        self.script.stopped.store(true, Ordering::SeqCst);
        let deadline = Instant::now() + BOUND;
        while TcpStream::connect(self.address).is_ok() {
            assert!(
                Instant::now() < deadline,
                "the fake Gateway keeps listening"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn settings(&self, confirm: &str, authority: &str) {
        *self.script.settings.lock().unwrap() = Some(
            json!({"settings": {"warnings_confirm": {"value": confirm},
                                "authority": {"value": authority}}})
            .to_string(),
        );
    }

    fn hold_settings(&self) -> mpsc::Sender<()> {
        let (release, held) = mpsc::channel();
        *self.script.held_settings.lock().unwrap() = Some(held);
        release
    }

    fn sessions(&self) -> usize {
        self.script.sessions.load(Ordering::SeqCst)
    }

    fn answer(&self, answer: Answer) {
        self.script.answers.lock().unwrap().push_back(answer);
    }

    /// An answer that waits for the returned sender.
    fn hold(&self, body: String) -> mpsc::Sender<()> {
        let (release, held) = mpsc::channel();
        self.answer(Answer::Held(held, body));
        release
    }

    fn posts(&self) -> Vec<(String, Value)> {
        self.script.posts.lock().unwrap().clone()
    }
}

fn serve(stream: TcpStream, script: &Script) {
    let mut reader = BufReader::new(stream);
    let mut first = String::new();
    if reader.read_line(&mut first).unwrap_or(0) == 0 {
        return;
    }
    let mut length = 0;
    let mut upgrade = false;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
            break;
        }
        let lower = line.to_ascii_lowercase();
        if let Some(value) = lower.strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
        upgrade |= lower.starts_with("upgrade:");
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let mut words = first.split(' ');
    let method = words.next().unwrap();
    let path = words.next().unwrap().strip_prefix("/v1/ns/").unwrap();
    let not_found = json!({"error": {"code": "not_found", "message": "no such path"}}).to_string();

    let (status, reply) = if method == "POST" {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let id = request["command_id"].as_str().unwrap().to_owned();
        let account = path.replacen("adapter/", "adapter:/", 1);
        script
            .posts
            .lock()
            .unwrap()
            .push((account.clone(), request));
        let fill = |body: String| body.replace("$ID", &id).replace("$ACCOUNT", &account);
        match script.answers.lock().unwrap().pop_front() {
            Some(Answer::Reply(status, body)) => (status, fill(body)),
            Some(Answer::Held(held, body)) => {
                if held.recv_timeout(BOUND * 3).is_err() {
                    return;
                }
                (200, fill(body))
            }
            Some(Answer::Drop) => return,
            None => (200, fill(report(json!({})))),
        }
    } else if upgrade {
        (404, not_found)
    } else if path == "users/me" {
        (200, json!({"user": "alice"}).to_string())
    } else if path.starts_with("search?") {
        let account = |path: &str, title: &str| {
            json!({"path": path, "kind": "account", "title": title, "adapter": "sim",
                   "broker": "TickBrew", "environment": "sim"})
        };
        (
            200,
            json!({"results": [account(A, "SIM-001"), account(B, "SIM-002")]}).to_string(),
        )
    } else if path.ends_with("/settings") {
        let held = script.held_settings.lock().unwrap().take();
        if let Some(held) = held
            && held.recv_timeout(BOUND).is_err()
        {
            return;
        }
        match script.settings.lock().unwrap().clone() {
            Some(settings) => (200, settings),
            None => (404, not_found),
        }
    } else {
        // The record of the last account is the last read of a session's discovery.
        if path == "adapter/sim/TickBrew/sim/SIM-002" {
            script.sessions.fetch_add(1, Ordering::SeqCst);
        }
        (404, not_found)
    };
    let _ = write!(
        reader.get_mut(),
        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
        reply.len()
    );
}

fn report(extra: Value) -> String {
    let mut body =
        json!({"command_id": "$ID", "accounts": ["$ACCOUNT"], "complete": true, "results": []});
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    body.to_string()
}

fn row(target: &str, target_id: &str, outcome: &str) -> Value {
    json!({"account": "$ACCOUNT", "target": target, "target_id": target_id, "symbol": "SYN",
           "outcome": outcome})
}

type Window = Harness<'static, TickBrewApp>;

fn harness(app: TickBrewApp, size: Vec2, step_dt: f32) -> Window {
    Harness::builder()
        .with_size(size)
        .with_step_dt(step_dt)
        .build_ui_state(|ui, app| app.render_ui(ui), app)
}

fn strings(window: &Window) -> Vec<String> {
    fn visit(node: egui_kittest::Node<'_>, out: &mut Vec<String>) {
        let node_ = node.accesskit_node();
        out.extend(node_.label());
        out.extend(node_.value());
        out.extend(node_.description());
        for child in node.children() {
            visit(child, out);
        }
    }
    let mut out = Vec::new();
    visit(window.root(), &mut out);
    out
}

fn shows(window: &Window, text: &str) -> bool {
    strings(window).iter().any(|s| s.contains(text))
}

fn wait(window: &mut Window, what: &str, mut until: impl FnMut(&Window) -> bool) {
    let deadline = Instant::now() + BOUND;
    loop {
        window.step();
        if until(window) {
            // One more frame, so that what appeared is laid out and can be clicked.
            window.step();
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {what}: {:?}",
            strings(window)
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn wait_for(window: &mut Window, label: &str) {
    wait(window, label, |w| w.query_by_label(label).is_some());
}

fn enabled(window: &Window, label: &str) -> bool {
    window
        .query_by_label(label)
        .is_some_and(|node| !node.accesskit_node().is_disabled())
}

/// A window connected to `gateway`, with SIM-001 selected.
fn connected_sized(gateway: &Gateway, size: Vec2, step_dt: f32) -> (Window, TempDir) {
    let dir = TempDir::new().unwrap();
    let app = TickBrewApp::new(CliConfig {
        server: gateway.url.clone(),
        token: Some("dev-alice".to_owned()),
        workspace_path: Some(dir.path().join("main.json")),
        help: false,
    });
    let mut window = harness(app, size, step_dt);
    wait(&mut window, "the CLX button of SIM-001", |w| {
        enabled(w, "Panic close SIM-001")
    });
    (window, dir)
}

fn connected(gateway: &Gateway) -> (Window, TempDir) {
    connected_sized(gateway, vec2(1440.0, 900.0), 0.25)
}

fn open_confirmation(window: &mut Window) {
    window.get_by_label("Panic close SIM-001").click();
    wait_for(window, "Cancel");
}

fn confirm(window: &mut Window) {
    open_confirmation(window);
    window.get_by_label("Close everything").click();
    window.step();
}

fn settle(window: &mut Window) {
    for _ in 0..20 {
        window.step();
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn the_button_needs_a_connected_account_and_says_why() {
    let dir = TempDir::new().unwrap();
    let state = AppState::from_workspace_file(
        dir.path().join("main.json"),
        CliConfig {
            server: "http://127.0.0.1:7600".to_owned(),
            token: None,
            workspace_path: None,
            help: false,
        },
    );
    let mut window = harness(TickBrewApp::with_state(state), vec2(1440.0, 900.0), 0.25);
    window.run();
    assert!(window.query_by_label("Panic close").is_some());
    assert!(!enabled(&window, "Panic close"));
    window.state_mut().dispatch(Action::CloseConnectForm);
    window.run();
    window.get_by_label("Panic close").hover();
    window.run();
    assert!(
        shows(&window, "needs a connected account"),
        "{:?}",
        strings(&window)
    );
}

#[test]
fn the_confirmation_states_the_account_and_the_scope_of_its_authority() {
    for (authority, scope, close) in [
        ("full", FULL, "Close everything"),
        ("own", OWN, "Close TickBrew's"),
        ("something else", EITHER, "Close everything"),
    ] {
        let gateway = Gateway::start();
        gateway.settings("on", authority);
        let (mut window, _dir) = connected(&gateway);
        open_confirmation(&mut window);

        assert!(window.query_by_label(close).is_some(), "{authority}");
        for text in [
            "Panic close SIM-001?",
            scope,
            "TickBrew",
            "sim",
            "SIM-001",
            "does not know how many working orders and open positions",
        ] {
            assert!(
                shows(&window, text),
                "{authority} {text}: {:?}",
                strings(&window)
            );
        }
        for other in [FULL, OWN, EITHER] {
            assert_eq!(shows(&window, other), other == scope, "{authority} {other}");
        }
        assert!(window.get_by_label("Cancel").accesskit_node().is_focused());
        assert!(!enabled(&window, "Panic close SIM-001"));
        assert!(gateway.posts().is_empty());
    }
}

#[test]
fn settings_that_cannot_be_read_ask_and_explain_both_scopes() {
    let gateway = Gateway::start();
    let (mut window, _dir) = connected(&gateway);
    open_confirmation(&mut window);
    assert!(shows(&window, EITHER));
    assert!(gateway.posts().is_empty());
}

/// A state connected to nothing, with SIM-001 selected, for a window without a Gateway.
fn offline_state(dir: &TempDir) -> AppState {
    let mut state = AppState::from_workspace_file(
        dir.path().join("main.json"),
        CliConfig {
            server: "http://127.0.0.1:7600".to_owned(),
            token: Some("t".to_owned()),
            workspace_path: None,
            help: false,
        },
    );
    state.show_connect_form = false;
    state.connection = ConnectionState::Connected {
        server: "http://127.0.0.1:7600".to_owned(),
        user: "alice".to_owned(),
    };
    state.accounts = vec![tickbrew_client::state::AccountOption {
        path: A.to_owned(),
        title: "SIM-001".to_owned(),
        broker: None,
        environment: None,
        currency: None,
    }];
    state.selected_account = Some(A.to_owned());
    state
}

#[test]
fn the_confirmation_counts_what_the_client_knows() {
    let dir = TempDir::new().unwrap();
    let mut state = offline_state(&dir);
    let mut store = AccountStore::new(A);
    let order = |id: &str, state: &str| {
        json!({"command_id": id, "path": A, "symbol": "SYN", "side": "buy", "order_type": "limit",
               "quantity": "1", "state": state, "history": []})
    };
    for (stream, message) in [
        (
            AccountStream::Orders,
            json!({"type": "snapshot", "orders": [order("1", "accepted"), order("2", "filled")]}),
        ),
        (
            AccountStream::ExternalOrders,
            json!({"type": "snapshot", "external_orders": []}),
        ),
        (
            AccountStream::Positions,
            json!({"type": "snapshot", "positions": [
                {"position_id": "P-1", "path": A, "symbol": "SYN", "state": "open", "ts_opened": 1, "ts_event": 1},
                {"position_id": "P-2", "path": A, "symbol": "SYN", "state": "open", "ts_opened": 2, "ts_event": 2},
                {"position_id": "P-3", "path": A, "symbol": "SYN", "state": "closed", "ts_opened": 3, "ts_event": 3}]}),
        ),
    ] {
        store.apply(stream, WatchEvent::Message(message));
    }
    state.set_live_data(LiveData {
        account_path: Some(A.to_owned()),
        account_view: Some(store.view()),
        ..LiveData::default()
    });
    let mut window = harness(TickBrewApp::with_state(state), vec2(1440.0, 900.0), 0.25);
    window.run();
    open_confirmation(&mut window);
    assert!(
        shows(&window, "1 working order and 2 open positions"),
        "{:?}",
        strings(&window)
    );
}

#[test]
fn cancel_escape_and_enter_send_nothing() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);
    for way in ["cancel", "escape", "enter"] {
        open_confirmation(&mut window);
        match way {
            "cancel" => window.get_by_label("Cancel").click(),
            "escape" => window.key_press(Key::Escape),
            // Enter, held: the focus is on Cancel.
            _ => {
                for _ in 0..4 {
                    window.key_down(Key::Enter);
                    window.step();
                }
                window.key_up(Key::Enter);
            }
        }
        settle(&mut window);
        assert!(window.query_by_label("Cancel").is_none(), "{way}");
        assert!(enabled(&window, "Panic close SIM-001"), "{way}");
        assert!(gateway.posts().is_empty(), "{way}");
    }
}

#[test]
fn one_confirmation_sends_one_panic_close_and_the_button_says_it_is_closing() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let release = gateway.hold(report(json!({})));
    let (mut window, _dir) = connected(&gateway);
    open_confirmation(&mut window);
    window.get_by_label("Close everything").click();
    window.get_by_label("Close everything").click();
    window.step();
    wait(&mut window, "the POST", |_| !gateway.posts().is_empty());

    assert!(window.query_by_label("Close everything").is_none());
    assert!(!enabled(&window, "Panic close SIM-001"));
    assert!(shows(&window, "Closing... "), "{:?}", strings(&window));
    window.get_by_label("Panic close SIM-001").click();
    std::thread::sleep(Duration::from_millis(1100));
    settle(&mut window);
    assert!(shows(&window, "Closing... 1s"), "{:?}", strings(&window));

    let posts = gateway.posts();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].0, A);
    assert_eq!(posts[0].1["op"], "panic_close");
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
    assert!(shows(&window, "There was nothing to close."));
    assert!(enabled(&window, "Panic close SIM-001"));
    assert!(!shows(&window, "Closing... "));
}

#[test]
fn with_warnings_off_a_click_sends_at_once_and_a_double_click_still_sends_one() {
    let gateway = Gateway::start();
    gateway.settings("off", "full");
    // Short frames, so that the second click is the second of a double click although the first one has finished.
    let (mut window, _dir) = connected_sized(&gateway, vec2(1440.0, 900.0), 0.01);
    window.get_by_label("Panic close SIM-001").click();
    wait_for(&mut window, "Panic close of SIM-001: Done");
    assert!(window.query_by_label("Cancel").is_none());
    // Nor is the third, or any after it.
    for _ in 0..3 {
        window.get_by_label("Panic close SIM-001").click();
        settle(&mut window);
        assert_eq!(gateway.posts().len(), 1);
    }

    // Later, a click is a new panic close with its own id.
    for _ in 0..40 {
        window.step();
    }
    let release = gateway.hold(report(json!({})));
    window.get_by_label("Panic close SIM-001").click();
    wait(&mut window, "the second POST", |_| {
        gateway.posts().len() == 2
    });
    assert!(
        window
            .query_by_label("Panic close of SIM-001: Done")
            .is_none(),
        "an older result is not the answer of a new one"
    );
    let posts = gateway.posts();
    assert_ne!(posts[0].1["command_id"], posts[1].1["command_id"]);
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
}

#[test]
fn a_key_held_on_the_button_sends_one() {
    let gateway = Gateway::start();
    gateway.settings("off", "full");
    let (mut window, _dir) = connected(&gateway);
    window.get_by_label("Panic close SIM-001").focus();
    window.step();
    window.key_down(Key::Enter);
    wait_for(&mut window, "Panic close of SIM-001: Done");
    for _ in 0..5 {
        window.key_down(Key::Enter);
        window.step();
        settle(&mut window);
    }
    window.key_up(Key::Enter);
    assert_eq!(gateway.posts().len(), 1);
}

#[test]
fn a_held_key_with_focus_back_on_the_button_sends_one_and_a_new_press_sends_a_second() {
    let gateway = Gateway::start();
    gateway.settings("off", "full");
    let (mut window, _dir) = connected(&gateway);
    window.get_by_label("Panic close SIM-001").focus();
    window.step();
    window.key_down(Key::Enter);
    wait_for(&mut window, "Panic close of SIM-001: Done");

    // Put focus back on the button with Enter still down, reproducing the state when settings and POST finish in one
    // poll before the button is drawn disabled.
    window.get_by_label("Panic close SIM-001").focus();
    window.step();
    assert!(
        window
            .get_by_label("Panic close SIM-001")
            .accesskit_node()
            .is_focused()
    );
    for _ in 0..5 {
        window.key_down(Key::Enter);
        window.step();
        settle(&mut window);
    }
    assert_eq!(gateway.posts().len(), 1);

    // Releasing the key and pressing it again sends a second panic close.
    window.key_up(Key::Enter);
    window.step();
    let release = gateway.hold(report(json!({})));
    window.key_down(Key::Enter);
    window.step();
    window.key_up(Key::Enter);
    wait(&mut window, "the second POST", |_| {
        gateway.posts().len() == 2
    });
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
}

#[test]
fn a_held_key_in_the_confirmation_neither_cancels_nor_confirms_by_repeat() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);
    window.get_by_label("Panic close SIM-001").focus();
    window.step();
    window.key_down(Key::Enter);
    wait_for(&mut window, "Cancel");
    assert!(window.get_by_label("Cancel").accesskit_node().is_focused());
    for _ in 0..3 {
        window.key_down(Key::Enter);
        window.step();
    }
    assert!(window.query_by_label("Cancel").is_some());
    assert!(gateway.posts().is_empty());

    window.get_by_label("Close everything").focus();
    window.step();
    assert!(
        window
            .get_by_label("Close everything")
            .accesskit_node()
            .is_focused()
    );
    for _ in 0..3 {
        window.key_down(Key::Enter);
        window.step();
    }
    assert!(window.query_by_label("Close everything").is_some());
    assert!(gateway.posts().is_empty());

    window.key_up(Key::Enter);
    window.step();
    let release = gateway.hold(report(json!({})));
    window.key_down(Key::Enter);
    window.step();
    window.key_up(Key::Enter);
    wait(&mut window, "the confirmed POST", |_| {
        gateway.posts().len() == 1
    });
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
}

#[test]
fn pointer_and_accesskit_clicks_work_while_a_key_is_held() {
    let gateway = Gateway::start();
    gateway.settings("off", "full");
    let (mut window, _dir) = connected(&gateway);
    window.key_down(Key::A);
    window.step();

    let release = gateway.hold(report(json!({})));
    window.get_by_label("Panic close SIM-001").click();
    wait(&mut window, "the pointer POST", |_| {
        gateway.posts().len() == 1
    });
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");

    let release = gateway.hold(report(json!({})));
    window.get_by_label("Panic close SIM-001").click_accesskit();
    wait(&mut window, "the AccessKit POST", |_| {
        gateway.posts().len() == 2
    });
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
    window.key_up(Key::A);
}

#[test]
fn an_account_or_a_session_changed_with_the_confirmation_open_sends_nothing() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);
    for change in [Action::SelectAccount(B.to_owned()), Action::RetryConnect] {
        wait(&mut window, "SIM-001 again", |w| {
            enabled(w, "Panic close SIM-001") || enabled(w, "Panic close SIM-002")
        });
        window
            .state_mut()
            .dispatch(Action::SelectAccount(A.to_owned()));
        settle(&mut window);
        open_confirmation(&mut window);
        window.state_mut().dispatch(change);
        settle(&mut window);
        assert!(window.query_by_label("Cancel").is_none());
        assert!(window.query_by_label("Close everything").is_none());
        assert!(gateway.posts().is_empty());
    }
}

/// Reconnects to the same server, user and account, and returns once the new session is connected without the window
/// having taken a frame.
fn reconnect_between_frames(window: &mut Window, gateway: &Gateway) {
    let before = gateway.sessions();
    window.state_mut().dispatch(Action::RetryConnect);
    let deadline = Instant::now() + BOUND;
    while gateway.sessions() == before {
        assert!(Instant::now() < deadline, "the new session did not connect");
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(200));
}

#[test]
fn a_reconnection_within_one_frame_gives_up_the_confirmation() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);
    open_confirmation(&mut window);
    reconnect_between_frames(&mut window, &gateway);
    window.step();
    assert!(
        shows(&window, "Gateway connected"),
        "{:?}",
        strings(&window)
    );
    window.step();
    assert!(window.query_by_label("Cancel").is_none());
    assert!(window.query_by_label("Close everything").is_none());
    assert!(enabled(&window, "Panic close SIM-001"));
    assert!(gateway.posts().is_empty());
}

#[test]
fn a_reconnection_within_one_frame_gives_up_the_reading_of_the_settings() {
    let gateway = Gateway::start();
    // Settings that would send at once.
    gateway.settings("off", "full");
    let (mut window, _dir) = connected(&gateway);
    let release = gateway.hold_settings();
    window.get_by_label("Panic close SIM-001").click();
    wait(&mut window, "the settings to be read", |w| {
        shows(w, "Reading...")
    });
    reconnect_between_frames(&mut window, &gateway);
    release.send(()).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    settle(&mut window);
    assert!(gateway.posts().is_empty());
    assert!(window.query_by_label("Cancel").is_none());
    assert!(!shows(&window, "Reading..."));
    assert!(enabled(&window, "Panic close SIM-001"));
}

#[test]
fn ending_the_application_while_it_runs_waits_for_the_answer_at_most_two_seconds() {
    fn end(window: &mut Window) -> Duration {
        let start = Instant::now();
        eframe::App::on_exit(window.state_mut(), None);
        start.elapsed()
    }
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);
    assert!(
        end(&mut window) < Duration::from_millis(500),
        "nothing runs"
    );

    let release = gateway.hold(report(json!({})));
    confirm(&mut window);
    wait(&mut window, "the POST", |_| !gateway.posts().is_empty());
    let answering = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(300));
        release.send(()).unwrap();
    });
    let waited = end(&mut window);
    answering.join().unwrap();
    assert!(waited >= Duration::from_millis(300), "{waited:?}");
    assert!(waited < Duration::from_millis(1900), "{waited:?}");

    // Without an answer the exit does not wait for ever.
    let (mut window, _dir) = connected(&gateway);
    let release = gateway.hold(report(json!({})));
    confirm(&mut window);
    wait(&mut window, "the second POST", |_| {
        gateway.posts().len() == 2
    });
    let waited = end(&mut window);
    assert!(waited >= Duration::from_secs(2), "{waited:?}");
    assert!(waited < Duration::from_secs(4), "{waited:?}");
    drop(release);
}

fn command_id(gateway: &Gateway, post: usize) -> String {
    gateway.posts()[post].1["command_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn dismiss(window: &mut Window, label: &str) {
    window.get_by_label("Dismiss result").click();
    wait(window, "the panel to leave", |w| {
        w.query_by_label(label).is_none()
    });
}

#[test]
fn an_answer_is_kept_by_server_user_and_account() {
    let first = Gateway::start();
    first.settings("off", "full");
    first.answer(Answer::Drop);
    let second = Gateway::start();
    second.settings("off", "full");
    let (mut window, _dir) = connected(&first);
    window.get_by_label("Panic close SIM-001").click();
    wait_for(&mut window, "Panic close of SIM-001: Outcome unknown");
    assert!(!shows(&window, "as alice on"), "{:?}", strings(&window));

    window.state_mut().dispatch(Action::SubmitConnect {
        server: second.url.clone(),
        token: "dev-alice".to_owned(),
    });
    let connected_to_second = format!("Gateway connected · alice @ {}", second.url);
    wait(&mut window, "the second Gateway", |w| {
        shows(w, &connected_to_second) && enabled(w, "Panic close SIM-001")
    });
    // The same account path, but the answer is the first Gateway's, and it says so.
    let elsewhere = format!(
        "Panic close of SIM-001 as alice on {}: Outcome unknown",
        first.url
    );
    wait_for(&mut window, &elsewhere);
    assert!(
        window
            .query_by_label("Panic close of SIM-001: Outcome unknown")
            .is_none()
    );
    let painted = format!(
        "Panic close of SIM-001 · TickBrew · sim · as alice on {}",
        first.url
    );
    assert!(shows(&window, &painted), "{:?}", strings(&window));

    window.get_by_label("Panic close SIM-001").click();
    wait_for(&mut window, "Panic close of SIM-001: Done");
    assert!(!shows(&window, "as alice on"), "{:?}", strings(&window));
    dismiss(&mut window, "Panic close of SIM-001: Done");
    wait_for(&mut window, &elsewhere);
    assert!(shows(&window, &command_id(&first, 0)));
}

#[test]
fn only_an_answered_panic_close_replaces_an_unknown_answer() {
    const UNKNOWN: &str = "Panic close of SIM-001: Outcome unknown";
    let refusal = json!({"error": {"code": "forbidden", "message": "said so"}}).to_string();
    let incomplete = report(json!({"complete": false}));
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);

    // Both ways of not knowing: no answer, and an answer that says it is incomplete.
    for lost in [Answer::Drop, Answer::Reply(200, incomplete)] {
        gateway.answer(lost);
        let sent = gateway.posts().len();
        confirm(&mut window);
        wait_for(&mut window, UNKNOWN);
        let id = command_id(&gateway, sent);

        gateway.answer(Answer::Reply(403, refusal.clone()));
        confirm(&mut window);
        wait_for(&mut window, "Panic close of SIM-001: Refused");
        assert!(window.query_by_label(UNKNOWN).is_none());
        dismiss(&mut window, "Panic close of SIM-001: Refused");
        wait_for(&mut window, UNKNOWN);
        assert!(shows(&window, &id), "{:?}", strings(&window));

        // An answer replaces it.
        confirm(&mut window);
        wait_for(&mut window, "Panic close of SIM-001: Done");
        dismiss(&mut window, "Panic close of SIM-001: Done");
        assert!(window.query_by_label("Dismiss result").is_none());
    }

    // Nothing sent does not delete it either.
    gateway.answer(Answer::Drop);
    let sent = gateway.posts().len();
    confirm(&mut window);
    wait_for(&mut window, UNKNOWN);
    let id = command_id(&gateway, sent);
    gateway.stop();
    confirm(&mut window);
    wait_for(&mut window, "Panic close of SIM-001: Nothing was sent");
    dismiss(&mut window, "Panic close of SIM-001: Nothing was sent");
    wait_for(&mut window, UNKNOWN);
    assert!(shows(&window, &id), "{:?}", strings(&window));
}

#[test]
fn each_verdict_has_its_panel() {
    let error = |code: &str| json!({"error": {"code": code, "message": "said so"}}).to_string();
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected(&gateway);
    let cases: Vec<(Answer, &str, Vec<&str>)> = vec![
        (
            Answer::Reply(
                200,
                report(json!({"results": [row("order", "O-1", "canceled"),
                                          row("position", "P-1", "closed")]})),
            ),
            "Done",
            vec!["order SYN O-1: canceled", "position SYN P-1: closed"],
        ),
        (
            Answer::Reply(
                200,
                report(json!({"results": [row("position", "P-7", "left_external")]})),
            ),
            "Done",
            vec![
                "position SYN P-7: left_external",
                "1 item opened outside TickBrew was left open",
            ],
        ),
        (
            Answer::Reply(
                200,
                report(json!({"results": [
                    {"target": "position", "target_id": "P-2", "symbol": "SYN", "outcome": "rejected",
                     "reason": "market closed"}]})),
            ),
            "Not everything closed",
            vec!["position SYN P-2: rejected, market closed", "still open"],
        ),
        (
            Answer::Reply(
                200,
                report(json!({
                    "complete": false,
                    "reason": "accounts not checked",
                    "results": [row("order", "O-9", "unknown")],
                    "incomplete_accounts": [{"account": "$ACCOUNT", "reason": "catching_up"}]
                })),
            ),
            "Outcome unknown",
            vec![
                "Could not be checked: adapter:/sim/TickBrew/sim/SIM-001 (catching_up)",
                "order SYN O-9: unknown",
                "accounts not checked",
                "nothing was resent",
                "Check the positions and orders",
            ],
        ),
        (
            Answer::Drop,
            "Outcome unknown",
            vec!["nothing was resent", "Check the positions and orders"],
        ),
        (
            Answer::Reply(403, error("forbidden")),
            "Refused",
            vec!["forbidden", "said so", "Nothing was done"],
        ),
    ];
    for (answer, verdict, texts) in cases {
        gateway.answer(answer);
        let sent = gateway.posts().len();
        confirm(&mut window);
        let label = format!("Panic close of SIM-001: {verdict}");
        wait_for(&mut window, &label);
        for text in texts {
            assert!(
                shows(&window, text),
                "{verdict} {text}: {:?}",
                strings(&window)
            );
        }
        let id = gateway.posts()[sent].1["command_id"]
            .as_str()
            .unwrap()
            .to_owned();
        if verdict == "Outcome unknown" {
            assert!(shows(&window, &id), "{:?}", strings(&window));
            window.get_by_label("Copy command id").click();
            window.step();
            assert!(
                window
                    .output()
                    .platform_output
                    .commands
                    .iter()
                    .any(|c| matches!(c, egui::OutputCommand::CopyText(text) if *text == id)),
                "the command id is copied"
            );
        } else {
            assert!(window.query_by_label("Copy command id").is_none());
        }
        // The panel leaves the button free.
        assert!(enabled(&window, "Panic close SIM-001"));
        let button = window.get_by_label("Panic close SIM-001").rect();
        let dismiss = window.get_by_label("Dismiss result").rect();
        assert!(dismiss.top() > button.bottom(), "{dismiss:?} {button:?}");
        window.get_by_label("Dismiss result").click();
        wait(&mut window, "the panel to leave", |w| {
            w.query_by_label(&label).is_none()
        });
    }
}

#[test]
fn a_gateway_that_is_gone_means_nothing_was_sent() {
    let gateway = Gateway::start();
    gateway.settings("off", "full");
    let (mut window, _dir) = connected(&gateway);
    gateway.stop();
    // The settings cannot be read, so it asks although they said off.
    confirm(&mut window);
    wait_for(&mut window, "Panic close of SIM-001: Nothing was sent");
    assert!(shows(&window, "Nothing was done"));
    assert!(shows(&window, "cannot connect"));
    assert!(window.query_by_label("Copy command id").is_none());
}

#[test]
fn a_running_panic_close_survives_the_account_and_the_session_and_its_result_keeps_its_name() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let release = gateway.hold(report(json!({})));
    let (mut window, _dir) = connected(&gateway);
    confirm(&mut window);
    wait(&mut window, "the POST", |_| !gateway.posts().is_empty());

    window
        .state_mut()
        .dispatch(Action::SelectAccount(B.to_owned()));
    settle(&mut window);
    assert!(!enabled(&window, "Panic close SIM-001"));
    assert!(shows(&window, "Closing... "));
    window.state_mut().dispatch(Action::RetryConnect);
    settle(&mut window);
    assert!(shows(&window, "Closing... "));

    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
    window
        .state_mut()
        .dispatch(Action::SelectAccount(B.to_owned()));
    wait(&mut window, "the button of SIM-002", |w| {
        enabled(w, "Panic close SIM-002")
    });
    assert!(
        window
            .query_by_label("Panic close of SIM-001: Done")
            .is_some()
    );
    assert!(
        window
            .query_by_label("Panic close of SIM-002: Done")
            .is_none()
    );
    assert_eq!(gateway.posts().len(), 1);
}

#[test]
fn closing_the_window_while_it_runs_asks_first() {
    fn close(window: &mut Window) -> Vec<ViewportCommand> {
        window
            .input_mut()
            .viewports
            .entry(ViewportId::ROOT)
            .or_default()
            .events
            .push(ViewportEvent::Close);
        window.step();
        let commands = window.output().viewport_output[&ViewportId::ROOT]
            .commands
            .clone();
        window
            .input_mut()
            .viewports
            .entry(ViewportId::ROOT)
            .or_default()
            .events
            .clear();
        commands
    }
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let release = gateway.hold(report(json!({})));
    let (mut window, _dir) = connected(&gateway);
    assert!(!close(&mut window).contains(&ViewportCommand::CancelClose));
    confirm(&mut window);

    assert!(close(&mut window).contains(&ViewportCommand::CancelClose));
    wait_for(&mut window, "Keep open");
    for text in [
        "The request was handed over and is not withdrawn.",
        "its result will not be shown here: check the positions and orders of this account.",
    ] {
        assert!(shows(&window, text), "{text}: {:?}", strings(&window));
    }
    assert!(!shows(&window, "goes on with it"), "{:?}", strings(&window));
    window.get_by_label("Keep open").click();
    wait(&mut window, "the question to leave", |w| {
        w.query_by_label("Keep open").is_none()
    });

    close(&mut window);
    wait_for(&mut window, "Close anyway");
    window.get_by_label("Close anyway").click();
    window.step();
    assert!(
        window.output().viewport_output[&ViewportId::ROOT]
            .commands
            .contains(&ViewportCommand::Close)
    );
    assert!(!close(&mut window).contains(&ViewportCommand::CancelClose));
    release.send(()).unwrap();
}

#[test]
fn the_button_is_whole_and_clickable_at_the_minimum_width_in_every_state() {
    let gateway = Gateway::start();
    gateway.settings("on", "full");
    let (mut window, _dir) = connected_sized(&gateway, vec2(960.0, 600.0), 0.25);
    let screen = Rect::from_min_size(egui::Pos2::ZERO, vec2(960.0, 600.0));
    let button = window.get_by_label("Panic close SIM-001").rect();
    assert!(screen.contains_rect(button), "{button:?}");
    for other in [
        "Account selector",
        "Gateway Connected",
        "Add module",
        "Switch theme",
    ] {
        let rect = window.get_by_label(other).rect();
        assert!(!button.intersects(rect), "{other} {rect:?} {button:?}");
    }
    for cover in [
        Action::OpenConnectForm,
        Action::OpenSymbolSearch(SymbolSearchTarget::BindLinkGroup {
            group_id: "A".to_owned(),
        }),
    ] {
        window.state_mut().dispatch(cover);
        settle(&mut window);
        open_confirmation(&mut window);
        assert!(!window.state().state().show_connect_form);
        assert!(window.state().state().symbol_search.is_none());
        window.get_by_label("Cancel").click();
        settle(&mut window);
    }
    assert!(gateway.posts().is_empty());
}

/// The button named `name` is inside a window of the minimum size and covers none of the top bar's other controls.
fn assert_whole(window: &Window, name: &str, others: &[&str]) {
    let screen = Rect::from_min_size(egui::Pos2::ZERO, vec2(960.0, 600.0));
    let button = window.get_by_label(name).rect();
    assert!(screen.contains_rect(button), "{name}: {button:?}");
    for other in ["Account selector", "Add module", "Switch theme"]
        .iter()
        .chain(others)
    {
        let rect = window.get_by_label(other).rect();
        assert!(screen.contains_rect(rect), "{other} {rect:?}");
        assert!(!button.intersects(rect), "{other} {rect:?} {button:?}");
    }
}

#[test]
fn the_button_is_whole_at_the_minimum_width_disconnected_reading_and_running() {
    let size = vec2(960.0, 600.0);
    let dir = TempDir::new().unwrap();
    let state = AppState::from_workspace_file(
        dir.path().join("main.json"),
        CliConfig {
            server: "http://127.0.0.1:7600".to_owned(),
            token: None,
            workspace_path: None,
            help: false,
        },
    );
    let mut window = harness(TickBrewApp::with_state(state), size, 0.25);
    window.run();
    window.state_mut().dispatch(Action::CloseConnectForm);
    window.run();
    assert!(!enabled(&window, "Panic close"));
    assert_whole(&window, "Panic close", &["Gateway Offline"]);

    let gateway = Gateway::start();
    gateway.settings("off", "full");
    let (mut window, _dir) = connected_sized(&gateway, size, 0.25);
    let release = gateway.hold_settings();
    let answer = gateway.hold(report(json!({})));
    window.get_by_label("Panic close SIM-001").click();
    wait(&mut window, "the settings to be read", |w| {
        shows(w, "Reading...")
    });
    assert_whole(&window, "Panic close SIM-001", &["Gateway Connected"]);
    release.send(()).unwrap();
    wait(&mut window, "the POST", |w| {
        !gateway.posts().is_empty() && shows(w, "Closing... ")
    });
    assert_whole(&window, "Panic close SIM-001", &["Gateway Connected"]);
    answer.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-001: Done");
}

#[test]
fn the_button_is_whole_at_the_minimum_width_with_a_link_badge_and_with_the_gateway_lost() {
    let link = |state: &str| {
        WatchEvent::Message(
            json!({"type": "link", "path": A, "state": state, "connected": false,
                                   "ts_event": 1}),
        )
    };
    let lost = || WatchEvent::Resyncing {
        cause: ClientError::ServerClosed,
        wait: Duration::from_secs(1),
    };
    let dir = TempDir::new().unwrap();
    let mut venue = AccountStore::new(A);
    venue.apply(AccountStream::Link, link("catching_up"));
    let mut gone = AccountStore::new(A);
    for stream in [
        AccountStream::Orders,
        AccountStream::Positions,
        AccountStream::Balance,
        AccountStream::Link,
    ] {
        gone.apply(stream, lost());
    }
    for (store, badge, gateway) in [
        (venue, "Account link: catching_up", "Gateway Connected"),
        (gone, "Account link: Gateway lost", "Gateway Link lost"),
    ] {
        let mut state = offline_state(&dir);
        state.set_live_data(LiveData {
            account_path: Some(A.to_owned()),
            account_view: Some(store.view()),
            ..LiveData::default()
        });
        let mut window = harness(TickBrewApp::with_state(state), vec2(960.0, 600.0), 0.25);
        window.run();
        assert_whole(&window, "Panic close SIM-001", &[badge, gateway]);
    }
}

#[test]
fn an_undismissed_result_survives_the_panic_close_of_another_account() {
    let gateway = Gateway::start();
    gateway.settings("off", "full");
    gateway.answer(Answer::Drop);
    let release = gateway.hold(report(json!({})));
    let (mut window, _dir) = connected(&gateway);
    window.get_by_label("Panic close SIM-001").click();
    wait_for(&mut window, "Panic close of SIM-001: Outcome unknown");

    window
        .state_mut()
        .dispatch(Action::SelectAccount(B.to_owned()));
    wait(&mut window, "the button of SIM-002", |w| {
        enabled(w, "Panic close SIM-002")
    });
    window.get_by_label("Panic close SIM-002").click();
    wait(&mut window, "the second POST", |_| {
        gateway.posts().len() == 2
    });
    // While SIM-002 is being closed, no older answer is on screen.
    assert!(window.query_by_label("Dismiss result").is_none());
    release.send(()).unwrap();
    wait_for(&mut window, "Panic close of SIM-002: Done");
    assert!(
        window
            .query_by_label("Panic close of SIM-001: Outcome unknown")
            .is_none()
    );
    window.get_by_label("Dismiss result").click();
    wait_for(&mut window, "Panic close of SIM-001: Outcome unknown");
    window.get_by_label("Dismiss result").click();
    wait(&mut window, "no panel", |w| {
        w.query_by_label("Dismiss result").is_none()
    });
}
