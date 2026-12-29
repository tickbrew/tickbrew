//! TickBrew engine: NautilusTrader `LiveNode` (sandbox) behind the v1 NDJSON Unix-socket protocol.
//!
//! NautilusTrader is the only authority for order state; the engine translates its events and never invents
//! them. See `docs/protocol-v1.md`.

#[cfg(not(unix))]
compile_error!("tickbrew-engine v1 requires a Unix target (Unix domain sockets)");

pub mod args;
mod catch_up;
pub mod identity;
pub mod netting;
mod netting_algorithm;
pub mod node;
pub mod server;
pub mod settings;
pub mod synth;
pub mod virtual_position;

use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Context;
use args::Args;
use synth::{Grid, QuoteSource};
use tickbrew_proto::config::EngineConfig;
use tokio::sync::{mpsc, oneshot};

type SetupOutcome = Result<Result<Setup, anyhow::Error>, String>;

/// Maximum time to wait for `setup` after a stop signal or stdin EOF arrives while `setup` is
/// still running: long enough for normal file/configuration validation to finish and report a
/// configuration (2) or startup I/O (1) error instead of masking it as 0, while short enough that
/// a blocked path (such as a FIFO with no writer) still exits promptly with 0.
const SETUP_STOP_GRACE: Duration = Duration::from_secs(1);

#[allow(dead_code)]
enum HeldLock {
    PendingSetup(oneshot::Receiver<SetupOutcome>),
    Settings(settings::SettingsStore),
    Shared(Arc<server::Shared>),
}

/// Holds the settings-file lock alive until dropped (or until `std::process::exit` terminates the
/// process). Callers of [`run`] keep this value in scope across `std::process::exit`.
pub struct SettingsLock(#[allow(dead_code)] HeldLock);

impl SettingsLock {
    fn from_pending_setup(rx: oneshot::Receiver<SetupOutcome>) -> Self {
        Self(HeldLock::PendingSetup(rx))
    }

    fn from_settings(settings: settings::SettingsStore) -> Self {
        Self(HeldLock::Settings(settings))
    }

    fn from_shared(shared: Arc<server::Shared>) -> Self {
        Self(HeldLock::Shared(shared))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdinState {
    BeforeBind,
    EofBeforeBind,
    Bound,
}

fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

/// Returns `true` when an I/O error requires human intervention (exit status 2) rather than a
/// transient condition that may pass by itself (exit status 1).
pub fn is_permanent_io_error(err: &std::io::Error) -> bool {
    use std::io::ErrorKind;
    matches!(
        err.kind(),
        ErrorKind::InvalidInput
            | ErrorKind::InvalidData
            | ErrorKind::NotFound
            | ErrorKind::NotADirectory
            | ErrorKind::IsADirectory
            | ErrorKind::PermissionDenied
            | ErrorKind::ReadOnlyFilesystem
    ) || matches!(
        err.raw_os_error(),
        Some(code)
            if code == rustix::io::Errno::NAMETOOLONG.raw_os_error()
                || code == rustix::io::Errno::LOOP.raw_os_error()
    )
}

/// Everything the engine derives from its command line before it opens the socket.
struct Setup {
    config: EngineConfig,
    settings: settings::SettingsStore,
    sources: Vec<QuoteSource>,
    ctrader: Vec<node::CtraderStart>,
}

/// Reads and validates `--config` (the development configuration when absent) and builds one quote source per
/// instrument: instrument number `i` walks with seed `seed + i` unless `--script` replays it. `Err` is a
/// configuration or usage problem (exit status 2); script file problems, a settings file another engine holds and an
/// I/O error on `--config` or the settings that is not permanent are plain errors (exit status 1).
fn setup(args: &Args) -> Result<Result<Setup, anyhow::Error>, String> {
    let config = match &args.config {
        Some(path) => {
            let text = match std::fs::read_to_string(path) {
                Ok(text) => text,
                Err(e) => {
                    let doing = format!("reading {}", path.display());
                    return match settings::LoadError::io(doing, e) {
                        e @ settings::LoadError::Transient(_) => Ok(Err(e.into())),
                        e => Err(e.to_string()),
                    };
                }
            };
            serde_json::from_str::<EngineConfig>(&text)
                .map_err(|e| format!("parsing {}: {e}", path.display()))?
        }
        None => EngineConfig::dev(),
    };
    config
        .validate()
        .map_err(|e| format!("invalid configuration: {e}"))?;
    node::check_currencies(&config).map_err(|e| format!("invalid configuration: {e}"))?;
    node::check_nautilus(&config).map_err(|e| format!("invalid configuration: {e}"))?;
    // The credentials files are read here, by the engine alone: a file that is not a demo file, is open to
    // others or cannot be read is a configuration error (exit status 2) before the socket is opened.
    let mut ctrader = Vec::new();
    // The URL allow-list (S2) is checked before any credentials are read: a refused URL is a configuration error.
    for (n, entry) in config.ctrader.iter().enumerate() {
        if let Some(url) = &entry.url {
            tickbrew_ctrader::url::validate_url(url)
                .map_err(|e| format!("invalid configuration: ctrader[{n}].url: {e}"))?;
        }
    }
    for entry in &config.ctrader {
        let credentials =
            tickbrew_ctrader::credentials::load(std::path::Path::new(&entry.credentials))
                .map_err(|e| format!("invalid configuration: ctrader {}: {e}", entry.id))?;
        ctrader.push(node::CtraderStart {
            config: entry.clone(),
            credentials,
        });
    }
    for (symbol, _) in &args.scripts {
        if config.instrument(symbol).is_none() {
            return Err(format!("--script: unknown symbol {symbol:?}"));
        }
    }
    let settings = match settings::SettingsStore::load(
        args.settings_file.as_deref(),
        node::account_defs(&config).into_iter().map(|a| a.name),
    ) {
        Ok(settings) => settings,
        // Not a configuration error: it passes by itself, as when the other engine ends.
        Err(e @ settings::LoadError::Transient(_)) => return Ok(Err(e.into())),
        Err(e) => return Err(e.to_string()),
    };
    for account in node::account_defs(&config).iter().filter(|a| !a.ctrader) {
        node::check_settings_oms(
            account.oms,
            settings.get(&account.name).expect("configured account"),
        )
        .map_err(|(_, reason)| format!("account {}: {reason}", account.name))?;
    }
    let mut sources = Vec::new();
    for (i, instrument) in config.instruments.iter().enumerate() {
        let grid = Grid::new(instrument)?;
        let source = match args
            .scripts
            .iter()
            .rev()
            .find(|(s, _)| *s == instrument.symbol)
        {
            Some((_, path)) => {
                let text = match std::fs::read_to_string(path) {
                    Ok(text) => text,
                    Err(e) => {
                        return Ok(Err(
                            anyhow::Error::new(e).context(format!("reading {}", path.display()))
                        ));
                    }
                };
                match QuoteSource::script(&text, grid) {
                    Ok(source) => source,
                    Err(e) => {
                        return Ok(Err(anyhow::anyhow!("{}: {e}", path.display())));
                    }
                }
            }
            None => QuoteSource::walk(args.seed.wrapping_add(i as u64), grid),
        };
        sources.push(source);
    }
    Ok(Ok(Setup {
        settings,
        config,
        sources,
        ctrader,
    }))
}

/// Runs the engine until it must exit and returns the process exit status together with the
/// settings-file lock guard, which callers keep alive across `std::process::exit`.
pub async fn run(args: Args) -> (anyhow::Result<i32>, Option<SettingsLock>) {
    let started_at = unix_now_ns();
    let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();

    // SIGTERM and SIGINT are attended from the very start of `run` and reuse the exit channel.
    // The task stays alive through `stop_node` so extra signals during shutdown change nothing.
    let (mut sigterm, mut sigint) = match (
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .context("installing SIGTERM handler"),
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
            .context("installing SIGINT handler"),
    ) {
        (Ok(t), Ok(i)) => (t, i),
        (Err(e), _) | (_, Err(e)) => return (Err(e), None),
    };
    let sig_tx = exit_tx.clone();
    let signal_task = tokio::spawn(async move {
        loop {
            let received = tokio::select! {
                s = sigterm.recv() => s,
                s = sigint.recv() => s,
            };
            if received.is_none() {
                break;
            }
            let _ = sig_tx.send(0);
        }
    });

    // The end of the input is attended from the start: a parent that dies while the engine starts must not leave it
    // holding the settings file for as long as the startup takes. With `--outlive-parent`, EOF stops the engine
    // only until the socket is bound; the single decision lives behind `lifeline`.
    let lifeline = args
        .outlive_parent
        .then(|| Arc::new(Mutex::new(StdinState::BeforeBind)));
    if args.exit_on_stdin_eof {
        // A plain thread: a blocking read on stdin must not hold up the runtime.
        let eof_tx = exit_tx.clone();
        let lifeline = lifeline.clone();
        std::thread::spawn(move || {
            drain_until_eof(std::io::stdin());
            if let Some(lifeline) = lifeline {
                let mut state = lifeline.lock().unwrap_or_else(|e| e.into_inner());
                match *state {
                    StdinState::BeforeBind => {
                        *state = StdinState::EofBeforeBind;
                        drop(state);
                        let _ = eof_tx.send(0);
                    }
                    StdinState::Bound => {
                        drop(state);
                        eprintln!("tickbrew-engine: standard input closed; outliving parent");
                    }
                    StdinState::EofBeforeBind => {}
                }
            } else {
                let _ = eof_tx.send(0);
            }
        });
    }
    // Run blocking file I/O (`setup`) on a detached OS thread (never `spawn_blocking`, which would
    // be joined on runtime shutdown). If a signal or stdin EOF arrives while `setup` is running,
    // wait at most `SETUP_STOP_GRACE` for its outcome so configuration (2) and startup I/O (1)
    // errors are preserved, while a blocked path (such as a `--config`, settings, or `--script`
    // FIFO) still exits with 0. Extra signals during that wait are drained by `signal_task`.
    let (setup_tx, mut setup_rx) = oneshot::channel();
    let setup_args = args.clone();
    std::thread::spawn(move || {
        let _ = setup_tx.send(setup(&setup_args));
    });
    let (stopped_during_setup, setup_result) = tokio::select! {
        biased;
        _ = exit_rx.recv() => {
            match tokio::time::timeout(SETUP_STOP_GRACE, &mut setup_rx).await {
                Ok(res) => (true, res),
                Err(_) => {
                    signal_task.abort();
                    return (Ok(0), Some(SettingsLock::from_pending_setup(setup_rx)));
                }
            }
        }
        res = &mut setup_rx => (false, res),
    };
    let Setup {
        settings,
        config,
        sources,
        ctrader,
    } = match setup_result {
        Ok(Ok(Ok(setup))) => {
            if stopped_during_setup {
                signal_task.abort();
                return (Ok(0), Some(SettingsLock::from_settings(setup.settings)));
            }
            setup
        }
        Ok(Ok(Err(e))) => {
            signal_task.abort();
            return (Err(e), None);
        }
        Ok(Err(message)) => {
            eprintln!("tickbrew-engine: {message}");
            signal_task.abort();
            return (Ok(2), None);
        }
        Err(_) => {
            signal_task.abort();
            return (
                Err(anyhow::anyhow!("setup thread ended unexpectedly")),
                None,
            );
        }
    };
    let config_digest =
        match identity::config_digest(&args, &config).context("computing engine config digest") {
            Ok(digest) => digest,
            Err(e) => {
                signal_task.abort();
                return (Err(e), Some(SettingsLock::from_settings(settings)));
            }
        };
    // A live engine or a non-socket file at the path fails fast, before the node is started; the socket itself is
    // bound only once the node is ready, so a startup failure leaves no socket file behind and a Gateway never
    // waits in the backlog for a `hello` the node is not ready to send.
    if let Err(e) = server::check_free(&args.socket)
        .with_context(|| format!("binding {}", args.socket.display()))
    {
        signal_task.abort();
        return (Err(e), Some(SettingsLock::from_settings(settings)));
    }
    if exit_rx.try_recv().is_ok() {
        signal_task.abort();
        return (Ok(0), Some(SettingsLock::from_settings(settings)));
    }
    let commands = node::Commands::default();
    let mut node = node::spawn(
        node::NodeConfig {
            settings: settings.snapshot(),
            config: config.clone(),
            ctrader,
            sources,
            interval: Duration::from_millis(args.interval_ms),
        },
        Arc::clone(&commands),
    );
    let ready = tokio::select! {
        // A startup that is done goes on to the ordinary stop, below.
        biased;
        ready = &mut node.ready => ready,
        // Stdin EOF or SIGTERM/SIGINT during the startup. The node reads no command before it is ready, and
        // nothing was received: return at once, and the end of the process ends the node, as a kill does.
        _ = exit_rx.recv() => {
            signal_task.abort();
            return (Ok(0), Some(SettingsLock::from_settings(settings)));
        }
    };
    match ready {
        Ok(Ok(())) => {}
        Ok(Err(node::ReadyError::Configuration(message))) => {
            eprintln!("tickbrew-engine: {message}");
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut node.finished).await;
            signal_task.abort();
            return (Ok(2), Some(SettingsLock::from_settings(settings)));
        }
        Ok(Err(node::ReadyError::Startup(e))) => {
            signal_task.abort();
            return (
                Err(anyhow::anyhow!("node failed to start: {e}")),
                Some(SettingsLock::from_settings(settings)),
            );
        }
        Err(_) => {
            signal_task.abort();
            return (
                Err(anyhow::anyhow!("node thread ended before it was ready")),
                Some(SettingsLock::from_settings(settings)),
            );
        }
    }
    // Stdin EOF or a signal arrived as the startup finished: the node stops in order, with no command log and no
    // socket opened, and the settings file stays locked (`settings` lives) until the process exits.
    if exit_rx.try_recv().is_ok() {
        stop_node(&node.commands, &mut node.finished).await;
        signal_task.abort();
        return (Ok(0), Some(SettingsLock::from_settings(settings)));
    }
    // The command log is opened before the socket is bound: an unopenable log path exits with an error and leaves
    // no socket file behind. Opening runs on a detached OS thread so a blocking path (such as a FIFO) cannot
    // stall SIGTERM/SIGINT or stdin EOF.
    let command_log = match args.command_log.clone() {
        Some(path) => {
            let (log_tx, log_rx) = oneshot::channel();
            std::thread::spawn(move || {
                let _ = log_tx.send(server::open_command_log(&path));
            });
            let opened = tokio::select! {
                biased;
                _ = exit_rx.recv() => {
                    stop_node(&node.commands, &mut node.finished).await;
                    signal_task.abort();
                    return (Ok(0), Some(SettingsLock::from_settings(settings)));
                }
                res = log_rx => res,
            };
            match opened {
                Ok(Ok(file)) => Some(file),
                Ok(Err(e)) => {
                    stop_node(&node.commands, &mut node.finished).await;
                    signal_task.abort();
                    return (
                        Err(anyhow::Error::new(e).context("opening the command log")),
                        Some(SettingsLock::from_settings(settings)),
                    );
                }
                Err(_) => {
                    stop_node(&node.commands, &mut node.finished).await;
                    signal_task.abort();
                    return (
                        Err(anyhow::anyhow!("command log thread ended unexpectedly")),
                        Some(SettingsLock::from_settings(settings)),
                    );
                }
            }
        }
        None => None,
    };
    let shared = server::Shared::with_command_log(
        config,
        node.commands.clone(),
        commands,
        command_log,
        args.fault,
        exit_tx,
    );
    shared.install_settings(settings);
    shared.set_identity(args.outlive_parent, started_at, config_digest);

    if exit_rx.try_recv().is_ok() {
        stop_node(&node.commands, &mut node.finished).await;
        signal_task.abort();
        return (Ok(0), Some(SettingsLock::from_shared(shared)));
    }

    // Single decision point for `--outlive-parent`: either stdin ended before bind (no socket is bound, orderly
    // stop) or the socket is bound and served (any stdin EOF during or after bind is logged once and ignored).
    let bound = if let Some(lifeline) = &lifeline {
        let mut state = lifeline.lock().unwrap_or_else(|e| e.into_inner());
        if *state == StdinState::EofBeforeBind {
            Ok(None)
        } else {
            match server::bind_with_id(&args.socket)
                .with_context(|| format!("binding {}", args.socket.display()))
            {
                Ok(bound) => {
                    *state = StdinState::Bound;
                    Ok(Some(bound))
                }
                Err(e) => Err(e),
            }
        }
    } else {
        server::bind_with_id(&args.socket)
            .with_context(|| format!("binding {}", args.socket.display()))
            .map(Some)
    };
    let (listener, socket_id) = match bound {
        Ok(Some(bound)) => bound,
        Ok(None) => {
            stop_node(&node.commands, &mut node.finished).await;
            signal_task.abort();
            return (Ok(0), Some(SettingsLock::from_shared(shared)));
        }
        Err(e) => {
            stop_node(&node.commands, &mut node.finished).await;
            signal_task.abort();
            return (Err(e), Some(SettingsLock::from_shared(shared)));
        }
    };

    eprintln!(
        "tickbrew-engine: listening pid={} run_id={}",
        std::process::id(),
        shared.run_id()
    );

    let forward_shared = Arc::clone(&shared);
    let mut output = node.output;
    // What the node announced before it was ready (the cTrader account) is known to the server before the first
    // connection can send a command, whatever order the tasks run in.
    while let Ok(msg) = output.try_recv() {
        shared.forward_report(msg);
    }
    let forwarder = tokio::spawn(async move {
        while let Some(msg) = output.recv().await {
            forward_shared.forward_report(msg);
        }
    });
    let acceptor = tokio::spawn(server::accept_loop(listener, Arc::clone(&shared)));

    // A stop the operator asked for (SIGTERM, SIGINT, or stdin EOF without `--outlive-parent`) lets the node
    // stop itself: state saved, cache database closed. A failure or an injected fault does not wait.
    let mut graceful = false;
    let result = tokio::select! {
        code = exit_rx.recv() => {
            graceful = code == Some(0);
            Ok(code.unwrap_or(70))
        },
        finished = &mut node.finished => match finished {
            Ok(Ok(())) => Ok(0),
            Ok(Err(e)) => Err(anyhow::anyhow!("node stopped: {e}")),
            Err(_) => Err(anyhow::anyhow!("node thread vanished")),
        },
    };
    acceptor.abort();
    forwarder.abort();
    let _ = acceptor.await;
    let _ = forwarder.await;
    if graceful {
        stop_node(&node.commands, &mut node.finished).await;
        server::remove_if_same(&args.socket, socket_id);
    }
    signal_task.abort();
    // Return `shared` inside `SettingsLock` instead of dropping it here so the settings-file lock stays held
    // until the process itself terminates.
    (result, Some(SettingsLock::from_shared(shared)))
}

/// Lets the node stop itself (state saved, cache database closed) and waits for it, at most 10 s.
async fn stop_node(
    commands: &mpsc::UnboundedSender<node::NodeCommand>,
    finished: &mut oneshot::Receiver<Result<(), String>>,
) {
    let _ = commands.send(node::NodeCommand::Shutdown);
    let _ = tokio::time::timeout(Duration::from_secs(10), finished).await;
}

/// Reads `input` until EOF or a real error; an interrupted read (EINTR) is retried, not taken for EOF.
fn drain_until_eof(mut input: impl std::io::Read) {
    let mut buf = [0u8; 64];
    loop {
        match input.read(&mut buf) {
            Ok(0) => return,
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return,
        }
    }
}

#[cfg(test)]
mod stdin_tests {
    use std::io::{Error, ErrorKind, Read};

    struct Script(Vec<std::io::Result<usize>>, usize);

    impl Read for Script {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            self.1 += 1;
            self.0.remove(0)
        }
    }

    #[test]
    fn interrupted_read_is_retried_not_eof() {
        let mut s = Script(
            vec![
                Err(Error::from(ErrorKind::Interrupted)),
                Ok(5),
                Ok(0),
                Ok(7), // must never be reached
            ],
            0,
        );
        super::drain_until_eof(&mut s);
        assert_eq!(
            s.1, 3,
            "kept reading through EINTR and data, stopped at EOF"
        );
    }

    #[test]
    fn real_error_ends_the_wait() {
        let mut s = Script(vec![Err(Error::from(ErrorKind::BrokenPipe)), Ok(1)], 0);
        super::drain_until_eof(&mut s);
        assert_eq!(s.1, 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_with_config(path: &std::path::Path) -> Result<Result<Setup, anyhow::Error>, String> {
        let args = Args::parse(
            [
                "--socket".as_ref(),
                "unused.sock".as_ref(),
                "--config".as_ref(),
                path.as_os_str(),
            ]
            .map(std::ffi::OsStr::to_owned),
        )
        .unwrap();
        setup(&args)
    }

    #[test]
    fn a_config_that_cannot_be_read_needs_a_person_only_for_a_permanent_error() {
        let dir = tempfile::tempdir().unwrap();

        for path in [dir.path().join("missing.json"), dir.path().to_owned()] {
            let Err(message) = setup_with_config(&path) else {
                panic!("{}: must be a configuration error", path.display());
            };
            assert!(message.starts_with(&format!("reading {}: ", path.display())));
        }

        // Opening a Unix socket as a file fails with ENXIO, which is not one of the permanent errors.
        let socket = dir.path().join("config.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let Ok(Err(error)) = setup_with_config(&socket) else {
            panic!("must be a plain error");
        };
        assert!(
            error
                .to_string()
                .starts_with(&format!("reading {}: ", socket.display())),
            "{error}"
        );
    }
}
