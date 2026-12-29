//! TickBrew engine: NautilusTrader `LiveNode` (sandbox) behind the v1 NDJSON Unix-socket protocol.
//!
//! NautilusTrader is the only authority for order state; the engine translates its events and never invents
//! them. See `docs/protocol-v1.md`.

#[cfg(not(unix))]
compile_error!("tickbrew-engine v1 requires a Unix target (Unix domain sockets)");

pub mod args;
mod catch_up;
pub mod netting;
mod netting_algorithm;
pub mod node;
pub mod server;
pub mod settings;
pub mod synth;
pub mod virtual_position;

use std::time::Duration;

use anyhow::Context;
use args::Args;
use synth::{Grid, QuoteSource};
use tickbrew_proto::config::EngineConfig;
use tokio::sync::{mpsc, oneshot};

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

/// Runs the engine until it must exit and returns the process exit status.
pub async fn run(args: Args) -> anyhow::Result<i32> {
    let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
    // The end of the input is attended from the start: a parent that dies while the engine starts must not leave it
    // holding the settings file for as long as the startup takes.
    if args.exit_on_stdin_eof {
        // A plain thread: a blocking read on stdin must not hold up the runtime.
        let eof_tx = exit_tx.clone();
        std::thread::spawn(move || {
            drain_until_eof(std::io::stdin());
            let _ = eof_tx.send(0);
        });
    }
    let Setup {
        settings,
        config,
        sources,
        ctrader,
    } = match setup(&args) {
        Ok(setup) => setup?,
        Err(message) => {
            eprintln!("tickbrew-engine: {message}");
            return Ok(2);
        }
    };
    // An input already reported as ended starts nothing; one reported a moment later ends the startup below.
    if exit_rx.try_recv().is_ok() {
        return Ok(0);
    }
    // A live engine or a non-socket file at the path fails fast, before the node is started; the socket itself is
    // bound only once the node is ready, so a startup failure leaves no socket file behind and a Gateway never
    // waits in the backlog for a `hello` the node is not ready to send.
    server::check_free(&args.socket)
        .with_context(|| format!("binding {}", args.socket.display()))?;
    let commands = node::Commands::default();
    let mut node = node::spawn(
        node::NodeConfig {
            settings: settings.snapshot(),
            config: config.clone(),
            ctrader,
            sources,
            interval: Duration::from_millis(args.interval_ms),
        },
        std::sync::Arc::clone(&commands),
    );
    let ready = tokio::select! {
        // A startup that is done goes on to the ordinary stop, below.
        biased;
        ready = &mut node.ready => ready,
        // The end of the input during the startup. The node reads no command before it is ready, and nothing was
        // received: return at once, and the end of the process ends the node, as a kill does. Waiting would only
        // keep the settings file and leave the node time to act.
        _ = exit_rx.recv() => return Ok(0),
    };
    match ready {
        Ok(Ok(())) => {}
        Ok(Err(node::ReadyError::Configuration(message))) => {
            eprintln!("tickbrew-engine: {message}");
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut node.finished).await;
            return Ok(2);
        }
        Ok(Err(node::ReadyError::Startup(e))) => anyhow::bail!("node failed to start: {e}"),
        Err(_) => anyhow::bail!("node thread ended before it was ready"),
    }
    // The input ended as the startup did: the node stops in order, with no command log and no socket opened, and
    // the settings file stays locked (`settings` lives) until it has.
    if exit_rx.try_recv().is_ok() {
        stop_node(&node.commands, &mut node.finished).await;
        return Ok(0);
    }
    // The command log is opened before the socket is bound: an unopenable log path exits with an error and leaves
    // no socket file behind.
    let shared = server::Shared::new(
        config,
        node.commands.clone(),
        commands,
        args.command_log.as_deref(),
        args.fault,
        exit_tx,
    )
    .context("opening the command log")?;
    shared.install_settings(settings);
    let listener =
        server::bind(&args.socket).with_context(|| format!("binding {}", args.socket.display()))?;

    let forward_shared = std::sync::Arc::clone(&shared);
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
    let acceptor = tokio::spawn(server::accept_loop(
        listener,
        std::sync::Arc::clone(&shared),
    ));

    // A stop the operator asked for (ctrl-c, stdin EOF) lets the node stop itself: state saved, cache database
    // closed. A failure or an injected fault does not wait.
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
        signal = tokio::signal::ctrl_c() => {
            graceful = true;
            signal.map(|()| 0).context("waiting for ctrl-c")
        },
    };
    acceptor.abort();
    forwarder.abort();
    let _ = acceptor.await;
    let _ = forwarder.await;
    if graceful {
        stop_node(&node.commands, &mut node.finished).await;
    }
    // Keep the settings file lock through the node's graceful shutdown wait.
    drop(shared);
    result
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
