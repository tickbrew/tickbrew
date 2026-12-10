//! TickBrew engine: NautilusTrader `LiveNode` (sandbox) behind the v0 NDJSON Unix-socket protocol.
//!
//! NautilusTrader is the only authority for order state; the engine translates its events and never invents
//! them. See `docs/protocol-v0.md`.

#[cfg(not(unix))]
compile_error!("tickbrew-engine v0 requires a Unix target (Unix domain sockets)");

pub mod args;
pub mod node;
pub mod server;
pub mod synth;

use std::time::Duration;

use anyhow::Context;
use args::Args;
use synth::QuoteSource;
use tokio::sync::mpsc;

/// Runs the engine until it must exit and returns the process exit status.
pub async fn run(args: Args) -> anyhow::Result<i32> {
    let source = match &args.script {
        Some(path) => QuoteSource::script(
            &std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?,
        )
        .map_err(anyhow::Error::msg)?,
        None => QuoteSource::walk(args.seed),
    };
    // Bind first: a live engine or a non-socket file at the path fails fast, before the node is started.
    let listener =
        server::bind(&args.socket).with_context(|| format!("binding {}", args.socket.display()))?;
    let mut node = node::spawn(node::NodeConfig {
        source,
        interval: Duration::from_millis(args.interval_ms),
    });
    match (&mut node.ready).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => anyhow::bail!("node failed to start: {e}"),
        Err(_) => anyhow::bail!("node thread ended before it was ready"),
    }

    let (exit_tx, mut exit_rx) = mpsc::unbounded_channel();
    if args.exit_on_stdin_eof {
        // A plain thread: a blocking read on stdin must not hold up the runtime.
        let eof_tx = exit_tx.clone();
        std::thread::spawn(move || {
            use std::io::Read;
            let mut buf = [0u8; 64];
            let mut stdin = std::io::stdin();
            while matches!(stdin.read(&mut buf), Ok(n) if n > 0) {}
            let _ = eof_tx.send(0);
        });
    }
    let shared = server::Shared::new(
        node.commands.clone(),
        args.command_log.as_deref(),
        args.fault,
        exit_tx,
    )
    .context("opening the command log")?;

    let forward_shared = std::sync::Arc::clone(&shared);
    let mut output = node.output;
    let forwarder = tokio::spawn(async move {
        while let Some(msg) = output.recv().await {
            forward_shared.forward(&msg);
        }
    });
    let acceptor = tokio::spawn(server::accept_loop(listener, shared));

    let result = tokio::select! {
        code = exit_rx.recv() => Ok(code.unwrap_or(70)),
        finished = &mut node.finished => match finished {
            Ok(Ok(())) => Ok(0),
            Ok(Err(e)) => Err(anyhow::anyhow!("node stopped: {e}")),
            Err(_) => Err(anyhow::anyhow!("node thread vanished")),
        },
        signal = tokio::signal::ctrl_c() => signal
            .map(|()| 0)
            .context("waiting for ctrl-c"),
    };
    // Dropping the last command sender lets the node thread stop.
    acceptor.abort();
    forwarder.abort();
    let _ = acceptor.await;
    let _ = forwarder.await;
    result
}
