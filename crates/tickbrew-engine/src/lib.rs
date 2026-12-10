//! TickBrew engine: NautilusTrader `LiveNode` (sandbox) behind the v0 NDJSON Unix-socket protocol.
//!
//! NautilusTrader is the only authority for order state; the engine translates its events and never invents
//! them. See `docs/protocol-v0.md`.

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
    let shared = server::Shared::new(
        node.commands.clone(),
        args.command_log.as_deref(),
        args.fault,
        exit_tx,
    )
    .context("opening the command log")?;
    let listener =
        server::bind(&args.socket).with_context(|| format!("binding {}", args.socket.display()))?;

    let forward_shared = std::sync::Arc::clone(&shared);
    let mut output = node.output;
    tokio::spawn(async move {
        while let Some(msg) = output.recv().await {
            forward_shared.forward(&msg);
        }
    });
    tokio::spawn(server::accept_loop(listener, shared));

    tokio::select! {
        code = exit_rx.recv() => Ok(code.unwrap_or(70)),
        finished = &mut node.finished => match finished {
            Ok(Ok(())) => Ok(0),
            Ok(Err(e)) => Err(anyhow::anyhow!("node stopped: {e}")),
            Err(_) => Err(anyhow::anyhow!("node thread vanished")),
        },
        _ = tokio::signal::ctrl_c() => Ok(0),
    }
}
