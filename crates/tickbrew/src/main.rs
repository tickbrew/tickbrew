//! `tickbrew`: one binary, several subcommands. `serve` runs the Gateway and supervises the engine child,
//! `guard` keeps a `serve` running, `engine` is the NautilusTrader engine itself, `engine-config` writes the
//! configuration of one that no server starts, `engine-stop` ends one that has no Gateway; `read`, `watch`,
//! `exec`, `clx`, `engine-status` and `engine-start` are the CLI client; `control` is the permissions and use of a
//! running `tickbrew-client`.

mod client;
mod control;
mod engine_config;
mod engine_stop;
mod guard;
mod serve;

use std::{ffi::OsString, io::Write};

const USAGE: &str = "usage: tickbrew <command> [options]

commands:
  serve          run the Gateway and supervise the engine child process
  health         query the local health socket of a running Gateway
  guard          keep one `serve` running, starting it again when it ends
  engine         run the engine (all flags pass through; see tickbrew-engine)
  engine-config  write the engine's part of a configuration, for an engine no server starts
  engine-stop    stop in order an engine that has no Gateway
  engine-status  print the JSON status of engine:/
  engine-start   start a stopped supervised engine
  read           print the JSON snapshot of a namespace path
  watch          stream a namespace path, one JSON line per message
  exec           send a JSON operation to a namespace path
  clx            cancel working orders, then close positions
  control        permissions of agents on a running client, and use of it as an agent

Client commands talk to a Gateway over plain http (--server or $TICKBREW_SERVER, default
http://127.0.0.1:7600) with a token from $TICKBREW_TOKEN or --token-file. Run `tickbrew <command> --help`.";

fn main() {
    let mut args = std::env::args_os().skip(1);
    let Some(command) = args.next() else {
        eprintln!("{USAGE}");
        std::process::exit(2);
    };
    let rest: Vec<OsString> = args.collect();
    let code = match command.to_str() {
        Some("serve") => serve::main(rest),
        Some("health") => tickbrew::health::main(rest),
        Some("guard") => guard::main(rest),
        Some("engine") => engine(rest),
        Some("engine-config") => engine_config::main(rest),
        Some("engine-stop") => engine_stop::main(rest),
        Some(name @ ("read" | "watch" | "exec" | "clx" | "engine-status" | "engine-start")) => {
            client::main(name, rest)
        }
        Some("control") => control::main(rest),
        Some("-h" | "--help" | "help") => {
            // A closed stdout (`| head -0`) ends quietly; `println!` would panic.
            let _ = writeln!(std::io::stdout(), "{USAGE}");
            0
        }
        _ => {
            eprintln!(
                "tickbrew: unknown command {:?}\n{USAGE}",
                command.to_string_lossy()
            );
            2
        }
    };
    std::process::exit(code);
}

/// `tickbrew engine <flags>`: the engine, with the same flags and exit codes as `tickbrew-engine`.
/// Exits directly while holding the returned settings-file lock guard so the lock is released only by the OS
/// when the process terminates.
fn engine(args: Vec<OsString>) -> ! {
    let args = match tickbrew_engine::args::Args::parse(args) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("tickbrew engine: {e}\n{}", tickbrew_engine::args::USAGE);
            std::process::exit(2);
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbrew engine: {e}");
            std::process::exit(1);
        }
    };
    let (result, _lock) = runtime.block_on(tickbrew_engine::run(args));
    let code = match result {
        Ok(code) => code,
        Err(e) => {
            eprintln!("tickbrew engine: {e:#}");
            1
        }
    };
    std::process::exit(code);
}
