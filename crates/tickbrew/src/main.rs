//! `tickbrew`: one binary, several subcommands. `serve` runs the Gateway and supervises the engine child,
//! `engine` is the NautilusTrader engine itself; `read`, `watch` and `exec` are the CLI client (not yet implemented).

mod serve;

use std::ffi::OsString;

const USAGE: &str = "usage: tickbrew <command> [options]

commands:
  serve    run the Gateway and supervise the engine child process
  engine   run the engine (all flags pass through; see tickbrew-engine)
  read     read a namespace path          (not yet implemented)
  watch    watch a namespace path         (not yet implemented)
  exec     execute an operation           (not yet implemented)";

fn main() {
    let mut args = std::env::args_os().skip(1);
    let Some(command) = args.next() else {
        eprintln!("{USAGE}");
        std::process::exit(2);
    };
    let rest: Vec<OsString> = args.collect();
    let code = match command.to_str() {
        Some("serve") => serve::main(rest),
        Some("engine") => engine(rest),
        Some("read" | "watch" | "exec") => {
            eprintln!(
                "tickbrew {}: not yet implemented",
                command.to_string_lossy()
            );
            2
        }
        Some("-h" | "--help" | "help") => {
            println!("{USAGE}");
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
fn engine(args: Vec<OsString>) -> i32 {
    let args = match tickbrew_engine::args::Args::parse(args) {
        Ok(args) => args,
        Err(e) => {
            eprintln!("tickbrew engine: {e}\n{}", tickbrew_engine::args::USAGE);
            return 2;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbrew engine: {e}");
            return 1;
        }
    };
    match runtime.block_on(tickbrew_engine::run(args)) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("tickbrew engine: {e:#}");
            1
        }
    }
}
