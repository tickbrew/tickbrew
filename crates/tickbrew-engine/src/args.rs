//! Command line of the engine (see `docs/protocol-v1.md`, "Engine command line").

use std::{ffi::OsString, path::PathBuf};

/// Simulation-only fault switches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Log the first `submit_order`, then exit with status 70 without dispatching or answering.
    ExitAfterReceive,
}

/// Parsed command line.
#[derive(Debug, Clone)]
pub struct Args {
    pub socket: PathBuf,
    pub seed: u64,
    pub interval_ms: u64,
    /// `--config <file>`: accounts and instruments; the development configuration when absent.
    pub config: Option<PathBuf>,
    /// `--script <symbol>=<file>`, repeatable: a scripted series instead of the random walk for that symbol.
    pub scripts: Vec<(String, PathBuf)>,
    pub command_log: Option<PathBuf>,
    pub fault: Option<Fault>,
    /// Exit (status 0) when standard input reaches EOF: the supervisor holds the write end of the pipe, so
    /// the engine never outlives it, even after a SIGKILL.
    pub exit_on_stdin_eof: bool,
}

pub const USAGE: &str = "usage: tickbrew-engine --socket <path> [--config <file>] [--seed <u64>] [--interval-ms <ms>]\n\
                         \x20                      [--script <symbol>=<file>]... [--command-log <file>]\n\
                         \x20                      [--fault exit-after-receive] [--exit-on-stdin-eof]";

impl Args {
    /// Parses arguments (without the program name).
    pub fn parse<I: IntoIterator<Item = OsString>>(args: I) -> Result<Self, String> {
        let mut it = args.into_iter();
        let mut socket = None;
        let mut out = Self {
            socket: PathBuf::new(),
            seed: 42,
            interval_ms: 250,
            config: None,
            scripts: Vec::new(),
            command_log: None,
            fault: None,
            exit_on_stdin_eof: false,
        };
        while let Some(flag) = it.next() {
            let mut value = |name: &str| it.next().ok_or_else(|| format!("{name} needs a value"));
            let text = |v: OsString, name: &str| {
                v.into_string()
                    .map_err(|_| format!("{name} is not valid UTF-8"))
            };
            let Some(flag) = flag.to_str() else {
                return Err(format!("unknown argument {flag:?}"));
            };
            match flag {
                "--socket" => socket = Some(PathBuf::from(value("--socket")?)),
                "--seed" => {
                    out.seed = text(value("--seed")?, "--seed")?
                        .parse()
                        .map_err(|e| format!("--seed: {e}"))?;
                }
                "--interval-ms" => {
                    out.interval_ms = text(value("--interval-ms")?, "--interval-ms")?
                        .parse()
                        .map_err(|e| format!("--interval-ms: {e}"))?;
                    if out.interval_ms == 0 {
                        return Err("--interval-ms must be greater than zero".into());
                    }
                }
                "--exit-on-stdin-eof" => out.exit_on_stdin_eof = true,
                "--config" => out.config = Some(PathBuf::from(value("--config")?)),
                "--script" => {
                    let spec = text(value("--script")?, "--script")?;
                    match spec.split_once('=') {
                        Some((symbol, file)) if !symbol.is_empty() && !file.is_empty() => {
                            out.scripts.push((symbol.to_owned(), PathBuf::from(file)));
                        }
                        _ => return Err(format!("--script expects <symbol>=<file>, got {spec:?}")),
                    }
                }
                "--command-log" => out.command_log = Some(PathBuf::from(value("--command-log")?)),
                "--fault" => match text(value("--fault")?, "--fault")?.as_str() {
                    "exit-after-receive" => out.fault = Some(Fault::ExitAfterReceive),
                    other => return Err(format!("unknown fault {other:?}")),
                },
                other => return Err(format!("unknown argument {other:?}")),
            }
        }
        out.socket = socket.ok_or("--socket is required")?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, String> {
        Args::parse(args.iter().map(OsString::from))
    }

    #[test]
    fn defaults_and_flags() {
        let a = parse(&["--socket", "/tmp/s"]).unwrap();
        assert_eq!((a.seed, a.interval_ms), (42, 250));
        let a = parse(&[
            "--socket",
            "s",
            "--seed",
            "7",
            "--interval-ms",
            "10",
            "--fault",
            "exit-after-receive",
        ])
        .unwrap();
        assert_eq!(
            (a.seed, a.interval_ms, a.fault),
            (7, 10, Some(Fault::ExitAfterReceive))
        );
    }

    #[test]
    fn config_and_repeatable_scripts() {
        let a = parse(&[
            "--socket",
            "s",
            "--config",
            "c.json",
            "--script",
            "A=a.txt",
            "--script",
            "B=dir/b=2.txt",
        ])
        .unwrap();
        assert_eq!(a.config, Some(PathBuf::from("c.json")));
        assert_eq!(
            a.scripts,
            vec![
                ("A".to_owned(), PathBuf::from("a.txt")),
                ("B".to_owned(), PathBuf::from("dir/b=2.txt"))
            ]
        );
        assert!(parse(&["--socket", "s"]).unwrap().config.is_none());
    }

    #[test]
    fn rejects_bad_input() {
        assert!(parse(&[]).is_err());
        assert!(parse(&["--socket", "s", "--bogus"]).is_err());
        assert!(parse(&["--socket", "s", "--interval-ms", "0"]).is_err());
        assert!(parse(&["--socket", "s", "--fault", "nope"]).is_err());
        assert!(parse(&["--socket"]).is_err());
        for bad in ["SYN", "=file", "SYN=", ""] {
            assert!(
                parse(&["--socket", "s", "--script", bad]).is_err(),
                "{bad:?}"
            );
        }
        assert!(parse(&["--socket", "s", "--config"]).is_err());
        assert!(
            parse(&["--socket", "s", "--exit-on-stdin-eof"])
                .unwrap()
                .exit_on_stdin_eof
        );
    }
}
