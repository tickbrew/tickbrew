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
    pub settings_file: Option<PathBuf>,
    pub command_log: Option<PathBuf>,
    pub fault: Option<Fault>,
    /// Exit (status 0) when standard input reaches EOF: the supervisor holds the write end of the pipe, so
    /// the engine never outlives it, even after a SIGKILL.
    pub exit_on_stdin_eof: bool,
    /// Valid only with `--exit-on-stdin-eof`: standard input EOF stops the engine only until the socket is
    /// bound; afterwards it is logged once and ignored so the engine outlives its parent.
    pub outlive_parent: bool,
}

pub const USAGE: &str = "usage: tickbrew-engine --socket <path> [--config <file>] [--seed <u64>] [--interval-ms <ms>]\n\
                         \x20                      [--script <symbol>=<file>]... [--command-log <file>]\n\
                         \x20                      [--fault exit-after-receive] [--exit-on-stdin-eof [--outlive-parent]] [--settings-file <file>]";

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
            settings_file: None,
            command_log: None,
            fault: None,
            exit_on_stdin_eof: false,
            outlive_parent: false,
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
                "--outlive-parent" => out.outlive_parent = true,
                "--config" => out.config = Some(PathBuf::from(value("--config")?)),
                "--script" => {
                    // Split at the first `=` in the raw bytes: only the symbol must be UTF-8, the file path may not.
                    use std::os::unix::ffi::{OsStrExt, OsStringExt};
                    let spec = value("--script")?;
                    let bytes = spec.as_bytes();
                    let parsed = bytes.iter().position(|&b| b == b'=').and_then(|i| {
                        let symbol = std::str::from_utf8(&bytes[..i]).ok()?;
                        let file = &bytes[i + 1..];
                        (!symbol.is_empty() && !file.is_empty()).then(|| {
                            (
                                symbol.to_owned(),
                                PathBuf::from(OsString::from_vec(file.to_vec())),
                            )
                        })
                    });
                    match parsed {
                        Some(entry) => out.scripts.push(entry),
                        None => {
                            return Err(format!(
                                "--script expects <symbol>=<file>, got {:?}",
                                spec
                            ));
                        }
                    }
                }
                "--settings-file" => {
                    out.settings_file = Some(PathBuf::from(value("--settings-file")?))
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
        if out.outlive_parent && !out.exit_on_stdin_eof {
            return Err("--outlive-parent requires --exit-on-stdin-eof".into());
        }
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
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let mut raw = b"A=dir/\xff.txt".to_vec();
        let a = Args::parse([
            OsString::from("--socket"),
            OsString::from("s"),
            OsString::from("--script"),
            OsString::from_vec(raw.clone()),
        ])
        .unwrap();
        assert_eq!(a.scripts[0].1.as_os_str().as_bytes(), b"dir/\xff.txt");
        raw[0] = 0xff; // a non-UTF-8 symbol is refused
        assert!(
            Args::parse([
                OsString::from("--socket"),
                OsString::from("s"),
                OsString::from("--script"),
                OsString::from_vec(raw)
            ])
            .is_err()
        );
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

#[cfg(test)]
mod settings_tests {
    use super::*;
    #[test]
    fn settings_file_flag_and_missing_value() {
        let args =
            Args::parse(["--socket", "s", "--settings-file", "settings.json"].map(OsString::from))
                .unwrap();
        assert_eq!(args.settings_file, Some(PathBuf::from("settings.json")));
        assert!(
            Args::parse(["--socket", "s", "--settings-file"].map(OsString::from))
                .unwrap_err()
                .contains("--settings-file")
        );
        assert!(USAGE.contains("--settings-file <file>"));
    }

    #[test]
    fn outlive_parent_requires_exit_on_stdin_eof() {
        let err = Args::parse(["--socket", "s", "--outlive-parent"].map(OsString::from))
            .expect_err("--outlive-parent alone must be a usage error");
        assert!(err.contains("--exit-on-stdin-eof"), "{err}");

        let ok = Args::parse(
            ["--socket", "s", "--exit-on-stdin-eof", "--outlive-parent"].map(OsString::from),
        )
        .expect("--outlive-parent with --exit-on-stdin-eof must parse");
        assert!(ok.exit_on_stdin_eof);
        assert!(ok.outlive_parent);
        assert!(
            !Args::parse(["--socket", "s", "--exit-on-stdin-eof"].map(OsString::from))
                .unwrap()
                .outlive_parent
        );
        assert!(USAGE.contains("--outlive-parent"));
    }
}
