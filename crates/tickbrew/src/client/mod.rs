//! The command line client: `read`, `watch` and `exec` over the Gateway's plain HTTP/WebSocket API
//! (`docs/gateway-api-v0.md`). Exit codes: 0 success, 1 transport failure, 2 usage, 3 refused, 4 known not
//! forwarded, 5 unknown outcome of `exec` (never resent).

mod commands;
mod http;

use std::{
    ffi::OsString,
    io::{ErrorKind, Write},
    path::PathBuf,
    time::Duration,
};

use serde_json::Value;

pub const OK: i32 = 0;
pub const TRANSPORT: i32 = 1;
pub const USAGE: i32 = 2;
pub const REFUSED: i32 = 3;
pub const UNAVAILABLE: i32 = 4;
pub const UNKNOWN: i32 = 5;

const DEFAULT_SERVER: &str = "http://127.0.0.1:7600";
/// The Gateway gives an order 3 s to leave `forwarded`; the client waits longer so it sees `unknown` itself.
const DEFAULT_TIMEOUT_SECS: f64 = 10.0;

const COMMON_OPTIONS: &str = "options:
  --server <url>        Gateway URL (default $TICKBREW_SERVER, else http://127.0.0.1:7600; plain http:// only)
  --token-file <path>   read the bearer token from a file (one trailing newline is trimmed)
  -h, --help            show this help

The token is read from $TICKBREW_TOKEN or --token-file, never from an argument. Without a token the request is
sent anonymously and the Gateway answers 401.

exit codes:
  0 success    1 transport failure    2 usage error
  3 refused by the Gateway (401, 403, 404, 400, 409; error JSON on stderr)
  4 engine_unavailable, or the Gateway could not be reached (nothing was forwarded)";

pub fn help(command: &str) -> String {
    match command {
        "read" => format!(
            "usage: tickbrew read [options] <path>\n\nPrint the JSON snapshot of a namespace path as one line.\n\
             <path> may start with or without a leading /.\n\n{COMMON_OPTIONS}"
        ),
        "watch" => format!(
            "usage: tickbrew watch [options] <path>\n\nStream a namespace path: one JSON line per message, flushed per line.\n\
             The final {{\"type\":\"closed\",...}} message is printed and the command exits (3 for grant_revoked,\n\
             otherwise 0). A stream that ends without it exits 1.\n\n{COMMON_OPTIONS}"
        ),
        _ => format!(
            "usage: tickbrew exec [options] <path> [<json>|-]\n\nPOST a JSON operation. The body is the argument, or stdin\n\
             when the argument is - or absent. A submit without command_id gets a fresh UUID v4. A submit is followed\n\
             until the order leaves forwarded/received.\n\n{COMMON_OPTIONS}\n\
             \n  --timeout <secs>      client deadline (default {DEFAULT_TIMEOUT_SECS:.0}, longer than the Gateway's own 3 s order deadline)\n\
             \nexit 5: the outcome is unknown (reply lost, deadline expired, or the order is unknown). The line\n\
             {{\"state\":\"unknown\",\"command_id\":\"<id>\",\"path\":\"<path>\"}} is printed on stdout. Nothing is ever\n\
             resent automatically; query the order or retry by hand."
        ),
    }
}

pub struct Config {
    /// `host:port`.
    pub server: String,
    pub token: Option<String>,
}

struct Parsed {
    server: Option<String>,
    token_file: Option<PathBuf>,
    timeout: Option<String>,
    help: bool,
    positional: Vec<String>,
}

fn usage_error(command: &str, message: &str) -> i32 {
    eprintln!("tickbrew {command}: {message}\n{}", usage_line(command));
    USAGE
}

fn usage_line(command: &str) -> String {
    help(command).lines().next().unwrap_or_default().to_owned()
}

fn parse(command: &str, args: Vec<OsString>) -> Result<Parsed, String> {
    let mut parsed = Parsed {
        server: None,
        token_file: None,
        timeout: None,
        help: false,
        positional: Vec::new(),
    };
    let mut args = args.into_iter();
    let mut only_positional = false;
    while let Some(arg) = args.next() {
        let arg = arg
            .into_string()
            .map_err(|a| format!("argument {a:?} is not valid UTF-8"))?;
        if only_positional || arg == "-" || !arg.starts_with('-') {
            parsed.positional.push(arg);
            continue;
        }
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) if n.starts_with("--") => (n.to_owned(), Some(v.to_owned())),
            _ => (arg.clone(), None),
        };
        let value = |args: &mut std::vec::IntoIter<OsString>| {
            inline
                .clone()
                .or_else(|| args.next().and_then(|v| v.into_string().ok()))
                .ok_or_else(|| format!("{name} needs a value"))
        };
        match name.as_str() {
            "--" => only_positional = true,
            "-h" | "--help" => parsed.help = true,
            "--token" => {
                return Err("tokens are never accepted as an argument; set TICKBREW_TOKEN or use --token-file <path>".into());
            }
            "--server" => parsed.server = Some(value(&mut args)?),
            "--token-file" => parsed.token_file = Some(value(&mut args)?.into()),
            "--timeout" if command == "exec" => parsed.timeout = Some(value(&mut args)?),
            _ => return Err(format!("unknown option {arg}")),
        }
    }
    Ok(parsed)
}

fn parse_server(url: &str) -> Result<String, String> {
    let lower = url.to_ascii_lowercase();
    if lower.starts_with("https://") {
        return Err("TLS is not supported yet: use a plain http:// server URL".into());
    }
    let rest = lower
        .strip_prefix("http://")
        .map(|_| &url["http://".len()..])
        .ok_or_else(|| format!("invalid server URL {url:?}: expected http://host[:port]"))?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    if rest.is_empty() || rest.contains(['/', '?', '#', '@', ' ']) {
        return Err(format!(
            "invalid server URL {url:?}: expected http://host[:port]"
        ));
    }
    let has_port = rest
        .rsplit_once(':')
        .is_some_and(|(_, p)| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
    Ok(if has_port {
        rest.to_owned()
    } else {
        format!("{rest}:80")
    })
}

fn normalize_path(path: &str) -> Result<String, String> {
    let path = path.trim_start_matches('/');
    if path.is_empty() {
        return Err("the path is empty".into());
    }
    if path.contains(|c: char| c.is_whitespace() || c.is_control() || matches!(c, '?' | '#')) {
        return Err(format!("invalid path {path:?}"));
    }
    Ok(path.to_owned())
}

fn load_token(file: Option<PathBuf>) -> Result<Option<String>, String> {
    if let Some(file) = file {
        let mut text = std::fs::read_to_string(&file)
            .map_err(|e| format!("cannot read token file {}: {e}", file.display()))?;
        if text.ends_with('\n') {
            text.pop();
            if text.ends_with('\r') {
                text.pop();
            }
        }
        return Ok(Some(text));
    }
    Ok(std::env::var("TICKBREW_TOKEN")
        .ok()
        .filter(|t| !t.is_empty()))
}

pub fn main(command: &str, args: Vec<OsString>) -> i32 {
    let parsed = match parse(command, args) {
        Ok(p) => p,
        Err(m) => return usage_error(command, &m),
    };
    if parsed.help {
        println!("{}", help(command));
        return OK;
    }
    let setup = (|| -> Result<_, String> {
        let server = parsed
            .server
            .clone()
            .or_else(|| {
                std::env::var("TICKBREW_SERVER")
                    .ok()
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_else(|| DEFAULT_SERVER.to_owned());
        let timeout = match &parsed.timeout {
            None => DEFAULT_TIMEOUT_SECS,
            Some(t) => t
                .parse::<f64>()
                .ok()
                .filter(|t| t.is_finite() && *t > 0.0 && *t < 86_400.0)
                .ok_or_else(|| {
                    format!("invalid --timeout {t:?}: expected a positive number of seconds")
                })?,
        };
        let max = if command == "exec" { 2 } else { 1 };
        let path = match parsed.positional.first() {
            None => return Err("missing <path>".into()),
            Some(p) => normalize_path(p)?,
        };
        if parsed.positional.len() > max {
            return Err(format!("unexpected argument {:?}", parsed.positional[max]));
        }
        Ok((
            Config {
                server: parse_server(&server)?,
                token: load_token(parsed.token_file.clone())?,
            },
            path,
            Duration::from_secs_f64(timeout),
        ))
    })();
    let (config, path, timeout) = match setup {
        Ok(s) => s,
        Err(m) => return usage_error(command, &m),
    };
    let body = if command == "exec" {
        match commands::exec_body(parsed.positional.get(1).map(String::as_str)) {
            Ok(b) => Some(b),
            Err(m) => return usage_error(command, &m),
        }
    } else {
        None
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbrew {command}: {e}");
            return TRANSPORT;
        }
    };
    runtime.block_on(async {
        match (command, body) {
            ("read", _) => commands::read(&config, &path).await,
            ("watch", _) => commands::watch(&config, &path).await,
            (_, Some(body)) => commands::exec(&config, &path, body, timeout).await,
            _ => USAGE,
        }
    })
}

/// Writes one line to stdout and flushes. `Err(code)` means stdout is gone: a closed pipe is a quiet success.
pub fn out_line(line: &str) -> Result<(), i32> {
    let mut stdout = std::io::stdout().lock();
    match writeln!(stdout, "{line}").and_then(|()| stdout.flush()) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == ErrorKind::BrokenPipe => Err(OK),
        Err(e) => {
            eprintln!("tickbrew: cannot write to stdout: {e}");
            Err(TRANSPORT)
        }
    }
}

/// Prints a contract error body on stderr as one line.
pub fn err_line(body: &[u8], status: u16) {
    let line = match serde_json::from_slice::<Value>(body) {
        Ok(v) => v.to_string(),
        Err(_) => serde_json::json!({"error": {"code": format!("http_{status}"),
            "message": String::from_utf8_lossy(body).trim()}})
        .to_string(),
    };
    eprintln!("{line}");
}

/// Maps an HTTP error status of the contract to an exit code, printing the error JSON on stderr.
pub fn refusal(status: u16, body: &[u8]) -> Option<i32> {
    let code = match status {
        400 | 401 | 403 | 404 | 409 => REFUSED,
        503 => UNAVAILABLE,
        _ => return None,
    };
    err_line(body, status);
    Some(code)
}
