//! The command line client: `read`, `watch`, `exec` and `clx` over the Gateway's plain HTTP/WebSocket API
//! (`docs/gateway-api-v1.md`). Exit codes: 0 success, 1 transport failure, 2 usage, 3 refused, 4 known not
//! forwarded, 5 unknown outcome (never resent), 6 order denied, rejected or refused, 7 CLX not confirmed.

mod commands;
mod http;

use std::{
    ffi::{OsStr, OsString},
    io::{ErrorKind, IsTerminal, Write},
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
/// The followed order ended `denied` (engine risk), `rejected` (venue) or `refused` (engine).
pub const DENIED: i32 = 6;

pub const NOT_CONFIRMED: i32 = 7;

const DEFAULT_SERVER: &str = "http://127.0.0.1:7600";
/// The Gateway gives an order 3 s to leave `forwarded`; the client waits longer so it sees `unknown` itself.
const DEFAULT_TIMEOUT_SECS: f64 = 10.0;
// Two default 10 s engine phases + 1 s Gateway allowance + 9 s client allowance.
const CLX_TIMEOUT_SECS: f64 = 30.0;

const COMMON_OPTIONS: &str = "options:
  --server <url>        Gateway URL (default $TICKBREW_SERVER, else http://127.0.0.1:7600; plain http:// only)
  --token-file <path>   read the bearer token from a file (one trailing newline is trimmed)
  -h, --help            show this help

The token is read from $TICKBREW_TOKEN or --token-file, never from an argument. Without a token the request is
sent anonymously and the Gateway answers 401.

exit codes:
  0 success    1 transport failure    2 usage error
  3 refused by the Gateway (401, 403, 404, 400, 409, 500 settings_not_saved; error JSON on stderr, stdout empty)
  4 engine_unavailable, or the Gateway could not be reached (nothing was forwarded)";

/// The namespace paths (`docs/namespace-v2.md`); `<account>` stands for
/// `<adapter>/<broker>/<environment>/<number>`, each segment percent-encoded (`Fusion%20Markets`).
const RESOURCES: &str = "paths (canonical `adapter:/...` or HTTP form `adapter/...`):
  adapter:/                                     the adapters you can read (read only), each level lists its children
  adapter:/<account>                            one account (read only)
  adapter:/<account>/settings                   account settings (watch: every change; owner-only set)
  adapter:/<account>/balance                    the balance NautilusTrader reported (watch: every change)
  adapter:/<account>/link                       whether the engine's broker link is up and its picture current (watch: every change)
  adapter:/<account>/orders                     orders (watch: snapshot, then order_update)
  adapter:/<account>/orders/<order command_id>  one order (watch: snapshot, then order_update)
  adapter:/<account>/external_orders            external working orders (watch: snapshot, then external_order_update)
  adapter:/<account>/external_orders/<order_id> one external order (watch: snapshot, then external_order_update; exec cancel)
  adapter:/<account>/positions                  positions, open and closed; virtual with netting (watch: snapshot, then position_update)
  adapter:/<account>/raw_positions              the broker's own positions, also with netting (watch: as positions)
  adapter:/<account>/positions/<position_id>    close a position or keep a virtual side (exec only)
  adapter:/<account>/instruments                the instruments the account trades (read only)
  adapter:/<account>/instruments/<kind>/<symbol>          one instrument (read only)
  adapter:/<account>/instruments/<kind>/<symbol>/quotes  the last quote (watch: every quote)
  search:?q=<text>&kind=account|instrument&limit=<n>      search accounts and instruments you can read
  users:/me                                     who you are
  engine:/                                      supervised engine state (watch: snapshot, then every change; exec start)";

/// Further exit codes of `exec`, listed after `COMMON_OPTIONS`.
const EXEC_EXIT_CODES: &str = "  5 unknown outcome (reply lost, deadline expired, the order or command is unknown, or a settings set answered 202 with state unknown)
  6 the order was denied (engine risk), rejected (venue) or refused by the engine, or a cancel or modify was\n    rejected, superseded or refused by the engine, or a conversion to a market order was aborted, or netting.status is incomplete; the outcome\n    is still printed, with its reason";

pub fn help(command: &str) -> String {
    match command {
        "clx" => format!(
            "usage: tickbrew clx [options] <account path> | --all\n\n\
             Cancel every working order, then close every position of the account, or every account you may trade.\n\
             With authority = own, close and cancel only what TickBrew opened.\n\
             Exactly one account path or --all is required. --yes skips both the settings read and confirmation.\n\
             For one account without --yes, read <account path>/settings first (at most 2 seconds):\n\
             warnings_confirm off skips confirmation; warnings_popup has no effect in the CLI. If the read fails, ask as usual. --all asks unless --yes.\n\
             Otherwise, unless --yes is passed, confirmation requires terminal\n\
             stdin and a line containing yes (trimmed, case-insensitive). Otherwise nothing is sent; pass --yes.\n\
             POST panic_close once with a new UUID v4; nothing is ever resent.\n\
             Output: JSON lines, flushed per line: each Gateway result unchanged, then clx_done with command_id,\n\
             accounts, complete, counts by outcome, reason when present, and incomplete_accounts when any account\n\
             could not be checked (also named on stderr). Exit 0 requires every result canceled,\n\
             closed, filled or left_external, complete: true, and no incomplete_accounts.\n\n\
             {options}\n  5 unknown outcome (any unknown result, incomplete_accounts, complete: false, or reply lost after sending); wins over 6\n  \
             6 rejected, not_closed or left_unknown_owner result, with no unknown outcome\n  \
             7 not confirmed; nothing was sent (pass --yes)\n\n\
             On exit 5 the line {{\"state\":\"unknown\",\"command_id\":\"<id>\",\"path\":\"<path>\"}} precedes the results and summary.\n\
             A lost reply prints only that unknown line. Nothing is ever resent automatically.",
            options = clx_common_options()
        ),
        "engine-status" => {
            let (options, rest) = COMMON_OPTIONS.split_once("\n\n").expect("options block");
            format!(
                "usage: tickbrew engine-status [options]\n\n\
                 Read engine:/ and print the supervised engine status as one JSON line.\n\n\
                 {options}\n  --json                output JSON (default, same as tickbrew read engine:/)\n\n{rest}"
            )
        }
        "engine-start" => {
            let (options, rest) = COMMON_OPTIONS.split_once("\n\n").expect("options block");
            format!(
                "usage: tickbrew engine-start [options]\n\n\
                 Start a stopped supervised engine via POST engine:/ {{\"op\":\"start\"}} and clear its exit count.\n\
                 Requires an administrator configured in the Gateway; refused with 409 when running, starting or external.\n\n\
                 {options}\n  --timeout <secs>      client deadline (default {DEFAULT_TIMEOUT_SECS:.0})\n\n{rest}\n  \
                 5 unknown outcome (reply lost or client deadline expired after sending)"
            )
        }
        "read" => format!(
            "usage: tickbrew read [options] <path>\n\nPrint the JSON snapshot of a namespace path as one line.\n\
             <path> is the canonical name (adapter:/..., search:?..., users:/me) or its HTTP path form; the HTTP form may\n\
             start with or without a leading /. Percent-encode segments (Fusion%20Markets, BTC%2FUSD).\n\n{RESOURCES}\n\n{COMMON_OPTIONS}"
        ),
        "watch" => format!(
            "usage: tickbrew watch [options] <path>\n\nStream a namespace path: one JSON line per message, flushed per line.\n\
             The final {{\"type\":\"closed\",...}} message is printed and the command exits (3 for grant_revoked,\n\
             otherwise 0). A stream that ends without it exits 1.\n\n{RESOURCES}\n\n{COMMON_OPTIONS}"
        ),
        _ => format!(
            "usage: tickbrew exec [options] <path> [<json>|-]\n\nPOST a JSON operation. The body is the argument, or stdin\n\
             when the argument is - or absent. A submit, cancel, modify, close, keep or settings set without command_id gets a fresh UUID v4.\n\
             A settings set uses adapter:/<account>/settings with {{\"op\":\"set\",\"settings\":{{...}}}}.\n\
             A submit or close is followed until the order leaves forwarded/received. A close ({{\"op\":\"close\",...}})\n\
             operates on adapter:/<account>/positions/<position_id> and follows the closing order at its order path.\n\
             A keep ({{\"op\":\"keep\",\"side\":\"long\"|\"short\"}}) follows its order path like close.\n\
             With netting, follow netting.status until filled (exit 0), incomplete (6) or unknown (5), including a restored null plan.\n\n\
             Examples with position_mode = netting on a hedging simulator account:\n\
               tickbrew read adapter:/sim/TickBrew/sim/SIM-001/positions\n\
               tickbrew exec adapter:/sim/TickBrew/sim/SIM-001/positions/virtual-SYN '{{\"op\":\"close\"}}'\n\
               tickbrew exec adapter:/sim/TickBrew/sim/SIM-001/positions/virtual-SYN '{{\"op\":\"keep\",\"side\":\"long\"}}'\n\n\
             A cancel or modify is followed until its command\n\
             leaves forwarded/received/pending ({{\"op\":\"cancel\",...}} or {{\"op\":\"modify\",...}} on\n\
             adapter:/<account>/orders/<order command_id>).\n\n\
             An external-order cancel ({{\"op\":\"cancel\"}} on adapter:/<account>/external_orders/<order_id>) follows\n\
             the record until the cancel ends: canceled exits 0; rejected, refused or filled first exits 6; unknown\n\
             exits 5.\n\n\
             A limit, stop or stop_limit submit takes an optional \"custody\": \"venue\" (default) or \"local\".\n\
             With local custody the engine's OrderEmulator holds the order until the bid/ask reaches its price or trigger.\n\
             \"stop_in_market\" does not apply to local custody.\n\n\
             A venue stop or stop_limit submit or modify takes an optional \"stop_in_market\": \"reject\" or \"market\", for\n\
             a trigger that is already in the market (default: your settings, then reject). With \"market\" the\n\
             order becomes a market order at <order command_id>.m: the command follows it and prints\n\
             {{\"order\":...,\"market_order\":...}} (plus \"command\" for a modify) with the exit code of the market order.\n\
             A conversion that was aborted exits 6.\n\n{}\n{EXEC_EXIT_CODES}\n\n\
             On exit 5 the line {{\"state\":\"unknown\",\"command_id\":\"<id>\",\"path\":\"<path>\"}} is printed on stdout.\n\
             Nothing is ever resent automatically; query the order or retry by hand.",
            exec_common_options()
        ),
    }
}

fn clx_common_options() -> String {
    let (options, rest) = COMMON_OPTIONS.split_once("\n\n").expect("options block");
    format!(
        "{options}\n  --all                 every account you may trade\n  --yes                 skip both the settings read and confirmation\n  \
        --timeout <secs>      client deadline (default {CLX_TIMEOUT_SECS:.0} s)\n\n\
        Default: Gateway 21 s (2 x 10 s phases + 1 s) plus 9 s client allowance.\n\
        For a longer Gateway configuration, set --timeout above 2 x clx_deadline_ms / 1000 + 1.\n\n{rest}"
    )
}

/// `COMMON_OPTIONS` for `exec`: the option list is extended with `--timeout` before the token note and exit codes.
fn exec_common_options() -> String {
    let (options, rest) = COMMON_OPTIONS
        .split_once("\n\n")
        .expect("COMMON_OPTIONS has an options block");
    format!(
        "{options}\n  --timeout <secs>      client deadline (default {DEFAULT_TIMEOUT_SECS:.0}, longer than the Gateway's own 3 s order deadline)\n\n{rest}"
    )
}

/// Everything the commands need, already validated: building a `Config` is the last step that can fail with a usage
/// error, and it happens before any connection is opened.
pub struct Config {
    /// `host:port`, with a valid port.
    pub server: String,
    /// A bearer token made only of RFC 7230 `tchar`s, so it is valid as a header value and as a subprotocol.
    pub token: Option<String>,
}

struct Parsed {
    server: Option<String>,
    token_file: Option<PathBuf>,
    timeout: Option<String>,
    help: bool,
    all: bool,
    yes: bool,
    positional: Vec<String>,
}

fn usage_error(command: &str, message: &str) -> i32 {
    eprintln!("tickbrew {command}: {message}\n{}", usage_line(command));
    USAGE
}

fn usage_line(command: &str) -> String {
    help(command).lines().next().unwrap_or_default().to_owned()
}

/// Splits `--name=value` at the first `=` without requiring the value to be UTF-8.
#[cfg(unix)]
fn split_option(arg: &OsStr) -> (OsString, Option<OsString>) {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let bytes = arg.as_bytes();
    if bytes.starts_with(b"--")
        && let Some(i) = bytes.iter().position(|&b| b == b'=')
    {
        return (
            OsString::from_vec(bytes[..i].to_vec()),
            Some(OsString::from_vec(bytes[i + 1..].to_vec())),
        );
    }
    (arg.to_owned(), None)
}

#[cfg(not(unix))]
fn split_option(arg: &OsStr) -> (OsString, Option<OsString>) {
    match arg.to_str().and_then(|s| s.split_once('=')) {
        Some((n, v)) if n.starts_with("--") => (n.into(), Some(v.into())),
        _ => (arg.to_owned(), None),
    }
}

fn parse(command: &str, args: Vec<OsString>) -> Result<Parsed, String> {
    let mut parsed = Parsed {
        server: None,
        token_file: None,
        timeout: None,
        help: false,
        all: false,
        yes: false,
        positional: Vec::new(),
    };
    let mut args = args.into_iter();
    let mut only_positional = false;
    while let Some(arg) = args.next() {
        let is_option = !only_positional && arg != "-" && arg.to_string_lossy().starts_with('-');
        if !is_option {
            parsed.positional.push(
                arg.into_string()
                    .map_err(|a| format!("argument {a:?} is not valid UTF-8"))?,
            );
            continue;
        }
        let (name, inline) = split_option(&arg);
        let name = name.to_string_lossy().into_owned();
        let value = |args: &mut std::vec::IntoIter<OsString>| {
            inline
                .clone()
                .or_else(|| args.next())
                .ok_or_else(|| format!("{name} needs a value"))
        };
        let text = |args: &mut std::vec::IntoIter<OsString>| {
            let v = value(args)?;
            v.into_string()
                .map_err(|_| format!("the value of {name} is not valid UTF-8"))
        };
        match name.as_str() {
            "--" => only_positional = true,
            "-h" | "--help" => parsed.help = true,
            "--token" => {
                return Err("tokens are never accepted as an argument; set TICKBREW_TOKEN or use --token-file <path>".into());
            }
            "--server" => parsed.server = Some(text(&mut args)?),
            "--token-file" => parsed.token_file = Some(value(&mut args)?.into()),
            "--all" if command == "clx" && inline.is_none() => parsed.all = true,
            "--yes" if command == "clx" && inline.is_none() => parsed.yes = true,
            "--json" if command == "engine-status" && inline.is_none() => {}
            "--timeout" if matches!(command, "exec" | "clx" | "engine-start") => {
                parsed.timeout = Some(text(&mut args)?)
            }
            _ => return Err(format!("unknown option {}", arg.to_string_lossy())),
        }
    }
    Ok(parsed)
}

/// `http://host[:port]` to `host:port`, with a non-empty host and a port that fits a `u16` (default 80).
fn parse_server(url: &str) -> Result<String, String> {
    let invalid = || format!("invalid server URL {url:?}: expected http://host[:port]");
    let lower = url.to_ascii_lowercase();
    if lower.starts_with("https://") {
        return Err("TLS is not supported yet: use a plain http:// server URL".into());
    }
    let rest = lower
        .strip_prefix("http://")
        .map(|_| &url["http://".len()..])
        .ok_or_else(invalid)?;
    let rest = rest.strip_suffix('/').unwrap_or(rest);
    if rest.is_empty()
        || rest.contains(['/', '?', '#', '@'])
        || rest.contains(|c: char| c.is_whitespace() || c.is_control() || !c.is_ascii())
    {
        return Err(invalid());
    }
    let (host, port) = if let Some(bracketed) = rest.strip_prefix('[') {
        let (inside, after) = bracketed.split_once(']').ok_or_else(invalid)?;
        let port = match after {
            "" => None,
            _ => Some(after.strip_prefix(':').ok_or_else(invalid)?),
        };
        // An IPv6 literal with an optional numeric zone (`fe80::1%1`); named zones are not accepted.
        let (addr, zone) = match inside.split_once('%') {
            Some((addr, zone)) => (addr, Some(zone)),
            None => (inside, None),
        };
        if addr.parse::<std::net::Ipv6Addr>().is_err()
            || zone.is_some_and(|z| {
                z.is_empty() || !z.bytes().all(|b| b.is_ascii_digit()) || z.parse::<u32>().is_err()
            })
        {
            return Err(invalid());
        }
        (format!("[{inside}]"), port)
    } else {
        match rest.split_once(':') {
            Some((host, port)) => (host.to_owned(), Some(port)),
            None => (rest.to_owned(), None),
        }
    };
    // Outside an IPv6 literal, brackets and the printable characters no URI authority allows are invalid.
    let stray = |c: char| "[]\"<>\\^`{|}".contains(c);
    if host.is_empty()
        || host == "[]"
        || (!host.starts_with('[') && (host.contains(':') || host.contains(stray)))
    {
        return Err(invalid());
    }
    let port = match port {
        None => 80,
        Some(p) => p
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| p.parse::<u16>().ok())
            .flatten()
            .ok_or_else(|| {
                format!("invalid server URL {url:?}: the port must be a number from 0 to 65535")
            })?,
    };
    let server = format!("{host}:{port}");
    // The same parser `watch` uses for the URL: whatever it would reject is a usage error for every command.
    if format!("http://{server}/").parse::<hyper::Uri>().is_err() {
        return Err(invalid());
    }
    Ok(server)
}

/// The HTTP path form of a namespace path (`docs/namespace-v2.md` § Syntax). Both spellings are accepted:
/// the canonical `<scheme>:/<segment>/...` (`adapter:/sim/TickBrew/sim/SIM-001`, `search:?q=eur`, `users:/me`) and
/// the HTTP form (`adapter/sim/TickBrew/sim/SIM-001`), with or without a leading `/`. Segments stay
/// percent-encoded as given; a query (`?...`) follows the path.
fn normalize_path(path: &str) -> Result<String, String> {
    let path = match canonical_form(path) {
        Some(http) => http,
        None => path.trim_start_matches('/').to_owned(),
    };
    if path.is_empty() {
        return Err("the path is empty".into());
    }
    let (segments, query) = match path.split_once('?') {
        Some((segments, query)) => (segments, Some(query)),
        None => (path.as_str(), None),
    };
    let bad = |c: char| c.is_whitespace() || c.is_control() || c == '#';
    if segments.contains(bad) || query.is_some_and(|q| q.contains(bad)) || segments.is_empty() {
        return Err(format!("invalid path {path:?}"));
    }
    if format!("/v1/ns/{path}").parse::<hyper::Uri>().is_err() {
        return Err(format!("invalid path {path:?}"));
    }
    Ok(path)
}

/// The HTTP form of a canonical name: `<scheme>:/<rest>` becomes `<scheme>/<rest>`, `<scheme>:?<query>` becomes
/// `<scheme>?<query>`, and `<scheme>:` or `<scheme>:/` becomes `<scheme>`; `<scheme>` is lower-case letters only.
/// Nothing else is rewritten and nothing is ever trimmed (a query keeps its trailing `/`): any other text with a
/// colon (`a:b/c`, `x:y:z`, `http://evil/x`, `adapter:sim/...`) is `None` and goes on as given.
fn canonical_form(path: &str) -> Option<String> {
    let (scheme, rest) = path.split_once(':')?;
    if scheme.is_empty() || !scheme.bytes().all(|b| b.is_ascii_lowercase()) {
        return None;
    }
    match rest {
        "" | "/" => Some(scheme.to_owned()),
        _ if rest.starts_with('?') => Some(format!("{scheme}{rest}")),
        _ => match rest.strip_prefix('/') {
            Some(tail) if !tail.starts_with('/') => Some(format!("{scheme}/{tail}")),
            _ => None,
        },
    }
}

/// RFC 7230 `tchar`: the only characters a token may use, so that it is valid in a header value and a subprotocol.
fn is_tchar(c: char) -> bool {
    c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c)
}

/// The token from `--token-file` (one trailing newline trimmed) or `$TICKBREW_TOKEN`; empty means no token.
fn load_token(file: Option<PathBuf>) -> Result<Option<String>, String> {
    let token = if let Some(file) = file {
        let mut text = std::fs::read_to_string(&file)
            .map_err(|e| format!("cannot read token file {}: {e}", file.display()))?;
        if text.ends_with('\n') {
            text.pop();
            if text.ends_with('\r') {
                text.pop();
            }
        }
        text
    } else {
        match std::env::var("TICKBREW_TOKEN") {
            Ok(token) => token,
            Err(std::env::VarError::NotPresent) => String::new(),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err("TICKBREW_TOKEN is not valid UTF-8".into());
            }
        }
    };
    if token.is_empty() {
        return Ok(None);
    }
    if !token.chars().all(is_tchar) {
        return Err(
            "the token contains characters that cannot be sent (only letters, digits and !#$%&'*+-.^_`|~ are allowed)"
                .into(),
        );
    }
    Ok(Some(token))
}

fn setup(command: &str, parsed: &Parsed) -> Result<(Config, String, Duration), String> {
    // An explicit `--server` wins without the variable being read.
    let server = match &parsed.server {
        Some(server) => server.clone(),
        None => match std::env::var("TICKBREW_SERVER") {
            Ok(s) if !s.is_empty() => s,
            Ok(_) | Err(std::env::VarError::NotPresent) => DEFAULT_SERVER.to_owned(),
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err("TICKBREW_SERVER is not valid UTF-8".into());
            }
        },
    };
    let timeout = match &parsed.timeout {
        None if command == "clx" => CLX_TIMEOUT_SECS,
        None => DEFAULT_TIMEOUT_SECS,
        Some(t) => t
            .parse::<f64>()
            .ok()
            .filter(|t| t.is_finite() && *t > 0.0 && *t < 86_400.0)
            .ok_or_else(|| {
                format!("invalid --timeout {t:?}: expected a positive number of seconds")
            })?,
    };
    if matches!(command, "engine-status" | "engine-start") {
        if let Some(extra) = parsed.positional.first() {
            return Err(format!("unexpected argument {extra:?}"));
        }
        return Ok((
            Config {
                server: parse_server(&server)?,
                token: load_token(parsed.token_file.clone())?,
            },
            "engine".to_owned(),
            Duration::from_secs_f64(timeout),
        ));
    }
    let max = if command == "exec" { 2 } else { 1 };
    if command == "clx" && (parsed.all != parsed.positional.is_empty()) {
        return Err("exactly one of <account path> or --all is required".into());
    }
    let path = match parsed.positional.first() {
        None if command == "clx" && parsed.all => "adapter".to_owned(),
        None => return Err("missing <path>".into()),
        Some(p) => normalize_path(p)?,
    };
    if command == "clx" && path.contains('?') {
        return Err("clx takes no query (?...) in its path".into());
    }
    if command == "clx" && !parsed.all {
        let segments: Vec<_> = path.split('/').collect();
        if segments.len() != 5 || segments[0] != "adapter" || segments.iter().any(|s| s.is_empty())
        {
            return Err(
                "expected an adapter account path; use --all for every account you may trade"
                    .into(),
            );
        }
    }
    if command == "exec" && path.contains('?') {
        return Err(
            "exec takes no query (?...) in its path; put the parameters in the JSON body".into(),
        );
    }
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
}

fn clx_confirmation(scope: &str, authority: Option<&str>) -> String {
    match authority {
        Some("full") => format!(
            "Cancel every working order, then close every position of {scope}. Type yes to confirm: "
        ),
        Some("own") => format!(
            "Cancel only working orders TickBrew opened, then close only positions TickBrew opened, of {scope}. Type yes to confirm: "
        ),
        _ => format!(
            "Panic close of {scope}: with authority = own, cancel and close only what TickBrew opened; with authority = full, cancel every working order, then close every position. Type yes to confirm: "
        ),
    }
}

pub fn main(command: &str, args: Vec<OsString>) -> i32 {
    let parsed = match parse(command, args) {
        Ok(p) => p,
        Err(m) => return usage_error(command, &m),
    };
    if parsed.help {
        // A closed stdout (`| head -0`) ends quietly; `println!` would panic.
        let _ = out_line(&help(command));
        return OK;
    }
    let (config, path, timeout) = match setup(command, &parsed) {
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
        let (skip_confirmation, authority) = if command == "clx" && !parsed.yes && !parsed.all {
            commands::clx_confirmation_settings(&config, &path, timeout.min(Duration::from_secs(2)))
                .await
        } else {
            (false, None)
        };
        if command == "clx" && !parsed.yes && !skip_confirmation {
            let scope = if parsed.all {
                "every account you may trade"
            } else {
                &parsed.positional[0]
            };
            let mut answer = String::new();
            let confirmed = if std::io::stdin().is_terminal() {
                eprint!("{}", clx_confirmation(scope, authority.as_deref()));
                let _ = std::io::stderr().flush();
                std::io::stdin().read_line(&mut answer).is_ok()
                    && answer.trim().eq_ignore_ascii_case("yes")
            } else {
                false
            };
            if !confirmed {
                eprintln!("tickbrew clx: not confirmed; nothing was sent; pass --yes to confirm");
                return NOT_CONFIRMED;
            }
        }
        match (command, body) {
            ("clx", _) => commands::clx(&config, &path, timeout).await,
            ("engine-status", _) => commands::engine_status(&config).await,
            ("engine-start", _) => commands::engine_start(&config, timeout).await,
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

/// Maps an HTTP error status of the contract to an exit code, printing the error JSON on stderr. A 503 counts as
/// `engine_unavailable` (known not forwarded) only when the body is the contract error with that code.
pub fn refusal(status: u16, body: &[u8]) -> Option<i32> {
    let code = match status {
        400 | 401 | 403 | 404 | 409 => REFUSED,
        500 if serde_json::from_slice::<Value>(body)
            .is_ok_and(|v| v["error"]["code"] == "settings_not_saved") =>
        {
            REFUSED
        }
        503 if serde_json::from_slice::<Value>(body)
            .is_ok_and(|v| v["error"]["code"] == "engine_unavailable") =>
        {
            UNAVAILABLE
        }
        _ => return None,
    };
    err_line(body, status);
    Some(code)
}

#[cfg(test)]
mod tests {
    use super::normalize_path;

    #[test]
    fn a_lowercase_scheme_followed_by_slash_query_or_nothing_is_rewritten_to_the_http_form() {
        for (given, want) in [
            (
                "adapter:/sim/TickBrew/sim/SIM-001/orders",
                "adapter/sim/TickBrew/sim/SIM-001/orders",
            ),
            (
                "adapter:/cTrader/Fusion%20Markets/",
                "adapter/cTrader/Fusion%20Markets/",
            ),
            ("users:/me", "users/me"),
            (
                "search:?q=eur&kind=instrument",
                "search?q=eur&kind=instrument",
            ),
            ("adapter:", "adapter"),
            ("adapter:/", "adapter"),
            // The HTTP form, with or without a leading slash, is what it was.
            ("adapter/sim", "adapter/sim"),
            ("/adapter/sim", "adapter/sim"),
            ("search?q=eur", "search?q=eur"),
        ] {
            assert_eq!(normalize_path(given).as_deref(), Ok(want), "{given}");
        }
    }

    #[test]
    fn a_query_is_never_trimmed() {
        assert_eq!(
            normalize_path("search:?q=BTC/").as_deref(),
            Ok("search?q=BTC/")
        );
        assert_eq!(
            normalize_path("search:?q=a/&kind=instrument/").as_deref(),
            Ok("search?q=a/&kind=instrument/")
        );
        assert_eq!(
            normalize_path("search?q=BTC/").as_deref(),
            Ok("search?q=BTC/")
        );
    }

    #[test]
    fn any_other_text_with_a_colon_is_passed_through_as_the_base_commit_did() {
        for given in [
            "a:b/c",
            "x:y:z",
            "http://evil/x",
            "adapter:sim/TickBrew/sim/SIM-001",
            "Adapter:/sim",
            "adapter://x",
        ] {
            assert_eq!(normalize_path(given).as_deref(), Ok(given), "{given}");
        }
        assert_eq!(
            normalize_path("/a:b/c").as_deref(),
            Ok("a:b/c"),
            "a leading slash was always trimmed"
        );
    }

    #[test]
    fn empty_and_malformed_paths_stay_usage_errors() {
        for bad in ["", "/", "//", "adapter/a b", "adapter/x#y", "search:?q=a b"] {
            assert!(normalize_path(bad).is_err(), "{bad:?}");
        }
    }
}

#[cfg(test)]
mod authority_tests {
    #[test]
    fn full_confirmation_is_unchanged_and_own_names_its_scope() {
        assert_eq!(
            super::clx_confirmation("ACC-1", Some("full")),
            "Cancel every working order, then close every position of ACC-1. Type yes to confirm: "
        );
        assert_eq!(
            super::clx_confirmation("ACC-1", Some("own")),
            "Cancel only working orders TickBrew opened, then close only positions TickBrew opened, of ACC-1. Type yes to confirm: "
        );
        for authority in [Some("future"), None] {
            assert_eq!(
                super::clx_confirmation("ACC-1", authority),
                "Panic close of ACC-1: with authority = own, cancel and close only what TickBrew opened; with authority = full, cancel every working order, then close every position. Type yes to confirm: "
            );
        }
    }

    #[test]
    fn clx_help_explains_own_authority_and_left_exit_codes() {
        let text = super::help("clx");
        assert!(text.contains("authority = own"));
        assert!(text.contains("only what TickBrew opened"));
        assert!(text.contains("filled or left_external"));
        assert!(text.contains("left_unknown_owner"));
        assert!(text.contains("wins over 6"));
        assert!(text.contains("incomplete_accounts"));
    }

    #[test]
    fn help_lists_external_orders_resource() {
        for cmd in ["read", "watch", "exec"] {
            let text = super::help(cmd);
            assert!(
                text.contains("external_orders"),
                "{cmd} help must list external_orders"
            );
        }
    }
}
