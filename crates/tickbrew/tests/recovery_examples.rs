//! Contract and CLI option checks for the recovery examples (`examples/systemd` and
//! `examples/container/Containerfile`).
//!
//! Runs with no network and no container runtime, and starts no unit: it parses the example files and gives
//! what they pass to `tickbrew` to the real parsers. `systemd-analyze verify` reads the units where it exists.

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use tickbrew_engine::args::Args;

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Runs `tickbrew <subcommand> --help` and extracts every documented `--option` token.
fn help_options(subcommand: &str) -> BTreeSet<String> {
    let out = Command::new(BIN)
        .args([subcommand, "--help"])
        .output()
        .expect("run tickbrew --help");
    assert_eq!(
        out.status.code(),
        Some(0),
        "tickbrew {subcommand} --help failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8(out.stdout).expect("UTF-8 help text");
    extract_help_options(&text)
}

fn extract_help_options(text: &str) -> BTreeSet<String> {
    let mut options = BTreeSet::new();
    for raw in text.split_whitespace() {
        let trimmed =
            raw.trim_matches(|c: char| matches!(c, '[' | ']' | '(' | ')' | ',' | '.' | ':'));
        let flag = trimmed.split('=').next().unwrap_or(trimmed);
        if flag.starts_with("--")
            && flag.len() > 2
            && flag[2..]
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-')
        {
            options.insert(flag.to_owned());
        }
    }
    options
}

/// Collects every `--option` after `subcommand` in `tokens`, stopping at shell separators and
/// skipping the value of `--engine-arg` (which belongs to `tickbrew engine`, not `serve`).
fn options_after_subcommand(tokens: &[String], subcommand: &str) -> Vec<String> {
    let pos = tokens
        .iter()
        .position(|t| t == subcommand)
        .unwrap_or_else(|| panic!("subcommand {subcommand:?} not found in {tokens:?}"));
    let mut found = Vec::new();
    let mut skip_next = false;
    for token in &tokens[pos + 1..] {
        if skip_next {
            skip_next = false;
            continue;
        }
        if matches!(token.as_str(), "||" | "&&" | ";" | "|" | "--") {
            break;
        }
        let flag = token.split('=').next().unwrap_or(token);
        if flag == "--engine-arg" {
            found.push(flag.to_owned());
            if !token.contains('=') {
                skip_next = true;
            }
            continue;
        }
        if flag.starts_with("--") && flag.len() > 2 {
            found.push(flag.to_owned());
        }
    }
    found
}

fn option_value(tokens: &[String], option: &str) -> Option<String> {
    let prefix = format!("{option}=");
    let mut it = tokens.iter();
    while let Some(tok) = it.next() {
        if tok == option {
            return it.next().cloned();
        }
        if let Some(val) = tok.strip_prefix(&prefix) {
            return Some(val.to_owned());
        }
    }
    None
}

/// Parses an INI-style systemd unit into `section -> [(key, value)]`, ignoring comments and blanks
/// and joining backslash-continued lines.
fn parse_systemd_unit(text: &str) -> BTreeMap<String, Vec<(String, String)>> {
    let mut sections: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    let mut current_section = String::new();
    let mut logical = String::new();
    let mut continuing = false;

    for raw in text.lines() {
        let trimmed = raw.trim();
        if !continuing
            && (trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with(';'))
        {
            continue;
        }
        if let Some(prefix) = raw.strip_suffix('\\') {
            logical.push_str(prefix);
            logical.push(' ');
            continuing = true;
            continue;
        }
        logical.push_str(raw);
        continuing = false;
        let line = logical.trim().to_owned();
        logical.clear();

        if line.starts_with('[') && line.ends_with(']') {
            current_section = line[1..line.len() - 1].to_owned();
        } else if let Some((k, v)) = line.split_once('=') {
            sections
                .entry(current_section.clone())
                .or_default()
                .push((k.trim().to_owned(), v.trim().to_owned()));
        }
    }
    sections
}

fn systemd_value<'a>(
    sections: &'a BTreeMap<String, Vec<(String, String)>>,
    section: &str,
    key: &str,
) -> Option<&'a str> {
    sections
        .get(section)?
        .iter()
        .rev()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

/// Returns active Containerfile instructions as `(KEYWORD, rest)` with backslash continuations
/// collapsed and comment lines removed.
fn parse_containerfile(text: &str) -> Vec<(String, String)> {
    let mut instructions = Vec::new();
    let mut logical = String::new();
    let mut continuing = false;

    for raw in text.lines() {
        let trimmed = raw.trim();
        if trimmed.starts_with('#') {
            continue;
        }
        if !continuing && trimmed.is_empty() {
            continue;
        }
        if let Some(prefix) = raw.trim_end().strip_suffix('\\') {
            logical.push_str(prefix.trim());
            logical.push(' ');
            continuing = true;
            continue;
        }
        logical.push_str(trimmed);
        continuing = false;
        let line = logical.trim().to_owned();
        logical.clear();
        if let Some((keyword, rest)) = line.split_once(char::is_whitespace) {
            instructions.push((keyword.to_ascii_uppercase(), rest.trim().to_owned()));
        }
    }
    instructions
}

fn parse_duration_secs(value: &str) -> Option<u64> {
    if let Ok(secs) = value.parse::<u64>() {
        return Some(secs);
    }
    value.strip_suffix('s')?.parse::<u64>().ok()
}

type Unit = BTreeMap<String, Vec<(String, String)>>;

const TARGET: &str = "tickbrew.target";
const ENGINE: &str = "tickbrew-engine.service";
const SERVER: &str = "tickbrew-server.service";
const PROGRAM: &str = "%h/.local/bin/tickbrew";

fn unit_text(name: &str) -> String {
    let path = repo_root().join("examples/systemd").join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()))
}

fn unit(name: &str) -> Unit {
    parse_systemd_unit(&unit_text(name))
}

/// Every line of `key`, in order.
fn systemd_values<'a>(sections: &'a Unit, section: &str, key: &str) -> Vec<&'a str> {
    sections
        .get(section)
        .into_iter()
        .flatten()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
        .collect()
}

fn words(line: &str) -> Vec<String> {
    line.split_whitespace().map(str::to_owned).collect()
}

/// The command line of the one `ExecStart` of a service.
fn exec_start(sections: &Unit) -> Vec<String> {
    let lines = systemd_values(sections, "Service", "ExecStart");
    assert_eq!(lines.len(), 1, "one ExecStart: {lines:?}");
    words(lines[0])
}

/// The words of a command line with the specifiers of systemd replaced by directories of `dir`.
fn resolved(words: &[String], dir: &Path) -> Vec<OsString> {
    let at = |name: &str| dir.join(name).display().to_string();
    words
        .iter()
        .map(|word| {
            word.replace("%h", &at("home"))
                .replace("%t", &at("run"))
                .replace("%S", &at("state"))
                .into()
        })
        .collect()
}

fn tickbrew(args: &[OsString]) -> Output {
    Command::new(BIN).args(args).output().expect("run tickbrew")
}

/// The parser of `tickbrew <args>` takes every one of them: asked for help after them, it gives it.
fn accepted(args: &[String]) {
    let mut args: Vec<OsString> = args.iter().map(OsString::from).collect();
    args.push("--help".into());
    let out = tickbrew(&args);
    assert_eq!(out.status.code(), Some(0), "{args:?}: {out:?}");
}

#[test]
fn systemd_has_two_services_of_one_target_and_nothing_ties_them() {
    assert!(
        !repo_root()
            .join("examples/systemd/tickbrew.service")
            .exists(),
        "one unit would end the engine with its server"
    );
    let target = unit(TARGET);
    // Nothing else: another line could tie the two services, or stop one with the other.
    for (section, entries) in &target {
        for (key, value) in entries {
            assert!(
                matches!(
                    (section.as_str(), key.as_str()),
                    ("Unit", "Description" | "Wants") | ("Install", "WantedBy")
                ),
                "{TARGET}: [{section}] {key}={value}"
            );
        }
    }
    let wants: Vec<&str> = systemd_values(&target, "Unit", "Wants")
        .into_iter()
        .flat_map(str::split_whitespace)
        .collect();
    assert_eq!(wants, [ENGINE, SERVER]);
    assert_eq!(
        systemd_value(&target, "Install", "WantedBy"),
        Some("default.target")
    );

    for (name, other) in [(ENGINE, SERVER), (SERVER, ENGINE)] {
        let sections = unit(name);
        for (section, key, value) in [
            ("Unit", "PartOf", TARGET),
            // A passing failure is tried again with no end.
            ("Unit", "StartLimitIntervalSec", "0"),
            ("Service", "Type", "exec"),
            ("Service", "Restart", "on-failure"),
            ("Service", "RestartPreventExitStatus", "2"),
            ("Service", "RestartForceExitStatus", "SIGHUP"),
            ("Service", "RestartSec", "5"),
            ("Service", "KillMode", "mixed"),
        ] {
            assert_eq!(
                systemd_value(&sections, section, key),
                Some(value),
                "{name}: [{section}] {key}"
            );
        }
        for (section, entries) in &sections {
            for (key, value) in entries {
                // Ordering alone does not stop nor restart one because of the other.
                let ordering = name == SERVER && key == "After";
                assert!(
                    ordering || !value.contains(other),
                    "{name}: [{section}] {key}={value} ties it to {other}"
                );
                // It would be removed when this unit stops, under the other one.
                assert!(!key.starts_with("RuntimeDirectory"), "{name}: {key}");
                // The orderly stop of both is SIGTERM.
                assert!(key != "KillSignal" || value == "SIGTERM", "{name}: {value}");
            }
        }
    }
}

#[test]
fn the_service_of_the_engine_writes_its_configuration_and_runs_it() {
    let sections = unit(ENGINE);
    let stop_sec = systemd_value(&sections, "Service", "TimeoutStopSec")
        .and_then(parse_duration_secs)
        .expect("TimeoutStopSec must be set in seconds");
    assert!(
        stop_sec >= 15,
        "the engine has {stop_sec} s before the kill"
    );

    let before = systemd_values(&sections, "Service", "ExecStartPre");
    assert_eq!(before.len(), 2, "{before:?}");
    assert_eq!(
        before[0],
        "/usr/bin/install -d -m 0700 %t/tickbrew %S/tickbrew"
    );
    let write = words(before[1]);
    assert_eq!(write[..2], [PROGRAM, "engine-config"]);
    let run = exec_start(&sections);
    assert_eq!(run[..2], [PROGRAM, "engine"]);
    // Not the configuration of the Gateway, which has its users and tokens.
    assert_eq!(
        option_value(&run, "--config"),
        option_value(&write, "--output")
    );

    // The two commands, as they are written, with a configuration where the unit looks for it.
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let config = at("home/.config/tickbrew/gateway.json");
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    std::fs::create_dir_all(at("run/tickbrew")).unwrap();
    std::fs::write(
        &config,
        r#"{"users":[{"name":"alice","token":"token-of-alice"}],
            "accounts":[{"id":"SIM-001","owner":"alice","currency":"USD","starting_balance":"1"}],
            "instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                "start_price":"100.00","top_size":"10"}]}"#,
    )
    .unwrap();
    let out = tickbrew(&resolved(&write[1..], dir.path()));
    assert_eq!(out.status.code(), Some(0), "{out:?}");

    let args =
        Args::parse(resolved(&run[2..], dir.path())).expect("the engine takes its arguments");
    assert_eq!(args.socket, at("run/tickbrew/engine.sock"));
    let written = std::fs::read_to_string(args.config.as_ref().unwrap()).unwrap();
    assert!(written.contains("SIM-001"), "{written}");
    // Neither the user, who is also the owner of the account, nor the token.
    assert!(!written.contains("alice"), "{written}");
    assert!(!written.contains("token"), "{written}");
    assert_eq!(
        args.settings_file,
        Some(at("state/tickbrew/account-settings.json"))
    );
    // Its standard input is no lifeline: it would end at once.
    assert!(!args.exit_on_stdin_eof, "{args:?}");
}

#[test]
fn the_service_of_the_server_starts_no_engine_and_shares_its_socket() {
    let sections = unit(SERVER);
    assert_eq!(systemd_value(&sections, "Unit", "After"), Some(ENGINE));
    let run = exec_start(&sections);
    assert_eq!(run[..2], [PROGRAM, "serve"]);
    assert!(run.iter().any(|w| w == "--no-spawn-engine"), "{run:?}");
    assert!(option_value(&run, "--state-dir").is_none(), "{run:?}");

    let engine = exec_start(&unit(ENGINE));
    let engine_socket = option_value(&engine, "--socket");
    assert_eq!(option_value(&run, "--engine-socket"), engine_socket);
    let runtime = option_value(&run, "--runtime-dir").expect("--runtime-dir");
    assert_eq!(engine_socket, Some(format!("{runtime}/engine.sock")));
    let write = words(systemd_values(&unit(ENGINE), "Service", "ExecStartPre")[1]);
    assert_eq!(
        option_value(&run, "--config"),
        option_value(&write, "--config")
    );

    // With no configuration there it gets as far as reading it: the command line was taken.
    let dir = tempfile::tempdir().unwrap();
    let out = tickbrew(&resolved(&run[1..], dir.path()));
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("gateway.json"), "{said}");
    assert!(!said.contains("usage:"), "{said}");
}

#[test]
fn systemd_accepts_the_units() {
    let dir = tempfile::tempdir().unwrap();
    let mut verify = Command::new("systemd-analyze");
    verify.args(["verify", "--user", "--recursive-errors=no"]);
    for name in [TARGET, ENGINE, SERVER] {
        // The program is where the units are installed to; here it is the one just built.
        let path = dir.path().join(name);
        std::fs::write(&path, unit_text(name).replace(PROGRAM, BIN)).unwrap();
        verify.arg(path);
    }
    let out = verify
        .env("XDG_RUNTIME_DIR", dir.path())
        .env("XDG_CONFIG_HOME", dir.path().join("config"))
        // Its own directory first, then those of the system.
        .env("SYSTEMD_UNIT_PATH", format!("{}:", dir.path().display()))
        .output();
    let out = match out {
        Ok(out) => out,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => panic!("systemd-analyze: {e}"),
    };
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
    assert!(
        !said.contains("tickbrew"),
        "it has something to say: {said}"
    );
}

#[test]
fn containerfile_matches_contract_and_cli_help() {
    let path = repo_root().join("examples/container/Containerfile");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    let instructions = parse_containerfile(&text);

    assert!(
        instructions.iter().any(|(k, v)| {
            k == "ARG" && v == "BASE=registry.fedoraproject.org/fedora-minimal:45"
        }),
        "Containerfile must default BASE to registry.fedoraproject.org/fedora-minimal:45"
    );
    assert!(
        instructions
            .iter()
            .any(|(k, v)| k == "FROM" && (v == "${BASE}" || v == "$BASE")),
        "Containerfile must build FROM ${{BASE}}"
    );

    let user = instructions
        .iter()
        .rev()
        .find(|(k, _)| k == "USER")
        .map(|(_, v)| v.as_str())
        .expect("Containerfile must declare a non-root USER");
    let uid_part = user.split(':').next().unwrap_or(user);
    assert!(
        !uid_part.is_empty() && uid_part != "root" && uid_part != "0",
        "Containerfile USER must not be root: {user:?}"
    );

    let chown_owners: Vec<&str> = instructions
        .iter()
        .filter(|(k, _)| k == "RUN")
        .flat_map(|(_, v)| {
            let mut owners = Vec::new();
            let mut it = v.split_whitespace();
            while let Some(tok) = it.next() {
                if tok == "chown" {
                    for arg in it.by_ref() {
                        if !arg.starts_with('-') {
                            owners.push(arg);
                            break;
                        }
                    }
                }
            }
            owners
        })
        .collect();
    assert!(
        !chown_owners.is_empty(),
        "Containerfile must chown its directories to USER {user:?}"
    );
    for owner in &chown_owners {
        let chown_uid = owner.split(':').next().unwrap_or(owner);
        assert_eq!(
            chown_uid, uid_part,
            "chown uid in {owner:?} must match USER {user:?}"
        );
    }

    assert!(
        !instructions
            .iter()
            .any(|(k, v)| k == "ENV" && v.contains("TICKBREW_TOKEN")),
        "Containerfile must never bake TICKBREW_TOKEN into the image"
    );

    let entrypoint_pos = instructions
        .iter()
        .rposition(|(k, _)| k == "ENTRYPOINT")
        .expect("Containerfile must declare ENTRYPOINT");
    let entrypoint_raw = instructions[entrypoint_pos].1.as_str();
    let entrypoint: Vec<String> = serde_json::from_str(entrypoint_raw).unwrap_or_else(|e| {
        panic!("ENTRYPOINT must be exec-form JSON array: {e}: {entrypoint_raw}")
    });
    assert_eq!(
        entrypoint.first().map(String::as_str),
        Some("tickbrew"),
        "ENTRYPOINT must start with tickbrew: {entrypoint:?}"
    );
    assert_eq!(
        entrypoint.get(1).map(String::as_str),
        Some("guard"),
        "the engine outlives a server only when the first process is the guard: {entrypoint:?}"
    );
    let dashes = entrypoint
        .iter()
        .position(|t| t == "--")
        .expect("ENTRYPOINT must end the guard's options with --");
    let guard_tokens = entrypoint[1..dashes].to_vec();

    let cmd_pos = instructions
        .iter()
        .rposition(|(k, _)| k == "CMD")
        .expect("Containerfile must declare CMD with --config");
    assert!(
        cmd_pos > entrypoint_pos,
        "Containerfile CMD must appear after ENTRYPOINT"
    );
    let cmd_raw = instructions[cmd_pos].1.as_str();
    let cmd: Vec<String> = serde_json::from_str(cmd_raw)
        .unwrap_or_else(|e| panic!("CMD must be exec-form JSON array: {e}: {cmd_raw}"));
    assert!(
        option_value(&cmd, "--config").is_some(),
        "Containerfile CMD must pass --config: {cmd:?}"
    );

    // What follows `--`, and CMD, are the arguments of `serve`.
    let mut serve_tokens = vec!["serve".to_owned()];
    serve_tokens.extend(entrypoint[dashes + 1..].iter().cloned());
    serve_tokens.extend(cmd.iter().cloned());

    let runtime = option_value(&guard_tokens, "--runtime-dir")
        .expect("the guard must get --runtime-dir owned by the non-root user");
    for own in ["--runtime-dir", "--health-socket"] {
        assert!(
            option_value(&serve_tokens, own).is_none(),
            "{own} is the guard's: {serve_tokens:?}"
        );
    }
    for needed in ["--state-dir", "--listen"] {
        assert!(
            option_value(&serve_tokens, needed).is_some(),
            "serve must get {needed}: {serve_tokens:?}"
        );
    }
    accepted(&guard_tokens);

    // With `--help` the parser of `serve` does not reach the rules between options. It is run instead, with
    // the options the guard adds, every directory in one of the test and a configuration that is missing: it
    // gets as far as reading it.
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).display().to_string();
    let mut run = serve_tokens.clone();
    for (option, value) in [
        ("--config", at("gateway.json")),
        ("--state-dir", at("state")),
    ] {
        let given = run.iter().position(|t| t == option).expect(option);
        run[given + 1] = value;
    }
    run.splice(
        1..1,
        [
            "--runtime-dir".into(),
            at("run"),
            "--health-socket".into(),
            at("run/health.sock"),
        ],
    );
    let out = tickbrew(&run.iter().map(OsString::from).collect::<Vec<_>>());
    assert_eq!(out.status.code(), Some(2), "{run:?}: {out:?}");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(said.contains("gateway.json"), "{said}");
    assert!(!said.contains("usage:"), "{said}");

    // The stop of the container is the orderly one of the guard.
    for (keyword, signal) in &instructions {
        assert!(
            keyword != "STOPSIGNAL" || signal == "SIGTERM",
            "STOPSIGNAL {signal}"
        );
    }

    for (subcommand, tokens) in [("guard", &guard_tokens), ("serve", &serve_tokens)] {
        let help = help_options(subcommand);
        let used = options_after_subcommand(tokens, subcommand);
        assert!(!used.is_empty());
        for opt in &used {
            assert!(
                help.contains(opt),
                "Containerfile uses {opt:?}, not in `tickbrew {subcommand} --help`: {help:?}"
            );
        }
    }

    let healthcheck = instructions
        .iter()
        .rev()
        .find(|(k, _)| k == "HEALTHCHECK")
        .map(|(_, v)| v.as_str())
        .expect("Containerfile must declare HEALTHCHECK");
    let (hc_flags_str, hc_cmd_str) = healthcheck
        .split_once(" CMD ")
        .expect("HEALTHCHECK must contain CMD");
    let hc_flags: Vec<String> = hc_flags_str.split_whitespace().map(str::to_owned).collect();
    assert_eq!(
        option_value(&hc_flags, "--start-period").as_deref(),
        Some("180s"),
        "HEALTHCHECK must use --start-period=180s: {healthcheck}"
    );

    let hc_tokens: Vec<String> = hc_cmd_str.split_whitespace().map(str::to_owned).collect();
    assert!(
        hc_tokens
            .windows(2)
            .any(|w| w[0] == "tickbrew" && w[1] == "health"),
        "HEALTHCHECK must invoke `tickbrew health`: {healthcheck}"
    );
    let health_runtime =
        option_value(&hc_tokens, "--runtime-dir").expect("HEALTHCHECK must pass --runtime-dir");
    assert_eq!(
        health_runtime, runtime,
        "HEALTHCHECK --runtime-dir must match ENTRYPOINT --runtime-dir"
    );
    assert!(
        hc_cmd_str.contains("|| exit 1"),
        "HEALTHCHECK must map non-zero exit codes (such as 3, 4, 5) to 1: {healthcheck}"
    );

    let health_help = help_options("health");
    let health_opts = options_after_subcommand(&hc_tokens, "health");
    assert!(!health_opts.is_empty());
    for opt in &health_opts {
        assert!(
            health_help.contains(opt),
            "Containerfile HEALTHCHECK uses {opt:?}, not in `tickbrew health --help`: {health_help:?}"
        );
    }
}
