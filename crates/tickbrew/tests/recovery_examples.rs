//! Contract and CLI option checks for the recovery examples
//! (`examples/systemd/tickbrew.service` and `examples/container/Containerfile`).
//!
//! Runs with no network, no systemd and no container runtime: it parses the example files and
//! verifies every `--option` passed to `tickbrew serve` and `tickbrew health` against the real
//! binary's `--help` output.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    process::Command,
};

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

#[test]
fn systemd_unit_matches_contract_and_serve_help() {
    let path = repo_root().join("examples/systemd/tickbrew.service");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    let sections = parse_systemd_unit(&text);

    assert_eq!(systemd_value(&sections, "Service", "Type"), Some("exec"));
    assert_eq!(
        systemd_value(&sections, "Service", "Restart"),
        Some("on-failure")
    );
    assert_eq!(
        systemd_value(&sections, "Service", "RestartPreventExitStatus"),
        Some("2")
    );
    assert_eq!(
        systemd_value(&sections, "Service", "RestartForceExitStatus"),
        Some("SIGHUP")
    );
    assert_eq!(systemd_value(&sections, "Service", "RestartSec"), Some("5"));
    assert_eq!(
        systemd_value(&sections, "Service", "KillMode"),
        Some("mixed")
    );
    let stop_sec = systemd_value(&sections, "Service", "TimeoutStopSec")
        .and_then(parse_duration_secs)
        .expect("TimeoutStopSec must be set in seconds");
    assert!(
        stop_sec >= 10,
        "TimeoutStopSec ({stop_sec}s) must be at least 10 s"
    );
    assert_eq!(
        systemd_value(&sections, "Install", "WantedBy"),
        Some("default.target")
    );

    let exec_start =
        systemd_value(&sections, "Service", "ExecStart").expect("[Service] must define ExecStart");
    let tokens: Vec<String> = exec_start.split_whitespace().map(str::to_owned).collect();
    assert_eq!(
        tokens.first().map(String::as_str),
        Some("%h/.local/bin/tickbrew"),
        "ExecStart must run %h/.local/bin/tickbrew: {exec_start}"
    );
    assert_eq!(
        tokens.get(1).map(String::as_str),
        Some("serve"),
        "ExecStart must run `serve` directly without `guard`: {exec_start}"
    );
    assert!(
        option_value(&tokens, "--config").is_some(),
        "ExecStart must pass --config: {exec_start}"
    );

    let serve_help = help_options("serve");
    let used = options_after_subcommand(&tokens, "serve");
    for opt in &used {
        assert!(
            serve_help.contains(opt),
            "systemd ExecStart uses {opt:?}, which is not in `tickbrew serve --help`: {serve_help:?}"
        );
    }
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
        Some("serve"),
        "ENTRYPOINT must run serve directly: {entrypoint:?}"
    );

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

    let mut serve_tokens = entrypoint.clone();
    serve_tokens.extend(cmd.iter().cloned());

    let serve_runtime = option_value(&serve_tokens, "--runtime-dir")
        .expect("ENTRYPOINT must pass --runtime-dir owned by the non-root user");
    assert!(
        option_value(&serve_tokens, "--state-dir").is_some(),
        "ENTRYPOINT must pass --state-dir owned by the non-root user"
    );

    let serve_help = help_options("serve");
    let serve_opts = options_after_subcommand(&serve_tokens, "serve");
    assert!(!serve_opts.is_empty());
    for opt in &serve_opts {
        assert!(
            serve_help.contains(opt),
            "Containerfile ENTRYPOINT/CMD uses {opt:?}, not in `tickbrew serve --help`: {serve_help:?}"
        );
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
        health_runtime, serve_runtime,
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
