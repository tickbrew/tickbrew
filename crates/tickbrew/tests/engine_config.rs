//! Black-box tests of `tickbrew engine-config`: it writes the engine's part of a configuration for an engine
//! that no server starts (`docs/engine-outlives-gateway.md` § Without the guard).

#![cfg(target_os = "linux")]

mod common;

use std::{
    io::Read,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output},
};

use common::{SERIAL, Server};

const BIN: &str = env!("CARGO_BIN_EXE_tickbrew");

/// A configuration with everything that is of the Gateway only: users, tokens, administrators and owners.
const CONFIG: &str = r#"{
  "users": [
    {"name": "userzelda", "token": "tok-zelda-secret"},
    {"name": "userorion", "token": "tok-orion-secret"}
  ],
  "administrators": ["userorion"],
  "accounts": [
    {"id": "SIM-001", "owner": "userzelda", "currency": "USD", "starting_balance": "1000000"},
    {"id": "SIM-002", "owner": "userorion", "currency": "USD", "starting_balance": "5000"}
  ],
  "instruments": [
    {"symbol": "SYN", "tick_size": "0.25", "size_increment": "1", "quote_currency": "USD",
     "start_price": "100.00", "top_size": "10"}
  ]
}"#;

struct Scratch(tempfile::TempDir);

impl Scratch {
    /// With [`CONFIG`] in `gateway.json` and an empty directory `out`.
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("gateway.json"), CONFIG).unwrap();
        std::fs::create_dir(dir.path().join("out")).unwrap();
        Self(dir)
    }

    fn config(&self) -> PathBuf {
        self.0.path().join("gateway.json")
    }

    fn out(&self) -> PathBuf {
        self.0.path().join("out")
    }

    fn output(&self) -> PathBuf {
        self.out().join("engine-config.json")
    }

    /// The names left in `out`.
    fn left(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(self.out())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn command(&self) -> Command {
        engine_config(&self.config(), &self.output())
    }
}

fn engine_config(config: &Path, output: &Path) -> Command {
    let mut command = Command::new(BIN);
    command
        .arg("engine-config")
        .arg("--config")
        .arg(config)
        .arg("--output")
        .arg(output);
    command
}

fn run(mut command: Command) -> Output {
    command.output().expect("run tickbrew engine-config")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// `0`, one line on stdout that says where, nothing on stderr.
fn written(out: &Output, output: &Path) {
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    let line = text(&out.stdout);
    assert_eq!(line.lines().count(), 1, "{line}");
    assert!(line.contains(output.to_str().unwrap()), "{line}");
}

/// The exit status `code`, the reason on stderr and nothing on stdout.
fn refused(out: &Output, code: i32) -> String {
    assert_eq!(out.status.code(), Some(code), "{out:?}");
    assert!(out.stdout.is_empty(), "{out:?}");
    let line = text(&out.stderr);
    assert!(line.starts_with("tickbrew engine-config: "), "{line}");
    line
}

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o7777
}

#[test]
fn the_bytes_are_those_that_serve_writes() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scratch = Scratch::new();
    written(&run(scratch.command()), &scratch.output());

    let server = Server::start(&[
        "--config".to_owned(),
        scratch.config().to_str().unwrap().to_owned(),
    ]);
    let served = std::fs::read(server.dir.path().join("rt/engine-config.json")).unwrap();
    let ours = std::fs::read(scratch.output()).unwrap();
    assert_eq!(text(&ours), text(&served));
    assert_eq!(ours, served);
}

#[test]
fn no_user_token_administrator_nor_owner_is_written() {
    let scratch = Scratch::new();
    written(&run(scratch.command()), &scratch.output());
    let out = std::fs::read_to_string(scratch.output()).unwrap();
    for needle in [
        "userzelda",
        "userorion",
        "tok-zelda-secret",
        "tok-orion-secret",
        "users",
        "token",
        "administrators",
        "owner",
    ] {
        assert!(!out.contains(needle), "{needle} is in {out}");
    }
    assert!(out.contains("SIM-001") && out.contains("SIM-002") && out.contains("SYN"));
    assert_eq!(scratch.left(), ["engine-config.json"]);
}

#[test]
fn an_older_file_is_replaced_as_a_whole_with_mode_0600() {
    let scratch = Scratch::new();
    std::fs::write(scratch.output(), "the old one").unwrap();
    std::fs::set_permissions(scratch.output(), std::fs::Permissions::from_mode(0o644)).unwrap();
    let inode = std::fs::metadata(scratch.output()).unwrap().ino();
    let mut reader = std::fs::File::open(scratch.output()).unwrap();

    // Also with a mask that would take the owner's right to write.
    let mut command = Command::new("sh");
    command
        .args(["-c", r#"umask 0277; exec "$@""#, "sh", BIN, "engine-config"])
        .arg("--config")
        .arg(scratch.config())
        .arg("--output")
        .arg(scratch.output());
    written(&run(command), &scratch.output());

    assert_eq!(mode(&scratch.output()), 0o600);
    assert_ne!(std::fs::metadata(scratch.output()).unwrap().ino(), inode);
    // Who had the old one open reads it whole.
    let mut old = String::new();
    reader.read_to_string(&mut old).unwrap();
    assert_eq!(old, "the old one");
    assert!(
        std::fs::read_to_string(scratch.output())
            .unwrap()
            .contains("SIM-001")
    );
    assert_eq!(scratch.left(), ["engine-config.json"]);
}

#[test]
fn a_symbolic_link_is_replaced_and_not_followed() {
    let scratch = Scratch::new();
    let target = scratch.0.path().join("target");
    std::fs::write(&target, "untouched").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::os::unix::fs::symlink(&target, scratch.output()).unwrap();

    written(&run(scratch.command()), &scratch.output());

    let meta = std::fs::symlink_metadata(scratch.output()).unwrap();
    assert!(meta.is_file(), "the link is gone");
    assert_eq!(mode(&scratch.output()), 0o600);
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "untouched");
    assert_eq!(mode(&target), 0o644);
}

#[test]
fn wrong_arguments_are_2() {
    let scratch = Scratch::new();
    let with = |args: &[&str]| {
        let mut command = Command::new(BIN);
        command
            .arg("engine-config")
            .args(args)
            .current_dir(scratch.out());
        refused(&run(command), 2)
    };
    let config = scratch.config();
    let config = config.to_str().unwrap();
    assert!(with(&[]).contains("--config is required"));
    assert!(with(&["--config", config]).contains("--output is required"));
    assert!(with(&["--output", "o"]).contains("--config is required"));
    assert!(with(&["--nope"]).contains("unknown argument"));
    assert!(with(&["extra"]).contains("unknown argument"));
    for flag in ["--config", "--output"] {
        let needs = format!("{flag} needs a value");
        assert!(with(&[flag]).contains(&needs));
        assert!(with(&[flag, ""]).contains(&needs));
        assert!(with(&[&format!("{flag}=")]).contains(&needs));
    }
    assert!(scratch.left().is_empty());

    // Each option may also carry its value.
    let config = format!("--config={config}");
    let output = format!("--output={}", scratch.output().display());
    let mut command = Command::new(BIN);
    command.args(["engine-config", &config, &output]);
    written(&run(command), &scratch.output());
}

#[test]
fn an_output_that_cannot_be_written_is_2_and_leaves_nothing() {
    let scratch = Scratch::new();
    let config = scratch.config();

    let missing = scratch.out().join("missing/engine-config.json");
    let line = refused(&run(engine_config(&config, &missing)), 2);
    assert!(line.contains(missing.to_str().unwrap()), "{line}");
    assert!(scratch.left().is_empty(), "no directory is created");

    std::fs::create_dir(scratch.output()).unwrap();
    let line = refused(&run(scratch.command()), 2);
    assert!(line.contains("is a directory"), "{line}");
    assert!(scratch.output().is_dir());
    assert_eq!(scratch.left(), ["engine-config.json"]);
    std::fs::remove_dir(scratch.output()).unwrap();

    // Root writes in any directory.
    if rustix::process::geteuid().is_root() {
        return;
    }
    std::fs::set_permissions(scratch.out(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let out = run(scratch.command());
    std::fs::set_permissions(scratch.out(), std::fs::Permissions::from_mode(0o700)).unwrap();
    refused(&out, 2);
    assert!(scratch.left().is_empty());
}

#[test]
fn a_wrong_configuration_is_2_and_no_value_of_it_is_told() {
    let scratch = Scratch::new();
    std::fs::write(scratch.output(), "the old one").unwrap();
    let secret = "tok-zelda-secret";
    let user = r#"{"name":"userzelda","token":"tok-zelda-secret"}"#;
    let cases = [
        // Not JSON.
        format!(r#"{{"users":[{user}"#),
        // A token where something else belongs: the parser names the text it found.
        format!(r#"{{"users":"{secret}","accounts":[],"instruments":[]}}"#),
        // A token as a key.
        format!(r#"{{"users":[],"accounts":[],"instruments":[],"{secret}":1}}"#),
        // Rules of the configuration, which name users and accounts.
        CONFIG.replace("tok-orion-secret", secret),
        CONFIG.replace(r#""owner": "userorion""#, r#""owner": "tok-zelda-secret""#),
        CONFIG.replace(r#""symbol": "SYN""#, r#""symbol": """#),
        CONFIG.replace("5000", secret),
    ];
    for case in cases {
        std::fs::write(scratch.config(), &case).unwrap();
        let line = refused(&run(scratch.command()), 2);
        for value in [secret, "tok-orion-secret", "userzelda", "userorion"] {
            assert!(!line.contains(value), "{value} is told: {line}");
        }
        assert!(
            line.contains(scratch.config().to_str().unwrap()),
            "it names the file: {line}"
        );
        assert_eq!(
            std::fs::read_to_string(scratch.output()).unwrap(),
            "the old one",
            "{case}"
        );
        assert_eq!(scratch.left(), ["engine-config.json"]);
    }

    // Where the text is wrong is said.
    std::fs::write(scratch.config(), "{\n  nope").unwrap();
    let line = refused(&run(scratch.command()), 2);
    assert!(line.contains("line 2"), "{line}");

    std::fs::remove_file(scratch.config()).unwrap();
    let line = refused(&run(scratch.command()), 2);
    assert!(line.contains("No such file"), "{line}");
}

/// A limit of 0 bytes for files makes the write fail once the new file exists, as a full disk does.
#[test]
fn a_passing_failure_is_1_and_leaves_the_old_file_alone() {
    let scratch = Scratch::new();
    std::fs::write(scratch.output(), "the old one").unwrap();
    let mut command = Command::new("sh");
    command
        .args([
            "-c",
            r#"trap '' XFSZ; ulimit -f 0; exec "$@""#,
            "sh",
            BIN,
            "engine-config",
        ])
        .arg("--config")
        .arg(scratch.config())
        .arg("--output")
        .arg(scratch.output());
    let line = refused(&run(command), 1);
    assert!(line.contains(scratch.output().to_str().unwrap()), "{line}");
    assert_eq!(
        std::fs::read_to_string(scratch.output()).unwrap(),
        "the old one"
    );
    assert_eq!(scratch.left(), ["engine-config.json"]);
}

#[test]
fn refuses_to_overwrite_the_configuration_itself() {
    let scratch = Scratch::new();
    let config = scratch.config();
    let orig_ino = std::fs::metadata(&config).unwrap().ino();
    let cfg_link = scratch.0.path().join("cfg-link.json");
    let out_link = scratch.out().join("out-link.json");
    let hard = scratch.out().join("hard.json");
    std::os::unix::fs::symlink(&config, &cfg_link).unwrap();
    std::os::unix::fs::symlink(&config, &out_link).unwrap();
    std::fs::hard_link(&config, &hard).unwrap();

    let cases: Vec<(&str, PathBuf, PathBuf)> = vec![
        ("same path", config.clone(), config.clone()),
        (
            "relative output",
            config.clone(),
            PathBuf::from("gateway.json"),
        ),
        (
            "relative config",
            PathBuf::from("./gateway.json"),
            config.clone(),
        ),
        ("symlink config", cfg_link.clone(), config.clone()),
        ("symlink output", config.clone(), out_link.clone()),
        ("both symlinks", cfg_link.clone(), out_link.clone()),
        ("hard link output", config.clone(), hard.clone()),
        ("hard link config", hard.clone(), config.clone()),
    ];

    for (label, cfg, out) in cases {
        let mut command = engine_config(&cfg, &out);
        command.current_dir(scratch.0.path());
        let line = refused(&run(command), 2);
        assert!(
            line.contains("is the configuration itself"),
            "{label}: {line}"
        );
        for secret in [
            "tok-zelda-secret",
            "tok-orion-secret",
            "userzelda",
            "userorion",
        ] {
            assert!(!line.contains(secret), "{label} leaked {secret}: {line}");
        }
        assert_eq!(
            std::fs::read_to_string(&config).unwrap(),
            CONFIG,
            "{label}: config was modified"
        );
        assert_eq!(
            std::fs::metadata(&config).unwrap().ino(),
            orig_ino,
            "{label}: config inode changed"
        );
        assert!(
            std::fs::symlink_metadata(&out_link)
                .unwrap()
                .file_type()
                .is_symlink(),
            "{label}: symlink output was replaced"
        );
        assert_eq!(scratch.left(), ["hard.json", "out-link.json"], "{label}");
    }

    let mut help = Command::new(BIN);
    help.args(["engine-config", "--help"]);
    let out = run(help);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let usage = text(&out.stdout);
    assert!(usage.contains("same file as --config"), "{usage}");
}
