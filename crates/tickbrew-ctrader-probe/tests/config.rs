mod common;

use std::process::Command;

use common::{scratch, write_config};
use ctrader_probe::config::{self, ConfigError};

#[test]
fn accepts_a_private_demo_file() {
    let d = scratch();
    let c = config::load(&write_config(&d, "demo", 0o600)).unwrap();
    assert_eq!(c.access_token.expose(), "ACC-SECRET");
}

#[test]
fn refuses_group_or_other_access() {
    let d = scratch();
    for mode in [0o640, 0o604, 0o660, 0o644, 0o700 | 0o010] {
        let e = config::load(&write_config(&d, "demo", mode)).unwrap_err();
        assert!(matches!(e, ConfigError::Permissions(_)), "mode {mode:o}");
        assert!(!e.to_string().contains("SECRET"));
    }
}

#[test]
fn refuses_a_non_demo_environment() {
    let d = scratch();
    let e = config::load(&write_config(&d, "live", 0o600)).unwrap_err();
    assert!(matches!(e, ConfigError::NotDemo));
}

#[test]
fn debug_redacts_every_secret() {
    let d = scratch();
    let c = config::load(&write_config(&d, "demo", 0o600)).unwrap();
    let s = format!("{c:?} {:#?}", c.client_secret);
    assert!(!s.contains("SECRET") && s.contains("<redacted>") && s.contains("demo"));
}

#[test]
fn invalid_file_errors_do_not_echo_contents() {
    let d = scratch();
    let p = write_config(&d, "demo", 0o600);
    std::fs::write(
        &p,
        "client_id = \"CID-SECRET\"\nbroken = = \"REF-SECRET\"\n",
    )
    .unwrap();
    let e = config::load(&p).unwrap_err();
    assert!(matches!(e, ConfigError::Invalid { .. }));
    assert!(!format!("{e} {e:?}").contains("SECRET"));
}

#[test]
fn binary_fails_cleanly_on_a_missing_config_and_prints_help() {
    let d = scratch();
    let bin = env!("CARGO_BIN_EXE_ctrader-probe");
    let o = Command::new(bin)
        .arg("--config")
        .arg(d.path().join("missing.toml"))
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.code(), Some(1));
    assert!(err.contains("cannot read the credentials file") && !err.contains("panicked"));
    assert!(o.stdout.is_empty());
    let h = Command::new(bin).arg("--help").output().unwrap();
    assert!(h.status.success() && String::from_utf8_lossy(&h.stdout).contains("--trade"));
}

#[test]
fn binary_never_prints_secrets_from_a_malformed_file() {
    let d = scratch();
    let p = write_config(&d, "demo", 0o600);
    std::fs::write(&p, "environment = \"demo\"\nclient_id = \"FAKE-SECRET-ZX81\"\nclient_secret = FAKE-SECRET-ZX81 oops\n").unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_ctrader-probe"))
        .arg("--config")
        .arg(&p)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(1));
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(!all.contains("ZX81") && !all.is_empty());
}

#[test]
fn binary_refuses_a_live_url_with_exit_2_before_connecting() {
    let d = scratch();
    let p = write_config(&d, "demo", 0o600);
    let o = Command::new(env!("CARGO_BIN_EXE_ctrader-probe"))
        .args(["--url", "wss://live.ctraderapi.com:5036", "--config"])
        .arg(&p)
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(2));
    assert!(o.stdout.is_empty() && String::from_utf8_lossy(&o.stderr).contains("url not allowed"));
}
