use tickbrew_ctrader::credentials::{self, ConfigError};

fn scratch() -> tempfile::TempDir {
    tempfile::Builder::new().prefix("ctrader-creds-test-").tempdir_in("/var/tmp").unwrap()
}

fn write_config(dir: &tempfile::TempDir, env: &str, mode: u32) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let p = dir.path().join("c.toml");
    std::fs::write(&p, format!("environment = \"{env}\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(mode)).unwrap();
    p
}

#[test]
fn accepts_a_private_demo_file() {
    let d = scratch();
    let c = credentials::load(&write_config(&d, "demo", 0o600)).unwrap();
    assert_eq!(c.access_token.expose(), "ACC-SECRET");
}

#[test]
fn refuses_group_or_other_access() {
    let d = scratch();
    for mode in [0o640, 0o604, 0o660, 0o644, 0o700 | 0o010] {
        let e = credentials::load(&write_config(&d, "demo", mode)).unwrap_err();
        assert!(matches!(e, ConfigError::Permissions(_)), "mode {mode:o}");
        assert!(!e.to_string().contains("SECRET"));
    }
}

#[test]
fn refuses_a_non_demo_environment() {
    let d = scratch();
    let e = credentials::load(&write_config(&d, "live", 0o600)).unwrap_err();
    assert!(matches!(e, ConfigError::NotDemo));
}

#[test]
fn debug_redacts_every_secret() {
    let d = scratch();
    let c = credentials::load(&write_config(&d, "demo", 0o600)).unwrap();
    let s = format!("{c:?} {:#?}", c.client_secret);
    assert!(!s.contains("SECRET") && s.contains("<redacted>") && s.contains("demo"));
}

#[test]
fn invalid_file_errors_do_not_echo_contents() {
    let d = scratch();
    let p = write_config(&d, "demo", 0o600);
    std::fs::write(&p, "client_id = \"CID-SECRET\"\nbroken = = \"REF-SECRET\"\n").unwrap();
    let e = credentials::load(&p).unwrap_err();
    assert!(matches!(e, ConfigError::Invalid { .. }));
    assert!(!format!("{e} {e:?}").contains("SECRET"));
}

#[test]
fn a_missing_file_is_unreadable() {
    let d = scratch();
    let e = credentials::load(&d.path().join("missing.toml")).unwrap_err();
    assert!(matches!(e, ConfigError::Unreadable(std::io::ErrorKind::NotFound)));
}
