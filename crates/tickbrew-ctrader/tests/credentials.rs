use tickbrew_ctrader::credentials::{self, ConfigError};

fn scratch() -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix("ctrader-creds-test-")
        .tempdir_in("/var/tmp")
        .unwrap()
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
    std::fs::write(
        &p,
        "client_id = \"CID-SECRET\"\nbroken = = \"REF-SECRET\"\n",
    )
    .unwrap();
    let e = credentials::load(&p).unwrap_err();
    assert!(matches!(e, ConfigError::Invalid { .. }));
    assert!(!format!("{e} {e:?}").contains("SECRET"));
}

#[test]
fn a_missing_file_is_unreadable() {
    let d = scratch();
    let e = credentials::load(&d.path().join("missing.toml")).unwrap_err();
    assert!(matches!(
        e,
        ConfigError::Unreadable(std::io::ErrorKind::NotFound)
    ));
}

// F6: a credentials file inside a git working tree is refused before its contents are read.
#[test]
fn refuses_a_file_inside_a_git_working_tree_by_directory_file_or_ancestor() {
    for marker_is_dir in [true, false] {
        for nested in [false, true] {
            let d = scratch();
            if marker_is_dir {
                std::fs::create_dir(d.path().join(".git")).unwrap();
            } else {
                // A worktree or submodule has a `.git` file.
                std::fs::write(d.path().join(".git"), "gitdir: /elsewhere\n").unwrap();
            }
            let dir = if nested {
                let n = d.path().join("a").join("b");
                std::fs::create_dir_all(&n).unwrap();
                n
            } else {
                d.path().to_path_buf()
            };
            let p = dir.join("c.toml");
            std::fs::write(&p, "environment = \"demo\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n").unwrap();
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            let e = credentials::load(&p).unwrap_err();
            assert!(matches!(e, ConfigError::InsideGitWorkingTree(_)), "{e}");
            let text = format!("{e} {e:?}");
            assert!(text.contains("git working tree"), "{text}");
            assert!(text.contains(p.to_str().unwrap()), "{text}");
            assert!(!text.contains("SECRET"), "{text}");
        }
    }
}

// F6: the rule runs before the file is opened, so an unreadable file inside a repository still names the rule.
#[test]
fn the_git_rule_is_checked_before_the_file_is_read() {
    let d = scratch();
    std::fs::create_dir(d.path().join(".git")).unwrap();
    let p = d.path().join("c.toml");
    std::fs::write(&p, "not toml at all = =").unwrap();
    // Mode 000: opening it would fail with Unreadable(PermissionDenied) (or Permissions); the rule comes first.
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o000)).unwrap();
    let e = credentials::load(&p).unwrap_err();
    assert!(matches!(e, ConfigError::InsideGitWorkingTree(_)), "{e}");
}

// F6: a file in a tree without `.git` keeps loading, a `.git` next to (not above) the file's tree does not matter.
#[test]
fn a_file_outside_any_git_tree_still_loads() {
    let d = scratch();
    let sibling = d.path().join("repo");
    std::fs::create_dir_all(sibling.join(".git")).unwrap();
    let dir = d.path().join("private");
    std::fs::create_dir(&dir).unwrap();
    let p = dir.join("c.toml");
    std::fs::write(&p, "environment = \"demo\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n").unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    assert!(credentials::load(&p).is_ok());
}

const BODY: &str = "environment = \"demo\"\nclient_id = \"CID-SECRET\"\nclient_secret = \"CSEC-SECRET\"\naccess_token = \"ACC-SECRET\"\nrefresh_token = \"REF-SECRET\"\n";

fn write_private(p: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(p, BODY).unwrap();
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600)).unwrap();
}

// F6: the location rule over the configured path and over the resolved file, table-driven.
#[test]
fn the_git_rule_covers_the_configured_path_and_the_resolved_file() {
    use std::os::unix::fs::symlink;
    // (name, builds the layout under the scratch root and returns the path to load, expected refusal)
    type Case = (
        &'static str,
        fn(&std::path::Path) -> std::path::PathBuf,
        bool,
    );
    let cases: [Case; 7] = [
        (
            "file in repo with .git dir",
            |r| {
                std::fs::create_dir_all(r.join("repo/.git")).unwrap();
                write_private(&r.join("repo/c.toml"));
                r.join("repo/c.toml")
            },
            true,
        ),
        (
            "file in repo/sub",
            |r| {
                std::fs::create_dir_all(r.join("repo/.git")).unwrap();
                std::fs::create_dir_all(r.join("repo/sub")).unwrap();
                write_private(&r.join("repo/sub/c.toml"));
                r.join("repo/sub/c.toml")
            },
            true,
        ),
        (
            ".git as a plain file",
            |r| {
                std::fs::create_dir_all(r.join("repo")).unwrap();
                std::fs::write(r.join("repo/.git"), "gitdir: /elsewhere\n").unwrap();
                write_private(&r.join("repo/c.toml"));
                r.join("repo/c.toml")
            },
            true,
        ),
        (
            "outside link to a file in repo/sub",
            |r| {
                std::fs::create_dir_all(r.join("repo/.git")).unwrap();
                std::fs::create_dir_all(r.join("repo/sub")).unwrap();
                std::fs::create_dir_all(r.join("outside")).unwrap();
                write_private(&r.join("repo/sub/c.toml"));
                symlink(r.join("repo/sub/c.toml"), r.join("outside/link-in.toml")).unwrap();
                r.join("outside/link-in.toml")
            },
            true,
        ),
        (
            "outside directory link into repo/sub",
            |r| {
                std::fs::create_dir_all(r.join("repo/.git")).unwrap();
                std::fs::create_dir_all(r.join("repo/sub")).unwrap();
                std::fs::create_dir_all(r.join("outside")).unwrap();
                write_private(&r.join("repo/sub/c.toml"));
                symlink(r.join("repo/sub"), r.join("outside/dirlink")).unwrap();
                r.join("outside/dirlink/c.toml")
            },
            true,
        ),
        (
            "link inside repo pointing outside",
            |r| {
                std::fs::create_dir_all(r.join("repo/.git")).unwrap();
                std::fs::create_dir_all(r.join("outside")).unwrap();
                write_private(&r.join("outside/c.toml"));
                symlink(r.join("outside/c.toml"), r.join("repo/link-out.toml")).unwrap();
                r.join("repo/link-out.toml")
            },
            true,
        ),
        (
            "control outside any tree",
            |r| {
                std::fs::create_dir_all(r.join("repo/.git")).unwrap();
                std::fs::create_dir_all(r.join("outside")).unwrap();
                write_private(&r.join("outside/c.toml"));
                r.join("outside/c.toml")
            },
            false,
        ),
    ];
    for (name, build, refused) in cases {
        let d = scratch();
        let p = build(d.path());
        let res = credentials::load(&p);
        if refused {
            let e = res.expect_err(name);
            assert!(
                matches!(e, ConfigError::InsideGitWorkingTree(_)),
                "{name}: {e}"
            );
            let text = format!("{e} {e:?}");
            assert!(text.contains("git working tree"), "{name}: {text}");
            assert!(!text.contains("SECRET"), "{name}: {text}");
        } else {
            assert!(res.is_ok(), "{name}");
        }
    }
}

// F6: a probe failure other than "absent" refuses the file instead of letting it through.
#[test]
fn an_unprobeable_git_marker_fails_closed() {
    use std::os::unix::fs::PermissionsExt;
    let d = scratch();
    let dir = d.path().join("locked");
    std::fs::create_dir(&dir).unwrap();
    let inner = dir.join("inner");
    std::fs::create_dir(&inner).unwrap();
    let p = inner.join("c.toml");
    write_private(&p);
    // Without search permission on `locked`, probing `locked/.git` (and canonicalizing below it) fails with
    // PermissionDenied. Root bypasses the check, so skip then.
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).unwrap();
    let res = credentials::load(&p);
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    if std::fs::read_dir(&dir).is_ok() && res.is_ok() {
        return; // running with privileges that ignore directory modes
    }
    let e = res.unwrap_err();
    assert!(
        matches!(
            e,
            ConfigError::Unreadable(std::io::ErrorKind::PermissionDenied)
        ),
        "{e}"
    );
    assert!(!format!("{e} {e:?}").contains("SECRET"));
}
