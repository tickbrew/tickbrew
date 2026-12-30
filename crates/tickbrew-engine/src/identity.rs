//! Canonical configuration identity digest shared by the engine and `tickbrew serve`.

use std::{
    collections::BTreeMap,
    io,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
};

use tickbrew_proto::config::{
    AccountConfig, CLX_DEADLINE_MS, CTRADER_DEFAULT_URL, CacheDatabaseConfig, CtraderConfig,
    EngineConfig, InstrumentConfig, Oms,
};

use crate::args::{Args, Fault};

const DIGEST_PREFIX: &[u8] = b"tickbrew-engine-config-v1\0";

struct CanonicalHasher(blake3::Hasher);

impl CanonicalHasher {
    fn new() -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(DIGEST_PREFIX);
        Self(hasher)
    }

    fn u8(&mut self, value: u8) {
        self.0.update(&[value]);
    }

    fn bool(&mut self, value: bool) {
        self.u8(u8::from(value));
    }

    fn u16(&mut self, value: u16) {
        self.0.update(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.0.update(&value.to_le_bytes());
    }

    fn i64(&mut self, value: i64) {
        self.0.update(&value.to_le_bytes());
    }

    fn bytes(&mut self, value: &[u8]) {
        self.u64(value.len() as u64);
        self.0.update(value);
    }

    fn str(&mut self, value: &str) {
        self.bytes(value.as_bytes());
    }

    fn opt_str(&mut self, value: Option<&str>) {
        self.bool(value.is_some());
        if let Some(s) = value {
            self.str(s);
        }
    }

    fn opt_bytes(&mut self, value: Option<&[u8]>) {
        self.bool(value.is_some());
        if let Some(b) = value {
            self.bytes(b);
        }
    }

    fn finish_hex(self) -> String {
        self.0.finalize().to_hex().to_string()
    }
}

/// Resolves the existing prefix of `dir` with `std::fs::canonicalize`, keeping any non-existent
/// trailing components as given.
fn resolve_dir(dir: &Path) -> io::Result<PathBuf> {
    let mut cur = dir;
    let mut tail = Vec::new();
    loop {
        match std::fs::canonicalize(cur) {
            Ok(mut base) => {
                for part in tail.into_iter().rev() {
                    base.push(part);
                }
                return Ok(base);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let Some(parent) = cur.parent() else {
                    return Ok(dir.to_path_buf());
                };
                if let Some(last) = cur.components().next_back() {
                    tail.push(last.as_os_str().to_os_string());
                }
                cur = parent;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Resolves the directory of `path` to an absolute canonical path and keeps the final file name
/// as given, never following a symlink at the file itself.
fn resolve_path(path: &Path) -> io::Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    match (abs.parent(), abs.file_name()) {
        (Some(parent), Some(name)) => Ok(resolve_dir(parent)?.join(name)),
        _ => resolve_dir(&abs),
    }
}

/// Computes the canonical lowercase hexadecimal BLAKE3 digest of an engine invocation from its
/// parsed arguments and validated configuration.
///
/// Included: the parsed configuration (with defaults materialized), `--seed`, `--interval-ms`,
/// `--fault`, `--outlive-parent`, and the paths of `--settings-file`, the winning `--script` for
/// each symbol, `--command-log`, and `ctrader.credentials` (each with its parent directory
/// resolved and its file name kept as given). Excluded: `--socket`, `--config` path,
/// `--exit-on-stdin-eof`, and the contents of any external file. Neither the digest nor its inputs
/// are ever logged.
pub fn config_digest(args: &Args, config: &EngineConfig) -> io::Result<String> {
    let Args {
        socket: _,            // transport endpoint, excluded by contract
        config: _,            // config file path excluded; parsed EngineConfig is hashed
        exit_on_stdin_eof: _, // parent-lifeline plumbing; outliving behavior is in `outlive_parent`
        seed,
        interval_ms,
        scripts,
        settings_file,
        command_log,
        fault,
        outlive_parent,
    } = args;

    let EngineConfig {
        accounts,
        instruments,
        ctrader,
        cache_database,
        clx_deadline_ms,
    } = config;

    let resolved_settings = settings_file.as_deref().map(resolve_path).transpose()?;
    let resolved_command_log = command_log.as_deref().map(resolve_path).transpose()?;

    let mut h = CanonicalHasher::new();

    // Parsed configuration (spacing, key order and omitted defaults do not matter).
    h.u64(accounts.len() as u64);
    for a in accounts {
        let AccountConfig {
            id,
            oms,
            currency,
            starting_balance,
        } = a;
        h.str(id);
        h.str(match oms {
            Oms::Netting => "netting",
            Oms::Hedging => "hedging",
        });
        h.str(currency);
        h.str(starting_balance);
    }

    h.u64(instruments.len() as u64);
    for i in instruments {
        let InstrumentConfig {
            symbol,
            tick_size,
            size_increment,
            quote_currency,
            start_price,
            top_size,
            description,
            asset_class,
            category,
        } = i;
        h.str(symbol);
        h.str(tick_size);
        h.str(size_increment);
        h.str(quote_currency);
        h.str(start_price);
        h.str(top_size);
        h.opt_str(description.as_deref());
        h.opt_str(asset_class.as_deref());
        h.opt_str(category.as_deref());
    }

    h.u64(ctrader.len() as u64);
    for c in ctrader {
        let CtraderConfig {
            id,
            credentials,
            ctid_trader_account_id,
            symbols,
            url,
        } = c;
        let resolved_creds = resolve_path(Path::new(credentials))?;
        h.str(id);
        h.bytes(resolved_creds.as_os_str().as_bytes());
        h.i64(*ctid_trader_account_id);
        h.u64(symbols.len() as u64);
        for s in symbols {
            h.str(s);
        }
        h.str(url.as_deref().unwrap_or(CTRADER_DEFAULT_URL));
    }

    h.bool(cache_database.is_some());
    if let Some(cache) = cache_database {
        let CacheDatabaseConfig { kind, host, port } = cache;
        h.str(kind);
        h.str(host);
        h.u16(*port);
    }

    h.u64(clx_deadline_ms.unwrap_or(CLX_DEADLINE_MS));

    // Engine arguments affecting behavior.
    h.opt_bytes(
        resolved_settings
            .as_deref()
            .map(|p| p.as_os_str().as_bytes()),
    );
    h.u64(*seed);
    h.u64(*interval_ms);

    // Winning script for each symbol (the last `--script` for a symbol wins, matching `setup`).
    let mut winning_scripts: BTreeMap<&str, &Path> = BTreeMap::new();
    for (symbol, path) in scripts {
        winning_scripts.insert(symbol.as_str(), path.as_path());
    }
    h.u64(winning_scripts.len() as u64);
    for (symbol, path) in winning_scripts {
        let resolved = resolve_path(path)?;
        h.str(symbol);
        h.bytes(resolved.as_os_str().as_bytes());
    }

    h.opt_bytes(
        resolved_command_log
            .as_deref()
            .map(|p| p.as_os_str().as_bytes()),
    );
    h.u8(match fault {
        None => 0,
        Some(Fault::ExitAfterReceive) => 1,
    });
    h.bool(*outlive_parent);

    Ok(h.finish_hex())
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ffi::OsString, os::unix::fs::symlink};

    use tickbrew_proto::config::{
        AccountConfig, CTRADER_DEFAULT_URL, CacheDatabaseConfig, CtraderConfig, EngineConfig,
        InstrumentConfig, Oms,
    };

    use super::*;

    fn parse_args(args: &[&str]) -> Args {
        Args::parse(args.iter().map(OsString::from)).unwrap()
    }

    #[test]
    fn digest_is_lowercase_hex_blake3_and_ignores_formatting_key_order_defaults_and_excluded_args()
    {
        let compact = r#"{"accounts":[{"id":"SIM-001","currency":"USD","starting_balance":"1000000"}],"instruments":[{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD","start_price":"100.00","top_size":"10"}],"cache_database":{"type":"redis"},"ctrader":[{"id":"CT-1","credentials":"/etc/tickbrew/demo.json","ctid_trader_account_id":42,"symbols":["EURUSD"]}]}"#;
        let explicit_reordered = r#"{
            "clx_deadline_ms": 10000,
            "ctrader": [
                {
                    "url": "wss://demo.ctraderapi.com:5035",
                    "symbols": ["EURUSD"],
                    "ctid_trader_account_id": 42,
                    "credentials": "/etc/tickbrew/demo.json",
                    "id": "CT-1"
                }
            ],
            "cache_database": {
                "port": 6379,
                "host": "127.0.0.1",
                "type": "redis"
            },
            "instruments": [
                {
                    "top_size": "10",
                    "start_price": "100.00",
                    "quote_currency": "USD",
                    "size_increment": "1",
                    "tick_size": "0.25",
                    "symbol": "SYN"
                }
            ],
            "accounts": [
                {
                    "starting_balance": "1000000",
                    "currency": "USD",
                    "oms": "netting",
                    "id": "SIM-001"
                }
            ]
        }"#;

        let cfg_a: EngineConfig = serde_json::from_str(compact).unwrap();
        let cfg_b: EngineConfig = serde_json::from_str(explicit_reordered).unwrap();
        cfg_a.validate().unwrap();
        cfg_b.validate().unwrap();

        let args_a = parse_args(&["--socket", "/tmp/a.sock", "--config", "/tmp/config-a.json"]);
        let args_b = parse_args(&[
            "--socket",
            "/tmp/b.sock",
            "--config",
            "/tmp/config-b.json",
            "--exit-on-stdin-eof",
            "--seed",
            "42",
            "--interval-ms",
            "250",
        ]);

        let d_a = config_digest(&args_a, &cfg_a).unwrap();
        let d_b = config_digest(&args_b, &cfg_b).unwrap();
        assert_eq!(d_a.len(), 64, "{d_a}");
        assert!(
            d_a.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "must be lowercase hex: {d_a}"
        );
        assert_eq!(d_a, d_b);
    }

    #[test]
    fn digest_winning_script_and_ctrader_default_url_rules() {
        let dir = tempfile::tempdir().unwrap();
        let s1 = dir.path().join("first.txt");
        let s2 = dir.path().join("second.txt");
        let cfg = EngineConfig::dev();

        let one = parse_args(&[
            "--socket",
            "/tmp/s",
            "--script",
            &format!("SYN={}", s2.display()),
        ]);
        let overridden = parse_args(&[
            "--socket",
            "/tmp/s",
            "--script",
            &format!("SYN={}", s1.display()),
            "--script",
            &format!("SYN={}", s2.display()),
        ]);
        assert_eq!(
            config_digest(&one, &cfg).unwrap(),
            config_digest(&overridden, &cfg).unwrap(),
            "last --script for a symbol wins"
        );

        let mut cfg_omitted = cfg.clone();
        cfg_omitted.ctrader.push(CtraderConfig {
            id: "CT-1".into(),
            credentials: dir.path().join("demo.toml").to_string_lossy().into_owned(),
            ctid_trader_account_id: 100,
            symbols: vec!["EURUSD".into()],
            url: None,
        });
        let mut cfg_explicit = cfg_omitted.clone();
        cfg_explicit.ctrader[0].url = Some(CTRADER_DEFAULT_URL.into());
        assert_eq!(
            config_digest(&one, &cfg_omitted).unwrap(),
            config_digest(&one, &cfg_explicit).unwrap(),
            "explicit default ctrader url matches omitted"
        );
    }

    #[test]
    fn digest_changes_uniquely_for_every_included_field() {
        let dir = tempfile::tempdir().unwrap();
        let settings_a = dir.path().join("settings-a.json");
        let settings_b = dir.path().join("settings-b.json");
        let script_a = dir.path().join("script-a.txt");
        let script_b = dir.path().join("script-b.txt");
        let log_a = dir.path().join("cmd-a.jsonl");
        let log_b = dir.path().join("cmd-b.jsonl");
        let creds_a = dir.path().join("creds-a.toml");
        let creds_b = dir.path().join("creds-b.toml");

        let mut base_cfg = EngineConfig::dev();
        base_cfg.ctrader.push(CtraderConfig {
            id: "CT-1".into(),
            credentials: creds_a.to_string_lossy().into_owned(),
            ctid_trader_account_id: 100,
            symbols: vec!["EURUSD".into()],
            url: None,
        });
        base_cfg.cache_database = Some(CacheDatabaseConfig {
            kind: "redis".into(),
            host: "127.0.0.1".into(),
            port: 6379,
        });

        let base_args = parse_args(&[
            "--socket",
            "/tmp/engine.sock",
            "--settings-file",
            settings_a.to_str().unwrap(),
            "--script",
            &format!("SYN={}", script_a.display()),
            "--command-log",
            log_a.to_str().unwrap(),
        ]);
        let base = config_digest(&base_args, &base_cfg).unwrap();

        type Mutator<'a> = (&'static str, Box<dyn Fn(&mut Args, &mut EngineConfig) + 'a>);
        let cases: Vec<Mutator<'_>> = vec![
            (
                "accounts.len",
                Box::new(|_, c| {
                    c.accounts.push(AccountConfig {
                        id: "SIM-003".into(),
                        oms: Oms::Netting,
                        currency: "USD".into(),
                        starting_balance: "1000000".into(),
                    });
                }),
            ),
            (
                "account.id",
                Box::new(|_, c| c.accounts[0].id = "SIM-999".into()),
            ),
            (
                "account.oms",
                Box::new(|_, c| c.accounts[0].oms = Oms::Hedging),
            ),
            (
                "account.currency",
                Box::new(|_, c| c.accounts[0].currency = "EUR".into()),
            ),
            (
                "account.starting_balance",
                Box::new(|_, c| c.accounts[0].starting_balance = "500000".into()),
            ),
            (
                "instruments.len",
                Box::new(|_, c| {
                    c.instruments.push(InstrumentConfig {
                        symbol: "SYN2".into(),
                        tick_size: "0.25".into(),
                        size_increment: "1".into(),
                        quote_currency: "USD".into(),
                        start_price: "100.00".into(),
                        top_size: "10".into(),
                        description: None,
                        asset_class: None,
                        category: None,
                    });
                }),
            ),
            (
                "instrument.symbol",
                Box::new(|_, c| c.instruments[0].symbol = "ALT".into()),
            ),
            (
                "instrument.tick_size",
                Box::new(|_, c| c.instruments[0].tick_size = "0.50".into()),
            ),
            (
                "instrument.size_increment",
                Box::new(|_, c| c.instruments[0].size_increment = "2".into()),
            ),
            (
                "instrument.quote_currency",
                Box::new(|_, c| c.instruments[0].quote_currency = "EUR".into()),
            ),
            (
                "instrument.start_price",
                Box::new(|_, c| c.instruments[0].start_price = "200.00".into()),
            ),
            (
                "instrument.top_size",
                Box::new(|_, c| c.instruments[0].top_size = "20".into()),
            ),
            (
                "instrument.description",
                Box::new(|_, c| c.instruments[0].description = Some("Synthetic".into())),
            ),
            (
                "instrument.asset_class",
                Box::new(|_, c| c.instruments[0].asset_class = Some("equity".into())),
            ),
            (
                "instrument.category",
                Box::new(|_, c| c.instruments[0].category = Some("index".into())),
            ),
            ("ctrader.len", Box::new(|_, c| c.ctrader.clear())),
            (
                "ctrader.id",
                Box::new(|_, c| c.ctrader[0].id = "CT-2".into()),
            ),
            (
                "ctrader.credentials",
                Box::new(|_, c| {
                    c.ctrader[0].credentials = creds_b.to_string_lossy().into_owned();
                }),
            ),
            (
                "ctrader.ctid_trader_account_id",
                Box::new(|_, c| c.ctrader[0].ctid_trader_account_id = 200),
            ),
            (
                "ctrader.symbols",
                Box::new(|_, c| c.ctrader[0].symbols.push("GBPUSD".into())),
            ),
            (
                "ctrader.url",
                Box::new(|_, c| c.ctrader[0].url = Some("wss://127.0.0.1:5035".into())),
            ),
            (
                "cache_database.none",
                Box::new(|_, c| c.cache_database = None),
            ),
            (
                "cache_database.kind",
                Box::new(|_, c| c.cache_database.as_mut().unwrap().kind = "sqlite".into()),
            ),
            (
                "cache_database.host",
                Box::new(|_, c| c.cache_database.as_mut().unwrap().host = "::1".into()),
            ),
            (
                "cache_database.port",
                Box::new(|_, c| c.cache_database.as_mut().unwrap().port = 6380),
            ),
            (
                "clx_deadline_ms",
                Box::new(|_, c| c.clx_deadline_ms = Some(5_000)),
            ),
            (
                "args.settings_file.none",
                Box::new(|a, _| a.settings_file = None),
            ),
            (
                "args.settings_file.path",
                Box::new(|a, _| a.settings_file = Some(settings_b.clone())),
            ),
            ("args.seed", Box::new(|a, _| a.seed = 99)),
            ("args.interval_ms", Box::new(|a, _| a.interval_ms = 100)),
            ("args.scripts.none", Box::new(|a, _| a.scripts.clear())),
            (
                "args.scripts.symbol",
                Box::new(|a, _| a.scripts[0].0 = "ALT".into()),
            ),
            (
                "args.scripts.path",
                Box::new(|a, _| a.scripts[0].1 = script_b.clone()),
            ),
            (
                "args.command_log.none",
                Box::new(|a, _| a.command_log = None),
            ),
            (
                "args.command_log.path",
                Box::new(|a, _| a.command_log = Some(log_b.clone())),
            ),
            (
                "args.fault",
                Box::new(|a, _| a.fault = Some(Fault::ExitAfterReceive)),
            ),
            (
                "args.outlive_parent",
                Box::new(|a, _| a.outlive_parent = true),
            ),
        ];

        let mut seen: BTreeMap<String, &'static str> = BTreeMap::new();
        for (name, mutate) in cases {
            let mut args = base_args.clone();
            let mut cfg = base_cfg.clone();
            mutate(&mut args, &mut cfg);
            let digest = config_digest(&args, &cfg).unwrap();
            assert_ne!(digest, base, "field {name} must change the digest");
            if let Some(prev) = seen.insert(digest, name) {
                panic!("field {name} produced the same digest as {prev}");
            }
        }
    }

    #[test]
    fn digest_resolves_parent_dir_and_keeps_leaf_name_for_all_paths() {
        let dir = tempfile::tempdir().unwrap();
        let real_dir = dir.path().join("real");
        std::fs::create_dir(&real_dir).unwrap();
        let other_dir = dir.path().join("other");
        std::fs::create_dir(&other_dir).unwrap();
        let link_dir = dir.path().join("link");
        symlink(&real_dir, &link_dir).unwrap();

        let real_file = real_dir.join("target.dat");
        let other_file = other_dir.join("target.dat");
        let via_dir_link = link_dir.join("target.dat");
        let file_link = dir.path().join("leaf-link.dat");
        symlink(&real_file, &file_link).unwrap();

        let cfg = EngineConfig::dev();
        let cwd = std::fs::canonicalize(std::env::current_dir().unwrap()).unwrap();

        // Check settings_file, scripts, command_log, and ctrader.credentials consistently:
        // directory symlinks resolve to the same digest; leaf file symlinks stay distinct;
        // relative paths resolve against the current working directory.
        let check_kind = |label: &str, digest_for: &dyn Fn(&Path) -> String| {
            let d_real = digest_for(&real_file);
            assert_eq!(d_real.len(), 64);
            assert_ne!(
                digest_for(&other_file),
                d_real,
                "{label}: other dir differs"
            );
            assert_eq!(
                digest_for(&via_dir_link),
                d_real,
                "{label}: dir symlink matches before file exists"
            );
            assert_ne!(
                digest_for(&file_link),
                d_real,
                "{label}: leaf symlink is not followed before target exists"
            );

            // Relative path resolves against cwd, so it matches cwd/<name> and differs from other_dir/<name>.
            let rel = Path::new("relative-check.dat");
            assert_eq!(
                digest_for(rel),
                digest_for(&cwd.join(rel)),
                "{label}: relative path resolves against cwd"
            );
            assert_ne!(
                digest_for(rel),
                digest_for(&other_dir.join(rel)),
                "{label}: relative path from another dir differs"
            );
        };

        let run_all = || {
            check_kind("settings_file", &|p| {
                let mut args = parse_args(&["--socket", "/tmp/s"]);
                args.settings_file = Some(p.to_path_buf());
                config_digest(&args, &cfg).unwrap()
            });
            check_kind("scripts", &|p| {
                let mut args = parse_args(&["--socket", "/tmp/s"]);
                args.scripts = vec![("SYN".into(), p.to_path_buf())];
                config_digest(&args, &cfg).unwrap()
            });
            check_kind("command_log", &|p| {
                let mut args = parse_args(&["--socket", "/tmp/s"]);
                args.command_log = Some(p.to_path_buf());
                config_digest(&args, &cfg).unwrap()
            });
            check_kind("ctrader.credentials", &|p| {
                let args = parse_args(&["--socket", "/tmp/s"]);
                let mut c = cfg.clone();
                c.ctrader.push(CtraderConfig {
                    id: "CT-1".into(),
                    credentials: p.to_string_lossy().into_owned(),
                    ctid_trader_account_id: 100,
                    symbols: vec!["EURUSD".into()],
                    url: None,
                });
                config_digest(&args, &c).unwrap()
            });
        };

        // Before the target file exists on disk.
        run_all();
        // After the target file exists on disk (file symlink must still not be followed).
        std::fs::write(&real_file, "data").unwrap();
        run_all();
    }
}
