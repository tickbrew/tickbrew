//! Per-account settings, held under a lifetime file lock and saved before applying.
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};
use tickbrew_proto::{
    AccountSettings, ErrorCode,
    settings::{Authority, PositionMode},
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    v: u64,
    accounts: BTreeMap<String, BTreeMap<String, String>>,
}

#[derive(Debug)]
pub struct SettingsStore {
    path: Option<PathBuf>,
    // Closing the descriptor releases flock; the lock file itself is never removed.
    _lock: Option<File>,
    current: BTreeMap<String, AccountSettings>,
    unconfigured: BTreeMap<String, BTreeMap<String, String>>,
}

/// Why the settings could not be loaded. Each variant carries the message for people.
#[derive(Debug)]
pub enum LoadError {
    /// It passes by itself: another process holds the lock of the settings file, or an I/O error that is not
    /// permanent.
    Transient(String),
    /// A person has to correct it.
    Invalid(String),
}

impl LoadError {
    /// The failure of `doing` with an I/O error, classified by [`crate::is_permanent_io_error`].
    pub(crate) fn io(doing: impl std::fmt::Display, error: std::io::Error) -> Self {
        let message = format!("{doing}: {error}");
        if crate::is_permanent_io_error(&error) {
            Self::Invalid(message)
        } else {
            Self::Transient(message)
        }
    }
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transient(message) | Self::Invalid(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for LoadError {}

impl From<String> for LoadError {
    fn from(message: String) -> Self {
        Self::Invalid(message)
    }
}

/// One account entry of the file. A file written before `authority` existed carries none: it means `full`,
/// except for a `netting` account that kept external positions apart, where neither value keeps what the account
/// did and its owner has to choose (`docs/account-authority.md`).
fn migrate(
    path: &Path,
    account: &str,
    current: AccountSettings,
    mut values: BTreeMap<String, String>,
) -> Result<AccountSettings, String> {
    let fail = |e: String| format!("{}: {account}: {e}", path.display());
    let external = values.remove("external_positions");
    if let Some(value) = &external
        && !matches!(value.as_str(), "apart" | "join")
    {
        return Err(fail(format!(
            "external_positions: invalid value {:?}",
            tickbrew_proto::settings::diagnostic_fragment(value)
        )));
    }
    let next = current.patched(&values).map_err(|(_, e)| fail(e))?;
    if !values.contains_key("authority") {
        let netting = next.position_mode == PositionMode::Netting;
        if netting && external.as_deref() != Some("join") {
            return Err(fail(
                r#"with position_mode = netting, add "authority": "full" or "authority": "own" to this account (external_positions no longer exists)"#
                    .into(),
            ));
        }
        if netting || external.is_some() {
            eprintln!(
                "tickbrew-engine: {}: account {account}: TickBrew now has full authority over the account (authority = full)",
                path.display()
            );
        }
    }
    Ok(next)
}

/// The values the file keeps for an account: the non-default ones, and always the `authority` of a `netting`
/// account, so the file is not read back as one written before it existed.
fn saved_values(settings: AccountSettings) -> BTreeMap<String, String> {
    let mut values = settings.non_defaults();
    if settings.position_mode == PositionMode::Netting {
        let authority = match settings.authority {
            Authority::Full => "full",
            Authority::Own => "own",
        };
        values.insert("authority".into(), authority.into());
    }
    values
}

fn suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

impl SettingsStore {
    pub fn load(
        path: Option<&Path>,
        accounts: impl IntoIterator<Item = String>,
    ) -> Result<Self, LoadError> {
        let mut store = Self {
            path: path.map(Path::to_owned),
            _lock: None,
            current: accounts
                .into_iter()
                .map(|id| (id, AccountSettings::default()))
                .collect(),
            unconfigured: BTreeMap::new(),
        };
        let Some(path) = path else {
            return Ok(store);
        };
        if path.file_name().is_none() {
            return Err(LoadError::Invalid(format!(
                "{}: settings file path must have a file name",
                path.display()
            )));
        }
        let load = || -> Result<(File, Option<Document>), LoadError> {
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(suffix(path, ".lock"))
                .map_err(|e| LoadError::io("locking", e))?;
            loop {
                match rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)
                {
                    Err(rustix::io::Errno::INTR) => continue,
                    Err(rustix::io::Errno::WOULDBLOCK) => {
                        return Err(LoadError::Transient(
                            "the settings file is in use by another engine".into(),
                        ));
                    }
                    Err(e) => return Err(LoadError::io("locking", e.into())),
                    Ok(()) => break,
                }
            }
            let document = match std::fs::read_to_string(path) {
                Ok(text) => Some(
                    serde_json::from_str::<Document>(&text).map_err(|e| format!("parsing: {e}"))?,
                ),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => return Err(LoadError::io("reading", e)),
            };
            Ok((lock, document))
        };
        let (lock, document) = load().map_err(|error| {
            let name = |message| format!("{}: {message}", path.display());
            match error {
                LoadError::Transient(message) => LoadError::Transient(name(message)),
                LoadError::Invalid(message) => LoadError::Invalid(name(message)),
            }
        })?;
        store._lock = Some(lock);
        if let Some(document) = document {
            if document.v != 1 {
                return Err(LoadError::Invalid(format!(
                    "{}: unsupported settings version {}",
                    path.display(),
                    document.v
                )));
            }
            for (account, values) in document.accounts {
                if let Some(current) = store.current.get_mut(&account) {
                    *current = migrate(path, &account, *current, values)?;
                } else {
                    eprintln!(
                        "tickbrew-engine: {}: preserving unconfigured account {}",
                        path.display(),
                        tickbrew_proto::settings::diagnostic_fragment(&account)
                    );
                    store.unconfigured.insert(account, values);
                }
            }
        }
        Ok(store)
    }

    pub fn get(&self, account: &str) -> Option<AccountSettings> {
        self.current.get(account).copied()
    }

    pub fn messages(&self) -> impl Iterator<Item = tickbrew_proto::EngineMessage> + '_ {
        self.current.iter().map(|(account, settings)| {
            tickbrew_proto::EngineMessage::AccountSettings {
                account: account.clone(),
                command_id: None,
                persisted: self.path.is_some(),
                settings: *settings,
            }
        })
    }

    pub fn prepare(
        &self,
        account: &str,
        patch: &BTreeMap<String, String>,
    ) -> Result<AccountSettings, (ErrorCode, String)> {
        let current = self.get(account).ok_or_else(|| {
            (
                ErrorCode::UnknownAccount,
                format!(
                    "unknown account {:?}",
                    tickbrew_proto::settings::diagnostic_fragment(account)
                ),
            )
        })?;
        current.patched(patch)
    }

    pub fn snapshot(&self) -> BTreeMap<String, AccountSettings> {
        self.current.clone()
    }

    pub fn save_and_apply(
        &mut self,
        account: &str,
        next: AccountSettings,
    ) -> Result<tickbrew_proto::EngineMessage, (ErrorCode, String)> {
        if let Some(path) = &self.path {
            let mut accounts = self.unconfigured.clone();
            for (id, settings) in &self.current {
                let values = saved_values(if id == account { next } else { *settings });
                if !values.is_empty() {
                    accounts.insert(id.clone(), values);
                }
            }
            let document = Document { v: 1, accounts };
            Self::save(path, &document).map_err(|e| {
                (
                    ErrorCode::SettingsNotSaved,
                    format!("{}: {e}", path.display()),
                )
            })?;
        }
        self.current.insert(account.to_owned(), next);
        Ok(tickbrew_proto::EngineMessage::AccountSettings {
            account: account.to_owned(),
            command_id: None,
            persisted: self.path.is_some(),
            settings: next,
        })
    }

    #[cfg(test)]
    fn set(
        &mut self,
        account: &str,
        patch: &BTreeMap<String, String>,
    ) -> Result<tickbrew_proto::EngineMessage, (ErrorCode, String)> {
        let next = self.prepare(account, patch)?;
        self.save_and_apply(account, next)
    }

    fn save(path: &Path, document: &Document) -> std::io::Result<()> {
        let tmp = suffix(path, ".tmp");
        let result = (|| {
            match std::fs::remove_file(&tmp) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp)?;
            let bytes = serde_json::to_vec(document)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            std::fs::rename(&tmp, path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
            return result;
        }
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        if let Err(e) = File::open(parent).and_then(|dir| dir.sync_all()) {
            eprintln!(
                "tickbrew-engine: warning: syncing directory for {}: {e}",
                path.display()
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{PermissionsExt, symlink};

    // A child inherits lock descriptors between fork and exec. Serialize spawning
    // with tests that release and reacquire a file lock, including failed loads.
    static SPAWN_AND_RELOAD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn only_a_permanent_io_error_needs_a_person() {
        use std::io::{Error, ErrorKind};

        for kind in [
            ErrorKind::InvalidInput,
            ErrorKind::InvalidData,
            ErrorKind::NotFound,
            ErrorKind::NotADirectory,
            ErrorKind::IsADirectory,
            ErrorKind::PermissionDenied,
            ErrorKind::ReadOnlyFilesystem,
        ] {
            let error = LoadError::io("locking", Error::from(kind));
            assert!(matches!(error, LoadError::Invalid(_)), "{kind:?}");
        }
        for errno in [rustix::io::Errno::NAMETOOLONG, rustix::io::Errno::LOOP] {
            let error = LoadError::io("locking", errno.into());
            assert!(matches!(error, LoadError::Invalid(_)), "{errno:?}");
        }
        for errno in [
            rustix::io::Errno::NOSPC,
            rustix::io::Errno::DQUOT,
            rustix::io::Errno::IO,
            rustix::io::Errno::NOMEM,
            rustix::io::Errno::MFILE,
            rustix::io::Errno::NOLCK,
        ] {
            let error = LoadError::io("reading", errno.into());
            assert!(matches!(error, LoadError::Transient(_)), "{errno:?}");
            assert_eq!(
                error.to_string(),
                format!("reading: {}", Error::from(errno))
            );
        }
    }

    #[test]
    fn startup_diagnostic_truncates_unconfigured_account() {
        let _guard = SPAWN_AND_RELOAD.lock().unwrap_or_else(|e| e.into_inner());
        const MARKER: &str = "TICKBREW_DIAGNOSTIC_CHILD";
        let account = "x".repeat(1000);
        if std::env::var_os(MARKER).is_some() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("settings.json");
            std::fs::write(
                &path,
                serde_json::json!({"v":1,"accounts":{account:{}}}).to_string(),
            )
            .unwrap();
            assert!(load(&path).is_ok());
            return;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "settings::tests::startup_diagnostic_truncates_unconfigured_account",
                "--nocapture",
            ])
            .env(MARKER, "1")
            .output()
            .unwrap();
        assert!(output.status.success());
        let log = String::from_utf8(output.stderr).unwrap();
        assert!(
            log.contains(&tickbrew_proto::settings::diagnostic_fragment(&account)),
            "{log}"
        );
        assert!(!log.contains(&account), "{log}");
        assert_eq!(
            log.lines()
                .filter(|line| line.contains("preserving unconfigured account"))
                .count(),
            1
        );
    }

    fn load(path: &Path) -> Result<SettingsStore, String> {
        SettingsStore::load(Some(path), ["SIM-001".to_owned()]).map_err(|e| e.to_string())
    }
    fn patch() -> BTreeMap<String, String> {
        BTreeMap::from([("warnings_confirm".into(), "off".into())])
    }
    #[test]
    fn a_migrated_netting_account_is_saved_with_its_authority() {
        let _guard = SPAWN_AND_RELOAD.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(
            &path,
            r#"{"v":1,"accounts":{"SIM-001":{"position_mode":"netting","external_positions":"join"},"other":{"external_positions":"apart"}}}"#,
        )
        .unwrap();
        let mut store = load(&path).unwrap();
        // Loading rewrites nothing.
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains(r#""external_positions":"join""#)
        );
        store.set("SIM-001", &patch()).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(&path).unwrap())
                .unwrap(),
            serde_json::json!({"v":1,"accounts":{
                "SIM-001":{"authority":"full","position_mode":"netting","warnings_confirm":"off"},
                "other":{"external_positions":"apart"}}})
        );
        drop(store);
        assert!(load(&path).is_ok());
    }

    #[test]
    fn legacy_warnings_is_unknown_in_patch_and_file() {
        let _guard = SPAWN_AND_RELOAD.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut store = load(&path).unwrap();
        assert_eq!(
            store.set(
                "SIM-001",
                &BTreeMap::from([("warnings".into(), "off".into())])
            ),
            Err((ErrorCode::InvalidValue, "warnings: unknown setting".into()))
        );
        assert_eq!(store.get("SIM-001"), Some(AccountSettings::default()));
        assert!(!path.exists());
        drop(store);
        std::fs::write(
            &path,
            r#"{"v":1,"accounts":{"SIM-001":{"warnings":"off"}}}"#,
        )
        .unwrap();
        assert_eq!(
            load(&path).unwrap_err(),
            format!("{}: SIM-001: warnings: unknown setting", path.display())
        );
    }

    #[test]
    fn missing_restart_sparse_private_and_lock() {
        let _guard = SPAWN_AND_RELOAD.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut store = load(&path).unwrap();
        assert_eq!(store.get("SIM-001"), Some(AccountSettings::default()));
        assert!(
            load(&path)
                .unwrap_err()
                .contains(&path.display().to_string())
        );
        store.set("SIM-001", &patch()).unwrap();
        store
            .set(
                "SIM-001",
                &BTreeMap::from([("warnings_popup".into(), "off".into())]),
            )
            .unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::metadata(path.with_extension("json.lock"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"v":1,"accounts":{"SIM-001":{"warnings_popup":"off","warnings_confirm":"off"}}})
        );
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.find("warnings_confirm").unwrap() < text.find("warnings_popup").unwrap());
        drop(store);
        let mut store = load(&path).unwrap();
        assert_eq!(
            store.get("SIM-001").unwrap().warnings_popup,
            tickbrew_proto::settings::Warnings::Off
        );
        assert_eq!(
            store.get("SIM-001").unwrap().warnings_confirm,
            tickbrew_proto::settings::Warnings::Off
        );
        store
            .set(
                "SIM-001",
                &BTreeMap::from([
                    ("warnings_popup".into(), "on".into()),
                    ("warnings_confirm".into(), "on".into()),
                ]),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&std::fs::read_to_string(path).unwrap())
                .unwrap(),
            serde_json::json!({"v":1,"accounts":{}})
        );
    }
    #[test]
    fn corrupt_version_keys_support_and_extra_fields_name_file() {
        let _guard = SPAWN_AND_RELOAD.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        for content in [
            "{",
            r#"{"v":2,"accounts":{}}"#,
            r#"{"v":1,"accounts":{"SIM-001":{"bad":"on"}}}"#,
            r#"{"v":1,"accounts":{"SIM-001":{"warnings_confirm":"bad"}}}"#,
            r#"{"v":1,"accounts":{"SIM-001":{"virtual_stops":"venue"}}}"#,
            r#"{"v":1,"accounts":{},"extra":1}"#,
            r#"{"v":1,"accounts":{"other":{"key":false}}}"#,
        ] {
            std::fs::write(&path, content).unwrap();
            assert!(
                load(&path)
                    .unwrap_err()
                    .contains(&path.display().to_string()),
                "{content}"
            );
        }
    }
    #[test]
    fn preserves_unconfigured_and_unlinks_stale_tmp_without_following() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let foreign = serde_json::json!({"future":"value","warnings_confirm":"anything"});
        std::fs::write(
            &path,
            serde_json::json!({"v":1,"accounts":{"other":foreign}}).to_string(),
        )
        .unwrap();
        let mut store = load(&path).unwrap();
        let tmp = dir.path().join("settings.json.tmp");
        std::fs::write(&tmp, "leftover").unwrap();
        store.set("SIM-001", &patch()).unwrap();
        let target = dir.path().join("untouched");
        std::fs::write(&target, "original").unwrap();
        symlink(&target, &tmp).unwrap();
        store.set("SIM-001", &patch()).unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "original");
        assert!(!tmp.exists());
        let value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(value["accounts"]["other"], foreign);
    }
}

#[cfg(test)]
mod save_failure_tests {
    use super::*;
    #[test]
    fn rename_failure_removes_tmp_and_keeps_memory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut store = SettingsStore::load(Some(&path), ["SIM-001".to_owned()]).unwrap();
        std::fs::create_dir(&path).unwrap();
        let before = store.get("SIM-001");
        let error = store
            .set(
                "SIM-001",
                &BTreeMap::from([("warnings_confirm".into(), "off".into())]),
            )
            .unwrap_err();
        assert_eq!(error.0, ErrorCode::SettingsNotSaved);
        assert!(error.1.contains(&path.display().to_string()));
        assert_eq!(store.get("SIM-001"), before);
        assert!(path.is_dir());
        assert!(!suffix(&path, ".tmp").exists());
    }
    #[test]
    fn lock_is_close_on_exec_and_accounts_are_sorted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        let mut store = SettingsStore::load(Some(&path), ["Z".to_owned(), "A".to_owned()]).unwrap();
        let flags = rustix::io::fcntl_getfd(store._lock.as_ref().unwrap()).unwrap();
        assert!(flags.contains(rustix::io::FdFlags::CLOEXEC));
        let patch = BTreeMap::from([("warnings_confirm".into(), "off".into())]);
        store.set("Z", &patch).unwrap();
        store.set("A", &patch).unwrap();
        let text = std::fs::read_to_string(path).unwrap();
        assert!(text.find(r#""A""#).unwrap() < text.find(r#""Z""#).unwrap());
    }
}
