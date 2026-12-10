//! Credentials file: `environment = "demo"`, `client_id`, `client_secret`, `access_token`,
//! `refresh_token`. Secrets never reach `Debug`, `Display` or error messages.

use std::fmt;
use std::path::Path;

use serde::Deserialize;

/// A secret string whose `Debug` output is redacted.
#[derive(Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// The secret value; call only when putting it on the wire.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// Credentials of the Open API application and of one demo grant.
#[derive(Debug, Deserialize)]
pub struct Credentials {
    pub environment: String,
    pub client_id: Secret,
    pub client_secret: Secret,
    pub access_token: Secret,
    pub refresh_token: Secret,
}

/// Why the credentials file was refused. Messages never contain file contents.
#[derive(Debug)]
pub enum ConfigError {
    Unreadable(std::io::ErrorKind),
    /// The mode has group or other bits set (the value is the permission bits only).
    Permissions(u32),
    Invalid { line: Option<usize> },
    NotDemo,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable(k) => write!(f, "cannot read the credentials file ({k})"),
            Self::Permissions(m) => write!(
                f,
                "credentials file mode {m:03o} is accessible by group or others; run chmod 600 on it"
            ),
            Self::Invalid { line: Some(l) } => {
                write!(f, "credentials file is invalid near line {l} (check the five required keys)")
            }
            Self::Invalid { line: None } => {
                write!(f, "credentials file is invalid (check the five required keys)")
            }
            Self::NotDemo => write!(f, "credentials file: environment must be \"demo\""),
        }
    }
}

impl std::error::Error for ConfigError {}

/// Loads and validates the credentials file.
pub fn load(path: &Path) -> Result<Credentials, ConfigError> {
    use std::io::Read;
    // One handle for the mode check and the read, so the file cannot change in between.
    let mut file = std::fs::File::open(path).map_err(|e| ConfigError::Unreadable(e.kind()))?;
    let meta = file.metadata().map_err(|e| ConfigError::Unreadable(e.kind()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(ConfigError::Permissions(mode));
        }
    }
    let _ = meta;
    let mut text = String::new();
    file.read_to_string(&mut text).map_err(|e| ConfigError::Unreadable(e.kind()))?;
    let creds: Credentials = toml::from_str(&text).map_err(|e| ConfigError::Invalid {
        line: e.span().map(|s| text[..s.start.min(text.len())].matches('\n').count() + 1),
    })?;
    if creds.environment != "demo" {
        return Err(ConfigError::NotDemo);
    }
    Ok(creds)
}
