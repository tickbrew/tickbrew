//! Pure default-path resolution for `control.json` and `control.jsonl` following the XDG rule.

use std::{
    ffi::OsStr,
    fmt,
    path::{Path, PathBuf},
};

/// Error returned when default control paths cannot be determined from the given environment values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlPathError {
    /// Neither a valid absolute XDG base directory nor a valid absolute `HOME` was supplied.
    MissingHome,
}

impl fmt::Display for ControlPathError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingHome => {
                f.write_str("cannot determine default control path: HOME is missing or relative")
            }
        }
    }
}

impl std::error::Error for ControlPathError {}

fn absolute_dir(value: Option<&OsStr>) -> Option<&Path> {
    let raw = value?;
    if raw.is_empty() {
        return None;
    }
    let path = Path::new(raw);
    if path.is_absolute() { Some(path) } else { None }
}

/// Resolves `$XDG_CONFIG_HOME/tickbrew/control.json` (fallback `$HOME/.config/tickbrew/control.json`).
///
/// Empty or relative environment values are ignored per the XDG Base Directory Specification.
pub fn default_settings_path(
    xdg_config_home: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Result<PathBuf, ControlPathError> {
    if let Some(base) = absolute_dir(xdg_config_home) {
        return Ok(base.join("tickbrew").join("control.json"));
    }
    let home = absolute_dir(home).ok_or(ControlPathError::MissingHome)?;
    Ok(home.join(".config").join("tickbrew").join("control.json"))
}

/// Resolves `$XDG_STATE_HOME/tickbrew/control.jsonl` (fallback `$HOME/.local/state/tickbrew/control.jsonl`).
///
/// Empty or relative environment values are ignored per the XDG Base Directory Specification.
pub fn default_record_path(
    xdg_state_home: Option<&OsStr>,
    home: Option<&OsStr>,
) -> Result<PathBuf, ControlPathError> {
    if let Some(base) = absolute_dir(xdg_state_home) {
        return Ok(base.join("tickbrew").join("control.jsonl"));
    }
    let home = absolute_dir(home).ok_or(ControlPathError::MissingHome)?;
    Ok(home
        .join(".local")
        .join("state")
        .join("tickbrew")
        .join("control.jsonl"))
}
