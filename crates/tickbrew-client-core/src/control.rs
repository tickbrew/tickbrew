//! Agent control permissions, settings file, audit record, and default paths (`docs/client-control.md`).
//!
//! This module contains no UI, socket, or command-line code: `tickbrew-client` and `tickbrew control` share it.

mod paths;
#[cfg(unix)]
mod random;
mod record;
mod rights;
mod settings;
#[cfg(unix)]
mod unix_fs;

pub use paths::{ControlPathError, default_record_path, default_settings_path};
#[cfg(unix)]
pub use random::secret_random;
#[cfg(unix)]
pub use record::LockedRecord;
pub use record::{
    ControlRecord, RecordEntry, RecordError, RecordEvent, RecordOperation, RecordPath, RecordResult,
};
pub use rights::{
    AgentGrant, ApplyCheckError, ApplyForbidden, ApplyRightsError, ControlModule, ControlOperation,
    ControlRight, ControlRights, RequiredRight, RightsParseError, check_apply_rights,
    check_operation, check_rights, required_rights, required_rights_for_apply,
};
pub use settings::{
    AgentName, AgentNameError, AgentToken, AgentTokenDigest, CONTROL_SETTINGS_SCHEMA,
    ControlSettings, ControlSettingsFile, SettingsError, SettingsLoad, SettingsSnapshot,
    SettingsStamp,
};
