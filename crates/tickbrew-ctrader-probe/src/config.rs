//! Credentials file loader. The implementation lives in `tickbrew_ctrader::credentials`; the probe
//! re-exports it so there is one loader with one set of rules.

pub use tickbrew_ctrader::credentials::{ConfigError, Credentials, Secret, load};
