//! Shared account settings, wire values and defaults.
use crate::ErrorCode;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

macro_rules! setting {
    ($name:ident, $default:ident, $($variant:ident),+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            #[default]
            $default,
            $($variant),+
        }
        impl std::str::FromStr for $name {
            type Err = serde_json::Error;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                serde_json::from_value(serde_json::Value::String(value.into()))
            }
        }
    };
}
setting!(PositionMode, Raw, Netting);
setting!(NettingEntries, AddToFirst, OnePerEntry);
setting!(ReductionOrder, Fifo, Lifo);
setting!(Reversal, Off, On);
setting!(Warnings, On, Off);
setting!(VirtualStops, Emulated, Venue);
setting!(Authority, Full, Own);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AccountSettings {
    pub position_mode: PositionMode,
    pub netting_entries: NettingEntries,
    pub reduction_order: ReductionOrder,
    pub reversal: Reversal,
    pub warnings_popup: Warnings,
    pub warnings_confirm: Warnings,
    pub virtual_stops: VirtualStops,
    /// `full`: TickBrew controls everything the venue reports; `own`: only what it opened.
    pub authority: Authority,
}

/// Bound an untrusted fragment before debug formatting or JSON escaping expands it.
pub fn diagnostic_fragment(value: &str) -> String {
    match value.char_indices().nth(64) {
        Some((end, _)) => format!("{}…", &value[..end]),
        None => value.to_owned(),
    }
}

impl AccountSettings {
    /// Validate every key/value before checking support; a rejected patch changes nothing.
    pub fn patched(self, patch: &BTreeMap<String, String>) -> Result<Self, (ErrorCode, String)> {
        let mut next = self;
        for (key, value) in patch {
            macro_rules! parse {
                ($field:ident) => {
                    next.$field = value.parse().map_err(|_| {
                        (
                            ErrorCode::InvalidValue,
                            format!(
                                "{}: invalid value {:?}",
                                diagnostic_fragment(key),
                                diagnostic_fragment(value)
                            ),
                        )
                    })?;
                };
            }
            match key.as_str() {
                "position_mode" => {
                    parse!(position_mode);
                }
                "netting_entries" => {
                    parse!(netting_entries);
                }
                "reduction_order" => {
                    parse!(reduction_order);
                }
                "reversal" => {
                    parse!(reversal);
                }
                "warnings_popup" => {
                    parse!(warnings_popup);
                }
                "warnings_confirm" => {
                    parse!(warnings_confirm);
                }
                "virtual_stops" => {
                    parse!(virtual_stops);
                }
                "authority" => {
                    parse!(authority);
                }
                _ => {
                    return Err((
                        ErrorCode::InvalidValue,
                        format!("{}: unknown setting", diagnostic_fragment(key)),
                    ));
                }
            }
        }
        if next.virtual_stops == VirtualStops::Venue {
            return Err((
                ErrorCode::UnsupportedSetting,
                "virtual_stops: venue stops are not supported in this version".into(),
            ));
        }
        Ok(next)
    }

    pub fn non_defaults(self) -> BTreeMap<String, String> {
        let all: BTreeMap<String, String> =
            serde_json::from_value(serde_json::to_value(self).expect("settings serialize"))
                .expect("string settings");
        let defaults: BTreeMap<String, String> = serde_json::from_value(
            serde_json::to_value(Self::default()).expect("settings serialize"),
        )
        .expect("string settings");
        all.into_iter()
            .filter(|(k, v)| defaults.get(k) != Some(v))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn netting_is_valid_without_account_context_but_venue_stops_are_not() {
        let patch = BTreeMap::from([("position_mode".into(), "netting".into())]);
        let next = AccountSettings::default().patched(&patch).unwrap();
        assert_eq!(next.position_mode, PositionMode::Netting);
        assert_eq!(next.non_defaults(), patch);
        assert_eq!(
            next.patched(&BTreeMap::from([("virtual_stops".into(), "venue".into())])),
            Err((
                ErrorCode::UnsupportedSetting,
                "virtual_stops: venue stops are not supported in this version".into()
            ))
        );
    }

    #[test]
    fn authority_defaults_to_full_and_replaces_external_positions() {
        let defaults = AccountSettings::default();
        let value = serde_json::to_value(defaults).unwrap();
        assert_eq!(value["authority"], "full");
        assert!(value.get("external_positions").is_none());
        let patch = BTreeMap::from([("authority".to_owned(), "own".to_owned())]);
        let changed = defaults.patched(&patch).unwrap();
        assert_eq!(changed.authority, Authority::Own);
        assert_eq!(changed.non_defaults(), patch);
        assert_eq!(
            defaults.patched(&BTreeMap::from([(
                "external_positions".into(),
                "join".into()
            )])),
            Err((
                ErrorCode::InvalidValue,
                "external_positions: unknown setting".into()
            ))
        );
    }

    #[test]
    fn warning_settings_are_independent_and_legacy_key_is_unknown() {
        let defaults = AccountSettings::default();
        let value = serde_json::to_value(defaults).unwrap();
        assert_eq!(value["warnings_popup"], "on");
        assert_eq!(value["warnings_confirm"], "on");
        assert!(value.get("warnings").is_none());
        for (key, other) in [
            ("warnings_popup", "warnings_confirm"),
            ("warnings_confirm", "warnings_popup"),
        ] {
            let patch = BTreeMap::from([(key.to_owned(), "off".to_owned())]);
            let changed = defaults.patched(&patch).unwrap();
            let value = serde_json::to_value(changed).unwrap();
            assert_eq!(value[key], "off");
            assert_eq!(value[other], "on");
            assert_eq!(changed.non_defaults(), patch);
            assert_eq!(
                changed
                    .patched(&BTreeMap::from([(key.into(), "on".into())]))
                    .unwrap(),
                defaults
            );
            assert_eq!(
                defaults.patched(&BTreeMap::from([(key.into(), "bad".into())])),
                Err((
                    ErrorCode::InvalidValue,
                    format!("{key}: invalid value \"bad\"")
                ))
            );
        }
        assert_eq!(
            defaults.patched(&BTreeMap::from([("warnings".into(), "off".into())])),
            Err((ErrorCode::InvalidValue, "warnings: unknown setting".into()))
        );
    }

    #[test]
    fn settings_error_fragments_are_bounded_at_character_boundaries() {
        for (key, value) in [
            ("warnings_popup".to_owned(), "🦀".repeat(100)),
            ("🦀".repeat(100), "off".to_owned()),
        ] {
            let (_, message) = AccountSettings::default()
                .patched(&BTreeMap::from([(key.clone(), value)]))
                .unwrap_err();
            assert!(message.starts_with(&key.chars().take(64).collect::<String>()));
            assert!(message.contains('…'));
            assert!(message.chars().count() < 160);
        }
    }
}
