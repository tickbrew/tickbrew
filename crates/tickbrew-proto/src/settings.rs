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
setting!(ExternalPositions, Apart, Join);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct AccountSettings {
    pub position_mode: PositionMode,
    pub netting_entries: NettingEntries,
    pub reduction_order: ReductionOrder,
    pub reversal: Reversal,
    pub warnings: Warnings,
    pub virtual_stops: VirtualStops,
    pub external_positions: ExternalPositions,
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
                "warnings" => {
                    parse!(warnings);
                }
                "virtual_stops" => {
                    parse!(virtual_stops);
                }
                "external_positions" => {
                    parse!(external_positions);
                }
                _ => {
                    return Err((
                        ErrorCode::InvalidValue,
                        format!("{}: unknown setting", diagnostic_fragment(key)),
                    ));
                }
            }
        }
        if next.position_mode == PositionMode::Netting {
            return Err((
                ErrorCode::UnsupportedSetting,
                "position_mode: netting execution is not supported in this version".into(),
            ));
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
    fn settings_error_fragments_are_bounded_at_character_boundaries() {
        for (key, value) in [
            ("warnings".to_owned(), "🦀".repeat(100)),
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
