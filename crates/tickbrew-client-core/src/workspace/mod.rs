//! Workspace document (`docs/client-core-contract.md` § Workspace document and § Concurrent edits).

mod ops;
mod validate;

use std::{collections::BTreeMap, fmt};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, Error as _},
    ser::SerializeMap,
};
use serde_json::Value;
use uuid::Uuid;

pub use ops::WorkspaceOp;

use crate::path::encode_segment;

pub const WORKSPACE_SCHEMA: u64 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceError {
    Invalid(String),
    Conflict(String),
}

impl fmt::Display for WorkspaceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(msg) => write!(f, "invalid workspace: {msg}"),
            Self::Conflict(msg) => write!(f, "workspace conflict: {msg}"),
        }
    }
}

impl std::error::Error for WorkspaceError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workspace {
    pub path: String,
    pub schema: u64,
    pub revision: u64,
    pub layout: Layout,
    pub live: Live,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Layout {
    pub windows: Vec<Window>,
    #[serde(default)]
    pub views: Vec<View>,
    #[serde(default)]
    pub link_groups: Vec<LinkGroup>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub id: String,
    pub arrangement: ArrangementNode,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SplitAxis {
    Horizontal,
    Vertical,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArrangementNode {
    Split {
        split: SplitAxis,
        weight: Option<String>,
        children: Vec<ArrangementNode>,
        extra: BTreeMap<String, Value>,
    },
    Tabs {
        weight: Option<String>,
        tabs: Vec<String>,
        extra: BTreeMap<String, Value>,
    },
}

impl ArrangementNode {
    pub fn empty_tabs() -> Self {
        Self::Tabs {
            weight: None,
            tabs: Vec::new(),
            extra: BTreeMap::new(),
        }
    }

    pub(super) fn set_weight(&mut self, new_weight: Option<String>) {
        match self {
            Self::Split { weight, .. } | Self::Tabs { weight, .. } => *weight = new_weight,
        }
    }

    pub(super) fn collect_view_ids<'a>(&'a self, out: &mut Vec<&'a str>) {
        match self {
            Self::Split { children, .. } => {
                for child in children {
                    child.collect_view_ids(out);
                }
            }
            Self::Tabs { tabs, .. } => {
                out.extend(tabs.iter().map(String::as_str));
            }
        }
    }
}

impl Serialize for ArrangementNode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        match self {
            Self::Split {
                split,
                weight,
                children,
                extra,
            } => {
                map.serialize_entry("split", split)?;
                if let Some(weight) = weight {
                    map.serialize_entry("weight", weight)?;
                }
                map.serialize_entry("children", children)?;
                for (k, v) in extra {
                    map.serialize_entry(k, v)?;
                }
            }
            Self::Tabs {
                weight,
                tabs,
                extra,
            } => {
                if let Some(weight) = weight {
                    map.serialize_entry("weight", weight)?;
                }
                map.serialize_entry("tabs", tabs)?;
                for (k, v) in extra {
                    map.serialize_entry(k, v)?;
                }
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for ArrangementNode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut map = BTreeMap::<String, Value>::deserialize(deserializer)?;
        let has_split = map.contains_key("split");
        let has_tabs = map.contains_key("tabs");
        let has_children = map.contains_key("children");

        if has_split && has_tabs {
            return Err(D::Error::custom(
                "arrangement node cannot have both `split` and `tabs`",
            ));
        }

        let weight = match map.remove("weight") {
            None => None,
            Some(Value::String(s)) => Some(s),
            Some(other) => {
                return Err(D::Error::custom(format!(
                    "weight must be a decimal string, got {other}"
                )));
            }
        };

        if has_split {
            let split_val = map.remove("split").expect("checked above");
            let split: SplitAxis = serde_json::from_value(split_val).map_err(de::Error::custom)?;
            let children_val = map
                .remove("children")
                .ok_or_else(|| D::Error::missing_field("children"))?;
            let children: Vec<ArrangementNode> =
                serde_json::from_value(children_val).map_err(de::Error::custom)?;
            Ok(Self::Split {
                split,
                weight,
                children,
                extra: map,
            })
        } else if has_tabs {
            if has_children {
                return Err(D::Error::custom("tab stack cannot have `children`"));
            }
            let tabs_val = map.remove("tabs").expect("checked above");
            let tabs: Vec<String> = serde_json::from_value(tabs_val).map_err(de::Error::custom)?;
            Ok(Self::Tabs {
                weight,
                tabs,
                extra: map,
            })
        } else {
            Err(D::Error::custom(
                "arrangement node must have either `split` or `tabs`",
            ))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct View {
    pub id: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub link_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<Value>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinkGroup {
    pub id: String,
    pub color: String,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Live {
    #[serde(default)]
    pub bindings: BTreeMap<String, String>,
    #[serde(default)]
    pub views: BTreeMap<String, ViewLive>,
    #[serde(default)]
    pub privacy: Privacy,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ViewLive {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible_range: Option<VisibleRange>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl ViewLive {
    pub fn is_empty(&self) -> bool {
        self.instrument.is_none() && self.visible_range.is_none() && self.extra.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VisibleRange {
    pub from: u64,
    pub to: u64,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Privacy {
    #[serde(default)]
    pub masked: Vec<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

impl Workspace {
    /// Default first arrangement: chart with watchlist on its right, and below both a tab stack of
    /// `positions`, `orders` and `account`; one link group for chart and watchlist; nothing bound.
    pub fn first(owner: &str, name: &str) -> Self {
        let group_id = "A".to_owned();
        let chart_id = Uuid::new_v4().to_string();
        let watchlist_id = Uuid::new_v4().to_string();
        let positions_id = Uuid::new_v4().to_string();
        let orders_id = Uuid::new_v4().to_string();
        let account_id = Uuid::new_v4().to_string();

        let make_view = |id: &str, kind: &str, link_group: Option<String>| View {
            id: id.to_owned(),
            kind: kind.to_owned(),
            link_group,
            settings: None,
            extra: BTreeMap::new(),
        };

        let arrangement = ArrangementNode::Split {
            split: SplitAxis::Vertical,
            weight: None,
            children: vec![
                ArrangementNode::Split {
                    split: SplitAxis::Horizontal,
                    weight: Some("0.7".to_owned()),
                    children: vec![
                        ArrangementNode::Tabs {
                            weight: Some("0.75".to_owned()),
                            tabs: vec![chart_id.clone()],
                            extra: BTreeMap::new(),
                        },
                        ArrangementNode::Tabs {
                            weight: Some("0.25".to_owned()),
                            tabs: vec![watchlist_id.clone()],
                            extra: BTreeMap::new(),
                        },
                    ],
                    extra: BTreeMap::new(),
                },
                ArrangementNode::Tabs {
                    weight: Some("0.3".to_owned()),
                    tabs: vec![positions_id.clone(), orders_id.clone(), account_id.clone()],
                    extra: BTreeMap::new(),
                },
            ],
            extra: BTreeMap::new(),
        };

        Self {
            path: format!(
                "workspaces:/{}/{}",
                encode_segment(owner),
                encode_segment(name)
            ),
            schema: WORKSPACE_SCHEMA,
            revision: 1,
            layout: Layout {
                windows: vec![Window {
                    id: "w-main".to_owned(),
                    arrangement,
                    extra: BTreeMap::new(),
                }],
                views: vec![
                    make_view(&chart_id, "chart", Some(group_id.clone())),
                    make_view(&watchlist_id, "watchlist", Some(group_id.clone())),
                    make_view(&positions_id, "positions", None),
                    make_view(&orders_id, "orders", None),
                    make_view(&account_id, "account", None),
                ],
                link_groups: vec![LinkGroup {
                    id: group_id,
                    color: "#3b82f6".to_owned(),
                    extra: BTreeMap::new(),
                }],
                extra: BTreeMap::new(),
            },
            live: Live::default(),
            extra: BTreeMap::new(),
        }
    }

    pub fn from_json_str(raw: &str) -> Result<Self, WorkspaceError> {
        let doc: Self =
            serde_json::from_str(raw).map_err(|e| WorkspaceError::Invalid(e.to_string()))?;
        doc.validate()?;
        Ok(doc)
    }

    pub fn validate(&self) -> Result<(), WorkspaceError> {
        validate::validate(self)
    }

    /// Effective instrument binding of a view: its link group's binding if linked, else its own.
    pub fn instrument_of(&self, view_id: &str) -> Option<&str> {
        let view = self.layout.views.iter().find(|v| v.id == view_id)?;
        match view.link_group.as_deref() {
            Some(group) => self.live.bindings.get(group).map(String::as_str),
            None => self
                .live
                .views
                .get(view_id)
                .and_then(|live| live.instrument.as_deref()),
        }
    }

    /// Generates a fresh random UUID view id that does not collide with any view in the document.
    pub fn new_view_id(&self) -> String {
        loop {
            let id = Uuid::new_v4().to_string();
            if !self.layout.views.iter().any(|v| v.id == id) {
                return id;
            }
        }
    }

    pub fn apply(&mut self, ops: &[WorkspaceOp]) -> Result<(), WorkspaceError> {
        ops::apply(self, ops)
    }
}
