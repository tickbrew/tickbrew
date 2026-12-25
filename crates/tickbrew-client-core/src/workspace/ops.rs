use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::{
    ArrangementNode, LinkGroup, View, ViewLive, WORKSPACE_SCHEMA, Window, Workspace,
    WorkspaceError,
    validate::{is_canonical_instrument_name, is_valid_view_id, validate_arrangement_structure},
};

fn deserialize_optional_nullable<'de, D>(d: D) -> Result<Option<Option<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(d).map(Some)
}

fn deserialize_optional_value<'de, D>(d: D) -> Result<Option<Value>, D::Error>
where
    D: Deserializer<'de>,
{
    Value::deserialize(d).map(Some)
}

fn deserialize_required_nullable<'de, T, D>(d: D) -> Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(d)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum WorkspaceOp {
    AddView {
        view: View,
        window: String,
        path: Vec<usize>,
    },
    RemoveView {
        id: String,
    },
    SetView {
        id: String,
        #[serde(
            default,
            deserialize_with = "deserialize_optional_value",
            skip_serializing_if = "Option::is_none"
        )]
        settings: Option<Value>,
        #[serde(
            default,
            deserialize_with = "deserialize_optional_nullable",
            skip_serializing_if = "Option::is_none"
        )]
        link_group: Option<Option<String>>,
    },
    Arrange {
        window: String,
        arrangement: ArrangementNode,
    },
    SetWindow {
        window: String,
        #[serde(deserialize_with = "deserialize_required_nullable")]
        arrangement: Option<ArrangementNode>,
    },
    SetLinkGroup {
        id: String,
        #[serde(deserialize_with = "deserialize_required_nullable")]
        color: Option<String>,
    },
    Bind {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        group: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        view: Option<String>,
        #[serde(deserialize_with = "deserialize_required_nullable")]
        instrument: Option<String>,
    },
    SetLive {
        id: String,
        live: ViewLive,
    },
    SetPrivacy {
        masked: Vec<String>,
    },
}

pub(super) fn apply(workspace: &mut Workspace, ops: &[WorkspaceOp]) -> Result<(), WorkspaceError> {
    if workspace.schema > WORKSPACE_SCHEMA {
        return Err(WorkspaceError::Invalid(format!(
            "workspace schema {} is newer than supported schema {WORKSPACE_SCHEMA} and is read-only",
            workspace.schema
        )));
    }
    if ops.is_empty() {
        return Err(WorkspaceError::Invalid("ops must not be empty".to_owned()));
    }

    let mut next = workspace.clone();
    for op in ops {
        apply_one(&mut next, op)?;
    }
    next.validate()?;
    next.revision = next
        .revision
        .checked_add(1)
        .ok_or_else(|| WorkspaceError::Invalid("revision overflow".to_owned()))?;
    *workspace = next;
    Ok(())
}

fn apply_one(doc: &mut Workspace, op: &WorkspaceOp) -> Result<(), WorkspaceError> {
    match op {
        WorkspaceOp::AddView { view, window, path } => {
            if !is_valid_view_id(&view.id) {
                return Err(WorkspaceError::Invalid(format!(
                    "add_view.view.id: invalid view id {:?}",
                    view.id
                )));
            }
            if view.kind.is_empty() {
                return Err(WorkspaceError::Invalid(
                    "add_view.view.kind: view kind must not be empty".to_owned(),
                ));
            }
            if doc.layout.views.iter().any(|v| v.id == view.id) {
                return Err(WorkspaceError::Conflict(format!(
                    "view {:?} already exists",
                    view.id
                )));
            }
            if let Some(group) = &view.link_group
                && !doc.layout.link_groups.iter().any(|g| g.id == *group)
            {
                return Err(WorkspaceError::Conflict(format!(
                    "link group {group:?} does not exist"
                )));
            }
            let win = doc
                .layout
                .windows
                .iter_mut()
                .find(|w| w.id == *window)
                .ok_or_else(|| {
                    WorkspaceError::Conflict(format!("window {window:?} does not exist"))
                })?;
            let tabs = target_tabs_mut(&mut win.arrangement, path)?;
            tabs.push(view.id.clone());
            doc.layout.views.push(view.clone());
            Ok(())
        }

        WorkspaceOp::RemoveView { id } => {
            if !is_valid_view_id(id) {
                return Err(WorkspaceError::Invalid(format!(
                    "remove_view.id: invalid view id {id:?}"
                )));
            }
            let Some(pos) = doc.layout.views.iter().position(|v| v.id == *id) else {
                return Err(WorkspaceError::Conflict(format!(
                    "view {id:?} does not exist"
                )));
            };
            doc.layout.views.remove(pos);
            doc.live.views.remove(id);
            for window in &mut doc.layout.windows {
                let taken =
                    std::mem::replace(&mut window.arrangement, ArrangementNode::empty_tabs());
                window.arrangement = match prune_view(taken, id) {
                    Pruned::Unchanged(node) | Pruned::Updated(node) => node,
                    Pruned::Removed => ArrangementNode::empty_tabs(),
                };
            }
            Ok(())
        }

        WorkspaceOp::SetView {
            id,
            settings,
            link_group,
        } => {
            if !is_valid_view_id(id) {
                return Err(WorkspaceError::Invalid(format!(
                    "set_view.id: invalid view id {id:?}"
                )));
            }
            if let Some(Some(group)) = link_group
                && !doc.layout.link_groups.iter().any(|g| g.id == *group)
            {
                return Err(WorkspaceError::Conflict(format!(
                    "link group {group:?} does not exist"
                )));
            }
            let Some(view) = doc.layout.views.iter_mut().find(|v| v.id == *id) else {
                return Err(WorkspaceError::Conflict(format!(
                    "view {id:?} does not exist"
                )));
            };
            if let Some(next_settings) = settings {
                view.settings = if next_settings.is_null() {
                    None
                } else {
                    Some(next_settings.clone())
                };
            }
            if let Some(next_group) = link_group {
                view.link_group = next_group.clone();
            }
            Ok(())
        }

        WorkspaceOp::Arrange {
            window,
            arrangement,
        } => {
            let Some(win) = doc.layout.windows.iter_mut().find(|w| w.id == *window) else {
                return Err(WorkspaceError::Conflict(format!(
                    "window {window:?} does not exist"
                )));
            };
            validate_arrangement_structure(arrangement, true, &format!("arrange({window})"))?;

            let mut old_vec = Vec::new();
            win.arrangement.collect_view_ids(&mut old_vec);
            let old_set: HashSet<&str> = old_vec.into_iter().collect();

            let mut new_vec = Vec::new();
            arrangement.collect_view_ids(&mut new_vec);
            let mut new_set = HashSet::with_capacity(new_vec.len());
            for id in new_vec {
                if !new_set.insert(id) {
                    return Err(WorkspaceError::Invalid(format!(
                        "arrange({window}): duplicate view id {id:?}"
                    )));
                }
            }
            if new_set != old_set {
                return Err(WorkspaceError::Invalid(format!(
                    "arrange({window}): arrangement must contain exactly that window's view ids"
                )));
            }
            win.arrangement = arrangement.clone();
            Ok(())
        }

        WorkspaceOp::SetWindow {
            window,
            arrangement,
        } => {
            if window.is_empty() {
                return Err(WorkspaceError::Invalid(
                    "set_window.window: window id must not be empty".to_owned(),
                ));
            }
            match arrangement {
                Some(arr) => {
                    if doc.layout.windows.iter().any(|w| w.id == *window) {
                        return Err(WorkspaceError::Conflict(format!(
                            "window {window:?} already exists"
                        )));
                    }
                    validate_arrangement_structure(arr, true, &format!("set_window({window})"))?;
                    let mut ids = Vec::new();
                    arr.collect_view_ids(&mut ids);
                    if !ids.is_empty() {
                        return Err(WorkspaceError::Invalid(format!(
                            "set_window({window}): a newly added window must start empty"
                        )));
                    }
                    doc.layout.windows.push(Window {
                        id: window.clone(),
                        arrangement: arr.clone(),
                        extra: BTreeMap::new(),
                    });
                    Ok(())
                }
                None => {
                    let Some(pos) = doc.layout.windows.iter().position(|w| w.id == *window) else {
                        return Err(WorkspaceError::Conflict(format!(
                            "window {window:?} does not exist"
                        )));
                    };
                    let mut ids = Vec::new();
                    doc.layout.windows[pos]
                        .arrangement
                        .collect_view_ids(&mut ids);
                    if !ids.is_empty() {
                        return Err(WorkspaceError::Conflict(format!(
                            "window {window:?} is not empty"
                        )));
                    }
                    doc.layout.windows.remove(pos);
                    Ok(())
                }
            }
        }

        WorkspaceOp::SetLinkGroup { id, color } => {
            if id.is_empty() {
                return Err(WorkspaceError::Invalid(
                    "set_link_group.id: link group id must not be empty".to_owned(),
                ));
            }
            match color {
                Some(c) => {
                    if c.is_empty() {
                        return Err(WorkspaceError::Invalid(
                            "set_link_group.color: color must not be empty".to_owned(),
                        ));
                    }
                    if let Some(group) = doc.layout.link_groups.iter_mut().find(|g| g.id == *id) {
                        group.color = c.clone();
                    } else {
                        doc.layout.link_groups.push(LinkGroup {
                            id: id.clone(),
                            color: c.clone(),
                            extra: BTreeMap::new(),
                        });
                    }
                    Ok(())
                }
                None => {
                    let Some(pos) = doc.layout.link_groups.iter().position(|g| g.id == *id) else {
                        return Err(WorkspaceError::Conflict(format!(
                            "link group {id:?} does not exist"
                        )));
                    };
                    doc.layout.link_groups.remove(pos);
                    for view in &mut doc.layout.views {
                        if view.link_group.as_deref() == Some(id.as_str()) {
                            view.link_group = None;
                        }
                    }
                    doc.live.bindings.remove(id);
                    Ok(())
                }
            }
        }

        WorkspaceOp::Bind {
            group,
            view,
            instrument,
        } => {
            if let Some(inst) = instrument
                && !is_canonical_instrument_name(inst)
            {
                return Err(WorkspaceError::Invalid(format!(
                    "bind.instrument: invalid canonical adapter instrument name {inst:?}"
                )));
            }
            match (group, view) {
                (Some(g), None) => {
                    if !doc.layout.link_groups.iter().any(|lg| lg.id == *g) {
                        return Err(WorkspaceError::Conflict(format!(
                            "link group {g:?} does not exist"
                        )));
                    }
                    match instrument {
                        Some(inst) => {
                            doc.live.bindings.insert(g.clone(), inst.clone());
                        }
                        None => {
                            doc.live.bindings.remove(g);
                        }
                    }
                    Ok(())
                }
                (None, Some(v)) => {
                    let Some(view_entry) = doc.layout.views.iter().find(|entry| entry.id == *v)
                    else {
                        return Err(WorkspaceError::Conflict(format!(
                            "view {v:?} does not exist"
                        )));
                    };
                    if view_entry.link_group.is_some() {
                        return Err(WorkspaceError::Conflict(format!(
                            "view {v:?} belongs to a link group; bind its group instead"
                        )));
                    }
                    match instrument {
                        Some(inst) => {
                            doc.live.views.entry(v.clone()).or_default().instrument =
                                Some(inst.clone());
                        }
                        None => {
                            if let Some(entry) = doc.live.views.get_mut(v) {
                                entry.instrument = None;
                                if entry.is_empty() {
                                    doc.live.views.remove(v);
                                }
                            }
                        }
                    }
                    Ok(())
                }
                _ => Err(WorkspaceError::Invalid(
                    "bind requires exactly one of `group` or `view`".to_owned(),
                )),
            }
        }

        WorkspaceOp::SetLive { id, live } => {
            if live.instrument.is_some() {
                return Err(WorkspaceError::Invalid(
                    "set_live.live.instrument: `set_live` cannot set an instrument; use `bind`"
                        .to_owned(),
                ));
            }
            if !is_valid_view_id(id) {
                return Err(WorkspaceError::Invalid(format!(
                    "set_live.id: invalid view id {id:?}"
                )));
            }
            if !doc.layout.views.iter().any(|v| v.id == *id) {
                return Err(WorkspaceError::Conflict(format!(
                    "view {id:?} does not exist"
                )));
            }
            let existing_instrument = doc
                .live
                .views
                .get(id)
                .and_then(|entry| entry.instrument.clone());
            let mut updated = live.clone();
            updated.instrument = existing_instrument;
            if updated.is_empty() {
                doc.live.views.remove(id);
            } else {
                doc.live.views.insert(id.clone(), updated);
            }
            Ok(())
        }

        WorkspaceOp::SetPrivacy { masked } => {
            for (idx, class) in masked.iter().enumerate() {
                if class.is_empty() {
                    return Err(WorkspaceError::Invalid(format!(
                        "set_privacy.masked[{idx}]: masked class must not be empty"
                    )));
                }
            }
            doc.live.privacy.masked = masked.clone();
            Ok(())
        }
    }
}

fn target_tabs_mut<'a>(
    mut node: &'a mut ArrangementNode,
    path: &[usize],
) -> Result<&'a mut Vec<String>, WorkspaceError> {
    for (depth, &idx) in path.iter().enumerate() {
        match node {
            ArrangementNode::Split { children, .. } => {
                node = children.get_mut(idx).ok_or_else(|| {
                    WorkspaceError::Invalid(format!(
                        "add_view.path[{depth}]: child index {idx} out of bounds"
                    ))
                })?;
            }
            ArrangementNode::Tabs { .. } => {
                return Err(WorkspaceError::Invalid(format!(
                    "add_view.path[{depth}]: cannot descend into a tab stack"
                )));
            }
        }
    }
    match node {
        ArrangementNode::Tabs { tabs, .. } => Ok(tabs),
        ArrangementNode::Split { .. } => Err(WorkspaceError::Invalid(
            "add_view.path: target is a split, not a tab stack".to_owned(),
        )),
    }
}

enum Pruned {
    Unchanged(ArrangementNode),
    Updated(ArrangementNode),
    Removed,
}

fn prune_view(node: ArrangementNode, view_id: &str) -> Pruned {
    match node {
        ArrangementNode::Tabs {
            weight,
            mut tabs,
            extra,
        } => {
            let before = tabs.len();
            tabs.retain(|id| id != view_id);
            if tabs.len() == before {
                Pruned::Unchanged(ArrangementNode::Tabs {
                    weight,
                    tabs,
                    extra,
                })
            } else if tabs.is_empty() {
                Pruned::Removed
            } else {
                Pruned::Updated(ArrangementNode::Tabs {
                    weight,
                    tabs,
                    extra,
                })
            }
        }
        ArrangementNode::Split {
            split,
            weight,
            children,
            extra,
        } => {
            let mut changed = false;
            let mut kept = Vec::with_capacity(children.len());
            for child in children {
                match prune_view(child, view_id) {
                    Pruned::Unchanged(node) => kept.push(node),
                    Pruned::Updated(node) => {
                        changed = true;
                        kept.push(node);
                    }
                    Pruned::Removed => changed = true,
                }
            }
            if !changed {
                return Pruned::Unchanged(ArrangementNode::Split {
                    split,
                    weight,
                    children: kept,
                    extra,
                });
            }
            match kept.len() {
                0 => Pruned::Removed,
                1 => {
                    let mut only = kept.pop().expect("len is 1");
                    only.set_weight(weight);
                    Pruned::Updated(only)
                }
                _ => Pruned::Updated(ArrangementNode::Split {
                    split,
                    weight,
                    children: kept,
                    extra,
                }),
            }
        }
    }
}
