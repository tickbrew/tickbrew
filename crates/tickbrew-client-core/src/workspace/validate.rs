use std::collections::{HashMap, HashSet};

use crate::path::encode_segment;

use super::{ArrangementNode, Workspace, WorkspaceError};

pub(super) fn is_valid_view_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

pub(super) fn is_positive_decimal(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let mut parts = s.split('.');
    let Some(int_part) = parts.next() else {
        return false;
    };
    let frac_part = parts.next();
    if parts.next().is_some() {
        return false;
    }
    if int_part.is_empty() || !int_part.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    if let Some(frac) = frac_part
        && (frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()))
    {
        return false;
    }
    int_part.bytes().any(|b| b != b'0')
        || frac_part.is_some_and(|frac| frac.bytes().any(|b| b != b'0'))
}

fn decode_segment(segment: &str) -> Option<String> {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = bytes.get(i + 1..i + 3)?;
            if !hex.iter().all(u8::is_ascii_hexdigit) {
                return None;
            }
            let hex_str = std::str::from_utf8(hex).ok()?;
            out.push(u8::from_str_radix(hex_str, 16).ok()?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Checks `adapter:/<adapter>/<broker>/<environment>/<account>/instruments/<kind>/<symbol>`
/// with every segment non-empty, canonical RFC 3986 percent-encoded UTF-8, and not `.` or `..`.
pub(super) fn is_canonical_instrument_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("adapter:/") else {
        return false;
    };
    let segments: Vec<&str> = rest.split('/').collect();
    if segments.len() != 7 || segments[4] != "instruments" {
        return false;
    }
    for seg in segments {
        if seg.is_empty() {
            return false;
        }
        let Some(decoded) = decode_segment(seg) else {
            return false;
        };
        if decoded == "." || decoded == ".." {
            return false;
        }
        if encode_segment(&decoded) != seg {
            return false;
        }
    }
    true
}

pub(super) fn validate_arrangement_structure(
    node: &ArrangementNode,
    is_root: bool,
    loc: &str,
) -> Result<(), WorkspaceError> {
    let err = |msg: String| Err(WorkspaceError::Invalid(msg));
    let check_extra = |extra: &std::collections::BTreeMap<String, serde_json::Value>| {
        for reserved in ["split", "children", "tabs", "weight"] {
            if extra.contains_key(reserved) {
                return err(format!("{loc}: reserved key {reserved:?} in extra fields"));
            }
        }
        Ok(())
    };

    match node {
        ArrangementNode::Split {
            weight,
            children,
            extra,
            ..
        } => {
            check_extra(extra)?;
            validate_weight(weight.as_deref(), is_root, loc)?;
            if children.is_empty() {
                return err(format!("{loc}: split has no children"));
            }
            for (idx, child) in children.iter().enumerate() {
                let child_loc = format!("{loc}.children[{idx}]");
                validate_arrangement_structure(child, false, &child_loc)?;
            }
            Ok(())
        }
        ArrangementNode::Tabs {
            weight,
            tabs,
            extra,
        } => {
            check_extra(extra)?;
            validate_weight(weight.as_deref(), is_root, loc)?;
            if tabs.is_empty() && !is_root {
                return err(format!(
                    "{loc}: empty tab stack is allowed only as the root of an empty window"
                ));
            }
            Ok(())
        }
    }
}

fn validate_weight(weight: Option<&str>, is_root: bool, loc: &str) -> Result<(), WorkspaceError> {
    match weight {
        None if !is_root => Err(WorkspaceError::Invalid(format!(
            "{loc}.weight: missing weight on split child"
        ))),
        None => Ok(()),
        Some(w) if is_positive_decimal(w) => Ok(()),
        Some(w) => Err(WorkspaceError::Invalid(format!(
            "{loc}.weight: invalid weight {w:?} (must be a positive decimal string)"
        ))),
    }
}

fn validate_arrangement_views<'a>(
    node: &'a ArrangementNode,
    loc: &str,
    view_ids: &HashSet<&str>,
    placed: &mut HashMap<&'a str, String>,
) -> Result<(), WorkspaceError> {
    match node {
        ArrangementNode::Split { children, .. } => {
            for (idx, child) in children.iter().enumerate() {
                let child_loc = format!("{loc}.children[{idx}]");
                validate_arrangement_views(child, &child_loc, view_ids, placed)?;
            }
            Ok(())
        }
        ArrangementNode::Tabs { tabs, .. } => {
            for (idx, view_id) in tabs.iter().enumerate() {
                let tab_loc = format!("{loc}.tabs[{idx}]");
                if !view_ids.contains(view_id.as_str()) {
                    return Err(WorkspaceError::Invalid(format!(
                        "{tab_loc}: unknown view id {view_id:?}"
                    )));
                }
                if let Some(prev) = placed.insert(view_id.as_str(), tab_loc.clone()) {
                    return Err(WorkspaceError::Invalid(format!(
                        "{tab_loc}: view id {view_id:?} is already placed at {prev}"
                    )));
                }
            }
            Ok(())
        }
    }
}

pub(super) fn validate(workspace: &Workspace) -> Result<(), WorkspaceError> {
    if workspace.schema == 0 {
        return Err(WorkspaceError::Invalid(
            "schema: must be at least 1".to_owned(),
        ));
    }
    if workspace.path.is_empty() {
        return Err(WorkspaceError::Invalid(
            "path: must not be empty".to_owned(),
        ));
    }

    let mut group_ids = HashSet::with_capacity(workspace.layout.link_groups.len());
    for (idx, group) in workspace.layout.link_groups.iter().enumerate() {
        if group.id.is_empty() {
            return Err(WorkspaceError::Invalid(format!(
                "layout.link_groups[{idx}].id: must not be empty"
            )));
        }
        if group.color.is_empty() {
            return Err(WorkspaceError::Invalid(format!(
                "layout.link_groups[{idx}].color: must not be empty"
            )));
        }
        if !group_ids.insert(group.id.as_str()) {
            return Err(WorkspaceError::Invalid(format!(
                "layout.link_groups[{idx}].id: duplicate link group id {:?}",
                group.id
            )));
        }
    }

    let mut view_ids = HashSet::with_capacity(workspace.layout.views.len());
    for (idx, view) in workspace.layout.views.iter().enumerate() {
        if !is_valid_view_id(&view.id) {
            return Err(WorkspaceError::Invalid(format!(
                "layout.views[{idx}].id: invalid view id {:?} (must be 1-64 characters of A-Z, a-z, 0-9, '_' or '-')",
                view.id
            )));
        }
        if !view_ids.insert(view.id.as_str()) {
            return Err(WorkspaceError::Invalid(format!(
                "layout.views[{idx}].id: duplicate view id {:?}",
                view.id
            )));
        }
        if view.kind.is_empty() {
            return Err(WorkspaceError::Invalid(format!(
                "layout.views[{idx}].kind: view kind must not be empty"
            )));
        }
        if let Some(group) = &view.link_group
            && !group_ids.contains(group.as_str())
        {
            return Err(WorkspaceError::Invalid(format!(
                "layout.views[{idx}].link_group: unknown link group {group:?}"
            )));
        }
    }

    let mut window_ids = HashSet::with_capacity(workspace.layout.windows.len());
    let mut placed_views = HashMap::with_capacity(workspace.layout.views.len());
    for (idx, window) in workspace.layout.windows.iter().enumerate() {
        if window.id.is_empty() {
            return Err(WorkspaceError::Invalid(format!(
                "layout.windows[{idx}].id: must not be empty"
            )));
        }
        if !window_ids.insert(window.id.as_str()) {
            return Err(WorkspaceError::Invalid(format!(
                "layout.windows[{idx}].id: duplicate window id {:?}",
                window.id
            )));
        }
        let loc = format!("layout.windows[{idx}]({}).arrangement", window.id);
        validate_arrangement_structure(&window.arrangement, true, &loc)?;
        validate_arrangement_views(&window.arrangement, &loc, &view_ids, &mut placed_views)?;
    }

    for (idx, view) in workspace.layout.views.iter().enumerate() {
        if !placed_views.contains_key(view.id.as_str()) {
            return Err(WorkspaceError::Invalid(format!(
                "layout.views[{idx}]: view {:?} is not placed in any window arrangement",
                view.id
            )));
        }
    }

    for (group, instrument) in &workspace.live.bindings {
        if !group_ids.contains(group.as_str()) {
            return Err(WorkspaceError::Invalid(format!(
                "live.bindings.{group}: unknown link group {group:?}"
            )));
        }
        if !is_canonical_instrument_name(instrument) {
            return Err(WorkspaceError::Invalid(format!(
                "live.bindings.{group}: invalid canonical adapter instrument name {instrument:?}"
            )));
        }
    }

    for (view_id, live) in &workspace.live.views {
        if !view_ids.contains(view_id.as_str()) {
            return Err(WorkspaceError::Invalid(format!(
                "live.views.{view_id}: unknown view id {view_id:?}"
            )));
        }
        if let Some(instrument) = &live.instrument
            && !is_canonical_instrument_name(instrument)
        {
            return Err(WorkspaceError::Invalid(format!(
                "live.views.{view_id}.instrument: invalid canonical adapter instrument name {instrument:?}"
            )));
        }
    }

    for (idx, class) in workspace.live.privacy.masked.iter().enumerate() {
        if class.is_empty() {
            return Err(WorkspaceError::Invalid(format!(
                "live.privacy.masked[{idx}]: masked class must not be empty"
            )));
        }
    }

    Ok(())
}
