use std::collections::{BTreeMap, BTreeSet, HashMap};

use egui_tiles::{Container, Linear, LinearDir, Tabs, Tile, TileId, Tiles, Tree};
use serde_json::Value;
use tickbrew_client_core::{ArrangementNode, SplitAxis};

pub const TREE_ID: &str = "tickbrew_workspace_tree";
const MIN_WEIGHT: f32 = 0.0001;
const WEIGHT_EPSILON: f32 = 5e-4;

fn parse_weight(weight: Option<&str>) -> f32 {
    weight
        .and_then(|s| s.parse::<f32>().ok())
        .filter(|w| w.is_finite() && *w > 0.0)
        .unwrap_or(1.0)
}

/// Formats a positive finite weight as a clean decimal string (never zero, negative, or scientific).
pub fn format_weight(value: f32) -> String {
    let clamped = if value.is_finite() && value > MIN_WEIGHT {
        value.min(10_000.0)
    } else {
        MIN_WEIGHT
    };
    let raw = format!("{clamped:.4}");
    let trimmed = raw.trim_end_matches('0').trim_end_matches('.');
    if trimmed.is_empty() || trimmed == "0" {
        "0.0001".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn arrangement_node_weight(node: &ArrangementNode) -> Option<&str> {
    match node {
        ArrangementNode::Split { weight, .. } | ArrangementNode::Tabs { weight, .. } => {
            weight.as_deref()
        }
    }
}

/// Pure conversion from the core workspace `ArrangementNode` to an `egui_tiles::Tree`.
pub fn arrangement_to_tree(arrangement: &ArrangementNode) -> Tree<String> {
    let mut tiles = Tiles::default();
    let root = build_tile(&mut tiles, arrangement);
    match root {
        Some(root_id) => Tree::new(egui::Id::unique(TREE_ID), root_id, tiles),
        None => Tree::empty(egui::Id::unique(TREE_ID)),
    }
}

fn build_tile(tiles: &mut Tiles<String>, node: &ArrangementNode) -> Option<TileId> {
    match node {
        ArrangementNode::Tabs { tabs, .. } => {
            if tabs.is_empty() {
                return None;
            }
            let children: Vec<TileId> = tabs
                .iter()
                .map(|view_id| tiles.insert_pane(view_id.clone()))
                .collect();
            Some(tiles.insert_tab_tile(children))
        }
        ArrangementNode::Split {
            split, children, ..
        } => {
            let dir = match split {
                SplitAxis::Horizontal => LinearDir::Horizontal,
                SplitAxis::Vertical => LinearDir::Vertical,
            };
            let mut linear = Linear::new(dir, Vec::new());
            for child in children {
                if let Some(child_id) = build_tile(tiles, child) {
                    linear.children.push(child_id);
                    linear
                        .shares
                        .set_share(child_id, parse_weight(arrangement_node_weight(child)));
                }
            }
            if linear.children.is_empty() {
                None
            } else {
                Some(tiles.insert_new(Tile::Container(Container::Linear(linear))))
            }
        }
    }
}

/// Returns `true` when any `Tabs` container in `tree` directly holds another container with panes
/// (which `egui_tiles` produces when a tile is dropped on an edge of a pane inside a tab stack).
pub fn tree_has_container_in_tabs(tree: &Tree<String>) -> bool {
    tree.tiles.tiles().any(|tile| {
        let Tile::Container(Container::Tabs(tabs)) = tile else {
            return false;
        };
        tabs.children.iter().any(|&child_id| {
            matches!(tree.tiles.get(child_id), Some(Tile::Container(_)))
                && has_any_pane(&tree.tiles, child_id)
        })
    })
}

/// Pure conversion from an `egui_tiles::Tree` back to the core workspace `ArrangementNode`.
pub fn tree_to_arrangement(tree: &Tree<String>) -> ArrangementNode {
    tree_to_arrangement_with_prev(tree, None, None)
}

/// Converts an `egui_tiles::Tree` back to `ArrangementNode`, using `previous` and `dragged_view`
/// (when provided) to keep sibling tabs attached to the target pane they were stacked with when an
/// edge drop splits a pane inside a tab stack.
pub fn tree_to_arrangement_with_prev(
    tree: &Tree<String>,
    previous: Option<&ArrangementNode>,
    dragged_view: Option<&str>,
) -> ArrangementNode {
    let Some(root) = tree.root else {
        return ArrangementNode::empty_tabs();
    };
    convert_tile(&tree.tiles, root, None, previous, dragged_view)
        .unwrap_or_else(ArrangementNode::empty_tabs)
}

fn convert_tile(
    tiles: &Tiles<String>,
    tile_id: TileId,
    weight: Option<String>,
    previous: Option<&ArrangementNode>,
    dragged_view: Option<&str>,
) -> Option<ArrangementNode> {
    let tile = tiles.get(tile_id)?;
    match tile {
        Tile::Pane(view_id) => Some(ArrangementNode::Tabs {
            weight,
            tabs: vec![view_id.clone()],
            extra: BTreeMap::new(),
        }),
        Tile::Container(Container::Tabs(tabs)) => {
            if let Some(container_idx) = tabs.children.iter().position(|&child_id| {
                matches!(tiles.get(child_id), Some(Tile::Container(_)))
                    && has_any_pane(tiles, child_id)
            }) {
                let mut before_panes = Vec::new();
                collect_panes(tiles, &tabs.children[..container_idx], &mut before_panes);
                let mut after_panes = Vec::new();
                collect_panes(tiles, &tabs.children[container_idx + 1..], &mut after_panes);

                let mut lifted = convert_tile(
                    tiles,
                    tabs.children[container_idx],
                    weight,
                    previous,
                    dragged_view,
                )?;
                if !before_panes.is_empty() || !after_panes.is_empty() {
                    let prev_stack = previous
                        .and_then(|p| find_prev_stack_for_any(p, &before_panes, &after_panes));
                    if !attach_sibling_tabs(
                        &mut lifted,
                        &before_panes,
                        &after_panes,
                        prev_stack.as_ref(),
                        dragged_view,
                    ) && !(dragged_view.is_some()
                        && attach_sibling_tabs(
                            &mut lifted,
                            &before_panes,
                            &after_panes,
                            None,
                            dragged_view,
                        ))
                    {
                        let _ = attach_sibling_tabs(
                            &mut lifted,
                            &before_panes,
                            &after_panes,
                            None,
                            None,
                        );
                    }
                }
                return Some(lifted);
            }

            let mut ids = Vec::new();
            collect_panes(tiles, &tabs.children, &mut ids);
            if ids.is_empty() {
                None
            } else {
                Some(ArrangementNode::Tabs {
                    weight,
                    tabs: ids,
                    extra: BTreeMap::new(),
                })
            }
        }
        Tile::Container(Container::Linear(linear)) => {
            let split = match linear.dir {
                LinearDir::Horizontal => SplitAxis::Horizontal,
                LinearDir::Vertical => SplitAxis::Vertical,
            };
            let mut valid: Vec<(TileId, f32)> = Vec::with_capacity(linear.children.len());
            for &child_id in &linear.children {
                if has_any_pane(tiles, child_id) {
                    let s = linear.shares[child_id];
                    let share = if s.is_finite() && s > 0.0 { s } else { 1.0 };
                    valid.push((child_id, share));
                }
            }
            if valid.is_empty() {
                return None;
            }
            if valid.len() == 1 {
                return convert_tile(tiles, valid[0].0, weight, previous, dragged_view);
            }

            // Convert children and flatten nested same-axis splits (matching egui_tiles'
            // `join_nested_linear_containers`) so the document and rebuilt tree stay identical.
            let mut flattened: Vec<(ArrangementNode, f32)> = Vec::with_capacity(valid.len());
            for (child_id, share) in valid {
                let Some(child_node) = convert_tile(tiles, child_id, None, previous, dragged_view)
                else {
                    continue;
                };
                match child_node {
                    ArrangementNode::Split {
                        split: child_split,
                        children: grandchildren,
                        ..
                    } if child_split == split => {
                        let gc_sum: f32 = grandchildren
                            .iter()
                            .map(|gc| parse_weight(arrangement_node_weight(gc)))
                            .sum::<f32>()
                            .max(1e-6);
                        for gc in grandchildren {
                            let gc_w = parse_weight(arrangement_node_weight(&gc));
                            flattened.push((gc, share * (gc_w / gc_sum)));
                        }
                    }
                    other => flattened.push((other, share)),
                }
            }

            match flattened.len() {
                0 => None,
                1 => {
                    let (mut only, _) = flattened.pop().expect("len is 1");
                    set_node_weight(&mut only, weight);
                    Some(only)
                }
                _ => {
                    let total: f32 = flattened.iter().map(|(_, s)| *s).sum();
                    let norm = if total.is_finite() && total > 0.0 {
                        total
                    } else {
                        flattened.len() as f32
                    };
                    let mut children = Vec::with_capacity(flattened.len());
                    for (mut child_node, share) in flattened {
                        set_node_weight(&mut child_node, Some(format_weight(share / norm)));
                        children.push(child_node);
                    }
                    Some(ArrangementNode::Split {
                        split,
                        weight,
                        children,
                        extra: BTreeMap::new(),
                    })
                }
            }
        }
        Tile::Container(Container::Grid(grid)) => {
            let mut ids: Vec<TileId> = grid.children().copied().collect();
            ids.retain(|&id| has_any_pane(tiles, id));
            if ids.is_empty() {
                return None;
            }
            if ids.len() == 1 {
                return convert_tile(tiles, ids[0], weight, previous, dragged_view);
            }
            let w = format_weight(1.0 / ids.len() as f32);
            let children: Vec<ArrangementNode> = ids
                .into_iter()
                .filter_map(|id| convert_tile(tiles, id, Some(w.clone()), previous, dragged_view))
                .collect();
            Some(ArrangementNode::Split {
                split: SplitAxis::Horizontal,
                weight,
                children,
                extra: BTreeMap::new(),
            })
        }
    }
}

fn find_prev_stack_for_any(
    node: &ArrangementNode,
    before: &[String],
    after: &[String],
) -> Option<BTreeSet<String>> {
    match node {
        ArrangementNode::Tabs { tabs, .. } => {
            if before
                .iter()
                .chain(after.iter())
                .any(|id| tabs.contains(id))
            {
                Some(tabs.iter().cloned().collect())
            } else {
                None
            }
        }
        ArrangementNode::Split { children, .. } => children
            .iter()
            .find_map(|child| find_prev_stack_for_any(child, before, after)),
    }
}

fn attach_sibling_tabs(
    node: &mut ArrangementNode,
    before: &[String],
    after: &[String],
    prev_stack: Option<&BTreeSet<String>>,
    dragged_view: Option<&str>,
) -> bool {
    match node {
        ArrangementNode::Tabs { tabs, .. } => {
            let matches = match prev_stack {
                Some(set) => tabs
                    .iter()
                    .any(|id| set.contains(id) && Some(id.as_str()) != dragged_view),
                None => tabs.iter().any(|id| Some(id.as_str()) != dragged_view),
            };
            if !matches {
                return false;
            }
            let mut merged = Vec::with_capacity(before.len() + tabs.len() + after.len());
            merged.extend(before.iter().cloned());
            merged.append(tabs);
            merged.extend(after.iter().cloned());
            *tabs = merged;
            true
        }
        ArrangementNode::Split { children, .. } => {
            for child in children {
                if attach_sibling_tabs(child, before, after, prev_stack, dragged_view) {
                    return true;
                }
            }
            false
        }
    }
}

fn collect_panes<'a>(
    tiles: &Tiles<String>,
    children: impl IntoIterator<Item = &'a TileId>,
    out: &mut Vec<String>,
) {
    for &id in children {
        let Some(tile) = tiles.get(id) else {
            continue;
        };
        match tile {
            Tile::Pane(view_id) => out.push(view_id.clone()),
            Tile::Container(container) => {
                let nested: Vec<TileId> = container.children().copied().collect();
                collect_panes(tiles, &nested, out);
            }
        }
    }
}

fn has_any_pane(tiles: &Tiles<String>, tile_id: TileId) -> bool {
    let Some(tile) = tiles.get(tile_id) else {
        return false;
    };
    match tile {
        Tile::Pane(_) => true,
        Tile::Container(container) => container
            .children()
            .any(|&child| has_any_pane(tiles, child)),
    }
}

fn set_node_weight(node: &mut ArrangementNode, new_weight: Option<String>) {
    match node {
        ArrangementNode::Split { weight, .. } | ArrangementNode::Tabs { weight, .. } => {
            *weight = new_weight;
        }
    }
}

/// Preserves exact decimal weight strings (and `extra` maps) from `previous` wherever the split
/// topology and relative weights did not change beyond `WEIGHT_EPSILON`, and preserves `extra`
/// fields of any node whose set of view ids matches an old node at any depth.
/// Returns `true` if `candidate` meaningfully differs from `previous`.
pub fn stabilize_weights(previous: &ArrangementNode, candidate: &mut ArrangementNode) -> bool {
    let mut old_extras: HashMap<(bool, BTreeSet<String>), BTreeMap<String, Value>> = HashMap::new();
    collect_node_extras(previous, &mut old_extras);
    restore_node_extras(candidate, &old_extras);
    reconcile_node(previous, candidate);
    candidate != previous
}

fn collect_view_ids(node: &ArrangementNode, out: &mut BTreeSet<String>) {
    match node {
        ArrangementNode::Tabs { tabs, .. } => {
            for id in tabs {
                out.insert(id.clone());
            }
        }
        ArrangementNode::Split { children, .. } => {
            for child in children {
                collect_view_ids(child, out);
            }
        }
    }
}

fn node_view_key(node: &ArrangementNode) -> (bool, BTreeSet<String>) {
    let mut ids = BTreeSet::new();
    collect_view_ids(node, &mut ids);
    let is_split = matches!(node, ArrangementNode::Split { .. });
    (is_split, ids)
}

fn collect_node_extras(
    node: &ArrangementNode,
    out: &mut HashMap<(bool, BTreeSet<String>), BTreeMap<String, Value>>,
) {
    match node {
        ArrangementNode::Tabs { extra, .. } => {
            if !extra.is_empty() {
                out.insert(node_view_key(node), extra.clone());
            }
        }
        ArrangementNode::Split {
            children, extra, ..
        } => {
            if !extra.is_empty() {
                out.insert(node_view_key(node), extra.clone());
            }
            for child in children {
                collect_node_extras(child, out);
            }
        }
    }
}

fn restore_node_extras(
    node: &mut ArrangementNode,
    old_extras: &HashMap<(bool, BTreeSet<String>), BTreeMap<String, Value>>,
) {
    let key = node_view_key(node);
    if let Some(prev_extra) = old_extras.get(&key) {
        match node {
            ArrangementNode::Tabs { extra, .. } | ArrangementNode::Split { extra, .. } => {
                *extra = prev_extra.clone();
            }
        }
    }
    if let ArrangementNode::Split { children, .. } = node {
        for child in children {
            restore_node_extras(child, old_extras);
        }
    }
}

fn reconcile_node(prev: &ArrangementNode, cand: &mut ArrangementNode) {
    if let (
        ArrangementNode::Split {
            split: prev_split,
            children: prev_children,
            ..
        },
        ArrangementNode::Split {
            split: cand_split,
            children: cand_children,
            ..
        },
    ) = (prev, cand)
        && prev_split == cand_split
        && prev_children.len() == cand_children.len()
    {
        let prev_weights: Vec<f32> = prev_children
            .iter()
            .map(|c| parse_weight(arrangement_node_weight(c)))
            .collect();
        let cand_weights: Vec<f32> = cand_children
            .iter()
            .map(|c| parse_weight(arrangement_node_weight(c)))
            .collect();
        let prev_sum: f32 = prev_weights.iter().sum::<f32>().max(1e-6);
        let cand_sum: f32 = cand_weights.iter().sum::<f32>().max(1e-6);

        let weights_unchanged = prev_weights
            .iter()
            .zip(cand_weights.iter())
            .all(|(p, c)| ((p / prev_sum) - (c / cand_sum)).abs() < WEIGHT_EPSILON);

        if weights_unchanged {
            for (p, c) in prev_children.iter().zip(cand_children.iter_mut()) {
                set_node_weight(c, arrangement_node_weight(p).map(str::to_owned));
            }
        }

        for (p, c) in prev_children.iter().zip(cand_children.iter_mut()) {
            reconcile_node(p, c);
        }
    }
}

/// Returns the index path to the tab stack containing `view_id`, if present.
pub fn tabs_path_for_view(arrangement: &ArrangementNode, view_id: &str) -> Option<Vec<usize>> {
    let mut path = Vec::new();
    if find_view_path(arrangement, view_id, &mut path) {
        Some(path)
    } else {
        None
    }
}

fn find_view_path(node: &ArrangementNode, target: &str, path: &mut Vec<usize>) -> bool {
    match node {
        ArrangementNode::Tabs { tabs, .. } => tabs.iter().any(|id| id == target),
        ArrangementNode::Split { children, .. } => {
            for (idx, child) in children.iter().enumerate() {
                path.push(idx);
                if find_view_path(child, target, path) {
                    return true;
                }
                path.pop();
            }
            false
        }
    }
}

/// Returns the index path to the largest tab stack in `arrangement` by relative weight area.
pub fn largest_tabs_path(arrangement: &ArrangementNode) -> Vec<usize> {
    let mut best_area = -1.0_f32;
    let mut best_path = Vec::new();
    let mut cur_path = Vec::new();
    find_largest(
        arrangement,
        1.0,
        &mut cur_path,
        &mut best_area,
        &mut best_path,
    );
    best_path
}

fn find_largest(
    node: &ArrangementNode,
    area: f32,
    cur_path: &mut Vec<usize>,
    best_area: &mut f32,
    best_path: &mut Vec<usize>,
) {
    match node {
        ArrangementNode::Tabs { .. } => {
            if area > *best_area {
                *best_area = area;
                *best_path = cur_path.clone();
            }
        }
        ArrangementNode::Split { children, .. } => {
            let total: f32 = children
                .iter()
                .map(|c| parse_weight(arrangement_node_weight(c)))
                .sum::<f32>()
                .max(1e-6);
            for (idx, child) in children.iter().enumerate() {
                let frac = parse_weight(arrangement_node_weight(child)) / total;
                cur_path.push(idx);
                find_largest(child, area * frac, cur_path, best_area, best_path);
                cur_path.pop();
            }
        }
    }
}

/// Returns the tab view ids at `path`, if `path` points to a `Tabs` node.
pub fn tabs_at_path<'a>(arrangement: &'a ArrangementNode, path: &[usize]) -> Option<&'a [String]> {
    let mut cur = arrangement;
    for &idx in path {
        match cur {
            ArrangementNode::Split { children, .. } => cur = children.get(idx)?,
            ArrangementNode::Tabs { .. } => return None,
        }
    }
    match cur {
        ArrangementNode::Tabs { tabs, .. } => Some(tabs.as_slice()),
        ArrangementNode::Split { .. } => None,
    }
}

/// Returns a copy of `arrangement` where the `Tabs` pane at `path` is split in halves along `axis`,
/// placing `new_id` in its own `Tabs` pane second (right or below). Flattens into the parent `Split`
/// when the parent shares `axis` so the document matches `egui_tiles`' canonical tree.
pub fn split_tabs_at(
    arrangement: &ArrangementNode,
    path: &[usize],
    new_id: &str,
    axis: SplitAxis,
) -> ArrangementNode {
    match (arrangement, path) {
        (
            ArrangementNode::Tabs {
                weight,
                tabs,
                extra,
            },
            [],
        ) => ArrangementNode::Split {
            split: axis,
            weight: weight.clone(),
            children: vec![
                ArrangementNode::Tabs {
                    weight: Some("0.5".to_owned()),
                    tabs: tabs.clone(),
                    extra: extra.clone(),
                },
                ArrangementNode::Tabs {
                    weight: Some("0.5".to_owned()),
                    tabs: vec![new_id.to_owned()],
                    extra: BTreeMap::new(),
                },
            ],
            extra: BTreeMap::new(),
        },
        (
            ArrangementNode::Split {
                split,
                weight,
                children,
                extra,
            },
            [idx],
        ) if *split == axis && matches!(children.get(*idx), Some(ArrangementNode::Tabs { .. })) => {
            let mut next_children = Vec::with_capacity(children.len() + 1);
            for (i, child) in children.iter().enumerate() {
                if i == *idx {
                    let ArrangementNode::Tabs {
                        weight: child_weight,
                        tabs,
                        extra: child_extra,
                    } = child
                    else {
                        unreachable!();
                    };
                    let half = format_weight(parse_weight(child_weight.as_deref()) * 0.5);
                    next_children.push(ArrangementNode::Tabs {
                        weight: Some(half.clone()),
                        tabs: tabs.clone(),
                        extra: child_extra.clone(),
                    });
                    next_children.push(ArrangementNode::Tabs {
                        weight: Some(half),
                        tabs: vec![new_id.to_owned()],
                        extra: BTreeMap::new(),
                    });
                } else {
                    next_children.push(child.clone());
                }
            }
            ArrangementNode::Split {
                split: *split,
                weight: weight.clone(),
                children: next_children,
                extra: extra.clone(),
            }
        }
        (
            ArrangementNode::Split {
                split,
                weight,
                children,
                extra,
            },
            [first, rest @ ..],
        ) => {
            let mut next_children = children.clone();
            if let Some(child) = next_children.get_mut(*first) {
                *child = split_tabs_at(child, rest, new_id, axis);
            }
            ArrangementNode::Split {
                split: *split,
                weight: weight.clone(),
                children: next_children,
                extra: extra.clone(),
            }
        }
        _ => arrangement.clone(),
    }
}

/// Captures each view's containing `Tabs` pane dimensions `(width, height)` on screen.
pub fn pane_sizes_from_tree(tree: &Tree<String>) -> BTreeMap<String, (f32, f32)> {
    let mut out = BTreeMap::new();
    for (&tile_id, tile) in tree.tiles.iter() {
        let Tile::Container(Container::Tabs(tabs)) = tile else {
            continue;
        };
        let Some(rect) = tree.tiles.rect(tile_id) else {
            continue;
        };
        if rect.width() <= 0.0 || rect.height() <= 0.0 {
            continue;
        }
        let size = (rect.width(), rect.height());
        for &child_id in &tabs.children {
            if let Some(Tile::Pane(view_id)) = tree.tiles.get(child_id) {
                out.insert(view_id.clone(), size);
            }
        }
    }
    out
}

/// Captures the active view id of each tab stack in `tree`, keyed by the first pane id or member set.
pub fn capture_active_views(tree: &Tree<String>) -> HashMap<String, String> {
    let mut active = HashMap::new();
    for tile in tree.tiles.tiles() {
        if let Tile::Container(Container::Tabs(Tabs {
            children,
            active: Some(active_id),
        })) = tile
            && let Some(Tile::Pane(active_view)) = tree.tiles.get(*active_id)
        {
            for &child in children {
                if let Some(Tile::Pane(view_id)) = tree.tiles.get(child) {
                    active.insert(view_id.clone(), active_view.clone());
                }
            }
        }
    }
    active
}

/// Restores previously active tabs in a rebuilt tree, preferring `focus_view` if provided.
pub fn restore_active_views(
    tree: &mut Tree<String>,
    previous_active: &HashMap<String, String>,
    focus_view: Option<&str>,
) {
    let pane_by_view: HashMap<String, TileId> = tree
        .tiles
        .iter()
        .filter_map(|(&id, tile)| match tile {
            Tile::Pane(view_id) => Some((view_id.clone(), id)),
            Tile::Container(_) => None,
        })
        .collect();

    let tab_ids: Vec<TileId> = tree
        .tiles
        .iter()
        .filter_map(|(&id, tile)| match tile {
            Tile::Container(Container::Tabs(_)) => Some(id),
            _ => None,
        })
        .collect();

    for tab_tile_id in tab_ids {
        let desired_active = {
            let Some(Tile::Container(Container::Tabs(tabs))) = tree.tiles.get(tab_tile_id) else {
                continue;
            };
            let child_views: Vec<String> = tabs
                .children
                .iter()
                .filter_map(|&cid| match tree.tiles.get(cid) {
                    Some(Tile::Pane(v)) => Some(v.clone()),
                    _ => None,
                })
                .collect();

            if let Some(focus) = focus_view
                && child_views.iter().any(|v| v == focus)
            {
                pane_by_view.get(focus).copied()
            } else {
                child_views
                    .iter()
                    .find_map(|v| previous_active.get(v))
                    .filter(|target| child_views.iter().any(|v| v == *target))
                    .and_then(|target| pane_by_view.get(target).copied())
            }
        };

        if let Some(active_tile) = desired_active
            && let Some(Tile::Container(Container::Tabs(tabs))) = tree.tiles.get_mut(tab_tile_id)
        {
            tabs.set_active(active_tile);
        }
    }
}

/// Brings `view_id`'s tab to the front of its tab stack in `tree`.
pub fn activate_view_tab(tree: &mut Tree<String>, view_id: &str) -> bool {
    let Some(pane_tile_id) = tree.tiles.iter().find_map(|(&id, tile)| match tile {
        Tile::Pane(vid) if vid == view_id => Some(id),
        _ => None,
    }) else {
        return false;
    };
    let Some(tab_tile_id) = tree.tiles.iter().find_map(|(&id, tile)| match tile {
        Tile::Container(Container::Tabs(tabs)) if tabs.children.contains(&pane_tile_id) => Some(id),
        _ => None,
    }) else {
        return false;
    };
    if let Some(Tile::Container(Container::Tabs(tabs))) = tree.tiles.get_mut(tab_tile_id) {
        tabs.set_active(pane_tile_id);
        true
    } else {
        false
    }
}

/// Collects every non-empty tab stack in `arrangement` in deterministic pre-order.
pub fn arrangement_tab_stacks(arrangement: &ArrangementNode) -> Vec<Vec<String>> {
    let mut stacks = Vec::new();
    collect_arrangement_stacks(arrangement, &mut stacks);
    stacks
}

fn collect_arrangement_stacks(node: &ArrangementNode, out: &mut Vec<Vec<String>>) {
    match node {
        ArrangementNode::Tabs { tabs, .. } => {
            if !tabs.is_empty() {
                out.push(tabs.clone());
            }
        }
        ArrangementNode::Split { children, .. } => {
            for child in children {
                collect_arrangement_stacks(child, out);
            }
        }
    }
}

/// Reconciles the active tab view id of each tab stack in `arrangement` against `current` and an
/// optional `focus_view` that wins in its stack.
pub fn sync_active_tabs(
    arrangement: &ArrangementNode,
    current: &[String],
    focus_view: Option<&str>,
) -> Vec<String> {
    arrangement_tab_stacks(arrangement)
        .into_iter()
        .filter_map(|stack| {
            if let Some(focus) = focus_view
                && stack.iter().any(|id| id == focus)
            {
                return Some(focus.to_owned());
            }
            if let Some(existing) = current.iter().find(|id| stack.contains(id)) {
                return Some(existing.clone());
            }
            stack.into_iter().next()
        })
        .collect()
}

/// Applies every active tab view id in `active_tabs` to its tab stack in `tree`.
pub fn apply_active_tabs(tree: &mut Tree<String>, active_tabs: &[String]) {
    for view_id in active_tabs {
        activate_view_tab(tree, view_id);
    }
}

/// Returns the active view id of every tab stack in `tree` in pre-order traversal from `root`.
pub fn active_tabs_from_tree(tree: &Tree<String>) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(root) = tree.root {
        collect_tree_active_tabs(&tree.tiles, root, &mut out);
    }
    out
}

fn collect_tree_active_tabs(tiles: &Tiles<String>, tile_id: TileId, out: &mut Vec<String>) {
    let Some(tile) = tiles.get(tile_id) else {
        return;
    };
    match tile {
        Tile::Pane(view_id) => out.push(view_id.clone()),
        Tile::Container(Container::Tabs(tabs)) => {
            let active = tabs.active.or_else(|| tabs.children.first().copied());
            if let Some(active_id) = active {
                match tiles.get(active_id) {
                    Some(Tile::Pane(view_id)) => out.push(view_id.clone()),
                    Some(Tile::Container(_)) => collect_tree_active_tabs(tiles, active_id, out),
                    None => {}
                }
            }
        }
        Tile::Container(Container::Linear(linear)) => {
            for &child in &linear.children {
                collect_tree_active_tabs(tiles, child, out);
            }
        }
        Tile::Container(Container::Grid(grid)) => {
            for &child in grid.children() {
                collect_tree_active_tabs(tiles, child, out);
            }
        }
    }
}
