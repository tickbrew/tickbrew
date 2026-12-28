use std::collections::{BTreeMap, HashMap};

use egui_tiles::{Container, Linear, LinearDir, Tabs, Tile, TileId, Tiles, Tree};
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

/// Pure conversion from an `egui_tiles::Tree` back to the core workspace `ArrangementNode`.
pub fn tree_to_arrangement(tree: &Tree<String>) -> ArrangementNode {
    let Some(root) = tree.root else {
        return ArrangementNode::empty_tabs();
    };
    convert_tile(&tree.tiles, root, None).unwrap_or_else(ArrangementNode::empty_tabs)
}

fn convert_tile(
    tiles: &Tiles<String>,
    tile_id: TileId,
    weight: Option<String>,
) -> Option<ArrangementNode> {
    let tile = tiles.get(tile_id)?;
    match tile {
        Tile::Pane(view_id) => Some(ArrangementNode::Tabs {
            weight,
            tabs: vec![view_id.clone()],
            extra: BTreeMap::new(),
        }),
        Tile::Container(Container::Tabs(tabs)) => {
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
                return convert_tile(tiles, valid[0].0, weight);
            }
            let total: f32 = valid.iter().map(|(_, s)| *s).sum();
            let norm = if total.is_finite() && total > 0.0 {
                total
            } else {
                valid.len() as f32
            };
            let mut children = Vec::with_capacity(valid.len());
            for (child_id, share) in valid {
                let child_weight = format_weight(share / norm);
                if let Some(child_node) = convert_tile(tiles, child_id, Some(child_weight)) {
                    children.push(child_node);
                }
            }
            match children.len() {
                0 => None,
                1 => {
                    let mut only = children.pop().expect("len is 1");
                    set_node_weight(&mut only, weight);
                    Some(only)
                }
                _ => Some(ArrangementNode::Split {
                    split,
                    weight,
                    children,
                    extra: BTreeMap::new(),
                }),
            }
        }
        Tile::Container(Container::Grid(grid)) => {
            let mut ids: Vec<TileId> = grid.children().copied().collect();
            ids.retain(|&id| has_any_pane(tiles, id));
            if ids.is_empty() {
                return None;
            }
            if ids.len() == 1 {
                return convert_tile(tiles, ids[0], weight);
            }
            let w = format_weight(1.0 / ids.len() as f32);
            let children: Vec<ArrangementNode> = ids
                .into_iter()
                .filter_map(|id| convert_tile(tiles, id, Some(w.clone())))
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
/// topology and relative weights did not change beyond `WEIGHT_EPSILON`.
/// Returns `true` if `candidate` meaningfully differs from `previous`.
pub fn stabilize_weights(previous: &ArrangementNode, candidate: &mut ArrangementNode) -> bool {
    reconcile_node(previous, candidate);
    candidate != previous
}

fn reconcile_node(prev: &ArrangementNode, cand: &mut ArrangementNode) {
    match (prev, cand) {
        (
            ArrangementNode::Tabs {
                tabs: prev_tabs,
                extra: prev_extra,
                ..
            },
            ArrangementNode::Tabs {
                tabs: cand_tabs,
                extra: cand_extra,
                ..
            },
        ) => {
            if prev_tabs == cand_tabs {
                *cand_extra = prev_extra.clone();
            }
        }
        (
            ArrangementNode::Split {
                split: prev_split,
                children: prev_children,
                extra: prev_extra,
                ..
            },
            ArrangementNode::Split {
                split: cand_split,
                children: cand_children,
                extra: cand_extra,
                ..
            },
        ) if prev_split == cand_split && prev_children.len() == cand_children.len() => {
            *cand_extra = prev_extra.clone();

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
        _ => {}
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
