use std::{f32::consts::TAU, sync::OnceLock};

use egui::{Color32, Mesh, Pos2, Rect, Shape, epaint::Vertex, pos2};

use crate::theme::{ThemeMode, parse_hex_rgb};

const SYMBOL_DARK_SVG: &str =
    include_str!("../../../assets/branding/tickbrew-symbol-colour-dark-surface.svg");
const SYMBOL_LIGHT_SVG: &str =
    include_str!("../../../assets/branding/tickbrew-symbol-colour-light-surface.svg");

const ARC_SEGMENTS: usize = 20;

#[derive(Debug, Clone)]
pub struct SymbolPath {
    pub fill: Color32,
    pub triangles: Vec<[Pos2; 3]>,
}

#[derive(Debug, Clone)]
pub struct SymbolGeometry {
    pub view_box: Rect,
    pub paths: Vec<SymbolPath>,
}

pub fn load_symbol(mode: ThemeMode) -> &'static SymbolGeometry {
    static DARK: OnceLock<SymbolGeometry> = OnceLock::new();
    static LIGHT: OnceLock<SymbolGeometry> = OnceLock::new();
    match mode {
        ThemeMode::Dark => DARK.get_or_init(|| parse_svg(SYMBOL_DARK_SVG)),
        ThemeMode::Light => LIGHT.get_or_init(|| parse_svg(SYMBOL_LIGHT_SVG)),
    }
}

pub fn paint_symbol(painter: &egui::Painter, rect: Rect, mode: ThemeMode) {
    let geom = load_symbol(mode);
    let vb = geom.view_box;
    if vb.width() <= 0.0 || vb.height() <= 0.0 {
        return;
    }

    let scale = (rect.width() / vb.width()).min(rect.height() / vb.height());
    let draw_w = vb.width() * scale;
    let draw_h = vb.height() * scale;
    let origin = pos2(
        rect.center().x - draw_w * 0.5,
        rect.center().y - draw_h * 0.5,
    );

    let map = |p: Pos2| {
        pos2(
            origin.x + (p.x - vb.min.x) * scale,
            origin.y + (p.y - vb.min.y) * scale,
        )
    };

    for path in &geom.paths {
        let mut mesh = Mesh::default();
        for tri in &path.triangles {
            let base = mesh.vertices.len() as u32;
            for &p in tri {
                mesh.vertices.push(Vertex {
                    pos: map(p),
                    uv: egui::epaint::WHITE_UV,
                    color: path.fill,
                });
            }
            mesh.indices.extend_from_slice(&[base, base + 1, base + 2]);
        }
        painter.add(Shape::mesh(mesh));
    }
}

fn parse_svg(svg: &str) -> SymbolGeometry {
    let view_box = extract_attr(svg, "viewBox")
        .and_then(parse_view_box)
        .unwrap_or_else(|| Rect::from_min_max(pos2(-1.0, -1.0), pos2(17.0, 7.0)));

    let mut paths = Vec::new();
    let mut rest = svg;
    while let Some(idx) = rest.find("<path") {
        let after = &rest[idx..];
        let Some(end) = after.find('>') else {
            break;
        };
        let tag = &after[..=end];
        if let (Some(d), Some(fill_str)) = (extract_attr(tag, "d"), extract_attr(tag, "fill"))
            && let Some(fill) = parse_hex_rgb(fill_str)
        {
            let points = parse_path_contour(d);
            let triangles = triangulate_polygon(&points);
            if !triangles.is_empty() {
                paths.push(SymbolPath { fill, triangles });
            }
        }
        rest = &after[end + 1..];
    }

    SymbolGeometry { view_box, paths }
}

fn extract_attr<'a>(tag: &'a str, name: &str) -> Option<&'a str> {
    for quote in ['"', '\''] {
        let needle = format!(" {name}={quote}");
        if let Some(start) = tag.find(&needle) {
            let value_start = start + needle.len();
            if let Some(len) = tag[value_start..].find(quote) {
                return Some(&tag[value_start..value_start + len]);
            }
        }
    }
    None
}

fn parse_view_box(raw: &str) -> Option<Rect> {
    let nums: Vec<f32> = raw
        .split(|c: char| c.is_whitespace() || c == ',')
        .filter(|s| !s.is_empty())
        .filter_map(|s| s.parse::<f32>().ok())
        .collect();
    if nums.len() != 4 {
        return None;
    }
    Some(Rect::from_min_size(
        pos2(nums[0], nums[1]),
        egui::vec2(nums[2], nums[3]),
    ))
}

#[derive(Debug)]
enum PathToken {
    Cmd(char),
    Num(f32),
}

fn tokenize_path(d: &str) -> Vec<PathToken> {
    let mut tokens = Vec::new();
    let bytes = d.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() || b == b',' {
            i += 1;
            continue;
        }
        if b.is_ascii_alphabetic() {
            tokens.push(PathToken::Cmd(b as char));
            i += 1;
            continue;
        }
        let start = i;
        if b == b'+' || b == b'-' {
            i += 1;
        }
        let mut saw_dot = false;
        while i < bytes.len() {
            let c = bytes[i];
            if c.is_ascii_digit() {
                i += 1;
            } else if c == b'.' && !saw_dot {
                saw_dot = true;
                i += 1;
            } else {
                break;
            }
        }
        if let Ok(n) = d[start..i].parse::<f32>() {
            tokens.push(PathToken::Num(n));
        } else {
            i += 1;
        }
    }
    tokens
}

fn parse_path_contour(d: &str) -> Vec<Pos2> {
    let tokens = tokenize_path(d);
    let mut points = Vec::new();
    let mut cur = pos2(0.0, 0.0);
    let mut i = 0;
    let mut cmd = None;

    let next_num = |tokens: &[PathToken], i: &mut usize| -> Option<f32> {
        if let Some(PathToken::Num(n)) = tokens.get(*i) {
            *i += 1;
            Some(*n)
        } else {
            None
        }
    };

    while i < tokens.len() {
        if let PathToken::Cmd(c) = tokens[i] {
            cmd = Some(c);
            i += 1;
            if c == 'Z' || c == 'z' {
                continue;
            }
        }
        let Some(c) = cmd else {
            break;
        };
        match c {
            'M' => {
                if let (Some(x), Some(y)) = (next_num(&tokens, &mut i), next_num(&tokens, &mut i)) {
                    cur = pos2(x, y);
                    push_unique(&mut points, cur);
                    cmd = Some('L');
                } else {
                    break;
                }
            }
            'L' => {
                if let (Some(x), Some(y)) = (next_num(&tokens, &mut i), next_num(&tokens, &mut i)) {
                    cur = pos2(x, y);
                    push_unique(&mut points, cur);
                } else {
                    break;
                }
            }
            'H' => {
                if let Some(x) = next_num(&tokens, &mut i) {
                    cur = pos2(x, cur.y);
                    push_unique(&mut points, cur);
                } else {
                    break;
                }
            }
            'V' => {
                if let Some(y) = next_num(&tokens, &mut i) {
                    cur = pos2(cur.x, y);
                    push_unique(&mut points, cur);
                } else {
                    break;
                }
            }
            'A' => {
                let (Some(rx), Some(ry), Some(rot), Some(large), Some(sweep), Some(x), Some(y)) = (
                    next_num(&tokens, &mut i),
                    next_num(&tokens, &mut i),
                    next_num(&tokens, &mut i),
                    next_num(&tokens, &mut i),
                    next_num(&tokens, &mut i),
                    next_num(&tokens, &mut i),
                    next_num(&tokens, &mut i),
                ) else {
                    break;
                };
                let end = pos2(x, y);
                sample_arc(
                    cur,
                    end,
                    rx,
                    ry,
                    rot.to_radians(),
                    large != 0.0,
                    sweep != 0.0,
                    &mut points,
                );
                cur = end;
            }
            _ => break,
        }
    }

    if points.len() > 1
        && points
            .first()
            .zip(points.last())
            .is_some_and(|(a, b)| a.distance(*b) < 1e-4)
    {
        points.pop();
    }
    points
}

fn push_unique(points: &mut Vec<Pos2>, p: Pos2) {
    if points.last().is_none_or(|prev| prev.distance(p) > 1e-4) {
        points.push(p);
    }
}

#[allow(clippy::too_many_arguments)]
fn sample_arc(
    start: Pos2,
    end: Pos2,
    mut rx: f32,
    mut ry: f32,
    phi: f32,
    large_arc: bool,
    sweep: bool,
    out: &mut Vec<Pos2>,
) {
    rx = rx.abs();
    ry = ry.abs();
    if rx < 1e-6 || ry < 1e-6 || start.distance(end) < 1e-6 {
        push_unique(out, end);
        return;
    }

    let cos_p = phi.cos();
    let sin_p = phi.sin();
    let dx = (start.x - end.x) * 0.5;
    let dy = (start.y - end.y) * 0.5;
    let x1p = cos_p * dx + sin_p * dy;
    let y1p = -sin_p * dx + cos_p * dy;

    let lambda = (x1p * x1p) / (rx * rx) + (y1p * y1p) / (ry * ry);
    if lambda > 1.0 {
        let s = lambda.sqrt();
        rx *= s;
        ry *= s;
    }

    let rx2 = rx * rx;
    let ry2 = ry * ry;
    let x1p2 = x1p * x1p;
    let y1p2 = y1p * y1p;
    let num = (rx2 * ry2 - rx2 * y1p2 - ry2 * x1p2).max(0.0);
    let den = (rx2 * y1p2 + ry2 * x1p2).max(1e-12);
    let sign = if large_arc == sweep { -1.0 } else { 1.0 };
    let coef = sign * (num / den).sqrt();
    let cxp = coef * (rx * y1p / ry);
    let cyp = coef * -(ry * x1p / rx);

    let cx = cos_p * cxp - sin_p * cyp + (start.x + end.x) * 0.5;
    let cy = sin_p * cxp + cos_p * cyp + (start.y + end.y) * 0.5;

    let angle = |ux: f32, uy: f32, vx: f32, vy: f32| -> f32 {
        let dot = ux * vx + uy * vy;
        let len = ((ux * ux + uy * uy) * (vx * vx + vy * vy))
            .sqrt()
            .max(1e-12);
        let a = (dot / len).clamp(-1.0, 1.0).acos();
        if ux * vy - uy * vx < 0.0 { -a } else { a }
    };

    let theta1 = angle(1.0, 0.0, (x1p - cxp) / rx, (y1p - cyp) / ry);
    let mut dtheta = angle(
        (x1p - cxp) / rx,
        (y1p - cyp) / ry,
        (-x1p - cxp) / rx,
        (-y1p - cyp) / ry,
    );
    if !sweep && dtheta > 0.0 {
        dtheta -= TAU;
    } else if sweep && dtheta < 0.0 {
        dtheta += TAU;
    }

    for step in 1..=ARC_SEGMENTS {
        let t = step as f32 / ARC_SEGMENTS as f32;
        let a = theta1 + dtheta * t;
        let ex = rx * a.cos();
        let ey = ry * a.sin();
        let px = cos_p * ex - sin_p * ey + cx;
        let py = sin_p * ex + cos_p * ey + cy;
        push_unique(out, pos2(px, py));
    }
}

fn signed_area(pts: &[Pos2]) -> f32 {
    let mut area = 0.0;
    for i in 0..pts.len() {
        let a = pts[i];
        let b = pts[(i + 1) % pts.len()];
        area += a.x * b.y - b.x * a.y;
    }
    area * 0.5
}

fn cross(a: Pos2, b: Pos2, c: Pos2) -> f32 {
    (b.x - a.x) * (c.y - a.y) - (b.y - a.y) * (c.x - a.x)
}

fn point_in_triangle(p: Pos2, a: Pos2, b: Pos2, c: Pos2) -> bool {
    let c1 = cross(a, b, p);
    let c2 = cross(b, c, p);
    let c3 = cross(c, a, p);
    let eps = -1e-5;
    c1 >= eps && c2 >= eps && c3 >= eps
}

/// Ear-clipping triangulation for a simple (possibly concave) 2D polygon.
fn triangulate_polygon(points: &[Pos2]) -> Vec<[Pos2; 3]> {
    if points.len() < 3 {
        return Vec::new();
    }
    let mut poly: Vec<Pos2> = points.to_vec();
    if signed_area(&poly) < 0.0 {
        poly.reverse();
    }

    let mut indices: Vec<usize> = (0..poly.len()).collect();
    let mut triangles = Vec::with_capacity(poly.len().saturating_sub(2));
    let mut guard = indices.len() * indices.len() + 16;

    while indices.len() > 3 && guard > 0 {
        guard -= 1;
        let n = indices.len();
        let mut clipped = false;
        for i in 0..n {
            let prev = indices[(i + n - 1) % n];
            let curr = indices[i];
            let next = indices[(i + 1) % n];
            let (a, b, c) = (poly[prev], poly[curr], poly[next]);
            if cross(a, b, c) <= 1e-6 {
                continue;
            }
            let contains_other = indices.iter().copied().any(|idx| {
                idx != prev && idx != curr && idx != next && point_in_triangle(poly[idx], a, b, c)
            });
            if !contains_other {
                triangles.push([a, b, c]);
                indices.remove(i);
                clipped = true;
                break;
            }
        }
        if !clipped {
            break;
        }
    }

    if indices.len() == 3 {
        triangles.push([poly[indices[0]], poly[indices[1]], poly[indices[2]]]);
    }
    triangles
}
