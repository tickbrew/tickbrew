pub mod chart;
pub mod clx;
pub mod connect;
pub mod modules;
pub mod search;
pub mod status_bar;
pub mod tables;
pub mod top_bar;

use egui::{Color32, Pos2, Rect, Response, Role, Sense, Stroke, Ui, Vec2, WidgetInfo, pos2, vec2};

use crate::theme::Theme;

/// Draws a 1px vertical separator centered in the current row using theme tokens.
pub fn vertical_divider(ui: &mut Ui, theme: &Theme) {
    let width = theme.sizes.border_width + theme.spacing.sm;
    let height = theme.sizes.top_bar_button_height;
    let (rect, _) = ui.allocate_exact_size(vec2(width, height), Sense::hover());
    let x = rect.center().x;
    let half = theme.sizes.divider_height * 0.5;
    ui.painter().line_segment(
        [
            pos2(x, rect.center().y - half),
            pos2(x, rect.center().y + half),
        ],
        theme.border_stroke(),
    );
}

/// Flat icon-only button that reveals `theme.colors.raised` only on hover and carries an explicit
/// accessible label.
pub fn flat_icon_button(
    ui: &mut Ui,
    theme: &Theme,
    size: Vec2,
    accessible_label: &str,
    paint_icon: impl FnOnce(&egui::Painter, Rect, Color32),
) -> Response {
    let (rect, response) = ui.allocate_exact_size(size, Sense::click());
    response.widget_info(|| WidgetInfo::labeled(Role::Button, ui.is_enabled(), accessible_label));

    if ui.is_rect_visible(rect) {
        if response.hovered() || response.is_pointer_button_down_on() {
            ui.painter()
                .rect_filled(rect, theme.corner_radius_md(), theme.colors.raised);
        }
        let icon_color = if response.hovered() {
            theme.colors.text
        } else {
            theme.colors.dim_text
        };
        paint_icon(ui.painter(), rect, icon_color);
    }
    response
}

/// Paints a small crisp circle (for link group dots and status indicators).
pub fn paint_dot(painter: &egui::Painter, center: Pos2, radius: f32, color: Color32) {
    painter.circle_filled(center, radius, color);
}

/// Paints a subtle 3-dot horizontal ellipsis icon inside `rect`.
pub fn paint_menu_dots(painter: &egui::Painter, rect: Rect, color: Color32, stroke_width: f32) {
    let r = stroke_width.max(1.2);
    let step = (rect.width() * 0.22).max(r * 2.5);
    let c = rect.center();
    for dx in [-step, 0.0, step] {
        painter.circle_filled(pos2(c.x + dx, c.y), r, color);
    }
}

/// Paints a crisp `×` close glyph inside `rect`.
pub fn paint_close_icon(
    painter: &egui::Painter,
    rect: Rect,
    color: Color32,
    icon_size: f32,
    stroke_width: f32,
) {
    let half = icon_size * 0.5;
    let c = rect.center();
    let stroke = Stroke::new(stroke_width, color);
    painter.line_segment(
        [pos2(c.x - half, c.y - half), pos2(c.x + half, c.y + half)],
        stroke,
    );
    painter.line_segment(
        [pos2(c.x + half, c.y - half), pos2(c.x - half, c.y + half)],
        stroke,
    );
}

/// Paints a crisp `+` add glyph inside `rect`.
pub fn paint_plus_icon(
    painter: &egui::Painter,
    rect: Rect,
    color: Color32,
    icon_size: f32,
    stroke_width: f32,
) {
    let half = icon_size * 0.5;
    let c = rect.center();
    let stroke = Stroke::new(stroke_width, color);
    painter.line_segment([pos2(c.x - half, c.y), pos2(c.x + half, c.y)], stroke);
    painter.line_segment([pos2(c.x, c.y - half), pos2(c.x, c.y + half)], stroke);
}

/// Paints a crisp magnifying-glass search glyph inside `rect`.
pub fn paint_search_icon(
    painter: &egui::Painter,
    rect: Rect,
    color: Color32,
    icon_size: f32,
    stroke_width: f32,
) {
    let half = icon_size * 0.5;
    let r = half * 0.65;
    let c = rect.center() - vec2(half * 0.2, half * 0.2);
    let stroke = Stroke::new(stroke_width, color);
    painter.circle_stroke(c, r, stroke);
    let offset = r * std::f32::consts::FRAC_1_SQRT_2;
    let start = pos2(c.x + offset, c.y + offset);
    let end = pos2(rect.center().x + half, rect.center().y + half);
    painter.line_segment([start, end], stroke);
}

/// Paints a vector sun (in Dark mode, offering switch to Light) or moon (in Light mode, offering
/// switch to Dark).
pub fn paint_theme_icon(painter: &egui::Painter, rect: Rect, theme: &Theme, color: Color32) {
    let c = rect.center();
    let stroke = Stroke::new(theme.sizes.border_width * 1.25, color);
    match theme.mode {
        crate::theme::ThemeMode::Dark => {
            let core_r = theme.sizes.dot_radius * 0.85;
            let ray_inner = core_r + theme.spacing.xs * 0.5;
            let ray_outer = ray_inner + theme.spacing.xs * 0.55;
            painter.circle_stroke(c, core_r, stroke);
            for k in 0..8 {
                let angle = (k as f32) * std::f32::consts::FRAC_PI_4;
                let (sin, cos) = angle.sin_cos();
                painter.line_segment(
                    [
                        pos2(c.x + cos * ray_inner, c.y + sin * ray_inner),
                        pos2(c.x + cos * ray_outer, c.y + sin * ray_outer),
                    ],
                    stroke,
                );
            }
        }
        crate::theme::ThemeMode::Light => {
            let r = theme.sizes.dot_radius * 1.35;
            painter.circle_filled(c, r, color);
            let cutout_offset = vec2(r * 0.45, -r * 0.35);
            painter.circle_filled(c + cutout_offset, r * 0.85, theme.colors.panel);
        }
    }
}
