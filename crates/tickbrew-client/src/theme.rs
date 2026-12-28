use egui::{Color32, CornerRadius, FontFamily, FontId, Shadow, Stroke, TextStyle, Visuals, vec2};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ThemeMode {
    #[default]
    Dark,
    Light,
}

impl ThemeMode {
    pub fn toggle(self) -> Self {
        match self {
            Self::Dark => Self::Light,
            Self::Light => Self::Dark,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Dark => "Dark",
            Self::Light => "Light",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkGroupColor {
    pub name: &'static str,
    pub hex: &'static str,
    pub color: Color32,
}

/// Theme link-group color palette: at least six colors readable on both dark and light surfaces,
/// with the first group keeping `#3b82f6`.
pub const LINK_GROUP_COLORS: &[LinkGroupColor] = &[
    LinkGroupColor {
        name: "blue",
        hex: "#3b82f6",
        color: Color32::from_rgb(0x3B, 0x82, 0xF6),
    },
    LinkGroupColor {
        name: "orange",
        hex: "#ea580c",
        color: Color32::from_rgb(0xEA, 0x58, 0x0C),
    },
    LinkGroupColor {
        name: "green",
        hex: "#16a34a",
        color: Color32::from_rgb(0x16, 0xA3, 0x4A),
    },
    LinkGroupColor {
        name: "red",
        hex: "#ef4444",
        color: Color32::from_rgb(0xEF, 0x44, 0x44),
    },
    LinkGroupColor {
        name: "purple",
        hex: "#8b5cf6",
        color: Color32::from_rgb(0x8B, 0x5C, 0xF6),
    },
    LinkGroupColor {
        name: "teal",
        hex: "#0d9488",
        color: Color32::from_rgb(0x0D, 0x94, 0x88),
    },
];

#[derive(Debug, Clone, PartialEq)]
pub struct ThemeColors {
    pub background: Color32,
    pub panel: Color32,
    pub raised: Color32,
    pub border: Color32,
    pub module_gap: Color32,
    pub text: Color32,
    pub dim_text: Color32,
    pub accent: Color32,
    pub accent_text: Color32,
    pub up: Color32,
    pub down: Color32,
    pub warning: Color32,
    pub on_accent: Color32,
    pub input_bg: Color32,
    pub scrim: Color32,
    pub drag_preview_fill: Color32,
    pub drag_overlay: Color32,
    pub chart_grid: Color32,
    pub crosshair_label_bg: Color32,
    pub crosshair_label_text: Color32,
    pub link_group_palette: &'static [LinkGroupColor],
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThemeSizes {
    pub top_bar_height: f32,
    pub module_header_height: f32,
    pub status_bar_height: f32,
    pub table_row_height: f32,
    pub border_width: f32,
    pub active_tab_indicator_height: f32,
    pub dot_radius: f32,
    pub status_dot_radius: f32,
    pub icon_button_size: f32,
    pub top_bar_button_height: f32,
    pub brand_symbol_height: f32,
    pub divider_height: f32,
    pub account_combo_width: f32,
    pub account_col_min_width: f32,
    pub account_col_max_width: f32,
    pub panic_slot_width: f32,
    pub clx_dialog_width: f32,
    pub clx_panel_width: f32,
    pub clx_icon_radius: f32,
    pub connect_card_width: f32,
    pub search_card_width: f32,
    pub search_list_height: f32,
    pub search_symbol_col_width: f32,
    pub search_desc_min_width: f32,
    pub selection_bar_width: f32,
    pub row_inset: f32,
    pub strip_height: f32,
    pub tag_height: f32,
    pub input_height: f32,
    pub min_tile_size: f32,
    pub tab_close_icon_size: f32,
    pub swatch_size: f32,
    pub swatch_dot_radius: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThemeSpacing {
    pub module_gap: f32,
    pub xs: f32,
    pub sm: f32,
    pub md: f32,
    pub lg: f32,
    pub xl: f32,
    pub tab_title_padding: f32,
    pub button_padding_x: f32,
    pub button_padding_y: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThemeRadius {
    pub sm: f32,
    pub md: f32,
    pub lg: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThemeFonts {
    pub text_size: f32,
    pub small_size: f32,
    pub heading_size: f32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Theme {
    pub mode: ThemeMode,
    pub colors: ThemeColors,
    pub sizes: ThemeSizes,
    pub spacing: ThemeSpacing,
    pub radius: ThemeRadius,
    pub fonts: ThemeFonts,
}

const ACCENT: Color32 = Color32::from_rgb(0x29, 0x62, 0xFF);
const ACCENT_TEXT_DARK: Color32 = Color32::from_rgb(0x6B, 0x9B, 0xFF);
const UP: Color32 = Color32::from_rgb(0x08, 0x99, 0x81);
const DOWN: Color32 = Color32::from_rgb(0xF2, 0x36, 0x45);
const WARNING_DARK: Color32 = Color32::from_rgb(0xF7, 0xA6, 0x00);
const WARNING_LIGHT: Color32 = Color32::from_rgb(0xB8, 0x6E, 0x00);
const ON_ACCENT: Color32 = Color32::from_rgb(0xFF, 0xFF, 0xFF);

impl Theme {
    pub fn for_mode(mode: ThemeMode) -> Self {
        match mode {
            ThemeMode::Dark => Self::dark(),
            ThemeMode::Light => Self::light(),
        }
    }

    pub fn dark() -> Self {
        Self {
            mode: ThemeMode::Dark,
            colors: ThemeColors {
                background: Color32::from_rgb(0x13, 0x17, 0x22),
                panel: Color32::from_rgb(0x13, 0x17, 0x22),
                raised: Color32::from_rgb(0x2A, 0x2E, 0x39),
                border: Color32::from_rgb(0x2A, 0x2E, 0x39),
                module_gap: Color32::from_rgb(0x0C, 0x0E, 0x15),
                text: Color32::from_rgb(0xD1, 0xD4, 0xDC),
                dim_text: Color32::from_rgb(0x78, 0x7B, 0x86),
                accent: ACCENT,
                accent_text: ACCENT_TEXT_DARK,
                up: UP,
                down: DOWN,
                warning: WARNING_DARK,
                on_accent: ON_ACCENT,
                input_bg: Color32::from_rgb(0x1E, 0x22, 0x2D),
                scrim: Color32::from_rgba_unmultiplied(0x0C, 0x0E, 0x15, 190),
                drag_preview_fill: Color32::from_rgba_unmultiplied(0x29, 0x62, 0xFF, 44),
                drag_overlay: Color32::from_rgba_unmultiplied(0x13, 0x17, 0x22, 140),
                chart_grid: Color32::from_rgb(0x1F, 0x23, 0x2E),
                crosshair_label_bg: Color32::from_rgb(0x36, 0x3A, 0x45),
                crosshair_label_text: ON_ACCENT,
                link_group_palette: LINK_GROUP_COLORS,
            },
            sizes: Self::default_sizes(),
            spacing: Self::default_spacing(),
            radius: Self::default_radius(),
            fonts: Self::default_fonts(),
        }
    }

    pub fn light() -> Self {
        Self {
            mode: ThemeMode::Light,
            colors: ThemeColors {
                background: Color32::from_rgb(0xFF, 0xFF, 0xFF),
                panel: Color32::from_rgb(0xFF, 0xFF, 0xFF),
                raised: Color32::from_rgb(0xF0, 0xF3, 0xFA),
                border: Color32::from_rgb(0xE0, 0xE3, 0xEB),
                module_gap: Color32::from_rgb(0xE0, 0xE3, 0xEB),
                text: Color32::from_rgb(0x13, 0x17, 0x22),
                dim_text: Color32::from_rgb(0x6A, 0x6D, 0x78),
                accent: ACCENT,
                accent_text: ACCENT,
                up: UP,
                down: DOWN,
                warning: WARNING_LIGHT,
                on_accent: ON_ACCENT,
                input_bg: Color32::from_rgb(0xF8, 0xF9, 0xFD),
                scrim: Color32::from_rgba_unmultiplied(0x13, 0x17, 0x22, 95),
                drag_preview_fill: Color32::from_rgba_unmultiplied(0x29, 0x62, 0xFF, 38),
                drag_overlay: Color32::from_rgba_unmultiplied(0xFF, 0xFF, 0xFF, 160),
                chart_grid: Color32::from_rgb(0xF0, 0xF2, 0xF5),
                crosshair_label_bg: Color32::from_rgb(0x13, 0x17, 0x22),
                crosshair_label_text: ON_ACCENT,
                link_group_palette: LINK_GROUP_COLORS,
            },
            sizes: Self::default_sizes(),
            spacing: Self::default_spacing(),
            radius: Self::default_radius(),
            fonts: Self::default_fonts(),
        }
    }

    fn default_sizes() -> ThemeSizes {
        ThemeSizes {
            top_bar_height: 38.0,
            module_header_height: 32.0,
            status_bar_height: 24.0,
            table_row_height: 26.0,
            border_width: 1.0,
            active_tab_indicator_height: 2.0,
            dot_radius: 4.0,
            status_dot_radius: 3.5,
            icon_button_size: 22.0,
            top_bar_button_height: 26.0,
            brand_symbol_height: 16.0,
            divider_height: 18.0,
            account_combo_width: 124.0,
            account_col_min_width: 160.0,
            account_col_max_width: 340.0,
            panic_slot_width: 92.0,
            clx_dialog_width: 420.0,
            clx_panel_width: 480.0,
            clx_icon_radius: 9.0,
            connect_card_width: 380.0,
            search_card_width: 460.0,
            search_list_height: 312.0,
            search_symbol_col_width: 110.0,
            search_desc_min_width: 20.0,
            selection_bar_width: 2.0,
            row_inset: 2.0,
            strip_height: 22.0,
            tag_height: 17.0,
            input_height: 28.0,
            min_tile_size: 220.0,
            tab_close_icon_size: 8.0,
            swatch_size: 18.0,
            swatch_dot_radius: 6.0,
        }
    }

    fn default_spacing() -> ThemeSpacing {
        ThemeSpacing {
            module_gap: 4.0,
            xs: 4.0,
            sm: 6.0,
            md: 8.0,
            lg: 12.0,
            xl: 16.0,
            tab_title_padding: 10.0,
            button_padding_x: 8.0,
            button_padding_y: 4.0,
        }
    }

    fn default_radius() -> ThemeRadius {
        ThemeRadius {
            sm: 2.0,
            md: 4.0,
            lg: 6.0,
        }
    }

    fn default_fonts() -> ThemeFonts {
        ThemeFonts {
            text_size: 13.0,
            small_size: 11.0,
            heading_size: 15.0,
        }
    }

    pub fn text_font(&self) -> FontId {
        FontId::new(self.fonts.text_size, FontFamily::Proportional)
    }

    pub fn small_font(&self) -> FontId {
        FontId::new(self.fonts.small_size, FontFamily::Proportional)
    }

    pub fn heading_font(&self) -> FontId {
        FontId::new(self.fonts.heading_size, FontFamily::Proportional)
    }

    pub fn tabular_font(&self) -> FontId {
        FontId::new(self.fonts.text_size, FontFamily::Monospace)
    }

    pub fn small_tabular_font(&self) -> FontId {
        FontId::new(self.fonts.small_size, FontFamily::Monospace)
    }

    pub fn corner_radius_md(&self) -> CornerRadius {
        CornerRadius::same(self.radius.md as u8)
    }

    pub fn corner_radius_lg(&self) -> CornerRadius {
        CornerRadius::same(self.radius.lg as u8)
    }

    pub fn border_stroke(&self) -> Stroke {
        Stroke::new(self.sizes.border_width, self.colors.border)
    }

    pub fn parse_hex_color(&self, hex: &str) -> Color32 {
        parse_hex_rgb(hex).unwrap_or(self.colors.accent)
    }

    pub fn apply_to_egui(&self, ctx: &egui::Context) {
        let egui_theme = match self.mode {
            ThemeMode::Dark => egui::Theme::Dark,
            ThemeMode::Light => egui::Theme::Light,
        };
        ctx.set_theme(egui_theme);

        let mut visuals = match self.mode {
            ThemeMode::Dark => Visuals::dark(),
            ThemeMode::Light => Visuals::light(),
        };

        let radius = self.corner_radius_md();
        let border = self.border_stroke();

        visuals.dark_mode = self.mode == ThemeMode::Dark;
        visuals.override_text_color = Some(self.colors.text);
        visuals.panel_fill = self.colors.panel;
        visuals.window_fill = self.colors.panel;
        visuals.extreme_bg_color = self.colors.input_bg;
        visuals.faint_bg_color = self.colors.raised;
        visuals.code_bg_color = self.colors.input_bg;
        visuals.warn_fg_color = self.colors.warning;
        visuals.error_fg_color = self.colors.down;
        visuals.hyperlink_color = self.colors.accent;
        visuals.window_shadow = Shadow::NONE;
        visuals.popup_shadow = Shadow::NONE;
        visuals.window_stroke = border;
        visuals.window_corner_radius = radius;
        visuals.menu_corner_radius = radius;
        visuals.button_frame = true;

        visuals.selection.bg_fill = self.colors.accent.gamma_multiply(0.25);
        visuals.selection.stroke = Stroke::new(self.sizes.border_width, self.colors.accent);

        visuals.widgets.noninteractive.bg_fill = self.colors.panel;
        visuals.widgets.noninteractive.weak_bg_fill = self.colors.panel;
        visuals.widgets.noninteractive.bg_stroke = border;
        visuals.widgets.noninteractive.fg_stroke =
            Stroke::new(self.sizes.border_width, self.colors.text);
        visuals.widgets.noninteractive.corner_radius = radius;
        visuals.widgets.noninteractive.expansion = 0.0;

        // Flat buttons: transparent until hovered.
        visuals.widgets.inactive.bg_fill = Color32::TRANSPARENT;
        visuals.widgets.inactive.weak_bg_fill = Color32::TRANSPARENT;
        visuals.widgets.inactive.bg_stroke = Stroke::NONE;
        visuals.widgets.inactive.fg_stroke = Stroke::new(self.sizes.border_width, self.colors.text);
        visuals.widgets.inactive.corner_radius = radius;
        visuals.widgets.inactive.expansion = 0.0;

        visuals.widgets.hovered.bg_fill = self.colors.raised;
        visuals.widgets.hovered.weak_bg_fill = self.colors.raised;
        visuals.widgets.hovered.bg_stroke = Stroke::NONE;
        visuals.widgets.hovered.fg_stroke = Stroke::new(self.sizes.border_width, self.colors.text);
        visuals.widgets.hovered.corner_radius = radius;
        visuals.widgets.hovered.expansion = 0.0;

        visuals.widgets.active.bg_fill = self.colors.raised;
        visuals.widgets.active.weak_bg_fill = self.colors.raised;
        visuals.widgets.active.bg_stroke = Stroke::new(self.sizes.border_width, self.colors.accent);
        visuals.widgets.active.fg_stroke = Stroke::new(self.sizes.border_width, self.colors.text);
        visuals.widgets.active.corner_radius = radius;
        visuals.widgets.active.expansion = 0.0;

        visuals.widgets.open.bg_fill = self.colors.raised;
        visuals.widgets.open.weak_bg_fill = self.colors.raised;
        visuals.widgets.open.bg_stroke = border;
        visuals.widgets.open.fg_stroke = Stroke::new(self.sizes.border_width, self.colors.text);
        visuals.widgets.open.corner_radius = radius;
        visuals.widgets.open.expansion = 0.0;

        ctx.all_styles_mut(|style| {
            style.visuals = visuals.clone();
            style.spacing.item_spacing = vec2(self.spacing.sm, self.spacing.sm);
            style.spacing.button_padding =
                vec2(self.spacing.button_padding_x, self.spacing.button_padding_y);
            style.spacing.interact_size = vec2(
                self.sizes.icon_button_size,
                self.sizes.top_bar_button_height,
            );
            style.spacing.window_margin = egui::Margin::same(self.spacing.md as i8);
            style.spacing.menu_margin = egui::Margin::same(self.spacing.xs as i8);
            style.spacing.combo_width = self.sizes.account_combo_width;

            style.text_styles.insert(TextStyle::Body, self.text_font());
            style
                .text_styles
                .insert(TextStyle::Button, self.text_font());
            style
                .text_styles
                .insert(TextStyle::Small, self.small_font());
            style
                .text_styles
                .insert(TextStyle::Monospace, self.tabular_font());
            style
                .text_styles
                .insert(TextStyle::Heading, self.heading_font());
        });
    }
}

pub fn parse_hex_rgb(hex: &str) -> Option<Color32> {
    let raw = hex.trim().strip_prefix('#')?;
    if raw.len() != 6 {
        return None;
    }
    let r = u8::from_str_radix(&raw[0..2], 16).ok()?;
    let g = u8::from_str_radix(&raw[2..4], 16).ok()?;
    let b = u8::from_str_radix(&raw[4..6], 16).ok()?;
    Some(Color32::from_rgb(r, g, b))
}
