//! What `client:/window` says.

use serde_json::{Value, json};

use crate::{rules::OrderFilter, state::AppState, theme::ThemeMode};

pub(super) fn state_of(state: &AppState) -> Value {
    json!({
        "focus": state.active_view_id,
        "active_tabs": state.active_tabs,
        "active_link_group": state.active_link_group,
        "theme": match state.theme_mode {
            ThemeMode::Dark => "dark",
            ThemeMode::Light => "light",
        },
        "interval": state.interval,
        "order_filter": match state.order_filter {
            OrderFilter::Working => "working",
            OrderFilter::All => "all",
        },
        "show_closed": state.show_closed_positions,
        "restart_notice": state.visible_restart_loss().is_some(),
        "symbol_search_open": state.symbol_search.is_some(),
        "connect_form_open": state.show_connect_form,
    })
}
