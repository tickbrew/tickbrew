//! TickBrew native desktop client library.

#[cfg(feature = "snapshots")]
use egui_kittest as _;

mod adapter;
pub mod app;
pub mod branding;
pub mod clx;
pub mod config;
pub mod control;
pub mod gateway;
pub mod layout;
pub mod rules;
pub mod state;
pub mod theme;
pub mod ui;
