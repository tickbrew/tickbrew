//! The control channel of a running client (`docs/client-control.md`): a local socket on which agents read and drive
//! it through named operations, with the rights the user gave each of them.
//!
//! The socket runs on a runtime of its own (`server`). Requests enter one queue (`conn`), which the UI thread empties
//! in `eframe::App::logic` (`channel`): it checks the rights right before it applies each one, through the same
//! function the window uses. The operations served are in `ops`.

use std::{ffi::OsString, path::PathBuf, time::Duration};

use tickbrew_client_core::control::{default_record_path, default_settings_path};

#[cfg(unix)]
mod channel;
#[cfg(unix)]
mod clx;
#[cfg(unix)]
mod conn;
#[cfg(unix)]
mod ops;
#[cfg(unix)]
mod record;
#[cfg(unix)]
mod screen;
#[cfg(unix)]
mod server;
#[cfg(unix)]
mod session;
#[cfg(unix)]
mod views;
#[cfg(unix)]
mod window;
#[cfg(unix)]
mod workspace;

#[cfg(unix)]
pub(crate) use channel::{Channel, Host};

/// The limits of the channel that a test may shorten.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlLimits {
    /// For the first line of a connection.
    pub hello: Duration,
    /// For the UI thread to take a request, after which it is withdrawn and never applied.
    pub request: Duration,
    /// For the `dispatched` line of an `exec` to be written, after which it is refused.
    pub record: Duration,
    /// Events of one watch that may wait for a reader before the watch ends with `lagged`.
    pub watch_backlog: usize,
    /// Requests the UI thread takes in one frame; what is left asks for another one.
    pub frame_requests: usize,
    /// Time after which the UI thread takes no more requests in this frame. It always takes one.
    pub frame_time: Duration,
    /// For the settings of an agent's `open` to be read, after which the attempt is given up.
    pub clx_opening: Duration,
    /// How long the confirmation of an agent stays, counted from when it is up.
    pub clx_confirmation: Duration,
    /// For a picture of the window to come, after which the request of it is withdrawn.
    pub frame: Duration,
}

impl Default for ControlLimits {
    fn default() -> Self {
        Self {
            hello: Duration::from_secs(5),
            request: Duration::from_secs(5),
            record: Duration::from_secs(1),
            watch_backlog: 256,
            frame_requests: 16,
            frame_time: Duration::from_millis(20),
            clx_opening: Duration::from_secs(30),
            clx_confirmation: Duration::from_secs(30),
            frame: Duration::from_secs(5),
        }
    }
}

/// Where the channel lives. The values come from the environment, passed in so that nothing here reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlOptions {
    /// `XDG_RUNTIME_DIR`, without which there is no socket.
    pub runtime_dir: Option<PathBuf>,
    /// `control.json`; `None` when no directory for it can be told.
    pub settings_path: Option<PathBuf>,
    /// `control.jsonl`; `None` when no directory for it can be told.
    pub record_path: Option<PathBuf>,
    /// `--control-clx`.
    pub clx: bool,
    pub limits: ControlLimits,
}

impl ControlOptions {
    pub fn from_env(env: impl Fn(&str) -> Option<OsString>, clx: bool) -> Self {
        let home = env("HOME");
        Self {
            runtime_dir: env("XDG_RUNTIME_DIR")
                .map(PathBuf::from)
                .filter(|dir| dir.is_absolute()),
            settings_path: default_settings_path(
                env("XDG_CONFIG_HOME").as_deref(),
                home.as_deref(),
            )
            .ok(),
            record_path: default_record_path(env("XDG_STATE_HOME").as_deref(), home.as_deref())
                .ok(),
            clx,
            limits: ControlLimits::default(),
        }
    }
}

/// What the window shows about the channel while the client was started with `--control`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlMark {
    /// The socket is open and the settings are valid.
    Open { agents: usize },
    /// The socket is open and every request is refused, for the cause given.
    Refusing { cause: String },
    /// There is no channel, for the cause given.
    Unavailable { cause: String },
}

/// On other systems there is no channel: `--control` says so.
#[cfg(not(unix))]
mod unsupported {
    use std::{path::Path, sync::Arc};

    use super::{ControlMark, ControlOptions};
    use crate::{
        clx::{Clx, Phase},
        state::{Action, AppState, Author},
        ui::chart::Charts,
    };

    pub(crate) trait Host {
        fn state(&self) -> &AppState;
        fn charts(&self) -> &Charts;
        fn clx(&self) -> &Clx;
        fn panic_close_idle(&self) -> bool {
            matches!(self.clx().phase(), Phase::Idle)
        }
        fn user_dragging_or_resizing(&self) -> bool;
        fn person_acts(&self) -> bool {
            false
        }
        fn context(&self) -> Option<&egui::Context> {
            None
        }
        fn window_reported_hidden(&self) -> bool {
            false
        }
        fn window_undrawn(&self) -> bool {
            false
        }
        fn apply(&mut self, action: Action, author: &Author) -> bool;
    }

    pub(crate) enum Channel {}

    impl Channel {
        pub(crate) fn start(
            _options: ControlOptions,
            _wake: Arc<dyn Fn() + Send + Sync>,
        ) -> Result<Self, String> {
            Err("the control channel is not supported on this system".to_owned())
        }

        pub(crate) fn drawn(&mut self, _ctx: &egui::Context, _connect_form: bool) {
            match *self {}
        }

        pub(crate) fn serve(&mut self, _host: &mut dyn Host) -> bool {
            match *self {}
        }

        pub(crate) fn flush(&self, _limit: std::time::Duration) -> bool {
            match *self {}
        }

        pub(crate) fn publish(&mut self, _state: &AppState, _charts: &Charts, _clx: &Clx) {
            match *self {}
        }

        pub(crate) fn mark(&self) -> ControlMark {
            match *self {}
        }

        pub(crate) fn has_watches(&self) -> bool {
            match *self {}
        }

        pub(crate) fn queued(&self) -> usize {
            match *self {}
        }

        pub(crate) fn socket_path(&self) -> &Path {
            match *self {}
        }

        pub(crate) fn clx_allowed(&self) -> bool {
            match *self {}
        }
    }
}

#[cfg(not(unix))]
pub(crate) use unsupported::{Channel, Host};
