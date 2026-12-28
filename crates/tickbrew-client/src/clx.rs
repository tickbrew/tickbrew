//! The panic close of the window: which account it is for, what is on the way and what came back. The request runs
//! outside every feed, so nothing the window does to its feeds, its session or its account aborts it.

use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use tickbrew_client_core::{CloseVerdict, ClxSettings, PanicClose, PanicCloseOutcome};

use crate::{
    gateway::GatewayWorker,
    state::{AppState, ConnectionState},
};

/// How long the end of the application waits for the answer of a panic close that runs.
const EXIT_WAIT: Duration = Duration::from_secs(2);

/// The account a panic close is for, fixed at the click, with the session it was chosen in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    pub server: String,
    pub user: String,
    pub account: String,
    pub title: String,
    /// The connection of the Gateway worker it was chosen in: a reconnection is another one.
    pub session: u64,
}

impl Target {
    /// The connected account, if there is one.
    pub fn current(state: &AppState, gateway: Option<&GatewayWorker>) -> Option<Self> {
        let ConnectionState::Connected { server, user } = &state.connection else {
            return None;
        };
        let selected = state.selected_account.as_deref()?;
        let account = state.accounts.iter().find(|a| a.path == selected)?;
        Some(Self {
            server: server.clone(),
            user: user.clone(),
            account: account.path.clone(),
            title: account.title.clone(),
            session: gateway.map_or(0, GatewayWorker::generation),
        })
    }

    /// The same account of the same server for the same user, in whatever session.
    fn same_account(&self, other: &Self) -> bool {
        (&self.server, &self.user, &self.account) == (&other.server, &other.user, &other.account)
    }
}

/// Whether what became of a panic close is not known.
fn unknown(outcome: &PanicCloseOutcome) -> bool {
    match outcome {
        PanicCloseOutcome::Unknown { .. } => true,
        PanicCloseOutcome::Answered(report) => report.verdict() == CloseVerdict::Unknown,
        PanicCloseOutcome::NotSent { .. } | PanicCloseOutcome::Refused { .. } => false,
    }
}

#[derive(Debug, Default)]
pub enum Phase {
    #[default]
    Idle,
    /// Reading the account's settings, to know whether to ask.
    Reading(Target),
    Confirming {
        target: Target,
        settings: ClxSettings,
    },
    Running {
        target: Target,
        started: Instant,
    },
}

/// The answer to one panic close.
#[derive(Debug, Clone)]
pub struct Finished {
    pub target: Target,
    pub outcome: PanicCloseOutcome,
}

enum Reply {
    Settings(u64, ClxSettings),
    Done(u64, PanicCloseOutcome),
}

pub struct Clx {
    phase: Phase,
    /// The answers not yet dismissed, the newest last. See [`Clx::keep`].
    finished: Vec<Finished>,
    /// The window was asked to close while a panic close runs, and the user has not answered.
    asking_close: bool,
    close_allowed: bool,
    /// Tells the reply that is awaited from one that was given up.
    attempt: u64,
    tx: mpsc::Sender<Reply>,
    rx: mpsc::Receiver<Reply>,
}

impl Default for Clx {
    fn default() -> Self {
        let (tx, rx) = mpsc::channel();
        Self {
            phase: Phase::Idle,
            finished: Vec::new(),
            asking_close: false,
            close_allowed: false,
            attempt: 0,
            tx,
            rx,
        }
    }
}

impl Clx {
    pub fn phase(&self) -> &Phase {
        &self.phase
    }

    /// The answer to show: the newest one, and none while a panic close runs, so that an older answer is never read
    /// as the one that is awaited.
    pub fn finished(&self) -> Option<&Finished> {
        self.finished
            .last()
            .filter(|_| !matches!(self.phase, Phase::Running { .. }))
    }

    pub fn asking_close(&self) -> bool {
        self.asking_close
    }

    /// Shows `outcome` as an answer, for images of the panel.
    pub fn show_result(&mut self, target: Target, outcome: PanicCloseOutcome) {
        self.keep(target, outcome);
    }

    /// Keeps an answer. It replaces the earlier ones of its account, on that server and for that user, but an unknown
    /// one stays unless the new one is the Gateway's own answer.
    fn keep(&mut self, target: Target, outcome: PanicCloseOutcome) {
        let answered = matches!(outcome, PanicCloseOutcome::Answered(_));
        self.finished.retain(|earlier| {
            !earlier.target.same_account(&target) || (!answered && unknown(&earlier.outcome))
        });
        self.finished.push(Finished { target, outcome });
    }

    pub fn dismiss(&mut self) {
        self.finished.pop();
    }

    /// The click on the button: reads the settings of the connected account. Ignored unless idle.
    pub fn start(&mut self, state: &AppState, gateway: Option<&GatewayWorker>) {
        let (Phase::Idle, Some(target)) = (&self.phase, Target::current(state, gateway)) else {
            return;
        };
        self.attempt += 1;
        let (attempt, tx, account) = (self.attempt, self.tx.clone(), target.account.clone());
        self.phase = Phase::Reading(target);
        let reading = gateway.is_some_and(|gateway| {
            gateway.detached(move |client| async move {
                let settings = client.clx_settings(&account).await;
                let _ = tx.send(Reply::Settings(attempt, settings));
            })
        });
        if !reading {
            let _ = self
                .tx
                .send(Reply::Settings(attempt, ClxSettings::default()));
        }
    }

    pub fn cancel(&mut self) {
        if matches!(self.phase, Phase::Confirming { .. }) {
            self.phase = Phase::Idle;
        }
    }

    /// The confirmation: sends, if the account it names is still the connected one.
    pub fn confirm(&mut self, state: &AppState, gateway: Option<&GatewayWorker>) {
        match std::mem::take(&mut self.phase) {
            Phase::Confirming { target, .. }
                if Target::current(state, gateway).as_ref() == Some(&target) =>
            {
                self.send(target, gateway);
            }
            Phase::Confirming { .. } => {}
            other => self.phase = other,
        }
    }

    fn send(&mut self, target: Target, gateway: Option<&GatewayWorker>) {
        self.attempt += 1;
        let (attempt, tx) = (self.attempt, self.tx.clone());
        let not_sent = |cause: String| PanicCloseOutcome::NotSent { cause };
        let outcome = match PanicClose::new(&target.account) {
            Err(e) => not_sent(e.to_string()),
            Ok(request) => {
                let sending = gateway.is_some_and(|gateway| {
                    gateway.detached(move |client| async move {
                        let outcome = client.panic_close(request).await;
                        let _ = tx.send(Reply::Done(attempt, outcome));
                    })
                });
                if sending {
                    self.phase = Phase::Running {
                        target,
                        started: Instant::now(),
                    };
                    return;
                }
                not_sent("not connected to a Gateway".to_owned())
            }
        };
        self.phase = Phase::Idle;
        self.keep(target, outcome);
    }

    /// Takes the replies that arrived, and gives up a confirmation whose account or session is not the current one.
    pub fn poll(&mut self, state: &AppState, gateway: Option<&GatewayWorker>) {
        while let Ok(reply) = self.rx.try_recv() {
            match (reply, std::mem::take(&mut self.phase)) {
                (Reply::Settings(attempt, settings), Phase::Reading(target))
                    if attempt == self.attempt
                        && Target::current(state, gateway).as_ref() == Some(&target) =>
                {
                    if settings.confirm {
                        self.phase = Phase::Confirming { target, settings };
                    } else {
                        self.send(target, gateway);
                    }
                }
                (Reply::Done(attempt, outcome), Phase::Running { target, .. })
                    if attempt == self.attempt =>
                {
                    self.keep(target, outcome);
                    self.asking_close = false;
                }
                (_, phase) => self.phase = phase,
            }
        }
        if let Phase::Reading(target) | Phase::Confirming { target, .. } = &self.phase
            && Target::current(state, gateway).as_ref() != Some(target)
        {
            self.phase = Phase::Idle;
        }
    }

    /// Before the application ends: while a panic close runs, waits for its answer, at most [`EXIT_WAIT`], so that a
    /// request on its way is written before the runtime that sends it is dropped.
    pub fn wait_before_exit(&mut self) {
        if !matches!(self.phase, Phase::Running { .. }) {
            return;
        }
        let deadline = Instant::now() + EXIT_WAIT;
        while let Ok(reply) = self
            .rx
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            if matches!(reply, Reply::Done(attempt, _) if attempt == self.attempt) {
                return;
            }
        }
    }

    /// Holds back a close of the window while a panic close runs, and asks.
    pub fn guard_close(&mut self, ctx: &egui::Context) {
        if ctx.input(|i| i.viewport().close_requested())
            && matches!(self.phase, Phase::Running { .. })
            && !self.close_allowed
        {
            ctx.send_viewport_cmd(egui::ViewportCommand::CancelClose);
            self.asking_close = true;
        }
    }

    pub fn keep_open(&mut self) {
        self.asking_close = false;
    }

    pub fn close_anyway(&mut self, ctx: &egui::Context) {
        self.asking_close = false;
        self.close_allowed = true;
        ctx.send_viewport_cmd(egui::ViewportCommand::Close);
    }
}
