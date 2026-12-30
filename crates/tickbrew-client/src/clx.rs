//! The panic close of the window: which account it is for, who opened it, what is on the way and what came back. The
//! request runs outside every feed, so nothing the window does to its feeds, its session or its account aborts it.
//! A person and an agent change it through one function, [`Clx::change`] (`docs/client-control.md` § Panic close).

use std::{
    sync::mpsc,
    time::{Duration, Instant},
};

use tickbrew_client_core::{Authority, CloseVerdict, ClxSettings, PanicClose, PanicCloseOutcome};

use crate::{
    gateway::GatewayWorker,
    state::{AppState, Author, ConnectionState},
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

/// What became of a panic close, in one word.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    NothingSent,
    Refused,
    Unknown,
    NotEverythingClosed,
    /// `left_external` items opened outside TickBrew were left open on purpose.
    Done {
        left_external: usize,
    },
}

impl Verdict {
    pub fn of(outcome: &PanicCloseOutcome) -> Self {
        match outcome {
            PanicCloseOutcome::NotSent { .. } => Self::NothingSent,
            PanicCloseOutcome::Refused { .. } => Self::Refused,
            PanicCloseOutcome::Unknown { .. } => Self::Unknown,
            PanicCloseOutcome::Answered(report) => match report.verdict() {
                CloseVerdict::Unknown => Self::Unknown,
                CloseVerdict::NotEverythingClosed => Self::NotEverythingClosed,
                CloseVerdict::Done { left_external } => Self::Done { left_external },
            },
        }
    }

    /// As the result panel says it.
    pub fn words(self) -> &'static str {
        match self {
            Self::NothingSent => "Nothing was sent",
            Self::Refused => "Refused",
            Self::Unknown => "Outcome unknown",
            Self::NotEverythingClosed => "Not everything closed",
            Self::Done { .. } => "Done",
        }
    }
}

/// The line that explains the verdict, as the result panel says it.
pub fn explanation(outcome: &PanicCloseOutcome) -> String {
    const CHECK: &str = "What happened is not known and nothing was resent. Check the positions and orders of this account.";
    match outcome {
        PanicCloseOutcome::NotSent { cause } => {
            format!("Nothing was done on the account: {cause}")
        }
        PanicCloseOutcome::Refused { code, message } => {
            format!("Nothing was done. The Gateway answered {code}: {message}")
        }
        PanicCloseOutcome::Unknown { cause, .. } => format!("{CHECK}\nCause: {cause}"),
        PanicCloseOutcome::Answered(report) => match report.verdict() {
            CloseVerdict::Unknown => CHECK.to_owned(),
            CloseVerdict::NotEverythingClosed => {
                "Some orders or positions are still open. Check the positions and orders of this account."
                    .to_owned()
            }
            CloseVerdict::Done { left_external } => match left_external {
                _ if report.results.is_empty() => "There was nothing to close.".to_owned(),
                0 => "The Gateway reports nothing left to close.".to_owned(),
                1 => "1 item opened outside TickBrew was left open.".to_owned(),
                n => format!("{n} items opened outside TickBrew were left open."),
            },
        },
    }
}

/// The id of the command, shown when what became of it is not known.
pub fn unknown_command_id(outcome: &PanicCloseOutcome) -> Option<&str> {
    match outcome {
        PanicCloseOutcome::Unknown { command_id, .. } => Some(command_id),
        PanicCloseOutcome::Answered(report) if report.verdict() == CloseVerdict::Unknown => {
            Some(&report.command_id)
        }
        _ => None,
    }
}

/// A change of the panic close, asked by a person or by an agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClxChange {
    /// A click on the button, or the `open` of an agent.
    Start,
    Cancel,
    Confirm,
    Dismiss,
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
    /// Who opened the attempt.
    pub author: Author,
    /// What the panic close was allowed to touch, as the settings read for it said.
    pub authority: Authority,
    /// Which attempt it answers; 0 for one that was only shown.
    pub attempt: u64,
}

enum Reply {
    Settings(u64, ClxSettings),
    Done(u64, PanicCloseOutcome),
}

pub struct Clx {
    phase: Phase,
    /// Who opened the attempt under way, and what its settings let it touch.
    author: Author,
    authority: Authority,
    /// The answers not yet dismissed, the newest last. See [`Clx::keep`].
    finished: Vec<Finished>,
    /// The window was asked to close while a panic close runs, and the user has not answered.
    asking_close: bool,
    close_allowed: bool,
    /// Tells the reply that is awaited from one that was given up: one number for each attempt.
    attempt: u64,
    /// Counts the changes of the phase and of the answers.
    revision: u64,
    tx: mpsc::Sender<Reply>,
    rx: mpsc::Receiver<Reply>,
}

impl Default for Clx {
    fn default() -> Self {
        let (tx, rx) = mpsc::channel();
        Self {
            phase: Phase::Idle,
            author: Author::User,
            authority: Authority::Unspecified,
            finished: Vec::new(),
            asking_close: false,
            close_allowed: false,
            attempt: 0,
            revision: 0,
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

    /// Who opened the attempt under way.
    pub fn author(&self) -> &Author {
        &self.author
    }

    pub fn authority(&self) -> Authority {
        self.authority
    }

    pub fn attempt(&self) -> u64 {
        self.attempt
    }

    /// The attempt that is not sent yet, if there is one.
    pub fn unsent(&self) -> Option<u64> {
        matches!(self.phase, Phase::Reading(_) | Phase::Confirming { .. }).then_some(self.attempt)
    }

    /// Whether an agent's attempt is under way that a person's click replaces.
    pub fn replaceable(&self) -> bool {
        self.unsent().is_some() && self.author != Author::User
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Every answer that is kept, the one shown last.
    pub fn answers(&self) -> &[Finished] {
        &self.finished
    }

    pub fn answer_of(&self, attempt: u64) -> Option<&Finished> {
        self.finished
            .iter()
            .find(|finished| finished.attempt == attempt)
    }

    /// Shows `outcome` as an answer, for images of the panel.
    pub fn show_result(&mut self, target: Target, outcome: PanicCloseOutcome) {
        self.keep(Finished {
            target,
            outcome,
            author: Author::User,
            authority: Authority::Unspecified,
            attempt: 0,
        });
    }

    /// Keeps an answer. It replaces the earlier ones of its account, on that server and for that user, but an unknown
    /// one stays unless the new one is the Gateway's own answer.
    fn keep(&mut self, new: Finished) {
        let answered = matches!(new.outcome, PanicCloseOutcome::Answered(_));
        self.finished.retain(|earlier| {
            !earlier.target.same_account(&new.target)
                || (!answered && Verdict::of(&earlier.outcome) == Verdict::Unknown)
        });
        self.finished.push(new);
        self.revision += 1;
    }

    /// Keeps the answer of the attempt under way.
    fn finish(&mut self, target: Target, outcome: PanicCloseOutcome) {
        self.keep(Finished {
            target,
            outcome,
            author: self.author.clone(),
            authority: self.authority,
            attempt: self.attempt,
        });
    }

    /// Whether `author` may make `change` now. A person decides about any attempt, an agent about its own only; and
    /// a person who starts one takes the place of an agent's that is not sent.
    pub fn allows(&self, change: ClxChange, author: &Author) -> bool {
        let person = *author == Author::User;
        let own = self.author == *author;
        match (change, &self.phase) {
            (ClxChange::Start, Phase::Idle) => true,
            (ClxChange::Start, _) => person && self.replaceable(),
            (ClxChange::Cancel, Phase::Confirming { .. }) => person || own,
            // A person has nothing to cancel with while the settings are read.
            (ClxChange::Cancel, Phase::Reading(_)) => !person && own,
            (ClxChange::Confirm, Phase::Confirming { .. }) => person || own,
            (ClxChange::Dismiss, _) => self
                .finished()
                .is_some_and(|shown| person || shown.author == *author),
            _ => false,
        }
    }

    /// The one function through which the panic close changes. Says whether the change was made.
    pub fn change(
        &mut self,
        change: ClxChange,
        author: &Author,
        state: &AppState,
        gateway: Option<&GatewayWorker>,
    ) -> bool {
        if !self.allows(change, author) {
            return false;
        }
        self.revision += 1;
        match change {
            ClxChange::Start => self.start(author, state, gateway),
            ClxChange::Cancel => {
                self.phase = Phase::Idle;
                true
            }
            ClxChange::Confirm => self.confirm(state, gateway),
            ClxChange::Dismiss => {
                self.finished.pop();
                true
            }
        }
    }

    /// Reads the settings of the connected account, if there is one.
    fn start(
        &mut self,
        author: &Author,
        state: &AppState,
        gateway: Option<&GatewayWorker>,
    ) -> bool {
        let Some(target) = Target::current(state, gateway) else {
            return false;
        };
        self.attempt += 1;
        self.author = author.clone();
        self.authority = Authority::Unspecified;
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
        true
    }

    /// The confirmation: sends, if the account it names is still the connected one.
    fn confirm(&mut self, state: &AppState, gateway: Option<&GatewayWorker>) -> bool {
        match std::mem::take(&mut self.phase) {
            Phase::Confirming { target, .. }
                if Target::current(state, gateway).as_ref() == Some(&target) =>
            {
                self.send(target, gateway);
                true
            }
            _ => false,
        }
    }

    fn send(&mut self, target: Target, gateway: Option<&GatewayWorker>) {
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
        self.finish(target, outcome);
    }

    /// Takes the replies that arrived, and gives up a confirmation whose account or session is not the current one.
    pub fn poll(&mut self, state: &AppState, gateway: Option<&GatewayWorker>) {
        while let Ok(reply) = self.rx.try_recv() {
            match (reply, std::mem::take(&mut self.phase)) {
                (Reply::Settings(attempt, settings), Phase::Reading(target))
                    if attempt == self.attempt
                        && Target::current(state, gateway).as_ref() == Some(&target) =>
                {
                    self.authority = settings.authority;
                    self.revision += 1;
                    // Only a person's click ever sends without a confirmation, and not after an agent chose the
                    // account.
                    if settings.confirm
                        || self.author != Author::User
                        || state.agent_selected_account()
                    {
                        self.phase = Phase::Confirming { target, settings };
                    } else {
                        self.send(target, gateway);
                    }
                }
                (Reply::Done(attempt, outcome), Phase::Running { target, .. })
                    if attempt == self.attempt =>
                {
                    self.finish(target, outcome);
                    self.asking_close = false;
                }
                (_, phase) => self.phase = phase,
            }
        }
        if let Phase::Reading(target) | Phase::Confirming { target, .. } = &self.phase
            && Target::current(state, gateway).as_ref() != Some(target)
        {
            self.phase = Phase::Idle;
            self.revision += 1;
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
