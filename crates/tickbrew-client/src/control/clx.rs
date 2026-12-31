//! The panic close of agents (`docs/client-control.md` § Panic close), on the UI thread: the confirmation of an
//! `open`, what is checked before a `confirm` sends, and what closes an attempt by itself. The panic close itself is
//! the window's ([`crate::clx::Clx`]), changed through the same function a person's click goes through.

use std::{io, sync::Arc, time::Instant};

use serde_json::{Value, json};
use tickbrew_client_core::{
    Authority, PanicCloseOutcome,
    control::{
        ControlModule, ControlOperation, ControlRight, RecordEntry, RecordResult, required_rights,
        secret_random,
    },
};

use super::{
    channel::{Channel, Host, closing_result, grant},
    conn::{Conn, Owed, Refusal},
    ops::{ClxRequest, Request},
};
use crate::{
    clx::{Clx, ClxChange, Finished, Phase, Verdict, explanation, unknown_command_id},
    state::{Action, AppState, Author, ConnectionState},
};

/// 128 random bits of the operating system, written as 32 lowercase hex digits. It has no `Debug`, and it goes only
/// into the answer of the `open` it belongs to.
struct Confirmation(String);

impl Confirmation {
    fn new() -> io::Result<Self> {
        let bytes: [u8; 16] = secret_random()?;
        Ok(Self(format!("{:032x}", u128::from_be_bytes(bytes))))
    }

    /// In the same time whatever differs.
    fn matches(&self, text: &str) -> bool {
        let (own, other) = (self.0.as_bytes(), text.as_bytes());
        own.len() == other.len()
            && std::hint::black_box(own.iter().zip(other).fold(0, |all, (a, b)| all | (a ^ b))) == 0
    }
}

enum Stage {
    /// The `open` is not answered: the settings are being read.
    Reading { id: u64, owed: Owed },
    /// The confirmation is up and its value was given.
    Up {
        value: Confirmation,
        expires_ns: u64,
    },
}

/// The attempt of an agent that is not sent.
struct Opened {
    /// The connection that opened it, and the only one that confirms it.
    conn: Arc<Conn>,
    attempt: u64,
    /// The agent could confirm it when it opened it (`x` and `--control-clx`): losing `x` then closes it.
    could_confirm: bool,
    /// When it closes by itself.
    deadline: Instant,
    stage: Stage,
}

/// The `confirm` that was sent and waits for the outcome.
struct Sent {
    conn: Arc<Conn>,
    id: u64,
    attempt: u64,
    owed: Owed,
}

pub(super) struct AgentClose {
    /// `--control-clx`.
    pub allowed: bool,
    opened: Option<Opened>,
    sent: Option<Sent>,
}

impl AgentClose {
    pub(super) fn new(allowed: bool) -> Self {
        Self {
            allowed,
            opened: None,
            sent: None,
        }
    }

    /// When the confirmation of an agent that is up closes by itself.
    pub(super) fn closes_ns(&self, clx: &Clx) -> Option<u64> {
        let opened = self.opened.as_ref()?;
        match opened.stage {
            Stage::Up { expires_ns, .. } if clx.unsent() == Some(opened.attempt) => {
                Some(expires_ns)
            }
            _ => None,
        }
    }

    /// What `client:/clx` says.
    pub(super) fn state_of(&self, state: &AppState, clx: &Clx) -> Value {
        let (phase, target, authority) = match clx.phase() {
            Phase::Idle => ("idle", None, None),
            Phase::Reading(target) => ("reading", Some(target), None),
            Phase::Confirming { target, settings } => {
                ("confirming", Some(target), Some(settings.authority))
            }
            Phase::Running { target, .. } => ("running", Some(target), Some(clx.authority())),
        };
        let shown = clx.finished().map(|finished| finished.attempt);
        let results: Vec<Value> = clx
            .answers()
            .iter()
            .map(|finished| {
                let mut result = answer_of(finished, state);
                result["shown"] = (shown == Some(finished.attempt)).into();
                result
            })
            .collect();
        json!({
            "phase": phase,
            "account": target.map(|target| &target.account),
            "title": target.map(|target| &target.title),
            "author": target.map(|_| name_of(clx.author())),
            "closes_ns": self.closes_ns(clx),
            "authority": authority.map(scope_of),
            "control_clx": self.allowed,
            "results": results,
        })
    }
}

/// When the client ends: what was not answered is said in the record as far as it is known.
pub(super) fn at_the_end(close: &mut AgentClose) {
    if let Some(sent) = close.sent.take() {
        sent.owed.settle(RecordResult::Unknown);
    }
    if let Some(Opened {
        stage: Stage::Reading { owed, .. },
        ..
    }) = close.opened.take()
    {
        owed.settle(RecordResult::Unavailable);
    }
}

fn name_of(author: &Author) -> String {
    match author {
        Author::User => "user".to_owned(),
        Author::Agent(name) => format!("agent:{name}"),
    }
}

fn scope_of(authority: Authority) -> &'static str {
    match authority {
        Authority::Full => "full",
        Authority::Own => "own",
        Authority::Unspecified => "unspecified",
    }
}

/// One answer of a panic close, with what the result panel shows of it. `rows` is `null` when the Gateway's report
/// is not there.
fn answer_of(finished: &Finished, state: &AppState) -> Value {
    let Finished {
        target,
        outcome,
        author,
        authority,
        ..
    } = finished;
    let verdict = Verdict::of(outcome);
    let current = matches!(
        &state.connection,
        ConnectionState::Connected { server, user }
            if *server == target.server && *user == target.user
    );
    let report = match outcome {
        PanicCloseOutcome::Answered(report) => Some(report),
        _ => None,
    };
    let (code, cause) = match outcome {
        PanicCloseOutcome::NotSent { cause } | PanicCloseOutcome::Unknown { cause, .. } => {
            (None, Some(cause))
        }
        PanicCloseOutcome::Refused { code, message } => (Some(code), Some(message)),
        PanicCloseOutcome::Answered(_) => (None, None),
    };
    let rows = report.map(|report| {
        report
            .results
            .iter()
            .map(|row| {
                json!({
                    "account": row.account,
                    "target": row.target,
                    "target_id": row.target_id,
                    "symbol": row.symbol,
                    "outcome": row.outcome,
                    "reason": row.reason,
                    "child_command_id": row.child_command_id,
                    "order_command_id": row.order_command_id,
                })
            })
            .collect::<Vec<_>>()
    });
    let incomplete = report.map(|report| {
        report
            .incomplete_accounts
            .iter()
            .map(|account| json!({"account": account.account, "reason": account.reason}))
            .collect::<Vec<_>>()
    });
    json!({
        "account": target.account,
        "title": target.title,
        "author": name_of(author),
        "session": if current { "current" } else { "other" },
        "authority": scope_of(*authority),
        "verdict": match verdict {
            Verdict::NothingSent => "nothing_sent",
            Verdict::Refused => "refused",
            Verdict::Unknown => "unknown",
            Verdict::NotEverythingClosed => "not_everything_closed",
            Verdict::Done { .. } => "done",
        },
        "words": verdict.words(),
        "explanation": explanation(outcome),
        "code": code,
        "cause": cause,
        "reason": report.and_then(|report| report.reason.as_ref()),
        "complete": report.map(|report| report.complete),
        "left_external": match verdict {
            Verdict::Done { left_external } => Some(left_external),
            _ => None,
        },
        "command_id": unknown_command_id(outcome),
        "rows": rows,
        "incomplete_accounts": incomplete,
    })
}

/// What the record says of an outcome.
fn result_of(outcome: &PanicCloseOutcome) -> RecordResult {
    match Verdict::of(outcome) {
        Verdict::NothingSent => RecordResult::Unavailable,
        Verdict::Refused => match outcome {
            PanicCloseOutcome::Refused { code, .. } => match code.as_str() {
                "forbidden" => RecordResult::Forbidden,
                "engine_unavailable" | "settings_not_saved" => RecordResult::Unavailable,
                "invalid" => RecordResult::Invalid,
                _ => RecordResult::Conflict,
            },
            _ => RecordResult::Conflict,
        },
        Verdict::Unknown => RecordResult::Unknown,
        Verdict::NotEverythingClosed => RecordResult::Conflict,
        Verdict::Done { .. } => RecordResult::Ok,
    }
}

const fn conflict(message: &'static str) -> Refusal {
    Refusal::new(RecordResult::Conflict, message)
}

const NOT_YOURS: Refusal = conflict("there is no confirmation of this connection");
const LOST_RIGHT: &str = "the right to the panic close was lost";
const ENDED: Refusal = Refusal::new(RecordResult::Unavailable, "the connection ended");

impl Channel {
    pub(super) fn exec_clx(
        &mut self,
        conn: &Arc<Conn>,
        request: &Request,
        operation: ControlOperation,
        host: &mut dyn Host,
    ) -> bool {
        match request.clx(operation) {
            Some(ClxRequest::Open { account }) => self.open(conn, request, account, host),
            Some(ClxRequest::Confirm {
                account,
                confirmation,
            }) => self.confirm(conn, request, account, confirmation, host),
            Some(ClxRequest::Cancel) => self.simple(
                conn,
                request,
                operation,
                ClxChange::Cancel,
                conflict("there is no attempt of this agent to cancel"),
                host,
            ),
            Some(ClxRequest::Dismiss) => self.simple(
                conn,
                request,
                operation,
                ClxChange::Dismiss,
                conflict("the result shown is not of this agent"),
                host,
            ),
            None => {
                self.turn_down_clx(
                    conn,
                    request,
                    operation,
                    Refusal::new(
                        RecordResult::Invalid,
                        "the body does not have the fields of the operation",
                    ),
                );
                false
            }
        }
    }

    fn turn_down_clx(
        &self,
        conn: &Conn,
        request: &Request,
        operation: ControlOperation,
        refusal: Refusal,
    ) {
        self.shared.turn_down_with(
            conn,
            request,
            operation.into(),
            required_rights(operation),
            refusal,
        );
    }

    /// `cancel` and `dismiss`.
    fn simple(
        &mut self,
        conn: &Conn,
        request: &Request,
        operation: ControlOperation,
        change: ClxChange,
        refusal: Refusal,
        host: &mut dyn Host,
    ) -> bool {
        let author = Author::Agent(conn.agent.clone());
        if !host.clx().allows(change, &author) {
            self.turn_down_clx(conn, request, operation, refusal);
            return false;
        }
        let Some(owed) =
            self.shared
                .dispatch(conn, request, operation.into(), required_rights(operation))
        else {
            return false;
        };
        if let Err(lost) = self.still_allowed(conn, operation) {
            owed.settle(lost.result);
            conn.refuse(request.id, lost);
            return false;
        }
        if !host.apply(Action::Clx(change), &author) {
            owed.settle(refusal.result);
            conn.refuse(request.id, refusal);
            return false;
        }
        owed.settle(RecordResult::Ok);
        conn.answer(request.id, json!({}));
        true
    }

    /// Starts an attempt that ends in a confirmation; it is answered when that is up (see [`Self::follow_clx`]).
    fn open(
        &mut self,
        conn: &Arc<Conn>,
        request: &Request,
        account: &str,
        host: &mut dyn Host,
    ) -> bool {
        const OPERATION: ControlOperation = ControlOperation::ClxOpen;
        const BUSY: Refusal = conflict("the panic close is not idle");
        let author = Author::Agent(conn.agent.clone());
        let selected = matches!(host.state().connection, ConnectionState::Connected { .. })
            && host.state().selected_account.as_deref() == Some(account);
        let refusal = if conn.closed().is_some() {
            Some(ENDED)
        } else if !selected {
            Some(conflict(
                "the account is not the selected one of a connected session",
            ))
        } else if !host.clx().allows(ClxChange::Start, &author) {
            Some(BUSY)
        } else {
            None
        };
        if let Some(refusal) = refusal {
            self.turn_down_clx(conn, request, OPERATION, refusal);
            return false;
        }
        let Some(owed) =
            self.shared
                .dispatch(conn, request, OPERATION.into(), required_rights(OPERATION))
        else {
            return false;
        };
        let grant = match self.still_allowed(conn, OPERATION) {
            Ok(grant) => grant,
            Err(lost) => {
                owed.settle(lost.result);
                conn.refuse(request.id, lost);
                return false;
            }
        };
        if !host.apply(Action::Clx(ClxChange::Start), &author) {
            owed.settle(BUSY.result);
            conn.refuse(request.id, BUSY);
            return false;
        }
        let wait = self.shared.limits.clx_opening;
        self.close.opened = Some(Opened {
            conn: Arc::clone(conn),
            attempt: host.clx().attempt(),
            could_confirm: self.close.allowed
                && grant.has(ControlModule::Clx, ControlRight::Execute),
            deadline: Instant::now() + wait,
            stage: Stage::Reading {
                id: request.id,
                owed,
            },
        });
        self.wake_after(wait);
        true
    }

    /// Whether `conn` still has `right` on the panic close and is there. Settings that became invalid or missing
    /// are said as such, not as a right that was taken away; `lost` is for the latter.
    fn holds(&self, conn: &Conn, right: ControlRight, lost: Refusal) -> Result<(), Refusal> {
        let Some(grant) = grant(&self.settings, conn) else {
            return Err(Refusal::new(closing_result(&self.settings), LOST_RIGHT));
        };
        if !grant.has(ControlModule::Clx, right) {
            Err(lost)
        } else if conn.closed().is_some() {
            Err(ENDED)
        } else {
            Ok(())
        }
    }

    /// Whether `conn` may send with this confirmation now.
    fn confirmable(
        &self,
        conn: &Arc<Conn>,
        account: &str,
        confirmation: &str,
        host: &dyn Host,
    ) -> Result<(), Refusal> {
        let Some(Opened {
            conn: owner,
            attempt,
            deadline,
            stage: Stage::Up { value, .. },
            ..
        }) = &self.close.opened
        else {
            return Err(NOT_YOURS);
        };
        if !Arc::ptr_eq(owner, conn) {
            return Err(NOT_YOURS);
        }
        // Without `w` the confirmation closes, whatever `x` says.
        self.holds(conn, ControlRight::Write, conflict(LOST_RIGHT))?;
        if Instant::now() >= *deadline {
            return Err(conflict("the confirmation expired"));
        }
        if !value.matches(confirmation) {
            return Err(conflict("the confirmation is not the one of this attempt"));
        }
        match host.clx().phase() {
            Phase::Confirming { target, .. } if host.clx().attempt() == *attempt => {
                if target.account == account {
                    Ok(())
                } else {
                    Err(conflict("the confirmation is of another account"))
                }
            }
            _ => Err(NOT_YOURS),
        }
    }

    /// Whether the confirmation of `conn` is up.
    fn has_confirmation(&self, conn: &Arc<Conn>) -> bool {
        self.close.opened.as_ref().is_some_and(|opened| {
            Arc::ptr_eq(&opened.conn, conn) && matches!(opened.stage, Stage::Up { .. })
        })
    }

    /// A `confirm` refused for its right or for `--control-clx`, before [`Self::confirm`] saw it: the confirmation
    /// of its connection closes with it. A body that is not that of a `confirm`, another connection and what a
    /// person opened change nothing. Says whether it closed one.
    pub(super) fn close_on_refused_confirm(
        &mut self,
        conn: &Arc<Conn>,
        request: &Request,
        host: &mut dyn Host,
    ) -> bool {
        if request.clx(ControlOperation::ClxConfirm).is_none() || !self.has_confirmation(conn) {
            return false;
        }
        self.give_up(Refusal::FORBIDDEN, host);
        true
    }

    /// Sends the panic close of the confirmation of `conn`. Whatever it answers, that confirmation is used up.
    fn confirm(
        &mut self,
        conn: &Arc<Conn>,
        request: &Request,
        account: &str,
        confirmation: &str,
        host: &mut dyn Host,
    ) -> bool {
        const OPERATION: ControlOperation = ControlOperation::ClxConfirm;
        if !self.has_confirmation(conn) {
            self.turn_down_clx(conn, request, OPERATION, NOT_YOURS);
            return false;
        }
        if let Err(refusal) = self.confirmable(conn, account, confirmation, host) {
            self.turn_down_clx(conn, request, OPERATION, refusal);
            self.give_up(refusal, host);
            return true;
        }
        let Some(owed) =
            self.shared
                .dispatch(conn, request, OPERATION.into(), required_rights(OPERATION))
        else {
            self.give_up(NOT_YOURS, host);
            return true;
        };
        // Everything again, right before sending: the wait for the record may have been long.
        self.refresh();
        let checked = self
            .holds(conn, ControlRight::Execute, Refusal::FORBIDDEN)
            .and_then(|()| self.confirmable(conn, account, confirmation, host));
        if let Err(refusal) = checked {
            owed.settle(refusal.result);
            conn.refuse(request.id, refusal);
            self.give_up(refusal, host);
            return true;
        }
        self.close.opened = None;
        let attempt = host.clx().attempt();
        if !host.apply(
            Action::Clx(ClxChange::Confirm),
            &Author::Agent(conn.agent.clone()),
        ) {
            let refusal = conflict("the account or the session changed");
            owed.settle(refusal.result);
            conn.refuse(request.id, refusal);
            return true;
        }
        self.close.sent = Some(Sent {
            conn: Arc::clone(conn),
            id: request.id,
            attempt,
            owed,
        });
        true
    }

    /// Ends the attempt of the agent that is not sent; an `open` that waits is told why.
    fn give_up(&mut self, refusal: Refusal, host: &mut dyn Host) {
        let Some(opened) = self.close.opened.take() else {
            return;
        };
        if host.clx().unsent() == Some(opened.attempt) {
            host.apply(
                Action::Clx(ClxChange::Cancel),
                &Author::Agent(opened.conn.agent.clone()),
            );
        }
        if let Stage::Reading { id, owed } = opened.stage {
            owed.settle(refusal.result);
            opened.conn.refuse(id, refusal);
        }
    }

    /// What the frame owes the agents of the panic close: the outcome of what was sent, the answer of an `open`
    /// whose confirmation is up, and the end of an attempt that closes by itself. Says whether something changed.
    pub(super) fn follow_clx(&mut self, host: &mut dyn Host) -> bool {
        let mut changed = false;
        if let Some(finished) = self
            .close
            .sent
            .as_ref()
            .and_then(|sent| host.clx().answer_of(sent.attempt))
        {
            let answer = answer_of(finished, host.state());
            let result = result_of(&finished.outcome);
            if let Some(sent) = self.close.sent.take() {
                sent.owed.settle(result);
                sent.conn.answer(sent.id, answer);
                changed = true;
            }
        }
        if self.close.opened.is_none() {
            return changed;
        }
        self.refresh();
        let Some(opened) = &self.close.opened else {
            return changed;
        };
        let reading = matches!(opened.stage, Stage::Reading { .. });
        let lost = conflict(LOST_RIGHT);
        let held = self
            .holds(&opened.conn, ControlRight::Write, lost)
            .and_then(|()| {
                if opened.could_confirm {
                    self.holds(&opened.conn, ControlRight::Execute, lost)
                } else {
                    Ok(())
                }
            });
        let end = if host.clx().unsent() != Some(opened.attempt) {
            // A person took its place, or it was cancelled, or the account or the session changed.
            Some(conflict("the attempt ended before its confirmation was up"))
        } else if let Err(refusal) = held {
            Some(refusal)
        } else if Instant::now() < opened.deadline {
            None
        } else if reading {
            Some(Refusal::new(
                RecordResult::Unavailable,
                "the settings of the account did not answer in time",
            ))
        } else {
            Some(conflict("the confirmation expired"))
        };
        if let Some(refusal) = end {
            self.give_up(refusal, host);
            return true;
        }
        let Phase::Confirming { target, .. } = host.clx().phase() else {
            return changed;
        };
        if !reading {
            return changed;
        }
        let account = target.account.clone();
        let Ok(value) = Confirmation::new() else {
            let refusal = Refusal::new(RecordResult::Unavailable, "no confirmation could be made");
            self.give_up(refusal, host);
            return true;
        };
        let lifetime = self.shared.limits.clx_confirmation;
        let expires_ns = RecordEntry::now_ns()
            .saturating_add(u64::try_from(lifetime.as_nanos()).unwrap_or(u64::MAX));
        if let Some(mut opened) = self.close.opened.take() {
            let answer = json!({
                "confirmation": value.0,
                "account": account,
                "expires_ns": expires_ns,
            });
            opened.deadline = Instant::now() + lifetime;
            if let Stage::Reading { id, owed } =
                std::mem::replace(&mut opened.stage, Stage::Up { value, expires_ns })
            {
                owed.settle(RecordResult::Ok);
                opened.conn.answer(id, answer);
            }
            self.close.opened = Some(opened);
            self.wake_after(lifetime);
        }
        true
    }
}
