//! Fault switches for the cTrader session (cargo feature `fault-switches`, off by default; phase 1, task T6).
//!
//! They exist to observe, on the demo account, what the order emulator does when market data stops or the venue
//! link drops. A build without the feature contains none of this code and installs no signal handler. With the
//! feature the switches are armed only when the process environment has `TICKBREW_FAULT_SWITCHES=1`; otherwise the
//! session behaves exactly as a build without the feature (no signal handler is installed, so a `SIGUSR1` or
//! `SIGUSR2` keeps its default action).
//!
//! * `SIGUSR1` toggles a **data cut**. On: the session sends `ProtoOAUnsubscribeSpotsReq` for every symbol whose
//!   spots it holds, keeps the link and the account authorized, drops every spot of those symbols that still
//!   arrives and skips them when it re-subscribes after a reconnect. Off: it subscribes them again.
//! * `SIGUSR2` triggers a **link cut**: the socket is closed at once and the session takes its normal
//!   connection-lost path (requests in flight resolve as unknown and are never resent). The first reconnect
//!   attempt waits `TICKBREW_FAULT_LINK_DELAY_SECS` seconds (default 30; an unparsable value falls back to 30 and
//!   says so on stderr) before the normal handshake.
//!
//! Every switch event writes one stderr line: `tickbrew fault=<name> ts=<unix ns> symbols=<ids>`. The switches
//! write no order request and change none of the demo-only guards; they never fabricate a venue answer. Their
//! unsubscribe and subscribe requests bypass the request rate limiter (one request per toggle, operator driven).
//! A symbol subscribed while a cut is on is not part of that cut.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Notify;

use crate::framing::wrap;
use crate::pb::*;

type P = ProtoOaPayloadType;

/// Environment variable that arms the switches (`1`).
pub const ENV_ARM: &str = "TICKBREW_FAULT_SWITCHES";
/// Environment variable with the link-cut reconnect delay in seconds.
pub const ENV_LINK_DELAY: &str = "TICKBREW_FAULT_LINK_DELAY_SECS";
/// Link-cut reconnect delay when the variable is absent or unparsable.
pub const DEFAULT_LINK_DELAY: Duration = Duration::from_secs(30);

/// How the switches of one session are configured.
#[derive(Debug, Clone)]
pub struct FaultConfig {
    /// Triggers act only when armed.
    pub armed: bool,
    /// Wait before the first reconnect attempt after a link cut.
    pub link_delay: Duration,
    /// Install the `SIGUSR1`/`SIGUSR2` listener (only when armed).
    pub signals: bool,
}

impl FaultConfig {
    /// Not armed: identical to a build without the feature.
    pub fn disarmed() -> Self {
        Self {
            armed: false,
            link_delay: DEFAULT_LINK_DELAY,
            signals: false,
        }
    }

    /// Parses the two variable values; the second item is a warning to print when the delay was unparsable.
    pub fn parse(arm: Option<&str>, delay: Option<&str>) -> (Self, Option<String>) {
        let armed = arm == Some("1");
        let mut warning = None;
        let link_delay = match delay {
            None => DEFAULT_LINK_DELAY,
            Some(v) => match v.trim().parse::<u64>() {
                Ok(s)
                    if tokio::time::Instant::now()
                        .checked_add(Duration::from_secs(s))
                        .is_some() =>
                {
                    Duration::from_secs(s)
                }
                _ => {
                    warning = Some(format!(
                        "tickbrew fault: {ENV_LINK_DELAY} is not a supported whole number of seconds; using {}",
                        DEFAULT_LINK_DELAY.as_secs()
                    ));
                    DEFAULT_LINK_DELAY
                }
            },
        };
        (
            Self {
                armed,
                link_delay,
                signals: armed,
            },
            warning,
        )
    }

    /// Reads the process environment; an unparsable delay is reported on stderr.
    pub fn from_env() -> Self {
        let arm = std::env::var(ENV_ARM).ok();
        let delay = match std::env::var(ENV_LINK_DELAY) {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotUnicode(_)) => Some(String::new()),
            Err(std::env::VarError::NotPresent) => None,
        };
        let (cfg, warning) = Self::parse(arm.as_deref(), delay.as_deref());
        if cfg.armed
            && let Some(w) = warning
        {
            eprintln!("{w}");
        }
        cfg
    }
}

/// The one stderr line of a switch event.
fn log_line(fault: &str, ts_ns: u128, symbols: &[i64]) -> String {
    let list: Vec<String> = symbols.iter().map(i64::to_string).collect();
    format!(
        "tickbrew fault={fault} ts={ts_ns} symbols={}",
        list.join(",")
    )
}

fn now_ns() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos())
}

fn log(fault: &str, symbols: &[i64]) {
    eprintln!("{}", log_line(fault, now_ns(), symbols));
}

pub(crate) enum Event {
    DataToggle,
    LinkCut,
}

/// What a data toggle asks the connection to write.
pub(crate) enum Wire {
    Unsubscribe(Vec<i64>),
    Subscribe(Vec<i64>),
}

#[derive(Default)]
struct Inner {
    events: VecDeque<Event>,
    cut: BTreeSet<i64>,
    data_cut: bool,
    link_delay_due: bool,
}

/// The switches of one session. Obtained from `Session::fault_switches`; the triggers are what the signal listener
/// calls and what tests call directly.
pub struct Faults {
    cfg: FaultConfig,
    inner: Mutex<Inner>,
    notify: Notify,
    next_id: AtomicU64,
    account: i64,
}

impl Faults {
    pub(crate) fn new(cfg: FaultConfig, account: i64) -> Self {
        Self {
            cfg,
            account,
            inner: Mutex::new(Inner::default()),
            notify: Notify::new(),
            next_id: AtomicU64::new(1),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn push(&self, e: Event) {
        if !self.cfg.armed {
            return;
        }
        self.lock().events.push_back(e);
        self.notify.notify_one();
    }

    /// Toggles the data cut (what `SIGUSR1` does). Ignored when not armed.
    pub fn toggle_data(&self) {
        self.push(Event::DataToggle);
    }

    /// Cuts the link (what `SIGUSR2` does). Ignored when not armed.
    pub fn cut_link(&self) {
        self.push(Event::LinkCut);
    }

    pub(crate) async fn notified(&self) {
        // Several signals can share one notification. Check the queue even if the previous event ended a socket.
        loop {
            if !self.lock().events.is_empty() {
                return;
            }
            self.notify.notified().await;
        }
    }

    pub(crate) fn pop(&self) -> Option<Event> {
        self.lock().events.pop_front()
    }

    pub(crate) fn is_cut(&self, symbol: i64) -> bool {
        self.cfg.armed && self.lock().cut.contains(&symbol)
    }

    pub(crate) fn uncut(&self, ids: &[i64]) {
        if self.cfg.armed {
            let mut inner = self.lock();
            for id in ids {
                inner.cut.remove(id);
            }
        }
    }

    pub(crate) fn is_armed(&self) -> bool {
        self.cfg.armed
    }

    /// The symbols to re-subscribe: the active ones minus the cut ones.
    pub(crate) fn filter(&self, spots: &BTreeSet<i64>) -> BTreeSet<i64> {
        let inner = self.lock();
        spots.difference(&inner.cut).copied().collect()
    }

    /// Applies one data toggle to the record of active spots and says what to write when the socket is serving.
    pub(crate) fn toggle_data_now(&self, spots: &BTreeSet<i64>) -> Option<Wire> {
        let mut inner = self.lock();
        if inner.data_cut {
            inner.data_cut = false;
            let ids: Vec<i64> = std::mem::take(&mut inner.cut)
                .intersection(spots)
                .copied()
                .collect();
            drop(inner);
            log("data_cut_off", &ids);
            (!ids.is_empty()).then_some(Wire::Subscribe(ids))
        } else {
            inner.data_cut = true;
            inner.cut = spots.clone();
            let ids: Vec<i64> = spots.iter().copied().collect();
            drop(inner);
            log("data_cut_on", &ids);
            (!ids.is_empty()).then_some(Wire::Unsubscribe(ids))
        }
    }

    /// Records that the next reconnect waits the link delay and logs the event.
    pub(crate) fn link_cut_now(&self, spots: &BTreeSet<i64>) {
        self.lock().link_delay_due = true;
        let ids: Vec<i64> = spots.iter().copied().collect();
        log("link_cut", &ids);
    }

    /// A link cut while the socket is already down changes nothing.
    pub(crate) fn link_cut_ignored(&self) {
        log("link_cut_ignored_already_down", &[]);
    }

    /// The wait before the first reconnect attempt, once per link cut.
    pub(crate) fn take_link_delay(&self) -> Option<Duration> {
        let mut inner = self.lock();
        std::mem::take(&mut inner.link_delay_due).then_some(self.cfg.link_delay)
    }

    /// The subscription request a data toggle writes, with its correlation id.
    pub(crate) fn request(&self, wire: Wire) -> ProtoMessage {
        let id = format!("tb-fault-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        match wire {
            Wire::Unsubscribe(ids) => wrap(
                P::ProtoOaUnsubscribeSpotsReq as u32,
                &ProtoOaUnsubscribeSpotsReq {
                    ctid_trader_account_id: self.account,
                    symbol_id: ids,
                    ..Default::default()
                },
                Some(id),
            ),
            Wire::Subscribe(ids) => wrap(
                P::ProtoOaSubscribeSpotsReq as u32,
                &ProtoOaSubscribeSpotsReq {
                    ctid_trader_account_id: self.account,
                    symbol_id: ids,
                    subscribe_to_spot_timestamp: Some(true),
                    ..Default::default()
                },
                Some(id),
            ),
        }
    }
}

/// Signal handlers, registered before the session connects so a signal sent right after `connect` is not lost.
pub(crate) struct Listener {
    faults: std::sync::Arc<Faults>,
    usr1: tokio::signal::unix::Signal,
    usr2: tokio::signal::unix::Signal,
}

pub(crate) fn listen(
    faults: std::sync::Arc<Faults>,
) -> Result<Listener, crate::session::SessionError> {
    use tokio::signal::unix::{SignalKind, signal};
    let reg = |kind| {
        signal(kind).map_err(|e| {
            crate::session::SessionError::Refused(format!(
                "cannot install the fault signal handler: {e}"
            ))
        })
    };
    Ok(Listener {
        faults,
        usr1: reg(SignalKind::user_defined1())?,
        usr2: reg(SignalKind::user_defined2())?,
    })
}

impl Listener {
    /// Forwards `SIGUSR1`/`SIGUSR2` to the switches until the session closes.
    pub(crate) async fn run(
        mut self,
        mut state: tokio::sync::watch::Receiver<crate::session::ConnState>,
    ) {
        if *state.borrow() == crate::session::ConnState::Closed {
            return;
        }
        loop {
            tokio::select! {
                event = self.usr1.recv() => match event {
                    Some(()) => self.faults.toggle_data(),
                    None => return,
                },
                event = self.usr2.recv() => match event {
                    Some(()) => self.faults.cut_link(),
                    None => return,
                },
                changed = state.changed() => {
                    if changed.is_err() || *state.borrow() == crate::session::ConnState::Closed {
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn delay_configuration() {
        let (defaults, warning) = FaultConfig::parse(Some("1"), None);
        assert!(defaults.armed && defaults.signals);
        assert_eq!(defaults.link_delay, Duration::from_secs(30));
        assert!(warning.is_none());
        let (short, warning) = FaultConfig::parse(Some("1"), Some("1"));
        assert_eq!(short.link_delay, Duration::from_secs(1));
        assert!(warning.is_none());
        for value in ["invalid", "-1", "18446744073709551615"] {
            let (invalid, warning) = FaultConfig::parse(Some("1"), Some(value));
            assert_eq!(invalid.link_delay, DEFAULT_LINK_DELAY);
            assert!(warning.unwrap().contains(ENV_LINK_DELAY));
        }
        for arm in [None, Some("0"), Some("true")] {
            let (cfg, _) = FaultConfig::parse(arm, None);
            assert!(!cfg.armed && !cfg.signals);
        }
    }

    #[test]
    fn cut_restores_only_still_active_symbols_and_uses_spot_requests() {
        let (cfg, _) = FaultConfig::parse(Some("1"), None);
        let faults = Faults::new(cfg, 1);
        let mut spots = BTreeSet::from([1, 2]);
        let wire = faults.toggle_data_now(&spots).unwrap();
        let message = faults.request(wire);
        assert_eq!(message.payload_type, P::ProtoOaUnsubscribeSpotsReq as u32);
        let unsubscribe =
            ProtoOaUnsubscribeSpotsReq::decode(message.payload.as_deref().unwrap()).unwrap();
        assert_eq!(unsubscribe.ctid_trader_account_id, 1);
        assert_eq!(unsubscribe.symbol_id, [1, 2]);
        assert!(faults.is_cut(1) && faults.is_cut(2));
        assert!(faults.filter(&spots).is_empty());
        spots.remove(&2);
        spots.insert(3);
        assert_eq!(faults.filter(&spots), BTreeSet::from([3]));
        let wire = faults.toggle_data_now(&spots).unwrap();
        let message = faults.request(wire);
        assert_eq!(message.payload_type, P::ProtoOaSubscribeSpotsReq as u32);
        let subscribe =
            ProtoOaSubscribeSpotsReq::decode(message.payload.as_deref().unwrap()).unwrap();
        assert_eq!(subscribe.ctid_trader_account_id, 1);
        assert_eq!(subscribe.symbol_id, [1]);
        assert_eq!(subscribe.subscribe_to_spot_timestamp, Some(true));
        assert!(!faults.is_cut(1) && !faults.is_cut(2));
        assert_eq!(faults.filter(&spots), spots);
    }

    #[test]
    fn link_delay_is_used_once_and_disarmed_switches_have_no_events() {
        let (cfg, _) = FaultConfig::parse(Some("1"), Some("2"));
        let faults = Faults::new(cfg, 1);
        assert_eq!(faults.take_link_delay(), None);
        faults.link_cut_now(&BTreeSet::from([1]));
        assert_eq!(faults.take_link_delay(), Some(Duration::from_secs(2)));
        assert_eq!(faults.take_link_delay(), None);

        let faults = Faults::new(FaultConfig::disarmed(), 1);
        faults.toggle_data();
        faults.cut_link();
        assert!(faults.pop().is_none());
        assert_eq!(faults.take_link_delay(), None);
        assert!(!faults.is_cut(1));
    }

    #[tokio::test]
    async fn a_second_queued_event_remains_ready_after_the_first_is_handled() {
        let (cfg, _) = FaultConfig::parse(Some("1"), None);
        let faults = Faults::new(cfg, 1);
        faults.cut_link();
        faults.toggle_data();
        faults.notified().await;
        assert!(matches!(faults.pop(), Some(Event::LinkCut)));
        tokio::time::timeout(Duration::from_millis(20), faults.notified())
            .await
            .expect("the data toggle is still queued");
        assert!(matches!(faults.pop(), Some(Event::DataToggle)));
    }

    #[tokio::test]
    async fn signal_listener_forwards_real_signals() {
        use crate::session::ConnState;
        use std::process::Command;
        use std::sync::Arc;

        const CHILD: &str = "TICKBREW_TEST_LISTENER_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "fault::tests::signal_listener_forwards_real_signals",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }

        let (cfg, _) = FaultConfig::parse(Some("1"), None);
        let faults = Arc::new(Faults::new(cfg, 1));
        let listener = listen(faults.clone()).unwrap();
        let (state, receiver) = tokio::sync::watch::channel(ConnState::Connected);
        let task = tokio::spawn(listener.run(receiver));
        tokio::task::yield_now().await;
        for name in ["-USR1", "-USR2"] {
            assert!(
                Command::new("kill")
                    .arg(name)
                    .arg(std::process::id().to_string())
                    .status()
                    .unwrap()
                    .success()
            );
            tokio::time::timeout(Duration::from_secs(2), faults.notified())
                .await
                .unwrap_or_else(|_| panic!("no fault event received from {name}"));
            match name {
                "-USR1" => assert!(matches!(faults.pop(), Some(Event::DataToggle))),
                _ => assert!(matches!(faults.pop(), Some(Event::LinkCut))),
            }
        }
        state.send_replace(ConnState::Closed);
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }
}
