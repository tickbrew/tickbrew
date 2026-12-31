//! What the socket runtime and the UI thread share: the queue of requests, the connections, and what waits to be sent
//! on each of them. Nothing here blocks on a reader, and everything here is bounded.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Instant,
};

use serde_json::{Value, json};
use tickbrew_client_core::control::{
    AgentName, AgentTokenDigest, ControlSettingsFile, RecordEntry, RecordOperation, RecordPath,
    RecordResult, RequiredRight,
};
use tokio::sync::Notify;

use super::{
    ControlLimits,
    ops::Request,
    record::{Outcome, Recorder},
};

pub(super) const MAX_CONNECTIONS: usize = 8;
/// Of each connection.
pub(super) const MAX_PENDING: usize = 16;
pub(super) const MAX_WATCHES: usize = 16;
/// Past this much waiting to be sent, no more lines of the agent are read, and a watch with something waiting lags.
const MAX_QUEUED_BYTES: usize = 1024 * 1024;
const MAX_QUEUED_LINES: usize = 64;

pub(super) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The words of a refusal: the code on the wire and in the record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Refusal {
    pub result: RecordResult,
    pub message: &'static str,
}

impl Refusal {
    pub(super) const FORBIDDEN: Self = Self::new(RecordResult::Forbidden, "forbidden");

    pub(super) const fn new(result: RecordResult, message: &'static str) -> Self {
        Self { result, message }
    }

    fn code(self) -> &'static str {
        match self.result {
            RecordResult::Forbidden => "forbidden",
            RecordResult::Conflict => "conflict",
            RecordResult::Invalid => "invalid",
            RecordResult::Unsupported => "unsupported",
            RecordResult::RateLimited => "rate_limited",
            _ => "unavailable",
        }
    }

    pub(super) fn line(self, id: Option<u64>) -> String {
        json!({"id": id, "error": {"code": self.code(), "message": self.message}}).to_string()
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    /// The one answer of a request.
    Answer(u64),
    /// An event of a watch; the first one answers its request.
    Event(u64),
    /// The last line of a watch, after which its id is free.
    Ended(u64),
    /// A picture of the window: it may be far longer than the other lines, and one waits at most.
    Screen(u64),
    /// Belongs to no request that is waited for.
    Other,
}

struct Line {
    text: String,
    kind: Kind,
}

#[derive(Default)]
struct Outbox {
    lines: VecDeque<Line>,
    bytes: usize,
    /// Requests whose answer has not been taken by the writer.
    pending: HashSet<u64>,
    /// Watches that are open or asked for, or whose last line waits to be sent.
    watches: HashMap<u64, Watched>,
    /// The request of a picture of the window that is waited for or not written yet.
    screen: Option<u64>,
    /// The request whose picture is being written; its id is free again for other requests.
    writing_screen: Option<u64>,
    /// Why the connection was closed: nothing more is taken in, queued, applied or sent on it.
    closed: Option<RecordResult>,
}

#[derive(Default)]
struct Watched {
    /// Events that wait to be sent.
    waiting: usize,
    /// Only its last line is left.
    ended: bool,
}

impl Outbox {
    fn push(&mut self, text: String, kind: Kind) {
        if self.closed.is_some() {
            return;
        }
        // A picture does not count against what else may wait: it is bounded to one by itself.
        if !matches!(kind, Kind::Screen(_)) {
            self.bytes += text.len();
        }
        self.lines.push_back(Line { text, kind });
    }
}

/// An authenticated connection.
pub(super) struct Conn {
    pub agent: AgentName,
    pub digest: AgentTokenDigest,
    out: Mutex<Outbox>,
    /// There is something to send.
    ready: Notify,
    /// Something was sent.
    space: Notify,
    /// The connection is to be closed at once.
    pub stop: Notify,
}

impl Conn {
    pub(super) fn new(agent: AgentName, digest: AgentTokenDigest) -> Self {
        Self {
            agent,
            digest,
            out: Mutex::new(Outbox::default()),
            ready: Notify::new(),
            space: Notify::new(),
            stop: Notify::new(),
        }
    }

    /// Closes the connection at once; what waits to be sent is dropped. The first reason is the one kept.
    fn close(&self, result: RecordResult) {
        let mut out = locked(&self.out);
        out.closed.get_or_insert(result);
        out.lines.clear();
        out.watches.clear();
        out.bytes = 0;
        drop(out);
        self.stop.notify_one();
    }

    /// Why the connection was closed, if it was.
    pub(super) fn closed(&self) -> Option<RecordResult> {
        locked(&self.out).closed
    }

    /// Takes a request in, unless the connection is closed or a limit of it says no.
    pub(super) fn admit(&self, id: u64, watch: bool) -> Result<(), Refusal> {
        let mut out = locked(&self.out);
        if let Some(result) = out.closed {
            return Err(Refusal::new(result, "the connection is closed"));
        }
        if out.pending.contains(&id) || out.watches.contains_key(&id) {
            return Err(Refusal::new(RecordResult::Invalid, "the id is in use"));
        }
        if out.pending.len() >= MAX_PENDING {
            return Err(Refusal::new(
                RecordResult::RateLimited,
                "too many requests in flight",
            ));
        }
        if watch {
            if out.watches.len() >= MAX_WATCHES {
                return Err(Refusal::new(RecordResult::RateLimited, "too many watches"));
            }
            out.watches.insert(id, Watched::default());
        }
        out.pending.insert(id);
        Ok(())
    }

    fn send(&self, mut out: MutexGuard<'_, Outbox>, text: String, kind: Kind) {
        out.push(text, kind);
        drop(out);
        self.ready.notify_one();
    }

    pub(super) fn answer(&self, id: u64, ok: Value) {
        let text = json!({"id": id, "ok": ok}).to_string();
        self.send(locked(&self.out), text, Kind::Answer(id));
    }

    /// Says whether the request `id` may wait for a picture of the window: one does at a time.
    pub(super) fn claim_screen(&self, id: u64) -> bool {
        let mut out = locked(&self.out);
        if out.screen.is_some() {
            return false;
        }
        out.screen = Some(id);
        true
    }

    /// Answers the request that claimed a picture with `ok`, which is JSON.
    pub(super) fn answer_screen(&self, id: u64, ok: &str) {
        let text = format!(r#"{{"id":{id},"ok":{ok}}}"#);
        self.send(locked(&self.out), text, Kind::Screen(id));
    }

    /// Answers an admitted request with an error.
    pub(super) fn refuse(&self, id: u64, refusal: Refusal) {
        let mut out = locked(&self.out);
        out.watches.remove(&id);
        // Not the claim of the picture that is being written, whose id another request may carry by now.
        if out.screen == Some(id) && out.writing_screen != Some(id) {
            out.screen = None;
        }
        self.send(out, refusal.line(Some(id)), Kind::Answer(id));
    }

    /// An error that answers no admitted request.
    pub(super) fn complain(&self, id: Option<u64>, refusal: Refusal) {
        self.send(locked(&self.out), refusal.line(id), Kind::Other);
    }

    /// Sends an event of the watch `id`. `false` when the reader is too far behind: the watch has ended with `lagged`.
    pub(super) fn event(&self, id: u64, event: &Value, backlog: usize) -> bool {
        let text = json!({"id": id, "event": event}).to_string();
        let mut out = locked(&self.out);
        let full = !out.lines.is_empty() && out.bytes + text.len() > MAX_QUEUED_BYTES;
        let Some(watched) = out.watches.get_mut(&id).filter(|watched| !watched.ended) else {
            return false;
        };
        if watched.waiting >= backlog || full {
            drop(out);
            self.end_watch(id, "lagged");
            return false;
        }
        watched.waiting += 1;
        self.send(out, text, Kind::Event(id));
        true
    }

    pub(super) fn end_watch(&self, id: u64, reason: &str) {
        let mut out = locked(&self.out);
        if let Some(watched) = out.watches.get_mut(&id) {
            watched.ended = true;
        }
        let text = json!({"id": id, "closed": reason}).to_string();
        self.send(out, text, Kind::Ended(id));
    }

    /// The next line to send.
    pub(super) async fn next_line(&self) -> String {
        loop {
            {
                let mut out = locked(&self.out);
                if let Some(line) = out.lines.pop_front() {
                    if !matches!(line.kind, Kind::Screen(_)) {
                        out.bytes -= line.text.len();
                    }
                    match line.kind {
                        Kind::Screen(id) => {
                            out.pending.remove(&id);
                            out.writing_screen = Some(id);
                        }
                        Kind::Answer(id) => {
                            out.pending.remove(&id);
                        }
                        Kind::Event(id) => {
                            out.pending.remove(&id);
                            if let Some(watched) = out.watches.get_mut(&id) {
                                watched.waiting = watched.waiting.saturating_sub(1);
                            }
                        }
                        Kind::Ended(id) => {
                            out.pending.remove(&id);
                            out.watches.remove(&id);
                        }
                        Kind::Other => {}
                    }
                    return line.text;
                }
            }
            self.ready.notified().await;
        }
    }

    /// A line was written.
    pub(super) fn sent(&self) {
        let mut out = locked(&self.out);
        if let Some(id) = out.writing_screen.take()
            && out.screen == Some(id)
        {
            out.screen = None;
        }
        drop(out);
        self.space.notify_one();
    }

    /// Waits until little enough is queued to read another line.
    pub(super) async fn room(&self) {
        loop {
            {
                let out = locked(&self.out);
                if out.lines.len() <= MAX_QUEUED_LINES && out.bytes <= MAX_QUEUED_BYTES {
                    return;
                }
            }
            self.space.notified().await;
        }
    }

    /// Waits until everything queued was written.
    pub(super) async fn drained(&self) {
        while !locked(&self.out).lines.is_empty() {
            self.space.notified().await;
        }
    }
}

/// An `exec` whose `dispatched` line is in the record and whose outcome is still owed. Dropped without one, it
/// reads as unknown.
pub(super) struct Owed {
    outcome: Outcome,
    agent: AgentName,
    path: RecordPath,
    operation: RecordOperation,
    rights: Vec<RequiredRight>,
}

impl Owed {
    pub(super) fn settle(self, result: RecordResult) {
        self.outcome.write(RecordEntry::outcome(
            RecordEntry::now_ns(),
            std::process::id(),
            self.agent,
            self.path,
            self.operation,
            self.rights,
            result,
        ));
    }
}

/// A request on its way to the UI thread.
pub(super) struct Pending {
    pub conn: Arc<Conn>,
    pub request: Request,
    pub deadline: Instant,
    /// It waited one frame for what a person did in it (see [`Shared::hold_back`]).
    pub held: bool,
}

pub(super) struct Shared {
    pub limits: ControlLimits,
    pub settings: ControlSettingsFile,
    pub recorder: Recorder,
    /// The UI thread has something to look at.
    pub wake: Arc<dyn Fn() + Send + Sync>,
    /// In order of arrival, so also of deadline. Taking one and withdrawing it both remove it under this lock.
    queue: Mutex<VecDeque<Pending>>,
    pub queued_one: Notify,
    pub connections: Mutex<Vec<Arc<Conn>>>,
}

impl Shared {
    pub(super) fn new(
        limits: ControlLimits,
        settings: ControlSettingsFile,
        recorder: Recorder,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            limits,
            settings,
            recorder,
            wake,
            queue: Mutex::new(VecDeque::new()),
            queued_one: Notify::new(),
            connections: Mutex::new(Vec::new()),
        }
    }

    /// Queues a request, unless its connection was closed: that is looked at under the lock of the queue, and a
    /// connection is closed before its queue is discarded.
    pub(super) fn push(&self, pending: Pending) {
        let mut queue = locked(&self.queue);
        if let Some(result) = pending.conn.closed() {
            drop(queue);
            self.record_refusal(&pending.conn, &pending.request, result);
            return;
        }
        queue.push_back(pending);
        drop(queue);
        self.queued_one.notify_one();
        (self.wake)();
    }

    /// The oldest request, for the UI thread. It is applied only if its deadline has not passed.
    pub(super) fn take(&self) -> Option<Pending> {
        locked(&self.queue).pop_front()
    }

    /// Whether the request at the front stays there for one frame, if `waits` says so of it: once per request. It
    /// stays first, so it keeps its place among the requests of its connection.
    pub(super) fn hold_back(&self, waits: impl FnOnce(&Request) -> bool) -> bool {
        match locked(&self.queue).front_mut() {
            Some(front) if !front.held && waits(&front.request) => {
                front.held = true;
                true
            }
            _ => false,
        }
    }

    pub(super) fn queued(&self) -> usize {
        locked(&self.queue).len()
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        locked(&self.queue).front().map(|pending| pending.deadline)
    }

    /// Removes the requests whose deadline has passed: the UI thread can no longer take them.
    pub(super) fn expired(&self, now: Instant) -> Vec<Pending> {
        let mut queue = locked(&self.queue);
        let count = queue
            .iter()
            .take_while(|pending| pending.deadline <= now)
            .count();
        queue.drain(..count).collect()
    }

    /// Removes what `conn` still has in the queue.
    pub(super) fn discard(&self, conn: &Arc<Conn>) -> Vec<Pending> {
        let mut queue = locked(&self.queue);
        let (discarded, kept) = queue
            .drain(..)
            .partition(|pending| Arc::ptr_eq(&pending.conn, conn));
        *queue = kept;
        Vec::from(discarded)
    }

    /// Writes the `dispatched` line of an `exec`, which is applied only once it is there. `None` when it cannot
    /// be: the request is answered here.
    pub(super) fn dispatch(
        &self,
        conn: &Conn,
        request: &Request,
        operation: RecordOperation,
        rights: Vec<RequiredRight>,
    ) -> Option<Owed> {
        let path = RecordPath::parse(&request.path);
        let dispatched = self.recorder.dispatched(RecordEntry::dispatched(
            RecordEntry::now_ns(),
            std::process::id(),
            conn.agent.clone(),
            path.clone(),
            operation,
            rights.clone(),
        ));
        let Some(outcome) = dispatched else {
            conn.refuse(
                request.id,
                Refusal::new(
                    RecordResult::Unavailable,
                    "the request could not be recorded, so it was not applied",
                ),
            );
            return None;
        };
        Some(Owed {
            outcome,
            agent: conn.agent.clone(),
            path,
            operation,
            rights,
        })
    }

    /// The line of the record for a request that is not served (syntactic path/op classification
    /// when `AppState` is unavailable).
    pub(super) fn record_refusal(&self, conn: &Conn, request: &Request, result: RecordResult) {
        self.record_refusal_with(
            conn,
            request,
            request.record_operation_static(),
            request.static_required_rights(),
            result,
        );
    }

    /// The line of the record for a request refused after resolving its operation and rights.
    pub(super) fn record_refusal_with(
        &self,
        conn: &Conn,
        request: &Request,
        operation: RecordOperation,
        rights: Vec<RequiredRight>,
        result: RecordResult,
    ) {
        self.recorder.line(RecordEntry::refusal(
            RecordEntry::now_ns(),
            std::process::id(),
            Some(conn.agent.clone()),
            Some(RecordPath::parse(&request.path)),
            operation,
            rights,
            result,
        ));
    }

    /// Records the refusal of an admitted request and then answers it.
    pub(super) fn turn_down(&self, conn: &Conn, request: &Request, refusal: Refusal) {
        self.record_refusal(conn, request, refusal.result);
        conn.refuse(request.id, refusal);
    }

    /// Records a refusal with resolved operation and rights and then answers it.
    pub(super) fn turn_down_with(
        &self,
        conn: &Conn,
        request: &Request,
        operation: RecordOperation,
        rights: Vec<RequiredRight>,
        refusal: Refusal,
    ) {
        self.record_refusal_with(conn, request, operation, rights, refusal.result);
        conn.refuse(request.id, refusal);
    }

    /// Answers a request that the UI thread did not take in time: it is never applied.
    pub(super) fn withdraw(&self, pending: &Pending) {
        self.turn_down(
            &pending.conn,
            &pending.request,
            Refusal::new(
                RecordResult::Unavailable,
                "the window did not take the request in time",
            ),
        );
    }

    /// Ends a connection and whatever it had not been served yet.
    pub(super) fn close(&self, conn: &Arc<Conn>, result: RecordResult) {
        conn.close(result);
        locked(&self.connections).retain(|other| !Arc::ptr_eq(other, conn));
        for pending in self.discard(conn) {
            self.record_refusal(&pending.conn, &pending.request, result);
        }
    }

    /// The different agents with a connection open.
    pub(super) fn agents(&self) -> usize {
        locked(&self.connections)
            .iter()
            .map(|conn| conn.agent.as_str().to_owned())
            .collect::<HashSet<_>>()
            .len()
    }
}
