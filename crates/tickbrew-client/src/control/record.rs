//! The record, written on a thread of its own from a bounded queue, in order. Only a `dispatched` line is waited
//! for, since an `exec` is refused without it; nothing else ever waits for a lock or a disk.

use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU8, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use tickbrew_client_core::control::{ControlRecord, RecordEntry};

use super::conn::locked;

/// Lines that may wait to be written, the places held for outcomes included.
const MAX_QUEUED: usize = 256;
/// Between two tries of a lock that another holds.
const RETRY: Duration = Duration::from_millis(5);

/// What became of a line that somebody waits for, decided once.
const PENDING: u8 = 0;
/// The lock is held and the line is being written: its caller waits for the result.
const COMMITTING: u8 = 1;
/// Its caller gave up: it is never written.
const CANCELLED: u8 = 2;

/// Of the caller of a `dispatched` line.
struct Waited {
    fate: Arc<AtomicU8>,
    deadline: Instant,
    done: mpsc::SyncSender<bool>,
}

enum Job {
    Line(RecordEntry),
    Dispatched(RecordEntry, Waited),
    /// How many lines found the queue full.
    Lost(u64),
}

#[derive(Default)]
struct Queue {
    jobs: VecDeque<Job>,
    /// Places held for the outcomes of what was dispatched.
    reserved: usize,
    /// Lines that found no place and are not told yet.
    lost: u64,
    /// Since when the record thread is on a job. Only that thread writes it, so no caller can leave it set.
    busy_since: Option<Instant>,
    /// Nobody will queue anything more.
    closed: bool,
}

impl Queue {
    fn room(&self) -> usize {
        MAX_QUEUED.saturating_sub(self.jobs.len() + self.reserved)
    }
}

#[cfg(test)]
type Hook = Mutex<Option<Box<dyn FnOnce() + Send>>>;

struct Inner {
    record: Option<ControlRecord>,
    limit: Duration,
    queue: Mutex<Queue>,
    /// There is a job, or there will be no other.
    queued: Condvar,
    /// Nothing is left to write.
    idle: Condvar,
    /// Run by the record thread once a line is `COMMITTING`.
    #[cfg(test)]
    on_commit: Hook,
    /// Run by a caller whose limit passed, before it cancels.
    #[cfg(test)]
    on_limit: Hook,
}

/// Ends the record thread when the last [`Recorder`] is gone.
struct Handle(Arc<Inner>);

impl Drop for Handle {
    fn drop(&mut self) {
        locked(&self.0.queue).closed = true;
        self.0.queued.notify_all();
    }
}

#[derive(Clone)]
pub(super) struct Recorder(Arc<Handle>);

/// The place in the queue of the outcome of a `dispatched` line, which is therefore never lost.
pub(super) struct Outcome {
    inner: Arc<Inner>,
    used: bool,
}

impl Outcome {
    pub(super) fn write(mut self, entry: RecordEntry) {
        self.used = true;
        let mut queue = locked(&self.inner.queue);
        queue.reserved -= 1;
        queue.jobs.push_back(Job::Line(entry));
        drop(queue);
        self.inner.queued.notify_one();
    }
}

impl Drop for Outcome {
    fn drop(&mut self) {
        if !self.used {
            locked(&self.inner.queue).reserved -= 1;
        }
    }
}

impl Recorder {
    pub(super) fn start(path: Option<PathBuf>, limit: Duration) -> Result<Self, String> {
        let inner = Arc::new(Inner {
            record: path.map(ControlRecord::new),
            limit,
            queue: Mutex::new(Queue::default()),
            queued: Condvar::new(),
            idle: Condvar::new(),
            #[cfg(test)]
            on_commit: Mutex::new(None),
            #[cfg(test)]
            on_limit: Mutex::new(None),
        });
        let writing = Arc::clone(&inner);
        thread::Builder::new()
            .name("tickbrew-control-record".to_owned())
            .spawn(move || writing.run())
            .map_err(|e| format!("failed to start the record thread: {e}"))?;
        Ok(Self(Arc::new(Handle(inner))))
    }

    /// Queues a line without waiting for it. When the queue is full it is counted as lost, and the count is written.
    pub(super) fn line(&self, entry: RecordEntry) {
        let inner = &self.0.0;
        let mut queue = locked(&inner.queue);
        if queue.room() == 0 {
            queue.lost += 1;
            return;
        }
        queue.jobs.push_back(Job::Line(entry));
        drop(queue);
        inner.queued.notify_one();
    }

    /// Writes a `dispatched` line and waits for it: `None` when it is not in the record, and never will be.
    pub(super) fn dispatched(&self, entry: RecordEntry) -> Option<Outcome> {
        let inner = &self.0.0;
        let fate = Arc::new(AtomicU8::new(PENDING));
        let (done, written) = mpsc::sync_channel(1);
        let mut queue = locked(&inner.queue);
        // Behind a job that has already taken longer than anybody waits, there is nothing to wait for.
        let stuck = queue
            .busy_since
            .is_some_and(|since| since.elapsed() >= inner.limit);
        // One place for this line and one for its outcome.
        if stuck || queue.room() < 2 {
            return None;
        }
        queue.reserved += 1;
        queue.jobs.push_back(Job::Dispatched(
            entry,
            Waited {
                fate: Arc::clone(&fate),
                deadline: Instant::now() + inner.limit,
                done,
            },
        ));
        drop(queue);
        inner.queued.notify_one();
        let outcome = Outcome {
            inner: Arc::clone(inner),
            used: false,
        };
        let written = match written.recv_timeout(inner.limit) {
            Ok(written) => written,
            Err(mpsc::RecvTimeoutError::Disconnected) => false,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                #[cfg(test)]
                run(&inner.on_limit);
                // Too late to cancel: the lock is held, so the real result comes.
                fate.compare_exchange(PENDING, CANCELLED, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                    && written.recv().unwrap_or(false)
            }
        };
        written.then_some(outcome)
    }

    /// Waits, at most `limit`, until nothing is left to write.
    pub(super) fn flush(&self, limit: Duration) -> bool {
        let inner = &self.0.0;
        let (_queue, waited) = inner
            .idle
            .wait_timeout_while(locked(&inner.queue), limit, |queue| {
                !queue.jobs.is_empty() || queue.busy_since.is_some()
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        !waited.timed_out()
    }
}

#[cfg(test)]
fn run(hook: &Hook) {
    if let Some(hook) = locked(hook).take() {
        hook();
    }
}

impl Inner {
    /// The record thread.
    fn run(&self) {
        while let Some(job) = self.next() {
            match job {
                Job::Line(entry) => {
                    self.append(&entry);
                }
                Job::Lost(count) => {
                    let entry = RecordEntry::lost(RecordEntry::now_ns(), std::process::id(), count);
                    // Kept until it can be told.
                    if !self.append(&entry) {
                        locked(&self.queue).lost += count;
                    }
                }
                Job::Dispatched(entry, waited) => {
                    let _ = waited.done.send(self.commit(&entry, &waited));
                }
            }
            let mut queue = locked(&self.queue);
            queue.busy_since = None;
            if queue.jobs.is_empty() {
                self.idle.notify_all();
            }
        }
    }

    fn next(&self) -> Option<Job> {
        let mut queue = self
            .queued
            .wait_while(locked(&self.queue), |queue| {
                queue.jobs.is_empty() && !queue.closed
            })
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let job = queue.jobs.pop_front()?;
        queue.busy_since = Some(Instant::now());
        // There is room again: what was lost is told here, after what was already waiting.
        if queue.lost > 0 && queue.room() > 0 {
            let count = std::mem::take(&mut queue.lost);
            queue.jobs.push_back(Job::Lost(count));
        }
        Some(job)
    }

    /// Writes a line that nobody waits for, whenever the lock is free.
    fn append(&self, entry: &RecordEntry) -> bool {
        let Some(record) = &self.record else {
            return false;
        };
        loop {
            match record.try_lock() {
                Ok(Some(held)) => return held.append(entry).is_ok(),
                Ok(None) if !locked(&self.queue).closed => thread::sleep(RETRY),
                Ok(None) | Err(_) => return false,
            }
        }
    }

    /// Writes a `dispatched` line unless its caller gave up; the lock is tried until the limit of the job.
    fn commit(&self, entry: &RecordEntry, waited: &Waited) -> bool {
        let Some(record) = &self.record else {
            return false;
        };
        while waited.fate.load(Ordering::SeqCst) == PENDING {
            match record.try_lock() {
                Ok(Some(held)) => {
                    let taken = waited.fate.compare_exchange(
                        PENDING,
                        COMMITTING,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    );
                    if taken.is_err() {
                        return false;
                    }
                    #[cfg(test)]
                    run(&self.on_commit);
                    return held.append(entry).is_ok();
                }
                Ok(None) if Instant::now() < waited.deadline => thread::sleep(RETRY),
                Ok(None) | Err(_) => return false,
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, fs::File, os::unix::fs::OpenOptionsExt, path::Path};

    use rustix::fs::{FlockOperation, flock};
    use serde_json::Value;
    use tempfile::TempDir;
    use tickbrew_client_core::control::{AgentName, RecordOperation, RecordPath, RecordResult};

    use super::*;

    const PATIENCE: Duration = Duration::from_secs(20);

    fn dispatched() -> RecordEntry {
        RecordEntry::dispatched(
            1,
            1,
            AgentName::parse("helper").unwrap(),
            RecordPath::client_session(),
            RecordOperation::Retry,
            Vec::new(),
        )
    }

    fn outcome() -> RecordEntry {
        RecordEntry::outcome(
            2,
            1,
            AgentName::parse("helper").unwrap(),
            RecordPath::client_session(),
            RecordOperation::Retry,
            Vec::new(),
            RecordResult::Ok,
        )
    }

    fn refusal() -> RecordEntry {
        RecordEntry::refusal(
            3,
            1,
            None,
            None,
            RecordOperation::Connect,
            Vec::new(),
            RecordResult::AuthFailed,
        )
    }

    fn hold(path: &Path) -> File {
        let mut lock = path.as_os_str().to_owned();
        lock.push(".lock");
        let held = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(lock)
            .unwrap();
        flock(&held, FlockOperation::LockExclusive).unwrap();
        held
    }

    fn lines(path: &Path) -> Vec<Value> {
        fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn count(lines: &[Value], event: &str) -> usize {
        lines.iter().filter(|line| line["event"] == event).count()
    }

    #[test]
    fn a_line_its_caller_gave_up_is_never_written_and_the_next_one_is() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("control.jsonl");
        let held = hold(&path);
        let recorder = Recorder::start(Some(path.clone()), Duration::from_millis(100)).unwrap();
        assert!(recorder.dispatched(dispatched()).is_none());
        drop(held);
        assert!(recorder.flush(PATIENCE));
        assert_eq!(lines(&path), Vec::<Value>::new());
        recorder.dispatched(dispatched()).unwrap().write(outcome());
        assert!(recorder.flush(PATIENCE));
        assert_eq!(count(&lines(&path), "dispatched"), 1);
    }

    #[test]
    fn a_line_that_is_being_written_is_waited_for_past_the_limit() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("control.jsonl");
        let recorder = Recorder::start(Some(path.clone()), Duration::from_millis(500)).unwrap();
        // The write starts, and goes on only once its caller has reached its limit.
        let (limit_passed, passed) = mpsc::channel();
        *locked(&recorder.0.0.on_commit) = Some(Box::new(move || {
            passed.recv_timeout(PATIENCE).unwrap();
        }));
        *locked(&recorder.0.0.on_limit) = Some(Box::new(move || {
            limit_passed.send(()).unwrap();
        }));
        assert!(recorder.dispatched(dispatched()).is_some());
        assert_eq!(count(&lines(&path), "dispatched"), 1);
    }

    #[test]
    fn a_full_queue_counts_what_it_loses_and_never_an_outcome() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("control.jsonl");
        let recorder = Recorder::start(Some(path.clone()), Duration::from_millis(100)).unwrap();
        let place = recorder.dispatched(dispatched()).unwrap();
        let held = hold(&path);
        let sent = MAX_QUEUED + 10;
        for _ in 0..sent {
            recorder.line(refusal());
        }
        place.write(outcome());
        assert!(recorder.dispatched(dispatched()).is_none(), "no place left");
        drop(held);
        assert!(recorder.flush(PATIENCE));

        let lines = lines(&path);
        let lost: u64 = lines.iter().filter_map(|line| line["lost"].as_u64()).sum();
        assert!(lost >= 9, "{lost}");
        assert_eq!(count(&lines, "refusal") as u64 + lost, sent as u64);
        assert_eq!(count(&lines, "outcome"), 1);
        assert_eq!(count(&lines, "dispatched"), 1);
    }
}
