//! The record, written on a thread of its own so that a lock or a disk that does not answer never stops the window.

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use tickbrew_client_core::control::{ControlRecord, RecordEntry};

type Job = (RecordEntry, mpsc::SyncSender<bool>);

#[derive(Clone)]
pub(super) struct Recorder {
    jobs: mpsc::Sender<Job>,
    /// A write did not end within the limit: nothing more is recorded, or waited for, until it does.
    stuck: Arc<AtomicBool>,
    limit: Duration,
}

impl Recorder {
    pub(super) fn start(path: Option<PathBuf>, limit: Duration) -> Result<Self, String> {
        let (jobs, received) = mpsc::channel::<Job>();
        let stuck = Arc::new(AtomicBool::new(false));
        let writing = Arc::clone(&stuck);
        let record = path.map(ControlRecord::new);
        thread::Builder::new()
            .name("tickbrew-control-record".to_owned())
            .spawn(move || {
                for (entry, done) in received {
                    let written = record
                        .as_ref()
                        .is_some_and(|record| record.append(&entry).is_ok());
                    writing.store(false, Ordering::SeqCst);
                    let _ = done.send(written);
                }
            })
            .map_err(|e| format!("failed to start the record thread: {e}"))?;
        Ok(Self { jobs, stuck, limit })
    }

    /// Whether the line is in the record.
    pub(super) fn write(&self, entry: RecordEntry) -> bool {
        if self.stuck.load(Ordering::SeqCst) {
            return false;
        }
        let (done, written) = mpsc::sync_channel(1);
        if self.jobs.send((entry, done)).is_err() {
            return false;
        }
        written.recv_timeout(self.limit).unwrap_or_else(|_| {
            self.stuck.store(true, Ordering::SeqCst);
            false
        })
    }
}
