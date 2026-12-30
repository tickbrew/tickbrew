//! A process that is not a child of this one, known as the listener of a Unix socket
//! (`docs/engine-outlives-gateway.md` § The Gateway, "Which process").
//!
//! It is signaled through a handle of the process (`pidfd`), opened while it listens: its number can be given
//! to another process once it ends, the handle cannot. Where there is no such handle, the listener is asked
//! again right before SIGTERM, and SIGKILL is never sent. A stored number is never signaled.

use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use rustix::process::{Pid, Signal, geteuid, kill_process};
use tokio::net::UnixStream;

/// The longest wait for the listener to take the connection that asks who it is.
const ASK_TIMEOUT: Duration = Duration::from_secs(1);

/// Why the listener of a socket is not held.
#[derive(Debug)]
pub enum HoldError {
    /// It is a process of another user, or its user or number cannot be known.
    NotOurs,
    /// By the time the handle was open another process listened, or the one that did had ended.
    Changed,
    Failed(io::Error),
}

/// What became of a signal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Sent,
    /// The process had ended: nothing was signaled.
    Ended,
    /// Nothing proves which process the signal would reach: nothing was signaled.
    NotProven,
}

/// A process held for as long as this value lives.
#[derive(Debug)]
pub struct ForeignProcess {
    pid: Pid,
    socket: PathBuf,
    user: u32,
    #[cfg(target_os = "linux")]
    handle: Option<std::os::fd::OwnedFd>,
}

/// The number of the process on the other end, when it is one of `user`.
fn peer_of(stream: &UnixStream, user: u32) -> Result<Pid, HoldError> {
    let credentials = stream.peer_cred().map_err(|_| HoldError::NotOurs)?;
    if credentials.uid() != user {
        return Err(HoldError::NotOurs);
    }
    credentials
        .pid()
        .filter(|&pid| pid > 0)
        .and_then(Pid::from_raw)
        .ok_or(HoldError::NotOurs)
}

impl ForeignProcess {
    /// Holds the process that listens on `socket`, known by `stream`, a connection to it. It has to be of this
    /// user; the listener is asked again once the handle is open.
    pub async fn of_listener(socket: &Path, stream: &UnixStream) -> Result<Self, HoldError> {
        Self::of_listener_of(socket, stream, geteuid().as_raw()).await
    }

    async fn of_listener_of(
        socket: &Path,
        stream: &UnixStream,
        user: u32,
    ) -> Result<Self, HoldError> {
        let pid = peer_of(stream, user)?;
        let process = Self::open(socket, pid, user)?;
        if process.listens().await && process.has_ended() != Some(true) {
            Ok(process)
        } else {
            Err(HoldError::Changed)
        }
    }

    #[cfg(target_os = "linux")]
    fn open(socket: &Path, pid: Pid, user: u32) -> Result<Self, HoldError> {
        use rustix::{io::Errno, process::PidfdFlags};
        let handle = match rustix::process::pidfd_open(pid, PidfdFlags::empty()) {
            Ok(handle) => Some(handle),
            Err(Errno::NOSYS) => None,
            Err(Errno::SRCH) => return Err(HoldError::Changed),
            Err(e) => return Err(HoldError::Failed(e.into())),
        };
        Ok(Self {
            pid,
            socket: socket.to_path_buf(),
            user,
            handle,
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn open(socket: &Path, pid: Pid, user: u32) -> Result<Self, HoldError> {
        Ok(Self {
            pid,
            socket: socket.to_path_buf(),
            user,
        })
    }

    pub fn pid(&self) -> u32 {
        self.pid.as_raw_nonzero().get().unsigned_abs()
    }

    /// Whether it has ended. `None` without a handle: the process itself cannot tell.
    pub fn has_ended(&self) -> Option<bool> {
        #[cfg(target_os = "linux")]
        if let Some(handle) = &self.handle {
            use rustix::event::{PollFd, PollFlags, Timespec, poll};
            let now = Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // The handle of an ended process is readable. A poll that fails says nothing: it is asked again.
            let mut watched = [PollFd::new(handle, PollFlags::IN)];
            return Some(matches!(poll(&mut watched, Some(&now)), Ok(ready) if ready > 0));
        }
        None
    }

    /// Whether it is what listens on its socket now.
    async fn listens(&self) -> bool {
        match tokio::time::timeout(ASK_TIMEOUT, UnixStream::connect(&self.socket)).await {
            Ok(Ok(stream)) => peer_of(&stream, self.user).is_ok_and(|pid| pid == self.pid),
            _ => false,
        }
    }

    pub async fn terminate(&self) -> Delivery {
        if self.has_ended() == Some(true) {
            return Delivery::Ended;
        }
        if let Some(delivery) = self.through_handle(Signal::TERM) {
            return delivery;
        }
        if !self.listens().await {
            return Delivery::NotProven;
        }
        // The number the listener had right now, not one kept from before.
        delivery(kill_process(self.pid, Signal::TERM))
    }

    /// SIGKILL, only through the handle.
    pub fn kill(&self) -> Delivery {
        if self.has_ended() == Some(true) {
            return Delivery::Ended;
        }
        self.through_handle(Signal::KILL)
            .unwrap_or(Delivery::NotProven)
    }

    /// `None` without a handle.
    fn through_handle(&self, signal: Signal) -> Option<Delivery> {
        #[cfg(target_os = "linux")]
        if let Some(handle) = &self.handle {
            return Some(delivery(rustix::process::pidfd_send_signal(handle, signal)));
        }
        let _ = signal;
        None
    }
}

fn delivery(sent: rustix::io::Result<()>) -> Delivery {
    match sent {
        Ok(()) => Delivery::Sent,
        Err(rustix::io::Errno::SRCH) => Delivery::Ended,
        Err(_) => Delivery::NotProven,
    }
}

#[cfg(all(test, target_os = "linux"))]
impl ForeignProcess {
    /// As held where there is no handle of a process.
    pub(crate) fn without_handle(socket: &Path, pid: Pid) -> Self {
        let mut process = Self::open(socket, pid, geteuid().as_raw()).expect("holding a process");
        process.handle = None;
        process
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::process::{Child, Command};

    use super::*;

    struct Sleeper(Child);

    impl Sleeper {
        fn new() -> Self {
            Self(Command::new("sleep").arg("60").spawn().unwrap())
        }

        fn pid(&self) -> Pid {
            Pid::from_child(&self.0)
        }

        fn running(&mut self) -> bool {
            self.0.try_wait().unwrap().is_none()
        }
    }

    impl Drop for Sleeper {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn me() -> u32 {
        geteuid().as_raw()
    }

    #[tokio::test]
    async fn the_listener_of_a_socket_is_held_and_one_of_another_user_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("s");
        let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let stream = UnixStream::connect(&socket).await.unwrap();

        let held = ForeignProcess::of_listener(&socket, &stream).await.unwrap();
        assert_eq!(held.pid(), std::process::id());
        assert_eq!(held.has_ended(), Some(false));

        let other = ForeignProcess::of_listener_of(&socket, &stream, me() + 1).await;
        assert!(matches!(other, Err(HoldError::NotOurs)), "{other:?}");
    }

    #[tokio::test]
    async fn a_process_that_ended_is_never_signaled() {
        let _forks = crate::health::FORKS.lock().await;
        let mut sleeper = Sleeper::new();
        let held = ForeignProcess::open(Path::new("/nowhere"), sleeper.pid(), me()).unwrap();
        assert_eq!(held.has_ended(), Some(false));
        assert_eq!(held.terminate().await, Delivery::Sent);
        sleeper.0.wait().unwrap();

        // Reaped: its number is free for another process. The handle still names the one that ended.
        assert_eq!(held.has_ended(), Some(true));
        assert_eq!(held.terminate().await, Delivery::Ended);
        assert_eq!(held.kill(), Delivery::Ended);
        assert_eq!(held.through_handle(Signal::KILL), Some(Delivery::Ended));
    }

    #[tokio::test]
    async fn without_a_handle_only_what_listens_is_terminated_and_nothing_is_killed() {
        let _forks = crate::health::FORKS.lock().await;
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("s");
        // The listener is this test process, not the one whose number is kept.
        let _listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        let mut sleeper = Sleeper::new();
        let mut held = ForeignProcess::open(&socket, sleeper.pid(), me()).unwrap();
        held.handle = None;

        assert_eq!(held.has_ended(), None);
        assert_eq!(held.terminate().await, Delivery::NotProven);
        assert_eq!(held.kill(), Delivery::NotProven);
        std::thread::sleep(Duration::from_millis(100));
        assert!(sleeper.running(), "nothing was signaled");
    }
}
