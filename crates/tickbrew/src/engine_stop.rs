//! `tickbrew engine-stop`: ends in order an engine that has no Gateway
//! (`docs/engine-outlives-gateway.md` § The Gateway).
//!
//! It takes the locks of `serve` and holds them until it ends, so no server starts or takes the engine back
//! meanwhile. It signals with SIGTERM only and never kills; nothing is sent through the engine socket.

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use anyhow::anyhow;
use tickbrew::{
    engine_supervisor::{STOP_LIMIT, TakenBack, socket_has_listener},
    health::{default_runtime_dir, find_io_error, is_locked, lock_path_for, split_option},
    process::{Delivery, ForeignProcess, HoldError},
};
use tickbrew_gateway::link::Greeting;
use tokio::{net::UnixStream, time::Instant};

use crate::serve::{
    ENGINE_WAIT, Found, HELLO_WAIT, SEARCH_PAUSE, ServeError, ask_engine, classify_permanent_or_io,
    classify_transient_or_permanent_io, lock_engine_socket, lock_runtime_dir, private_dir,
    private_dir_if_present, resolve_state_dir,
};

const USAGE: &str =
    "usage: tickbrew engine-stop [--runtime-dir <dir>] [--state-dir <dir>] [--engine-socket <path>]

Stop in order the engine that was left without a server, with SIGTERM: no order is canceled and no position
closed. It signals only what answers as an engine does, and never kills: a frozen engine is named and left to
you. A server that runs, or is frozen, keeps its engine: stop that server instead (SIGTERM to it stops both).

  --runtime-dir <dir>     the runtime directory of that server (default $XDG_RUNTIME_DIR/tickbrew, as serve)
  --state-dir <dir>       its persistent engine state (default $XDG_STATE_HOME/tickbrew or
                          $HOME/.local/state/tickbrew, as serve); never created
  --engine-socket <path>  engine socket (default <runtime-dir>/engine.sock)

exit status:
  0 the engine ended, or there was none
  1 a server is there, another program uses the engine, what listens does not answer or cannot be signaled,
    or it did not end in time
  2 wrong arguments, or a directory that serve refuses";

#[derive(Debug, Default)]
struct Options {
    runtime_dir: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    engine_socket: Option<PathBuf>,
}

/// What the command line asks for.
enum Parsed {
    Help,
    Run(Options),
}

fn parse(args: Vec<OsString>) -> Result<Parsed, String> {
    let mut out = Options::default();
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let (flag, inline) = split_option(&arg);
        let name = flag.to_string_lossy().into_owned();
        let option = match name.as_str() {
            "-h" | "--help" if inline.is_none() => return Ok(Parsed::Help),
            "--runtime-dir" => &mut out.runtime_dir,
            "--state-dir" => &mut out.state_dir,
            "--engine-socket" => &mut out.engine_socket,
            _ => return Err(format!("unknown argument {:?}", arg.to_string_lossy())),
        };
        // An empty path names nothing: it is not taken for a relative one.
        let value = inline
            .or_else(|| it.next())
            .filter(|value| !value.is_empty());
        *option = Some(value.ok_or_else(|| format!("{name} needs a value"))?.into());
    }
    Ok(Parsed::Run(out))
}

pub fn main(args: Vec<OsString>) -> i32 {
    let options = match parse(args) {
        Ok(Parsed::Run(options)) => options,
        // A closed stdout (`| head -0`) ends quietly; `println!` would panic.
        Ok(Parsed::Help) => return crate::client::out_line(USAGE).err().unwrap_or(0),
        Err(e) => {
            eprintln!("tickbrew engine-stop: {e}\n{USAGE}");
            return 2;
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("tickbrew engine-stop: {e}");
            return 1;
        }
    };
    match runtime.block_on(run(options)) {
        Ok(result) => {
            // The work is done: a closed stdout does not change how it ended.
            let _ = crate::client::out_line(&result);
            0
        }
        Err(e) => {
            eprintln!("tickbrew engine-stop: {:#}", e.error());
            e.code()
        }
    }
}

/// A lock of `serve` that another process holds is a server; anything else is told as it is.
fn server_there(error: anyhow::Error) -> ServeError {
    if find_io_error(&error).is_some() {
        return classify_transient_or_permanent_io(error);
    }
    ServeError::Transient(anyhow!(
        "{error:#}; a server runs there or is frozen: stop that server (SIGTERM to it stops both)"
    ))
}

/// The line of a stop that ended well.
async fn run(options: Options) -> Result<String, ServeError> {
    let runtime_dir = match options.runtime_dir {
        Some(dir) => dir,
        None => default_runtime_dir().map_err(ServeError::Permanent)?,
    };
    private_dir(&runtime_dir).map_err(classify_permanent_or_io)?;
    let _lock = lock_runtime_dir(&runtime_dir).map_err(server_there)?;
    let socket = options
        .engine_socket
        .unwrap_or_else(|| runtime_dir.join("engine.sock"));
    let _socket_lock = lock_engine_socket(&socket, &runtime_dir).map_err(server_there)?;
    let state_dir = match options.state_dir {
        Some(dir) => dir,
        None => resolve_state_dir(std::env::var_os("XDG_STATE_HOME"), std::env::var_os("HOME"))
            .map_err(ServeError::Permanent)?,
    };
    private_dir_if_present(&state_dir).map_err(classify_permanent_or_io)?;
    find_and_stop(&socket, state_dir.join("account-settings.json")).await
}

/// Looks for the engine until it can be stopped, there is none, or it cannot be.
async fn find_and_stop(socket: &Path, settings_file: PathBuf) -> Result<String, ServeError> {
    let at = socket.display();
    let failed = |message: String| Err(ServeError::Transient(anyhow!(message)));
    let taken = || is_locked(&lock_path_for(&settings_file));
    let deadline = Instant::now() + ENGINE_WAIT;
    let mut full_since = None;
    loop {
        let found = ask_engine(socket).await;
        if !matches!(found, Found::Full) {
            full_since = None;
        }
        let waiting_for = match found {
            Found::Nobody if !taken() => {
                return Ok(format!(
                    "there is no engine: nobody listens on {at} and the settings file {} is free",
                    settings_file.display()
                ));
            }
            Found::Nobody => "its settings file is in use and it is starting or closing",
            Found::Full => {
                if full_since.get_or_insert_with(Instant::now).elapsed() >= HELLO_WAIT {
                    return failed(format!(
                        "what listens on {at} takes no connection for {} s: it is frozen; no connection \
                         says which process it is, so nothing is signaled",
                        HELLO_WAIT.as_secs()
                    ));
                }
                "it takes no connection"
            }
            Found::Said(process, stream, greeting) => match greeting {
                // Any engine, of any version and configuration: the connection is its only client.
                Greeting::Hello(_) => return stop(process, stream, socket, settings_file).await,
                Greeting::Busy => {
                    "another program is using it (a server with --no-spawn-engine, for instance); stop \
                     that one first"
                }
                Greeting::Closed => "it closes the connection before its hello",
                Greeting::NotAnEngine(reason) => {
                    return failed(format!(
                        "what listens on {at} is not an engine and is not signaled: {reason}"
                    ));
                }
            },
            // What does not say `hello` is never signaled: a held settings file does not prove that the
            // listener is its engine, nor that no server with `--no-spawn-engine` is its client.
            Found::Silent(who) => {
                let silent = format!(
                    "did not answer in {} s and is not signaled",
                    HELLO_WAIT.as_secs()
                );
                return failed(match who {
                    Some((process, _)) => {
                        let pid = process.pid();
                        format!(
                            "what listens on {at} (process {pid}) {silent}; if you know that it is the \
                             engine, you can end it by its number"
                        )
                    }
                    None => format!(
                        "what listens on {at} {silent}: no connection says which process it is"
                    ),
                });
            }
            Found::Unheld(HoldError::NotOurs) => {
                return failed(format!(
                    "what listens on {at} is not a process of this user and is not signaled"
                ));
            }
            Found::Unheld(HoldError::Changed) => {
                "it does not stay the same process when asked again"
            }
            Found::Unheld(HoldError::Failed(e)) => {
                return failed(format!("cannot hold the process that listens on {at}: {e}"));
            }
            Found::Denied(e) => {
                return failed(format!(
                    "cannot tell whose process listens on {at}, so it is not signaled: {e}"
                ));
            }
        };
        if Instant::now() >= deadline {
            return failed(format!(
                "waited {} s for the engine on {at} with the settings file {}: {waiting_for}",
                ENGINE_WAIT.as_secs(),
                settings_file.display()
            ));
        }
        tokio::time::sleep(SEARCH_PAUSE).await;
    }
}

/// Sends the engine SIGTERM and waits for its end. `asked`, the connection that asked, stays open until then,
/// so that no other client can become its own meanwhile.
async fn stop(
    process: ForeignProcess,
    asked: UnixStream,
    socket: &Path,
    settings_file: PathBuf,
) -> Result<String, ServeError> {
    let engine = TakenBack {
        process,
        settings_file,
    };
    let sent = engine.process.terminate().await;
    let ended = wait_for_end(&engine, sent, socket).await;
    drop(asked);
    ended
}

/// Waits for the end of an engine that was to be signaled, as `sent` says it was. The line of one that ended.
async fn wait_for_end(
    engine: &TakenBack,
    sent: Delivery,
    socket: &Path,
) -> Result<String, ServeError> {
    let pid = engine.process.pid();
    let not_signaled = sent == Delivery::NotProven;
    // Without a handle nothing proves which process has that number once it no longer listens: an engine
    // that closed its socket after its `hello` is closing, and is waited for as such.
    if not_signaled && socket_has_listener(socket).await {
        return Err(ServeError::Transient(anyhow!(
            "the engine (process {pid}) is not signaled: nothing proves which process has that number now"
        )));
    }
    let deadline = Instant::now() + STOP_LIMIT;
    loop {
        // The process first: its socket is asked only once it has ended, so the queue of a frozen one does not
        // fill up.
        let left = if !engine.has_surely_ended(socket).await {
            format!("the engine (process {pid}) is still running")
        } else if socket_has_listener(socket).await {
            format!(
                "the engine (process {pid}) has ended, but somebody listens on {}",
                socket.display()
            )
        } else if engine.holds_settings() {
            format!(
                "the engine (process {pid}) has ended, but the settings file {} is still held",
                engine.settings_file.display()
            )
        } else {
            return Ok(format!("the engine (process {pid}) has ended"));
        };
        if Instant::now() >= deadline {
            let limit = STOP_LIMIT.as_secs();
            let since = if not_signaled {
                format!("after {limit} s; it was not signaled")
            } else {
                format!("{limit} s after SIGTERM")
            };
            return Err(ServeError::Transient(anyhow!(
                "{left} {since}; nothing is killed"
            )));
        }
        tokio::time::sleep(SEARCH_PAUSE).await;
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::{
        os::unix::net::UnixListener,
        process::{Child, Command},
        time::Duration,
    };

    use tokio::time::timeout;

    use super::*;

    /// Set for the process of [`a_listener_process`]: where it listens.
    const LISTEN_ON: &str = "TICKBREW_TEST_LISTEN_ON";

    /// Not a test by itself: with [`LISTEN_ON`] set it is a process that listens there until it is killed.
    #[test]
    fn a_listener_process() {
        let Some(path) = std::env::var_os(LISTEN_ON) else {
            return;
        };
        let _listener = UnixListener::bind(path).unwrap();
        std::thread::sleep(Duration::from_secs(60));
    }

    struct Listener(Child);

    impl Listener {
        fn end(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    impl Drop for Listener {
        fn drop(&mut self) {
            self.end();
        }
    }

    /// Where there is no handle of a process, `terminate` proves nothing about one that no longer listens. A
    /// unit test of this program cannot hold a process without a handle, so it is given what `terminate`
    /// answers then.
    #[tokio::test]
    async fn an_engine_that_cannot_be_proven_and_closed_its_socket_is_waited_for() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("engine.sock");
        let mut listener = Listener(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "engine_stop::tests::a_listener_process"])
                .env(LISTEN_ON, &socket)
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let stream = timeout(Duration::from_secs(10), async {
            loop {
                if let Ok(stream) = UnixStream::connect(&socket).await {
                    return stream;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the listener");
        let process = ForeignProcess::of_listener(&socket, &stream).await.unwrap();
        let settings_file = dir.path().join("account-settings.json");
        let held = std::fs::File::create(lock_path_for(&settings_file)).unwrap();
        rustix::fs::flock(&held, rustix::fs::FlockOperation::LockExclusive).unwrap();
        let engine = TakenBack {
            process,
            settings_file,
        };

        // Somebody still listens: told at once.
        let refused = wait_for_end(&engine, Delivery::NotProven, &socket);
        let refused = timeout(Duration::from_secs(5), refused)
            .await
            .expect("at once")
            .unwrap_err();
        assert_eq!(refused.code(), 1);
        let line = refused.error().to_string();
        assert!(line.contains("not signaled"), "{line}");

        // It closed its socket: it is closing.
        std::fs::remove_file(&socket).unwrap();
        let waiting = wait_for_end(&engine, Delivery::NotProven, &socket);
        tokio::pin!(waiting);
        let pause = Duration::from_millis(500);
        assert!(timeout(pause, &mut waiting).await.is_err(), "still running");
        listener.end();
        assert!(timeout(pause, &mut waiting).await.is_err(), "settings held");
        drop(held);
        let line = timeout(Duration::from_secs(5), waiting)
            .await
            .expect("it has ended")
            .unwrap_or_else(|e| panic!("{:#}", e.error()));
        assert!(line.contains("has ended"), "{line}");
    }
}
