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
closed. It never kills. A server that runs, or is frozen, keeps its engine: stop that server instead (SIGTERM
to it stops both).

  --runtime-dir <dir>     the runtime directory of that server (default $XDG_RUNTIME_DIR/tickbrew, as serve)
  --state-dir <dir>       its persistent engine state (default $XDG_STATE_HOME/tickbrew or
                          $HOME/.local/state/tickbrew, as serve); never created
  --engine-socket <path>  engine socket (default <runtime-dir>/engine.sock)

exit status:
  0 the engine ended, or there was none
  1 a server is there, another program uses the engine, what listens cannot be signaled, or it did not end
    in time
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
        let value = inline.or_else(|| it.next());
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
            Found::Silent(who) => {
                // A frozen engine is signaled only with the proof that an engine lives there, and by the
                // handle of its process.
                let why = match who {
                    None => "no connection says which process it is".to_owned(),
                    Some(_) if !taken() => format!(
                        "the settings file {} is free, so nothing proves that an engine lives there",
                        settings_file.display()
                    ),
                    Some((process, _)) if process.has_ended().is_none() => {
                        "there is no handle of its process".to_owned()
                    }
                    Some((process, stream)) => {
                        return stop(process, stream, socket, settings_file).await;
                    }
                };
                return failed(format!(
                    "what listens on {at} did not answer in {} s and is not signaled: {why}",
                    HELLO_WAIT.as_secs()
                ));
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

/// Sends the engine SIGTERM and waits for its end. `asked`, the connection that asked, is closed only after
/// the signal, so that no other client can become its own in between.
async fn stop(
    process: ForeignProcess,
    asked: UnixStream,
    socket: &Path,
    settings_file: PathBuf,
) -> Result<String, ServeError> {
    let pid = process.pid();
    let engine = TakenBack {
        process,
        settings_file,
    };
    let sent = engine.process.terminate().await;
    drop(asked);
    if sent == Delivery::NotProven {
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
            return Err(ServeError::Transient(anyhow!(
                "{left} {} s after SIGTERM; nothing is killed",
                STOP_LIMIT.as_secs()
            )));
        }
        tokio::time::sleep(SEARCH_PAUSE).await;
    }
}
