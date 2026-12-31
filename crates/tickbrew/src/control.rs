//! `tickbrew control` (`docs/client-control.md`): administers the settings file that says which agent may do what,
//! and, as an agent, reads and drives a running `tickbrew-client`. The rules of the file and of the rights are those
//! of `tickbrew_client_core::control`.

#[cfg(unix)]
mod connect;

use std::{ffi::OsString, path::PathBuf};

use serde_json::{Map, Value, json};
use tickbrew_client_core::control::{
    AgentName, ControlModule, ControlRights, ControlSettingsFile, SettingsError, SettingsLoad,
    default_settings_path,
};

use crate::client::{OK, REFUSED, TRANSPORT, USAGE, out_line};

const TOKEN_VARIABLE: &str = "TICKBREW_AGENT_TOKEN";
/// The one path whose answer `--output` writes to a file.
const FRAME: &str = "client:/screen/frame";
/// The panic close is opened and confirmed on one connection, so it needs `exec PATH -`.
const PANIC_CLOSE: &str = r#"Panic close, both steps on one connection, one body per line (the answer to open has the confirmation):
  tickbrew control exec client:/clx -
  {"op":"open","account":"adapter:/sim/TickBrew/sim/SIM-001"}
  {"op":"confirm","account":"adapter:/sim/TickBrew/sim/SIM-001","confirmation":"<from the answer to open>"}"#;

const HELP: &str = "usage: tickbrew control <command> [options]

Say which agent may do what in a running client, and use a client as an agent (docs/client-control.md).

settings file ($XDG_CONFIG_HOME/tickbrew/control.json, default ~/.config); no client needs to run:
  agent add NAME                  add an agent with no rights and print its token once
  agent remove NAME               remove an agent
  agent list                      agents and their rights per module
  grant NAME MODULE RIGHTS        set exactly these rights on a module
  revoke NAME [MODULE]            remove the rights on a module, or on all of them

a client started with `tickbrew-client --control`, with the token in $TICKBREW_AGENT_TOKEN:
  read PATH                       print what a path has now
  watch PATH                      stream a path, one JSON line per message
  exec PATH <json>|-              send an operation to a path, or one per line of stdin with -

A running client reads the settings file again by itself. Run `tickbrew control <command> --help`.";

const ADMIN_EXIT: &str = "exit codes:
  0 success    1 the file could not be read or written    2 usage error
  3 refused: the file is invalid, the agent exists already or does not exist; nothing was changed";

const USE_OPTIONS: &str = "options:
  --client <pid>    the client to use, when several are running
  --output <file>   with read client:/screen/frame: write the PNG there, with mode 0600 and never over a file, and
                    print the rest of the answer without it
  -h, --help        show this help

The token is read from $TICKBREW_AGENT_TOKEN, never from an argument. The client is found by its socket,
$XDG_RUNTIME_DIR/tickbrew/client-<pid>.sock. An error of the client is printed on stderr as
{\"error\":{\"code\":...,\"message\":...}}.

exit codes:
  0 success    1 the connection was lost    2 usage error, or several clients and no --client
  3 refused (invalid, forbidden, conflict, unsupported, or a token the client does not accept)
  4 not done: no client, or it answered unavailable or rate_limited";

fn help(command: &str) -> String {
    match command {
        "agent" => "usage: tickbrew control agent add NAME\n       tickbrew control agent remove NAME\n       \
                    tickbrew control agent list\n\nRun `tickbrew control agent <command> --help`."
            .to_owned(),
        "agent add" => format!(
            "usage: tickbrew control agent add NAME\n\nAdd an agent with no rights and print its token, alone on \
             stdout. It is shown only once; only its digest is kept.\nGive it to the agent in ${TOKEN_VARIABLE}. \
             NAME is 1 or more of a-z, 0-9 and '-', starting with a letter; \"user\" is reserved.\n\n{ADMIN_EXIT}"
        ),
        "agent remove" => format!(
            "usage: tickbrew control agent remove NAME\n\nRemove an agent. A running client closes its \
             connections.\n\n{ADMIN_EXIT}"
        ),
        "agent list" => format!(
            "usage: tickbrew control agent list\n\nPrint one JSON line per agent with its rights on every module: \
             {{\"agent\":...,\"modules\":{{...}}}}.\n\n{ADMIN_EXIT}"
        ),
        "grant" => format!(
            "usage: tickbrew control grant NAME MODULE RIGHTS\n\nSet exactly these rights of an agent on a module. \
             RIGHTS has the form rwx, with '-' for a right it does not have (r--, rw-, --x, ---):\nr read and \
             watch, w change the module, x an action with an effect outside the client.\nx on clx also needs the \
             client to run with --control-clx.\nMODULE is one of {}.\n\n{ADMIN_EXIT}",
            modules()
        ),
        "revoke" => format!(
            "usage: tickbrew control revoke NAME [MODULE]\n\nRemove every right of an agent on MODULE, or on every \
             module. MODULE is one of {}.\n\n{ADMIN_EXIT}",
            modules()
        ),
        "read" => format!(
            "usage: tickbrew control read [options] PATH\n\nPrint what a path of a running client has now, as one \
             JSON line. `client:/` lists what the agent may use.\n\n{USE_OPTIONS}"
        ),
        "watch" => format!(
            "usage: tickbrew control watch [options] PATH\n\nPrint the present state of a path and then each change, \
             one JSON line per message. It ends with {{\"closed\":\"<reason>\"}}\n(exit 3 for grant_revoked, \
             1 for lagged, which means changes were lost, otherwise 0), or with exit 0 at SIGINT.\n\n{USE_OPTIONS}"
        ),
        "exec" => format!(
            "usage: tickbrew control exec [options] PATH <json>|-\n\nSend an operation, a JSON object with its \
             \"op\", and print the answer as one JSON line. Nothing is ever sent twice. Without\nan answer, or at \
             SIGINT after it was sent, the outcome is unknown: {{\"state\":\"unknown\",\"path\":...}} and exit 5.\nFor \
             the confirmation of the panic close the verdict is in the exit code too: 5 unknown outcome,\n6 not \
             everything closed, 3 refused, 4 nothing sent or the engine could not take it.\n\nWith - each line of \
             stdin is one body, all on one connection, each sent after the answer of the one before\nwas printed, \
             until the end of stdin. Each body has one line on stdout: its answer, {{\"error\":...}} (a line \
             that\nis no JSON object has the code usage), or a state, unknown or not_sent when the connection was \
             lost.\nThe exit code is that of the last body, or 5 when an outcome stayed unknown.\n\n{PANIC_CLOSE}\n\n\
             {USE_OPTIONS}"
        ),
        _ => format!("{HELP}\n\n{PANIC_CLOSE}"),
    }
}

fn modules() -> String {
    ControlModule::ALL.map(ControlModule::as_str).join(", ")
}

#[derive(Default)]
struct Parsed {
    words: Vec<String>,
    client: Option<u32>,
    output: Option<PathBuf>,
    help: bool,
}

/// Messages here never repeat an argument: a token given by mistake must not be printed.
fn parse(args: Vec<OsString>) -> Result<Parsed, String> {
    let mut parsed = Parsed::default();
    let mut args = args.into_iter().map(|arg| {
        arg.into_string()
            .map_err(|_| "an argument is not valid UTF-8".to_owned())
    });
    let mut only_words = false;
    while let Some(arg) = args.next() {
        let arg = arg?;
        // Rights such as `--x` or `---` look like options.
        let rights = parsed.words.len() == 3
            && parsed.words[0] == "grant"
            && ControlRights::parse(&arg).is_ok();
        if only_words || rights || arg == "-" || !arg.starts_with('-') {
            parsed.words.push(arg);
            continue;
        }
        let (name, inline) = match arg.split_once('=') {
            Some((name, value)) => (name, Some(value.to_owned())),
            None => (arg.as_str(), None),
        };
        let mut value = || match &inline {
            Some(value) => Ok(value.clone()),
            None => args
                .next()
                .unwrap_or_else(|| Err(format!("{name} needs a value"))),
        };
        match name {
            "--" => only_words = true,
            "-h" | "--help" => parsed.help = true,
            "--client" => {
                parsed.client = Some(
                    value()?
                        .parse()
                        .map_err(|_| "--client takes a process id".to_owned())?,
                );
            }
            "--output" => parsed.output = Some(PathBuf::from(value()?)),
            "--token" => {
                return Err(format!(
                    "tokens are never accepted as an argument; set {TOKEN_VARIABLE}"
                ));
            }
            _ => return Err("unknown option".to_owned()),
        }
    }
    Ok(parsed)
}

fn usage_error(message: &str) -> i32 {
    eprintln!("tickbrew control: {message}\nrun `tickbrew control --help`");
    USAGE
}

pub fn main(args: Vec<OsString>) -> i32 {
    let parsed = match parse(args) {
        Ok(parsed) => parsed,
        Err(message) => return usage_error(&message),
    };
    let words: Vec<&str> = parsed.words.iter().map(String::as_str).collect();
    if parsed.help {
        let command = match words.as_slice() {
            ["agent", verb @ ("add" | "remove" | "list"), ..] => format!("agent {verb}"),
            [command, ..] => (*command).to_owned(),
            [] => String::new(),
        };
        // A closed stdout (`| head -0`) ends quietly.
        let _ = out_line(&help(&command));
        return OK;
    }
    #[cfg(not(unix))]
    {
        eprintln!("tickbrew control: not supported on this system");
        TRANSPORT
    }
    #[cfg(unix)]
    match words.as_slice() {
        _ if parsed.output.is_some() && words != ["read", FRAME] => {
            usage_error(&format!("--output is only for read {FRAME}"))
        }
        ["read" | "watch" | "exec", ..] => use_client(&parsed),
        _ if parsed.client.is_some() => usage_error("--client is only for read, watch and exec"),
        _ => match administer(&words) {
            Ok(code) => code,
            Err(Failure::Usage(message)) => usage_error(&message),
            Err(Failure::Settings(error)) => {
                eprintln!("tickbrew control: {error}");
                match error {
                    SettingsError::Invalid(_)
                    | SettingsError::AgentAlreadyExists(_)
                    | SettingsError::AgentNotFound(_) => REFUSED,
                    SettingsError::Unsupported | SettingsError::Io(_) => TRANSPORT,
                }
            }
        },
    }
}

enum Failure {
    Usage(String),
    Settings(SettingsError),
}

impl From<SettingsError> for Failure {
    fn from(error: SettingsError) -> Self {
        Self::Settings(error)
    }
}

fn agent_name(raw: &str) -> Result<AgentName, Failure> {
    AgentName::parse(raw).map_err(|e| Failure::Usage(e.to_string()))
}

fn module(raw: &str) -> Result<ControlModule, Failure> {
    ControlModule::from_name(raw)
        .ok_or_else(|| Failure::Usage(format!("unknown module; one of {}", modules())))
}

fn settings_file() -> Result<ControlSettingsFile, Failure> {
    default_settings_path(
        std::env::var_os("XDG_CONFIG_HOME").as_deref(),
        std::env::var_os("HOME").as_deref(),
    )
    .map(ControlSettingsFile::new)
    .map_err(|e| Failure::Usage(e.to_string()))
}

fn administer(words: &[&str]) -> Result<i32, Failure> {
    match words {
        ["agent", "add", name] => return add(&settings_file()?, &agent_name(name)?),
        ["agent", "remove", name] => settings_file()?.remove_agent(&agent_name(name)?)?,
        ["agent", "list"] => return list(&settings_file()?),
        ["grant", name, on, rights] => {
            let rights = ControlRights::parse(rights).map_err(|e| Failure::Usage(e.to_string()))?;
            settings_file()?.set_module_rights(&agent_name(name)?, module(on)?, rights)?;
        }
        ["revoke", name] => settings_file()?.revoke(&agent_name(name)?, None)?,
        ["revoke", name, on] => {
            settings_file()?.revoke(&agent_name(name)?, Some(module(on)?))?;
        }
        _ => return Err(Failure::Usage("unknown or incomplete command".to_owned())),
    }
    Ok(OK)
}

fn add(file: &ControlSettingsFile, name: &AgentName) -> Result<i32, Failure> {
    #[cfg(unix)]
    if stdout_is_closed() {
        eprintln!("tickbrew control: stdout is closed, the token would be lost; nothing was added");
        return Ok(TRANSPORT);
    }
    let token = file.add_agent(name)?;
    let mut stdout = std::io::stdout().lock();
    if let Err(e) =
        std::io::Write::write_all(&mut stdout, format!("{}\n", token.as_str()).as_bytes())
            .and_then(|()| std::io::Write::flush(&mut stdout))
    {
        match file.remove_agent(name) {
            Ok(()) => eprintln!(
                "tickbrew control: the token of agent {name} could not be written ({e}); the agent was removed"
            ),
            Err(remove) => eprintln!(
                "tickbrew control: the token of agent {name} could not be written ({e}), and the agent could not \
                 be removed ({remove}); remove it with `tickbrew control agent remove {name}`"
            ),
        }
        return Ok(TRANSPORT);
    }
    eprintln!(
        "Agent {name} added with no rights. Its token is shown only now: give it to the agent in \
         {TOKEN_VARIABLE},\nthen grant rights with `tickbrew control grant {name} MODULE RIGHTS`."
    );
    Ok(OK)
}

/// A program that is started with stdout closed finds /dev/null there, opened to read and write; a redirection to
/// /dev/null opens it only to write.
#[cfg(unix)]
fn stdout_is_closed() -> bool {
    use rustix::fs::{OFlags, fcntl_getfl, fstat, stat};
    let stdout = std::io::stdout();
    let (Ok(out), Ok(null), Ok(flags)) = (fstat(&stdout), stat("/dev/null"), fcntl_getfl(&stdout))
    else {
        return true;
    };
    out.st_rdev == null.st_rdev
        && out.st_mode == null.st_mode
        && flags & OFlags::RWMODE == OFlags::RDWR
}

fn list(file: &ControlSettingsFile) -> Result<i32, Failure> {
    let settings = match file.load()?.load {
        SettingsLoad::Missing => return Ok(OK),
        SettingsLoad::Invalid(reason) => return Err(SettingsError::Invalid(reason).into()),
        SettingsLoad::Loaded(settings) => settings,
    };
    for (name, grant) in settings.grants() {
        let rights: Map<String, Value> = ControlModule::ALL
            .iter()
            .map(|module| {
                (
                    module.as_str().to_owned(),
                    grant.rights(*module).as_str().into(),
                )
            })
            .collect();
        let line = json!({"agent": name.as_str(), "modules": rights});
        if let Err(code) = out_line(&line.to_string()) {
            return Ok(code);
        }
    }
    Ok(OK)
}

#[cfg(unix)]
fn use_client(parsed: &Parsed) -> i32 {
    let (verb, path, body) = match parsed.words.as_slice() {
        [verb, path] if verb != "exec" => (verb.as_str(), path.as_str(), Some(json!({}))),
        [verb, path, body] if verb == "exec" && body == "-" => (verb.as_str(), path.as_str(), None),
        [verb, path, body] if verb == "exec" => match serde_json::from_str::<Value>(body) {
            Ok(body) if body.is_object() => (verb.as_str(), path.as_str(), Some(body)),
            _ => return usage_error("the body must be a JSON object"),
        },
        _ => return usage_error("expected read PATH, watch PATH or exec PATH <json>|-"),
    };
    let token = match std::env::var(TOKEN_VARIABLE) {
        Ok(token) if !token.is_empty() => token,
        _ => return usage_error(&format!("set the token of the agent in {TOKEN_VARIABLE}")),
    };
    // Before anything is asked: the client would take a picture that has no place.
    if let Some(output) = &parsed.output
        && std::fs::symlink_metadata(output).is_ok()
    {
        return usage_error("--output never writes over a file, and that one exists");
    }
    connect::run(connect::Call {
        output: parsed.output.as_deref(),
        verb,
        path,
        body,
        token: &token,
        client: parsed.client,
    })
}
