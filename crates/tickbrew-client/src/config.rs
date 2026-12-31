use std::{
    env::VarError,
    ffi::OsString,
    path::{Path, PathBuf},
};

pub const DEFAULT_SERVER: &str = "http://127.0.0.1:7600";

pub const USAGE: &str = "\
Usage: tickbrew-client [OPTIONS]

Options:
  --server <url>      Gateway URL (default $TICKBREW_SERVER, else http://127.0.0.1:7600)
  --workspace <file>  Local workspace JSON file path
  --control           Open the control channel for agents: a local socket, with the rights of control.json
  --control-clx       With --control, let an agent with x on clx confirm the panic close in this run
  -h, --help          Show this help message

Environment:
  TICKBREW_SERVER     Default Gateway URL when --server is not given
  TICKBREW_TOKEN      Bearer token (kept in memory only; never accepted as an argument)
  XDG_RUNTIME_DIR     Where --control makes its socket: tickbrew/client-<pid>.sock
  XDG_CONFIG_HOME     Where control.json is read (default ~/.config)
  XDG_STATE_HOME      Where control.jsonl records what agents did (default ~/.local/state)
";

/// What the command line asks for: the configuration of the client and whether it opens the control channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandLine {
    pub config: CliConfig,
    pub control: bool,
    /// Only with `control`: an agent with `x` on `clx` may confirm the panic close.
    pub control_clx: bool,
}

#[derive(Clone, PartialEq, Eq)]
pub struct CliConfig {
    pub server: String,
    pub token: Option<String>,
    pub workspace_path: Option<PathBuf>,
    pub help: bool,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            server: DEFAULT_SERVER.to_owned(),
            token: None,
            workspace_path: None,
            help: false,
        }
    }
}

impl std::fmt::Debug for CliConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CliConfig")
            .field("server", &self.server)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("workspace_path", &self.workspace_path)
            .field("help", &self.help)
            .finish()
    }
}

fn split_option(arg: &OsString) -> (String, Option<OsString>) {
    let text = arg.to_string_lossy();
    if let Some((name, val)) = text.split_once('=') {
        (name.to_owned(), Some(OsString::from(val)))
    } else {
        (text.into_owned(), None)
    }
}

/// The configuration of [`parse_command_line`], without the options of the control channel.
pub fn parse_args<I, F>(args: I, env: F) -> Result<CliConfig, String>
where
    I: IntoIterator<Item = OsString>,
    F: Fn(&str) -> Result<String, VarError>,
{
    parse_command_line(args, env).map(|line| line.config)
}

pub fn parse_command_line<I, F>(args: I, env: F) -> Result<CommandLine, String>
where
    I: IntoIterator<Item = OsString>,
    F: Fn(&str) -> Result<String, VarError>,
{
    let mut control = false;
    let mut control_clx = false;
    let mut server_arg: Option<String> = None;
    let mut workspace_path: Option<PathBuf> = None;
    let mut help = false;

    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        let (name, inline) = split_option(&arg);
        let next_value = |iter: &mut I::IntoIter| {
            inline
                .clone()
                .or_else(|| iter.next())
                .ok_or_else(|| format!("{name} requires a value"))
        };
        match name.as_str() {
            "-h" | "--help" => help = true,
            "--control" if inline.is_none() => control = true,
            "--control-clx" if inline.is_none() => control_clx = true,
            "--token" => {
                return Err(
                    "tokens are never accepted as an argument; set TICKBREW_TOKEN".to_owned(),
                );
            }
            "--server" => {
                let value = next_value(&mut iter)?
                    .into_string()
                    .map_err(|_| "--server value is not valid UTF-8".to_owned())?;
                server_arg = Some(value);
            }
            "--workspace" => {
                workspace_path = Some(PathBuf::from(next_value(&mut iter)?));
            }
            _ => return Err(format!("unknown option {}", arg.to_string_lossy())),
        }
    }

    if control_clx && !control {
        return Err("--control-clx needs --control".to_owned());
    }

    let server = match server_arg {
        Some(s) => s,
        None => match env("TICKBREW_SERVER") {
            Ok(s) if !s.trim().is_empty() => s.trim().to_owned(),
            Ok(_) | Err(VarError::NotPresent) => DEFAULT_SERVER.to_owned(),
            Err(VarError::NotUnicode(_)) => {
                return Err("TICKBREW_SERVER is not valid UTF-8".to_owned());
            }
        },
    };

    let token = match env("TICKBREW_TOKEN") {
        Ok(t) if !t.is_empty() => Some(t),
        Ok(_) | Err(VarError::NotPresent) => None,
        Err(VarError::NotUnicode(_)) => {
            return Err("TICKBREW_TOKEN is not valid UTF-8".to_owned());
        }
    };

    Ok(CommandLine {
        config: CliConfig {
            server,
            token,
            workspace_path,
            help,
        },
        control,
        control_clx,
    })
}

pub fn config_base_dir<F>(env: &F) -> Option<PathBuf>
where
    F: Fn(&str) -> Result<String, VarError>,
{
    #[cfg(target_os = "windows")]
    {
        if let Ok(appdata) = env("APPDATA")
            && !appdata.is_empty()
        {
            return Some(PathBuf::from(appdata));
        }
        None
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(home) = env("HOME")
            && !home.is_empty()
        {
            return Some(Path::new(&home).join("Library").join("Application Support"));
        }
        None
    }
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    {
        if let Ok(xdg) = env("XDG_CONFIG_HOME")
            && !xdg.is_empty()
            && Path::new(&xdg).is_absolute()
        {
            return Some(PathBuf::from(xdg));
        }
        if let Ok(home) = env("HOME")
            && !home.is_empty()
        {
            return Some(Path::new(&home).join(".config"));
        }
        None
    }
}
