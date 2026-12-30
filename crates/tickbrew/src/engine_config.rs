//! `tickbrew engine-config`: writes the part of a configuration that the engine reads, for an engine that no
//! server starts (`docs/engine-outlives-gateway.md` § Without the guard).
//!
//! The file is the one `serve` writes for its own engine. It is written anew next to its place and renamed
//! onto it, so who reads it sees the old one or the new one whole. No message says a value of the
//! configuration.

use std::{
    ffi::OsString,
    io::{self, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use anyhow::anyhow;
use tickbrew::health::{find_io_error, parent_of, split_option};
use tickbrew_gateway::config::Config;

use crate::serve::{ServeError, classify_permanent_or_io};

const USAGE: &str = "usage: tickbrew engine-config --config <file> --output <path>

Write the part of a configuration that the engine reads, for an engine that no server starts: the accounts,
the instruments and the engine's settings; never users, tokens, administrators or owners. It is what
`tickbrew serve --config` writes for its own engine. The file has mode 0600 and is replaced as a whole.
An output that opens the same file as --config is refused.

  --config <file>  the configuration of the server
  --output <path>  where to write it; a symbolic link there is replaced, not followed

exit status:
  0 written
  1 a passing failure (no space left, an I/O error)
  2 wrong arguments or configuration, or a directory that is missing or not writable";

#[derive(Debug)]
struct Options {
    config: PathBuf,
    output: PathBuf,
}

/// What the command line asks for.
enum Parsed {
    Help,
    Run(Options),
}

fn parse(args: Vec<OsString>) -> Result<Parsed, String> {
    let (mut config, mut output) = (None, None);
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let (flag, inline) = split_option(&arg);
        let name = flag.to_string_lossy().into_owned();
        let option: &mut Option<PathBuf> = match name.as_str() {
            "-h" | "--help" if inline.is_none() => return Ok(Parsed::Help),
            "--config" => &mut config,
            "--output" => &mut output,
            _ => return Err(format!("unknown argument {:?}", arg.to_string_lossy())),
        };
        let value = inline
            .or_else(|| it.next())
            .filter(|value| !value.is_empty());
        *option = Some(value.ok_or_else(|| format!("{name} needs a value"))?.into());
    }
    Ok(Parsed::Run(Options {
        config: config.ok_or("--config is required")?,
        output: output.ok_or("--output is required")?,
    }))
}

pub fn main(args: Vec<OsString>) -> i32 {
    let options = match parse(args) {
        Ok(Parsed::Run(options)) => options,
        // A closed stdout (`| head -0`) ends quietly; `println!` would panic.
        Ok(Parsed::Help) => return crate::client::out_line(USAGE).err().unwrap_or(0),
        Err(e) => {
            eprintln!("tickbrew engine-config: {e}\n{USAGE}");
            return 2;
        }
    };
    match run(&options) {
        Ok(()) => {
            // The work is done: a closed stdout does not change how it ended.
            let _ = crate::client::out_line(&format!(
                "wrote the engine's configuration to {}",
                options.output.display()
            ));
            0
        }
        Err(e) => {
            eprintln!("tickbrew engine-config: {:#}", e.error());
            e.code()
        }
    }
}

fn run(options: &Options) -> Result<(), ServeError> {
    // Read as `serve` reads it. The socket is the Gateway's own matter and is no part of the engine's.
    let mut config = Config::dev(PathBuf::new());
    config
        .load_file(&options.config)
        .map_err(|e| without_values(&options.config, e))?;
    let output = &options.output;
    if std::fs::symlink_metadata(output).is_ok_and(|meta| meta.is_dir()) {
        return Err(ServeError::Permanent(anyhow!(
            "{} is a directory",
            output.display()
        )));
    }
    if same_file(&options.config, output) {
        return Err(ServeError::Permanent(anyhow!(
            "{} is the configuration itself",
            output.display()
        )));
    }
    replace(output, config.engine_config_json().as_bytes()).map_err(|e| {
        classify_permanent_or_io(
            anyhow::Error::new(e).context(format!("cannot write {}", output.display())),
        )
    })
}

/// True when both paths exist and open the same file (same device and inode), following symbolic links.
fn same_file(a: &Path, b: &Path) -> bool {
    let (Ok(a), Ok(b)) = (std::fs::metadata(a), std::fs::metadata(b)) else {
        return false;
    };
    (a.dev(), a.ino()) == (b.dev(), b.ino())
}

/// Why the configuration was not taken, without any value of it: the parser and the rules quote what they
/// found, tokens included.
fn without_values(file: &Path, error: anyhow::Error) -> ServeError {
    let name = file.display();
    let said = if let Some(io) = find_io_error(&error) {
        format!("cannot read {name}: {io}")
    } else if let Some(at) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<serde_json::Error>())
    {
        format!(
            "{name} is not a configuration (line {}, column {}); `tickbrew serve` with that file says why",
            at.line(),
            at.column()
        )
    } else {
        format!(
            "{name} breaks a rule of the configuration; `tickbrew serve` with that file says which"
        )
    };
    // Only the status is taken from the error: none of its text is told.
    match classify_permanent_or_io(error) {
        ServeError::Permanent(_) => ServeError::Permanent(anyhow!(said)),
        ServeError::Transient(_) => ServeError::Transient(anyhow!(said)),
    }
}

/// Puts `bytes` at `path` as a new file of mode 0600, renamed onto whatever file or link is there. Nothing
/// new is left when it fails.
fn replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let nanos = std::time::UNIX_EPOCH
        .elapsed()
        .map_or(0, |since| since.as_nanos());
    let new = parent_of(path).join(format!(".engine-config.{}.{nanos}.tmp", std::process::id()));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&new)?;
    let done = file
        // Whatever the mask took away, before anything is in it.
        .set_permissions(std::fs::Permissions::from_mode(0o600))
        .and_then(|()| file.write_all(bytes))
        .and_then(|()| file.sync_all())
        .and_then(|()| std::fs::rename(&new, path));
    if done.is_err() {
        let _ = std::fs::remove_file(&new);
    }
    done
}
