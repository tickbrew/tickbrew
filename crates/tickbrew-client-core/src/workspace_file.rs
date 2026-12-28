//! Local workspace file persistence until the Gateway stores the document.

use std::{
    fmt,
    fs::{File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

use uuid::Uuid;

use crate::{WORKSPACE_SCHEMA, Workspace, WorkspaceError};

#[derive(Debug)]
pub enum WorkspaceFileError {
    InvalidPath(String),
    Invalid(WorkspaceError),
    NewerSchema {
        schema: u64,
        supported: u64,
    },
    Conflict {
        expected: Option<u64>,
        actual: Option<u64>,
    },
    Io(io::Error),
}

impl fmt::Display for WorkspaceFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPath(msg) => write!(f, "invalid workspace file path: {msg}"),
            Self::Invalid(err) => write!(f, "{err}"),
            Self::NewerSchema { schema, supported } => write!(
                f,
                "workspace schema {schema} is newer than supported schema {supported}; saving is refused"
            ),
            Self::Conflict { expected, actual } => write!(
                f,
                "workspace file conflict: expected revision {expected:?}, found {actual:?} on disk"
            ),
            Self::Io(err) => write!(f, "workspace file I/O error: {err}"),
        }
    }
}

impl std::error::Error for WorkspaceFileError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceLoad {
    Missing,
    Loaded(Workspace),
    NewerSchema(Workspace),
    MovedAside { moved_to: PathBuf, reason: String },
}

#[derive(Debug)]
pub struct WorkspaceFile {
    path: PathBuf,
    known_revision: Option<u64>,
    loaded_newer_schema: Option<u64>,
}

impl WorkspaceFile {
    pub fn load(path: impl Into<PathBuf>) -> Result<(Self, WorkspaceLoad), WorkspaceFileError> {
        let path = path.into();
        if path.file_name().is_none() {
            return Err(WorkspaceFileError::InvalidPath(format!(
                "{}: path must have a file name",
                path.display()
            )));
        }

        let parent = parent_dir(&path);
        if !parent.exists() {
            return Ok((
                Self {
                    path,
                    known_revision: None,
                    loaded_newer_schema: None,
                },
                WorkspaceLoad::Missing,
            ));
        }

        let _lock = acquire_lock(&path).map_err(WorkspaceFileError::Io)?;
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Ok((
                    Self {
                        path,
                        known_revision: None,
                        loaded_newer_schema: None,
                    },
                    WorkspaceLoad::Missing,
                ));
            }
            Err(err) => return Err(WorkspaceFileError::Io(err)),
        };

        match parse_document(&bytes) {
            Ok(doc) if doc.schema > WORKSPACE_SCHEMA => {
                let revision = doc.revision;
                let schema = doc.schema;
                Ok((
                    Self {
                        path,
                        known_revision: Some(revision),
                        loaded_newer_schema: Some(schema),
                    },
                    WorkspaceLoad::NewerSchema(doc),
                ))
            }
            Ok(doc) => {
                let revision = doc.revision;
                Ok((
                    Self {
                        path,
                        known_revision: Some(revision),
                        loaded_newer_schema: None,
                    },
                    WorkspaceLoad::Loaded(doc),
                ))
            }
            Err(reason) => {
                let moved_to = move_aside(&path).map_err(WorkspaceFileError::Io)?;
                sync_dir(parent);
                Ok((
                    Self {
                        path,
                        known_revision: None,
                        loaded_newer_schema: None,
                    },
                    WorkspaceLoad::MovedAside { moved_to, reason },
                ))
            }
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn revision(&self) -> Option<u64> {
        self.known_revision
    }

    pub fn is_read_only(&self) -> bool {
        self.loaded_newer_schema.is_some()
    }

    pub fn save(&mut self, workspace: &Workspace) -> Result<(), WorkspaceFileError> {
        if let Some(schema) = self.loaded_newer_schema {
            return Err(WorkspaceFileError::NewerSchema {
                schema,
                supported: WORKSPACE_SCHEMA,
            });
        }
        if workspace.schema > WORKSPACE_SCHEMA {
            return Err(WorkspaceFileError::NewerSchema {
                schema: workspace.schema,
                supported: WORKSPACE_SCHEMA,
            });
        }
        workspace.validate().map_err(WorkspaceFileError::Invalid)?;

        let mut bytes = serde_json::to_vec_pretty(workspace)
            .map_err(|e| WorkspaceFileError::Invalid(WorkspaceError::Invalid(e.to_string())))?;
        bytes.push(b'\n');

        let parent = parent_dir(&self.path);
        if !parent.exists() {
            std::fs::create_dir_all(parent).map_err(WorkspaceFileError::Io)?;
        }

        let _lock = acquire_lock(&self.path).map_err(WorkspaceFileError::Io)?;

        match std::fs::read(&self.path) {
            Ok(disk_bytes) => {
                let disk_doc = serde_json::from_slice::<Workspace>(&disk_bytes).map_err(|_| {
                    WorkspaceFileError::Conflict {
                        expected: self.known_revision,
                        actual: None,
                    }
                })?;
                if disk_doc.schema > WORKSPACE_SCHEMA {
                    return Err(WorkspaceFileError::NewerSchema {
                        schema: disk_doc.schema,
                        supported: WORKSPACE_SCHEMA,
                    });
                }
                if self.known_revision != Some(disk_doc.revision) {
                    return Err(WorkspaceFileError::Conflict {
                        expected: self.known_revision,
                        actual: Some(disk_doc.revision),
                    });
                }
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                if self.known_revision.is_some() {
                    return Err(WorkspaceFileError::Conflict {
                        expected: self.known_revision,
                        actual: None,
                    });
                }
            }
            Err(err) => return Err(WorkspaceFileError::Io(err)),
        }

        let tmp = temp_path(&self.path);
        let write_result = (|| -> io::Result<()> {
            let mut opts = OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut file = opts.open(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            // Close the temporary file handle before renaming (required on Windows).
            drop(file);
            std::fs::rename(&tmp, &self.path)?;
            Ok(())
        })();

        if let Err(err) = write_result {
            let _ = std::fs::remove_file(&tmp);
            return Err(WorkspaceFileError::Io(err));
        }

        sync_dir(parent);
        self.known_revision = Some(workspace.revision);
        Ok(())
    }
}

fn parse_document(bytes: &[u8]) -> Result<Workspace, String> {
    let doc: Workspace = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    if doc.schema == 0 {
        return Err("schema: must be at least 1".to_owned());
    }
    if doc.schema > WORKSPACE_SCHEMA {
        return Ok(doc);
    }
    doc.validate().map_err(|e| e.to_string())?;
    Ok(doc)
}

fn parent_dir(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn append_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn temp_path(path: &Path) -> PathBuf {
    append_suffix(path, &format!(".{}.tmp", Uuid::new_v4()))
}

fn acquire_lock(path: &Path) -> io::Result<File> {
    let lock_path = append_suffix(path, ".lock");
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(&lock_path)?;
    loop {
        match file.lock() {
            Ok(()) => return Ok(file),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

fn move_aside(path: &Path) -> io::Result<PathBuf> {
    for n in 1..=1000_u32 {
        let candidate = append_suffix(path, &format!(".corrupt-{n}"));
        if try_move_without_overwrite(path, &candidate)? {
            return Ok(candidate);
        }
    }
    loop {
        let candidate = append_suffix(path, &format!(".corrupt-{}", Uuid::new_v4()));
        if try_move_without_overwrite(path, &candidate)? {
            return Ok(candidate);
        }
    }
}

fn try_move_without_overwrite(src: &Path, dst: &Path) -> io::Result<bool> {
    match std::fs::symlink_metadata(dst) {
        Ok(_) => return Ok(false),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }

    match std::fs::hard_link(src, dst) {
        Ok(()) => {
            std::fs::remove_file(src)?;
            Ok(true)
        }
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(_) => {
            // Fallback for filesystems without hard links (safe under the exclusive lock file).
            match std::fs::symlink_metadata(dst) {
                Ok(_) => Ok(false),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    std::fs::rename(src, dst)?;
                    Ok(true)
                }
                Err(err) => Err(err),
            }
        }
    }
}

fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    {
        let _ = File::open(dir).and_then(|d| d.sync_all());
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
}
