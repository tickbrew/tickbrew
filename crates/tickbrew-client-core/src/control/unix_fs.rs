//! Unix file, directory, symlink, ownership, mode, and lock checks using `rustix`.
//!
//! All ownership, file-type, link-count, and permission checks run on the opened file descriptor
//! (`fstat`), never on a path before open.

use std::{
    ffi::OsStr,
    fs::{DirBuilder, File, TryLockError},
    io,
    os::{
        fd::{BorrowedFd, OwnedFd},
        unix::fs::DirBuilderExt,
    },
    path::Path,
};

use rustix::{
    fs::{AtFlags, FileType, Mode, OFlags, Stat, fstat, open, openat, statat},
    io::Errno,
    process::geteuid,
};

use crate::workspace_file::lock_file_exclusive;

#[derive(Debug)]
pub(crate) enum FsCheckError {
    Invalid(String),
    Io(io::Error),
}

#[allow(clippy::unnecessary_cast)]
fn mode_bits(mode: rustix::fs::RawMode) -> u32 {
    mode as u32
}

/// Validates an opened directory descriptor: directory, owned by `expected_uid`, not writable by group or others.
pub(crate) fn validate_dir_stat(stat: &Stat, expected_uid: u32, label: &str) -> Result<(), String> {
    if FileType::from_raw_mode(stat.st_mode) != FileType::Directory {
        return Err(format!("{label} directory is not a directory"));
    }
    if stat.st_uid != expected_uid {
        return Err(format!(
            "{label} directory is not owned by the current user"
        ));
    }
    let perms = mode_bits(stat.st_mode) & 0o7777;
    if (perms & 0o022) != 0 {
        return Err(format!(
            "{label} directory has mode {perms:04o}; group and others must not be able to write to it"
        ));
    }
    Ok(())
}

/// Validates an opened file descriptor: regular file, not a hard link, owned by `expected_uid`, mode not wider than `0600`.
pub(crate) fn validate_file_stat(
    stat: &Stat,
    expected_uid: u32,
    label: &str,
) -> Result<(), String> {
    if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
        return Err(format!("{label} must be a regular file"));
    }
    if stat.st_nlink != 1 {
        return Err(format!("{label} must not be a link"));
    }
    if stat.st_uid != expected_uid {
        return Err(format!("{label} is not owned by the current user"));
    }
    let perms = mode_bits(stat.st_mode) & 0o7777;
    if (perms & !0o600) != 0 {
        return Err(format!(
            "{label} has mode {perms:04o}; mode must not be wider than 0600"
        ));
    }
    Ok(())
}

fn current_uid() -> u32 {
    geteuid().as_raw()
}

fn is_symlink_errno(err: Errno) -> bool {
    err == Errno::LOOP
}

/// Opens an existing parent directory without following symlinks and validates it via `fstat`.
///
/// Returns `Ok(None)` when the directory does not exist.
pub(crate) fn open_existing_dir(
    parent: &Path,
    label: &str,
) -> Result<Option<(OwnedFd, Stat)>, FsCheckError> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = match open(parent, flags, Mode::empty()) {
        Ok(fd) => fd,
        Err(Errno::NOENT) => return Ok(None),
        Err(err) if is_symlink_errno(err) => {
            return Err(FsCheckError::Invalid(format!(
                "{label} directory must not be a symbolic link"
            )));
        }
        Err(Errno::NOTDIR) => {
            return Err(FsCheckError::Invalid(format!(
                "{label} parent path is not a directory"
            )));
        }
        Err(Errno::ACCESS | Errno::PERM) => {
            return Err(FsCheckError::Invalid(format!(
                "{label} directory is not accessible to the current user"
            )));
        }
        Err(err) => return Err(FsCheckError::Io(err.into())),
    };

    let stat = fstat(&fd).map_err(|e| FsCheckError::Io(e.into()))?;
    validate_dir_stat(&stat, current_uid(), label).map_err(FsCheckError::Invalid)?;
    Ok(Some((fd, stat)))
}

/// Opens an existing parent directory or creates it (mode `0700`) if missing, then validates via `fstat`.
pub(crate) fn ensure_private_dir(
    parent: &Path,
    label: &str,
) -> Result<(OwnedFd, Stat), FsCheckError> {
    if let Some(opened) = open_existing_dir(parent, label)? {
        return Ok(opened);
    }

    match DirBuilder::new().mode(0o700).recursive(true).create(parent) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
        Err(err) => return Err(FsCheckError::Io(err)),
    }

    open_existing_dir(parent, label)?.ok_or_else(|| {
        FsCheckError::Io(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{label} directory vanished after creation"),
        ))
    })
}

fn describe_inaccessible_file(dir_fd: BorrowedFd<'_>, file_name: &OsStr, label: &str) -> String {
    if let Ok(stat) = statat(dir_fd, file_name, AtFlags::SYMLINK_NOFOLLOW) {
        let ftype = FileType::from_raw_mode(stat.st_mode);
        if ftype == FileType::Symlink {
            return format!("{label} must not be a symbolic link");
        }
        if ftype != FileType::RegularFile {
            return format!("{label} must be a regular file");
        }
        if stat.st_uid != current_uid() {
            return format!("{label} is not owned by the current user");
        }
    }
    format!("{label} is not accessible to the current user")
}

/// How many times a name is opened while it is given another file, before that is said.
const OPENS: usize = 16;

/// Opens a file with `open` and checks what was opened. A link count of zero says that the file that was opened has
/// no name any more: an atomic replacement put another one there between `openat` and `fstat`, so the name is opened
/// again. Every other count but one is a hard link and is refused at once.
fn open_checked(
    label: &str,
    mut open: impl FnMut() -> Result<OwnedFd, FsCheckError>,
) -> Result<(OwnedFd, Stat), FsCheckError> {
    for _ in 0..OPENS {
        let fd = open()?;
        let stat = fstat(&fd).map_err(|e| FsCheckError::Io(e.into()))?;
        if stat.st_nlink != 0 {
            validate_file_stat(&stat, current_uid(), label).map_err(FsCheckError::Invalid)?;
            return Ok((fd, stat));
        }
    }
    Err(FsCheckError::Invalid(format!(
        "{label} kept being replaced while it was opened"
    )))
}

/// Opens an existing regular file under `dir_fd` without following symlinks and checks `fstat`.
///
/// Returns `Ok(None)` when the file does not exist.
pub(crate) fn open_existing_regular_file(
    dir_fd: BorrowedFd<'_>,
    file_name: &OsStr,
    label: &str,
) -> Result<Option<(File, Stat)>, FsCheckError> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let opened = open_checked(label, || {
        match openat(dir_fd, file_name, flags, Mode::empty()) {
            Ok(fd) => Ok(fd),
            Err(err) if is_symlink_errno(err) => Err(FsCheckError::Invalid(format!(
                "{label} must not be a symbolic link"
            ))),
            Err(Errno::ACCESS | Errno::PERM) => Err(FsCheckError::Invalid(
                describe_inaccessible_file(dir_fd, file_name, label),
            )),
            Err(Errno::NXIO) => Err(FsCheckError::Invalid(format!(
                "{label} must be a regular file"
            ))),
            Err(err) => Err(FsCheckError::Io(err.into())),
        }
    });
    match opened {
        Ok((fd, stat)) => Ok(Some((File::from(fd), stat))),
        Err(FsCheckError::Io(err)) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// Opens or creates a `0600` private lock file under `dir_fd` (never following symlinks), validates `fstat`,
/// and acquires an exclusive advisory lock.
pub(crate) fn acquire_private_lock(
    dir_fd: BorrowedFd<'_>,
    lock_name: &OsStr,
    label: &str,
) -> Result<File, FsCheckError> {
    let file = open_private_lock(dir_fd, lock_name, label)?;
    lock_file_exclusive(&file).map_err(FsCheckError::Io)?;
    Ok(file)
}

/// Like [`acquire_private_lock`], without waiting: `None` while another holds the lock.
pub(crate) fn try_acquire_private_lock(
    dir_fd: BorrowedFd<'_>,
    lock_name: &OsStr,
    label: &str,
) -> Result<Option<File>, FsCheckError> {
    let file = open_private_lock(dir_fd, lock_name, label)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(err)) if err.kind() == io::ErrorKind::Interrupted => Ok(None),
        Err(TryLockError::Error(err)) => Err(FsCheckError::Io(err)),
    }
}

fn open_private_lock(
    dir_fd: BorrowedFd<'_>,
    lock_name: &OsStr,
    label: &str,
) -> Result<File, FsCheckError> {
    let lock_label = format!("{label} lock file");
    let flags =
        OFlags::RDWR | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let mode = Mode::RUSR | Mode::WUSR;
    let (fd, _) = open_checked(&lock_label, || {
        match openat(dir_fd, lock_name, flags, mode) {
            Ok(fd) => Ok(fd),
            Err(err) if is_symlink_errno(err) => Err(FsCheckError::Invalid(format!(
                "{lock_label} must not be a symbolic link"
            ))),
            Err(Errno::ISDIR | Errno::NXIO) => Err(FsCheckError::Invalid(format!(
                "{lock_label} must be a regular file"
            ))),
            Err(Errno::ACCESS | Errno::PERM) => Err(FsCheckError::Invalid(
                describe_inaccessible_file(dir_fd, lock_name, &lock_label),
            )),
            Err(err) => Err(FsCheckError::Io(err.into())),
        }
    })?;
    Ok(File::from(fd))
}

/// Opens or creates a `0600` regular file for read/write append under `dir_fd`, never following symlinks,
/// and validates `fstat` on the opened file descriptor.
///
/// Returns `(file, stat, created)`.
pub(crate) fn open_or_create_private_rw_file(
    dir_fd: BorrowedFd<'_>,
    file_name: &OsStr,
    label: &str,
) -> Result<(File, Stat, bool), FsCheckError> {
    let create_flags = OFlags::RDWR
        | OFlags::CREATE
        | OFlags::EXCL
        | OFlags::NOFOLLOW
        | OFlags::CLOEXEC
        | OFlags::NONBLOCK;
    let mode = Mode::RUSR | Mode::WUSR;

    let mut created = false;
    let (fd, stat) = open_checked(label, || {
        let not_opened = match openat(dir_fd, file_name, create_flags, mode) {
            Ok(fd) => {
                created = true;
                return Ok(fd);
            }
            Err(Errno::EXIST) => {
                created = false;
                let open_flags =
                    OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
                match openat(dir_fd, file_name, open_flags, Mode::empty()) {
                    Ok(fd) => return Ok(fd),
                    Err(err) => err,
                }
            }
            Err(Errno::ACCESS | Errno::PERM) => {
                return Err(FsCheckError::Invalid(format!(
                    "{label} cannot be created in its directory"
                )));
            }
            Err(err) => return Err(FsCheckError::Io(err.into())),
        };
        Err(match not_opened {
            err if is_symlink_errno(err) => {
                FsCheckError::Invalid(format!("{label} must not be a symbolic link"))
            }
            Errno::ISDIR | Errno::NXIO => {
                FsCheckError::Invalid(format!("{label} must be a regular file"))
            }
            Errno::ACCESS | Errno::PERM => {
                FsCheckError::Invalid(describe_inaccessible_file(dir_fd, file_name, label))
            }
            err => FsCheckError::Io(err.into()),
        })
    })?;
    Ok((File::from(fd), stat, created))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn synthetic_file_stat(uid: u32, mode: u32, nlink: u32) -> Stat {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("probe");
        let file = File::create(&path).unwrap();
        let mut stat = fstat(&file).unwrap();
        stat.st_uid = uid;
        let raw_mode = (mode_bits(stat.st_mode) & !0o7777) | mode;
        stat.st_mode = raw_mode as _;
        stat.st_nlink = nlink as _;
        stat
    }

    fn synthetic_dir_stat(uid: u32, mode: u32) -> Stat {
        let dir = tempfile::tempdir().unwrap();
        let fd = open(
            dir.path(),
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .unwrap();
        let mut stat = fstat(&fd).unwrap();
        stat.st_uid = uid;
        let raw_mode = (mode_bits(stat.st_mode) & !0o7777) | mode;
        stat.st_mode = raw_mode as _;
        stat
    }

    #[test]
    fn validate_file_stat_rejects_wrong_owner_wide_mode_and_hard_link() {
        let ok = synthetic_file_stat(1000, 0o600, 1);
        assert!(validate_file_stat(&ok, 1000, "settings").is_ok());

        let readonly = synthetic_file_stat(1000, 0o400, 1);
        assert!(validate_file_stat(&readonly, 1000, "settings").is_ok());

        let other_owner = synthetic_file_stat(1001, 0o600, 1);
        assert!(
            validate_file_stat(&other_owner, 1000, "settings")
                .unwrap_err()
                .contains("owner")
                || validate_file_stat(&other_owner, 1000, "settings")
                    .unwrap_err()
                    .contains("owned")
        );

        for wide in [0o640, 0o644, 0o604, 0o660, 0o700, 0o4600, 0o2600, 0o1600] {
            let st = synthetic_file_stat(1000, wide, 1);
            assert!(
                validate_file_stat(&st, 1000, "settings").is_err(),
                "mode {wide:04o} must be rejected"
            );
        }

        let hard_link = synthetic_file_stat(1000, 0o600, 2);
        assert!(validate_file_stat(&hard_link, 1000, "settings").is_err());
    }

    #[test]
    fn a_name_that_was_given_another_file_is_opened_again_a_bounded_number_of_times() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file");
        // As `openat` leaves it when the file is replaced before `fstat`: open, with no name.
        let replaced = || {
            let file = File::create(dir.path().join("old")).unwrap();
            std::fs::remove_file(dir.path().join("old")).unwrap();
            OwnedFd::from(file)
        };
        std::fs::write(&path, b"x").unwrap();
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o600))
            .unwrap();
        let named = || OwnedFd::from(File::open(&path).unwrap());

        for times in [0, 1, OPENS - 1] {
            let mut opens = 0;
            let (_, stat) = open_checked("settings", || {
                opens += 1;
                Ok(if opens <= times { replaced() } else { named() })
            })
            .unwrap();
            assert_eq!((opens, u64::from(stat.st_nlink)), (times + 1, 1));
        }

        let mut opens = 0;
        let refused = open_checked("settings", || {
            opens += 1;
            Ok(replaced())
        });
        assert_eq!(opens, OPENS);
        assert!(
            matches!(&refused, Err(FsCheckError::Invalid(cause))
                if cause == "settings kept being replaced while it was opened"),
            "{refused:?}"
        );

        // A hard link is refused the first time.
        std::fs::hard_link(&path, dir.path().join("other")).unwrap();
        let mut opens = 0;
        let refused = open_checked("settings", || {
            opens += 1;
            Ok(named())
        });
        assert_eq!(opens, 1);
        assert!(
            matches!(&refused, Err(FsCheckError::Invalid(cause)) if cause == "settings must not be a link"),
            "{refused:?}"
        );
    }

    #[test]
    fn validate_dir_stat_rejects_wrong_owner_and_group_or_other_writable() {
        for ok_mode in [0o700, 0o750, 0o755, 0o500] {
            let st = synthetic_dir_stat(1000, ok_mode);
            assert!(
                validate_dir_stat(&st, 1000, "settings").is_ok(),
                "dir mode {ok_mode:04o} should be accepted"
            );
        }

        let other_owner = synthetic_dir_stat(1001, 0o700);
        assert!(validate_dir_stat(&other_owner, 1000, "settings").is_err());

        for bad_mode in [0o720, 0o702, 0o770, 0o775, 0o777, 0o757] {
            let st = synthetic_dir_stat(1000, bad_mode);
            assert!(
                validate_dir_stat(&st, 1000, "settings").is_err(),
                "dir mode {bad_mode:04o} must be rejected"
            );
        }
    }
}
