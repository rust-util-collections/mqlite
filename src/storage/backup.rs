//! Cold file copies published atomically alongside a SHA-256 manifest.

use std::{
    fmt,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

use crate::{Error, ErrorKind, Result};

/// Whether a cold backup acquired its final directory name durably.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Publication {
    NotPublished,
    Published,
    Unknown,
}

/// A failed cold backup reports both target publication and source availability.
#[derive(Debug)]
pub struct BackupError {
    pub publication: Publication,
    pub source_available: bool,
    operation: Option<Error>,
    reopen: Option<Error>,
}

impl BackupError {
    pub fn operation_error(&self) -> Option<&Error> {
        self.operation.as_ref()
    }
    pub fn reopen_error(&self) -> Option<&Error> {
        self.reopen.as_ref()
    }
}

impl fmt::Display for BackupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "backup {:?}, source available: {}",
            self.publication, self.source_available
        )?;
        if let Some(error) = &self.operation {
            write!(f, ": {error}")?;
        }
        if let Some(error) = &self.reopen {
            write!(f, "; unable to reopen source: {error}")?;
        }
        Ok(())
    }
}

impl std::error::Error for BackupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.reopen
            .as_ref()
            .or(self.operation.as_ref())
            .map(|e| e as _)
    }
}

impl BackupError {
    pub(crate) fn before_close(error: Error, available: bool) -> Self {
        Self {
            publication: Publication::NotPublished,
            source_available: available,
            operation: Some(error),
            reopen: None,
        }
    }
}

pub(crate) struct ColdResult {
    pub(super) publication: Publication,
    pub(super) operation: Result<()>,
    pub(super) reopen: Result<()>,
}

impl ColdResult {
    pub(crate) fn finish(self) -> std::result::Result<(), BackupError> {
        match (self.operation, self.reopen) {
            (Ok(()), Ok(())) => Ok(()),
            (operation, reopen) => Err(BackupError {
                publication: self.publication,
                source_available: reopen.is_ok(),
                operation: operation.err(),
                reopen: reopen.err(),
            }),
        }
    }
}

const DATA_FILE: &str = "database.mqldb";
const MANIFEST: &str = "manifest.txt";

#[derive(Debug, PartialEq, Eq)]
struct Fingerprint {
    length: u64,
    sha256: String,
}

impl Fingerprint {
    fn manifest(&self) -> String {
        format!(
            "mqldb-backup=1\nlength={}\nsha256={}\n",
            self.length, self.sha256
        )
    }

    fn read(dir: &Path) -> Result<Self> {
        let file = File::open(dir.join(MANIFEST)).map_err(Error::io)?;
        let mut manifest = String::new();
        file.take(1024)
            .read_to_string(&mut manifest)
            .map_err(Error::io)?;
        let lines = manifest.lines().collect::<Vec<_>>();
        let parse = || -> Option<Self> {
            let [version, length, sha256] = lines.as_slice() else {
                return None;
            };
            if *version != "mqldb-backup=1" {
                return None;
            }
            let length = length.strip_prefix("length=")?.parse().ok()?;
            let sha256 = sha256.strip_prefix("sha256=")?;
            if sha256.len() != 64
                || !sha256
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            {
                return None;
            }
            Some(Self {
                length,
                sha256: sha256.to_owned(),
            })
        };
        parse().ok_or_else(|| Error::new(ErrorKind::InvalidDatabase, "invalid backup manifest"))
    }
}

fn copy_and_digest(source: &mut File, mut dest: impl Write) -> Result<Fingerprint> {
    let mut digest = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut length = 0_u64;
    loop {
        let read = source.read(&mut buf).map_err(Error::io)?;
        if read == 0 {
            break;
        }
        length += read as u64;
        digest.update(&buf[..read]);
        dest.write_all(&buf[..read]).map_err(Error::io)?;
    }
    Ok(Fingerprint {
        length,
        sha256: format!("{:x}", digest.finalize()),
    })
}

pub(crate) fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(Error::io)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn check_new_path(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(Error::new(
            ErrorKind::AlreadyExists,
            "backup destination already exists",
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::io(error)),
    }
}

#[cfg(target_os = "linux")]
fn publish_directory(source: &Path, target: &Path) -> Result<()> {
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    renameat_with(CWD, source, CWD, target, RenameFlags::NOREPLACE)
        .map_err(|e| Error::io(std::io::Error::from(e)))
}

#[cfg(not(target_os = "linux"))]
fn publish_directory(source: &Path, target: &Path) -> Result<()> {
    check_new_path(target)?;
    fs::rename(source, target).map_err(Error::io)
}

pub(crate) fn backup_file(source: &Path, target: &Path) -> (Publication, Result<()>) {
    let mut published = Publication::NotPublished;
    let result = (|| {
        check_new_path(target)?;
        let temp = tempfile::Builder::new()
            .prefix(".mqldb-backup-")
            .tempdir_in(parent(target))
            .map_err(Error::io)?;
        let data_path = temp.path().join(DATA_FILE);
        let mut data = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&data_path)
            .map_err(Error::io)?;
        let expected = copy_and_digest(&mut File::open(source).map_err(Error::io)?, &mut data)?;
        data.sync_all().map_err(Error::io)?;
        drop(data);
        let actual = copy_and_digest(
            &mut File::open(&data_path).map_err(Error::io)?,
            std::io::sink(),
        )?;
        if actual != expected {
            return Err(Error::new(
                ErrorKind::Corrupt,
                "backup copy did not match its source",
            ));
        }
        let mut manifest = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(temp.path().join(MANIFEST))
            .map_err(Error::io)?;
        manifest
            .write_all(expected.manifest().as_bytes())
            .map_err(Error::io)?;
        manifest.sync_all().map_err(Error::io)?;
        sync_dir(temp.path())?;
        publish_directory(temp.path(), target)?;
        published = Publication::Unknown;
        sync_dir(parent(target))?;
        published = Publication::Published;
        Ok(())
    })();
    (published, result)
}

/// Verify the manifest and copy to an unpublished working file.
pub(crate) fn restore_file(dir: &Path, target: &Path) -> Result<tempfile::NamedTempFile> {
    check_new_path(target)?;
    let expected = Fingerprint::read(dir)?;
    let mut source = File::open(dir.join(DATA_FILE)).map_err(Error::io)?;
    let mut temporary = tempfile::Builder::new()
        .prefix(".mqldb-restore-")
        .tempfile_in(parent(target))
        .map_err(Error::io)?;
    let actual = copy_and_digest(&mut source, temporary.as_file_mut())?;
    if actual != expected {
        return Err(Error::new(
            ErrorKind::Corrupt,
            "backup checksum or byte length does not match",
        ));
    }
    temporary.as_file().sync_all().map_err(Error::io)?;
    Ok(temporary)
}

pub(crate) fn publish_restored(file: tempfile::NamedTempFile, target: &Path) -> Result<PathBuf> {
    File::open(file.path())
        .and_then(|file| file.sync_all())
        .map_err(Error::io)?;
    file.persist_noclobber(target)
        .map_err(|error| Error::io(error.error))?;
    sync_dir(parent(target)).map_err(|err| {
        Error::new(
            ErrorKind::CommitUnknown,
            format!("restore published but directory sync failed: {err}"),
        )
    })?;
    Ok(target.to_path_buf())
}
