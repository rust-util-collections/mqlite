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

const DATA_FILE: &str = "database.mqlite";
const MANIFEST: &str = "manifest.txt";

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BackupTestPhase {
    AfterFirstCopyChunk,
    BeforeRename,
    AfterRenameBeforeParentSync,
}

#[cfg(test)]
type BackupPhaseHook = (BackupTestPhase, Box<dyn FnOnce() -> Result<()>>);

#[cfg(test)]
thread_local! {
    static BACKUP_PHASE_HOOK: std::cell::RefCell<Option<BackupPhaseHook>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(super) fn on_backup_phase(phase: BackupTestPhase, hook: impl FnOnce() -> Result<()> + 'static) {
    BACKUP_PHASE_HOOK.with(|slot| {
        assert!(slot.borrow_mut().replace((phase, Box::new(hook))).is_none());
    });
}

#[cfg(test)]
fn backup_test_phase(phase: BackupTestPhase) -> Result<()> {
    let hook = BACKUP_PHASE_HOOK.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|(wanted, _)| *wanted == phase) {
            slot.take().map(|(_, hook)| hook)
        } else {
            None
        }
    });
    if let Some(hook) = hook {
        hook()?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Fingerprint {
    length: u64,
    sha256: String,
}

impl Fingerprint {
    fn manifest(&self) -> String {
        format!(
            "mqlite-backup=1\nlength={}\nsha256={}\n",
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
            if *version != "mqlite-backup=1" {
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
        #[cfg(test)]
        backup_test_phase(BackupTestPhase::AfterFirstCopyChunk)?;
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

/// Publish a verified, closed staging database without replacing a target.
/// The staging parent is on the same filesystem as the destination.
pub(crate) fn publish_logical_target(source: &Path, target: &Path) -> Result<()> {
    check_new_path(target)?;
    if source.is_dir() {
        for entry in fs::read_dir(source).map_err(Error::io)? {
            let entry = entry.map_err(Error::io)?;
            if !entry.file_type().map_err(Error::io)?.is_file() {
                return Err(Error::new(
                    ErrorKind::InvalidDatabase,
                    "unexpected staging database entry",
                ));
            }
            File::open(entry.path())
                .and_then(|file| file.sync_all())
                .map_err(Error::io)?;
        }
        sync_dir(source)?;
        publish_directory(source, target)?;
    } else {
        File::open(source)
            .and_then(|file| file.sync_all())
            .map_err(Error::io)?;
        // A link to the closed staging file is a no-replace publication. The
        // temporary directory will remove the original name afterward.
        fs::hard_link(source, target).map_err(Error::io)?;
    }
    sync_dir(parent(target)).map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))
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
            .prefix(".mqlite-backup-")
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
        #[cfg(test)]
        backup_test_phase(BackupTestPhase::BeforeRename)?;
        publish_directory(temp.path(), target)?;
        published = Publication::Unknown;
        #[cfg(test)]
        backup_test_phase(BackupTestPhase::AfterRenameBeforeParentSync)?;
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
        .prefix(".mqlite-restore-")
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

#[cfg(feature = "mmdb-prototype")]
pub(crate) use directory::{backup_directory, publish_restored_directory, restore_directory};

#[cfg(feature = "mmdb-prototype")]
mod directory {
    //! A closed MMDB directory contains ordinary engine files. Each has its
    //! own fingerprint, and the entire verified set is published together.

    use super::*;
    use std::collections::BTreeMap;

    const DIRECTORY_MANIFEST: &str = "mqlite-mmdb-backup=1";
    const ENGINE_DIR: &str = "database";

    fn invalid(message: &str) -> Error {
        Error::new(ErrorKind::InvalidDatabase, message)
    }

    fn recognized(name: &str) -> bool {
        if matches!(name, "CURRENT" | "LOCK") {
            return true;
        }
        let numeric =
            |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());
        name.strip_prefix("MANIFEST-").is_some_and(numeric)
            || name.strip_suffix(".sst").is_some_and(numeric)
            || name.strip_suffix(".wal").is_some_and(numeric)
    }

    fn directory_entries(path: &Path) -> Result<BTreeMap<String, PathBuf>> {
        let mut entries = BTreeMap::new();
        for entry in fs::read_dir(path).map_err(Error::io)? {
            let entry = entry.map_err(Error::io)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| invalid("invalid engine filename"))?;
            if !recognized(&name) || !entry.file_type().map_err(Error::io)?.is_file() {
                return Err(invalid("unexpected file in MMDB directory"));
            }
            entries.insert(name, entry.path());
        }
        if !entries.contains_key("CURRENT")
            || !entries.keys().any(|name| name.starts_with("MANIFEST-"))
        {
            return Err(invalid("incomplete engine directory"));
        }
        Ok(entries)
    }

    fn copy_file(source: &Path, target: &Path) -> Result<Fingerprint> {
        let mut source = File::open(source).map_err(Error::io)?;
        let mut target = File::options()
            .write(true)
            .create_new(true)
            .open(target)
            .map_err(Error::io)?;
        let fingerprint = copy_and_digest(&mut source, &mut target)?;
        target.sync_all().map_err(Error::io)?;
        Ok(fingerprint)
    }

    fn fingerprint(path: &Path) -> Result<Fingerprint> {
        copy_and_digest(&mut File::open(path).map_err(Error::io)?, std::io::sink())
    }

    fn write_manifest(path: &Path, entries: &BTreeMap<String, Fingerprint>) -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(Error::io)?;
        writeln!(file, "{DIRECTORY_MANIFEST}").map_err(Error::io)?;
        for (name, fingerprint) in entries {
            writeln!(
                file,
                "{} {} {}",
                fingerprint.sha256, fingerprint.length, name
            )
            .map_err(Error::io)?;
        }
        file.sync_all().map_err(Error::io)
    }

    fn read_manifest(path: &Path) -> Result<BTreeMap<String, Fingerprint>> {
        let file = File::open(path).map_err(Error::io)?;
        const MAX_MANIFEST: u64 = 16 * 1024 * 1024;
        let mut content = String::new();
        file.take(MAX_MANIFEST + 1)
            .read_to_string(&mut content)
            .map_err(Error::io)?;
        if content.len() as u64 > MAX_MANIFEST {
            return Err(invalid("MMDB backup manifest is too large"));
        }
        let mut lines = content.lines();
        if lines.next() != Some(DIRECTORY_MANIFEST) {
            return Err(invalid("invalid MMDB backup manifest"));
        }
        let mut entries = BTreeMap::new();
        for line in lines {
            let mut fields = line.split_ascii_whitespace();
            let sha256 = fields
                .next()
                .filter(|hash| {
                    hash.len() == 64
                        && hash
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                })
                .ok_or_else(|| invalid("invalid backup digest"))?;
            let length = fields
                .next()
                .and_then(|length| length.parse::<u64>().ok())
                .ok_or_else(|| invalid("invalid backup file length"))?;
            let name = fields
                .next()
                .filter(|name| recognized(name))
                .ok_or_else(|| invalid("invalid backup file name"))?;
            if fields.next().is_some()
                || entries
                    .insert(
                        name.to_owned(),
                        Fingerprint {
                            length,
                            sha256: sha256.to_owned(),
                        },
                    )
                    .is_some()
            {
                return Err(invalid("duplicate or malformed backup entry"));
            }
        }
        Ok(entries)
    }

    pub(crate) fn backup_directory(source: &Path, target: &Path) -> (Publication, Result<()>) {
        let mut publication = Publication::NotPublished;
        let result = (|| {
            check_new_path(target)?;
            let source_parent = source.canonicalize().map_err(Error::io)?;
            if parent(target)
                .canonicalize()
                .map_err(Error::io)?
                .starts_with(&source_parent)
            {
                return Err(Error::new(
                    ErrorKind::InvalidArgument,
                    "backup destination is inside the source database",
                ));
            }
            let entries = directory_entries(source)?;
            let temp = tempfile::Builder::new()
                .prefix(".mqlite-mmdb-backup-")
                .tempdir_in(parent(target))
                .map_err(Error::io)?;
            let data = temp.path().join(ENGINE_DIR);
            fs::create_dir(&data).map_err(Error::io)?;
            let mut manifest = BTreeMap::new();
            for (name, source) in entries {
                let target = data.join(&name);
                let expected = copy_file(&source, &target)?;
                if fingerprint(&target)? != expected {
                    return Err(Error::new(
                        ErrorKind::Corrupt,
                        "backup file copy failed verification",
                    ));
                }
                manifest.insert(name, expected);
            }
            sync_dir(&data)?;
            write_manifest(&temp.path().join(MANIFEST), &manifest)?;
            sync_dir(temp.path())?;
            #[cfg(test)]
            backup_test_phase(BackupTestPhase::BeforeRename)?;
            publish_directory(temp.path(), target)?;
            publication = Publication::Unknown;
            #[cfg(test)]
            backup_test_phase(BackupTestPhase::AfterRenameBeforeParentSync)?;
            sync_dir(parent(target))?;
            publication = Publication::Published;
            Ok(())
        })();
        (publication, result)
    }

    pub(crate) fn restore_directory(backup: &Path, target: &Path) -> Result<tempfile::TempDir> {
        check_new_path(target)?;
        let manifest = read_manifest(&backup.join(MANIFEST))?;
        let entries = directory_entries(&backup.join(ENGINE_DIR))?;
        if !entries.keys().eq(manifest.keys()) {
            return Err(invalid("backup manifest and file set disagree"));
        }
        let temp = tempfile::Builder::new()
            .prefix(".mqlite-mmdb-restore-")
            .tempdir_in(parent(target))
            .map_err(Error::io)?;
        for (name, source) in entries {
            let expected = &manifest[&name];
            let actual = copy_file(&source, &temp.path().join(&name))?;
            if actual != *expected {
                return Err(Error::new(
                    ErrorKind::Corrupt,
                    "backup digest or byte length does not match",
                ));
            }
        }
        sync_dir(temp.path())?;
        Ok(temp)
    }

    pub(crate) fn publish_restored_directory(temp: tempfile::TempDir, target: &Path) -> Result<()> {
        for (_, path) in directory_entries(temp.path())? {
            File::open(path)
                .and_then(|file| file.sync_all())
                .map_err(Error::io)?;
        }
        sync_dir(temp.path())?;
        publish_directory(temp.path(), target)?;
        sync_dir(parent(target)).map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))
    }
}
