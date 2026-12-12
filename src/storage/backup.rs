//! Cold directory backups published atomically alongside a SHA-256 manifest.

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

const MANIFEST: &str = "manifest.txt";

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BackupTestPhase {
    AfterFirstCopyChunk,
    BeforeRename,
    AfterRenameBeforeParentSync,
    BeforeDirectoryPublish,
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
        sha256: hex::encode(digest.finalize()),
    })
}

pub(crate) fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn sync_file(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(Error::io)
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    sync_file(path)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

pub(crate) fn ensure_new_path(path: &Path, exists_message: &str) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(Error::new(ErrorKind::AlreadyExists, exists_message)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::io(error)),
    }
}

pub(crate) fn reject_nested_target(source: &Path, target: &Path, message: &str) -> Result<()> {
    let source_path = source.canonicalize().map_err(Error::io)?;
    if parent(target)
        .canonicalize()
        .map_err(Error::io)?
        .starts_with(&source_path)
    {
        return Err(Error::new(ErrorKind::InvalidArgument, message));
    }
    Ok(())
}

fn check_new_path(path: &Path) -> Result<()> {
    ensure_new_path(path, "backup destination already exists")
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
            sync_file(&entry.path())?;
        }
        sync_dir(source)?;
        publish_directory(source, target)?;
    } else {
        sync_file(source)?;
        // A link to the closed staging file is a no-replace publication. The
        // temporary directory will remove the original name afterward.
        fs::hard_link(source, target).map_err(Error::io)?;
    }
    sync_dir(parent(target)).map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))
}

/// Publish a fully staged directory without replacing an existing target.
///
/// Linux `renameat2(RENAME_NOREPLACE)` and Darwin `renameatx_np(RENAME_EXCL)`
/// combine the existence check and rename in one atomic operation, so a target
/// that appears after the caller's earlier check cannot be replaced.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn publish_directory(source: &Path, target: &Path) -> Result<()> {
    #[cfg(test)]
    backup_test_phase(BackupTestPhase::BeforeDirectoryPublish)?;
    use rustix::fs::{CWD, RenameFlags, renameat_with};
    renameat_with(CWD, source, CWD, target, RenameFlags::NOREPLACE)
        .map_err(|e| Error::io(std::io::Error::from(e)))
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn publish_directory(source: &Path, target: &Path) -> Result<()> {
    check_new_path(target)?;
    #[cfg(test)]
    backup_test_phase(BackupTestPhase::BeforeDirectoryPublish)?;
    fs::rename(source, target).map_err(Error::io)
}

pub(crate) use directory::{backup_directory, publish_restored_directory, restore_directory};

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

    fn read_manifest(
        path: &Path,
        names: impl Iterator<Item = impl AsRef<str>>,
    ) -> Result<BTreeMap<String, Fingerprint>> {
        let file = File::open(path).map_err(Error::io)?;
        // Each native file contributes a 64-byte digest, up to 20 length digits,
        // two spaces, its name and a newline. Preserve the original allowance
        // for small backups and accommodate everything write_manifest can emit.
        let canonical_limit = names.fold(DIRECTORY_MANIFEST.len() as u64 + 1, |total, name| {
            total.saturating_add(64 + 20 + 3 + name.as_ref().len() as u64)
        });
        let limit = canonical_limit.max(16 * 1024 * 1024);
        let mut content = String::new();
        file.take(limit.saturating_add(1))
            .read_to_string(&mut content)
            .map_err(Error::io)?;
        if content.len() as u64 > limit {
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
            reject_nested_target(
                source,
                target,
                "backup destination is inside the source database",
            )?;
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
        let entries = directory_entries(&backup.join(ENGINE_DIR))?;
        let manifest = read_manifest(&backup.join(MANIFEST), entries.keys())?;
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
            sync_file(&path)?;
        }
        sync_dir(temp.path())?;
        publish_directory(temp.path(), target)?;
        sync_dir(parent(target)).map_err(|error| Error::caused_by(ErrorKind::CommitUnknown, error))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::io::BufWriter;

        #[test]
        fn restore_accepts_a_manifest_for_a_large_native_file_set() -> Result<()> {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join(MANIFEST);
            let count = 210_000;
            let names = (1..=count).map(|number| format!("{number:06}.sst"));
            let digest = "0".repeat(64);
            let mut writer = BufWriter::new(File::create(&path).map_err(Error::io)?);
            writeln!(writer, "{DIRECTORY_MANIFEST}").map_err(Error::io)?;
            for name in names.clone() {
                writeln!(writer, "{digest} 4194304 {name}").map_err(Error::io)?;
            }
            writer.flush().map_err(Error::io)?;
            assert!(fs::metadata(&path).map_err(Error::io)?.len() > 16 * 1024 * 1024);
            let manifest = read_manifest(&path, names)?;
            assert_eq!(manifest.len(), count);
            Ok(())
        }
    }
}
