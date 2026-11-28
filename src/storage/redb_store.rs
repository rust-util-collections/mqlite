//! Private redb adapter. No application transaction can bypass writer admission.

use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    ops::Bound,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use redb::{ReadableDatabase, ReadableTable};

use super::{DatabaseOptions, PhysicalTable, layout};
use crate::{Error, ErrorKind, Result};

#[cfg(unix)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileIdentity(u64, u64);
#[cfg(not(unix))]
type FileIdentity = std::path::PathBuf;

fn identity(path: &Path, metadata: &fs::Metadata) -> Result<FileIdentity> {
    if !metadata.is_file() {
        return Err(Error::new(
            ErrorKind::InvalidDatabase,
            "expected a regular database file",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = path;
        Ok(FileIdentity(metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        path.canonicalize().map_err(Error::io)
    }
}

fn registry() -> &'static Mutex<HashSet<FileIdentity>> {
    static REGISTRY: OnceLock<Mutex<HashSet<FileIdentity>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashSet::new()))
}

#[derive(Debug)]
struct Registration(FileIdentity);

impl Registration {
    fn reserve(key: FileIdentity) -> Result<Self> {
        let mut registered = registry().lock().unwrap();
        if !registered.insert(key.clone()) {
            return Err(Error::new(ErrorKind::InUse, "database is already open"));
        }
        Ok(Self(key))
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        registry().lock().unwrap().remove(&self.0);
    }
}

#[derive(Debug)]
struct OpenStore {
    snapshots: Arc<SnapshotCache>,
    native: redb::Database,
    // Keep the registration until the native database has actually closed.
    registration: Registration,
}

#[derive(Debug)]
pub(crate) struct Store {
    path: PathBuf,
    inner: RwLock<Option<OpenStore>>,
}

impl Store {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn create_new(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        validate_options(options)?;
        let path = std::path::absolute(path).map_err(Error::io)?;
        let path = path.as_path();
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        #[cfg(unix)]
        let parent_dir = File::open(parent).map_err(Error::io)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(Error::io)?;
        let registration =
            Registration::reserve(identity(path, &file.metadata().map_err(Error::io)?)?)?;
        let native = builder(options)
            .create_with_backend(redb::backends::FileBackend::new(file))
            .map_err(database_error)?;
        initialize(&native)?;
        // A successful file commit alone does not ensure the new directory entry is durable.
        #[cfg(unix)]
        parent_dir
            .sync_all()
            .map_err(|e| Error::caused_by(ErrorKind::CommitUnknown, e))?;
        #[cfg(not(unix))]
        let _ = parent;
        Ok(Self {
            path: path.to_path_buf(),
            inner: RwLock::new(Some(OpenStore {
                snapshots: Arc::new(SnapshotCache::default()),
                native,
                registration,
            })),
        })
    }

    pub(crate) fn open(path: &Path, options: &DatabaseOptions) -> Result<Self> {
        validate_options(options)?;
        let path = std::path::absolute(path).map_err(Error::io)?;
        // The descriptor used by redb must be the same one identified here.
        let (file, id) = existing_file(&path)?;
        let registration = Registration::reserve(id)?;
        let native = open_native(&path, file, &registration, options)?;
        Ok(Self {
            path,
            inner: RwLock::new(Some(OpenStore {
                snapshots: Arc::new(SnapshotCache::default()),
                native,
                registration,
            })),
        })
    }

    #[cfg(test)]
    pub(crate) fn create_test_backend(
        path: &Path,
        backend: impl redb::StorageBackend,
        options: &DatabaseOptions,
    ) -> Result<Self> {
        let registration =
            Registration::reserve(identity(path, &fs::metadata(path).map_err(Error::io)?)?)?;
        let native = builder(options)
            .create_with_backend(backend)
            .map_err(database_error)?;
        initialize(&native)?;
        Ok(Self {
            path: path.to_path_buf(),
            inner: RwLock::new(Some(OpenStore {
                snapshots: Arc::new(SnapshotCache::default()),
                native,
                registration,
            })),
        })
    }

    pub(crate) fn is_open(&self) -> bool {
        self.inner.read().unwrap().is_some()
    }

    pub(crate) fn storage_stats(&self) -> Result<crate::StorageStats> {
        let guard = self.inner.read().unwrap();
        let db = &guard.as_ref().ok_or_else(closed)?.native;
        let stats = db.cache_stats();
        Ok(crate::StorageStats {
            native_cache_bytes: stats.used_bytes() as u64,
            cache_read_hits: stats.read_hits(),
            cache_read_misses: stats.read_misses(),
            ..Default::default()
        })
    }

    pub(crate) fn file_size(&self) -> Result<u64> {
        let guard = self.inner.read().unwrap();
        let opened = guard.as_ref().ok_or_else(closed)?;
        let metadata = fs::metadata(&self.path).map_err(Error::io)?;
        if identity(&self.path, &metadata)? != opened.registration.0 {
            return Err(Error::new(ErrorKind::InUse, "database path changed"));
        }
        Ok(metadata.len())
    }

    pub(crate) fn compact(&self) -> Result<bool> {
        let mut guard = self.inner.write().unwrap();
        let opened = guard.as_mut().ok_or_else(closed)?;
        opened.snapshots.clear();
        opened
            .native
            .compact(redb::CompactionMode::Balanced)
            .map_err(|e| Error::caused_by(ErrorKind::Storage, e))
    }

    /// Keep file identity reserved while the native database is closed.
    /// Call only under maintenance ownership after all sessions have drained.
    pub(crate) fn cold_copy(
        &self,
        options: &DatabaseOptions,
        copy: impl FnOnce(&Path) -> (super::backup::Publication, Result<()>),
    ) -> super::backup::ColdResult {
        use super::backup::{ColdResult, Publication};
        let mut guard = self.inner.write().unwrap();
        let Some(opened) = guard.take() else {
            return ColdResult {
                publication: Publication::NotPublished,
                operation: Err(closed()),
                reopen: Ok(()),
            };
        };
        opened.snapshots.clear();
        let registration = opened.registration;
        let close = opened.native.close().map_err(database_error);
        let (publication, operation) = match close.and_then(|_| {
            let metadata = fs::metadata(&self.path).map_err(Error::io)?;
            if identity(&self.path, &metadata)? != registration.0 {
                return Err(Error::new(ErrorKind::InUse, "source database path changed"));
            }
            Ok(())
        }) {
            Ok(()) => copy(&self.path),
            Err(error) => (Publication::NotPublished, Err(error)),
        };
        let reopen = existing_file(&self.path).and_then(|(file, id)| {
            if id != registration.0 {
                return Err(Error::new(
                    ErrorKind::InUse,
                    "source database identity changed during maintenance",
                ));
            }
            open_native(&self.path, file, &registration, options)
        });
        let reopen = match reopen {
            Ok(native) => {
                *guard = Some(OpenStore {
                    snapshots: Arc::new(SnapshotCache::default()),
                    native,
                    registration,
                });
                Ok(())
            }
            Err(error) => Err(error),
        };
        ColdResult {
            publication,
            operation,
            reopen,
        }
    }

    pub(crate) fn close(&self) -> Result<()> {
        let opened = self.inner.write().unwrap().take().ok_or_else(closed)?;
        opened.snapshots.clear();
        let result = opened.native.close().map_err(database_error);
        drop(opened.registration);
        result
    }

    pub(crate) fn begin_read(&self) -> Result<StorageTxn> {
        let guard = self.inner.read().unwrap();
        let opened = guard.as_ref().ok_or_else(closed)?;
        Ok(StorageTxn::Read(opened.snapshots.acquire(&opened.native)?))
    }

    pub(crate) fn begin_write(&self) -> Result<StorageTxn> {
        let guard = self.inner.read().unwrap();
        let opened = guard.as_ref().ok_or_else(closed)?;
        let mut txn = opened.native.try_begin_write().map_err(transaction_error)?;
        txn.set_durability(redb::Durability::Immediate)
            .map_err(|e| Error::caused_by(ErrorKind::Storage, e))?;
        Ok(StorageTxn::Write {
            native: Box::new(txn),
            snapshots: opened.snapshots.clone(),
        })
    }
}

fn existing_file(path: &Path) -> Result<(File, FileIdentity)> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(Error::io)?;
    let metadata = file.metadata().map_err(Error::io)?;
    if metadata.len() == 0 {
        return Err(Error::new(
            ErrorKind::InvalidDatabase,
            "database file is empty",
        ));
    }
    let id = identity(path, &metadata)?;
    Ok((file, id))
}

fn open_native(
    path: &Path,
    file: File,
    registration: &Registration,
    options: &DatabaseOptions,
) -> Result<redb::Database> {
    // For redb 5.0.0 the backend entry initializes only empty files. The
    // nonempty descriptor came from existing_file(), without create/truncate.
    let native = builder(options)
        .create_with_backend(redb::backends::FileBackend::new(file))
        .map_err(database_error)?;
    if identity(path, &fs::metadata(path).map_err(Error::io)?)? != registration.0 {
        return Err(Error::new(
            ErrorKind::InUse,
            "database path changed while opening",
        ));
    }
    validate(&native)?;
    Ok(native)
}

fn closed() -> Error {
    Error::new(ErrorKind::Closed, "database is closed")
}

fn validate_options(options: &DatabaseOptions) -> Result<()> {
    if options.cache_size == 0
        || options.statement_memory_limit == 0
        || options.undo_memory_limit == 0
    {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            "memory budgets must be positive",
        ));
    }
    Ok(())
}

fn builder(options: &DatabaseOptions) -> redb::Builder {
    let mut builder = redb::Database::builder();
    builder.set_cache_size(options.cache_size);
    builder.set_check_integrity_on_open(options.check_integrity_on_open);
    builder
}

fn initialize(native: &redb::Database) -> Result<()> {
    let mut txn = native.begin_write().map_err(transaction_error)?;
    txn.set_durability(redb::Durability::Immediate)
        .map_err(|e| Error::caused_by(ErrorKind::Storage, e))?;
    for definition in layout::TABLES {
        txn.open_table(definition).map_err(table_error)?;
    }
    {
        let mut meta = txn
            .open_table(PhysicalTable::Meta.definition())
            .map_err(table_error)?;
        meta.insert(layout::MARKER_KEY, layout::MARKER)
            .map_err(storage_error)?;
        meta.insert(
            layout::FORMAT_KEY,
            layout::FORMAT_VERSION.to_be_bytes().as_slice(),
        )
        .map_err(storage_error)?;
        meta.insert(layout::FEATURES_KEY, 0_u64.to_be_bytes().as_slice())
            .map_err(storage_error)?;
        meta.insert(layout::NEXT_OBJECT_ID, 1_u64.to_be_bytes().as_slice())
            .map_err(storage_error)?;
        meta.insert(layout::CATALOG_VERSION, 0_u64.to_be_bytes().as_slice())
            .map_err(storage_error)?;
    }
    txn.commit().map_err(commit_error)
}

fn validate(native: &redb::Database) -> Result<()> {
    let txn = native.begin_read().map_err(transaction_error)?;
    let meta = txn
        .open_table(PhysicalTable::Meta.definition())
        .map_err(format_table_error)?;
    if !meta
        .get(layout::MARKER_KEY)
        .map_err(storage_error)?
        .is_some_and(|marker| marker.value() == layout::MARKER)
    {
        return Err(Error::new(
            ErrorKind::InvalidDatabase,
            "missing mqlite file marker",
        ));
    }
    let version = meta
        .get(layout::FORMAT_KEY)
        .map_err(storage_error)?
        .ok_or_else(|| Error::new(ErrorKind::InvalidDatabase, "missing logical format version"))?;
    if version.value() != layout::FORMAT_VERSION.to_be_bytes() {
        return Err(Error::new(
            ErrorKind::UnsupportedFormat,
            "unsupported mqlite logical format",
        ));
    }
    let features = meta
        .get(layout::FEATURES_KEY)
        .map_err(storage_error)?
        .ok_or_else(|| Error::new(ErrorKind::InvalidDatabase, "missing feature flags"))?;
    if features.value() != 0_u64.to_be_bytes() {
        return Err(Error::new(
            ErrorKind::UnsupportedFormat,
            "unsupported mqlite feature flags",
        ));
    }
    for key in [layout::NEXT_OBJECT_ID, layout::CATALOG_VERSION] {
        let value = meta
            .get(key)
            .map_err(storage_error)?
            .ok_or_else(|| Error::new(ErrorKind::InvalidDatabase, "missing catalog metadata"))?;
        let bytes: [u8; 8] = value
            .value()
            .try_into()
            .map_err(|_| Error::new(ErrorKind::Corrupt, "invalid catalog metadata"))?;
        if key == layout::NEXT_OBJECT_ID && u64::from_be_bytes(bytes) == 0 {
            return Err(Error::new(ErrorKind::Corrupt, "invalid object allocator"));
        }
    }
    for definition in layout::TABLES {
        txn.open_table(definition).map_err(format_table_error)?;
    }
    if txn.list_tables().map_err(storage_error)?.count() != layout::TABLES.len()
        || txn
            .list_multimap_tables()
            .map_err(storage_error)?
            .next()
            .is_some()
    {
        return Err(Error::new(
            ErrorKind::UnsupportedFormat,
            "unexpected physical tables",
        ));
    }
    Ok(())
}

fn database_error(err: redb::DatabaseError) -> Error {
    use redb::DatabaseError::*;
    let kind = match &err {
        DatabaseAlreadyOpen | LockProtocolMismatch | TransactionInProgress => ErrorKind::InUse,
        UpgradeRequired(_) => ErrorKind::UnsupportedFormat,
        Storage(redb::StorageError::Io(io)) if io.kind() == std::io::ErrorKind::InvalidData => {
            ErrorKind::InvalidDatabase
        }
        Storage(redb::StorageError::Io(io)) if io.kind() == std::io::ErrorKind::NotFound => {
            ErrorKind::NotFound
        }
        Storage(redb::StorageError::Corrupted(_)) => ErrorKind::Corrupt,
        _ => ErrorKind::Storage,
    };
    Error::caused_by(kind, err)
}

fn storage_error(err: redb::StorageError) -> Error {
    let kind = match &err {
        redb::StorageError::Corrupted(_) => ErrorKind::Corrupt,
        redb::StorageError::ValueTooLarge(_) => ErrorKind::ResourceLimit,
        _ => ErrorKind::Storage,
    };
    Error::caused_by(kind, err)
}

fn table_error(err: redb::TableError) -> Error {
    match err {
        redb::TableError::Storage(err) => storage_error(err),
        err => Error::caused_by(ErrorKind::Corrupt, err),
    }
}

fn format_table_error(err: redb::TableError) -> Error {
    match err {
        redb::TableError::Storage(err) => storage_error(err),
        err => Error::caused_by(ErrorKind::InvalidDatabase, err),
    }
}

fn transaction_error(err: redb::TransactionError) -> Error {
    match err {
        redb::TransactionError::Storage(err) => storage_error(err),
        redb::TransactionError::WouldBlock => Error::caused_by(ErrorKind::Busy, err),
        err => Error::caused_by(ErrorKind::Storage, err),
    }
}

fn commit_error(err: redb::CommitError) -> Error {
    match err {
        redb::CommitError::TransactionPoisoned => Error::caused_by(ErrorKind::RolledBack, err),
        err => Error::caused_by(ErrorKind::CommitUnknown, err),
    }
}

type NativeTable = redb::ReadOnlyTable<&'static [u8], &'static [u8]>;

/// A native read root is immutable. Each logical read transaction has its own
/// Arc lease, though consecutive statements can share the same committed root.
pub(crate) struct ReadSnapshot {
    tables: [NativeTable; 5],
}

impl ReadSnapshot {
    fn open(database: &redb::Database) -> Result<Self> {
        let txn = database.begin_read().map_err(transaction_error)?;
        let [a, b, c, d, e] =
            layout::TABLES.map(|definition| txn.open_table(definition).map_err(table_error));
        Ok(Self {
            tables: [a?, b?, c?, d?, e?],
        })
    }

    pub(crate) fn get_pinned(
        &self,
        table: PhysicalTable,
        key: &[u8],
    ) -> Result<Option<redb::OwnedAccessGuard<&'static [u8]>>> {
        self.table(table).get_owned(key).map_err(storage_error)
    }

    fn table(&self, table: PhysicalTable) -> &NativeTable {
        &self.tables[table as usize]
    }
}

#[derive(Default)]
pub(crate) struct SnapshotCache {
    epoch: AtomicU64,
    current: RwLock<Option<(u64, Arc<ReadSnapshot>)>>,
}

impl std::fmt::Debug for SnapshotCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotCache")
    }
}

impl SnapshotCache {
    fn acquire(&self, database: &redb::Database) -> Result<Arc<ReadSnapshot>> {
        let epoch = self.epoch.load(Ordering::Acquire);
        {
            let cached = self.current.read().unwrap();
            if let Some((generation, snapshot)) = &*cached {
                let usable =
                    *generation == epoch || (epoch & 1 != 0 && generation.wrapping_add(1) == epoch);
                if usable && self.epoch.load(Ordering::Acquire) == epoch {
                    // During publication the previous root is still a valid
                    // snapshot for a reader overlapping the writer's commit.
                    return Ok(snapshot.clone());
                }
            }
        }
        let mut cached = self.current.write().unwrap();
        let epoch = self.epoch.load(Ordering::Acquire);
        if let Some((generation, snapshot)) = &*cached
            && (*generation == epoch || (epoch & 1 != 0 && generation.wrapping_add(1) == epoch))
        {
            return Ok(snapshot.clone());
        }
        if epoch & 1 != 0 {
            drop(cached);
            return Ok(Arc::new(ReadSnapshot::open(database)?));
        }
        let snapshot = Arc::new(ReadSnapshot::open(database)?);
        if self.epoch.load(Ordering::Acquire) == epoch {
            *cached = Some((epoch, snapshot.clone()));
        }
        Ok(snapshot)
    }

    fn clear(&self) {
        let old = self.current.write().unwrap().take();
        drop(old);
    }

    fn publish(&self) -> SnapshotPublication<'_> {
        let previous = self.epoch.fetch_add(1, Ordering::AcqRel);
        debug_assert_eq!(previous & 1, 0);
        SnapshotPublication(self)
    }
}

struct SnapshotPublication<'a>(&'a SnapshotCache);

impl Drop for SnapshotPublication<'_> {
    fn drop(&mut self) {
        // Drop the cached old root before publishing the new even epoch.
        self.0.clear();
        self.0.epoch.fetch_add(1, Ordering::Release);
    }
}

pub(crate) enum StorageTxn {
    Read(Arc<ReadSnapshot>),
    Write {
        native: Box<redb::WriteTransaction>,
        snapshots: Arc<SnapshotCache>,
    },
}

impl std::fmt::Debug for StorageTxn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Read(_) => f.write_str("Read"),
            Self::Write { .. } => f.write_str("Write"),
        }
    }
}

impl StorageTxn {
    pub(crate) fn commit(self) -> Result<()> {
        match self {
            Self::Read(_) => Ok(()),
            Self::Write { native, snapshots } => {
                let _publication = snapshots.publish();
                native.commit().map_err(commit_error)
            }
        }
    }

    pub(crate) fn rollback(self) -> Result<()> {
        match self {
            Self::Read(_) => Ok(()),
            Self::Write { native, .. } => native.abort().map_err(storage_error),
        }
    }

    pub(crate) fn with_value<T>(
        &self,
        table: PhysicalTable,
        key: &[u8],
        read: impl FnOnce(Option<&[u8]>) -> Result<T>,
    ) -> Result<T> {
        match self {
            Self::Read(snapshot) => {
                let table = snapshot.table(table);
                let value = table.get(key).map_err(storage_error)?;
                read(value.as_ref().map(|v| v.value()))
            }
            Self::Write { native, .. } => {
                let table = native.open_table(table.definition()).map_err(table_error)?;
                let value = table.get(key).map_err(storage_error)?;
                read(value.as_ref().map(|v| v.value()))
            }
        }
    }

    pub(crate) fn put(&self, table: PhysicalTable, key: &[u8], value: &[u8]) -> Result<()> {
        let Self::Write { native, .. } = self else {
            return Err(Error::new(
                ErrorKind::ReadOnly,
                "write in read-only transaction",
            ));
        };
        let mut table = native.open_table(table.definition()).map_err(table_error)?;
        table.insert(key, value).map_err(storage_error)?;
        Ok(())
    }

    pub(crate) fn delete(&self, table: PhysicalTable, key: &[u8]) -> Result<()> {
        let Self::Write { native, .. } = self else {
            return Err(Error::new(
                ErrorKind::ReadOnly,
                "write in read-only transaction",
            ));
        };
        let mut table = native.open_table(table.definition()).map_err(table_error)?;
        table.remove(key).map_err(storage_error)?;
        Ok(())
    }

    /// Visit scoped entries in key order. Return false from the visitor to stop.
    pub(crate) fn visit(
        &self,
        table: PhysicalTable,
        bounds: (Bound<&[u8]>, Bound<&[u8]>),
        reverse: bool,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        macro_rules! scan {
            ($table:expr) => {{
                let table = $table;
                let mut entries = table.range(bounds).map_err(storage_error)?;
                loop {
                    let next = if reverse {
                        entries.next_back()
                    } else {
                        entries.next()
                    };
                    let Some(entry) = next else { break };
                    let (key, value) = entry.map_err(storage_error)?;
                    if !visit(key.value(), value.value())? {
                        break;
                    }
                }
            }};
        }
        match self {
            Self::Read(snapshot) => scan!(snapshot.table(table)),
            Self::Write { native, .. } => {
                scan!(native.open_table(table.definition()).map_err(table_error)?)
            }
        }
        Ok(())
    }
}

type NativeRange = redb::OwnedRange<&'static [u8], &'static [u8]>;

/// A read iterator retains its snapshot. A write iterator uses bounded owned
/// batches so the same physical table can be reopened for another operator.
pub(crate) struct RangeCursor {
    table: PhysicalTable,
    lower: Vec<u8>,
    upper: Option<Vec<u8>>,
    reverse: bool,
    state: ScanState,
}

// The enclosing range cursor is already boxed by the row executor.
#[allow(clippy::large_enum_variant)]
enum ScanState {
    Read(NativeRange),
    Write {
        batch: std::vec::IntoIter<(Vec<u8>, Vec<u8>)>,
        continuation: Option<Vec<u8>>,
        exhausted: bool,
    },
}

impl RangeCursor {
    pub(crate) fn new(
        txn: &StorageTxn,
        table: PhysicalTable,
        lower: Vec<u8>,
        upper: Option<Vec<u8>>,
        reverse: bool,
    ) -> Result<Self> {
        let state = match txn {
            StorageTxn::Read(read) => {
                let handle = read.table(table);
                let range = handle
                    .range_owned((
                        Bound::Included(lower.as_slice()),
                        upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
                    ))
                    .map_err(storage_error)?;
                ScanState::Read(range)
            }
            StorageTxn::Write { .. } => ScanState::Write {
                batch: Vec::new().into_iter(),
                continuation: None,
                exhausted: false,
            },
        };
        Ok(Self {
            table,
            lower,
            upper,
            reverse,
            state,
        })
    }

    pub(crate) fn next<T>(
        &mut self,
        txn: &StorageTxn,
        budget: usize,
        read: impl FnOnce(&[u8], &[u8]) -> Result<T>,
    ) -> Result<Option<T>> {
        match &mut self.state {
            ScanState::Read(range) => {
                let entry = if self.reverse {
                    range.next_back()
                } else {
                    range.next()
                };
                entry
                    .map(|entry| {
                        let (key, value) = entry.map_err(storage_error)?;
                        read(key.value(), value.value())
                    })
                    .transpose()
            }
            ScanState::Write {
                batch,
                continuation,
                exhausted,
            } => {
                if batch.len() == 0 && !*exhausted {
                    let lower = if self.reverse {
                        Bound::Included(self.lower.as_slice())
                    } else {
                        continuation
                            .as_deref()
                            .map_or(Bound::Included(self.lower.as_slice()), Bound::Excluded)
                    };
                    let upper = if self.reverse {
                        continuation
                            .as_deref()
                            .or(self.upper.as_deref())
                            .map_or(Bound::Unbounded, Bound::Excluded)
                    } else {
                        self.upper
                            .as_deref()
                            .map_or(Bound::Unbounded, Bound::Excluded)
                    };
                    let mut output = Vec::new();
                    let mut bytes = 0usize;
                    let mut stopped = false;
                    txn.visit(self.table, (lower, upper), self.reverse, |key, value| {
                        let size = key
                            .len()
                            .saturating_add(value.len())
                            .saturating_add(2 * size_of::<Vec<u8>>());
                        if bytes.saturating_add(size) > budget {
                            if output.is_empty() {
                                return Err(Error::new(
                                    ErrorKind::ResourceLimit,
                                    "scan entry exceeds the statement budget",
                                ));
                            }
                            stopped = true;
                            return Ok(false);
                        }
                        bytes += size;
                        output.push((key.to_vec(), value.to_vec()));
                        if output.len() == 64 {
                            stopped = true;
                            Ok(false)
                        } else {
                            Ok(true)
                        }
                    })?;
                    if let Some((last, _)) = output.last() {
                        *continuation = Some(last.clone());
                    }
                    *exhausted = !stopped;
                    *batch = output.into_iter();
                }
                batch
                    .next()
                    .map(|(key, value)| read(&key, &value))
                    .transpose()
            }
        }
    }
}
