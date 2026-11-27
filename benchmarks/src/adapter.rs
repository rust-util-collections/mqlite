//! Local public SQL adapters with matched commit boundaries and durability.

use futures::executor::block_on;
use std::{
    collections::VecDeque,
    fmt,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Engine {
    Mqldb,
    Sqlite,
    Turso,
}

impl Engine {
    pub const ALL: [Self; 3] = [Self::Mqldb, Self::Sqlite, Self::Turso];

    pub fn name(self) -> &'static str {
        match self {
            Self::Mqldb => "mqldb",
            Self::Sqlite => "sqlite",
            Self::Turso => "turso",
        }
    }

    pub fn parse(name: &str) -> std::result::Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|engine| engine.name() == name)
            .ok_or_else(|| format!("unknown benchmark engine {name:?}"))
    }
}

#[derive(Debug)]
pub struct Failure {
    pub message: String,
    pub retryable: bool,
    pub uncertain: bool,
    pub rolled_back: bool,
}

impl Failure {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
            uncertain: false,
            rolled_back: false,
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Failure {}

impl From<mqldb::Error> for Failure {
    fn from(e: mqldb::Error) -> Self {
        Self {
            retryable: matches!(
                e.kind(),
                mqldb::ErrorKind::Busy | mqldb::ErrorKind::SerializationFailure
            ),
            uncertain: e.kind() == mqldb::ErrorKind::CommitUnknown,
            rolled_back: matches!(
                e.kind(),
                mqldb::ErrorKind::SerializationFailure | mqldb::ErrorKind::RolledBack
            ),
            message: e.to_string(),
        }
    }
}
impl From<rusqlite::Error> for Failure {
    fn from(e: rusqlite::Error) -> Self {
        let retryable = matches!(e, rusqlite::Error::SqliteFailure(error, _)
            if matches!(error.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked));
        Self {
            message: e.to_string(),
            retryable,
            uncertain: false,
            rolled_back: false,
        }
    }
}
impl From<turso::Error> for Failure {
    fn from(e: turso::Error) -> Self {
        Self {
            retryable: matches!(e, turso::Error::Busy(_) | turso::Error::BusySnapshot(_)),
            uncertain: false,
            rolled_back: false,
            message: e.to_string(),
        }
    }
}

pub type Result<T> = std::result::Result<T, Failure>;

#[derive(Default)]
struct WriterState {
    occupied: bool,
    pending: VecDeque<Arc<Condvar>>,
}

/// Optional application-side FIFO admission for both native single-writer
/// baselines. It prevents a saturated benchmark from measuring starvation
/// caused by the busy-handler retry policy rather than durable SQL throughput.
#[derive(Default)]
pub struct FairWriters {
    state: Mutex<WriterState>,
}

pub struct FairPermit(Arc<FairWriters>);

impl FairWriters {
    fn acquire(self: &Arc<Self>, deadline: Instant) -> Result<FairPermit> {
        let mut state = self.state.lock().unwrap();
        if Instant::now() >= deadline {
            return Err(Self::expired());
        }
        if !state.occupied && state.pending.is_empty() {
            state.occupied = true;
            return Ok(FairPermit(self.clone()));
        }
        // Only the current head is signaled. Avoid waking every blocked
        // baseline writer for each single native durable commit.
        let waiter = Arc::new(Condvar::new());
        state.pending.push_back(waiter.clone());
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                state.pending.retain(|queued| !Arc::ptr_eq(queued, &waiter));
                if !state.occupied {
                    Self::wake_head(&state);
                }
                return Err(Self::expired());
            }
            if !state.occupied
                && state
                    .pending
                    .front()
                    .is_some_and(|head| Arc::ptr_eq(head, &waiter))
            {
                state.pending.pop_front();
                state.occupied = true;
                return Ok(FairPermit(self.clone()));
            }
            (state, _) = waiter.wait_timeout(state, remaining).unwrap();
        }
    }

    fn expired() -> Failure {
        Failure {
            message: "client writer admission deadline expired".into(),
            retryable: true,
            uncertain: false,
            rolled_back: false,
        }
    }

    fn wake_head(state: &WriterState) {
        if let Some(head) = state.pending.front() {
            head.notify_one();
        }
    }
}

impl Drop for FairPermit {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.occupied = false;
        FairWriters::wake_head(&state);
    }
}

#[cfg(test)]
mod fair_writer_tests {
    use super::*;

    #[test]
    fn fifo_grants_survive_expired_middle_waiter() {
        use std::sync::mpsc;
        use std::thread;
        let gate = Arc::new(FairWriters::default());
        let holder = gate
            .acquire(Instant::now() + Duration::from_secs(2))
            .unwrap();
        let (send, receive) = mpsc::channel();
        let first_gate = gate.clone();
        let first_send = send.clone();
        let first = thread::spawn(move || {
            let _permit = first_gate
                .acquire(Instant::now() + Duration::from_secs(3))
                .unwrap();
            first_send.send(1).unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(2);
        while gate.state.lock().unwrap().pending.len() != 1 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        let middle_gate = gate.clone();
        let middle = thread::spawn(move || {
            middle_gate
                .acquire(Instant::now() + Duration::from_millis(15))
                .err()
                .expect("wait must expire")
        });
        let failure = middle.join().unwrap();
        assert!(failure.retryable && !failure.uncertain);
        let last_gate = gate.clone();
        let last = thread::spawn(move || {
            let _permit = last_gate
                .acquire(Instant::now() + Duration::from_secs(3))
                .unwrap();
            send.send(2).unwrap();
        });
        while gate.state.lock().unwrap().pending.len() != 2 {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        drop(holder);
        assert_eq!(receive.recv_timeout(Duration::from_secs(2)).unwrap(), 1);
        assert_eq!(receive.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
        first.join().unwrap();
        last.join().unwrap();
        assert!(gate.state.lock().unwrap().pending.is_empty());
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Arg<'a> {
    Integer(i32),
    BigInt(i64),
    Text(&'a str),
}

#[derive(Debug, Clone, Copy)]
pub enum Stmt {
    Point,
    Range,
    Increment,
    BatchIncrement,
    Decrement,
    Ledger,
    Seed,
    RowState,
    IndexState,
    LedgerState,
    Begin,
    Commit,
    Rollback,
}

const SQL: [&str; 13] = [
    "SELECT id, payload FROM task WHERE id=$1",
    "SELECT id FROM task WHERE bucket=$1 ORDER BY id LIMIT 20",
    "UPDATE task SET value=value+1 WHERE id=$1",
    "UPDATE task SET value=value+1,bucket=bucket+1 WHERE id=$1",
    "UPDATE task SET value=value-1 WHERE id=$1",
    "INSERT INTO ledger (id, source_id, destination_id) VALUES ($1,$2,$3)",
    "INSERT INTO task (id,bucket,value,payload) VALUES ($1,$2,$3,$4)",
    "SELECT id,bucket,value,payload FROM task ORDER BY id",
    "SELECT bucket,id,0 FROM task ORDER BY bucket,id",
    "SELECT id,source_id,destination_id FROM ledger ORDER BY id",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
];

fn statements(engine: Engine) -> Vec<String> {
    SQL.iter()
        .map(|sql| {
            if engine == Engine::Mqldb {
                (*sql).to_owned()
            } else if *sql == "BEGIN" {
                "BEGIN IMMEDIATE".to_owned()
            } else {
                sql.replace('$', "?")
            }
        })
        .collect()
}

type OracleVisitor<'a> = dyn FnMut([i64; 3], Option<&str>) -> Result<()> + 'a;

pub trait Worker {
    fn admit_writer(&self, _deadline: Instant) -> Result<Option<FairPermit>> {
        Ok(None)
    }
    fn execute(&mut self, stmt: Stmt, args: &[Arg<'_>]) -> Result<u64>;
    fn query(
        &mut self,
        stmt: Stmt,
        args: &[Arg<'_>],
        text: bool,
        visit: &mut dyn FnMut(i64, Option<&str>) -> Result<()>,
    ) -> Result<()>;
    fn verify_rows(&mut self, stmt: Stmt, visit: &mut OracleVisitor<'_>) -> Result<()>;
}

pub enum Database {
    Mqldb(mqldb::Database),
    Sqlite {
        path: PathBuf,
        cache_kib: usize,
        timeout: Duration,
        writers: Option<Arc<FairWriters>>,
        // Keep the WAL open while the measured worker connections disconnect.
        keeper: Mutex<rusqlite::Connection>,
        mapping_bytes: u64,
    },
    Turso {
        db: turso::Database,
        path: PathBuf,
        cache_kib: usize,
        timeout: Duration,
        writers: Option<Arc<FairWriters>>,
    },
}

const SCHEMA: [&str; 2] = [
    "CREATE TABLE task (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, value INTEGER NOT NULL, payload TEXT NOT NULL)",
    "CREATE INDEX task_bucket ON task(bucket)",
];

pub struct Settings {
    pub cache_bytes: usize,
    pub connections: usize,
    pub timeout: Duration,
    pub mmdb_candidate: bool,
    pub baseline_fair_writes: bool,
    pub mapping_bytes: u64,
    pub index_bytes: u64,
    pub block_bytes: usize,
}

impl Database {
    pub fn create(engine: Engine, path: &Path, settings: Settings) -> Result<Self> {
        let Settings {
            cache_bytes,
            connections,
            timeout,
            mmdb_candidate,
            baseline_fair_writes,
            mapping_bytes,
            index_bytes,
            block_bytes,
        } = settings;
        let cache_kib = (cache_bytes / 1024 / connections).max(1);
        match engine {
            Engine::Mqldb => {
                let mut options = mqldb::DatabaseOptions::default();
                options.cache_size = cache_bytes;
                options.write_wait = mqldb::WriteWait::Timeout(timeout);
                if mmdb_candidate {
                    #[cfg(feature = "mmdb-candidate")]
                    {
                        options.backend = mqldb::Backend::MmdbPrototype;
                        options.mmdb_sst_mmap_capacity = mapping_bytes;
                        options.mmdb_sst_index_capacity = index_bytes;
                        options.mmdb_sst_block_size = block_bytes;
                        options.cache_size = cache_bytes.saturating_sub(index_bytes as usize);
                    }
                    #[cfg(not(feature = "mmdb-candidate"))]
                    {
                        return Err(Failure::invalid("build with --features mmdb-candidate"));
                    }
                }
                let db = mqldb::Database::create_new(path, options)?;
                let mut conn = db.connect()?;
                for sql in SCHEMA {
                    conn.execute(sql, &[])?;
                }
                conn.execute("CREATE TABLE ledger (id BIGINT PRIMARY KEY, source_id INTEGER NOT NULL, destination_id INTEGER NOT NULL)", &[])?;
                drop(conn);
                Ok(Self::Mqldb(db))
            }
            Engine::Sqlite => {
                let conn = rusqlite::Connection::open(path)?;
                let journal: String =
                    conn.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
                if !journal.eq_ignore_ascii_case("wal") {
                    return Err(Failure::invalid("SQLite did not select WAL"));
                }
                configure_sqlite(&conn, cache_kib, timeout, 0)?;
                for sql in SCHEMA {
                    conn.execute_batch(sql)?;
                }
                conn.execute_batch("CREATE TABLE ledger (id INTEGER PRIMARY KEY,source_id INTEGER NOT NULL,destination_id INTEGER NOT NULL)")?;
                configure_sqlite(&conn, cache_kib.min(64), timeout, 0)?;
                Ok(Self::Sqlite {
                    path: path.to_path_buf(),
                    cache_kib,
                    timeout,
                    writers: baseline_fair_writes.then(|| Arc::new(FairWriters::default())),
                    keeper: Mutex::new(conn),
                    mapping_bytes,
                })
            }
            Engine::Turso => {
                let name = path
                    .to_str()
                    .ok_or_else(|| Failure::invalid("Turso path must be UTF-8"))?;
                let db = block_on(turso::Builder::new_local(name).build())?;
                let conn = db.connect()?;
                configure_turso(&conn, cache_kib, timeout)?;
                for sql in SCHEMA {
                    block_on(conn.execute(sql, ()))?;
                }
                block_on(conn.execute("CREATE TABLE ledger (id INTEGER PRIMARY KEY, source_id INTEGER NOT NULL,destination_id INTEGER NOT NULL)", ()))?;
                drop(conn);
                Ok(Self::Turso {
                    db,
                    path: path.to_path_buf(),
                    cache_kib,
                    timeout,
                    writers: baseline_fair_writes.then(|| Arc::new(FairWriters::default())),
                })
            }
        }
    }

    pub fn open_existing(engine: Engine, path: &Path, settings: Settings) -> Result<Self> {
        let Settings {
            cache_bytes,
            connections,
            timeout,
            mmdb_candidate,
            baseline_fair_writes,
            mapping_bytes,
            index_bytes,
            block_bytes,
        } = settings;
        let cache_kib = (cache_bytes / 1024 / connections).max(1);
        match engine {
            Engine::Mqldb => {
                let mut options = mqldb::DatabaseOptions::default();
                options.cache_size = cache_bytes;
                options.write_wait = mqldb::WriteWait::Timeout(timeout);
                if mmdb_candidate {
                    #[cfg(feature = "mmdb-candidate")]
                    {
                        options.backend = mqldb::Backend::MmdbPrototype;
                        options.mmdb_sst_mmap_capacity = mapping_bytes;
                        options.mmdb_sst_index_capacity = index_bytes;
                        options.mmdb_sst_block_size = block_bytes;
                        options.cache_size = cache_bytes.saturating_sub(index_bytes as usize);
                    }
                    #[cfg(not(feature = "mmdb-candidate"))]
                    {
                        return Err(Failure::invalid("build with --features mmdb-candidate"));
                    }
                }
                Ok(Self::Mqldb(mqldb::Database::open(path, options)?))
            }
            Engine::Sqlite => {
                let conn = rusqlite::Connection::open_with_flags(
                    path,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE,
                )?;
                configure_sqlite(&conn, cache_kib.min(64), timeout, 0)?;
                Ok(Self::Sqlite {
                    path: path.to_path_buf(),
                    cache_kib,
                    timeout,
                    writers: baseline_fair_writes.then(|| Arc::new(FairWriters::default())),
                    keeper: Mutex::new(conn),
                    mapping_bytes,
                })
            }
            Engine::Turso => {
                if !path.is_file() {
                    return Err(Failure::invalid("missing Turso seed file"));
                }
                let name = path
                    .to_str()
                    .ok_or_else(|| Failure::invalid("Turso path must be UTF-8"))?;
                let db = block_on(turso::Builder::new_local(name).build())?;
                let conn = db.connect()?;
                configure_turso(&conn, cache_kib, timeout)?;
                Ok(Self::Turso {
                    db,
                    path: path.to_path_buf(),
                    cache_kib,
                    timeout,
                    writers: baseline_fair_writes.then(|| Arc::new(FairWriters::default())),
                })
            }
        }
    }

    pub fn writer_stats(&self) -> Option<mqldb::DatabaseStats> {
        match self {
            Self::Mqldb(db) => Some(db.stats()),
            _ => None,
        }
    }

    pub fn close(self) -> Result<()> {
        match self {
            Self::Mqldb(db) => db.close()?,
            Self::Sqlite { keeper, .. } => keeper
                .into_inner()
                .map_err(|_| Failure::invalid("SQLite control connection mutex poisoned"))?
                .close()
                .map_err(|(_, error)| Failure::from(error))?,
            Self::Turso { .. } => {}
        }
        Ok(())
    }

    pub fn worker<T>(&self, run: impl FnOnce(&mut dyn Worker) -> Result<T>) -> Result<T> {
        match self {
            Self::Mqldb(db) => {
                let mut conn = db.connect()?;
                let mut prepared = Vec::new();
                for sql in statements(Engine::Mqldb) {
                    prepared.push(conn.prepare(&sql)?);
                }
                run(&mut MqWorker { conn, prepared })
            }
            Self::Sqlite {
                path,
                cache_kib,
                timeout,
                writers,
                mapping_bytes,
                ..
            } => {
                let conn = rusqlite::Connection::open(path)?;
                configure_sqlite(&conn, *cache_kib, *timeout, *mapping_bytes)?;
                let sql = statements(Engine::Sqlite);
                let prepared = sql
                    .iter()
                    .map(|s| conn.prepare(s))
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                run(&mut SqliteWorker {
                    prepared,
                    writers: writers.clone(),
                })
            }
            Self::Turso {
                db,
                cache_kib,
                timeout,
                writers,
                ..
            } => {
                let conn = db.connect()?;
                configure_turso(&conn, *cache_kib, *timeout)?;
                let mut prepared = Vec::new();
                for sql in statements(Engine::Turso) {
                    prepared.push(block_on(conn.prepare(sql))?);
                }
                // Turso statements keep the native connection alive.
                run(&mut TursoWorker {
                    prepared,
                    writers: writers.clone(),
                })
            }
        }
    }

    pub fn checkpoint(&self) -> Result<()> {
        match self {
            Self::Mqldb(db) => Ok(db.checkpoint()?),
            Self::Sqlite { keeper, .. } => {
                let conn = keeper
                    .lock()
                    .map_err(|_| Failure::invalid("SQLite control connection mutex poisoned"))?;
                conn.execute_batch("PRAGMA synchronous=FULL")?;
                let busy: i64 =
                    conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
                if busy != 0 {
                    return Err(Failure::invalid("SQLite checkpoint remained busy"));
                }
                Ok(())
            }
            Self::Turso { db, .. } => {
                let conn = db.connect()?;
                block_on(async {
                    conn.execute("PRAGMA synchronous=FULL", ()).await?;
                    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
                    let busy = rows
                        .next()
                        .await?
                        .ok_or_else(|| Failure::invalid("Turso checkpoint result missing"))?
                        .get::<i64>(0)?;
                    while rows.next().await?.is_some() {}
                    if busy != 0 {
                        return Err(Failure::invalid("Turso checkpoint remained busy"));
                    }
                    Result::<()>::Ok(())
                })
            }
        }
    }

    pub fn maintenance_stats(&self) -> Result<MaintenanceStats> {
        fn wal_bytes(path: &Path) -> Result<u64> {
            let mut wal = path.as_os_str().to_os_string();
            wal.push("-wal");
            match std::fs::metadata(PathBuf::from(wal)) {
                Ok(metadata) => Ok(metadata.len()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
                Err(error) => Err(Failure::invalid(error.to_string())),
            }
        }
        match self {
            Self::Mqldb(db) => {
                let stats = db.storage_stats()?;
                Ok(MaintenanceStats {
                    native: Some(NativeMaintenance {
                        native_cache_bytes: stats.native_cache_bytes,
                        logical_cache_bytes: stats.logical_cache_bytes,
                        mapped_sst_bytes: stats.mapped_sst_bytes,
                        mapping_capacity_fallbacks: stats.mapping_capacity_fallbacks,
                        mapping_failures: stats.mapping_failures,
                        retained_sst_index_bytes: stats.retained_sst_index_bytes,
                        index_capacity_fallbacks: stats.index_capacity_fallbacks,
                        index_allocation_failures: stats.index_allocation_failures,
                        memtable_bytes: stats.memtable_bytes,
                        immutable_memtables: stats.immutable_memtables,
                        compaction_pending: stats.compaction_pending,
                        cache_read_hits: stats.cache_read_hits,
                        cache_read_misses: stats.cache_read_misses,
                        bytes_written: stats.bytes_written,
                        compaction_bytes_written: stats.compaction_bytes_written,
                        compactions_completed: stats.compactions_completed,
                        flushes_completed: stats.flushes_completed,
                    }),
                    wal_bytes: None,
                })
            }
            Self::Sqlite { path, .. } | Self::Turso { path, .. } => Ok(MaintenanceStats {
                native: None,
                wal_bytes: Some(wal_bytes(path)?),
            }),
        }
    }

    pub fn drain_pending_compaction(&self) -> Result<bool> {
        if let Self::Mqldb(db) = self
            && db.storage_stats()?.compaction_pending
        {
            db.compact()?;
            return Ok(true);
        }
        Ok(false)
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct MaintenanceStats {
    pub wal_bytes: Option<u64>,
    pub native: Option<NativeMaintenance>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct NativeMaintenance {
    pub native_cache_bytes: u64,
    pub logical_cache_bytes: u64,
    pub mapped_sst_bytes: u64,
    pub mapping_capacity_fallbacks: u64,
    pub mapping_failures: u64,
    pub retained_sst_index_bytes: u64,
    pub index_capacity_fallbacks: u64,
    pub index_allocation_failures: u64,
    pub memtable_bytes: u64,
    pub immutable_memtables: usize,
    pub compaction_pending: bool,
    pub cache_read_hits: u64,
    pub cache_read_misses: u64,
    pub bytes_written: Option<u64>,
    pub compaction_bytes_written: Option<u64>,
    pub compactions_completed: Option<u64>,
    pub flushes_completed: Option<u64>,
}

fn configure_sqlite(
    conn: &rusqlite::Connection,
    cache_kib: usize,
    timeout: Duration,
    mapping_bytes: u64,
) -> Result<()> {
    conn.busy_timeout(timeout)?;
    conn.execute_batch(&format!(
        "PRAGMA synchronous=FULL; PRAGMA cache_size=-{cache_kib}; PRAGMA foreign_keys=ON"
    ))?;
    let effective: i64 =
        conn.query_row(&format!("PRAGMA mmap_size={mapping_bytes}"), [], |row| {
            row.get(0)
        })?;
    if effective < 0 || effective as u64 != mapping_bytes {
        return Err(Failure::invalid(format!(
            "SQLite mmap_size mismatch: requested {mapping_bytes}, observed {effective}"
        )));
    }
    let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
    let journal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    let cache: i64 = conn.query_row("PRAGMA cache_size", [], |row| row.get(0))?;
    let wait: i64 = conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
    if synchronous != 2 || !journal.eq_ignore_ascii_case("wal") {
        return Err(Failure::invalid(format!(
            "SQLite durability mismatch: {journal}/{synchronous}"
        )));
    }
    if cache != -(cache_kib as i64) || wait != timeout.as_millis() as i64 {
        return Err(Failure::invalid(format!(
            "SQLite cache/wait mismatch: {cache}/{wait}"
        )));
    }
    Ok(())
}

fn configure_turso(conn: &turso::Connection, cache_kib: usize, timeout: Duration) -> Result<()> {
    conn.busy_timeout(timeout)?;
    block_on(async {
        conn.execute("PRAGMA synchronous=FULL", ()).await?;
        conn.execute(format!("PRAGMA cache_size=-{cache_kib}"), ())
            .await?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let mut rows = conn.query("PRAGMA synchronous", ()).await?;
        let mode = rows
            .next()
            .await?
            .ok_or_else(|| Failure::invalid("Turso synchronous not reported"))?
            .get::<i64>(0)?;
        while rows.next().await?.is_some() {}
        let mut rows = conn.query("PRAGMA journal_mode", ()).await?;
        let journal = rows
            .next()
            .await?
            .ok_or_else(|| Failure::invalid("Turso journal mode not reported"))?
            .get::<String>(0)?;
        while rows.next().await?.is_some() {}
        let mut rows = conn.query("PRAGMA cache_size", ()).await?;
        let cache = rows
            .next()
            .await?
            .ok_or_else(|| Failure::invalid("Turso cache size not reported"))?
            .get::<i64>(0)?;
        while rows.next().await?.is_some() {}
        let mut rows = conn.query("PRAGMA busy_timeout", ()).await?;
        let wait = rows
            .next()
            .await?
            .ok_or_else(|| Failure::invalid("Turso busy timeout not reported"))?
            .get::<i64>(0)?;
        while rows.next().await?.is_some() {}
        if mode != 2 || !journal.eq_ignore_ascii_case("wal") {
            return Err(Failure::invalid(format!(
                "Turso durability mismatch: {journal}/{mode}"
            )));
        }
        if cache != -(cache_kib as i64) || wait != timeout.as_millis() as i64 {
            return Err(Failure::invalid(format!(
                "Turso cache/wait mismatch: {cache}/{wait}"
            )));
        }
        Ok(())
    })
}

struct MqWorker {
    conn: mqldb::Connection,
    prepared: Vec<mqldb::PreparedStatement>,
}

fn mq_args<T>(args: &[Arg<'_>], run: impl FnOnce(mqldb::Params<'_>) -> T) -> T {
    let mut values = [mqldb::ValueRef::Null; 4];
    for (slot, value) in values.iter_mut().zip(args) {
        *slot = match value {
            Arg::Integer(i) => mqldb::ValueRef::Integer(*i),
            Arg::BigInt(i) => mqldb::ValueRef::BigInt(*i),
            Arg::Text(s) => mqldb::ValueRef::Text(s),
        };
    }
    run(&values[..args.len()])
}

impl Worker for MqWorker {
    fn execute(&mut self, stmt: Stmt, args: &[Arg<'_>]) -> Result<u64> {
        Ok(mq_args(args, |args| {
            self.conn.execute(&self.prepared[stmt as usize], args)
        })?)
    }
    fn query(
        &mut self,
        stmt: Stmt,
        args: &[Arg<'_>],
        text: bool,
        visit: &mut dyn FnMut(i64, Option<&str>) -> Result<()>,
    ) -> Result<()> {
        let mut rows = mq_args(args, |args| {
            self.conn.query(&self.prepared[stmt as usize], args)
        })?;
        while let Some(row) = rows.next()? {
            let integer = match row.get(0) {
                Some(mqldb::ValueRef::Integer(i)) => i as i64,
                Some(mqldb::ValueRef::BigInt(i)) => i,
                _ => return Err(Failure::invalid("mqldb integer result mismatch")),
            };
            let text = if text {
                match row.get(1) {
                    Some(mqldb::ValueRef::Text(s)) => Some(s),
                    _ => return Err(Failure::invalid("mqldb text result mismatch")),
                }
            } else {
                None
            };
            visit(integer, text)?;
        }
        Ok(())
    }

    fn verify_rows(&mut self, stmt: Stmt, visit: &mut OracleVisitor<'_>) -> Result<()> {
        let task_rows = matches!(stmt, Stmt::RowState);
        let mut rows = self.conn.query(&self.prepared[stmt as usize], &[])?;
        while let Some(row) = rows.next()? {
            let integer = |index| match row.get(index) {
                Some(mqldb::ValueRef::Integer(value)) => Ok(i64::from(value)),
                Some(mqldb::ValueRef::BigInt(value)) => Ok(value),
                _ => Err(Failure::invalid("expected integer in oracle row")),
            };
            let payload = if task_rows {
                match row.get(3) {
                    Some(mqldb::ValueRef::Text(text)) => Some(text),
                    _ => return Err(Failure::invalid("expected text in oracle row")),
                }
            } else {
                None
            };
            visit([integer(0)?, integer(1)?, integer(2)?], payload)?;
        }
        Ok(())
    }
}

struct SqliteWorker<'a> {
    prepared: Vec<rusqlite::Statement<'a>>,
    writers: Option<Arc<FairWriters>>,
}

impl rusqlite::ToSql for Arg<'_> {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::{ToSqlOutput, ValueRef};
        Ok(ToSqlOutput::Borrowed(match self {
            Self::Integer(value) => ValueRef::Integer(i64::from(*value)),
            Self::BigInt(value) => ValueRef::Integer(*value),
            Self::Text(value) => ValueRef::Text(value.as_bytes()),
        }))
    }
}

impl Worker for SqliteWorker<'_> {
    fn admit_writer(&self, deadline: Instant) -> Result<Option<FairPermit>> {
        self.writers
            .as_ref()
            .map(|gate| gate.acquire(deadline))
            .transpose()
    }
    fn execute(&mut self, stmt: Stmt, args: &[Arg<'_>]) -> Result<u64> {
        Ok(self.prepared[stmt as usize].execute(rusqlite::params_from_iter(args))? as u64)
    }
    fn query(
        &mut self,
        stmt: Stmt,
        args: &[Arg<'_>],
        text: bool,
        visit: &mut dyn FnMut(i64, Option<&str>) -> Result<()>,
    ) -> Result<()> {
        let mut rows = self.prepared[stmt as usize].query(rusqlite::params_from_iter(args))?;
        while let Some(row) = rows.next()? {
            let second = if text {
                Some(
                    row.get_ref(1)?
                        .as_str()
                        .map_err(|e| Failure::invalid(e.to_string()))?,
                )
            } else {
                None
            };
            visit(row.get(0)?, second)?;
        }
        Ok(())
    }

    fn verify_rows(&mut self, stmt: Stmt, visit: &mut OracleVisitor<'_>) -> Result<()> {
        let task_rows = matches!(stmt, Stmt::RowState);
        let mut rows = self.prepared[stmt as usize].query([])?;
        while let Some(row) = rows.next()? {
            let payload = if task_rows {
                Some(
                    row.get_ref(3)?
                        .as_str()
                        .map_err(|e| Failure::invalid(e.to_string()))?,
                )
            } else {
                None
            };
            visit([row.get(0)?, row.get(1)?, row.get(2)?], payload)?;
        }
        Ok(())
    }
}

struct TursoWorker {
    prepared: Vec<turso::Statement>,
    writers: Option<Arc<FairWriters>>,
}

fn turso_args(args: &[Arg<'_>]) -> Vec<turso::Value> {
    args.iter()
        .map(|arg| match arg {
            Arg::Integer(i) => turso::Value::Integer(*i as i64),
            Arg::BigInt(i) => turso::Value::Integer(*i),
            Arg::Text(s) => turso::Value::Text((*s).into()),
        })
        .collect()
}

impl Worker for TursoWorker {
    fn admit_writer(&self, deadline: Instant) -> Result<Option<FairPermit>> {
        self.writers
            .as_ref()
            .map(|gate| gate.acquire(deadline))
            .transpose()
    }
    fn execute(&mut self, stmt: Stmt, args: &[Arg<'_>]) -> Result<u64> {
        Ok(block_on(
            self.prepared[stmt as usize].execute(turso_args(args)),
        )?)
    }
    fn query(
        &mut self,
        stmt: Stmt,
        args: &[Arg<'_>],
        text: bool,
        visit: &mut dyn FnMut(i64, Option<&str>) -> Result<()>,
    ) -> Result<()> {
        block_on(async {
            let mut rows = self.prepared[stmt as usize].query(turso_args(args)).await?;
            while let Some(row) = rows.next().await? {
                let second = if text {
                    Some(row.get::<String>(1)?)
                } else {
                    None
                };
                visit(row.get::<i64>(0)?, second.as_deref())?;
            }
            Ok(())
        })
    }

    fn verify_rows(&mut self, stmt: Stmt, visit: &mut OracleVisitor<'_>) -> Result<()> {
        block_on(async {
            let task_rows = matches!(stmt, Stmt::RowState);
            let mut rows = self.prepared[stmt as usize].query(()).await?;
            while let Some(row) = rows.next().await? {
                let payload = if task_rows {
                    Some(row.get::<String>(3)?)
                } else {
                    None
                };
                visit([row.get(0)?, row.get(1)?, row.get(2)?], payload.as_deref())?;
            }
            Ok(())
        })
    }
}
