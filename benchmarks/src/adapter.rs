//! Local public SQL adapters with matched commit boundaries and durability.

use futures::executor::block_on;
use std::{
    fmt,
    path::{Path, PathBuf},
    time::Duration,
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
}

#[derive(Debug)]
pub struct Failure {
    pub message: String,
    pub retryable: bool,
    pub uncertain: bool,
}

impl Failure {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
            uncertain: false,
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
            retryable: e.kind() == mqldb::ErrorKind::Busy,
            uncertain: e.kind() == mqldb::ErrorKind::CommitUnknown,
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
        }
    }
}
impl From<turso::Error> for Failure {
    fn from(e: turso::Error) -> Self {
        Self {
            retryable: matches!(e, turso::Error::Busy(_) | turso::Error::BusySnapshot(_)),
            uncertain: false,
            message: e.to_string(),
        }
    }
}

pub type Result<T> = std::result::Result<T, Failure>;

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
    Decrement,
    Ledger,
    Seed,
    Sum,
    RowCount,
    LedgerCount,
    Begin,
    Commit,
    Rollback,
}

const SQL: [&str; 12] = [
    "SELECT id, payload FROM task WHERE id=$1",
    "SELECT id FROM task WHERE bucket=$1 ORDER BY id LIMIT 20",
    "UPDATE task SET value=value+1 WHERE id=$1",
    "UPDATE task SET value=value-1 WHERE id=$1",
    "INSERT INTO ledger (id, source_id, destination_id) VALUES ($1,$2,$3)",
    "INSERT INTO task (id,bucket,value,payload) VALUES ($1,$2,$3,$4)",
    "SELECT SUM(value) FROM task",
    "SELECT COUNT(*) FROM task",
    "SELECT COUNT(*) FROM ledger",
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

pub trait Worker {
    fn execute(&mut self, stmt: Stmt, args: &[Arg<'_>]) -> Result<u64>;
    fn query(
        &mut self,
        stmt: Stmt,
        args: &[Arg<'_>],
        text: bool,
        visit: &mut dyn FnMut(i64, Option<&str>) -> Result<()>,
    ) -> Result<()>;
}

pub enum Database {
    Mqldb(mqldb::Database),
    Sqlite {
        path: PathBuf,
        cache_kib: usize,
        timeout: Duration,
    },
    Turso {
        db: turso::Database,
        cache_kib: usize,
        timeout: Duration,
    },
}

const SCHEMA: [&str; 2] = [
    "CREATE TABLE task (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, value INTEGER NOT NULL, payload TEXT NOT NULL)",
    "CREATE INDEX task_bucket ON task(bucket)",
];

impl Database {
    pub fn create(
        engine: Engine,
        path: &Path,
        cache_bytes: usize,
        connections: usize,
        timeout: Duration,
    ) -> Result<Self> {
        let cache_kib = (cache_bytes / 1024 / connections).max(1);
        match engine {
            Engine::Mqldb => {
                let mut options = mqldb::DatabaseOptions::default();
                options.cache_size = cache_bytes;
                options.write_wait = mqldb::WriteWait::Timeout(timeout);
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
                configure_sqlite(&conn, cache_kib, timeout)?;
                for sql in SCHEMA {
                    conn.execute_batch(sql)?;
                }
                conn.execute_batch("CREATE TABLE ledger (id INTEGER PRIMARY KEY,source_id INTEGER NOT NULL,destination_id INTEGER NOT NULL)")?;
                Ok(Self::Sqlite {
                    path: path.to_path_buf(),
                    cache_kib,
                    timeout,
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
                    cache_kib,
                    timeout,
                })
            }
        }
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
            } => {
                let conn = rusqlite::Connection::open(path)?;
                configure_sqlite(&conn, *cache_kib, *timeout)?;
                let sql = statements(Engine::Sqlite);
                let prepared = sql
                    .iter()
                    .map(|s| conn.prepare(s))
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                run(&mut SqliteWorker { prepared })
            }
            Self::Turso {
                db,
                cache_kib,
                timeout,
            } => {
                let conn = db.connect()?;
                configure_turso(&conn, *cache_kib, *timeout)?;
                let mut prepared = Vec::new();
                for sql in statements(Engine::Turso) {
                    prepared.push(block_on(conn.prepare(sql))?);
                }
                // Turso statements keep the native connection alive.
                run(&mut TursoWorker { prepared })
            }
        }
    }

    pub fn checkpoint(&self) -> Result<()> {
        match self {
            Self::Mqldb(_) => Ok(()),
            Self::Sqlite { path, .. } => {
                let conn = rusqlite::Connection::open(path)?;
                conn.execute_batch("PRAGMA synchronous=FULL; PRAGMA wal_checkpoint(TRUNCATE)")?;
                Ok(())
            }
            Self::Turso { db, .. } => {
                let conn = db.connect()?;
                block_on(async {
                    conn.execute("PRAGMA synchronous=FULL", ()).await?;
                    let mut rows = conn.query("PRAGMA wal_checkpoint(TRUNCATE)", ()).await?;
                    while rows.next().await?.is_some() {}
                    Result::<()>::Ok(())
                })
            }
        }
    }
}

fn configure_sqlite(
    conn: &rusqlite::Connection,
    cache_kib: usize,
    timeout: Duration,
) -> Result<()> {
    conn.busy_timeout(timeout)?;
    conn.execute_batch(&format!(
        "PRAGMA synchronous=FULL; PRAGMA cache_size=-{cache_kib}; PRAGMA foreign_keys=ON"
    ))?;
    let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
    let journal: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    if synchronous != 2 || !journal.eq_ignore_ascii_case("wal") {
        return Err(Failure::invalid(format!(
            "SQLite durability mismatch: {journal}/{synchronous}"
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
        if mode != 2 || !journal.eq_ignore_ascii_case("wal") {
            return Err(Failure::invalid(format!(
                "Turso durability mismatch: {journal}/{mode}"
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
}

struct SqliteWorker<'a> {
    prepared: Vec<rusqlite::Statement<'a>>,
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
}

struct TursoWorker {
    prepared: Vec<turso::Statement>,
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
}
