//! Verify small actual concurrent SQL histories against every legal serial order.

mod support;

use mqlite::{Database, ErrorKind, Mode, Result, ValueRef};
use std::{
    sync::{Arc, Barrier},
    thread,
    time::Instant,
};

const KEYS: usize = 6;
type Model = [Option<i32>; KEYS];

#[derive(Clone, Copy, Debug)]
enum Operation {
    Point(usize),
    Range(usize, usize),
    ValueRange(i32, i32),
    Increment(usize, i32),
    Insert(usize, i32),
    Delete(usize),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Observed {
    Point(Option<i32>),
    Range(i64, Option<i64>),
    Affected(u64),
}

impl Operation {
    fn run(self, tx: &mut mqlite::Transaction<'_>) -> Result<Observed> {
        let id = |key: usize| ValueRef::Integer(key as i32);
        Ok(match self {
            Self::Point(key) => {
                let row = tx.query_optional("SELECT n FROM state WHERE id=$1", &[id(key)])?;
                Observed::Point(row.map(|row| match row.get(0) {
                    Some(ValueRef::Integer(n)) => n,
                    _ => panic!("wrong point type"),
                }))
            }
            Self::Range(low, high) => aggregate(
                tx,
                "SELECT COUNT(*),SUM(n) FROM state WHERE id >= $1 AND id < $2",
                &[id(low), id(high)],
            )?,
            Self::ValueRange(low, high) => aggregate(
                tx,
                "SELECT COUNT(*),SUM(n) FROM state WHERE n >= $1 AND n < $2",
                &[ValueRef::Integer(low), ValueRef::Integer(high)],
            )?,
            Self::Increment(key, delta) => Observed::Affected(tx.execute(
                "UPDATE state SET n=n+$2 WHERE id=$1",
                &[id(key), ValueRef::Integer(delta)],
            )?),
            Self::Insert(key, value) => Observed::Affected(tx.execute(
                "INSERT INTO state VALUES($1,$2) ON CONFLICT(id) DO NOTHING",
                &[id(key), ValueRef::Integer(value)],
            )?),
            Self::Delete(key) => {
                Observed::Affected(tx.execute("DELETE FROM state WHERE id=$1", &[id(key)])?)
            }
        })
    }

    fn model(self, state: &mut Model) -> Observed {
        match self {
            Self::Point(key) => Observed::Point(state[key]),
            Self::Range(low, high) => {
                let mut count = 0;
                let mut sum = 0;
                for n in state[low..high].iter().flatten() {
                    count += 1;
                    sum += i64::from(*n);
                }
                Observed::Range(count, (count != 0).then_some(sum))
            }
            Self::ValueRange(low, high) => {
                let mut count = 0;
                let mut sum = 0;
                for &n in state.iter().flatten().filter(|&&n| n >= low && n < high) {
                    count += 1;
                    sum += i64::from(n);
                }
                Observed::Range(count, (count != 0).then_some(sum))
            }
            Self::Increment(key, delta) => {
                let count = if let Some(n) = &mut state[key] {
                    *n += delta;
                    1
                } else {
                    0
                };
                Observed::Affected(count)
            }
            Self::Insert(key, value) => {
                let count = if state[key].is_none() {
                    state[key] = Some(value);
                    1
                } else {
                    0
                };
                Observed::Affected(count)
            }
            Self::Delete(key) => Observed::Affected(u64::from(state[key].take().is_some())),
        }
    }
}

fn aggregate(
    tx: &mut mqlite::Transaction<'_>,
    sql: &str,
    params: &[ValueRef<'_>],
) -> Result<Observed> {
    let row = tx.query_optional(sql, params)?.unwrap();
    let Some(ValueRef::BigInt(count)) = row.get(0) else {
        panic!("wrong count type")
    };
    let sum = match row.get(1) {
        Some(ValueRef::BigInt(sum)) => Some(sum),
        Some(ValueRef::Null) => None,
        _ => panic!("wrong sum type"),
    };
    Ok(Observed::Range(count, sum))
}

#[derive(Debug)]
struct History {
    began: Instant,
    finished: Instant,
    committed: bool,
    operations: Vec<(Operation, Observed)>,
}

fn next(rng: &mut u64) -> u64 {
    *rng = rng.wrapping_add(0x9e3779b97f4a7c15);
    let mut n = *rng;
    n = (n ^ (n >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    n = (n ^ (n >> 27)).wrapping_mul(0x94d049bb133111eb);
    n ^ (n >> 31)
}

fn operations(mut rng: u64) -> Vec<Operation> {
    let mut result = Vec::new();
    for _ in 0..8 {
        let word = next(&mut rng);
        let key = (word % KEYS as u64) as usize;
        let operation = match (word >> 8) % 6 {
            0 => Operation::Point(key),
            1 => Operation::Range(key, key + 1 + ((word >> 16) as usize % (KEYS - key))),
            2 => Operation::Increment(key, ((word >> 16) % 7) as i32 - 3),
            3 => Operation::Insert(key, ((word >> 16) % 100) as i32),
            4 => {
                let low = ((word >> 16) % 100) as i32 - 10;
                Operation::ValueRange(low, low + 1 + ((word >> 24) % 40) as i32)
            }
            _ => Operation::Delete(key),
        };
        result.push(operation);
    }
    result
}

fn serializable(histories: &[History], state: Model, expected: &Model, used: u32) -> bool {
    let all = (1u32 << histories.len()) - 1;
    if used == all {
        return &state == expected;
    }
    for (i, history) in histories.iter().enumerate() {
        let bit = 1u32 << i;
        if used & bit != 0 {
            continue;
        }
        // Respect completion-before-invocation edges, including a writer that
        // did not begin until another connection's commit was acknowledged.
        if histories
            .iter()
            .enumerate()
            .any(|(j, other)| used & (1u32 << j) == 0 && j != i && other.finished <= history.began)
        {
            continue;
        }
        let mut next = state;
        if history
            .operations
            .iter()
            .all(|(operation, observed)| operation.model(&mut next) == *observed)
            && serializable(histories, next, expected, used | bit)
        {
            return true;
        }
    }
    false
}

#[test]
fn concurrent_sql_histories_have_a_legal_committed_serialization() -> Result<()> {
    for seed in 0..32u64 {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::create_new(&dir.path().join("db"), support::options())?;
        let mut setup = db.connect()?;
        setup.execute(
            "CREATE TABLE state(id INTEGER PRIMARY KEY,n INTEGER NOT NULL)",
            &[],
        )?;
        setup.execute("CREATE INDEX by_value ON state(n)", &[])?;
        setup.execute("INSERT INTO state VALUES(0,10),(1,20),(2,30),(3,40)", &[])?;
        let initial = [Some(10), Some(20), Some(30), Some(40), None, None];
        let start = Arc::new(Barrier::new(5));
        let mut workers = Vec::new();
        for id in 0..4 {
            let db = db.clone();
            let start = start.clone();
            workers.push(thread::spawn(move || -> Result<History> {
                let mut connection = db.connect()?;
                let operations = operations(seed.wrapping_mul(0xd6e8feb86659fd93) ^ id);
                start.wait();
                let began = Instant::now();
                let mut tx = connection.transaction(Mode::ReadWrite)?;
                let mut observed = Vec::new();
                for operation in operations {
                    observed.push((operation, operation.run(&mut tx)?));
                    thread::yield_now();
                }
                let committed = match tx.commit() {
                    Ok(()) => true,
                    Err(error) if error.kind() == ErrorKind::SerializationFailure => false,
                    Err(error) => return Err(error),
                };
                Ok(History {
                    began,
                    finished: Instant::now(),
                    committed,
                    operations: observed,
                })
            }));
        }
        start.wait();
        let mut committed = Vec::new();
        for worker in workers {
            let history = worker.join().unwrap()?;
            if history.committed {
                committed.push(history);
            }
        }
        assert!(
            !committed.is_empty(),
            "seed {seed}: no transaction committed"
        );
        let mut actual = [None; KEYS];
        let mut rows = setup.query("SELECT id,n FROM state ORDER BY id", &[])?;
        while let Some(row) = rows.next()? {
            let (Some(ValueRef::Integer(key)), Some(ValueRef::Integer(value))) =
                (row.get(0), row.get(1))
            else {
                panic!("wrong row type")
            };
            actual[key as usize] = Some(value);
        }
        rows.close()?;
        assert!(
            serializable(&committed, initial, &actual, 0),
            "seed {seed}: no serial order for {committed:#?}; actual {actual:?}"
        );
        db.check_integrity()?;
        drop(setup);
        db.close()?;
    }
    Ok(())
}
