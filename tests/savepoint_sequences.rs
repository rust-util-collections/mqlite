//! Differential savepoint histories on both native and optimistic SQL paths.

mod support;

use mqlite::{Database, Mode, Result, Value, ValueRef};
use std::collections::BTreeMap;

struct Generator(u64);

impl Generator {
    fn next(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1);
        (self.0 >> 16) % limit
    }
}

#[test]
fn repeated_names_release_and_rollback_match_full_state_snapshots() -> Result<()> {
    for seed in 0..8 {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::create_new(&dir.path().join("db"), support::options())?;
        let mut conn = db.connect()?;
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY,value INTEGER)", &[])?;
        conn.execute("CREATE INDEX by_value ON t(value)", &[])?;
        let insert = conn.prepare("INSERT INTO t VALUES($1,$2)")?;
        let update = conn.prepare("UPDATE t SET value=$2 WHERE id=$1")?;
        let delete = conn.prepare("DELETE FROM t WHERE id=$1")?;
        let read_rows = conn.prepare("SELECT id,value FROM t ORDER BY id")?;
        let read_index = conn.prepare("SELECT id,value FROM t ORDER BY value,id")?;
        let mut state = BTreeMap::new();
        let mut frames = Vec::<(&str, BTreeMap<i32, i32>)>::new();
        let mut rng = Generator(seed);
        let mut tx = conn.transaction(Mode::ReadWrite)?;
        for _ in 0..500 {
            let id = rng.next(24) as i32;
            let value = rng.next(17) as i32 - 8;
            let name = ["a", "b", "c"][rng.next(3) as usize];
            match rng.next(10) {
                0..=4 => {
                    let statement = if state.insert(id, value).is_some() {
                        &update
                    } else {
                        &insert
                    };
                    assert_eq!(
                        tx.execute(
                            statement,
                            &[ValueRef::Integer(id), ValueRef::Integer(value)]
                        )?,
                        1
                    );
                }
                5 => {
                    assert_eq!(
                        tx.execute(&delete, &[ValueRef::Integer(id)])?,
                        u64::from(state.remove(&id).is_some())
                    );
                }
                6..=7 => {
                    tx.execute(format!("SAVEPOINT {name}").as_str(), &[])?;
                    frames.push((name, state.clone()));
                }
                action => {
                    if let Some(position) = frames.iter().rposition(|(marker, _)| *marker == name) {
                        if action == 8 {
                            tx.execute(format!("ROLLBACK TO {name}").as_str(), &[])?;
                            state = frames[position].1.clone();
                            frames.truncate(position + 1);
                        } else {
                            tx.execute(format!("RELEASE {name}").as_str(), &[])?;
                            frames.truncate(position);
                        }
                    }
                }
            }
            let rows = state
                .iter()
                .map(|(&id, &value)| (id, value))
                .collect::<Vec<_>>();
            let mut by_value = rows.clone();
            by_value.sort_by_key(|&(id, value)| (value, id));
            for (stmt, expected) in [(&read_rows, rows), (&read_index, by_value)] {
                let mut results = tx.query(stmt, &[])?;
                for (id, value) in expected {
                    assert_eq!(
                        results.next()?.unwrap().to_owned().values(),
                        &[Value::Integer(id), Value::Integer(value)]
                    );
                }
                assert!(results.next()?.is_none());
            }
        }
        tx.commit()?;
        let report = db.check_integrity()?;
        assert_eq!(report.rows, state.len() as u64);
        assert_eq!(report.index_entries, report.rows);
    }
    Ok(())
}
