//! Focused single-connection diagnostic for prepared read operators.
use std::time::Instant;

use mqlite::{Backend, Database, DatabaseOptions, Mode, Value, ValueRef};

const ROWS: i32 = 2048;

struct Case<'a> {
    name: &'static str,
    sql: &'a str,
    iterations: usize,
    expected: Vec<Vec<Value>>,
}

fn payload(id: i32) -> String {
    format!("{id:04}{}", "x".repeat(1020))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend = std::env::args().nth(1).unwrap_or_else(|| "redb".into());
    let mut options = DatabaseOptions::default();
    options.backend = match backend.as_str() {
        "redb" => Backend::Redb,
        #[cfg(feature = "mmdb-candidate")]
        "mmdb" => Backend::MmdbPrototype,
        _ => return Err("expected redb, or mmdb with --features mmdb-candidate".into()),
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("data");
    let db = Database::create_new(&path, options.clone())?;
    let mut c = db.connect()?;
    c.execute(
        "CREATE TABLE t(id INTEGER PRIMARY KEY,bucket INTEGER,score INTEGER,note TEXT)",
        &[],
    )?;
    c.execute("CREATE INDEX by_bucket ON t(bucket)", &[])?;
    let wide_columns = (1..64)
        .map(|n| format!("c{n} INTEGER"))
        .collect::<Vec<_>>()
        .join(",");
    c.execute(
        format!("CREATE TABLE wide(id INTEGER PRIMARY KEY,{wide_columns})").as_str(),
        &[],
    )?;
    let constants = (1..64).map(|n| n.to_string()).collect::<Vec<_>>().join(",");
    let wide_insert = c.prepare(&format!("INSERT INTO wide VALUES($1,{constants})"))?;
    let insert = c.prepare("INSERT INTO t VALUES($1,$2,$3,$4)")?;
    c.with_transaction(Mode::ReadWrite, |tx| {
        for id in 1..=ROWS {
            tx.execute(&wide_insert, &[ValueRef::Integer(id)])?;
            tx.execute(
                &insert,
                &[
                    ValueRef::Integer(id),
                    ValueRef::Integer(id % 8),
                    ValueRef::Integer((id * 997) % ROWS),
                    ValueRef::Text(&payload(id)),
                ],
            )?;
        }
        Ok(())
    })?;
    drop(c);
    db.checkpoint()?;
    db.close()?;
    let db = Database::open(&path, options)?;
    let mut c = db.connect()?;
    let full_rows = |step| {
        (1..=8)
            .map(|n| vec![Value::Integer(n * step), Value::Text(payload(n * step))])
            .collect()
    };
    let mut ranked: Vec<_> = (1..=ROWS).collect();
    ranked.sort_by_key(|id| std::cmp::Reverse((id * 997) % ROWS));
    let projected = (1..64).step_by(2).rev().chain([63]).collect::<Vec<_>>();
    let wide_sql = format!(
        "SELECT {} FROM wide WHERE id=$1",
        projected
            .iter()
            .map(|col| format!("c{col}"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let cases = [
        Case {
            name: "point",
            sql: "SELECT id,note FROM t WHERE id=$1",
            iterations: 10000,
            expected: Vec::new(),
        },
        Case {
            name: "wide_point",
            sql: &wide_sql,
            iterations: 10000,
            expected: vec![projected.into_iter().map(Value::Integer).collect()],
        },
        Case {
            name: "covered",
            sql: "SELECT id FROM t WHERE bucket=0 ORDER BY id LIMIT 8",
            iterations: 2000,
            expected: (1..=8).map(|n| vec![Value::Integer(n * 8)]).collect(),
        },
        Case {
            name: "selective",
            sql: "SELECT id,note FROM t WHERE bucket=0 AND id%256=0 ORDER BY id LIMIT 8",
            iterations: 200,
            expected: full_rows(256),
        },
        Case {
            name: "unselective",
            sql: "SELECT id,note FROM t WHERE bucket=0 AND id%8=0 ORDER BY id LIMIT 8",
            iterations: 1000,
            expected: full_rows(8),
        },
        Case {
            name: "group",
            sql: "SELECT bucket,COUNT(*) FROM t GROUP BY bucket ORDER BY bucket",
            iterations: 120,
            expected: (0..8)
                .map(|n| vec![Value::Integer(n), Value::BigInt(i64::from(ROWS / 8))])
                .collect(),
        },
        Case {
            name: "top_n",
            sql: "SELECT id FROM t ORDER BY score DESC,id LIMIT 8 OFFSET 4",
            iterations: 120,
            expected: ranked[4..12]
                .iter()
                .map(|&n| vec![Value::Integer(n)])
                .collect(),
        },
    ];
    let points: Vec<_> = (1..=ROWS)
        .map(|id| vec![Value::Integer(id), Value::Text(payload(id))])
        .collect();
    println!("backend,case,iterations,p50_ns,p95_ns,p99_ns,row_gets,index_visits,row_visits");
    for case in cases {
        let stmt = c.prepare(case.sql)?;
        let mut times = Vec::with_capacity(case.iterations);
        let mut first_stats = None;
        // Two complete key sweeps for point reads. A few dozen requests would
        // mix initial cache admission into supposedly warm tail measurements.
        let warmup = if matches!(case.name, "point" | "wide_point") {
            2 * ROWS as usize
        } else {
            32
        };
        for i in 0..case.iterations + warmup {
            let id = ((i * 997) % ROWS as usize) as i32 + 1;
            let param = [ValueRef::Integer(id)];
            let (args, expected) = if case.name == "point" {
                (&param[..], std::slice::from_ref(&points[(id - 1) as usize]))
            } else if case.name == "wide_point" {
                (&param[..], case.expected.as_slice())
            } else {
                (&[][..], case.expected.as_slice())
            };
            let start = Instant::now();
            let mut rows = c.query(&stmt, args)?;
            for values in expected {
                let row = rows.next()?.expect("missing result");
                for (column, value) in values.iter().enumerate() {
                    assert_eq!(row.get(column), Some(ValueRef::from(value)));
                }
            }
            assert!(rows.next()?.is_none());
            let stats = rows.stats();
            rows.close()?;
            let elapsed = start.elapsed().as_nanos();
            assert_eq!(*first_stats.get_or_insert(stats), stats);
            if i >= warmup {
                times.push(elapsed);
            }
        }
        times.sort_unstable();
        let percentile = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
        let stats = first_stats.unwrap();
        println!(
            "{backend},{},{},{},{},{},{},{},{}",
            case.name,
            times.len(),
            percentile(50),
            percentile(95),
            percentile(99),
            stats.row_gets,
            stats.index_visits,
            stats.row_visits
        );
    }
    drop(c);
    db.close()?;
    Ok(())
}
