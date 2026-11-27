//! Probe the redb 5.0.0 primitives used in the technical references on Linux.
//! The row payload in this fixture is just the picked flag. This is a storage
//! and cursor check, not a SQL planner, file-format implementation or backup tool.
//!
//! From the repository root:
//!     probe=$(mktemp -d)
//!     cargo init --quiet --bin --edition 2024 --name reference-probe "$probe"
//!     cp docs/research/reference_probe.rs "$probe/src/main.rs"
//!     (cd "$probe" && cargo add redb@=5.0.0 && cargo run --locked -- "$probe/files")

use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction,
};
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::ops::Bound::{Excluded, Included};
use std::path::Path;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("mq_rows");
const INDEX: TableDefinition<&[u8], &[u8]> = TableDefinition::new("mq_indexes");

fn component(n: i32) -> [u8; 5] {
    let mut out = [0; 5];
    out[1..].copy_from_slice(&((n as u32) ^ (1 << 31)).to_be_bytes());
    out
}

fn prefix(project: i32) -> Vec<u8> {
    let mut key = 9_u64.to_be_bytes().to_vec();
    key.extend_from_slice(&component(project));
    key
}

fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let i = prefix.iter().rposition(|&b| b != 0xff)?;
    let mut upper = prefix[..=i].to_vec();
    upper[i] += 1;
    Some(upper)
}

fn row_key(id: i32) -> Vec<u8> {
    let mut key = 1_u64.to_be_bytes().to_vec();
    key.extend_from_slice(&component(id));
    key
}

fn index_key(project: i32, id: i32) -> Vec<u8> {
    let mut key = prefix(project);
    key.extend_from_slice(&component(id));
    key
}

fn id_from_key(key: &[u8]) -> i32 {
    let bytes = key[key.len() - 4..].try_into().expect("encoded INTEGER");
    (u32::from_be_bytes(bytes) ^ (1 << 31)) as i32
}

fn put(tx: &WriteTransaction, id: i32, project: i32, picked: bool) -> Result<()> {
    tx.open_table(ROWS)?
        .insert(row_key(id).as_slice(), [u8::from(picked)].as_slice())?;
    tx.open_table(INDEX)?
        .insert(index_key(project, id).as_slice(), &[][..])?;
    Ok(())
}

fn read_fixture(
    db: &Database,
    project: i32,
    filter_picked: bool,
) -> Result<(Vec<i32>, usize, usize)> {
    let tx = db.begin_read()?;
    let rows = tx.open_table(ROWS)?;
    let index = tx.open_table(INDEX)?;
    let lo = prefix(project);
    let hi = prefix_successor(&lo).expect("bounded index id");
    let mut result = Vec::new();
    let (mut visits, mut gets) = (0, 0);
    for entry in index.range(lo.as_slice()..hi.as_slice())? {
        let (key, _) = entry?;
        visits += 1;
        let id = id_from_key(key.value());
        if filter_picked {
            gets += 1;
            if rows
                .get(row_key(id).as_slice())?
                .expect("orphan index")
                .value()
                == [0]
            {
                continue;
            }
        }
        result.push(id);
        if result.len() == 2 {
            break;
        }
    }
    Ok((result, visits, gets))
}

fn scan_write(tx: &WriteTransaction, reverse: bool, batch: usize) -> Result<Vec<i32>> {
    assert!(batch > 0);
    let lo = prefix(7);
    let hi = prefix_successor(&lo).expect("bounded index id");
    let mut last: Option<Vec<u8>> = None;
    let mut result = Vec::new();
    loop {
        let mut copied = Vec::new();
        {
            let index = tx.open_table(INDEX)?;
            let start = if reverse {
                Included(lo.as_slice())
            } else {
                last.as_deref().map_or(Included(lo.as_slice()), Excluded)
            };
            let stop = if reverse {
                Excluded(last.as_deref().unwrap_or(hi.as_slice()))
            } else {
                Excluded(hi.as_slice())
            };
            let mut range = index.range((start, stop))?;
            for _ in 0..batch {
                let entry = if reverse {
                    range.next_back()
                } else {
                    range.next()
                };
                let Some((key, _)) = entry.transpose()? else {
                    break;
                };
                copied.push(key.value().to_vec());
            }
        }
        if copied.is_empty() {
            return Ok(result);
        }
        result.extend(copied.iter().map(|k| id_from_key(k)));
        last = copied.pop();
    }
}

fn main() -> Result<()> {
    let dir = std::env::args_os()
        .nth(1)
        .ok_or("expected FRESH_DIRECTORY")?;
    let dir = Path::new(&dir);
    fs::create_dir(dir)?;
    let path = dir.join("fixture.redb");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    assert_eq!(
        File::create_new(&path)
            .expect_err("file name was already claimed")
            .kind(),
        std::io::ErrorKind::AlreadyExists
    );
    let db = Database::builder().create_with_backend(redb::backends::FileBackend::new(file))?;
    let mut init = db.begin_write()?;
    init.set_durability(Durability::Immediate)?;
    for (id, project, picked) in [
        (10, 7, false),
        (20, 7, false),
        (25, 8, true),
        (30, 7, true),
        (40, 7, true),
    ] {
        put(&init, id, project, picked)?;
    }
    init.commit()?;
    File::open(dir)?.sync_all()?;
    assert_eq!(read_fixture(&db, 7, false)?, (vec![10, 20], 2, 0));
    assert_eq!(read_fixture(&db, 7, true)?, (vec![30, 40], 4, 4));

    assert_eq!(read_fixture(&db, 8, false)?, (vec![25], 1, 0));
    assert_eq!(read_fixture(&db, 9, false)?, (vec![], 0, 0));
    assert_eq!(component(i32::MIN), [0, 0, 0, 0, 0]);
    assert_eq!(component(-1), [0, 0x7f, 0xff, 0xff, 0xff]);
    assert_eq!(component(0), [0, 0x80, 0, 0, 0]);
    assert!(component(i32::MAX).as_slice() < &[1]);
    assert_eq!(prefix_successor(&[9, 0xff, 0xff]), Some(vec![10]));
    assert_eq!(prefix_successor(&[0xff, 0xff]), None);

    let mut old = db.begin_read()?.open_table(INDEX)?.range_owned(..)?;
    let held = old.next().transpose()?.expect("first row").0;
    let write = db.begin_write()?;
    put(&write, 15, 7, false)?;
    for batch in [1, 2, 8] {
        assert_eq!(scan_write(&write, false, batch)?, vec![10, 15, 20, 30, 40]);
        assert_eq!(scan_write(&write, true, batch)?, vec![40, 30, 20, 15, 10]);
    }
    write.commit()?;
    let rest = old
        .map(|entry| entry.map(|(k, _)| id_from_key(k.value())))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(id_from_key(held.value()), 10);
    assert_eq!(rest, vec![20, 30, 40, 25]);
    drop(held);
    db.close()?;

    let snapshot = dir.join("copy.redb");
    fs::copy(&path, &snapshot)?;
    let mut builder = Database::builder();
    builder.set_check_integrity_on_open(true);
    let restored = builder.open(snapshot)?;
    assert_eq!(read_fixture(&restored, 7, false)?, (vec![10, 15], 2, 0));
    assert_eq!(read_fixture(&restored, 7, true)?, (vec![30, 40], 5, 5));
    restored.close()?;
    println!(
        "passed: exclusive create, 2/0 and 4/4 visits/gets, forward/reverse continuation, retained snapshot, verified copy reopen"
    );
    Ok(())
}
