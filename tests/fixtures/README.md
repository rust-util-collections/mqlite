# Format compatibility fixture

`redb-v1.image.txt` encodes the exact closed redb 5.0.0 database image produced by revision `02437a45b1a2e9bf72bc223cb460c2eb3c7b1719` with the storage identity marker set to `mqlite`. The 77,824-byte image has SHA-256 `52447e1fdb6f86bd300b026db79f4331f218df1849ab9f4f173ba5d982fc611d`. The text archive records nonzero 256-byte blocks at fixed offsets; omitted bytes are zero. The test reconstructs and checks the exact bytes before opening the database.

The [logical inputs](redb-v1.sql) cover a composite primary key, a foreign key, a nullable unique constraint, a secondary index, all first-release value types, committed and rolled-back savepoint work, and rolled-back DDL. [The compatibility test](../format_compatibility.rs) checks the expected typed rows, index order, joins, integrity, and constraint behavior. It cold-backs up the archived database, restores it, and commits new data to the restored file before reopening.

To reproduce the archived image, run these commands from the repository root. The fixture generator and SQL first appeared in commit `1d1e422`. The producer uses the earlier storage implementation with the single marker change shown below.

```sh
scratch=$(mktemp -d)
git archive 02437a45 | tar -x -C "$scratch"
mkdir -p "$scratch/examples" "$scratch/tests/fixtures"
git show 1d1e422:examples/create_format_fixture.rs > "$scratch/examples/create_format_fixture.rs"
git show 1d1e422:tests/fixtures/redb-v1.sql > "$scratch/tests/fixtures/redb-v1.sql"
sed -i '/const MARKER: /s/b"[^"]*"/b"mqlite"/' "$scratch/src/storage/layout.rs"
cargo run --locked --manifest-path "$scratch/Cargo.toml" --example create_format_fixture -- "$scratch/fixture.db"
python3 tests/fixtures/encode_redb_fixture.py "$scratch/fixture.db" \
    02437a45b1a2e9bf72bc223cb460c2eb3c7b1719+mqlite-marker "$scratch/redb-v1.image.txt"
cmp tests/fixtures/redb-v1.image.txt "$scratch/redb-v1.image.txt"
```

Keep this v1 image as the baseline for future format changes. Redb's native layout and the mqlite logical format are versioned independently.
