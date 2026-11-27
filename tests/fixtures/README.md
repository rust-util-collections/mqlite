# Format compatibility fixture

`redb-v1.image.txt` encodes the exact closed redb 5.0.0 database image produced by mqldb revision `02437a45b1a2e9bf72bc223cb460c2eb3c7b1719`. The 77,824-byte image has SHA-256 `253cb1431de37e63e6d4aced59a3c96589019a4797f910c327a627d25ef7909c`. The text archive records nonzero 256-byte blocks at fixed offsets; omitted bytes are zero. The test reconstructs and checks the exact bytes before opening the database.

The [logical inputs](redb-v1.sql) cover a composite primary key, a foreign key, a nullable unique constraint, a secondary index, all first-release value types, committed and rolled-back savepoint work, and rolled-back DDL. [The compatibility test](../format_compatibility.rs) checks the expected typed rows, index order, joins, integrity, and constraint behavior. It cold-backs up the archived database, restores it, and commits new data to the restored file before reopening.

To generate a future fixture, run the example against the identified source revision, using a fresh path:

```sh
cargo run --locked --example create_format_fixture -- /path/to/new.db
python3 tests/fixtures/encode_redb_fixture.py /path/to/new.db REVISION /path/to/new.image.txt
```

Keep old images unchanged. Redb's native layout and the logical mqldb format are versioned independently. This image tests compatibility with an actual previous implementation revision, not with a released historical product or a different operating system.
