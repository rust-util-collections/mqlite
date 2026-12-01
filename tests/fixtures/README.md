# MMDB v2 physical compatibility fixture

- `mmdb-v2/` is a closed, checkpointed MMDB directory created by mqlite using its v2 row/key format (`FORMAT_VERSION = 2`, 9-byte native prefix Bloom geometry, unified unique/secondary index entries, and constant-offset v2 row layout) and the [fixture input SQL](v1.sql).
- The [checksum list](mmdb-v2.sha256) identifies every byte of the archived directory.
- The test checks each file and opens a disposable copy.
- The [compatibility test](../format_compatibility.rs) verifies typed rows, key ordering, joins, constraints and integrity.
- It backs up the database, restores a fresh directory, commits new data and reopens it.
- To produce a new independent sample with the current checkout, run `cargo run --locked --example create_format_fixture -- /path/to/new-directory`.
