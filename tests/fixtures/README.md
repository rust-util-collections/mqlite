# MMDB v1 physical compatibility fixture

`mmdb-v1/` is a closed, checkpointed MMDB 6.0.5 directory created by mqlite revision `62fb936` using its MMDB configuration and the [v1 input SQL](v1.sql). The [checksum list](mmdb-v1.sha256) identifies every byte of the archived directory. The test checks each file and opens a disposable copy.

The [compatibility test](../format_compatibility.rs) verifies typed rows, key ordering, joins, constraints and integrity. It backs up the database, restores a fresh directory, commits new data and reopens it. To produce a new independent sample with the current checkout, run `cargo run --locked --example create_format_fixture -- /path/to/new-directory`. Keep the archived fixture fixed so future changes test an earlier writer.
