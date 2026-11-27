# Local mapped-MMDB SQL comparison

This isolated mqldb branch links the local MMDB experimental worktree `../mmdb-mqldb-mapped-experiment`, whose reviewed mapping implementation is native revision `e74abe5`. It is not the published crates.io dependency and is not used by the main mqldb branch. The base mqldb revision is `e305087`. Both worktrees remain local; the native master branch and remote repositories are unchanged.

The subsequent native commit `b27b963` adds the optional retained-index leaf cache, retaining the existing SST encoding and validation. The downstream options `mmdb_sst_index_capacity` and `mmdb_sst_block_size` control that experiment independently of file mapping. The benchmark manifest's `sst_index_bytes` is subtracted from the common requested `cache_bytes` before configuring the candidate's ordinary engine caches; the SQLite/Turso baseline caches receive the common budget. The native stats disclose actual retained index bytes and whole-file fallbacks rather than assuming every SST fits. The candidate's `sst_block_bytes` records its measured geometry. These modified configurations remain local diagnostics, not a published dependency or release approval.

The experiment exposes an optional `DatabaseOptions::mmdb_sst_mmap_capacity`, which defaults to zero. Native checksum, row ownership, serializable validation, savepoints and WalSync acknowledgement are unchanged. The native storage statistics report mapped logical bytes, capacity fallbacks and mapping errors. The normal `redb` default remains available.

The diagnostic manifest's `sst_mapping_bytes` controls the candidate's native mapping allowance and SQLite's `PRAGMA mmap_size` (verified by readback). SQLite connections may share physical OS file pages even though each has a distinct mapping; the same per-file mapping allowance is used for each connection. Turso 0.8.4 exposes no equivalent configurable file-mapping pragma in its pinned local SDK, so its ordinary file path remains unchanged. The native engine caches retain the same registered memory configuration. The harness samples process high-water RSS and live PSS/clean/dirty residency while all workers are still connected, after their timed request windows and before the explicit checkpoint and full-row oracle. Mapping byte allowances are not claimed to be a heap or RSS limit.

Build and run in this worktree (with the sibling native worktree at the recorded branch revision):

```sh
cargo build --release --locked --manifest-path benchmarks/Cargo.toml --features mmdb-candidate
benchmarks/target/release/mqldb-benchmarks manifest /path/to/local/scratch/template.json
```

Set `purpose` to `diagnostic`, choose the registered scenario subset, and set `mmdb_candidate` and the chosen `sst_mapping_bytes` in separate diagnostic manifest copies. A mapping-enabled manifest is not a release manifest. The executable captures the actual local native revision and source tree state in its environment report. Retain the raw samples, memory measurements, and all invalid observations; do not substitute these short trials for the full M3 gate.
