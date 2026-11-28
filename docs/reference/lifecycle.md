# File lifecycle and recovery

Use a **cold backup** to restore a database with the same storage backend. Use **logical export and import** to move data between redb and MMDB. Both restore and import verify a private working copy before publishing a fresh target. [Database API](../../src/database.rs) · [Logical transfer API](../../src/logical.rs)

## Creating, opening, and closing

| Operation | Behavior |
|---|---|
| `Database::create_new` | Requires a fresh path under an existing parent. On redb, reserve the file exclusively, initialize the five tables and metadata in one Immediate transaction, then sync the parent directory. |
| `Database::open` | Requires an existing database of the selected backend. Run native recovery as needed and validate mqlite identity, format and required features before returning a handle. |
| `Database::close` | Release connections, cursors and transactions first. If any remain, close returns `InUse`. Successful close retires the shared handle. |
| `checkpoint` and `compact` | Require a drained database. Checkpoint drains native work. On redb, `compact` reports whether compaction ran. On MMDB it reports whether the directory shrank. |

On redb, opening a table through a writer can create it. Format recognition therefore uses a read transaction. Native recovery and integrity checking can write repairs, so inspect a copy of a suspect file. Keep the managed source path stable during maintenance. The in-process identity reservation survives native close, but external processes must also keep the source quiescent. [redb store](../../src/storage/redb_store.rs) · [MMDB store](../../src/storage/mmdb_store.rs)

## Application receipts and crash recovery

Record a unique request ID with the business change in the same transaction. After an interruption, reopen the database and reconcile the ID, payload and affected rows. An external test driver can also record which replies it received.

| Last observation | What to expect after reopening |
|---|---|
| Admission failed, the write aborted, or redb returned `TransactionPoisoned` at commit | The request made no durable change. Investigate persistent storage faults separately. |
| Native commit failed with an unknown outcome, or the process stopped before the result was observed | The complete change may be present or absent. Look up the receipt before retrying. |
| Native commit succeeded but the application missed the reply | The change is durable. A lost reply alone leaves a healthy database writable. |
| An independent caller received success before process termination | The entire change must be present, including its index and catalog updates. |

Process termination leaves the operating system's cache intact. Device power-loss behavior depends on the filesystem and storage hardware honoring sync requests. [Recovery tests](../../tests/recovery.rs) · [Verified faults and remaining gaps](../research/release-verification.md#recovery-and-consistency-evidence)

## Cold backup and restore

`backup(destination)` uses `NoWait` and returns `InUse` while connections are active. To wait for them to drain, use `backup_with_wait(destination, wait)`. A drain timeout returns before native close and restores admission.

```mermaid
flowchart TD
    Drain["Drain connections under maintenance ownership"] --> Close["Close native store and check source identity"]
    Close -->|Ready| Copy["Copy to a temporary backup and sync its files and manifest"]
    Copy --> Publish["Publish the fresh backup name and sync its parent"]
    Close -->|Failure| Reopen["Attempt to reopen the source"]
    Copy -->|Failure| Reopen
    Publish --> Reopen
    Reopen --> Outcome["Report target publication and source availability"]
```

The redb backup contains `database.mqlite` and `manifest.txt`. The MMDB directory backup records the native files and their checksums. On failure, `BackupError` reports the target publication status and whether the source is available.

| `publication` | Meaning |
|---|---|
| `NotPublished` | This attempt did not publish the target. |
| `Published` | Publication succeeded. A later source reopen can still fail. |
| `Unknown` | Publication could not be confirmed, for example after rename if parent-directory sync failed. Inspect the target and manifest before retrying. |

Check `source_available` separately. It indicates whether the original database can resume service. [Backup implementation](../../src/storage/backup.rs) · [Publication and reopen tests](../../tests/backup.rs)

To restore, call `Database::restore(backup, fresh_target, options)` with the matching backend. It checks the manifest, opens a working copy with integrity checks enabled, and validates catalog, rows, indexes, unique guards and foreign keys. It closes the verified copy, publishes it without overwriting the target, syncs the parent and reopens the new database. [Archived redb restore test](../../tests/format_compatibility.rs)

## Logical export and offline import

`Database::export_logical(path)` writes one committed snapshot. For a migration, stop application writes **before export** and keep them stopped until the verified destination takes over. `Database::import_logical(export, fresh_target, options)` selects the destination backend. After it accepts writes, the old source is stale.

```mermaid
flowchart LR
    S["Verify source snapshot"] --> E["Write and sync export"]
    E --> I["Load private target and rebuild indexes"]
    I --> V["Verify digest, catalog and constraints"]
    V --> P["Checkpoint, close and publish"]
    P --> R["Reopen target"]
```

| v1 stream field | Encoding |
|---|---|
| Identity and format version | 17 ASCII bytes `mqlite-logical-v1` followed by a big-endian `u32` |
| Source allocator, catalog generation, table descriptor count | Three big-endian `u64` values |
| Catalog descriptors | Canonical v1 catalog descriptors in increasing table ID order, each prefixed with a big-endian `u32` byte length |
| Rows | Tag 1, length-prefixed logical primary key and length-prefixed typed row, in strictly increasing key order |
| End and digest | Tag 0, big-endian `u64` row count and the 32-byte SHA-256 of all preceding fields. Reject trailing data. |

Import preserves catalog IDs and the allocator high-water mark. It rebuilds indexes and unique guards in bounded batches and checks foreign keys once all tables are loaded. A malformed stream or failed verification leaves the final target unpublished. If reopen fails after publication, the target remains available for inspection. The digest detects accidental damage. [Cross-backend round trips and corruption cases](../../tests/logical_migration.rs)
