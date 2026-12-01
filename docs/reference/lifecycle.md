# File lifecycle and recovery

Use a **cold backup** to restore a closed native directory. Use **logical export and import** to rebuild a database from a committed snapshot. Both operations verify a working copy before publishing a fresh target.

## Creating, opening, and closing

| Operation | Behavior |
|---|---|
| `Database::create_new` | Exclusively create a directory under an existing parent, reserve its identity, initialize metadata with WalSync, then sync the directory and parent. |
| `Database::open` | Requires an existing database directory. Check mqlite identity, format and required features through a read-only native handle before opening the directory for writable recovery. |
| `Database::close` | Release connections, cursors and transactions first. If any remain, close returns `InUse`. Successful close retires the shared handle. |
| `checkpoint` and `compact` | Require a drained database. Checkpoint flushes native work. Compaction reports whether the directory shrank. |

The process reserves directory identity across native close, backup and reopen. Keep the source path stable and other writers out during maintenance. [MMDB store](../../src/storage/mmdb_store.rs)

## Application receipts and crash recovery

- Record a unique request ID with the business change in the same transaction.
- After an interruption, reopen the database and reconcile the ID, payload and affected rows.
- An external test driver can also record which replies it received.

| Last observation | What to expect after reopening |
|---|---|
| Admission failed, the transaction rolled back or conflict validation rejected it | The request made no durable change. |
| Native commit failed with an unknown outcome, or the process stopped before the result was observed | The complete change may be present or absent. Look up the receipt before retrying. |
| Native commit succeeded but the application missed the reply | The change is durable. A lost reply alone leaves a healthy database writable. |
| An independent caller received success before process termination | The entire change must be present, including its index and catalog updates. |

Process termination leaves the operating system's cache intact. Device power-loss behavior depends on the filesystem and storage hardware honoring sync requests. [Recovery tests](../../tests/recovery.rs) · [Verified faults and remaining gaps](../research/release-verification.md#recovery-and-consistency-evidence)

## Cold backup and restore

- `backup(destination)` uses `NoWait` and returns `InUse` while connections are active.
- To wait for them to drain, use `backup_with_wait(destination, wait)`.
- A drain timeout returns before native close and restores admission. Connections or transactions that remain live at the deadline, or whose final release completes only afterwards, cause `InUse`.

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

The backup contains a `database/` directory with the native files and a `manifest.txt` with their lengths and SHA-256 digests. On failure, `BackupError` reports target publication and source availability.

| `publication` | Meaning |
|---|---|
| `NotPublished` | This attempt did not publish the target. |
| `Published` | Publication succeeded. A later source reopen can still fail. |
| `Unknown` | Publication could not be confirmed, for example after rename if parent-directory sync failed. Inspect the target and manifest before retrying. |

Check `source_available` separately. It indicates whether the original database can resume service. [Backup implementation](../../src/storage/backup.rs) · [Publication and reopen tests](../../tests/backup.rs)

To restore, call `Database::restore(backup, fresh_target, options)`. It performs these steps:

1. Check the manifest.
2. Open a working copy with integrity checks enabled and validate catalog, rows, indexes (including unique entries) and foreign keys, rejecting any retired unique-space keys.
3. Close the verified copy, publish it without overwriting the target, sync the parent and reopen the new database.

[Archived MMDB restore test](../../tests/format_compatibility.rs)

## Logical export and offline import

- `Database::export_logical(path)` writes one committed snapshot.
- For a migration, stop application writes **before export** and keep them stopped until the verified destination takes over.
- `Database::import_logical(export, fresh_target, options)` creates the destination directory. After it accepts writes, the old source is stale.

```mermaid
flowchart LR
    S["Verify source snapshot"] --> E["Write and sync export"]
    E --> I["Load private target and rebuild indexes"]
    I --> V["Verify digest, catalog and constraints"]
    V --> P["Checkpoint, close and publish"]
    P --> R["Reopen target"]
```

| Stream field | Encoding |
|---|---|
| Identity and format version | 17 ASCII bytes `mqlite-logical-v1` followed by a big-endian `u32` logical format version (`2`) |
| Source allocator, catalog generation, table descriptor count | Three big-endian `u64` values |
| Catalog descriptors | Canonical v2 catalog descriptors in increasing table ID order, each prefixed with a big-endian `u32` byte length |
| Rows | Tag 1, length-prefixed logical primary key and length-prefixed v2 row bytes, in strictly increasing key order |
| End and digest | Tag 0, big-endian `u64` row count and the 32-byte SHA-256 of all preceding fields. Reject trailing data. |

- Import preserves catalog IDs and the allocator high-water mark.
- It rebuilds secondary and unique index entries in bounded batches and checks foreign keys once all tables are loaded.
- A malformed stream or failed verification leaves the final target unpublished.
- If reopen fails after publication, the target remains available for inspection.
- The digest detects accidental damage.

[Logical round trips and corruption cases](../../tests/logical_migration.rs)
