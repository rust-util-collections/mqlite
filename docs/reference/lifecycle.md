# File lifecycle and recovery

Author: `ktmlm <hui.fan@mail.ru>`. This contract covers redb 5.0.0 on a local Linux filesystem, from claiming a file name to making a validated database available to the application. [System design 0.2](../design.md)

## Creating, opening, and closing

| Request | Steps | Result and failure handling |
|---|---|---|
| `create_new(path)` | Under an existing parent directory, exclusively create the file and pass that same file descriptor to redb's FileBackend. In one Immediate transaction create `mq_meta`, `mq_catalog`, `mq_rows`, `mq_indexes`, and `mq_unique`. Write the store identifier, logical format, required features, catalog version, and initial object allocator state. Commit and sync the parent directory. | Return a handle after the data and new name have crossed the durability boundary. An existing path yields an error. A later open must diagnose an empty or incomplete file left by interrupted initialization. Preserve the file if commit or the directory sync has an uncertain outcome. |
| `open(path)` | Open an existing redb file and allow required native recovery. Before publishing the handle, use one native read transaction to check identity, the five tables, key/value types, required features, and logical version. | Distinguish missing path, incompatible native format, missing mqlite identity, and incompatible logical format. Only explicit creation initializes metadata. |
| `close()` | Under the lifecycle registry, check connections, in-flight requests, transactions, and cursors. Return InUse if still active. Otherwise stop admission and consume the unique native handle. | Report Closed only after successful native close. On persistent storage failure, disable writes and wake waiters. Explicit close can report errors that Drop cannot deliver to the application. |

redb's `Builder::create(path)` can open an existing file. A writer's `open_table()` can create a missing table. Use the separate creation and existing-file paths so format detection cannot silently initialize missing objects. For a suspect or externally supplied file, check a temporary copy because native recovery and integrity checking may write repairs. [redb create/open implementation](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/db.rs#L2376-L2500), [write transaction table API](https://docs.rs/redb/5.0.0/redb/struct.WriteTransaction.html#method.open_table)

## Application receipts and crash recovery

Exercise a task claim with a unique business ID. Change the task and append the claim event in one write transaction. An independent test driver records received successes and marks requests without a definite result. After native recovery, reconcile each ID with the task, event, secondary indexes, and catalog.

| Interruption point | Caller knowledge | Allowed after reopen |
|---|---|---|
| Queued for a writer or confirmed abort | Known uncommitted | The request has no changes. |
| Native commit returned `TransactionPoisoned` | Native transaction rolled back. Preexisting corruption still needs investigation. | The request did not take effect. |
| Other native commit error or interruption with no observed native result | Unknown. Reconcile by business ID. | All rows, index entries, and catalog changes of the transaction exist, or all are absent. |
| Native Immediate success observed independently, then application reply lost | Engine committed. Application outcome unknown. | All changes exist. The missing reply alone leaves the database writable. |
| Test process terminated after the external driver received success | Durable commit confirmed | Effects appear once and constraints and indexes agree. |

At M0 use separate probe keys and unique request numbers. From M1 use immutable SQL events written with the business change. In an independent process, record input, attempt number, observed terminal state or missing reply, expected affected keys or business digest, and fault location. Database contents alone cannot establish whether the caller received a reply. Repeat reopen and reconciliation for every fault. SIGKILL leaves the operating system's cache intact. Report process termination, simulated loss of unsynced data, and physical power loss separately. [redb commit error contract](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/src/transactions.rs#L1647-L1659)

## Cold backup and restore

```mermaid
flowchart TD
    Gate["Acquire maintenance ownership and stop admission and reopen"] --> Drain["Drain active transactions and cursors"]
    Drain --> Close["Close native database"]
    Close -->|"Success"| Copy["Copy into temporary directory on target filesystem"]
    Copy --> Sync["Verify digest, sync file, manifest, directory"]
    Sync --> Publish["Atomically publish new backup name and sync parent"]
    Close -->|"Close failed"| Hold["Keep offline and establish native state"]
    Copy -->|"Copy or validation failed"| Retry["Keep last backup, clean this temporary target"]
    Publish --> Source["Reopen and validate source if service should resume"]
    Retry --> Source
    Source -->|"Reopen succeeded"| Ready["Release maintenance and resume admission"]
    Source -->|"Reopen failed"| Hold
    Publish -->|"Directory sync failed after publication"| Unknown["Report uncertain publication and inspect target manifest"]
    Unknown --> Source
    Publish -->|"Restore requested"| Work["Restore to independent working copy"]
    Work --> Physical["Open with full integrity checking"]
    Physical --> Logical["Check catalog, rows, indexes, constraints"]
    Logical --> Serve["Enable validated restore path"]
    Physical -->|"Physical check failed"| Reject["Retain backup and keep copy offline"]
    Logical -->|"Logical check failed"| Reject
```

1. Maintenance and every open/reopen path share database identity registration. Record whether the source should resume service. In the managed Linux data directory, keep path entries stable during the operation. Coalesce aliases by device and inode. Under the state lock, reserve Opening or acquire maintenance ownership, then open the existing nonempty file descriptor without create or truncate and pass it to redb outside the lock. The descriptor itself supplies the registered identity. Recheck the path identity after native open. In case of replacement, release the handle and abort. Maintenance ownership survives native close. The deployment must prevent uncoordinated external replacement and independent writers through the end of the copy because close releases redb's file lock. Wake and reject queued writers, let admitted work finish, and release the mutex while waiting for drain.
2. Keep maintenance ownership after close so the source is stationary. Publish a new backup directory containing the database and a manifest with byte length, digest algorithm, and digest. Before publication, a failure affects only this attempt's temporary artifacts. If rename succeeded but syncing the parent failed, report uncertain publication and inspect the target and manifest before retrying. Previously valid backups remain available.
3. Report source availability separately from backup publication. If draining times out before native close, cancel maintenance under the state lock and restore the previous admission policy. After calling consuming native close, reopen and validate the **source file** under maintenance ownership if service should resume, regardless of copy success. Resume admission only after format recognition and recovery. If reopening fails, keep the source offline and report the error.
4. Verify the manifest and create a working copy at a fresh restore path. Use a writable handle with `set_check_integrity_on_open(true)` on that copy. From one read view, derive expected index entries and unique guards from every row, then follow each actual index entry back to its row. Verify catalog references, foreign keys, counts, and business samples. Preserve the backup original. Close the verified working copy and sync the new file and its directory before handing over the restore path.
5. Physical backups require compatible redb and mqlite formats. To migrate engines, export typed rows, logical catalog, and allocator watermarks. Rebuild and validate indexes on the new target. Drain the source before transferring write ownership. [MMDB migration decision](../decisions/0001-storage-engine.md), [redb recovery design](https://github.com/cberner/redb/blob/0d53424a7e0a38b2665e4d41f40bb6372da953ad/docs/design.md)

## Logical export and offline import

The public `Database::export_logical(path)` exports one committed snapshot independently of the native page or SST format. `Database::import_logical(export, fresh_target, options)` rebuilds a new database using the selected backend. The API provides a verified transfer mechanism, not an automatic switch of write authority. A migration must stop application writes before taking the export and keep them stopped until the destination is verified and selected; a live export alone is a point-in-time snapshot. An earlier source becomes stale as soon as the new destination acknowledges a write.

The v1 logical stream is explicitly framed, uses the stable catalog and row codec, and stores no native page references:

| Field | Encoding |
|---|---|
| Export identity and logical format | 17 ASCII bytes `mqlite-logical-v1`, then big-endian u32 logical format version |
| Source allocator, catalog generation, number of table descriptors | Three big-endian u64 values |
| Catalog descriptors | Each is length-prefixed (big-endian u32) canonical v1 catalog encoding, in increasing table object ID order |
| Rows | Tag 1, length-prefixed logical primary-key bytes, length-prefixed typed row bytes, strictly increasing logical key order |
| End and digest | Tag 0, big-endian u64 row count, then the 32 raw SHA-256 bytes of all preceding fields; no trailing data |

Export checks catalog, primary keys, secondary indexes, uniqueness and foreign keys on the same snapshot. It syncs a new temporary file, publishes without replacing an existing file and syncs the parent. Import validates its schema, ordering, lengths, object high-water mark, canonical rows and digest; it rebuilds secondary indexes and unique guards from typed rows in bounded private batches. Foreign keys receive a final all-table verification after loading. The staging database is checkpointed and closed, then published without replacing the target and the parent directory is synchronized. No incomplete or failed verification acquires the requested final name. A successful publication followed by a reopen error retains the target for reconciliation. The digest detects accidental damage; it is not a signature of the export's origin.

```mermaid
flowchart LR
    A[Committed source snapshot] --> B[Verify catalog and relational integrity]
    B --> C[Write versioned rows and digest]
    C --> D[Sync and publish export]
    D --> E[Create private destination]
    E --> F[Import catalog and rebuild indexes]
    F --> G[Verify digest and relational integrity]
    G --> H[Checkpoint and close]
    H --> I[No-replace publication and parent sync]
    I --> J[Reopen destination]
```

The [logical migration tests](../../tests/logical_migration.rs) exercise both native formats, exact re-export equality, continued writes, corruption and truncation rejection, and exporting an old snapshot during a private writer. Neither the physical backup nor this logical format attempts PostgreSQL or SQLite dump compatibility.

M0 verifies creation failures and retries at each boundary. M2 delivers an independently restorable cold backup. M3 includes a fault matrix for commit failure, corruption, disk full, unknown logical version, interrupted backup, and failed cutover. The tests now reject future physical metadata and checksum-consistent future logical streams, exercise a destination failure after native close, and terminate child processes immediately before and after backup publication for both native formats. A complete prior backup and the confirmed source rows must survive. Process termination does not exercise physical loss of unsynchronized directory writes. Distinguish application receipt, native result, observed recovered state, and device guarantees still awaiting validation. [Current verification evidence](../research/release-verification.md)
