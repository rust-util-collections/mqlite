# Physical storage format

In format version 2, the first byte of each MMDB key selects one of four active logical spaces. Native SST prefix filters use the first nine bytes of row and index keys (the space byte followed by the eight-byte table or index ID).

| Key space and prefix byte | Key suffix | Value |
|---|---|---|
| Meta (`00`) | Metadata key | Store identity, format version (`2`), required features, next object ID and catalog version |
| Catalog (`01`) | Object kind plus normalized name or ID | Table and index mappings, column definitions, primary key and constraints |
| Rows (`02`) | Table ID and primary-key tuple | Optional compact NULL bitmap, constant-offset fixed fields, variable end-offsets and payloads |
| Indexes (`03`) | Secondary index ID and index tuple (plus primary-key suffix for non-unique or NULL-containing entries) | Encoded primary-key tuple for non-NULL unique entries, empty otherwise |

## Key encoding

- Object IDs are big-endian `u64`.
- Columns declared `NOT NULL` (including all primary-key columns) omit the nullability tag. Nullable columns start with `00` when non-NULL and `01` when NULL.
- Signed integers flip the sign bit before big-endian encoding.
- BOOL uses one payload byte.
- TEXT uses UTF-8 byte order (forbidding embedded zero bytes) and BYTEA uses raw byte order with embedded zero bytes escaped as `00 FF`; both variable-length types terminate with `00 00`.

Scans follow these bound rules:

- Scans use half-open bounds.
- To find a prefix's exclusive upper bound, increment its last byte below `FF` and discard the suffix. An all-`FF` prefix has no finite upper bound.
- Encode every equality-bound component, including variable-length terminators, before computing the bound.

[Worked scan example](query-engine.md#verify-a-limit-with-four-index-entries)

## Row encoding

Each table has a precomputed `RowLayout`. A row has no version header. Its fields appear in this order.

1. A NULL bitmap of `ceil(nullable_count / 8)` bytes, omitted for tables with no nullable columns. Bits follow nullable-column order, least significant bit first.
2. Constant-offset slots for BOOLEAN (one byte), INTEGER (four bytes) and BIGINT (eight bytes). Integers use little-endian encoding.
3. Little-endian `u32` end offsets for TEXT and BYTEA columns, followed by their contiguous payloads.

The layout lets a validated cached row serve individual projected fields directly. [Row codec and test vectors](../../src/storage/codec.rs)
