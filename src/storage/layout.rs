//! Fixed byte-keyed tables initialized and checked by the file adapter.

use redb::TableDefinition;

pub(super) type ByteTable = TableDefinition<'static, &'static [u8], &'static [u8]>;

pub(super) const TABLES: [ByteTable; 5] = [
    TableDefinition::new("mq_meta"),
    TableDefinition::new("mq_catalog"),
    TableDefinition::new("mq_rows"),
    TableDefinition::new("mq_indexes"),
    TableDefinition::new("mq_unique"),
];
