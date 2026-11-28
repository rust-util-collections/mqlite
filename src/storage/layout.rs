//! Stable definitions of the five physical byte-keyed tables.

use redb::TableDefinition;

pub(super) type ByteTable = TableDefinition<'static, &'static [u8], &'static [u8]>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum PhysicalTable {
    Meta,
    Catalog,
    Rows,
    Indexes,
    Unique,
}

impl PhysicalTable {
    pub(super) const fn definition(self) -> ByteTable {
        match self {
            Self::Meta => TableDefinition::new("mq_meta"),
            Self::Catalog => TableDefinition::new("mq_catalog"),
            Self::Rows => TableDefinition::new("mq_rows"),
            Self::Indexes => TableDefinition::new("mq_indexes"),
            Self::Unique => TableDefinition::new("mq_unique"),
        }
    }
}

pub(super) const TABLES: [ByteTable; 5] = [
    PhysicalTable::Meta.definition(),
    PhysicalTable::Catalog.definition(),
    PhysicalTable::Rows.definition(),
    PhysicalTable::Indexes.definition(),
    PhysicalTable::Unique.definition(),
];

pub(super) const MARKER: &[u8] = b"mqlite";
pub(super) const MARKER_KEY: &[u8] = b"identity";
pub(super) const FORMAT_KEY: &[u8] = b"format";
pub(crate) const FORMAT_VERSION: u32 = 1;
pub(super) const FEATURES_KEY: &[u8] = b"features";
pub(crate) const NEXT_OBJECT_ID: &[u8] = b"next_object_id";
pub(crate) const CATALOG_VERSION: &[u8] = b"catalog_version";
