//! Stable definitions of the five persistent key-space prefixes.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum PhysicalTable {
    Meta = 0,
    Catalog = 1,
    Rows = 2,
    Indexes = 3,
    Unique = 4,
}

pub(super) const MARKER: &[u8] = b"mqlite";
pub(super) const MARKER_KEY: &[u8] = b"identity";
pub(super) const FORMAT_KEY: &[u8] = b"format";
pub(crate) const FORMAT_VERSION: u32 = 1;
pub(super) const FEATURES_KEY: &[u8] = b"features";
pub(crate) const NEXT_OBJECT_ID: &[u8] = b"next_object_id";
pub(crate) const CATALOG_VERSION: &[u8] = b"catalog_version";
