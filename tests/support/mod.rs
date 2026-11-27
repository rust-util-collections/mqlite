//! Select the candidate backend for shared acceptance cases without changing
//! the public library's default or the redb-specific assertions.

pub fn options() -> mqldb::DatabaseOptions {
    #[cfg(feature = "mmdb-prototype")]
    if std::env::var("MQLDB_TEST_BACKEND").as_deref() == Ok("mmdb") {
        let mut options = mqldb::DatabaseOptions::default();
        options.backend = mqldb::Backend::MmdbPrototype;
        options.mmdb_sst_mmap_capacity = std::env::var("MQLDB_TEST_SST_MAPPING_BYTES")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or_default();
        options.mmdb_sst_index_capacity = std::env::var("MQLDB_TEST_SST_INDEX_BYTES")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or_default();
        options.mmdb_sst_block_size = std::env::var("MQLDB_TEST_SST_BLOCK_BYTES")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(8192);
        return options;
    }
    mqldb::DatabaseOptions::default()
}
