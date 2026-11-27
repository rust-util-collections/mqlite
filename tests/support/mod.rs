//! Select the candidate backend for shared acceptance cases without changing
//! the public library's default or the redb-specific assertions.

pub fn options() -> mqldb::DatabaseOptions {
    #[cfg(feature = "mmdb-prototype")]
    if std::env::var("MQLDB_TEST_BACKEND").as_deref() == Ok("mmdb") {
        let mut options = mqldb::DatabaseOptions::default();
        options.backend = mqldb::Backend::MmdbPrototype;
        return options;
    }
    mqldb::DatabaseOptions::default()
}
