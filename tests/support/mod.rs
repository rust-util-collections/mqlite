//! Select the candidate backend for shared acceptance cases without changing
//! the public library's default or the redb-specific assertions.

pub fn options() -> mqlite::DatabaseOptions {
    #[cfg(feature = "mmdb-prototype")]
    if std::env::var("MQLITE_TEST_BACKEND").as_deref() == Ok("mmdb") {
        let mut options = mqlite::DatabaseOptions::default();
        options.backend = mqlite::Backend::MmdbPrototype;
        return options;
    }
    mqlite::DatabaseOptions::default()
}
