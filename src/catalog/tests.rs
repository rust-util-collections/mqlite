use super::*;

// Compile-time contract. Every catalog view can be constructed from a borrow
// of the active transaction, without opening a separate storage handle.
const _: for<'txn> fn(&'txn TxnView) -> CatalogView<'txn> = |txn| CatalogView::new(txn);

#[test]
fn mismatched_table_name_mapping_never_poisons_snapshot_catalog_cache() -> Result<()> {
    use crate::{Database, DatabaseOptions, Mode, WriteWait};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let db = Database::create_new(&path, DatabaseOptions::default())?;
    let mut conn = db.connect()?;
    conn.execute("CREATE TABLE victim (id INTEGER PRIMARY KEY)", &[])?;
    conn.execute("INSERT INTO victim VALUES (42)", &[])?;

    // Corrupt PhysicalTable::Catalog: delete TABLE_NAME/"victim" and add TABLE_NAME/"alias" -> victim.id.
    let mut writer = db.begin(Mode::ReadWrite, WriteWait::NoWait, None, None)?;
    let victim_id = CatalogView::new(&writer).table("victim")?.id;
    writer.delete(PhysicalTable::Catalog, &encode_name(TABLE_NAME, "victim"))?;
    writer.put(
        PhysicalTable::Catalog,
        &encode_name(TABLE_NAME, "alias"),
        &victim_id.to_be_bytes(),
    )?;
    writer.commit()?;

    // Open two concurrent read snapshots sharing the same Published CatalogCache.
    let mut c1 = db.connect()?;
    let mut c2 = db.connect()?;
    let mut r1 = c1.transaction(Mode::ReadOnly)?;
    let mut r2 = c2.transaction(Mode::ReadOnly)?;

    let err = r1.query_optional("SELECT id FROM alias", &[]).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Corrupt);

    // r2 must not observe a cached "victim" mapping when TABLE_NAME/"victim" is missing.
    let err2 = r2.query_optional("SELECT id FROM victim", &[]).unwrap_err();
    assert_eq!(err2.kind(), ErrorKind::TableNotFound);
    r2.rollback()?;
    let _ = r1.rollback();
    Ok(())
}
