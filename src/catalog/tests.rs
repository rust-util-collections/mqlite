use super::*;

fn cached_table(id: u64, name: &str, default_bytes: usize) -> Arc<Table> {
    let mut table = Table {
        id,
        name: name.to_owned(),
        columns: vec![Column {
            name: "note".to_owned(),
            ty: SqlType::Text,
            nullable: false,
            default: Some(Expr::literal(crate::Value::Text("d".repeat(default_bytes)))),
        }],
        primary: Index {
            id: id + 1_000,
            name: format!("{name}_pkey"),
            columns: vec![0],
            unique: true,
            primary: true,
        },
        indexes: Vec::new(),
        checks: Vec::new(),
        foreign_keys: Vec::new(),
        types: vec![SqlType::Text],
        layout: Default::default(),
    };
    table.refresh_layout();
    Arc::new(table)
}

#[test]
fn catalog_enumeration_reuses_charged_descriptors_from_named_lookups() {
    // cache_size = 2 MiB maps to a 64 KiB catalog limit in `Store::start`.
    const LIMIT: usize = 64 * 1024;
    let cache = CatalogCache::new(LIMIT);
    let named: Vec<Arc<Table>> = (0..3)
        .map(|i| cached_table(i + 1, &format!("cat_{i}"), 12 * 1024))
        .collect();
    for table in &named {
        cache.insert_verified(table.clone());
    }
    let named_bytes = cache.charged_bytes();
    assert_eq!(
        named_bytes,
        named
            .iter()
            .map(|table| descriptor_charge(table) as u64)
            .sum::<u64>()
    );

    // MQ-0143: enumeration decodes fresh descriptors for the same IDs. The
    // cache must retain the already-charged identities rather than keep a
    // second copy of the default text outside the catalog budget.
    let decoded: Vec<Arc<Table>> = named
        .iter()
        .map(|table| Arc::new((**table).clone()))
        .collect();
    cache.set_all_tables(&decoded, 0);
    let (retained, _) = cache.get_all_tables().expect("enumeration cached");
    assert_eq!(retained.len(), decoded.len());
    for (index, (cached, original)) in retained.iter().zip(&named).enumerate() {
        assert!(
            Arc::ptr_eq(cached, original),
            "descriptor {index} retained a duplicate copy"
        );
    }
    assert_eq!(
        cache.charged_bytes(),
        named_bytes + (decoded.len() * std::mem::size_of::<Arc<Table>>()) as u64
    );
    assert!(cache.charged_bytes() <= LIMIT as u64);
}

// Compile-time contract. Every catalog view can be constructed from a borrow
// of the active transaction, without opening a separate storage handle.
const _: for<'txn> fn(&'txn TxnView) -> CatalogView<'txn> = |txn| CatalogView::new(txn);

#[test]
fn late_named_insert_reuses_the_descriptor_retained_by_enumeration() {
    // cache_size = 2 MiB maps to a 64 KiB catalog limit in `Store::start`.
    const LIMIT: usize = 64 * 1024;
    let cache = CatalogCache::new(LIMIT);
    let retained = cached_table(7, "late", 12 * 1024);

    // Enumeration retains and charges its descriptor after a named lookup has
    // already decoded its own copy of the same catalog object.
    cache.set_all_tables(std::slice::from_ref(&retained), 0);
    let enumeration_bytes = cache.charged_bytes();
    assert!(enumeration_bytes > 0);

    let decoded = Arc::new((*retained).clone());
    assert!(!Arc::ptr_eq(&decoded, &retained));
    cache.insert_verified(decoded);

    // MQ-0143: the verified name entry must reuse the retained descriptor
    // instead of keeping a second, uncharged copy alive.
    let by_name = cache.get_name("late").expect("verified name cached");
    let by_id = cache.get_id(7).expect("descriptor retained by ID");
    let (all, _) = cache.get_all_tables().expect("enumeration cached");
    assert!(Arc::ptr_eq(&by_name, &retained));
    assert!(Arc::ptr_eq(&by_id, &retained));
    assert!(Arc::ptr_eq(&all[0], &retained));
    assert_eq!(
        cache.charged_bytes(),
        enumeration_bytes,
        "the name mapping must not charge a second descriptor"
    );
}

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
