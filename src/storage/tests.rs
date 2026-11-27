use redb::TableHandle;

use super::{Store, layout};

#[test]
fn file_layout_fixes_names_and_byte_types() {
    let names = layout::TABLES.map(|table| table.name().to_owned());
    assert_eq!(
        names,
        [
            "mq_meta",
            "mq_catalog",
            "mq_rows",
            "mq_indexes",
            "mq_unique"
        ]
    );
}

#[test]
fn store_can_be_shared_across_connections() {
    fn require_shared<T: Send + Sync>() {}
    require_shared::<Store>();
}
