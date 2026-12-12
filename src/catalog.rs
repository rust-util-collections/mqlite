//! Transaction-scoped logical catalog, independent of native page identities.

use std::{
    collections::{HashMap, HashSet},
    ops::Bound,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

use serde::{Deserialize, Serialize};

use crate::expr::{Expr, ExprKind};
use crate::storage::{
    CATALOG_VERSION, FastBuildHasher, NEXT_OBJECT_ID, PhysicalTable, codec::prefix_successor,
};
use crate::txn::TxnView;
use crate::types::SqlType;
use crate::{Error, ErrorKind, Result};

const TABLE_NAME: u8 = 0;
const TABLE_ID: u8 = 1;
const INDEX_NAME: u8 = 2;
pub(crate) const MAX_DESCRIPTOR_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_TABLE_COLUMNS: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) name: String,
    pub(crate) ty: SqlType,
    pub(crate) nullable: bool,
    pub(crate) default: Option<Expr>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Index {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) columns: Vec<usize>,
    pub(crate) unique: bool,
    pub(crate) primary: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ForeignKey {
    pub(crate) child_columns: Vec<usize>,
    pub(crate) parent_table: u64,
    pub(crate) parent_columns: Vec<usize>,
    pub(crate) child_index: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Table {
    pub(crate) id: u64,
    pub(crate) name: String,
    pub(crate) columns: Vec<Column>,
    pub(crate) primary: Index,
    pub(crate) indexes: Vec<Index>,
    pub(crate) checks: Vec<Expr>,
    pub(crate) foreign_keys: Vec<ForeignKey>,
    pub(crate) types: Vec<SqlType>,
    #[serde(skip)]
    pub(crate) layout: crate::storage::codec::RowLayout,
}

impl Table {
    pub(crate) fn refresh_layout(&mut self) {
        self.layout = crate::storage::codec::RowLayout::new(
            self.columns.iter().map(|col| (col.ty, col.nullable)),
        );
    }

    pub(crate) fn column(&self, name: &str) -> Result<usize> {
        find_column(&self.columns, name)
    }

    pub(crate) fn all_indexes(&self) -> impl Iterator<Item = &Index> {
        std::iter::once(&self.primary).chain(self.indexes.iter())
    }
}

pub(crate) fn find_column(columns: &[Column], name: &str) -> Result<usize> {
    columns
        .iter()
        .position(|column| column.name == name)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::ColumnNotFound,
                format!("column {name:?} does not exist"),
            )
        })
}

fn index_entry_value(table_id: u64, index_id: u64) -> [u8; 16] {
    let mut value = [0u8; 16];
    value[..8].copy_from_slice(&table_id.to_be_bytes());
    value[8..].copy_from_slice(&index_id.to_be_bytes());
    value
}

fn encode_name(kind: u8, name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + name.len());
    key.push(kind);
    key.extend_from_slice(name.as_bytes());
    key
}

fn id_key(id: u64) -> [u8; 9] {
    let mut key = [0; 9];
    key[0] = TABLE_ID;
    key[1..].copy_from_slice(&id.to_be_bytes());
    key
}

fn decode_id(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(
        bytes
            .try_into()
            .map_err(|_| Error::corrupt("invalid catalog ID"))?,
    ))
}

pub(crate) fn decode_table(bytes: &[u8]) -> Result<Table> {
    if bytes.len() > MAX_DESCRIPTOR_BYTES {
        return Err(Error::corrupt("invalid catalog descriptor size"));
    }
    // The logical format owns these serialized types; changing their layout requires a migration.
    let (mut table, remainder) = postcard::take_from_bytes::<Table>(bytes)
        .map_err(|_| Error::corrupt("malformed catalog descriptor"))?;
    if !remainder.is_empty() {
        return Err(Error::corrupt("trailing bytes in catalog descriptor"));
    }
    validate_table(&table)?;
    table.refresh_layout();
    Ok(table)
}

fn validate_table(table: &Table) -> Result<()> {
    let count = table.columns.len();
    if table.id == 0
        || table.name.is_empty()
        || table.name.contains('\0')
        || count == 0
        || count > MAX_TABLE_COLUMNS
        || table.types.len() != count
        || table
            .columns
            .iter()
            .map(|c| c.ty)
            .ne(table.types.iter().copied())
        || !table.primary.primary
        || !table.primary.unique
        || table.indexes.iter().any(|index| index.primary)
    {
        return Err(Error::corrupt("invalid table descriptor"));
    }
    let mut names = HashSet::new();
    if !table.columns.iter().all(|column| {
        !column.name.is_empty() && !column.name.contains('\0') && names.insert(&column.name)
    }) {
        return Err(Error::corrupt("invalid or duplicate column in catalog"));
    }
    let mut ids = HashSet::new();
    for index in table.all_indexes() {
        let mut columns = HashSet::new();
        if index.id == 0
            || index.name.is_empty()
            || index.name.contains('\0')
            || !ids.insert(index.id)
            || index.columns.is_empty()
            || !index
                .columns
                .iter()
                .all(|i| *i < count && columns.insert(*i))
        {
            return Err(Error::corrupt("invalid index descriptor"));
        }
    }
    if table
        .primary
        .columns
        .iter()
        .any(|i| table.columns[*i].nullable)
    {
        return Err(Error::corrupt("nullable primary key in catalog"));
    }
    crate::plan::validate_catalog_expressions(table)
        .map_err(|error| Error::caused_by(ErrorKind::Corrupt, error))?;
    for fk in &table.foreign_keys {
        if fk.child_columns.is_empty()
            || fk.child_columns.len() != fk.parent_columns.len()
            || fk.child_columns.iter().any(|i| *i >= count)
            || !table.all_indexes().any(|index| {
                index.id == fk.child_index && index.columns.starts_with(&fk.child_columns)
            })
        {
            return Err(Error::corrupt("invalid foreign key descriptor"));
        }
    }
    Ok(())
}

const MAX_CACHED_TABLES: usize = 4096;
const DEFAULT_CATALOG_CACHE_LIMIT: usize = 8 * 1024 * 1024;
const MAP_ENTRY_OVERHEAD: usize = 128;

pub(crate) struct CatalogCache {
    limit: usize,
    charged: AtomicU64,
    inner: RwLock<CatalogCacheInner>,
}

impl Default for CatalogCache {
    fn default() -> Self {
        Self::new(DEFAULT_CATALOG_CACHE_LIMIT)
    }
}

#[derive(Default)]
struct CatalogCacheInner {
    by_name: HashMap<Box<str>, Arc<Table>, FastBuildHasher>,
    by_id: HashMap<u64, Arc<Table>, FastBuildHasher>,
    all_tables: Option<(Arc<[Arc<Table>]>, usize)>,
    bytes: usize,
}

fn expr_heap_bytes(expr: &Expr) -> usize {
    match &expr.kind {
        ExprKind::Literal(val) => val.owned_size().saturating_sub(size_of::<crate::Value>()),
        ExprKind::Unary(_, child) | ExprKind::Is(_, _, child) | ExprKind::Cast(child, _) => {
            size_of::<Expr>().saturating_add(expr_heap_bytes(child))
        }
        ExprKind::Binary(_, left, right) => size_of::<Expr>()
            .saturating_mul(2)
            .saturating_add(expr_heap_bytes(left))
            .saturating_add(expr_heap_bytes(right)),
        ExprKind::Parameter(_) | ExprKind::Column(_) | ExprKind::Aggregate(_) => 0,
        // Catalog validation and serialization exclude statement-only expressions.
        ExprKind::Coalesce(_) | ExprKind::InList(..) => {
            unreachable!("statement expression in a catalog descriptor")
        }
    }
}

fn index_heap_bytes(index: &Index) -> usize {
    index
        .name
        .capacity()
        .saturating_add(index.columns.capacity().saturating_mul(size_of::<usize>()))
}

fn descriptor_charge(table: &Table) -> usize {
    let mut bytes = size_of::<Table>()
        .saturating_add(MAP_ENTRY_OVERHEAD)
        .saturating_add(table.name.capacity())
        .saturating_add(table.name.len())
        .saturating_add(table.columns.capacity().saturating_mul(size_of::<Column>()))
        .saturating_add(index_heap_bytes(&table.primary))
        .saturating_add(table.indexes.capacity().saturating_mul(size_of::<Index>()))
        .saturating_add(table.checks.capacity().saturating_mul(size_of::<Expr>()))
        .saturating_add(
            table
                .foreign_keys
                .capacity()
                .saturating_mul(size_of::<ForeignKey>()),
        )
        .saturating_add(table.types.capacity().saturating_mul(size_of::<SqlType>()))
        .saturating_add(
            table
                .columns
                .len()
                .saturating_mul(size_of::<usize>() + size_of::<(SqlType, bool)>()),
        );
    for col in &table.columns {
        bytes = bytes.saturating_add(col.name.capacity());
        if let Some(default) = &col.default {
            bytes = bytes.saturating_add(expr_heap_bytes(default));
        }
    }
    for index in &table.indexes {
        bytes = bytes.saturating_add(index_heap_bytes(index));
    }
    for check in &table.checks {
        bytes = bytes.saturating_add(expr_heap_bytes(check));
    }
    for fk in &table.foreign_keys {
        bytes = bytes
            .saturating_add(
                fk.child_columns
                    .capacity()
                    .saturating_mul(size_of::<usize>()),
            )
            .saturating_add(
                fk.parent_columns
                    .capacity()
                    .saturating_mul(size_of::<usize>()),
            );
    }
    bytes
}

impl CatalogCache {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            charged: AtomicU64::new(0),
            inner: RwLock::new(CatalogCacheInner::default()),
        }
    }

    pub(crate) fn charged_bytes(&self) -> u64 {
        self.charged.load(Ordering::Acquire)
    }

    fn get_name(&self, name: &str) -> Option<Arc<Table>> {
        self.inner.read().ok()?.by_name.get(name).cloned()
    }

    fn get_id(&self, id: u64) -> Option<Arc<Table>> {
        self.inner.read().ok()?.by_id.get(&id).cloned()
    }

    fn get_all_tables(&self) -> Option<(Arc<[Arc<Table>]>, usize)> {
        self.inner.read().ok()?.all_tables.clone()
    }

    fn set_all_tables(&self, tables: &[Arc<Table>], raw_bytes: usize) {
        if tables.len() > MAX_CACHED_TABLES {
            return;
        }
        let slice_overhead = tables.len().saturating_mul(size_of::<Arc<Table>>());
        let Ok(mut guard) = self.inner.write() else {
            return;
        };
        if guard.all_tables.is_some() {
            return;
        }
        let mut extra = slice_overhead;
        let mut retained = Vec::with_capacity(tables.len());
        for table in tables {
            if let Some(cached) = guard.by_id.get(&table.id) {
                // A named lookup already retains and charges this descriptor.
                // Reuse its identity so enumeration cannot retain a second,
                // uncharged copy of the same catalog object.
                retained.push(cached.clone());
            } else {
                extra = extra.saturating_add(descriptor_charge(table));
                retained.push(table.clone());
            }
        }
        if guard.bytes.saturating_add(extra) > self.limit {
            return;
        }
        for table in &retained {
            guard.by_id.entry(table.id).or_insert_with(|| table.clone());
        }
        guard.bytes = guard.bytes.saturating_add(extra);
        guard.all_tables = Some((Arc::from(retained), raw_bytes));
        self.charged.store(guard.bytes as u64, Ordering::Release);
    }

    fn insert_verified(&self, table: Arc<Table>) {
        let charge = descriptor_charge(&table);
        if charge > self.limit / 2 {
            return;
        }
        let Ok(mut guard) = self.inner.write() else {
            return;
        };
        if let Some(cached) = guard.by_id.get(&table.id).cloned() {
            // Enumeration or a concurrent lookup may have retained and charged
            // this descriptor while the named lookup decoded its own copy.
            // Reuse the retained identity so the name mapping cannot keep a
            // second, uncharged descriptor alive. The caller verified the
            // mapping name against the decoded copy; alias only when the
            // retained descriptor agrees with it.
            if cached.name == table.name && !guard.by_name.contains_key(table.name.as_str()) {
                guard.by_name.insert(table.name.as_str().into(), cached);
            }
            return;
        }
        if guard.by_id.len() >= MAX_CACHED_TABLES || guard.bytes.saturating_add(charge) > self.limit
        {
            guard.by_name.clear();
            guard.by_id.clear();
            guard.all_tables = None;
            guard.bytes = 0;
        }
        guard.bytes = guard.bytes.saturating_add(charge);
        guard
            .by_name
            .insert(table.name.as_str().into(), table.clone());
        guard.by_id.insert(table.id, table);
        self.charged.store(guard.bytes as u64, Ordering::Release);
    }
}

pub(crate) struct CatalogView<'txn> {
    txn: &'txn TxnView,
}

impl<'txn> CatalogView<'txn> {
    pub(crate) fn new(txn: &'txn TxnView) -> Self {
        Self { txn }
    }

    pub(crate) fn version(&self) -> Result<u64> {
        if let Some(version) = self.txn.cacheable_catalog_version() {
            return Ok(version);
        }
        self.txn
            .with_value(PhysicalTable::Meta, CATALOG_VERSION, |value| {
                decode_id(value.ok_or_else(|| Error::corrupt("missing catalog version"))?)
            })
    }

    pub(crate) fn table_optional(&self, name: &str) -> Result<Option<Arc<Table>>> {
        if let Some(cache) = self.txn.catalog_cache()
            && let Some(table) = cache.get_name(name)
        {
            return Ok(Some(table));
        }
        let id = self.txn.with_value(
            PhysicalTable::Catalog,
            &encode_name(TABLE_NAME, name),
            |value| value.map(decode_id).transpose(),
        )?;
        let Some(id) = id else {
            return Ok(None);
        };
        let table = self.by_id(id)?;
        if table.name != name {
            return Err(Error::corrupt("table name and descriptor do not agree"));
        }
        if let Some(cache) = self.txn.catalog_cache() {
            cache.insert_verified(table.clone());
        }
        Ok(Some(table))
    }

    pub(crate) fn table(&self, name: &str) -> Result<Arc<Table>> {
        self.table_optional(name)?.ok_or_else(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table {name:?} does not exist"),
            )
        })
    }

    fn by_id(&self, id: u64) -> Result<Arc<Table>> {
        if let Some(cache) = self.txn.catalog_cache()
            && let Some(table) = cache.get_id(id)
        {
            return Ok(table);
        }
        let table = self
            .txn
            .with_value(PhysicalTable::Catalog, &id_key(id), |value| {
                decode_table(value.ok_or_else(|| Error::corrupt("missing table descriptor"))?)
            })?;
        if table.id != id {
            return Err(Error::corrupt("table ID and descriptor do not agree"));
        }
        Ok(Arc::new(table))
    }

    pub(crate) fn table_names(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        let mut remaining = self.txn.statement_limit();
        let over_budget = || {
            Error::new(
                ErrorKind::ResourceLimit,
                "table names exceed statement budget",
            )
        };
        self.txn.visit(
            PhysicalTable::Catalog,
            (
                Bound::Included(&[TABLE_NAME][..]),
                Bound::Excluded(&[TABLE_NAME + 1][..]),
            ),
            false,
            |key, value| {
                if decode_id(value)? == 0 {
                    return Err(Error::corrupt("invalid table name mapping"));
                }
                let name = std::str::from_utf8(&key[1..])
                    .map_err(|_| Error::corrupt("invalid table name"))?;
                remaining = remaining.checked_sub(name.len()).ok_or_else(over_budget)?;
                let max_slots = remaining / size_of::<String>();
                if names.len() >= max_slots {
                    return Err(over_budget());
                }
                if names.capacity() > max_slots {
                    names.shrink_to_fit();
                }
                if names.len() == names.capacity() {
                    let slots = names.len().saturating_mul(2).max(1).min(max_slots);
                    names
                        .try_reserve_exact(slots - names.len())
                        .map_err(|error| Error::caused_by(ErrorKind::ResourceLimit, error))?;
                }
                names.push(name.to_owned());
                Ok(true)
            },
        )?;
        Ok(names)
    }

    pub(crate) fn tables(&self) -> Result<Vec<Arc<Table>>> {
        if let Some(cache) = self.txn.catalog_cache()
            && let Some((cached, raw_bytes)) = cache.get_all_tables()
        {
            if raw_bytes > self.txn.statement_limit() {
                return Err(Error::new(
                    ErrorKind::ResourceLimit,
                    "catalog exceeds statement budget",
                ));
            }
            return Ok(cached.to_vec());
        }
        let mut tables = Vec::new();
        let mut bytes_seen = 0usize;
        self.txn.visit(
            PhysicalTable::Catalog,
            (
                Bound::Included(&[TABLE_ID][..]),
                Bound::Excluded(&[TABLE_ID + 1][..]),
            ),
            false,
            |key, value| {
                bytes_seen = bytes_seen
                    .saturating_add(key.len())
                    .saturating_add(value.len());
                if bytes_seen > self.txn.statement_limit() {
                    return Err(Error::new(
                        ErrorKind::ResourceLimit,
                        "catalog exceeds statement budget",
                    ));
                }
                let table = decode_table(value)?;
                if key != id_key(table.id) {
                    return Err(Error::corrupt("table ID and descriptor do not agree"));
                }
                tables.push(Arc::new(table));
                Ok(true)
            },
        )?;
        if let Some(cache) = self.txn.catalog_cache() {
            cache.set_all_tables(&tables, bytes_seen);
        }
        Ok(tables)
    }

    pub(crate) fn index_exists(&self, name: &str) -> Result<bool> {
        self.txn
            .exists(PhysicalTable::Catalog, &encode_name(INDEX_NAME, name))
    }

    pub(crate) fn relation_exists(&self, name: &str) -> Result<bool> {
        Ok(self.table_optional(name)?.is_some() || self.index_exists(name)?)
    }

    pub(crate) fn ensure_new_relation(
        &self,
        kind: &str,
        name: &str,
        if_not_exists: bool,
    ) -> Result<bool> {
        if self.relation_exists(name)? {
            if if_not_exists {
                return Ok(false);
            }
            return Err(Error::new(
                ErrorKind::DuplicateObject,
                format!("{kind} {name:?} already exists"),
            ));
        }
        Ok(true)
    }
}

fn next_object_id(txn: &TxnView) -> Result<u64> {
    txn.with_value(PhysicalTable::Meta, NEXT_OBJECT_ID, |value| {
        decode_id(value.ok_or_else(|| Error::corrupt("missing object allocator"))?)
    })
}

pub(crate) fn allocate_id(txn: &mut TxnView) -> Result<u64> {
    let id = next_object_id(txn)?;
    let next = id
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "object IDs exhausted"))?;
    txn.put(PhysicalTable::Meta, NEXT_OBJECT_ID, &next.to_be_bytes())?;
    Ok(id)
}

pub(crate) fn advance_version(txn: &mut TxnView) -> Result<()> {
    let current = CatalogView::new(txn).version()?;
    let next = current
        .checked_add(1)
        .ok_or_else(|| Error::new(ErrorKind::ResourceLimit, "catalog versions exhausted"))?;
    txn.put(PhysicalTable::Meta, CATALOG_VERSION, &next.to_be_bytes())?;
    txn.catalog_changed();
    Ok(())
}

pub(crate) fn store_table(txn: &mut TxnView, table: &Table) -> Result<()> {
    validate_table(table)?;
    let value = postcard::to_allocvec(table)
        .map_err(|err| Error::caused_by(ErrorKind::ResourceLimit, err))?;
    if value.len() > MAX_DESCRIPTOR_BYTES {
        return Err(Error::new(
            ErrorKind::ResourceLimit,
            "table descriptor exceeds 1 MiB",
        ));
    }
    txn.put(PhysicalTable::Catalog, &id_key(table.id), &value)
}

pub(crate) fn create_table(txn: &mut TxnView, table: &Table) -> Result<()> {
    CatalogView::new(txn).ensure_new_relation("table", &table.name, false)?;
    for index in table.all_indexes() {
        if index.name == table.name {
            return Err(Error::new(
                ErrorKind::DuplicateObject,
                "index name matches its table",
            ));
        }
        add_index_name(txn, table.id, index)?;
    }
    txn.put(
        PhysicalTable::Catalog,
        &encode_name(TABLE_NAME, &table.name),
        &table.id.to_be_bytes(),
    )?;
    store_table(txn, table)?;
    advance_version(txn)
}

pub(crate) fn add_index_name(txn: &mut TxnView, table_id: u64, index: &Index) -> Result<()> {
    let key = encode_name(INDEX_NAME, &index.name);
    CatalogView::new(txn).ensure_new_relation("index", &index.name, false)?;
    let value = index_entry_value(table_id, index.id);
    txn.put(PhysicalTable::Catalog, &key, &value)
}

pub(crate) fn drop_table(txn: &mut TxnView, table: &Table) -> Result<()> {
    for index in table.all_indexes() {
        txn.delete(
            PhysicalTable::Catalog,
            &encode_name(INDEX_NAME, &index.name),
        )?;
        // Primary entries live in the rows key space; secondary query and uniqueness entries share Indexes.
        delete_prefix(txn, PhysicalTable::Indexes, &index.id.to_be_bytes())?;
    }
    delete_prefix(txn, PhysicalTable::Rows, &table.id.to_be_bytes())?;
    txn.delete(
        PhysicalTable::Catalog,
        &encode_name(TABLE_NAME, &table.name),
    )?;
    txn.delete(PhysicalTable::Catalog, &id_key(table.id))?;
    advance_version(txn)
}

/// Bound each deletion batch and release the native scan before mutating its table.
fn delete_prefix(txn: &mut TxnView, table: PhysicalTable, prefix: &[u8]) -> Result<()> {
    let upper = prefix_successor(prefix);
    loop {
        let mut keys = Vec::new();
        let mut size = 0usize;
        let limit = txn.statement_limit();
        txn.visit(
            table,
            (
                Bound::Included(prefix),
                upper.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            ),
            false,
            |key, _| {
                let next = size.saturating_add(key.len() + size_of::<Vec<u8>>());
                if next > limit {
                    if keys.is_empty() {
                        return Err(Error::new(
                            ErrorKind::ResourceLimit,
                            "key exceeds statement budget",
                        ));
                    }
                    return Ok(false);
                }
                size = next;
                keys.push(key.to_vec());
                Ok(keys.len() < 256)
            },
        )?;
        if keys.is_empty() {
            return Ok(());
        }
        for key in keys {
            txn.delete(table, &key)?;
        }
    }
}

#[cfg(test)]
mod tests;

/// Validate both directions of the name and object-ID maps and their references.
pub(crate) fn verified_tables(txn: &TxnView) -> Result<Vec<Arc<Table>>> {
    let view = CatalogView::new(txn);
    let tables = view.tables()?;
    let mut by_id = std::collections::HashMap::new();
    let mut object_ids = HashSet::new();
    let mut relation_names = HashSet::new();
    let mut expected = std::collections::HashMap::new();
    for table in &tables {
        if !object_ids.insert(table.id) || !relation_names.insert(table.name.as_str()) {
            return Err(Error::corrupt("duplicate logical object"));
        }
        by_id.insert(table.id, table.as_ref());
        expected.insert(
            encode_name(TABLE_NAME, &table.name),
            Some(table.id.to_be_bytes().to_vec()),
        );
        expected.insert(id_key(table.id).to_vec(), None);
        for index in table.all_indexes() {
            if !object_ids.insert(index.id) || !relation_names.insert(index.name.as_str()) {
                return Err(Error::corrupt("duplicate index object"));
            }
            expected.insert(
                encode_name(INDEX_NAME, &index.name),
                Some(index_entry_value(table.id, index.id).to_vec()),
            );
        }
    }
    let allocator = next_object_id(txn)?;
    if object_ids.iter().any(|id| *id >= allocator) {
        return Err(Error::corrupt("object allocator is behind the catalog"));
    }
    for table in &tables {
        for fk in &table.foreign_keys {
            let parent = by_id
                .get(&fk.parent_table)
                .ok_or_else(|| Error::corrupt("foreign key parent does not exist"))?;
            if fk.parent_table == table.id
                || fk.parent_columns != parent.primary.columns
                || fk
                    .child_columns
                    .iter()
                    .zip(&fk.parent_columns)
                    .any(|(a, b)| table.types[*a] != parent.types[*b])
            {
                return Err(Error::corrupt(
                    "foreign key target does not match the parent primary key",
                ));
            }
        }
    }
    txn.visit(
        PhysicalTable::Catalog,
        (Bound::Unbounded, Bound::Unbounded),
        false,
        |key, value| {
            match expected.remove(key) {
                Some(Some(expected)) if value == expected => {}
                Some(None) => {}
                _ => {
                    return Err(Error::corrupt(
                        "catalog key has no matching descriptor or mapping",
                    ));
                }
            }
            Ok(true)
        },
    )?;
    if !expected.is_empty() {
        return Err(Error::corrupt("catalog is missing a name or ID mapping"));
    }
    Ok(tables)
}
