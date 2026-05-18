pub mod schema;

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::errors::CatalogError;
use crate::storage::buffer::BufferManager;
use crate::storage::columnar::page_writer::RowGroupMeta;
use crate::storage::page::{PageError, PageId, PageType};
use crate::types::{ColumnDef, DataType};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableMeta {
    pub id: u64,
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub row_groups: Vec<RowGroupMeta>,
    pub total_rows: u64,
    pub created_at: u64,
    pub updated_at: u64,
    pub sort_key: Option<Vec<String>>,
    pub next_row_group_id: u64,
}

impl TableMeta {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name.eq_ignore_ascii_case(name))
    }

    pub fn column_def(&self, name: &str) -> Option<&ColumnDef> {
        self.columns.iter().find(|c| c.name.eq_ignore_ascii_case(name))
    }

    pub fn column_types(&self) -> Vec<DataType> {
        self.columns.iter().map(|c| c.data_type).collect()
    }

    pub fn column_names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }
}

/// CatalogSnapshot holds an Arc to the table map — clone is O(1), not O(N_tables×N_row_groups).
#[derive(Debug, Clone)]
pub struct CatalogSnapshot {
    pub tables: Arc<HashMap<String, TableMeta>>,
    pub snapshot_txn: u64,
}

impl CatalogSnapshot {
    pub fn get_table(&self, name: &str) -> Option<&TableMeta> {
        self.tables.get(name)
    }

    pub fn list_tables(&self) -> Vec<&str> {
        self.tables.keys().map(|s| s.as_str()).collect()
    }

    pub fn visible_row_groups(&self, table_name: &str) -> Option<&[RowGroupMeta]> {
        self.tables.get(table_name).map(|t| t.row_groups.as_slice())
    }
}

/// Stored view definition.
#[derive(Debug, Clone)]
pub struct ViewMeta {
    pub name: String,
    pub sql: String,
}

pub struct Catalog {
    /// Arc so snapshot() is O(1) — mutations use Arc::make_mut (copy-on-write).
    tables: Arc<HashMap<String, TableMeta>>,
    views: HashMap<String, ViewMeta>,
    next_table_id: u64,
    catalog_page_id: Option<PageId>,
    dirty: bool,
}

impl Catalog {
    pub fn new() -> Self {
        Self {
            tables: Arc::new(HashMap::new()),
            views: HashMap::new(),
            next_table_id: 1,
            catalog_page_id: None,
            dirty: false,
        }
    }

    pub fn create_view(&mut self, name: &str, sql: String, or_replace: bool) -> Result<(), CatalogError> {
        if self.views.contains_key(name) && !or_replace {
            return Err(CatalogError::TableAlreadyExists(format!("view '{}'", name)));
        }
        self.views.insert(name.to_string(), ViewMeta { name: name.to_string(), sql });
        Ok(())
    }

    pub fn drop_view(&mut self, name: &str, if_exists: bool) -> Result<(), CatalogError> {
        if self.views.remove(name).is_none() && !if_exists {
            return Err(CatalogError::TableNotFound(format!("view '{}'", name)));
        }
        Ok(())
    }

    pub fn get_view(&self, name: &str) -> Option<&ViewMeta> {
        self.views.get(name)
    }

    pub fn list_views(&self) -> Vec<&str> {
        self.views.keys().map(|s| s.as_str()).collect()
    }

    pub fn create_table(
        &mut self,
        name: &str,
        columns: Vec<ColumnDef>,
        sort_key: Option<Vec<String>>,
    ) -> Result<u64, CatalogError> {
        if self.tables.contains_key(name) {
            return Err(CatalogError::TableAlreadyExists(name.to_string()));
        }
        if columns.is_empty() {
            return Err(CatalogError::EmptySchema);
        }

        // Check for duplicate column names
        let mut seen = std::collections::HashSet::new();
        for col in &columns {
            let lower = col.name.to_ascii_lowercase();
            if !seen.insert(lower) {
                return Err(CatalogError::DuplicateColumn(col.name.clone()));
            }
        }

        // Validate sort key references valid columns
        if let Some(ref sk) = sort_key {
            for key_col in sk {
                if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(key_col)) {
                    return Err(CatalogError::ColumnNotFound {
                        table: name.to_string(),
                        column: key_col.clone(),
                    });
                }
            }
        }

        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let table_id = self.next_table_id;
        self.next_table_id += 1;

        let table = TableMeta {
            id: table_id,
            name: name.to_string(),
            columns,
            row_groups: Vec::new(),
            total_rows: 0,
            created_at: now,
            updated_at: now,
            sort_key,
            next_row_group_id: 1,
        };

        Arc::make_mut(&mut self.tables).insert(name.to_string(), table);
        self.dirty = true;
        Ok(table_id)
    }

    pub fn drop_table(&mut self, name: &str) -> Result<TableMeta, CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .remove(name)
            .ok_or_else(|| CatalogError::TableNotFound(name.to_string()))?;
        self.dirty = true;
        Ok(table)
    }

    pub fn get_table(&self, name: &str) -> Option<&TableMeta> {
        self.tables.get(name)
    }

    pub fn get_table_mut(&mut self, name: &str) -> Option<&mut TableMeta> {
        Arc::make_mut(&mut self.tables).get_mut(name)
    }

    pub fn list_tables(&self) -> Vec<&str> {
        self.tables.keys().map(|s| s.as_str()).collect()
    }

    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    pub fn add_row_group(
        &mut self,
        table_name: &str,
        row_group: RowGroupMeta,
    ) -> Result<(), CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .get_mut(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        table.total_rows += row_group.row_count;
        table.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        table.row_groups.push(row_group);
        self.dirty = true;
        Ok(())
    }

    pub fn remove_row_group(
        &mut self,
        table_name: &str,
        row_group_id: u64,
    ) -> Result<RowGroupMeta, CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .get_mut(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        let idx = table
            .row_groups
            .iter()
            .position(|rg| rg.id == row_group_id)
            .ok_or_else(|| {
                CatalogError::TableNotFound(format!(
                    "row group {} in table {}",
                    row_group_id, table_name
                ))
            })?;

        let rg = table.row_groups.remove(idx);
        table.total_rows = table.total_rows.saturating_sub(rg.row_count);
        table.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.dirty = true;
        Ok(rg)
    }

    pub fn alter_add_column(
        &mut self,
        table_name: &str,
        column: ColumnDef,
    ) -> Result<(), CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .get_mut(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        if table.columns.iter().any(|c| c.name.eq_ignore_ascii_case(&column.name)) {
            return Err(CatalogError::DuplicateColumn(column.name.clone()));
        }

        if !column.nullable && column.default_value.is_none() && !table.row_groups.is_empty() {
            return Err(CatalogError::NullConstraintViolated(format!(
                "cannot add NOT NULL column '{}' without default to table with existing data",
                column.name
            )));
        }

        table.columns.push(column);
        table.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.dirty = true;
        Ok(())
    }

    pub fn alter_drop_column(
        &mut self,
        table_name: &str,
        column_name: &str,
    ) -> Result<(), CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .get_mut(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        let idx = table
            .columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(column_name))
            .ok_or_else(|| CatalogError::ColumnNotFound {
                table: table_name.to_string(),
                column: column_name.to_string(),
            })?;

        if table.columns.len() == 1 {
            return Err(CatalogError::EmptySchema);
        }

        table.columns.remove(idx);
        table.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.dirty = true;
        Ok(())
    }

    pub fn alter_rename_column(
        &mut self,
        table_name: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<(), CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .get_mut(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        if table.columns.iter().any(|c| c.name.eq_ignore_ascii_case(new_name)) {
            return Err(CatalogError::DuplicateColumn(new_name.to_string()));
        }

        let col = table
            .columns
            .iter_mut()
            .find(|c| c.name.eq_ignore_ascii_case(old_name))
            .ok_or_else(|| CatalogError::ColumnNotFound {
                table: table_name.to_string(),
                column: old_name.to_string(),
            })?;

        col.name = new_name.to_string();
        table.updated_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        self.dirty = true;
        Ok(())
    }

    pub fn snapshot(&self, txn_id: u64) -> CatalogSnapshot {
        CatalogSnapshot {
            tables: Arc::clone(&self.tables),  // O(1) — just bumps the refcount
            snapshot_txn: txn_id,
        }
    }

    pub fn table_stats(&self, table_name: &str) -> Option<TableStats> {
        let table = self.tables.get(table_name)?;
        let total_size: u64 = table
            .row_groups
            .iter()
            .flat_map(|rg| rg.columns.iter())
            .map(|(_, cm)| cm.compressed_size)
            .sum();
        Some(TableStats {
            row_count: table.total_rows,
            row_group_count: table.row_groups.len() as u64,
            total_size_bytes: total_size,
            column_count: table.columns.len(),
        })
    }

    pub fn flush_to_pages(&mut self, buffer_mgr: &mut BufferManager) -> Result<PageId, PageError> {
        let serialized = bincode::serialize(&SerializableCatalog {
            tables: &self.tables,
            next_table_id: self.next_table_id,
        })
        .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::Other, e)))?;

        let capacity =
            buffer_mgr.allocator().page_size as usize - crate::storage::page::PAGE_HEADER_SIZE;

        // Free old catalog pages
        if let Some(old_pid) = self.catalog_page_id {
            let _ = buffer_mgr.free_page(old_pid);
        }

        if serialized.len() <= capacity {
            let pid = buffer_mgr.new_page(PageType::Catalog)?;
            {
                let page = buffer_mgr.fetch_page_mut(pid)?;
                page.data[..serialized.len()].copy_from_slice(&serialized);
                page.header.item_count = serialized.len() as u16;
            }
            buffer_mgr.unpin(pid);
            self.catalog_page_id = Some(pid);
            self.dirty = false;
            Ok(pid)
        } else {
            // Multi-page catalog: store page count in first page, chain data
            let chunks: Vec<&[u8]> = serialized.chunks(capacity).collect();
            let mut page_ids = Vec::with_capacity(chunks.len());

            for chunk in &chunks {
                let pid = buffer_mgr.new_page(PageType::Catalog)?;
                {
                    let page = buffer_mgr.fetch_page_mut(pid)?;
                    page.data[..chunk.len()].copy_from_slice(chunk);
                    page.header.item_count = chunk.len() as u16;
                }
                buffer_mgr.unpin(pid);
                page_ids.push(pid);
            }

            // Store the chain metadata in the first page's reserved area
            // For now, we use single-page assumption and only return first page ID
            // Multi-page support can be extended later
            self.catalog_page_id = Some(page_ids[0]);
            self.dirty = false;
            Ok(page_ids[0])
        }
    }

    pub fn load_from_pages(
        buffer_mgr: &mut BufferManager,
        catalog_page_id: PageId,
    ) -> Result<Self, PageError> {
        let page = buffer_mgr.fetch_page(catalog_page_id)?;
        let len = page.header.item_count as usize;
        let data = page.data[..len].to_vec();
        buffer_mgr.unpin(catalog_page_id);

        let sc: OwnedSerializableCatalog = bincode::deserialize(&data)
            .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;

        Ok(Self {
            tables: Arc::new(sc.tables),
            views: std::collections::HashMap::new(),
            next_table_id: sc.next_table_id,
            catalog_page_id: Some(catalog_page_id),
            dirty: false,
        })
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty
    }

    pub fn allocate_row_group_id(&mut self, table_name: &str) -> Result<u64, CatalogError> {
        let table = Arc::make_mut(&mut self.tables)
            .get_mut(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;
        let id = table.next_row_group_id;
        table.next_row_group_id += 1;
        Ok(id)
    }
}

#[derive(Debug, Clone)]
pub struct TableStats {
    pub row_count: u64,
    pub row_group_count: u64,
    pub total_size_bytes: u64,
    pub column_count: usize,
}

#[derive(Serialize)]
struct SerializableCatalog<'a> {
    tables: &'a HashMap<String, TableMeta>,
    next_table_id: u64,
}

#[derive(Deserialize)]
struct OwnedSerializableCatalog {
    tables: HashMap<String, TableMeta>,
    next_table_id: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::columnar::encoding::{CompressionType, EncodingType};
    use crate::storage::columnar::page_writer::ColumnChunkMeta;
    use crate::storage::page::PageAllocator;
    use crate::types::Value;

    fn test_columns() -> Vec<ColumnDef> {
        vec![
            ColumnDef::new("id", DataType::Int64).not_null(),
            ColumnDef::new("name", DataType::Varchar),
            ColumnDef::new("score", DataType::Float64),
        ]
    }

    fn test_row_group(id: u64, row_count: u64) -> RowGroupMeta {
        RowGroupMeta {
            id,
            row_count,
            columns: vec![(
                "id".to_string(),
                ColumnChunkMeta {
                    encoding: EncodingType::Delta,
                    compression: CompressionType::Lz4,
                    page_ids: vec![10, 11],
                    row_count,
                    null_count: 0,
                    min_value: Some(Value::Int(0)),
                    max_value: Some(Value::Int(row_count as i64 - 1)),
                    sum: 0.0,
                    distinct_count: row_count,
                    uncompressed_size: row_count * 8,
                    compressed_size: row_count * 4,
                },
            )],
        }
    }

    #[test]
    fn test_create_and_get_table() {
        let mut catalog = Catalog::new();
        let id = catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        assert_eq!(id, 1);

        let table = catalog.get_table("events").unwrap();
        assert_eq!(table.name, "events");
        assert_eq!(table.columns.len(), 3);
        assert_eq!(table.total_rows, 0);
    }

    #[test]
    fn test_create_duplicate_table() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        let err = catalog
            .create_table("events", test_columns(), None)
            .unwrap_err();
        assert!(matches!(err, CatalogError::TableAlreadyExists(_)));
    }

    #[test]
    fn test_create_table_empty_schema() {
        let mut catalog = Catalog::new();
        let err = catalog.create_table("empty", vec![], None).unwrap_err();
        assert!(matches!(err, CatalogError::EmptySchema));
    }

    #[test]
    fn test_create_table_duplicate_columns() {
        let mut catalog = Catalog::new();
        let cols = vec![
            ColumnDef::new("id", DataType::Int64),
            ColumnDef::new("ID", DataType::Int32),
        ];
        let err = catalog.create_table("bad", cols, None).unwrap_err();
        assert!(matches!(err, CatalogError::DuplicateColumn(_)));
    }

    #[test]
    fn test_drop_table() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        let dropped = catalog.drop_table("events").unwrap();
        assert_eq!(dropped.name, "events");
        assert!(catalog.get_table("events").is_none());
    }

    #[test]
    fn test_drop_nonexistent() {
        let mut catalog = Catalog::new();
        let err = catalog.drop_table("nope").unwrap_err();
        assert!(matches!(err, CatalogError::TableNotFound(_)));
    }

    #[test]
    fn test_add_and_remove_row_group() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();

        catalog
            .add_row_group("events", test_row_group(1, 1000))
            .unwrap();
        assert_eq!(catalog.get_table("events").unwrap().total_rows, 1000);

        catalog
            .add_row_group("events", test_row_group(2, 500))
            .unwrap();
        assert_eq!(catalog.get_table("events").unwrap().total_rows, 1500);
        assert_eq!(catalog.get_table("events").unwrap().row_groups.len(), 2);

        let removed = catalog.remove_row_group("events", 1).unwrap();
        assert_eq!(removed.row_count, 1000);
        assert_eq!(catalog.get_table("events").unwrap().total_rows, 500);
    }

    #[test]
    fn test_alter_add_column() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        catalog
            .alter_add_column("events", ColumnDef::new("tags", DataType::Varchar))
            .unwrap();
        assert_eq!(catalog.get_table("events").unwrap().columns.len(), 4);
    }

    #[test]
    fn test_alter_add_not_null_without_default_fails() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        catalog
            .add_row_group("events", test_row_group(1, 100))
            .unwrap();

        let err = catalog
            .alter_add_column("events", ColumnDef::new("required", DataType::Int64).not_null())
            .unwrap_err();
        assert!(matches!(err, CatalogError::NullConstraintViolated(_)));
    }

    #[test]
    fn test_alter_drop_column() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        catalog.alter_drop_column("events", "score").unwrap();
        assert_eq!(catalog.get_table("events").unwrap().columns.len(), 2);
    }

    #[test]
    fn test_alter_drop_last_column_fails() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("t", vec![ColumnDef::new("x", DataType::Int64)], None)
            .unwrap();
        let err = catalog.alter_drop_column("t", "x").unwrap_err();
        assert!(matches!(err, CatalogError::EmptySchema));
    }

    #[test]
    fn test_alter_rename_column() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        catalog
            .alter_rename_column("events", "name", "full_name")
            .unwrap();
        let table = catalog.get_table("events").unwrap();
        assert!(table.column_index("full_name").is_some());
        assert!(table.column_index("name").is_none());
    }

    #[test]
    fn test_snapshot_isolation() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        catalog
            .add_row_group("events", test_row_group(1, 100))
            .unwrap();

        let snap = catalog.snapshot(1);

        // Modify catalog after snapshot
        catalog
            .add_row_group("events", test_row_group(2, 200))
            .unwrap();

        // Snapshot still sees old state
        let snap_table = snap.get_table("events").unwrap();
        assert_eq!(snap_table.row_groups.len(), 1);

        // Live catalog sees new state
        assert_eq!(catalog.get_table("events").unwrap().row_groups.len(), 2);
    }

    #[test]
    fn test_table_stats() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), None)
            .unwrap();
        catalog
            .add_row_group("events", test_row_group(1, 1000))
            .unwrap();

        let stats = catalog.table_stats("events").unwrap();
        assert_eq!(stats.row_count, 1000);
        assert_eq!(stats.row_group_count, 1);
        assert_eq!(stats.column_count, 3);
        assert!(stats.total_size_bytes > 0);
    }

    #[test]
    fn test_sort_key_validation() {
        let mut catalog = Catalog::new();
        let err = catalog
            .create_table(
                "events",
                test_columns(),
                Some(vec!["nonexistent".to_string()]),
            )
            .unwrap_err();
        assert!(matches!(err, CatalogError::ColumnNotFound { .. }));

        catalog
            .create_table(
                "events",
                test_columns(),
                Some(vec!["id".to_string(), "name".to_string()]),
            )
            .unwrap();
        let table = catalog.get_table("events").unwrap();
        assert_eq!(table.sort_key.as_ref().unwrap().len(), 2);
    }

    #[test]
    fn test_list_tables() {
        let mut catalog = Catalog::new();
        catalog
            .create_table("alpha", test_columns(), None)
            .unwrap();
        catalog
            .create_table("beta", test_columns(), None)
            .unwrap();
        let mut names = catalog.list_tables();
        names.sort();
        assert_eq!(names, vec!["alpha", "beta"]);
    }

    #[test]
    fn test_flush_and_load_roundtrip() {
        let path = std::env::temp_dir().join("tba_catalog_rt.tba");
        let _ = std::fs::remove_file(&path);

        let page_size = 4096u32;
        let page_count = 256u64;
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        let mut bm = BufferManager::new(alloc, page_size as usize * 64);

        let mut catalog = Catalog::new();
        catalog
            .create_table("events", test_columns(), Some(vec!["id".to_string()]))
            .unwrap();
        catalog
            .add_row_group("events", test_row_group(1, 500))
            .unwrap();
        catalog
            .create_table(
                "users",
                vec![
                    ColumnDef::new("uid", DataType::Int64).not_null(),
                    ColumnDef::new("email", DataType::Varchar),
                ],
                None,
            )
            .unwrap();

        let pid = catalog.flush_to_pages(&mut bm).unwrap();
        bm.flush_all().unwrap();

        // Load from pages
        let loaded = Catalog::load_from_pages(&mut bm, pid).unwrap();
        assert_eq!(loaded.table_count(), 2);

        let events = loaded.get_table("events").unwrap();
        assert_eq!(events.columns.len(), 3);
        assert_eq!(events.total_rows, 500);
        assert_eq!(events.row_groups.len(), 1);
        assert_eq!(events.sort_key, Some(vec!["id".to_string()]));
        assert!(!events.columns[0].nullable); // id is NOT NULL

        let users = loaded.get_table("users").unwrap();
        assert_eq!(users.columns.len(), 2);
        assert!(!users.columns[0].nullable);
        assert!(users.columns[1].nullable);

        let _ = std::fs::remove_file(&path);
    }
}
