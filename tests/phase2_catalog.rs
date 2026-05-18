use lsm::catalog::schema::SchemaValidator;
use lsm::catalog::Catalog;
use lsm::errors::CatalogError;
use lsm::storage::buffer::BufferManager;
use lsm::storage::columnar::encoding::{CompressionType, EncodingType};
use lsm::storage::columnar::page_writer::{ColumnChunkMeta, ColumnPageWriter, RowGroupMeta};
use lsm::storage::page::PageAllocator;
use lsm::types::{ColumnDef, DataType, Value};

fn create_test_bm(name: &str) -> BufferManager {
    let path = std::env::temp_dir().join(format!("tba_p2_{name}.tba"));
    let _ = std::fs::remove_file(&path);
    let page_size = 4096u32;
    let page_count = 1024u64;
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
    BufferManager::new(alloc, page_size as usize * 128)
}

/// Full lifecycle: create table → schema validate → insert via writer → catalog tracks row groups
#[test]
fn test_catalog_end_to_end_with_storage() {
    let mut bm = create_test_bm("e2e_catalog");
    let mut catalog = Catalog::new();

    // 1. CREATE TABLE events (id BIGINT NOT NULL, status VARCHAR, amount DOUBLE)
    let columns = vec![
        ColumnDef::new("id", DataType::Int64).not_null(),
        ColumnDef::new("status", DataType::Varchar),
        ColumnDef::new("amount", DataType::Float64),
    ];
    let table_id = catalog.create_table("events", columns, None).unwrap();
    assert_eq!(table_id, 1);

    // 2. Schema-validate rows before writing
    let rows: Vec<Vec<Value>> = (0..500)
        .map(|i| {
            vec![
                Value::Int(i),
                Value::String(["active", "closed"][i as usize % 2].to_string()),
                Value::Float(i as f64 * 1.5),
            ]
        })
        .collect();

    let table = catalog.get_table("events").unwrap();
    SchemaValidator::validate_rows(table, &rows).unwrap();

    // 3. Write data through the columnar page writer
    let rg_id = catalog.allocate_row_group_id("events").unwrap();
    let col_names = vec!["id".to_string(), "status".to_string(), "amount".to_string()];
    let encodings = vec![
        EncodingType::Delta,
        EncodingType::Dictionary,
        EncodingType::Uncompressed,
    ];

    let meta = {
        let mut writer = ColumnPageWriter::new(&mut bm);
        writer
            .write_row_group(rg_id, &rows, &col_names, &encodings, CompressionType::Lz4)
            .unwrap()
    };

    // 4. Register row group in catalog
    catalog.add_row_group("events", meta).unwrap();

    let table = catalog.get_table("events").unwrap();
    assert_eq!(table.total_rows, 500);
    assert_eq!(table.row_groups.len(), 1);

    // 5. Stats
    let stats = catalog.table_stats("events").unwrap();
    assert_eq!(stats.row_count, 500);
    assert_eq!(stats.row_group_count, 1);
    assert_eq!(stats.column_count, 3);
    assert!(stats.total_size_bytes > 0);

    // 6. Persist catalog to pages and reload
    let catalog_pid = catalog.flush_to_pages(&mut bm).unwrap();
    bm.flush_all().unwrap();

    let loaded = Catalog::load_from_pages(&mut bm, catalog_pid).unwrap();
    let t = loaded.get_table("events").unwrap();
    assert_eq!(t.total_rows, 500);
    assert_eq!(t.columns.len(), 3);
    assert!(!t.columns[0].nullable);
}

/// Multi-table support: create several tables, verify isolation
#[test]
fn test_multi_table_catalog() {
    let mut catalog = Catalog::new();

    catalog
        .create_table(
            "events",
            vec![
                ColumnDef::new("id", DataType::Int64).not_null(),
                ColumnDef::new("payload", DataType::Varchar),
            ],
            None,
        )
        .unwrap();

    catalog
        .create_table(
            "users",
            vec![
                ColumnDef::new("uid", DataType::Int64).not_null(),
                ColumnDef::new("email", DataType::Varchar),
                ColumnDef::new("active", DataType::Bool),
            ],
            None,
        )
        .unwrap();

    catalog
        .create_table(
            "metrics",
            vec![
                ColumnDef::new("ts", DataType::Timestamp).not_null(),
                ColumnDef::new("value", DataType::Float64),
            ],
            Some(vec!["ts".to_string()]),
        )
        .unwrap();

    assert_eq!(catalog.table_count(), 3);

    let mut names = catalog.list_tables();
    names.sort();
    assert_eq!(names, vec!["events", "metrics", "users"]);

    // Each table has independent schema
    assert_eq!(catalog.get_table("events").unwrap().columns.len(), 2);
    assert_eq!(catalog.get_table("users").unwrap().columns.len(), 3);
    assert_eq!(catalog.get_table("metrics").unwrap().columns.len(), 2);

    // Metrics has sort key
    assert_eq!(
        catalog.get_table("metrics").unwrap().sort_key,
        Some(vec!["ts".to_string()])
    );
}

/// Schema evolution: add/drop/rename columns
#[test]
fn test_schema_evolution() {
    let mut catalog = Catalog::new();
    catalog
        .create_table(
            "events",
            vec![
                ColumnDef::new("id", DataType::Int64).not_null(),
                ColumnDef::new("name", DataType::Varchar),
            ],
            None,
        )
        .unwrap();

    // ADD COLUMN
    catalog
        .alter_add_column("events", ColumnDef::new("score", DataType::Float64))
        .unwrap();
    assert_eq!(catalog.get_table("events").unwrap().columns.len(), 3);

    // RENAME COLUMN
    catalog
        .alter_rename_column("events", "name", "full_name")
        .unwrap();
    let t = catalog.get_table("events").unwrap();
    assert!(t.column_index("full_name").is_some());
    assert!(t.column_index("name").is_none());

    // DROP COLUMN
    catalog.alter_drop_column("events", "score").unwrap();
    assert_eq!(catalog.get_table("events").unwrap().columns.len(), 2);
}

/// Snapshot isolation: readers see consistent state
#[test]
fn test_snapshot_isolation() {
    let mut catalog = Catalog::new();
    catalog
        .create_table(
            "events",
            vec![ColumnDef::new("id", DataType::Int64)],
            None,
        )
        .unwrap();

    // Take snapshot before any data
    let snap1 = catalog.snapshot(1);

    // Add a row group
    catalog
        .add_row_group(
            "events",
            RowGroupMeta {
                id: 1,
                row_count: 100,
                columns: vec![],
            },
        )
        .unwrap();

    // Take second snapshot
    let snap2 = catalog.snapshot(2);

    // Add another table after snap2
    catalog
        .create_table(
            "users",
            vec![ColumnDef::new("uid", DataType::Int64)],
            None,
        )
        .unwrap();

    // snap1: events exists but has 0 row groups
    let s1_events = snap1.get_table("events").unwrap();
    assert_eq!(s1_events.row_groups.len(), 0);

    // snap2: events has 1 row group, no users table
    let s2_events = snap2.get_table("events").unwrap();
    assert_eq!(s2_events.row_groups.len(), 1);
    assert!(snap2.get_table("users").is_none());

    // Live catalog: has both tables
    assert!(catalog.get_table("users").is_some());
}

/// Schema validation edge cases
#[test]
fn test_schema_validation_comprehensive() {
    let mut catalog = Catalog::new();
    catalog
        .create_table(
            "events",
            vec![
                ColumnDef::new("id", DataType::Int64).not_null(),
                ColumnDef::new("name", DataType::Varchar),
                ColumnDef::new("score", DataType::Float64),
                ColumnDef::new("active", DataType::Bool),
                ColumnDef::new("created", DataType::Timestamp),
            ],
            None,
        )
        .unwrap();

    let table = catalog.get_table("events").unwrap();

    // Valid: Int into Float (widening)
    let row = vec![
        Value::Int(1),
        Value::String("test".into()),
        Value::Int(95), // Int → Float64 OK
        Value::Int(1),  // Int → Bool OK
        Value::Int(1700000000), // Int → Timestamp OK
    ];
    SchemaValidator::validate_row(table, &row).unwrap();

    // Invalid: String into Int
    let bad_row = vec![
        Value::String("not_int".into()),
        Value::String("test".into()),
        Value::Float(1.0),
        Value::Int(0),
        Value::Int(0),
    ];
    assert!(SchemaValidator::validate_row(table, &bad_row).is_err());

    // Partial insert with defaults
    let cols = vec!["id".to_string(), "name".to_string()];
    let vals = vec![Value::Int(42), Value::String("alice".into())];
    let full = SchemaValidator::validate_partial_row(table, &cols, &vals).unwrap();
    assert_eq!(full.len(), 5);
    assert_eq!(full[0], Value::Int(42));
    assert_eq!(full[1], Value::String("alice".into()));
}

/// Catalog persistence roundtrip with multiple tables and row groups
#[test]
fn test_catalog_persistence_complex() {
    let mut bm = create_test_bm("persist_complex");
    let mut catalog = Catalog::new();

    // Create 3 tables with different schemas
    for i in 0..3 {
        let name = format!("table_{}", i);
        let mut cols = vec![ColumnDef::new("pk", DataType::Int64).not_null()];
        for j in 0..i + 1 {
            cols.push(ColumnDef::new(format!("col_{}", j), DataType::Varchar));
        }
        catalog.create_table(&name, cols, None).unwrap();

        // Add some row groups
        for rg in 0..i + 1 {
            catalog
                .add_row_group(
                    &name,
                    RowGroupMeta {
                        id: rg as u64 + 1,
                        row_count: (rg as u64 + 1) * 100,
                        columns: vec![],
                    },
                )
                .unwrap();
        }
    }

    // Persist
    let pid = catalog.flush_to_pages(&mut bm).unwrap();
    bm.flush_all().unwrap();

    // Reload
    let loaded = Catalog::load_from_pages(&mut bm, pid).unwrap();
    assert_eq!(loaded.table_count(), 3);

    // Verify each table
    let t0 = loaded.get_table("table_0").unwrap();
    assert_eq!(t0.columns.len(), 2); // pk + 1 col
    assert_eq!(t0.row_groups.len(), 1);
    assert_eq!(t0.total_rows, 100);

    let t2 = loaded.get_table("table_2").unwrap();
    assert_eq!(t2.columns.len(), 4); // pk + 3 cols
    assert_eq!(t2.row_groups.len(), 3);
    assert_eq!(t2.total_rows, 100 + 200 + 300);
}

/// DDL error handling
#[test]
fn test_ddl_error_handling() {
    let mut catalog = Catalog::new();

    // Cannot drop non-existent table
    assert!(matches!(
        catalog.drop_table("nope"),
        Err(CatalogError::TableNotFound(_))
    ));

    // Cannot create with empty schema
    assert!(matches!(
        catalog.create_table("bad", vec![], None),
        Err(CatalogError::EmptySchema)
    ));

    // Cannot create with duplicate column names
    let dup_cols = vec![
        ColumnDef::new("x", DataType::Int64),
        ColumnDef::new("X", DataType::Float64),
    ];
    assert!(matches!(
        catalog.create_table("bad", dup_cols, None),
        Err(CatalogError::DuplicateColumn(_))
    ));

    // Cannot add row group to non-existent table
    assert!(matches!(
        catalog.add_row_group(
            "nope",
            RowGroupMeta {
                id: 1,
                row_count: 0,
                columns: vec![]
            }
        ),
        Err(CatalogError::TableNotFound(_))
    ));

    // Cannot alter non-existent table
    assert!(matches!(
        catalog.alter_drop_column("nope", "x"),
        Err(CatalogError::TableNotFound(_))
    ));

    // Sort key must reference valid columns
    assert!(matches!(
        catalog.create_table(
            "events",
            vec![ColumnDef::new("id", DataType::Int64)],
            Some(vec!["nonexistent".to_string()])
        ),
        Err(CatalogError::ColumnNotFound { .. })
    ));
}
