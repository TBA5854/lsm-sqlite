use lsm::storage::buffer::BufferManager;
use lsm::storage::columnar::compression;
use lsm::storage::columnar::encoding::{CompressionType, EncodingType, select_encoding};
use lsm::storage::columnar::page_reader::ColumnPageReader;
use lsm::storage::columnar::page_writer::{ColumnPageWriter, RowGroupMeta};
use lsm::storage::format;
use lsm::storage::page::{PageAllocator, PageType};
use lsm::storage::wal::{WalOperation, WalRecord, WalWriter, WalReader, needs_recovery};
use lsm::types::Value;

use std::path::PathBuf;

fn temp_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("tba_e2e_{name}"))
}

fn create_test_db(name: &str) -> (BufferManager, PathBuf) {
    let db_path = temp_path(name).with_extension("tba");
    let _ = std::fs::remove_file(&db_path);

    let page_size = 4096u32;
    let page_count = 1024u64;

    let file = std::fs::File::options()
        .read(true).write(true).create(true).truncate(true)
        .open(&db_path).unwrap();
    file.set_len(page_count * page_size as u64).unwrap();

    let mut alloc = PageAllocator::new(file, page_size, page_count);
    alloc.initialize_free_list(&[0, 1, 2]); // reserve header, free list, catalog pages

    let bm = BufferManager::new(alloc, page_size as usize * 128);
    (bm, db_path)
}

/// Full pipeline: create file → WAL log → encode → compress → write pages → flush → read back → verify
#[test]
fn test_end_to_end_write_read_row_group() {
    let (mut bm, db_path) = create_test_db("e2e_row_group");
    let wal_path = db_path.with_extension("tba-wal");
    let _ = std::fs::remove_file(&wal_path);

    // 1. WAL: log the insert
    let mut wal_writer = WalWriter::create(&wal_path).unwrap();
    let insert_record = WalRecord {
        lsn: 0,
        txn_id: 1,
        operation: WalOperation::TxnBegin,
        table_id: None,
        payload: vec![],
        prev_lsn: 0,
        checksum: 0,
    };
    let lsn1 = wal_writer.append(insert_record).unwrap();
    assert_eq!(lsn1, 1);

    let insert_record2 = WalRecord {
        lsn: 0,
        txn_id: 1,
        operation: WalOperation::Insert,
        table_id: Some(1),
        payload: b"row_group_1".to_vec(),
        prev_lsn: 1,
        checksum: 0,
    };
    wal_writer.append(insert_record2).unwrap();
    wal_writer.sync().unwrap();

    // 2. Build test data: 1000 rows, 3 columns (id, amount, status)
    let num_rows = 1000;
    let rows: Vec<Vec<Value>> = (0..num_rows).map(|i| {
        vec![
            Value::Int(i as i64),
            Value::Float(i as f64 * 2.5 + 0.1),
            Value::String(["active", "inactive", "pending"][i % 3].to_string()),
        ]
    }).collect();

    let col_names = vec!["id".to_string(), "amount".to_string(), "status".to_string()];

    // 3. Auto-select encodings
    let id_col: Vec<Value> = rows.iter().map(|r| r[0].clone()).collect();
    let status_col: Vec<Value> = rows.iter().map(|r| r[2].clone()).collect();
    let id_encoding = select_encoding(&id_col, None);
    let status_encoding = select_encoding(&status_col, None);
    assert_eq!(id_encoding, EncodingType::Delta); // monotonic integers
    assert_eq!(status_encoding, EncodingType::Dictionary); // 3 distinct strings

    let encodings = vec![
        EncodingType::Delta,       // id: monotonic
        EncodingType::Uncompressed, // amount: random floats
        EncodingType::Dictionary,  // status: low cardinality
    ];

    // 4. Write row group through page-based writer with LZ4 compression
    let meta: RowGroupMeta = {
        let mut writer = ColumnPageWriter::new(&mut bm);
        writer.write_row_group(1, &rows, &col_names, &encodings, CompressionType::Lz4).unwrap()
    };

    assert_eq!(meta.row_count, num_rows as u64);
    assert_eq!(meta.columns.len(), 3);

    // Verify column stats
    let (_, id_meta) = &meta.columns[0];
    assert_eq!(id_meta.min_value, Some(Value::Int(0)));
    assert_eq!(id_meta.max_value, Some(Value::Int(999)));
    assert_eq!(id_meta.distinct_count, 1000);

    let (_, status_meta) = &meta.columns[2];
    assert_eq!(status_meta.distinct_count, 3);

    // Verify compression savings on id column (delta + lz4 should be much smaller than raw)
    let (_, id_meta) = &meta.columns[0];
    assert!(id_meta.compressed_size < id_meta.uncompressed_size,
        "compressed {} should be < uncompressed {}", id_meta.compressed_size, id_meta.uncompressed_size);

    // 5. Flush all dirty pages to disk
    bm.flush_all().unwrap();

    // 6. Read back all three columns
    let mut reader = ColumnPageReader::new(&mut bm);

    // Read id column (i64, delta encoded, lz4 compressed)
    let (_, id_meta) = &meta.columns[0];
    let ids = reader.read_column_i64(&id_meta.page_ids, id_meta.encoding, id_meta.compression).unwrap();
    let expected_ids: Vec<i64> = (0..num_rows as i64).collect();
    assert_eq!(ids, expected_ids);

    // Read amount column (f64, uncompressed encoding, lz4 compressed)
    let (_, amount_meta) = &meta.columns[1];
    let amounts = reader.read_column_f64(&amount_meta.page_ids, amount_meta.compression).unwrap();
    for (i, &amt) in amounts.iter().enumerate() {
        let expected = i as f64 * 2.5 + 0.1;
        assert!((amt - expected).abs() < 1e-10, "row {}: {} != {}", i, amt, expected);
    }

    // Read status column (string, dictionary encoded, lz4 compressed)
    let (_, status_meta) = &meta.columns[2];
    let statuses = reader.read_column_strings(&status_meta.page_ids, status_meta.encoding, status_meta.compression).unwrap();
    for (i, s) in statuses.iter().enumerate() {
        let expected = ["active", "inactive", "pending"][i % 3];
        assert_eq!(s, expected, "row {}: {} != {}", i, s, expected);
    }

    // 7. Commit the transaction in WAL
    let commit_record = WalRecord {
        lsn: 0,
        txn_id: 1,
        operation: WalOperation::TxnCommit,
        table_id: None,
        payload: vec![],
        prev_lsn: 2,
        checksum: 0,
    };
    wal_writer.append(commit_record).unwrap();
    wal_writer.sync().unwrap();

    // 8. Verify WAL state
    let mut wal_reader = WalReader::open(&wal_path).unwrap();
    let records = wal_reader.collect_all().unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].operation, WalOperation::TxnBegin);
    assert_eq!(records[1].operation, WalOperation::Insert);
    assert_eq!(records[2].operation, WalOperation::TxnCommit);

    // No active transactions (all committed)
    let mut wal_reader2 = WalReader::open(&wal_path).unwrap();
    let active = wal_reader2.collect_active_txns().unwrap();
    assert!(active.is_empty());

    // Cleanup
    let _ = std::fs::remove_file(&db_path);
    let _ = std::fs::remove_file(&wal_path);
}

/// Test all encoding × compression combinations round-trip correctly
#[test]
fn test_all_encoding_compression_combos() {
    let (mut bm, db_path) = create_test_db("e2e_combos");

    let encodings = [
        EncodingType::Uncompressed,
        EncodingType::BitPack,
        EncodingType::Delta,
        EncodingType::Dictionary,
        EncodingType::Rle,
    ];
    let compressions = [
        CompressionType::None,
        CompressionType::Lz4,
        CompressionType::Zstd,
    ];

    // Data suitable for all encodings: low cardinality, monotonic-ish, narrow range
    let values: Vec<i64> = (0..500).map(|i| (i % 10) * 100 + i / 10).collect();

    for &enc in &encodings {
        for &comp in &compressions {
            let page_ids = {
                let mut writer = ColumnPageWriter::new(&mut bm);
                let (pids, _, _) = writer.write_column_i64(&values, enc, comp).unwrap();
                pids
            };
            bm.flush_all().unwrap();

            let mut reader = ColumnPageReader::new(&mut bm);
            let decoded = reader.read_column_i64(&page_ids, enc, comp).unwrap();
            assert_eq!(decoded, values, "Failed for {:?} + {:?}", enc, comp);
        }
    }

    let _ = std::fs::remove_file(&db_path);
}

/// Test file format create → open → validate cycle
#[test]
fn test_file_format_lifecycle() {
    let path = temp_path("e2e_format").with_extension("tba");
    let _ = std::fs::remove_file(&path);

    // Create
    format::create_database(&path, 4096).unwrap();

    // Open and validate
    let (_file, header) = format::open_database(&path).unwrap();
    assert_eq!(&header.magic, b"TBAD");
    assert_eq!(header.page_size, 4096);
    assert!(header.page_count > 0);

    // Re-open (idempotent)
    let (_file2, header2) = format::open_or_create(&path, 4096).unwrap();
    assert_eq!(header.page_size, header2.page_size);

    let _ = std::fs::remove_file(&path);
}

/// Test WAL crash recovery detection
#[test]
fn test_wal_recovery_detection() {
    let wal_path = temp_path("e2e_recovery").with_extension("tba-wal");
    let _ = std::fs::remove_file(&wal_path);

    // No WAL = no recovery needed
    assert!(!needs_recovery(&wal_path, 0).unwrap());

    // Create WAL with uncommitted transaction
    {
        let mut writer = WalWriter::create(&wal_path).unwrap();
        writer.append(WalRecord {
            lsn: 0, txn_id: 1, operation: WalOperation::TxnBegin,
            table_id: None, payload: vec![], prev_lsn: 0, checksum: 0,
        }).unwrap();
        writer.append(WalRecord {
            lsn: 0, txn_id: 1, operation: WalOperation::Insert,
            table_id: Some(1), payload: b"data".to_vec(), prev_lsn: 1, checksum: 0,
        }).unwrap();
        // NO TxnCommit — simulates crash
        writer.sync().unwrap();
    }

    // Recovery needed (LSN > checkpoint_lsn=0)
    assert!(needs_recovery(&wal_path, 0).unwrap());

    // Verify active (uncommitted) transactions are detected
    let mut reader = WalReader::open(&wal_path).unwrap();
    let active = reader.collect_active_txns().unwrap();
    assert_eq!(active, vec![1]);

    let _ = std::fs::remove_file(&wal_path);
}

/// Test buffer manager cache behavior under pressure
#[test]
fn test_buffer_manager_cache_pressure() {
    let (mut bm, db_path) = create_test_db("e2e_cache");

    // Write many pages to exceed cache
    let mut page_ids = Vec::new();
    for i in 0..200 {
        let pid = bm.new_page(PageType::ColumnData).unwrap();
        {
            let page = bm.fetch_page_mut(pid).unwrap();
            page.data[0..4].copy_from_slice(&(i as u32).to_le_bytes());
        }
        bm.unpin(pid);
        bm.unpin(pid); // unpin for both new_page and fetch_page_mut
        page_ids.push(pid);
    }

    // Should have evictions since we have 200 pages but limited cache
    assert!(bm.stats().evictions > 0, "Expected evictions, got {}", bm.stats().evictions);

    // Flush and verify all pages survived eviction correctly
    bm.flush_all().unwrap();

    for (i, &pid) in page_ids.iter().enumerate() {
        let page = bm.fetch_page(pid).unwrap();
        let stored = u32::from_le_bytes(page.data[0..4].try_into().unwrap());
        assert_eq!(stored, i as u32, "Page {} has wrong data: {} != {}", pid, stored, i);
        bm.unpin(pid);
    }

    let _ = std::fs::remove_file(&db_path);
}

/// Test auto-encoding selector picks sensible defaults
#[test]
fn test_auto_encoding_selection() {
    // Monotonic integers → Delta
    let monotonic: Vec<Value> = (0..100).map(|i| Value::Int(i)).collect();
    assert_eq!(select_encoding(&monotonic, None), EncodingType::Delta);

    // Narrow range integers → BitPack
    let narrow: Vec<Value> = (0..100).map(|i| Value::Int(1000 + i % 10)).collect();
    assert_eq!(select_encoding(&narrow, None), EncodingType::BitPack);

    // Low cardinality strings → Dictionary
    let strings: Vec<Value> = (0..100).map(|i| Value::String(format!("s{}", i % 3))).collect();
    assert_eq!(select_encoding(&strings, None), EncodingType::Dictionary);

    // User hint overrides auto-selection
    assert_eq!(select_encoding(&monotonic, Some(EncodingType::Rle)), EncodingType::Rle);
}

/// Test compression actually reduces size and round-trips correctly
#[test]
fn test_compression_effectiveness() {
    // Highly compressible data (repeated pattern)
    let data: Vec<u8> = (0..10000).map(|i| (i % 4) as u8).collect();

    let lz4 = compression::compress(&data, CompressionType::Lz4).unwrap();
    let zstd = compression::compress(&data, CompressionType::Zstd).unwrap();

    assert!(lz4.len() < data.len() / 2, "LZ4 should compress >2x: {} vs {}", lz4.len(), data.len());
    assert!(zstd.len() < data.len() / 2, "ZSTD should compress >2x: {} vs {}", zstd.len(), data.len());
    assert!(zstd.len() <= lz4.len(), "ZSTD should be at least as good as LZ4");

    // Verify round-trip
    assert_eq!(compression::decompress(&lz4, CompressionType::Lz4).unwrap(), data);
    assert_eq!(compression::decompress(&zstd, CompressionType::Zstd).unwrap(), data);
}

/// End-to-end test: row group with mixed types, write → flush → cold read from disk
#[test]
fn test_cold_read_after_flush() {
    let db_path = temp_path("e2e_cold_read").with_extension("tba");
    let _ = std::fs::remove_file(&db_path);

    let page_size = 4096u32;
    let page_count = 512u64;

    // Phase 1: Write data and close (drop) the buffer manager
    let meta: RowGroupMeta;
    {
        let file = std::fs::File::options()
            .read(true).write(true).create(true).truncate(true)
            .open(&db_path).unwrap();
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        let mut bm = BufferManager::new(alloc, page_size as usize * 32);

        let rows: Vec<Vec<Value>> = (0..500).map(|i| {
            vec![
                Value::Int(i * 10),
                Value::String(format!("item_{}", i % 20)),
            ]
        }).collect();

        let mut writer = ColumnPageWriter::new(&mut bm);
        meta = writer.write_row_group(
            42,
            &rows,
            &["price".into(), "name".into()],
            &[EncodingType::BitPack, EncodingType::Dictionary],
            CompressionType::Zstd,
        ).unwrap();

        bm.flush_all().unwrap();
        // bm dropped here — all state in memory is gone
    }

    // Phase 2: Re-open the file and read back (cold cache)
    {
        let file = std::fs::File::options()
            .read(true).write(true)
            .open(&db_path).unwrap();
        let alloc = PageAllocator::new(file, page_size, page_count);
        let mut bm = BufferManager::new(alloc, page_size as usize * 32);

        let mut reader = ColumnPageReader::new(&mut bm);

        // Read price column
        let (_, price_meta) = &meta.columns[0];
        let prices = reader.read_column_i64(
            &price_meta.page_ids, price_meta.encoding, price_meta.compression,
        ).unwrap();
        let expected_prices: Vec<i64> = (0..500).map(|i| i * 10).collect();
        assert_eq!(prices, expected_prices);

        // Read name column
        let (_, name_meta) = &meta.columns[1];
        let names = reader.read_column_strings(
            &name_meta.page_ids, name_meta.encoding, name_meta.compression,
        ).unwrap();
        for (i, name) in names.iter().enumerate() {
            assert_eq!(name, &format!("item_{}", i % 20));
        }

        // Verify cache stats show all misses (cold read)
        assert_eq!(bm.stats().cache_hits, 0);
        assert!(bm.stats().cache_misses > 0);
    }

    let _ = std::fs::remove_file(&db_path);
}
