use lsm::database::{Database, ExecResult};
use lsm::execution::operators::window::{WindowFunc, WindowOperator, WindowSpec};
use lsm::execution::operators::aggregate::{AggregateExpr, HashAggregateOperator};
use lsm::execution::pipeline::PhysicalOperator;
use lsm::execution::vector::{DataChunk, Vector};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::{DataType, Value};

fn vcmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Int(x), Value::Float(y)) => (*x as f64).partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(x), Value::Int(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(std::cmp::Ordering::Equal),
        _ => std::cmp::Ordering::Equal,
    }
}

fn test_db() -> Database {
    let path = std::env::temp_dir().join(format!(
        "tba_p8_{}.tba",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let file = std::fs::File::options()
        .read(true).write(true).create(true)
        .open(&path).unwrap();
    file.set_len(2048 * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, 2048);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, 4096 * 256))
}

fn exec_ok(db: &mut Database, sql: &str) {
    db.execute_sql(sql).unwrap();
}

fn query_rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute_sql(sql).unwrap() {
        ExecResult::Query(qr) => qr.rows,
        _ => panic!("expected query result"),
    }
}

// ─── Advanced Aggregates ─────────────────────────────────────────────────────

#[test]
fn test_stddev_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE nums (v DOUBLE)");
    for i in 1..=10i64 {
        exec_ok(&mut db, &format!("INSERT INTO nums (v) VALUES ({}.0)", i));
    }
    let rows = query_rows(&mut db, "SELECT STDDEV(v) FROM nums");
    assert_eq!(rows.len(), 1);
    if let Value::Float(std) = rows[0][0] {
        // Sample std dev of 1..10 ≈ 3.0277
        assert!(std >= 2.5 && std <= 3.5, "stddev out of range: {}", std);
    } else {
        panic!("expected Float, got {:?}", rows[0][0]);
    }
}

#[test]
fn test_variance_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE nums (v DOUBLE)");
    for i in 1..=5i64 {
        exec_ok(&mut db, &format!("INSERT INTO nums (v) VALUES ({}.0)", i));
    }
    let rows = query_rows(&mut db, "SELECT VARIANCE(v) FROM nums");
    if let Value::Float(var) = rows[0][0] {
        // Variance of 1,2,3,4,5 = 2.5
        assert!((var - 2.5).abs() < 0.01, "variance out of range: {}", var);
    } else {
        panic!("expected Float");
    }
}

#[test]
fn test_string_agg_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE words (w VARCHAR)");
    exec_ok(&mut db, "INSERT INTO words (w) VALUES ('hello')");
    exec_ok(&mut db, "INSERT INTO words (w) VALUES ('world')");
    exec_ok(&mut db, "INSERT INTO words (w) VALUES ('foo')");
    let rows = query_rows(&mut db, "SELECT STRING_AGG(w, ', ') FROM words");
    assert_eq!(rows.len(), 1);
    // Order may vary — just check all words appear
    if let Value::String(s) = &rows[0][0] {
        assert!(s.contains("hello"), "missing 'hello': {}", s);
        assert!(s.contains("world"), "missing 'world': {}", s);
        assert!(s.contains("foo"), "missing 'foo': {}", s);
    } else {
        panic!("expected String");
    }
}

#[test]
fn test_stddev_single_value() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (v DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (v) VALUES (42.0)");
    let rows = query_rows(&mut db, "SELECT STDDEV(v) FROM t");
    // Single value: std = 0
    assert_eq!(rows[0][0], Value::Float(0.0));
}

#[test]
fn test_stddev_operator_direct() {
    let mut agg = HashAggregateOperator::new(
        vec![],
        vec![AggregateExpr::Stddev(0), AggregateExpr::Variance(0)],
        vec!["std".into(), "var".into()],
        vec![DataType::Float64, DataType::Float64],
    );
    let chunk = DataChunk::new(vec![Vector::new_f64(vec![2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0])]);
    agg.execute(Some(chunk)).unwrap();
    let result = agg.finalize().unwrap().unwrap();
    // Population variance of these 8 values ≈ 4.0, sample ≈ 4.571
    if let Value::Float(var) = result.get_row(0)[1] {
        assert!(var > 3.0 && var < 6.0, "variance: {}", var);
    }
}

#[test]
fn test_string_agg_with_group_by() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (grp BIGINT, name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (grp, name) VALUES (1, 'a')");
    exec_ok(&mut db, "INSERT INTO t (grp, name) VALUES (1, 'b')");
    exec_ok(&mut db, "INSERT INTO t (grp, name) VALUES (2, 'c')");

    let rows = query_rows(&mut db, "SELECT grp, STRING_AGG(name, '-') FROM t GROUP BY grp ORDER BY grp");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], Value::Int(1));
    if let Value::String(s) = &rows[0][1] {
        assert!(s.contains('a') && s.contains('b'));
    }
    assert_eq!(rows[1][0], Value::Int(2));
    assert_eq!(rows[1][1], Value::String("c".into()));
}

// ─── CTAS ────────────────────────────────────────────────────────────────────

#[test]
fn test_ctas_basic() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE src (id BIGINT, val DOUBLE)");
    for i in 1..=5i64 {
        exec_ok(&mut db, &format!("INSERT INTO src (id, val) VALUES ({}, {}.0)", i, i * 10));
    }
    exec_ok(&mut db, "CREATE TABLE dst AS SELECT id, val FROM src");
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM dst");
    assert_eq!(rows[0][0], Value::Int(5));
}

#[test]
fn test_ctas_with_filter() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE data (x BIGINT)");
    for i in 1..=10i64 {
        exec_ok(&mut db, &format!("INSERT INTO data (x) VALUES ({})", i));
    }
    exec_ok(&mut db, "CREATE TABLE evens AS SELECT x FROM data WHERE x = 2");
    let rows = query_rows(&mut db, "SELECT * FROM evens");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(2));
}

#[test]
fn test_ctas_if_not_exists() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE src (n BIGINT)");
    exec_ok(&mut db, "INSERT INTO src (n) VALUES (1)");
    exec_ok(&mut db, "CREATE TABLE dst AS SELECT n FROM src");
    // Second CTAS with IF NOT EXISTS should be a no-op
    exec_ok(&mut db, "CREATE TABLE IF NOT EXISTS dst AS SELECT n FROM src");
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM dst");
    assert_eq!(rows[0][0], Value::Int(1));
}

// ─── CREATE / DROP VIEW ───────────────────────────────────────────────────────

#[test]
fn test_create_view() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val DOUBLE)");
    exec_ok(&mut db, "CREATE VIEW v AS SELECT id, val FROM t WHERE val > 5.0");
    // View should be in the catalog
    let views = db.catalog().list_views();
    assert!(views.contains(&"v"));
}

#[test]
fn test_create_or_replace_view() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "CREATE VIEW v AS SELECT x FROM t");
    exec_ok(&mut db, "CREATE OR REPLACE VIEW v AS SELECT x FROM t WHERE x > 0");
    // Should not fail — view replaced
    let views = db.catalog().list_views();
    assert!(views.contains(&"v"));
}

#[test]
fn test_drop_view() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "CREATE VIEW v AS SELECT x FROM t");
    exec_ok(&mut db, "DROP VIEW v");
    let views = db.catalog().list_views();
    assert!(!views.contains(&"v"));
}

#[test]
fn test_drop_view_if_exists() {
    let mut db = test_db();
    exec_ok(&mut db, "DROP VIEW IF EXISTS nonexistent_view");
}

// ─── SAMPLE clause ────────────────────────────────────────────────────────────

#[test]
fn test_sample_percent() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 0..100i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let rows = query_rows(&mut db, "SELECT * FROM t USING SAMPLE 10");
    // ~10 rows, allow variance
    assert!(rows.len() <= 30, "too many rows: {}", rows.len());
}

#[test]
fn test_sample_rows() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 0..200i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let rows = query_rows(&mut db, "SELECT * FROM t USING SAMPLE 20 ROWS");
    assert_eq!(rows.len(), 20, "expected exactly 20 sampled rows");
}

#[test]
fn test_sample_100_pct() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 0..10i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let rows = query_rows(&mut db, "SELECT * FROM t USING SAMPLE 100");
    assert_eq!(rows.len(), 10);
}

// ─── Window function operator tests ──────────────────────────────────────────

fn make_chunk(data: Vec<Vec<Value>>) -> DataChunk {
    if data.is_empty() {
        return DataChunk::new(vec![]);
    }
    let ncols = data[0].len();
    let mut cols: Vec<Vec<Value>> = (0..ncols).map(|_| vec![]).collect();
    for row in &data {
        for (i, v) in row.iter().enumerate() {
            cols[i].push(v.clone());
        }
    }
    DataChunk::new(cols.into_iter().map(|c| Vector::from_values(&c)).collect())
}

#[test]
fn test_row_number_no_partition() {
    let schema = vec![("val".to_string(), DataType::Int64)];
    let spec = WindowSpec {
        func: WindowFunc::RowNumber,
        partition_by: vec![],
        order_by: vec![(0, false)],
        output_name: "rn".to_string(),
    };
    let mut op = WindowOperator::new(vec![spec], schema);

    let chunk = make_chunk(vec![
        vec![Value::Int(30)],
        vec![Value::Int(10)],
        vec![Value::Int(20)],
    ]);
    op.execute(Some(chunk)).unwrap();
    let result = op.finalize().unwrap().unwrap();
    let mut rows: Vec<Vec<Value>> = result.iter_rows().collect();
    rows.sort_by(|a, b| vcmp(&a[0], &b[0]));
    let rns: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
    assert_eq!(rns, vec![1, 2, 3]);
}

#[test]
fn test_rank_with_ties() {
    let schema = vec![("score".to_string(), DataType::Int64)];
    let spec = WindowSpec {
        func: WindowFunc::Rank,
        partition_by: vec![],
        order_by: vec![(0, true)], // descending
        output_name: "rank".to_string(),
    };
    let mut op = WindowOperator::new(vec![spec], schema);
    let chunk = make_chunk(vec![
        vec![Value::Int(100)],
        vec![Value::Int(90)],
        vec![Value::Int(90)],
        vec![Value::Int(80)],
    ]);
    op.execute(Some(chunk)).unwrap();
    let result = op.finalize().unwrap().unwrap();
    let mut rows: Vec<Vec<Value>> = result.iter_rows().collect();
    rows.sort_by(|a, b| vcmp(&b[0], &a[0])); // sort by score desc
    let ranks: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
    assert_eq!(ranks, vec![1, 2, 2, 4]);
}

#[test]
fn test_dense_rank_no_gaps() {
    let schema = vec![("score".to_string(), DataType::Int64)];
    let spec = WindowSpec {
        func: WindowFunc::DenseRank,
        partition_by: vec![],
        order_by: vec![(0, false)],
        output_name: "dr".to_string(),
    };
    let mut op = WindowOperator::new(vec![spec], schema);
    let chunk = make_chunk(vec![
        vec![Value::Int(5)],
        vec![Value::Int(5)],
        vec![Value::Int(10)],
        vec![Value::Int(10)],
        vec![Value::Int(15)],
    ]);
    op.execute(Some(chunk)).unwrap();
    let result = op.finalize().unwrap().unwrap();
    let mut rows: Vec<Vec<Value>> = result.iter_rows().collect();
    rows.sort_by(|a, b| vcmp(&a[0], &b[0]));
    let ranks: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
    assert_eq!(ranks, vec![1, 1, 2, 2, 3]);
}

#[test]
fn test_lag_lead_basic() {
    let schema = vec![("val".to_string(), DataType::Int64)];
    let lag_spec = WindowSpec {
        func: WindowFunc::Lag { col: 0, offset: 1, default: Value::Int(0) },
        partition_by: vec![],
        order_by: vec![(0, false)],
        output_name: "lag1".to_string(),
    };
    let lead_spec = WindowSpec {
        func: WindowFunc::Lead { col: 0, offset: 1, default: Value::Int(-1) },
        partition_by: vec![],
        order_by: vec![(0, false)],
        output_name: "lead1".to_string(),
    };
    let mut op = WindowOperator::new(vec![lag_spec, lead_spec], schema);
    let chunk = make_chunk(vec![
        vec![Value::Int(10)],
        vec![Value::Int(20)],
        vec![Value::Int(30)],
    ]);
    op.execute(Some(chunk)).unwrap();
    let result = op.finalize().unwrap().unwrap();
    let mut rows: Vec<Vec<Value>> = result.iter_rows().collect();
    rows.sort_by(|a, b| vcmp(&a[0], &b[0]));

    let lags: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
    let leads: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[2] { n } else { 0 }).collect();
    assert_eq!(lags, vec![0, 10, 20]);
    assert_eq!(leads, vec![20, 30, -1]);
}

#[test]
fn test_window_partitioned_row_number() {
    let schema = vec![
        ("dept".to_string(), DataType::Varchar),
        ("salary".to_string(), DataType::Int64),
    ];
    let spec = WindowSpec {
        func: WindowFunc::RowNumber,
        partition_by: vec![0],
        order_by: vec![(1, true)], // highest salary first
        output_name: "rn".to_string(),
    };
    let mut op = WindowOperator::new(vec![spec], schema);
    let chunk = make_chunk(vec![
        vec![Value::String("eng".into()), Value::Int(100)],
        vec![Value::String("eng".into()), Value::Int(200)],
        vec![Value::String("mkt".into()), Value::Int(80)],
        vec![Value::String("mkt".into()), Value::Int(150)],
        vec![Value::String("eng".into()), Value::Int(150)],
    ]);
    op.execute(Some(chunk)).unwrap();
    let result = op.finalize().unwrap().unwrap();
    let rows: Vec<Vec<Value>> = result.iter_rows().collect();

    // Each department's top earner should have rn=1
    for row in &rows {
        if let (Value::String(dept), Value::Int(sal), Value::Int(rn)) = (&row[0], &row[1], &row[2]) {
            if dept == "eng" && *sal == 200 {
                assert_eq!(*rn, 1, "eng top earner should be rn=1");
            }
            if dept == "mkt" && *sal == 150 {
                assert_eq!(*rn, 1, "mkt top earner should be rn=1");
            }
        }
    }
}
