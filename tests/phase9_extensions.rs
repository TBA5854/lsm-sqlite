use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::Value;

fn test_db() -> Database {
    let path = std::env::temp_dir().join(format!(
        "tba_p9_{}.tba",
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
    db.execute_sql(sql).unwrap_or_else(|e| panic!("SQL failed: {:?}\nSQL: {}", e, sql));
}

fn query_rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute_sql(sql).unwrap_or_else(|e| panic!("Query failed: {:?}\nSQL: {}", e, sql)) {
        ExecResult::Query(qr) => qr.rows,
        _ => panic!("expected query result for: {}", sql),
    }
}

// ─── JSON functions ───────────────────────────────────────────────────────────

#[test]
fn test_json_extract_string() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE events (data VARCHAR)");
    exec_ok(&mut db, "INSERT INTO events (data) VALUES ('{\"user\":\"alice\",\"age\":30}')");
    exec_ok(&mut db, "INSERT INTO events (data) VALUES ('{\"user\":\"bob\",\"age\":25}')");

    let rows = query_rows(&mut db, "SELECT JSON_EXTRACT(data, '$.user') FROM events ORDER BY data");
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|r| r[0] == Value::String("alice".into())));
    assert!(rows.iter().any(|r| r[0] == Value::String("bob".into())));
}

#[test]
fn test_json_extract_number() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (payload VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (payload) VALUES ('{\"score\":42,\"level\":3}')");

    let rows = query_rows(&mut db, "SELECT JSON_EXTRACT(payload, '$.score') FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(42));
}

#[test]
fn test_json_array_length() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (arr VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (arr) VALUES ('[1,2,3,4,5]')");
    exec_ok(&mut db, "INSERT INTO t (arr) VALUES ('[]')");

    let rows = query_rows(&mut db, "SELECT JSON_ARRAY_LENGTH(arr) FROM t ORDER BY arr");
    assert_eq!(rows.len(), 2);
    // [] comes first alphabetically
    let lengths: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[0] { n } else { 0 }).collect();
    assert!(lengths.contains(&5));
    assert!(lengths.contains(&0));
}

#[test]
fn test_json_extract_nested() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (doc VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (doc) VALUES ('{\"a\":{\"b\":99}}')");

    let rows = query_rows(&mut db, "SELECT JSON_EXTRACT(doc, '$.a.b') FROM t");
    assert_eq!(rows[0][0], Value::Int(99));
}

// ─── String scalar functions ──────────────────────────────────────────────────

#[test]
fn test_upper_lower() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (name) VALUES ('Hello World')");

    let rows = query_rows(&mut db, "SELECT UPPER(name), LOWER(name) FROM t");
    assert_eq!(rows[0][0], Value::String("HELLO WORLD".into()));
    assert_eq!(rows[0][1], Value::String("hello world".into()));
}

#[test]
fn test_length() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (s VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (s) VALUES ('hello')");
    exec_ok(&mut db, "INSERT INTO t (s) VALUES ('')");

    let rows = query_rows(&mut db, "SELECT LENGTH(s) FROM t ORDER BY s");
    let lengths: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[0] { n } else { -1 }).collect();
    assert!(lengths.contains(&5));
    assert!(lengths.contains(&0));
}

#[test]
fn test_trim() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (s VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (s) VALUES ('  hello  ')");

    let rows = query_rows(&mut db, "SELECT TRIM(s) FROM t");
    assert_eq!(rows[0][0], Value::String("hello".into()));
}

#[test]
fn test_concat() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (first VARCHAR, last VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (first, last) VALUES ('John', 'Doe')");

    let rows = query_rows(&mut db, "SELECT CONCAT(first, ' ', last) FROM t");
    assert_eq!(rows[0][0], Value::String("John Doe".into()));
}

#[test]
fn test_substring() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (s VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (s) VALUES ('hello world')");

    let rows = query_rows(&mut db, "SELECT SUBSTRING(s, 7, 5) FROM t");
    assert_eq!(rows[0][0], Value::String("world".into()));
}

#[test]
fn test_replace() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (s VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (s) VALUES ('foo bar foo')");

    let rows = query_rows(&mut db, "SELECT REPLACE(s, 'foo', 'baz') FROM t");
    assert_eq!(rows[0][0], Value::String("baz bar baz".into()));
}

// ─── Math scalar functions ────────────────────────────────────────────────────

#[test]
fn test_abs() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (v DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (v) VALUES (-3.7)");
    exec_ok(&mut db, "INSERT INTO t (v) VALUES (5.2)");

    let rows = query_rows(&mut db, "SELECT ABS(v) FROM t ORDER BY v");
    // Sorted by original v: -3.7 comes first
    if let Value::Float(f) = rows[0][0] {
        assert!((f - 3.7).abs() < 1e-9);
    }
    if let Value::Float(f) = rows[1][0] {
        assert!((f - 5.2).abs() < 1e-9);
    }
}

#[test]
fn test_ceil_floor_round() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (v DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (v) VALUES (3.2)");

    let rows = query_rows(&mut db, "SELECT CEIL(v), FLOOR(v), ROUND(v, 0) FROM t");
    if let Value::Float(ceil) = rows[0][0] { assert!((ceil - 4.0).abs() < 1e-9); }
    if let Value::Float(floor) = rows[0][1] { assert!((floor - 3.0).abs() < 1e-9); }
    if let Value::Float(round) = rows[0][2] { assert!((round - 3.0).abs() < 1e-9); }
}

#[test]
fn test_sqrt() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (v DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (v) VALUES (16.0)");

    let rows = query_rows(&mut db, "SELECT SQRT(v) FROM t");
    if let Value::Float(f) = rows[0][0] {
        assert!((f - 4.0).abs() < 1e-9);
    }
}

#[test]
fn test_power() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (base DOUBLE, exp DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (base, exp) VALUES (2.0, 10.0)");

    let rows = query_rows(&mut db, "SELECT POWER(base, exp) FROM t");
    if let Value::Float(f) = rows[0][0] {
        assert!((f - 1024.0).abs() < 1e-9);
    }
}

// ─── COALESCE / NULLIF ────────────────────────────────────────────────────────

#[test]
fn test_coalesce() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (a VARCHAR, b VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (a, b) VALUES ('first', 'second')");

    let rows = query_rows(&mut db, "SELECT COALESCE(a, b) FROM t");
    assert_eq!(rows[0][0], Value::String("first".into()));
}

// ─── Metadata-only query answering ───────────────────────────────────────────

#[test]
fn test_metadata_count_star() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 0..100i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(100));
}

#[test]
fn test_metadata_count_after_delete() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 0..10i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    exec_ok(&mut db, "DELETE FROM t WHERE id = 0");
    exec_ok(&mut db, "DELETE FROM t WHERE id = 1");
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(8));
}

#[test]
fn test_metadata_min_max() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (v BIGINT)");
    for i in [5i64, 1, 9, 3, 7] {
        exec_ok(&mut db, &format!("INSERT INTO t (v) VALUES ({})", i));
    }
    let rows = query_rows(&mut db, "SELECT MIN(v), MAX(v) FROM t");
    assert_eq!(rows[0][0], Value::Int(1));
    assert_eq!(rows[0][1], Value::Int(9));
}

// ─── Online backup ────────────────────────────────────────────────────────────

#[test]
fn test_backup_basic() {
    let mut src = test_db();
    let mut dst = test_db();

    exec_ok(&mut src, "CREATE TABLE users (id BIGINT, name VARCHAR)");
    for i in 1..=5i64 {
        exec_ok(&mut src, &format!("INSERT INTO users (id, name) VALUES ({}, 'user{}')", i, i));
    }

    let rows_copied = src.backup_to(&mut dst).unwrap();
    assert_eq!(rows_copied, 5);

    let dst_rows = query_rows(&mut dst, "SELECT COUNT(*) FROM users");
    assert_eq!(dst_rows[0][0], Value::Int(5));
}

#[test]
fn test_backup_multiple_tables() {
    let mut src = test_db();
    let mut dst = test_db();

    exec_ok(&mut src, "CREATE TABLE t1 (x BIGINT)");
    exec_ok(&mut src, "CREATE TABLE t2 (y VARCHAR)");
    exec_ok(&mut src, "INSERT INTO t1 (x) VALUES (1)");
    exec_ok(&mut src, "INSERT INTO t1 (x) VALUES (2)");
    exec_ok(&mut src, "INSERT INTO t2 (y) VALUES ('hello')");

    let total = src.backup_to(&mut dst).unwrap();
    assert_eq!(total, 3);

    assert_eq!(
        query_rows(&mut dst, "SELECT COUNT(*) FROM t1")[0][0],
        Value::Int(2)
    );
    assert_eq!(
        query_rows(&mut dst, "SELECT COUNT(*) FROM t2")[0][0],
        Value::Int(1)
    );
}

#[test]
fn test_backup_respects_deletes() {
    let mut src = test_db();
    let mut dst = test_db();

    exec_ok(&mut src, "CREATE TABLE t (id BIGINT)");
    for i in 1..=10i64 {
        exec_ok(&mut src, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    exec_ok(&mut src, "DELETE FROM t WHERE id <= 3");

    src.backup_to(&mut dst).unwrap();

    let dst_count = query_rows(&mut dst, "SELECT COUNT(*) FROM t");
    assert_eq!(dst_count[0][0], Value::Int(7));
}

// ─── Array functions ──────────────────────────────────────────────────────────

#[test]
fn test_array_length_via_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (arr VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (arr) VALUES ('[10,20,30]')");

    let rows = query_rows(&mut db, "SELECT ARRAY_LENGTH(arr) FROM t");
    assert_eq!(rows[0][0], Value::Int(3));
}

#[test]
fn test_array_contains_via_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (arr VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (arr) VALUES ('[\"a\",\"b\",\"c\"]')");

    let rows = query_rows(&mut db, "SELECT ARRAY_CONTAINS(arr, 'b') FROM t");
    assert_eq!(rows[0][0], Value::Int(1));
}

// ─── Combined scalar + aggregate ─────────────────────────────────────────────

#[test]
fn test_upper_in_select_with_filter() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (name) VALUES ('alice')");
    exec_ok(&mut db, "INSERT INTO t (name) VALUES ('bob')");
    exec_ok(&mut db, "INSERT INTO t (name) VALUES ('carol')");

    let rows = query_rows(&mut db, "SELECT UPPER(name) FROM t WHERE name = 'alice'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::String("ALICE".into()));
}

#[test]
fn test_cast_in_expression() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (v DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (v) VALUES (3.9)");

    let rows = query_rows(&mut db, "SELECT CAST(v AS BIGINT) FROM t");
    assert_eq!(rows[0][0], Value::Int(3));
}
