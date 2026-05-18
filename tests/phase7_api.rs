use lsm::database::{Database, ExecResult};
use lsm::ffi::{
    tba_close, tba_column_count, tba_column_double, tba_column_int64, tba_column_is_null,
    tba_column_text, tba_column_type, tba_exec, tba_execute, tba_finalize, tba_open,
    tba_prepare, tba_result_free, tba_step, TBA_DONE, TBA_ERROR, TBA_OK, TBA_ROW,
    TBA_TYPE_DOUBLE, TBA_TYPE_INT64, TBA_TYPE_TEXT,
};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::Value;
use std::ffi::CString;

// ─── Helpers ─────────────────────────────────────────────────────────────────

fn test_db() -> Database {
    let path = std::env::temp_dir().join(format!(
        "tba_p7_{}.tba",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_file(&path);
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .open(&path)
        .unwrap();
    file.set_len(2048 * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, 2048);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, 4096 * 256))
}

fn tmp_db_path() -> CString {
    let p = std::env::temp_dir().join(format!(
        "tba_ffi7_{}.tba",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    CString::new(p.to_str().unwrap()).unwrap()
}

fn exec_ok(db: &mut Database, sql: &str) {
    db.execute_sql(sql).unwrap();
}

fn query_rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute_sql(sql).unwrap() {
        ExecResult::Query(qr) => qr.rows,
        _ => panic!("expected query"),
    }
}

// ─── C ABI tests ─────────────────────────────────────────────────────────────

#[test]
fn test_ffi_open_close() {
    let path = tmp_db_path();
    let db = tba_open(path.as_ptr());
    assert!(!db.is_null());
    tba_close(db);
}

#[test]
fn test_ffi_exec_ddl_dml() {
    let path = tmp_db_path();
    let db = tba_open(path.as_ptr());

    let create = CString::new("CREATE TABLE ffi_t (id BIGINT, val DOUBLE)").unwrap();
    assert_eq!(tba_exec(db, create.as_ptr()), TBA_OK);

    let ins = CString::new("INSERT INTO ffi_t (id, val) VALUES (1, 3.14)").unwrap();
    assert_eq!(tba_exec(db, ins.as_ptr()), TBA_OK);

    tba_close(db);
}

#[test]
fn test_ffi_step_and_column_access() {
    let path = tmp_db_path();
    let db = tba_open(path.as_ptr());

    tba_exec(db, CString::new("CREATE TABLE t (id BIGINT, name VARCHAR, score DOUBLE)").unwrap().as_ptr());
    tba_exec(db, CString::new("INSERT INTO t (id, name, score) VALUES (42, 'alice', 9.5)").unwrap().as_ptr());

    let sql = CString::new("SELECT id, name, score FROM t").unwrap();
    let stmt = tba_prepare(db, sql.as_ptr());
    assert!(!stmt.is_null());

    let res = tba_execute(db, stmt);
    assert!(!res.is_null());

    assert_eq!(tba_column_count(res), 3);
    assert_eq!(tba_step(res), TBA_ROW);

    assert_eq!(tba_column_type(res, 0), TBA_TYPE_INT64);
    assert_eq!(tba_column_int64(res, 0), 42);

    assert_eq!(tba_column_type(res, 1), TBA_TYPE_TEXT);
    let text = unsafe { std::ffi::CStr::from_ptr(tba_column_text(res, 1)) };
    assert_eq!(text.to_str().unwrap(), "alice");

    assert_eq!(tba_column_type(res, 2), TBA_TYPE_DOUBLE);
    let score = tba_column_double(res, 2);
    assert!((score - 9.5).abs() < 1e-9);

    assert_eq!(tba_step(res), TBA_DONE);

    tba_result_free(res);
    tba_finalize(stmt);
    tba_close(db);
}

#[test]
fn test_ffi_multiple_rows() {
    let path = tmp_db_path();
    let db = tba_open(path.as_ptr());

    tba_exec(db, CString::new("CREATE TABLE nums (n BIGINT)").unwrap().as_ptr());
    for i in 1i64..=5 {
        tba_exec(db, CString::new(format!("INSERT INTO nums (n) VALUES ({})", i)).unwrap().as_ptr());
    }

    let sql = CString::new("SELECT n FROM nums ORDER BY n").unwrap();
    let stmt = tba_prepare(db, sql.as_ptr());
    let res = tba_execute(db, stmt);

    let mut values = vec![];
    while tba_step(res) == TBA_ROW {
        values.push(tba_column_int64(res, 0));
    }
    assert_eq!(values, vec![1, 2, 3, 4, 5]);

    tba_result_free(res);
    tba_finalize(stmt);
    tba_close(db);
}

#[test]
fn test_ffi_error_propagation() {
    let path = tmp_db_path();
    let db = tba_open(path.as_ptr());

    let bad = CString::new("SELECT * FROM no_such_table").unwrap();
    let stmt = tba_prepare(db, bad.as_ptr());
    assert!(!stmt.is_null());
    let res = tba_execute(db, stmt);
    assert!(res.is_null()); // should fail

    let errmsg = tba_errmsg_helper(db);
    assert!(!errmsg.is_empty());

    tba_finalize(stmt);
    tba_close(db);
}

fn tba_errmsg_helper(db: *const lsm::ffi::TbaDb) -> String {
    let ptr = lsm::ffi::tba_errmsg(db);
    if ptr.is_null() {
        return String::new();
    }
    unsafe { std::ffi::CStr::from_ptr(ptr) }
        .to_str()
        .unwrap_or("")
        .to_string()
}

#[test]
fn test_ffi_null_safety() {
    use std::ptr;
    assert_eq!(tba_exec(ptr::null_mut(), ptr::null()), TBA_ERROR);
    assert_eq!(tba_step(ptr::null_mut()), TBA_DONE);
    assert_eq!(tba_column_count(ptr::null()), 0);
    assert_eq!(tba_column_int64(ptr::null(), 0), 0);
    assert_eq!(tba_column_double(ptr::null(), 0), 0.0);
    assert!(tba_column_text(ptr::null(), 0).is_null());
    assert_eq!(tba_column_is_null(ptr::null(), 0), 0);
    assert!(lsm::ffi::tba_errmsg(ptr::null()).is_null());
}

#[test]
fn test_ffi_aggregate() {
    let path = tmp_db_path();
    let db = tba_open(path.as_ptr());

    tba_exec(db, CString::new("CREATE TABLE data (x BIGINT)").unwrap().as_ptr());
    for i in 1i64..=10 {
        tba_exec(db, CString::new(format!("INSERT INTO data (x) VALUES ({})", i)).unwrap().as_ptr());
    }

    let sql = CString::new("SELECT COUNT(*), SUM(x) FROM data").unwrap();
    let stmt = tba_prepare(db, sql.as_ptr());
    let res = tba_execute(db, stmt);

    assert_eq!(tba_step(res), TBA_ROW);
    assert_eq!(tba_column_int64(res, 0), 10);
    assert!((tba_column_double(res, 1) - 55.0).abs() < 1e-9);
    assert_eq!(tba_step(res), TBA_DONE);

    tba_result_free(res);
    tba_finalize(stmt);
    tba_close(db);
}

// ─── Query log tests ──────────────────────────────────────────────────────────

#[test]
fn test_query_log_records_queries() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (id) VALUES (1)");
    exec_ok(&mut db, "SELECT * FROM t");

    let log = db.recent_queries();
    assert!(log.len() >= 3);
    assert!(log.iter().any(|e| e.sql.contains("CREATE TABLE")));
    assert!(log.iter().any(|e| e.sql.contains("SELECT")));
}

#[test]
fn test_query_log_records_errors() {
    let mut db = test_db();
    let _ = db.execute_sql("SELECT * FROM nonexistent");
    let log = db.recent_queries();
    let failed = log.iter().filter(|e| e.error.is_some()).count();
    assert!(failed >= 1);
}

#[test]
fn test_query_log_records_elapsed() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    exec_ok(&mut db, "SELECT * FROM t");
    let log = db.recent_queries();
    for entry in log {
        assert!(entry.elapsed_ms >= 0.0);
    }
}

// ─── sys.* virtual table tests ────────────────────────────────────────────────

#[test]
fn test_sys_tables_empty() {
    let mut db = test_db();
    let rows = query_rows(&mut db, "SELECT name FROM sys.tables");
    assert!(rows.is_empty());
}

#[test]
fn test_sys_tables_after_create() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE events (id BIGINT)");
    exec_ok(&mut db, "CREATE TABLE users (id BIGINT, name VARCHAR)");

    let rows = query_rows(&mut db, "SELECT name FROM sys.tables ORDER BY name");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], Value::String("events".into()));
    assert_eq!(rows[1][0], Value::String("users".into()));
}

#[test]
fn test_sys_queries() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (id) VALUES (99)");
    exec_ok(&mut db, "SELECT * FROM t");

    let rows = query_rows(&mut db, "SELECT sql, elapsed_ms FROM sys.queries");
    assert!(!rows.is_empty());
    // All elapsed_ms should be non-negative floats
    for row in &rows {
        if let Value::Float(ms) = row[1] {
            assert!(ms >= 0.0);
        }
    }
}

// ─── list_tables / table_stats / show_schema ─────────────────────────────────

#[test]
fn test_list_tables() {
    let mut db = test_db();
    assert!(db.list_tables().is_empty());
    exec_ok(&mut db, "CREATE TABLE alpha (x BIGINT)");
    exec_ok(&mut db, "CREATE TABLE beta (y VARCHAR)");
    let tables = db.list_tables();
    assert_eq!(tables, vec!["alpha", "beta"]);
}

#[test]
fn test_table_stats_after_insert() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    assert_eq!(db.table_stats("t").unwrap().row_count, 0);
    for i in 0..5 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let stats = db.table_stats("t").unwrap();
    assert_eq!(stats.row_count, 5);
    assert!(stats.row_group_count >= 1);
}

#[test]
fn test_table_stats_after_delete() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 0..4 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    exec_ok(&mut db, "DELETE FROM t WHERE id = 0");
    exec_ok(&mut db, "DELETE FROM t WHERE id = 2");
    let stats = db.table_stats("t").unwrap();
    assert_eq!(stats.row_count, 2);
}

#[test]
fn test_show_schema() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE products (id BIGINT, name VARCHAR, price DOUBLE)");
    let ddl = db.show_schema("products").unwrap();
    assert!(ddl.contains("CREATE TABLE products"));
    assert!(ddl.contains("id"));
    assert!(ddl.contains("BIGINT"));
    assert!(ddl.contains("name"));
    assert!(ddl.contains("price"));
}

#[test]
fn test_show_schema_nonexistent() {
    let db = test_db();
    assert!(db.show_schema("no_table").is_none());
}
