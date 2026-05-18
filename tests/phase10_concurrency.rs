use lsm::concurrency::lock::{DatabaseLock, LockMode};
use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::Value;
use std::path::PathBuf;

fn tmp_db_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "tba_p10_{}.tba",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn open_db(path: &PathBuf) -> Database {
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options()
        .read(true).write(true).create(true)
        .open(path).unwrap();
    file.set_len(2048 * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, 2048);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, 4096 * 256))
}

fn exec_ok(db: &mut Database, sql: &str) {
    db.execute_sql(sql).unwrap_or_else(|e| panic!("SQL failed: {:?}\nSQL: {}", e, sql));
}

fn query_rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute_sql(sql).unwrap() {
        ExecResult::Query(qr) => qr.rows,
        _ => panic!("expected query result"),
    }
}

fn affected_rows(db: &mut Database, sql: &str) -> u64 {
    match db.execute_sql(sql).unwrap() {
        ExecResult::RowsAffected(n) => n,
        _ => 0,
    }
}

// ─── Advisory file locking ────────────────────────────────────────────────────

#[test]
fn test_exclusive_lock_prevents_second_open() {
    let path = tmp_db_path();
    let db_path = path.with_extension("tba");

    let lock1 = DatabaseLock::acquire(&db_path, LockMode::Exclusive);
    assert!(lock1.is_ok(), "first exclusive lock should succeed");

    let lock2 = DatabaseLock::acquire(&db_path, LockMode::Exclusive);
    assert!(lock2.is_err(), "second exclusive lock should fail");
}

#[test]
fn test_lock_released_on_drop() {
    let path = tmp_db_path();
    let db_path = path.with_extension("tba");

    {
        let _lock = DatabaseLock::acquire(&db_path, LockMode::Exclusive).unwrap();
        assert!(DatabaseLock::is_locked(&db_path));
    }
    assert!(!DatabaseLock::is_locked(&db_path));
}

#[test]
fn test_shared_locks_coexist() {
    let path = tmp_db_path();
    let db_path = path.with_extension("tba");

    let _l1 = DatabaseLock::acquire(&db_path, LockMode::Shared).unwrap();
    let _l2 = DatabaseLock::acquire(&db_path, LockMode::Shared).unwrap();
    assert!(DatabaseLock::is_locked(&db_path));
}

#[test]
fn test_is_locked_false_when_no_lock() {
    let path = tmp_db_path().with_extension("tba");
    assert!(!DatabaseLock::is_locked(&path));
}

// ─── VACUUM ───────────────────────────────────────────────────────────────────

#[test]
fn test_vacuum_reclaims_deleted_rows() {
    let path = tmp_db_path();
    let mut db = open_db(&path);

    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val VARCHAR)");
    for i in 1..=10i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id, val) VALUES ({}, 'v{}')", i, i));
    }
    // Delete 5 rows
    exec_ok(&mut db, "DELETE FROM t WHERE id <= 5");
    assert_eq!(query_rows(&mut db, "SELECT COUNT(*) FROM t")[0][0], Value::Int(5));

    // Vacuum should return 5 reclaimed rows
    let reclaimed = affected_rows(&mut db, "VACUUM t");
    assert_eq!(reclaimed, 5);

    // Data should still be correct after vacuum
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(5));
}

#[test]
fn test_vacuum_all_tables() {
    let path = tmp_db_path();
    let mut db = open_db(&path);

    exec_ok(&mut db, "CREATE TABLE a (x BIGINT)");
    exec_ok(&mut db, "CREATE TABLE b (y BIGINT)");
    for i in 1..=5i64 {
        exec_ok(&mut db, &format!("INSERT INTO a (x) VALUES ({})", i));
        exec_ok(&mut db, &format!("INSERT INTO b (y) VALUES ({})", i));
    }
    exec_ok(&mut db, "DELETE FROM a WHERE x = 1");
    exec_ok(&mut db, "DELETE FROM b WHERE y = 1");
    exec_ok(&mut db, "DELETE FROM b WHERE y = 2");

    let total = affected_rows(&mut db, "VACUUM");
    assert_eq!(total, 3);
}

#[test]
fn test_vacuum_no_op_when_no_deletions() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 1..=5i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let reclaimed = affected_rows(&mut db, "VACUUM t");
    assert_eq!(reclaimed, 0);
}

#[test]
fn test_vacuum_preserves_all_live_rows() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");
    for i in 1..=20i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id, name) VALUES ({}, 'n{}')", i, i));
    }
    // Delete every other row
    for i in [1i64, 3, 5, 7, 9, 11, 13, 15, 17, 19] {
        exec_ok(&mut db, &format!("DELETE FROM t WHERE id = {}", i));
    }
    exec_ok(&mut db, "VACUUM t");
    let count = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(count[0][0], Value::Int(10));
}

// ─── EXPLAIN ──────────────────────────────────────────────────────────────────

#[test]
fn test_explain_select() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");

    let rows = query_rows(&mut db, "EXPLAIN SELECT * FROM t WHERE id > 5");
    assert_eq!(rows.len(), 1);
    if let Value::String(plan) = &rows[0][0] {
        assert!(plan.contains("SeqScan") || plan.contains("scan"), "plan should mention scan: {}", plan);
    }
}

#[test]
fn test_explain_aggregate() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, grp BIGINT)");

    let rows = query_rows(&mut db, "EXPLAIN SELECT grp, COUNT(*) FROM t GROUP BY grp");
    assert_eq!(rows.len(), 1);
    if let Value::String(plan) = &rows[0][0] {
        assert!(plan.contains("HashAggregate") || plan.contains("Aggregate"), "missing aggregate in plan: {}", plan);
    }
}

#[test]
fn test_explain_analyze_returns_plan_and_stats() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 1..=5i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }

    let rows = query_rows(&mut db, "EXPLAIN ANALYZE SELECT COUNT(*) FROM t");
    assert_eq!(rows.len(), 1);
    if let Value::String(plan) = &rows[0][0] {
        assert!(plan.contains("execution_time") || plan.contains("ms"), "should include timing: {}", plan);
    }
}

// ─── Transaction API ──────────────────────────────────────────────────────────

#[test]
fn test_begin_commit() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");

    db.begin();
    assert!(db.in_transaction());
    exec_ok(&mut db, "INSERT INTO t (id) VALUES (1)");
    exec_ok(&mut db, "INSERT INTO t (id) VALUES (2)");
    db.commit();
    assert!(!db.in_transaction());

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(2));
}

#[test]
fn test_rollback_reverts_deletes() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 1..=5i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }

    db.begin();
    exec_ok(&mut db, "DELETE FROM t WHERE id <= 3");
    assert_eq!(
        query_rows(&mut db, "SELECT COUNT(*) FROM t")[0][0],
        Value::Int(2)
    );

    let rolled_back = db.rollback();
    assert!(rolled_back);
    assert!(!db.in_transaction());

    // After rollback, all 5 rows should be visible again
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(5));
}

#[test]
fn test_rollback_no_active_transaction() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    // rollback without begin should return false (no-op)
    assert!(!db.rollback());
}

#[test]
fn test_nested_begin_replaces_snapshot() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 1..=4i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }

    db.begin();
    exec_ok(&mut db, "DELETE FROM t WHERE id = 1"); // delete 1 row

    // Second begin takes a new snapshot (with id=1 already deleted)
    db.begin();
    exec_ok(&mut db, "DELETE FROM t WHERE id = 2"); // delete another

    // Rollback to the second begin's snapshot (id=2 deletion reverted)
    db.rollback();
    let count = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    // id=1 still deleted (from before second begin), id=2 restored
    assert_eq!(count[0][0], Value::Int(3));
}

#[test]
fn test_transaction_isolation_inserts_visible_before_commit() {
    // In our single-connection model, inserts are immediately visible
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");

    db.begin();
    exec_ok(&mut db, "INSERT INTO t (id) VALUES (42)");
    // Within the same connection, the insert is visible
    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 1);
    db.commit();
}

// ─── Production hardening: large dataset stress ───────────────────────────────

fn open_large_db(path: &PathBuf) -> Database {
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options()
        .read(true).write(true).create(true)
        .open(path).unwrap();
    let page_count = 16384u64; // 64 MB
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, 4096 * 1024)) // 4 MB buffer pool
}

#[test]
fn test_large_insert_and_count() {
    let path = tmp_db_path();
    let mut db = open_large_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val DOUBLE)");

    for i in 0..200i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id, val) VALUES ({}, {}.0)", i, i));
    }

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(200));
}

#[test]
fn test_many_deletes_then_vacuum() {
    let path = tmp_db_path();
    let mut db = open_large_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 1..=100i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    // Delete 90% of rows
    exec_ok(&mut db, "DELETE FROM t WHERE id <= 90");
    assert_eq!(query_rows(&mut db, "SELECT COUNT(*) FROM t")[0][0], Value::Int(10));

    let reclaimed = affected_rows(&mut db, "VACUUM t");
    assert_eq!(reclaimed, 90);
    assert_eq!(query_rows(&mut db, "SELECT COUNT(*) FROM t")[0][0], Value::Int(10));
}

#[test]
fn test_update_after_vacuum() {
    let path = tmp_db_path();
    let mut db = open_db(&path);
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, v BIGINT)");
    for i in 1..=10i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id, v) VALUES ({}, {})", i, i * 10));
    }
    exec_ok(&mut db, "DELETE FROM t WHERE id <= 5");
    exec_ok(&mut db, "VACUUM t");
    exec_ok(&mut db, "UPDATE t SET v = 999 WHERE id = 10");

    let rows = query_rows(&mut db, "SELECT v FROM t WHERE id = 10");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(999));
}
