use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::Value;

fn test_db() -> Database {
    let path = std::env::temp_dir().join(format!(
        "tba_p5_{}.tba",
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
        .truncate(true)
        .open(&path)
        .unwrap();
    let page_size = 4096u32;
    let page_count = 2048u64;
    file.set_len(page_count * page_size as u64).unwrap();
    let mut alloc = PageAllocator::new(file, page_size, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let bm = BufferManager::new(alloc, 4096 * 256);
    Database::new(bm)
}

fn query_rows(db: &mut Database, sql: &str) -> Vec<Vec<Value>> {
    match db.execute_sql(sql).unwrap() {
        ExecResult::Query(qr) => qr.rows,
        other => panic!("expected query result, got {:?}", match other {
            ExecResult::Ok => "Ok",
            ExecResult::RowsAffected(_) => "RowsAffected",
            _ => "unknown",
        }),
    }
}

fn exec_ok(db: &mut Database, sql: &str) {
    db.execute_sql(sql).unwrap();
}

fn affected_rows(db: &mut Database, sql: &str) -> u64 {
    match db.execute_sql(sql).unwrap() {
        ExecResult::RowsAffected(n) => n,
        _ => panic!("expected rows affected"),
    }
}

// ==================== DDL Tests ====================

#[test]
fn test_create_table_basic() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE users (id BIGINT NOT NULL, name VARCHAR, age BIGINT)");
    let table = db.catalog().get_table("users").unwrap();
    assert_eq!(table.columns.len(), 3);
    assert_eq!(table.columns[0].name, "id");
    assert!(!table.columns[0].nullable);
    assert!(table.columns[1].nullable);
}

#[test]
fn test_create_multiple_tables() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE users (id BIGINT, name VARCHAR)");
    exec_ok(&mut db, "CREATE TABLE orders (id BIGINT, user_id BIGINT, amount DOUBLE)");
    assert!(db.catalog().get_table("users").is_some());
    assert!(db.catalog().get_table("orders").is_some());
}

#[test]
fn test_create_table_duplicate_error() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    assert!(db.execute_sql("CREATE TABLE t (y VARCHAR)").is_err());
}

#[test]
fn test_drop_table() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE temp (x BIGINT)");
    exec_ok(&mut db, "DROP TABLE temp");
    assert!(db.catalog().get_table("temp").is_none());
}

#[test]
fn test_drop_nonexistent_table_error() {
    let mut db = test_db();
    assert!(db.execute_sql("DROP TABLE nope").is_err());
}

// ==================== INSERT Tests ====================

#[test]
fn test_insert_single_row() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");
    let n = affected_rows(&mut db, "INSERT INTO t (id, name) VALUES (1, 'alice')");
    assert_eq!(n, 1);
    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(1));
    assert_eq!(rows[0][1], Value::String("alice".into()));
}

#[test]
fn test_insert_multiple_statements() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (1, 10.5)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (2, 20.5)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (3, 30.5)");

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 3);
}

#[test]
fn test_insert_into_nonexistent_table_error() {
    let mut db = test_db();
    assert!(db.execute_sql("INSERT INTO nope (x) VALUES (1)").is_err());
}

#[test]
fn test_insert_preserves_types() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (i BIGINT, f DOUBLE, s VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (i, f, s) VALUES (42, 3.14, 'hello')");

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows[0][0], Value::Int(42));
    if let Value::Float(f) = rows[0][1] {
        assert!((f - 3.14).abs() < 0.001);
    } else {
        panic!("expected float");
    }
    assert_eq!(rows[0][2], Value::String("hello".into()));
}

// ==================== SELECT Tests ====================

#[test]
fn test_select_star() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (a BIGINT, b VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (a, b) VALUES (1, 'x')");
    exec_ok(&mut db, "INSERT INTO t (a, b) VALUES (2, 'y')");

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 2);
}

#[test]
fn test_select_specific_columns() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (a BIGINT, b VARCHAR, c DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (a, b, c) VALUES (1, 'hello', 9.9)");

    match db.execute_sql("SELECT b, c FROM t").unwrap() {
        ExecResult::Query(qr) => {
            assert_eq!(qr.columns, vec!["b", "c"]);
            assert_eq!(qr.rows[0][0], Value::String("hello".into()));
        }
        _ => panic!("expected query"),
    }
}

#[test]
fn test_select_with_where() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (1, 'alice')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (2, 'bob')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (3, 'carol')");

    let rows = query_rows(&mut db, "SELECT name FROM t WHERE id = 2");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::String("bob".into()));
}

#[test]
fn test_select_with_order_by() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (3, 'carol')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (1, 'alice')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (2, 'bob')");

    let rows = query_rows(&mut db, "SELECT name FROM t ORDER BY id");
    assert_eq!(rows[0][0], Value::String("alice".into()));
    assert_eq!(rows[1][0], Value::String("bob".into()));
    assert_eq!(rows[2][0], Value::String("carol".into()));
}

#[test]
fn test_select_with_limit() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    for i in 1..=10 {
        exec_ok(&mut db, &format!("INSERT INTO t (x) VALUES ({})", i));
    }

    let rows = query_rows(&mut db, "SELECT * FROM t LIMIT 3");
    assert_eq!(rows.len(), 3);
}

#[test]
fn test_select_empty_table() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 0);
}

#[test]
fn test_select_nonexistent_table_error() {
    let mut db = test_db();
    assert!(db.execute_sql("SELECT * FROM nope").is_err());
}

// ==================== Aggregate Tests ====================

#[test]
fn test_count_star() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (2)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (3)");

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(3));
}

#[test]
fn test_sum_and_avg() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (amount DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (amount) VALUES (10.0)");
    exec_ok(&mut db, "INSERT INTO t (amount) VALUES (20.0)");
    exec_ok(&mut db, "INSERT INTO t (amount) VALUES (30.0)");

    let rows = query_rows(&mut db, "SELECT SUM(amount) FROM t");
    if let Value::Float(s) = rows[0][0] {
        assert!((s - 60.0).abs() < 0.01);
    } else {
        panic!("expected float for SUM");
    }

    let rows = query_rows(&mut db, "SELECT AVG(amount) FROM t");
    if let Value::Float(a) = rows[0][0] {
        assert!((a - 20.0).abs() < 0.01);
    } else {
        panic!("expected float for AVG");
    }
}

#[test]
fn test_min_max() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (5)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (2)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (8)");

    let rows = query_rows(&mut db, "SELECT MIN(x), MAX(x) FROM t");
    assert_eq!(rows[0][0], Value::Int(2));
    assert_eq!(rows[0][1], Value::Int(8));
}

#[test]
fn test_group_by() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE sales (category VARCHAR, amount DOUBLE)");
    exec_ok(&mut db, "INSERT INTO sales (category, amount) VALUES ('a', 10.0)");
    exec_ok(&mut db, "INSERT INTO sales (category, amount) VALUES ('b', 20.0)");
    exec_ok(&mut db, "INSERT INTO sales (category, amount) VALUES ('a', 30.0)");
    exec_ok(&mut db, "INSERT INTO sales (category, amount) VALUES ('b', 40.0)");

    let rows = query_rows(&mut db, "SELECT category, SUM(amount) FROM sales GROUP BY category");
    assert_eq!(rows.len(), 2);
    for row in &rows {
        match &row[0] {
            Value::String(s) if s == "a" => {
                if let Value::Float(sum) = row[1] {
                    assert!((sum - 40.0).abs() < 0.01);
                }
            }
            Value::String(s) if s == "b" => {
                if let Value::Float(sum) = row[1] {
                    assert!((sum - 60.0).abs() < 0.01);
                }
            }
            _ => panic!("unexpected category"),
        }
    }
}

// ==================== DELETE Tests ====================

#[test]
fn test_delete_with_filter() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (1, 'alice')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (2, 'bob')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (3, 'carol')");

    let n = affected_rows(&mut db, "DELETE FROM t WHERE id = 2");
    assert_eq!(n, 1);

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 2);
    let ids: Vec<&Value> = rows.iter().map(|r| &r[0]).collect();
    assert!(ids.contains(&&Value::Int(1)));
    assert!(ids.contains(&&Value::Int(3)));
}

#[test]
fn test_delete_all_rows() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (2)");

    let n = affected_rows(&mut db, "DELETE FROM t");
    assert_eq!(n, 2);

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(0));
}

#[test]
fn test_delete_no_match() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");

    let n = affected_rows(&mut db, "DELETE FROM t WHERE x = 999");
    assert_eq!(n, 0);

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(1));
}

#[test]
fn test_delete_from_empty_table() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    let n = affected_rows(&mut db, "DELETE FROM t");
    assert_eq!(n, 0);
}

#[test]
fn test_delete_multiple_rows() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, category VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (id, category) VALUES (1, 'a')");
    exec_ok(&mut db, "INSERT INTO t (id, category) VALUES (2, 'b')");
    exec_ok(&mut db, "INSERT INTO t (id, category) VALUES (3, 'a')");
    exec_ok(&mut db, "INSERT INTO t (id, category) VALUES (4, 'b')");

    let n = affected_rows(&mut db, "DELETE FROM t WHERE category = 'b'");
    assert_eq!(n, 2);

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 2);
}

// ==================== UPDATE Tests ====================

#[test]
fn test_update_single_column() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR, age BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (id, name, age) VALUES (1, 'alice', 30)");
    exec_ok(&mut db, "INSERT INTO t (id, name, age) VALUES (2, 'bob', 25)");

    let n = affected_rows(&mut db, "UPDATE t SET age = 31 WHERE name = 'alice'");
    assert_eq!(n, 1);

    let rows = query_rows(&mut db, "SELECT age FROM t WHERE name = 'alice'");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(31));

    // Verify other row unchanged
    let rows = query_rows(&mut db, "SELECT age FROM t WHERE name = 'bob'");
    assert_eq!(rows[0][0], Value::Int(25));
}

#[test]
fn test_update_all_rows() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (2)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (3)");

    let n = affected_rows(&mut db, "UPDATE t SET x = 0");
    assert_eq!(n, 3);

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert!(rows.iter().all(|r| r[0] == Value::Int(0)));
}

#[test]
fn test_update_no_match() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");

    let n = affected_rows(&mut db, "UPDATE t SET x = 99 WHERE x = 42");
    assert_eq!(n, 0);

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows[0][0], Value::Int(1));
}

#[test]
fn test_update_with_expression() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, amount DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (id, amount) VALUES (1, 100.0)");
    exec_ok(&mut db, "INSERT INTO t (id, amount) VALUES (2, 200.0)");

    affected_rows(&mut db, "UPDATE t SET amount = amount * 2 WHERE id = 1");

    let rows = query_rows(&mut db, "SELECT amount FROM t WHERE id = 1");
    if let Value::Float(v) = rows[0][0] {
        assert!((v - 200.0).abs() < 0.01);
    } else {
        panic!("expected float");
    }

    // Other row unchanged
    let rows = query_rows(&mut db, "SELECT amount FROM t WHERE id = 2");
    if let Value::Float(v) = rows[0][0] {
        assert!((v - 200.0).abs() < 0.01);
    }
}

// ==================== Combined Operation Tests ====================

#[test]
fn test_insert_delete_insert() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (1, 'first')");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (2, 'second')");

    affected_rows(&mut db, "DELETE FROM t WHERE id = 1");

    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (3, 'third')");

    let rows = query_rows(&mut db, "SELECT * FROM t ORDER BY id");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], Value::Int(2));
    assert_eq!(rows[1][0], Value::Int(3));
}

#[test]
fn test_aggregate_after_delete() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (amount DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (amount) VALUES (100.0)");
    exec_ok(&mut db, "INSERT INTO t (amount) VALUES (200.0)");
    exec_ok(&mut db, "INSERT INTO t (amount) VALUES (300.0)");

    affected_rows(&mut db, "DELETE FROM t WHERE amount = 200.0");

    let rows = query_rows(&mut db, "SELECT SUM(amount) FROM t");
    if let Value::Float(s) = rows[0][0] {
        assert!((s - 400.0).abs() < 0.01);
    } else {
        panic!("expected float");
    }

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(2));
}

#[test]
fn test_aggregate_after_update() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (1, 10.0)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (2, 20.0)");
    exec_ok(&mut db, "INSERT INTO t (id, val) VALUES (3, 30.0)");

    affected_rows(&mut db, "UPDATE t SET val = 50.0 WHERE id = 2");

    let rows = query_rows(&mut db, "SELECT SUM(val) FROM t");
    if let Value::Float(s) = rows[0][0] {
        assert!((s - 90.0).abs() < 0.01);
    } else {
        panic!("expected float");
    }
}

#[test]
fn test_multiple_deletes_on_same_row_group() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, name VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (1, 'a')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (2, 'b')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (3, 'c')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (4, 'd')");
    exec_ok(&mut db, "INSERT INTO t (id, name) VALUES (5, 'e')");

    affected_rows(&mut db, "DELETE FROM t WHERE id = 1");
    affected_rows(&mut db, "DELETE FROM t WHERE id = 3");
    affected_rows(&mut db, "DELETE FROM t WHERE id = 5");

    let rows = query_rows(&mut db, "SELECT * FROM t ORDER BY id");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], Value::Int(2));
    assert_eq!(rows[1][0], Value::Int(4));
}

#[test]
fn test_create_insert_select_across_tables() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE users (id BIGINT, name VARCHAR)");
    exec_ok(&mut db, "CREATE TABLE orders (id BIGINT, user_id BIGINT, amount DOUBLE)");

    exec_ok(&mut db, "INSERT INTO users (id, name) VALUES (1, 'alice')");
    exec_ok(&mut db, "INSERT INTO users (id, name) VALUES (2, 'bob')");

    exec_ok(&mut db, "INSERT INTO orders (id, user_id, amount) VALUES (1, 1, 100.0)");
    exec_ok(&mut db, "INSERT INTO orders (id, user_id, amount) VALUES (2, 2, 200.0)");
    exec_ok(&mut db, "INSERT INTO orders (id, user_id, amount) VALUES (3, 1, 150.0)");

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM users");
    assert_eq!(rows[0][0], Value::Int(2));

    let rows = query_rows(&mut db, "SELECT SUM(amount) FROM orders");
    if let Value::Float(s) = rows[0][0] {
        assert!((s - 450.0).abs() < 0.01);
    }
}

#[test]
fn test_drop_and_recreate_table() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");
    exec_ok(&mut db, "DROP TABLE t");

    exec_ok(&mut db, "CREATE TABLE t (x BIGINT, y VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (x, y) VALUES (42, 'new')");

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Int(42));
    assert_eq!(rows[0][1], Value::String("new".into()));
}

// ==================== Edge Cases ====================

#[test]
fn test_insert_negative_values() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT, y DOUBLE)");
    exec_ok(&mut db, "INSERT INTO t (x, y) VALUES (-42, -3.14)");

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows[0][0], Value::Int(-42));
    if let Value::Float(v) = rows[0][1] {
        assert!((v - (-3.14)).abs() < 0.001);
    }
}

#[test]
fn test_insert_empty_string() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (s VARCHAR)");
    exec_ok(&mut db, "INSERT INTO t (s) VALUES ('')");

    let rows = query_rows(&mut db, "SELECT * FROM t");
    assert_eq!(rows[0][0], Value::String(String::new()));
}

#[test]
fn test_where_with_and_or() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, age BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (id, age) VALUES (1, 20)");
    exec_ok(&mut db, "INSERT INTO t (id, age) VALUES (2, 30)");
    exec_ok(&mut db, "INSERT INTO t (id, age) VALUES (3, 40)");
    exec_ok(&mut db, "INSERT INTO t (id, age) VALUES (4, 25)");

    let rows = query_rows(&mut db, "SELECT id FROM t WHERE age >= 25 AND age <= 35");
    assert_eq!(rows.len(), 2); // id=2 (30), id=4 (25)

    let rows = query_rows(&mut db, "SELECT id FROM t WHERE age < 25 OR age > 35");
    assert_eq!(rows.len(), 2); // id=1 (20), id=3 (40)
}

#[test]
fn test_count_after_all_deleted() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (x BIGINT)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (1)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (2)");
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (3)");

    affected_rows(&mut db, "DELETE FROM t");

    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(0));

    // Insert after deleting all
    exec_ok(&mut db, "INSERT INTO t (x) VALUES (10)");
    let rows = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    assert_eq!(rows[0][0], Value::Int(1));
}
