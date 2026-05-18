use std::collections::HashMap;
use std::sync::Arc;

use lsm::catalog::{CatalogSnapshot, TableMeta};
use lsm::query::binder::Binder;
use lsm::query::sql_parser::SqlParser;
use lsm::query::sql_planner::{execute_bound_plan, QueryResult};
use lsm::types::{ColumnDef, DataType, Value};

fn test_catalog() -> CatalogSnapshot {
    let mut tables = HashMap::new();

    tables.insert("sales".to_string(), TableMeta {
        id: 1,
        name: "sales".to_string(),
        columns: vec![
            ColumnDef::new("customer", DataType::Varchar),
            ColumnDef::new("category", DataType::Varchar),
            ColumnDef::new("amount", DataType::Float64),
        ],
        row_groups: vec![],
        total_rows: 8,
        created_at: 0,
        updated_at: 0,
        sort_key: None,
        next_row_group_id: 1,
    });

    tables.insert("users".to_string(), TableMeta {
        id: 2,
        name: "users".to_string(),
        columns: vec![
            ColumnDef::new("id", DataType::Int64).not_null(),
            ColumnDef::new("name", DataType::Varchar),
            ColumnDef::new("age", DataType::Int64),
        ],
        row_groups: vec![],
        total_rows: 5,
        created_at: 0,
        updated_at: 0,
        sort_key: None,
        next_row_group_id: 1,
    });

    CatalogSnapshot {
        tables: Arc::new(tables),
        snapshot_txn: 1,
    }
}

fn sales_data() -> (Vec<Vec<Value>>, Vec<(String, DataType)>) {
    let rows = vec![
        vec![Value::String("alice".into()), Value::String("electronics".into()), Value::Float(299.99)],
        vec![Value::String("bob".into()),   Value::String("books".into()),       Value::Float(19.99)],
        vec![Value::String("alice".into()), Value::String("books".into()),       Value::Float(34.99)],
        vec![Value::String("carol".into()), Value::String("electronics".into()), Value::Float(599.99)],
        vec![Value::String("bob".into()),   Value::String("electronics".into()), Value::Float(149.99)],
        vec![Value::String("alice".into()), Value::String("clothing".into()),    Value::Float(79.99)],
        vec![Value::String("carol".into()), Value::String("books".into()),       Value::Float(12.99)],
        vec![Value::String("bob".into()),   Value::String("clothing".into()),    Value::Float(49.99)],
    ];
    let schema = vec![
        ("customer".into(), DataType::Varchar),
        ("category".into(), DataType::Varchar),
        ("amount".into(), DataType::Float64),
    ];
    (rows, schema)
}

fn users_data() -> (Vec<Vec<Value>>, Vec<(String, DataType)>) {
    let rows = vec![
        vec![Value::Int(1), Value::String("alice".into()), Value::Int(30)],
        vec![Value::Int(2), Value::String("bob".into()),   Value::Int(25)],
        vec![Value::Int(3), Value::String("carol".into()), Value::Int(35)],
        vec![Value::Int(4), Value::String("dave".into()),  Value::Int(28)],
        vec![Value::Int(5), Value::String("eve".into()),   Value::Int(22)],
    ];
    let schema = vec![
        ("id".into(), DataType::Int64),
        ("name".into(), DataType::Varchar),
        ("age".into(), DataType::Int64),
    ];
    (rows, schema)
}

fn table_lookup(name: &str) -> Option<(Vec<Vec<Value>>, Vec<(String, DataType)>)> {
    match name {
        "sales" => Some(sales_data()),
        "users" => Some(users_data()),
        _ => None,
    }
}

fn run_sql(sql: &str) -> QueryResult {
    let catalog = test_catalog();
    let mut parser = SqlParser::new(sql).unwrap();
    let stmt = parser.parse().unwrap();
    let binder = Binder::new(catalog);
    let bound = binder.bind(stmt).unwrap();
    execute_bound_plan(bound.plan, &table_lookup).unwrap()
}

// Basic SELECT tests

#[test]
fn test_select_star() {
    let result = run_sql("SELECT * FROM users");
    assert_eq!(result.columns, vec!["id", "name", "age"]);
    assert_eq!(result.rows.len(), 5);
    assert_eq!(result.rows[0][0], Value::Int(1));
    assert_eq!(result.rows[0][1], Value::String("alice".into()));
}

#[test]
fn test_select_columns() {
    let result = run_sql("SELECT name, age FROM users");
    assert_eq!(result.columns, vec!["name", "age"]);
    assert_eq!(result.rows.len(), 5);
    assert_eq!(result.rows[0][0], Value::String("alice".into()));
    assert_eq!(result.rows[0][1], Value::Int(30));
}

#[test]
fn test_select_with_alias() {
    let result = run_sql("SELECT name AS customer_name FROM users");
    assert_eq!(result.columns, vec!["customer_name"]);
    assert_eq!(result.rows.len(), 5);
}

// WHERE clause tests

#[test]
fn test_select_where_eq() {
    let result = run_sql("SELECT * FROM users WHERE id = 3");
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][1], Value::String("carol".into()));
}

#[test]
fn test_select_where_gt() {
    let result = run_sql("SELECT name FROM users WHERE age > 28");
    assert_eq!(result.rows.len(), 2); // alice(30), carol(35)
    let names: Vec<&Value> = result.rows.iter().map(|r| &r[0]).collect();
    assert!(names.contains(&&Value::String("alice".into())));
    assert!(names.contains(&&Value::String("carol".into())));
}

#[test]
fn test_select_where_string_eq() {
    let result = run_sql("SELECT * FROM sales WHERE category = 'electronics'");
    assert_eq!(result.rows.len(), 3);
}

#[test]
fn test_select_where_and() {
    let result = run_sql("SELECT name FROM users WHERE age >= 25 AND age <= 30");
    assert_eq!(result.rows.len(), 3); // alice(30), bob(25), dave(28)
}

#[test]
fn test_select_where_or() {
    let result = run_sql("SELECT name FROM users WHERE age = 22 OR age = 35");
    assert_eq!(result.rows.len(), 2); // carol(35), eve(22)
}

// Aggregate tests

#[test]
fn test_count_star() {
    let result = run_sql("SELECT COUNT(*) FROM sales");
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::Int(8));
}

#[test]
fn test_sum() {
    let result = run_sql("SELECT SUM(amount) FROM sales");
    assert_eq!(result.rows.len(), 1);
    if let Value::Float(total) = result.rows[0][0] {
        assert!((total - 1247.92).abs() < 0.01);
    } else {
        panic!("expected float for SUM");
    }
}

#[test]
fn test_avg() {
    let result = run_sql("SELECT AVG(amount) FROM sales");
    assert_eq!(result.rows.len(), 1);
    if let Value::Float(avg) = result.rows[0][0] {
        assert!((avg - 155.99).abs() < 0.01);
    } else {
        panic!("expected float for AVG");
    }
}

#[test]
fn test_min_max() {
    let result = run_sql("SELECT MIN(amount), MAX(amount) FROM sales");
    assert_eq!(result.rows.len(), 1);
    if let Value::Float(min_val) = result.rows[0][0] {
        assert!((min_val - 12.99).abs() < 0.01);
    } else {
        panic!("expected float for MIN");
    }
    if let Value::Float(max_val) = result.rows[0][1] {
        assert!((max_val - 599.99).abs() < 0.01);
    } else {
        panic!("expected float for MAX");
    }
}

// GROUP BY tests

#[test]
fn test_group_by_count() {
    let result = run_sql("SELECT customer, COUNT(*) FROM sales GROUP BY customer");
    assert_eq!(result.rows.len(), 3); // alice, bob, carol
    // Find alice's count
    for row in &result.rows {
        if row[0] == Value::String("alice".into()) {
            assert_eq!(row[1], Value::Int(3));
        }
    }
}

#[test]
fn test_group_by_sum() {
    let result = run_sql("SELECT customer, SUM(amount) AS total FROM sales GROUP BY customer");
    assert_eq!(result.columns.len(), 2);
    assert_eq!(result.rows.len(), 3);
    for row in &result.rows {
        if row[0] == Value::String("carol".into()) {
            if let Value::Float(total) = row[1] {
                assert!((total - 612.98).abs() < 0.01);
            } else {
                panic!("expected float");
            }
        }
    }
}

// ORDER BY tests

#[test]
fn test_order_by_asc() {
    let result = run_sql("SELECT name, age FROM users ORDER BY age");
    assert_eq!(result.rows[0][0], Value::String("eve".into())); // age 22
    assert_eq!(result.rows[4][0], Value::String("carol".into())); // age 35
}

#[test]
fn test_order_by_desc() {
    let result = run_sql("SELECT name, age FROM users ORDER BY age DESC");
    assert_eq!(result.rows[0][0], Value::String("carol".into())); // age 35
    assert_eq!(result.rows[4][0], Value::String("eve".into())); // age 22
}

// LIMIT / OFFSET tests

#[test]
fn test_limit() {
    let result = run_sql("SELECT * FROM users LIMIT 3");
    assert_eq!(result.rows.len(), 3);
}

#[test]
fn test_limit_offset() {
    let result = run_sql("SELECT * FROM users LIMIT 2 OFFSET 2");
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.rows[0][0], Value::Int(3)); // 3rd user (0-indexed row 2)
}

#[test]
fn test_order_by_limit() {
    let result = run_sql("SELECT name, age FROM users ORDER BY age DESC LIMIT 2");
    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.rows[0][0], Value::String("carol".into())); // oldest
    assert_eq!(result.rows[1][0], Value::String("alice".into())); // 2nd oldest
}

// Combined query tests

#[test]
fn test_filter_aggregate() {
    let result = run_sql(
        "SELECT COUNT(*), SUM(amount) FROM sales WHERE category = 'electronics'"
    );
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::Int(3));
    if let Value::Float(total) = result.rows[0][1] {
        assert!((total - 1049.97).abs() < 0.01);
    } else {
        panic!("expected float");
    }
}

#[test]
fn test_filter_group_by() {
    let result = run_sql(
        "SELECT customer, COUNT(*) FROM sales WHERE amount > 50 GROUP BY customer"
    );
    // alice: 299.99, 79.99 → 2; bob: 149.99 → 1; carol: 599.99 → 1
    assert_eq!(result.rows.len(), 3);
}

#[test]
fn test_group_by_order_by_limit() {
    let result = run_sql(
        "SELECT customer, SUM(amount) AS total FROM sales GROUP BY customer ORDER BY total DESC LIMIT 1"
    );
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0][0], Value::String("carol".into()));
}

// Expression tests

#[test]
fn test_arithmetic_expression() {
    let result = run_sql("SELECT amount * 2 AS doubled FROM sales LIMIT 1");
    assert_eq!(result.columns, vec!["doubled"]);
    if let Value::Float(v) = result.rows[0][0] {
        assert!((v - 599.98).abs() < 0.01);
    } else {
        panic!("expected float");
    }
}

#[test]
fn test_empty_result() {
    let result = run_sql("SELECT * FROM users WHERE age > 100");
    assert_eq!(result.rows.len(), 0);
}

// Parser-only tests (parsing features not yet in execution)

#[test]
fn test_parse_insert() {
    let mut parser = SqlParser::new("INSERT INTO users (id, name) VALUES (6, 'frank')").unwrap();
    let stmt = parser.parse().unwrap();
    let catalog = test_catalog();
    let binder = Binder::new(catalog);
    let bound = binder.bind(stmt).unwrap();
    match bound.plan {
        lsm::query::binder::BoundPlan::Insert(ins) => {
            assert_eq!(ins.table, "users");
            assert_eq!(ins.rows.len(), 1);
            assert_eq!(ins.rows[0][0], Value::Int(6));
            assert_eq!(ins.rows[0][1], Value::String("frank".into()));
        }
        _ => panic!("expected insert"),
    }
}

#[test]
fn test_parse_update() {
    let mut parser = SqlParser::new("UPDATE users SET age = 31 WHERE name = 'alice'").unwrap();
    let stmt = parser.parse().unwrap();
    let catalog = test_catalog();
    let binder = Binder::new(catalog);
    let bound = binder.bind(stmt).unwrap();
    match bound.plan {
        lsm::query::binder::BoundPlan::Update(upd) => {
            assert_eq!(upd.table, "users");
            assert_eq!(upd.assignments.len(), 1);
            assert_eq!(upd.assignments[0].0, 2); // age is column 2
            assert!(upd.filter.is_some());
        }
        _ => panic!("expected update"),
    }
}

#[test]
fn test_parse_delete() {
    let mut parser = SqlParser::new("DELETE FROM users WHERE id = 5").unwrap();
    let stmt = parser.parse().unwrap();
    let catalog = test_catalog();
    let binder = Binder::new(catalog);
    let bound = binder.bind(stmt).unwrap();
    match bound.plan {
        lsm::query::binder::BoundPlan::Delete(del) => {
            assert_eq!(del.table, "users");
            assert!(del.filter.is_some());
        }
        _ => panic!("expected delete"),
    }
}

#[test]
fn test_parse_create_table() {
    let mut parser = SqlParser::new(
        "CREATE TABLE events (id BIGINT NOT NULL, ts TIMESTAMP, data VARCHAR)"
    ).unwrap();
    let stmt = parser.parse().unwrap();
    let catalog = test_catalog();
    let binder = Binder::new(catalog);
    let bound = binder.bind(stmt).unwrap();
    match bound.plan {
        lsm::query::binder::BoundPlan::CreateTable(ct) => {
            assert_eq!(ct.name, "events");
            assert_eq!(ct.columns.len(), 3);
            assert!(!ct.columns[0].nullable);
        }
        _ => panic!("expected create table"),
    }
}

#[test]
fn test_unknown_table_error() {
    let mut parser = SqlParser::new("SELECT * FROM nonexistent").unwrap();
    let stmt = parser.parse().unwrap();
    let catalog = test_catalog();
    let binder = Binder::new(catalog);
    let result = binder.bind(stmt);
    assert!(result.is_err());
}

#[test]
fn test_unknown_column_error() {
    let mut parser = SqlParser::new("SELECT nonexistent FROM users").unwrap();
    let stmt = parser.parse().unwrap();
    let catalog = test_catalog();
    let binder = Binder::new(catalog);
    let result = binder.bind(stmt);
    assert!(result.is_err());
}
