use lsm::execution::operators::aggregate::{AggregateExpr, HashAggregateOperator};
use lsm::execution::operators::filter::{FilterOperator, Predicate};
use lsm::execution::operators::limit::LimitOperator;
use lsm::execution::operators::project::{Expression, ProjectOperator};
use lsm::execution::operators::scan::InMemoryScanOperator;
use lsm::execution::operators::sort::{SortOperator, SortOrder};
use lsm::execution::pipeline::Pipeline;
use lsm::execution::vector::{DataChunk, Vector};
use lsm::types::{DataType, Value};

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

#[test]
fn test_scan_filter_project_pipeline() {
    // SELECT customer, amount * 1.1 AS taxed FROM sales WHERE category = 'electronics'
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let filter = FilterOperator::new(
        Predicate::Eq(1, Value::String("electronics".into())),
        schema.clone(),
    );
    let project = ProjectOperator::new(
        vec![
            Expression::ColumnRef(0),
            Expression::Mul(
                Box::new(Expression::ColumnRef(2)),
                Box::new(Expression::Constant(Value::Float(1.1))),
            ),
        ],
        vec!["customer".into(), "taxed".into()],
        vec![DataType::Varchar, DataType::Float64],
    );

    let mut pipeline = Pipeline::new(vec![
        Box::new(scan),
        Box::new(filter),
        Box::new(project),
    ]);

    let chunks = pipeline.execute().unwrap();
    let total_rows: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total_rows, 3); // alice, carol, bob bought electronics

    let mut customers: Vec<String> = Vec::new();
    for chunk in &chunks {
        for row in chunk.iter_rows() {
            if let Value::String(s) = &row[0] {
                customers.push(s.clone());
            }
        }
    }
    customers.sort();
    assert_eq!(customers, vec!["alice", "bob", "carol"]);
}

#[test]
fn test_scan_aggregate_pipeline() {
    // SELECT COUNT(*), SUM(amount), AVG(amount) FROM sales
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema);
    let agg = HashAggregateOperator::new(
        vec![],
        vec![
            AggregateExpr::Count,
            AggregateExpr::Sum(2),
            AggregateExpr::Avg(2),
        ],
        vec!["cnt".into(), "total".into(), "avg".into()],
        vec![DataType::Int64, DataType::Float64, DataType::Float64],
    );

    let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
    let chunks = pipeline.execute().unwrap();
    assert_eq!(chunks.len(), 1);

    let row = chunks[0].get_row(0);
    assert_eq!(row[0], Value::Int(8)); // 8 rows
    let total = match &row[1] {
        Value::Float(f) => *f,
        _ => panic!("expected float"),
    };
    assert!((total - 1247.92).abs() < 0.01);
}

#[test]
fn test_scan_group_by_sort_pipeline() {
    // SELECT customer, SUM(amount) AS total FROM sales GROUP BY customer ORDER BY total DESC
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema);
    let agg = HashAggregateOperator::new(
        vec![0],
        vec![AggregateExpr::Sum(2)],
        vec!["customer".into(), "total".into()],
        vec![DataType::Varchar, DataType::Float64],
    );
    let sort = SortOperator::new(
        vec![(1, SortOrder::Desc)],
        vec![("customer".into(), DataType::Varchar), ("total".into(), DataType::Float64)],
    );

    let mut pipeline = Pipeline::new(vec![
        Box::new(scan),
        Box::new(agg),
        Box::new(sort),
    ]);

    let chunks = pipeline.execute().unwrap();
    let total_rows: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total_rows, 3); // alice, bob, carol

    let first_row = chunks[0].get_row(0);
    // carol has highest total: 599.99 + 12.99 = 612.98
    assert_eq!(first_row[0], Value::String("carol".into()));
}

#[test]
fn test_scan_filter_aggregate_limit_pipeline() {
    // SELECT customer, COUNT(*) AS cnt FROM sales WHERE amount > 50 GROUP BY customer LIMIT 2
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let filter = FilterOperator::new(
        Predicate::Gt(2, Value::Float(50.0)),
        schema,
    );
    let agg = HashAggregateOperator::new(
        vec![0],
        vec![AggregateExpr::Count],
        vec!["customer".into(), "cnt".into()],
        vec![DataType::Varchar, DataType::Int64],
    );
    let limit = LimitOperator::new(
        2, 0,
        vec![("customer".into(), DataType::Varchar), ("cnt".into(), DataType::Int64)],
    );

    let mut pipeline = Pipeline::new(vec![
        Box::new(scan),
        Box::new(filter),
        Box::new(agg),
        Box::new(limit),
    ]);

    let chunks = pipeline.execute().unwrap();
    let total_rows: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total_rows, 2);
}

#[test]
fn test_sort_limit_top_n() {
    // SELECT * FROM sales ORDER BY amount DESC LIMIT 3
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let sort = SortOperator::new(vec![(2, SortOrder::Desc)], schema.clone());
    let limit = LimitOperator::new(3, 0, schema);

    let mut pipeline = Pipeline::new(vec![
        Box::new(scan),
        Box::new(sort),
        Box::new(limit),
    ]);

    let chunks = pipeline.execute().unwrap();
    let total_rows: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total_rows, 3);

    let first = chunks[0].get_row(0);
    assert_eq!(first[0], Value::String("carol".into()));
    if let Value::Float(f) = first[2] {
        assert!((f - 599.99).abs() < 0.01);
    } else {
        panic!("expected float");
    }
}

#[test]
fn test_empty_result_pipeline() {
    // SELECT * FROM sales WHERE amount > 10000
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let filter = FilterOperator::new(
        Predicate::Gt(2, Value::Float(10000.0)),
        schema,
    );

    let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(filter)]);
    let chunks = pipeline.execute().unwrap();
    let total_rows: usize = chunks.iter().map(|c| c.len()).sum();
    assert_eq!(total_rows, 0);
}

#[test]
fn test_complex_filter_pipeline() {
    // SELECT * FROM sales WHERE (category = 'books' OR category = 'clothing') AND amount > 20
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let filter = FilterOperator::new(
        Predicate::And(
            Box::new(Predicate::Or(
                Box::new(Predicate::Eq(1, Value::String("books".into()))),
                Box::new(Predicate::Eq(1, Value::String("clothing".into()))),
            )),
            Box::new(Predicate::Gt(2, Value::Float(20.0))),
        ),
        schema,
    );

    let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(filter)]);
    let chunks = pipeline.execute().unwrap();
    let total_rows: usize = chunks.iter().map(|c| c.len()).sum();
    // books > 20: alice 34.99 ✓; bob 19.99 ✗; carol 12.99 ✗
    // clothing > 20: alice 79.99 ✓; bob 49.99 ✓
    assert_eq!(total_rows, 3);
}

#[test]
fn test_project_arithmetic_pipeline() {
    // SELECT amount, amount * 2 - 10 AS expr FROM sales LIMIT 2
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let project = ProjectOperator::new(
        vec![
            Expression::ColumnRef(2),
            Expression::Sub(
                Box::new(Expression::Mul(
                    Box::new(Expression::ColumnRef(2)),
                    Box::new(Expression::Constant(Value::Float(2.0))),
                )),
                Box::new(Expression::Constant(Value::Float(10.0))),
            ),
        ],
        vec!["amount".into(), "expr".into()],
        vec![DataType::Float64, DataType::Float64],
    );
    let limit = LimitOperator::new(2, 0, vec![
        ("amount".into(), DataType::Float64),
        ("expr".into(), DataType::Float64),
    ]);

    let mut pipeline = Pipeline::new(vec![
        Box::new(scan),
        Box::new(project),
        Box::new(limit),
    ]);

    let chunks = pipeline.execute().unwrap();
    let row = chunks[0].get_row(0);
    // First row: amount=299.99, expr = 299.99*2 - 10 = 589.98
    if let (Value::Float(amt), Value::Float(expr)) = (&row[0], &row[1]) {
        assert!((amt - 299.99).abs() < 0.01);
        assert!((expr - 589.98).abs() < 0.01);
    } else {
        panic!("expected floats");
    }
}

#[test]
fn test_min_max_aggregate() {
    // SELECT MIN(amount), MAX(amount) FROM sales
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema);
    let agg = HashAggregateOperator::new(
        vec![],
        vec![AggregateExpr::Min(2), AggregateExpr::Max(2)],
        vec!["min_amt".into(), "max_amt".into()],
        vec![DataType::Float64, DataType::Float64],
    );

    let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
    let chunks = pipeline.execute().unwrap();
    let row = chunks[0].get_row(0);

    if let Value::Float(min_val) = row[0] {
        assert!((min_val - 12.99).abs() < 0.01);
    } else {
        panic!("expected float for min");
    }
    if let Value::Float(max_val) = row[1] {
        assert!((max_val - 599.99).abs() < 0.01);
    } else {
        panic!("expected float for max");
    }
}

#[test]
fn test_pipeline_runtime_stats() {
    let (rows, schema) = sales_data();
    let scan = InMemoryScanOperator::from_rows(rows, schema.clone());
    let filter = FilterOperator::new(
        Predicate::Gt(2, Value::Float(100.0)),
        schema,
    );

    let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(filter)]);
    pipeline.execute().unwrap();

    let scan_stats = pipeline.operators[0].runtime_stats();
    assert_eq!(scan_stats.rows_out, 8);

    let filter_stats = pipeline.operators[1].runtime_stats();
    assert!(filter_stats.rows_in > 0);
}
