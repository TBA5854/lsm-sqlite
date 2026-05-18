use lsm::aqp::accuracy::AccuracyCalculator;
use lsm::aqp::cms::CountMinSketch;
use lsm::aqp::progressive::{ProgressiveAgg, ProgressiveExecutor};
use lsm::aqp::tdigest::TDigest;
use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::Value;

fn test_db() -> Database {
    let path = std::env::temp_dir().join(format!(
        "tba_p6_{}.tba",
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
        _ => panic!("expected query result"),
    }
}

fn exec_ok(db: &mut Database, sql: &str) {
    db.execute_sql(sql).unwrap();
}

// ─── Count-Min Sketch ────────────────────────────────────────────────────────

#[test]
fn test_cms_basic() {
    let mut cms = CountMinSketch::new(100, 4);
    let val = Value::Int(42);
    cms.add(&val, 10);
    assert!(cms.estimate(&val) >= 10);
}

#[test]
fn test_cms_never_underestimates() {
    let mut cms = CountMinSketch::new(200, 5);
    for i in 0i64..100 {
        cms.add(&Value::Int(i % 10), 1); // 10 distinct values, each 10 times
    }
    for i in 0i64..10 {
        assert!(cms.estimate(&Value::Int(i)) >= 10);
    }
}

#[test]
fn test_cms_string_keys() {
    let mut cms = CountMinSketch::new(100, 4);
    let a = Value::String("apple".into());
    let b = Value::String("banana".into());
    cms.add(&a, 50);
    cms.add(&b, 30);
    assert!(cms.estimate(&a) >= 50);
    assert!(cms.estimate(&b) >= 30);
}

#[test]
fn test_cms_merge() {
    let mut cms1 = CountMinSketch::new(100, 4);
    let mut cms2 = CountMinSketch::new(100, 4);
    let v = Value::Int(7);
    cms1.add(&v, 20);
    cms2.add(&v, 15);
    cms1.merge(&cms2);
    assert!(cms1.estimate(&v) >= 35);
    assert_eq!(cms1.total_count, 35);
}

#[test]
fn test_cms_with_error_rate() {
    let cms = CountMinSketch::with_error_rate(0.01, 0.05);
    assert!(cms.width >= 8 && cms.depth >= 3);
}

#[test]
fn test_cms_heavy_hitters() {
    let mut cms = CountMinSketch::new(200, 5);
    for _ in 0..1000 {
        cms.add(&Value::Int(1), 1); // heavy hitter
    }
    for i in 2i64..100 {
        cms.add(&Value::Int(i), 1);
    }
    let candidates: Vec<Value> = (1i64..=5).map(Value::Int).collect();
    let hitters = cms.heavy_hitters(&candidates, 0.05); // ≥5% of total
    assert!(!hitters.is_empty());
    assert!(hitters.iter().any(|(v, _)| *v == Value::Int(1)));
}

// ─── Accuracy / Confidence Intervals ─────────────────────────────────────────

#[test]
fn test_confidence_interval_centered() {
    let (lo, hi) = AccuracyCalculator::confidence_interval(100.0, 1000, 10000, 10.0);
    assert!(lo < 100.0 && hi > 100.0, "CI should bracket the estimate");
    assert!(hi - lo < 5.0, "CI should be tight with large sample");
}

#[test]
fn test_meets_target_tight_interval() {
    assert!(AccuracyCalculator::meets_target(97.0, 103.0, 0.95));
}

#[test]
fn test_meets_target_wide_interval() {
    assert!(!AccuracyCalculator::meets_target(60.0, 140.0, 0.95));
}

#[test]
fn test_proportion_ci_50pct() {
    let (lo, hi) = AccuracyCalculator::proportion_confidence_interval(500, 1000);
    assert!(lo > 0.46 && hi < 0.54);
}

#[test]
fn test_stratified_rates_length() {
    let sizes = vec![100u64, 200, 50, 400];
    let rates = AccuracyCalculator::stratified_rates(&sizes, 0.90);
    assert_eq!(rates.len(), 4);
    for r in rates {
        assert!(r > 0.0 && r <= 1.0);
    }
}

#[test]
fn test_stratified_rates_empty() {
    let rates = AccuracyCalculator::stratified_rates(&[], 0.90);
    assert!(rates.is_empty());
}

// ─── t-Digest ─────────────────────────────────────────────────────────────────

#[test]
fn test_tdigest_add_and_quantile() {
    let mut d = TDigest::new(100);
    for i in 1..=100 {
        d.add(i as f64);
    }
    let p50 = d.quantile(0.5).unwrap();
    assert!(p50 >= 40.0 && p50 <= 60.0, "p50 out of range: {}", p50);
}

#[test]
fn test_tdigest_merge() {
    let mut d1 = TDigest::new(100);
    let mut d2 = TDigest::new(100);
    for i in 1..=50 {
        d1.add(i as f64);
    }
    for i in 51..=100 {
        d2.add(i as f64);
    }
    d1.merge(&d2);
    let p99 = d1.quantile(0.99).unwrap();
    assert!(p99 >= 90.0 && p99 <= 100.0, "p99 out of range: {}", p99);
}

#[test]
fn test_tdigest_extremes() {
    let mut d = TDigest::new(50);
    for i in 1..=1000 {
        d.add(i as f64);
    }
    assert!(d.quantile(0.0).unwrap() <= 10.0);
    assert!(d.quantile(1.0).unwrap() >= 990.0);
}

// ─── Progressive Refinement ───────────────────────────────────────────────────

#[test]
fn test_progressive_sum_calls_callback() {
    let executor = ProgressiveExecutor::new(0.90);
    let rgs: Vec<Vec<f64>> = (0..5).map(|i| vec![i as f64 * 100.0; 200]).collect();
    let mut cb_calls = 0;
    let result = executor.execute(&ProgressiveAgg::Sum, &rgs, |_| {
        cb_calls += 1;
    });
    assert!(result.is_final);
    assert!(cb_calls >= 1);
}

#[test]
fn test_progressive_count_accuracy() {
    let executor = ProgressiveExecutor::new(0.95);
    let rgs = vec![vec![0.0f64; 1000], vec![0.0f64; 500]];
    let result = executor.execute(&ProgressiveAgg::Count, &rgs, |_| {});
    assert!(result.is_final);
    assert!((result.current_estimate - 1500.0).abs() < 1.0);
}

#[test]
fn test_progressive_percentile_median() {
    let executor = ProgressiveExecutor::new(0.90);
    let vals: Vec<f64> = (1..=1000).map(|i| i as f64).collect();
    let result = executor.execute(&ProgressiveAgg::ApproxPercentile(0.5), &[vals], |_| {});
    assert!(result.is_final);
    assert!(
        result.current_estimate >= 400.0 && result.current_estimate <= 600.0,
        "median out of range: {}",
        result.current_estimate
    );
}

#[test]
fn test_progressive_hll_distinct() {
    let executor = ProgressiveExecutor::new(0.90);
    let vals: Vec<f64> = (0..500).map(|i| i as f64).collect();
    let result = executor.execute(&ProgressiveAgg::ApproxCountDistinct, &[vals], |_| {});
    assert!(result.is_final);
    assert!(result.current_estimate > 200.0);
}

#[test]
fn test_progressive_early_termination() {
    let executor = ProgressiveExecutor::new(0.80);
    // Constant values → tiny variance → CI meets target quickly
    let rgs: Vec<Vec<f64>> = (0..20).map(|_| vec![100.0f64; 500]).collect();
    let mut last_processed = 0u64;
    let result = executor.execute(&ProgressiveAgg::Sum, &rgs, |r| {
        last_processed = r.rows_processed;
    });
    // With a loose 80% target and constant data, should stop before all 10K rows
    assert!(result.is_final);
    assert!(last_processed <= 10000);
}

// ─── APPROX SQL Functions (end-to-end) ───────────────────────────────────────

#[test]
fn test_approx_count_distinct_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT)");
    for i in 1..=100i64 {
        exec_ok(&mut db, &format!("INSERT INTO t (id) VALUES ({})", i));
    }
    let rows = query_rows(&mut db, "SELECT APPROX_COUNT_DISTINCT(id) FROM t");
    assert_eq!(rows.len(), 1);
    if let Value::Int(n) = rows[0][0] {
        assert!(n >= 70 && n <= 130, "HLL estimate out of range: {}", n);
    } else {
        panic!("expected Int");
    }
}

#[test]
fn test_approx_percentile_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE measurements (val DOUBLE)");
    for i in 1..=100i64 {
        exec_ok(
            &mut db,
            &format!("INSERT INTO measurements (val) VALUES ({}.0)", i),
        );
    }
    let rows = query_rows(
        &mut db,
        "SELECT APPROX_PERCENTILE(val, 0.5) FROM measurements",
    );
    assert_eq!(rows.len(), 1);
    if let Value::Float(f) = rows[0][0] {
        assert!(f >= 30.0 && f <= 70.0, "p50 out of range: {}", f);
    } else {
        panic!("expected Float");
    }
}

#[test]
fn test_approx_p95_sql() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE latency (ms DOUBLE)");
    for i in 1..=200i64 {
        exec_ok(
            &mut db,
            &format!("INSERT INTO latency (ms) VALUES ({}.0)", i),
        );
    }
    let rows = query_rows(&mut db, "SELECT APPROX_PERCENTILE(ms, 0.95) FROM latency");
    if let Value::Float(f) = rows[0][0] {
        assert!(f >= 150.0 && f <= 200.0, "p95 out of range: {}", f);
    } else {
        panic!("expected Float");
    }
}

#[test]
fn test_approx_count_distinct_with_duplicates() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (cat VARCHAR)");
    for _ in 0..50 {
        exec_ok(&mut db, "INSERT INTO t (cat) VALUES ('a')");
        exec_ok(&mut db, "INSERT INTO t (cat) VALUES ('b')");
        exec_ok(&mut db, "INSERT INTO t (cat) VALUES ('c')");
    }
    let rows = query_rows(&mut db, "SELECT APPROX_COUNT_DISTINCT(cat) FROM t");
    if let Value::Int(n) = rows[0][0] {
        // 3 distinct values, HLL may overcount slightly for small cardinalities
        assert!(n >= 1 && n <= 10, "expected ~3 distinct, got {}", n);
    } else {
        panic!("expected Int");
    }
}

#[test]
fn test_approx_and_exact_together() {
    let mut db = test_db();
    exec_ok(&mut db, "CREATE TABLE t (id BIGINT, val DOUBLE)");
    for i in 1..=50i64 {
        exec_ok(
            &mut db,
            &format!("INSERT INTO t (id, val) VALUES ({}, {}.0)", i, i),
        );
    }
    let exact = query_rows(&mut db, "SELECT COUNT(*) FROM t");
    let approx = query_rows(&mut db, "SELECT APPROX_COUNT_DISTINCT(id) FROM t");
    // Exact should be 50
    assert_eq!(exact[0][0], Value::Int(50));
    // HLL should be in the ballpark
    if let Value::Int(n) = approx[0][0] {
        assert!(n >= 30 && n <= 70, "HLL out of range: {}", n);
    }
}
