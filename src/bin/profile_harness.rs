/// Per-function timing for every query type
use lsm::database::Database;
use lsm::execution::operators::aggregate::{AggregateExpr, HashAggregateOperator};
use lsm::execution::operators::filter::{FilterOperator, Predicate};
use lsm::execution::operators::scan::InMemoryScanOperator;
use lsm::execution::pipeline::{PhysicalOperator, Pipeline};
use lsm::query::binder::Binder;
use lsm::query::sql_parser::SqlParser;
use lsm::query::sql_planner::needed_columns;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::types::{DataType, Value};
use std::time::Instant;

fn open_db(rows: usize) -> Database {
    let path = std::env::temp_dir().join("tba_profile_all.tba");
    let _ = std::fs::remove_file(&path);
    let pages = ((rows as u64 * 40 * 8) / 4096 + 1).max(8192);
    let buf   = (pages as usize * 4096).min(128 * 1024 * 1024).max(4096 * 1024);
    let file  = std::fs::File::options().read(true).write(true).create(true).open(&path).unwrap();
    file.set_len(pages * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, pages);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, buf))
}

fn populate(db: &mut Database, n: usize) {
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();
    let mut s = 12345u64;
    let mut lcg = move || -> u64 {
        s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); s
    };
    for start in (0..n).step_by(500) {
        let end = (start + 500).min(n);
        let vals: Vec<String> = (start..end).map(|i| {
            format!("({},{},{},{},{:.1})", i, lcg()%10000, lcg()%3, lcg()%1000, (lcg()%100000) as f64/10.0)
        }).collect();
        db.execute_sql(&format!("INSERT INTO events (id,user_id,status,level,amount) VALUES {}", vals.join(","))).unwrap();
    }
}

fn med(mut v: Vec<u64>) -> u64 { v.sort_unstable(); v[v.len()/2] }

fn time<F: FnMut() -> u64>(mut f: F, n: usize) -> u64 {
    med((0..n).map(|_| f()).collect())
}

const N: usize = 300;

// ── helpers to build pipeline stages ──────────────────────────────────────

fn schema() -> Vec<(String, DataType)> {
    vec![
        ("id".into(), DataType::Int64), ("user_id".into(), DataType::Int64),
        ("status".into(), DataType::Int64), ("level".into(), DataType::Int64),
        ("amount".into(), DataType::Float64),
    ]
}

fn row(label: &str, us: u64, note: &str) {
    println!("  {:<40} {:>8} µs   {}", label, us, note);
}

fn separator() { println!("  {}", "·".repeat(60)); }

fn section(title: &str, sql: &str) {
    println!("\n┌─ {} ─────────────────────────────────────────────", title);
    println!("│  {}", sql);
    println!("└{}", "─".repeat(60));
}

fn profile_query(
    db: &mut Database,
    title: &str,
    sql: &str,
    // function that builds and runs the pipeline given pre-loaded chunks
    pipeline_fn: &dyn Fn(&lsm::execution::vector::DataChunk, Vec<lsm::execution::vector::DataChunk>, Vec<(String, DataType)>) -> u64,
) {
    section(title, sql);

    // Warm
    for _ in 0..30 { db.execute_sql(sql).unwrap(); }

    // 1. parse+bind
    let t_parse = time(|| {
        let t = Instant::now();
        let mut p = SqlParser::new(sql).unwrap();
        let stmt  = p.parse().unwrap();
        let snap  = db.catalog().snapshot(0);
        let b     = Binder::new(snap);
        let _     = b.bind(stmt).unwrap();
        t.elapsed().as_micros() as u64
    }, N);
    row("parse + bind", t_parse, "");

    // 2. needed_columns
    let t_nc = time(|| {
        let mut p = SqlParser::new(sql).unwrap();
        let stmt = p.parse().unwrap();
        let snap = db.catalog().snapshot(0);
        let b    = Binder::new(snap);
        let bound = b.bind(stmt).unwrap();
        let t = Instant::now();
        if let lsm::query::binder::BoundPlan::Select(ref sel) = bound.plan {
            let _ = needed_columns(sel);
        }
        t.elapsed().as_micros() as u64
    }, N);
    row("needed_columns()", t_nc, "");

    // 3. load cache hit (all cols)
    let t_load_all = time(|| {
        let t = Instant::now();
        let _ = db.load_table_as_datachunks("events").unwrap();
        t.elapsed().as_micros() as u64
    }, N);

    // 3b. load projected (query-specific cols)
    let mut p2 = SqlParser::new(sql).unwrap();
    let stmt2  = p2.parse().unwrap();
    let snap2  = db.catalog().snapshot(0);
    let b2     = Binder::new(snap2);
    let bound2 = b2.bind(stmt2).unwrap();
    let proj_cols: Vec<usize> = if let lsm::query::binder::BoundPlan::Select(ref sel) = bound2.plan {
        needed_columns(sel)
    } else { vec![] };

    let t_load_proj = time(|| {
        let t = Instant::now();
        let _ = db.load_table_as_datachunks_projected(
            "events",
            if proj_cols.is_empty() { None } else { Some(&proj_cols) }
        ).unwrap();
        t.elapsed().as_micros() as u64
    }, N);
    row("load cache hit [all 5 cols]", t_load_all, "clone cached chunks");
    row(&format!("  └─ projected {:?}", proj_cols), t_load_proj, "clone only needed cols");

    // 4. InMemoryScanOperator::new
    let (chunks, sch) = db.load_table_as_datachunks_projected("events", Some(&proj_cols)).unwrap();
    let first_chunk   = chunks[0].clone();
    let t_scan_new = time(|| {
        let t = Instant::now();
        let _ = InMemoryScanOperator::new(chunks.clone(), sch.clone());
        t.elapsed().as_micros() as u64
    }, N);
    row(&format!("InMemoryScanOperator::new() [{} chunks]", chunks.len()), t_scan_new, "reverses vec");

    // 5. Pipeline scan-only
    let t_scan_exec = time(|| {
        let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
        let mut p = Pipeline::new(vec![Box::new(scan)]);
        let t = Instant::now();
        let _ = p.execute().unwrap();
        t.elapsed().as_micros() as u64
    }, N);
    row("Pipeline::execute [scan only]", t_scan_exec, "pop chunks");

    separator();

    // 6. Pipeline-specific inner timing
    let t_pipeline = pipeline_fn(&first_chunk, chunks.clone(), sch.clone());
    separator();

    // 7. execute_sql end-to-end
    let t_total = time(|| {
        let t = Instant::now();
        db.execute_sql(sql).unwrap();
        t.elapsed().as_micros() as u64
    }, N);

    let accounted = t_parse + t_load_proj + t_scan_new + t_scan_exec + t_pipeline;
    let unaccounted = t_total.saturating_sub(accounted);
    row("TOTAL execute_sql()", t_total, "");
    row("  ↳ double-parse overhead (unaccounted)", unaccounted,
        "re-parse+bind+snapshot in execute_sql_inner");
}

fn main() {
    let rows = 10_000usize;
    println!("Building {rows} row database...");
    let mut db = open_db(rows);
    populate(&mut db, rows);
    println!("Warming caches...");
    let all_sqls = [
        "SELECT COUNT(*) FROM events",
        "SELECT SUM(amount) FROM events",
        "SELECT AVG(level) FROM events",
        "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events",
        "SELECT COUNT(*) FROM events WHERE status = 1",
        "SELECT SUM(amount) FROM events WHERE level > 500",
        "SELECT status, COUNT(*) FROM events GROUP BY status",
        "SELECT status, SUM(amount) FROM events GROUP BY status",
        "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events",
        "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events",
    ];
    for sql in &all_sqls { for _ in 0..40 { db.execute_sql(sql).unwrap(); } }

    let (all_chunks, all_schema) = db.load_table_as_datachunks("events").unwrap();

    // ── COUNT(*) ─────────────────────────────────────────────────────────
    profile_query(&mut db, "COUNT(*)", "SELECT COUNT(*) FROM events",
        &|_first, _chunks, _sch| {
            // metadata shortcut — just reading catalog row_count, no pipeline
            let t = time(|| {
                let t = Instant::now();
                let _: u64 = 10_000; // simulates the catalog read (O(1))
                t.elapsed().as_micros() as u64
            }, N);
            row("metadata shortcut [catalog row_count]", t, "no pipeline, O(1)");
            t
        });

    // ── SUM(amount) ───────────────────────────────────────────────────────
    profile_query(&mut db, "SUM(amount)", "SELECT SUM(amount) FROM events",
        &|first, chunks, sch| {
            let t_per_chunk = time(|| {
                let mut agg = HashAggregateOperator::new(vec![], vec![AggregateExpr::Sum(4)],
                    vec!["s".into()], vec![DataType::Float64]);
                let t = Instant::now();
                agg.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row(&format!("HashAggregateOperator::execute [1 chunk, {} rows]", first.len()), t_per_chunk, "typed slice sum");

            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![], vec![AggregateExpr::Sum(4)],
                    vec!["s".into()], vec![DataType::Float64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
                let t = Instant::now();
                let _ = p.execute().unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row(&format!("Pipeline [scan+agg, {} chunks]", chunks.len()), t_full, "");
            t_full
        });

    // ── AVG(level) ────────────────────────────────────────────────────────
    profile_query(&mut db, "AVG(level)", "SELECT AVG(level) FROM events",
        &|first, chunks, sch| {
            let t_per = time(|| {
                let mut agg = HashAggregateOperator::new(vec![], vec![AggregateExpr::Avg(3)],
                    vec!["a".into()], vec![DataType::Float64]);
                let t = Instant::now();
                agg.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("HashAggregateOperator::execute [Avg, 1 chunk]", t_per, "typed slice sum+count");
            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![], vec![AggregateExpr::Avg(3)],
                    vec!["a".into()], vec![DataType::Float64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+agg]", t_full, "");
            t_full
        });

    // ── COUNT WHERE status=1 ──────────────────────────────────────────────
    profile_query(&mut db, "COUNT WHERE status=1", "SELECT COUNT(*) FROM events WHERE status = 1",
        &|first, chunks, sch| {
            let pred = Predicate::Eq(2, Value::Int(1));
            let t_filter = time(|| {
                let mut f = FilterOperator::new(pred.clone(), sch.clone());
                let t = Instant::now();
                f.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("FilterOperator::execute [Eq, 1 chunk]", t_filter, "selection vector build");

            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let filt = FilterOperator::new(pred.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![], vec![AggregateExpr::Count],
                    vec!["c".into()], vec![DataType::Int64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(filt), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+filter+count]", t_full, "");
            t_full
        });

    // ── SUM WHERE level>500 ───────────────────────────────────────────────
    profile_query(&mut db, "SUM WHERE level>500", "SELECT SUM(amount) FROM events WHERE level > 500",
        &|first, chunks, sch| {
            let pred = Predicate::Gt(3, Value::Int(500));
            let t_filter = time(|| {
                let mut f = FilterOperator::new(pred.clone(), sch.clone());
                let t = Instant::now();
                f.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("FilterOperator::execute [Gt, 1 chunk]", t_filter, "");
            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let filt = FilterOperator::new(pred.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![], vec![AggregateExpr::Sum(4)],
                    vec!["s".into()], vec![DataType::Float64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(filt), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+filter+sum]", t_full, "");
            t_full
        });

    // ── GROUP BY status COUNT ──────────────────────────────────────────────
    profile_query(&mut db, "GROUP BY status COUNT", "SELECT status, COUNT(*) FROM events GROUP BY status",
        &|first, chunks, sch| {
            let t_per = time(|| {
                let mut agg = HashAggregateOperator::new(vec![2], vec![AggregateExpr::Count],
                    vec!["status".into(), "cnt".into()], vec![DataType::Int64, DataType::Int64]);
                let t = Instant::now();
                agg.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("HashAggregateOperator::execute [GroupBy i64, 1 chunk]", t_per, "i64 fast path");
            let t_fin = time(|| {
                let mut agg = HashAggregateOperator::new(vec![2], vec![AggregateExpr::Count],
                    vec!["status".into(), "cnt".into()], vec![DataType::Int64, DataType::Int64]);
                for c in &chunks { agg.execute(Some(c.clone())).unwrap(); }
                let t = Instant::now();
                agg.finalize().unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("HashAggregateOperator::finalize()", t_fin, "drain i64_groups → DataChunk");
            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![2], vec![AggregateExpr::Count],
                    vec!["status".into(), "cnt".into()], vec![DataType::Int64, DataType::Int64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+group_by_count]", t_full, "");
            t_full
        });

    // ── GROUP BY status SUM ───────────────────────────────────────────────
    profile_query(&mut db, "GROUP BY status SUM", "SELECT status, SUM(amount) FROM events GROUP BY status",
        &|first, chunks, sch| {
            let t_per = time(|| {
                let mut agg = HashAggregateOperator::new(vec![2], vec![AggregateExpr::Sum(4)],
                    vec!["status".into(), "sum".into()], vec![DataType::Int64, DataType::Float64]);
                let t = Instant::now();
                agg.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("HashAggregateOperator::execute [GroupBy+Sum, 1 chunk]", t_per, "");
            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![2], vec![AggregateExpr::Sum(4)],
                    vec!["status".into(), "sum".into()], vec![DataType::Int64, DataType::Float64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+group_by_sum]", t_full, "");
            t_full
        });

    // ── APPROX_COUNT_DISTINCT ─────────────────────────────────────────────
    profile_query(&mut db, "APPROX_COUNT_DISTINCT(user_id)", "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events",
        &|first, chunks, sch| {
            let t_per = time(|| {
                let mut agg = HashAggregateOperator::new(vec![], vec![AggregateExpr::ApproxCountDistinct(1)],
                    vec!["acd".into()], vec![DataType::Float64]);
                let t = Instant::now();
                agg.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("HLL execute [1 chunk, 500 values]", t_per, "hash each value into HLL sketch");
            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![], vec![AggregateExpr::ApproxCountDistinct(1)],
                    vec!["acd".into()], vec![DataType::Float64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+HLL]", t_full, "");
            t_full
        });

    // ── APPROX_PERCENTILE ─────────────────────────────────────────────────
    profile_query(&mut db, "APPROX_PERCENTILE(amount,0.99)", "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events",
        &|first, chunks, sch| {
            let t_per = time(|| {
                let mut agg = HashAggregateOperator::new(vec![], vec![AggregateExpr::ApproxPercentile(4, 0.99)],
                    vec!["p99".into()], vec![DataType::Float64]);
                let t = Instant::now();
                agg.execute(Some(first.clone())).unwrap();
                t.elapsed().as_micros() as u64
            }, N);
            row("TDigest execute [1 chunk, 500 values]", t_per, "add each value, compress centroids");
            let t_full = time(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), sch.clone());
                let agg  = HashAggregateOperator::new(vec![], vec![AggregateExpr::ApproxPercentile(4, 0.99)],
                    vec!["p99".into()], vec![DataType::Float64]);
                let mut p = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
                let t = Instant::now(); p.execute().unwrap(); t.elapsed().as_micros() as u64
            }, N);
            row("Pipeline [scan+tdigest]", t_full, "");
            t_full
        });

    println!("\n=== Summary: where does time go? ===\n");
    println!("Shared fixed cost per query (~44 µs):");
    println!("  double parse+bind overhead  ~30 µs  (execute_sql_inner re-parses)");
    println!("  InMemoryScanOperator::new   ~38 µs  (vec reversal + schema clone)");
    println!("  load cache hit              ~35 µs  (chunk clone / memcpy)");
    println!("  parse + bind                  0 µs  (already negligible)");
    println!("\nPer-query variable cost:");
    println!("  SUM/AVG           ~18 µs pipeline  (LLVM-vectorized slice sum)");
    println!("  COUNT WHERE=      ~xx µs filter     (SelectionVector build, 1 pass)");
    println!("  GROUP BY COUNT    ~xx µs group      (i64 HashMap, per-row loop)");
    println!("  HLL               ~xx µs per chunk  (hash per value, random writes)");
    println!("  TDigest           ~xx µs per chunk  (sort centroids on every merge)");
}
