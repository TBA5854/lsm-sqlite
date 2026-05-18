use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::path::PathBuf;

// ─── Database setup helpers ───────────────────────────────────────────────────

fn tmp_path() -> PathBuf {
    std::env::temp_dir().join(format!(
        "tba_bench_{}.tba",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn open_db(path: &PathBuf, page_count: u64, buffer_bytes: usize) -> Database {
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .open(path)
        .unwrap();
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    Database::new(BufferManager::new(alloc, buffer_bytes))
}

/// Create and populate a database with `n` rows in the events table.
/// Schema: id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE
/// Inserted outside the timed region; returns the ready Database.
fn populated_db(n: usize) -> (Database, PathBuf) {
    // ~40 bytes/row (5 cols × 8 bytes), 8× headroom for indexes/overhead
    let page_count = ((n as u64 * 40 * 8) / 4096 + 1).max(8192);
    // Buffer pool: cache all pages up to 128MB
    let buffer_bytes = (page_count as usize * 4096).min(128 * 1024 * 1024).max(4096 * 1024);
    let path = tmp_path();
    let mut db = open_db(&path, page_count, buffer_bytes);

    db.execute_sql(
        "CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)",
    )
    .unwrap();

    // Insert in batches to avoid a single massive SQL string
    let batch = 100;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| {
                let user_id = (i % 10_000) as i64;
                let status = (i % 3) as i64;
                let level = (i % 1000) as i64;
                let amount = (i % 10000) as f64 * 0.1;
                format!("({i}, {user_id}, {status}, {level}, {amount:.1})")
            })
            .collect();
        let sql = format!(
            "INSERT INTO events (id, user_id, status, level, amount) VALUES {}",
            values.join(", ")
        );
        db.execute_sql(&sql).unwrap();
    }

    (db, path)
}

fn query_scalar(db: &mut Database, sql: &str) -> Value {
    match db.execute_sql(sql).unwrap() {
        ExecResult::Query(qr) => qr.rows[0][0].clone(),
        _ => panic!("expected query result"),
    }
}

use lsm::types::Value;

// ─── Category 1: Full scan aggregation ───────────────────────────────────────

fn bench_full_scan_agg(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/full_scan");

    for n in [1_000usize, 10_000, 100_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("count_star", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT COUNT(*) FROM events"));
        });

        group.bench_with_input(BenchmarkId::new("sum_amount", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT SUM(amount) FROM events"));
        });

        group.bench_with_input(BenchmarkId::new("avg_level", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT AVG(level) FROM events"));
        });

        group.bench_with_input(BenchmarkId::new("min_max_amount", n), &(), |b, _| {
            b.iter(|| {
                db.execute_sql("SELECT MIN(amount), MAX(amount) FROM events")
                    .unwrap()
            });
        });

        let _ = std::fs::remove_file(&path);
    }

    group.finish();
}

// ─── Category 2: Filtered aggregation ────────────────────────────────────────

fn bench_filtered_agg(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/filtered_agg");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("count_eq_filter", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT COUNT(*) FROM events WHERE status = 1"));
        });
        group.bench_with_input(BenchmarkId::new("sum_range_filter", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT SUM(amount) FROM events WHERE level > 500"));
        });
        group.bench_with_input(BenchmarkId::new("count_compound_filter", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"));
        });
        group.bench_with_input(BenchmarkId::new("avg_high_card_filter", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT AVG(amount) FROM events WHERE user_id < 1000"));
        });
        group.bench_with_input(BenchmarkId::new("sum_not_eq", n), &(), |b, _| {
            b.iter(|| query_scalar(&mut db, "SELECT SUM(amount) FROM events WHERE status != 2"));
        });

        let _ = std::fs::remove_file(&path);
    }

    group.finish();
}

// ─── Category 3: GROUP BY ─────────────────────────────────────────────────────

fn bench_group_by(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/group_by");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("count_by_status", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT status, COUNT(*) FROM events GROUP BY status").unwrap());
        });
        group.bench_with_input(BenchmarkId::new("sum_by_status", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT status, SUM(amount) FROM events GROUP BY status").unwrap());
        });
        // Two-column GROUP BY — tests the new i128 packed key fast path
        group.bench_with_input(BenchmarkId::new("count_by_status_country", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("avg_by_2cols", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("group_filter_sum", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"
            ).unwrap());
        });

        let _ = std::fs::remove_file(&path);
    }

    group.finish();
}

// ─── Category 4: ORDER BY + LIMIT ────────────────────────────────────────────

fn bench_order_limit(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/order_limit");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("top10_by_amount", n), &(), |b, _| {
            b.iter(|| {
                db.execute_sql(
                    "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10",
                )
                .unwrap()
            });
        });

        let _ = std::fs::remove_file(&path);
    }

    group.finish();
}

// ─── Category 5: AQP queries ─────────────────────────────────────────────────

fn bench_aqp(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/aqp");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("approx_count_distinct_user", n), &(), |b, _| {
            b.iter(|| {
                query_scalar(
                    &mut db,
                    "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events",
                )
            });
        });

        group.bench_with_input(BenchmarkId::new("approx_p99_amount", n), &(), |b, _| {
            b.iter(|| {
                query_scalar(
                    &mut db,
                    "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events",
                )
            });
        });

        let _ = std::fs::remove_file(&path);
    }

    group.finish();
}

// ─── Category 6: CRUD performance ────────────────────────────────────────────

fn bench_crud(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/crud");

    // INSERT: 100 rows per iteration (batch)
    group.bench_function("insert_100_rows", |b| {
        let path = tmp_path();
        let mut db = open_db(&path, 2048, 4096 * 128);
        db.execute_sql(
            "CREATE TABLE t (id BIGINT, val DOUBLE)",
        )
        .unwrap();
        let mut counter = 0i64;
        b.iter(|| {
            let values: Vec<String> = (0..100)
                .map(|i| {
                    let id = counter + i;
                    format!("({id}, {:.1})", (id % 1000) as f64 * 0.1)
                })
                .collect();
            counter += 100;
            db.execute_sql(&format!(
                "INSERT INTO t (id, val) VALUES {}",
                values.join(", ")
            ))
            .unwrap()
        });
        let _ = std::fs::remove_file(&path);
    });

    // UPDATE: update a small set of rows
    {
        let (mut db, path) = populated_db(1_000);
        group.bench_function("update_status_eq", |b| {
            b.iter(|| {
                db.execute_sql("UPDATE events SET level = 999 WHERE status = 1 AND id < 10")
                    .unwrap()
            });
        });
        let _ = std::fs::remove_file(&path);
    }

    // DELETE + VACUUM cycle
    {
        let (mut db, path) = populated_db(1_000);
        group.bench_function("delete_and_vacuum", |b| {
            let mut i = 0i64;
            b.iter(|| {
                db.execute_sql(&format!("DELETE FROM events WHERE id = {i}"))
                    .unwrap();
                i += 1;
                if i % 50 == 0 {
                    db.execute_sql("VACUUM events").unwrap();
                }
            });
        });
        let _ = std::fs::remove_file(&path);
    }

    group.finish();
}

// ─── Category 7: Parse-only overhead ─────────────────────────────────────────

fn bench_parse_only(c: &mut Criterion) {
    let queries = vec![
        "SELECT COUNT(*) FROM events",
        "SELECT SUM(amount) FROM events WHERE status = 1 AND level > 500",
        "SELECT status, COUNT(*) FROM events GROUP BY status ORDER BY status ASC",
        "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events",
        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10",
    ];

    let path = tmp_path();
    let mut db = open_db(&path, 512, 4096 * 64);
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)")
        .unwrap();

    let mut group = c.benchmark_group("e2e/parse_plan");
    group.bench_function("5_complex_queries_empty_table", |b| {
        b.iter(|| {
            for q in &queries {
                db.execute_sql(q).unwrap();
            }
        });
    });
    group.finish();

    let _ = std::fs::remove_file(&path);
}

// ─── Category 8: TopN / ORDER BY LIMIT ───────────────────────────────────────

fn bench_topn(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/topn");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        // TopN small k
        group.bench_with_input(BenchmarkId::new("top10_desc", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10").unwrap());
        });
        group.bench_with_input(BenchmarkId::new("top100_desc", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100").unwrap());
        });
        group.bench_with_input(BenchmarkId::new("top10_asc", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10").unwrap());
        });
        group.bench_with_input(BenchmarkId::new("top10_multi_key", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("top5_with_offset", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"
            ).unwrap());
        });

        let _ = std::fs::remove_file(&path);
    }
    group.finish();
}

// ─── Category 9: Multi-aggregate queries ─────────────────────────────────────

fn bench_multi_agg(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/multi_agg");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        // Multiple aggregates in one pass
        group.bench_with_input(BenchmarkId::new("5_aggs", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT COUNT(*), SUM(amount), AVG(level), MIN(amount), MAX(amount) FROM events"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("count_sum_by_status", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT status, COUNT(*), SUM(amount), AVG(level) FROM events GROUP BY status"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("stddev_variance", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT STDDEV(amount), VARIANCE(level) FROM events"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("approx_cd_p99", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT APPROX_COUNT_DISTINCT(user_id), APPROX_PERCENTILE(amount, 0.99) FROM events"
            ).unwrap());
        });

        let _ = std::fs::remove_file(&path);
    }
    group.finish();
}

// ─── Category 10: Window functions ───────────────────────────────────────────

fn bench_window(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/window");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        // Window functions via SQL (ROW_NUMBER OVER) — skip gracefully if not yet supported
        group.bench_with_input(BenchmarkId::new("row_number", n), &(), |b, _| {
            b.iter(|| {
                let _ = db.execute_sql(
                    "SELECT amount, ROW_NUMBER() OVER (ORDER BY amount DESC) FROM events LIMIT 10"
                );
            });
        });
        group.bench_with_input(BenchmarkId::new("rank_by_partition", n), &(), |b, _| {
            b.iter(|| {
                let _ = db.execute_sql(
                    "SELECT status, level, RANK() OVER (PARTITION BY status ORDER BY level DESC) FROM events LIMIT 20"
                );
            });
        });

        let _ = std::fs::remove_file(&path);
    }
    group.finish();
}

// ─── Category 11: Scalar functions ───────────────────────────────────────────

fn bench_scalar_funcs(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/scalar");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("abs_filter", n), &(), |b, _| {
            // ABS with arithmetic in WHERE — skip gracefully if not supported
            b.iter(|| { let _ = db.execute_sql("SELECT COUNT(*) FROM events WHERE ABS(level - 500) < 100"); });
        });
        group.bench_with_input(BenchmarkId::new("sum_positive", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT SUM(amount) FROM events WHERE level > 0").unwrap());
        });
        group.bench_with_input(BenchmarkId::new("count_not_eq", n), &(), |b, _| {
            b.iter(|| db.execute_sql("SELECT COUNT(*) FROM events WHERE status != 2 AND level > 100").unwrap());
        });

        let _ = std::fs::remove_file(&path);
    }
    group.finish();
}

// ─── Category 12: Compound GROUP BY + ORDER BY + LIMIT ───────────────────────

fn bench_group_order_limit(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/group_order_limit");

    for n in [1_000usize, 10_000] {
        let (mut db, path) = populated_db(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("top3_groups_by_sum", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT status, SUM(amount) AS total FROM events GROUP BY status ORDER BY total DESC LIMIT 3"
            ).unwrap());
        });
        group.bench_with_input(BenchmarkId::new("top5_filtered_groups", n), &(), |b, _| {
            b.iter(|| db.execute_sql(
                "SELECT status, COUNT(*) AS cnt FROM events WHERE level > 200 GROUP BY status ORDER BY cnt DESC LIMIT 5"
            ).unwrap());
        });

        let _ = std::fs::remove_file(&path);
    }
    group.finish();
}

// ─── Category 13: Scale stress (100K rows, varied operators) ──────────────────

fn bench_scale_stress(c: &mut Criterion) {
    let mut group = c.benchmark_group("e2e/scale");
    let n = 100_000usize;
    let (mut db, path) = populated_db(n);
    group.throughput(Throughput::Elements(n as u64));

    group.bench_function("sum_100k", |b| {
        b.iter(|| query_scalar(&mut db, "SELECT SUM(amount) FROM events"));
    });
    group.bench_function("group_by_3_100k", |b| {
        b.iter(|| db.execute_sql("SELECT status, COUNT(*) FROM events GROUP BY status").unwrap());
    });
    group.bench_function("count_filter_100k", |b| {
        b.iter(|| query_scalar(&mut db, "SELECT COUNT(*) FROM events WHERE level > 500"));
    });
    group.bench_function("top10_100k", |b| {
        b.iter(|| db.execute_sql("SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10").unwrap());
    });
    group.bench_function("approx_cd_100k", |b| {
        b.iter(|| query_scalar(&mut db, "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"));
    });
    group.bench_function("5aggs_100k", |b| {
        b.iter(|| db.execute_sql(
            "SELECT COUNT(*), SUM(amount), AVG(level), MIN(amount), MAX(amount) FROM events"
        ).unwrap());
    });

    let _ = std::fs::remove_file(&path);
    group.finish();
}

criterion_group!(
    benches,
    bench_full_scan_agg,
    bench_filtered_agg,
    bench_group_by,
    bench_order_limit,
    bench_aqp,
    bench_parse_only,
    bench_topn,
    bench_multi_agg,
    bench_window,
    bench_scalar_funcs,
    bench_group_order_limit,
    bench_scale_stress,
);
criterion_main!(benches);
