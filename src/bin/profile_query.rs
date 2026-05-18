/// Profile a single query: loops N times so `perf record` / `flamegraph` can
/// capture a meaningful sample.  Select query via QUERY env var (default "top10_desc").
///
/// Usage:
///   QUERY=avg_where_lt cargo flamegraph --bin profile_query
///
/// Supported QUERY values:
///   count_where_eq, sum_where_gt, count_where_and, avg_where_lt, sum_where_neq,
///   gb_status_count, gb_status_sum, gb_2col_count, gb_2col_avg, gb_filter_sum,
///   top10_desc, top100_desc, top10_asc, top10_2key, top5_offset,
///   approx_cd, approx_pct
use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;

fn main() {
    let query_key = std::env::var("QUERY").unwrap_or_else(|_| "top10_desc".into());

    let queries: &[(&str, &str)] = &[
        ("count_where_eq",  "SELECT COUNT(*) FROM events WHERE status = 1"),
        ("sum_where_gt",    "SELECT SUM(amount) FROM events WHERE level > 500"),
        ("count_where_and", "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
        ("avg_where_lt",    "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
        ("sum_where_neq",   "SELECT SUM(amount) FROM events WHERE status != 2"),
        ("gb_status_count", "SELECT status, COUNT(*) FROM events GROUP BY status"),
        ("gb_status_sum",   "SELECT status, SUM(amount) FROM events GROUP BY status"),
        ("gb_2col_count",   "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"),
        ("gb_2col_avg",     "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
        ("gb_filter_sum",   "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),
        ("top10_desc",      "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("top100_desc",     "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
        ("top10_asc",       "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("top10_2key",      "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
        ("top5_offset",     "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
        ("approx_cd",       "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
        ("approx_pct",      "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
    ];

    let sql = queries.iter()
        .find(|(k, _)| *k == query_key)
        .map(|(_, s)| *s)
        .unwrap_or_else(|| {
            eprintln!("Unknown QUERY={query_key}. Options: {}", queries.iter().map(|(k,_)| *k).collect::<Vec<_>>().join(", "));
            std::process::exit(1);
        });

    eprintln!("Profiling: [{query_key}]  SQL: {sql}");

    let path = format!("/tmp/tba_profile_{query_key}.tba");
    let _ = std::fs::remove_file(&path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(&path).unwrap();
    let n = 10_000_000usize;
    let page_count = ((n as u64 * 50) / 4096 + 1).max(500_000);
    let buffer_bytes = 512 * 1024 * 1024;
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();

    eprintln!("Inserting {n} rows...");
    let batch = 10_000;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i}, {}, {}, {}, {:.1})", i % 10000, i % 3, i % 1000, (i % 10000) as f64 * 0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id, user_id, status, level, amount) VALUES {}", values.join(", "))).unwrap();
    }

    // Warm the buffer cache
    eprintln!("Warming...");
    for _ in 0..10 { let _ = db.execute_sql(sql); }

    // Loop so perf gets enough samples
    let iters: usize = std::env::var("ITERS").ok().and_then(|s| s.parse().ok()).unwrap_or(500);
    eprintln!("Running {iters} iterations...");
    for _ in 0..iters {
        let _ = db.execute_sql(sql);
    }

    let _ = std::fs::remove_file(&path);
    eprintln!("Done.");
}
