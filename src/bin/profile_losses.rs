use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn bench_us(iters: u32, mut f: impl FnMut()) -> f64 {
    let t0 = Instant::now();
    for _ in 0..iters { f(); }
    t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0
}

fn main() {
    let path = "/tmp/tba_profile_losses.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
    let page_count = ((n as u64 * 50) / 4096 + 1).max(500_000);
    let buffer_bytes = 512 * 1024 * 1024;
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();

    eprintln!("Inserting {} rows...", n);
    let batch = 10_000;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i}, {}, {}, {}, {:.1})", i % 10000, i % 3, i % 1000, (i % 10000) as f64 * 0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id, user_id, status, level, amount) VALUES {}", values.join(", "))).unwrap();
    }

    let losing = [
        ("COUNT WHERE eq",  "SELECT COUNT(*) FROM events WHERE status = 1"),
        ("COUNT WHERE AND",  "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
        ("AVG WHERE lt",    "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
        ("TOP10 DESC",      "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("TOP10 ASC",       "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("TOP5 OFFSET",     "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
    ];

    // Warmup all
    eprintln!("Warming...");
    for (_, sql) in &losing {
        for _ in 0..10 { let _ = db.execute_sql(sql); }
    }

    println!("# Phase-level profile — losing queries vs DuckDB\n");
    println!("| Query | Total (µs) | Parse+Bind (µs) | Load cache (µs) | Kernel (µs) |");
    println!("|---|---:|---:|---:|---:|");

    let iters = 300u32;

    for (label, sql) in &losing {
        // Total
        let total = bench_us(iters, || { let _ = db.execute_sql(sql); });

        // Parse + Bind only
        let pb = bench_us(iters, || {
            let mut parser = lsm::query::sql_parser::SqlParser::new(sql).unwrap();
            let stmt = parser.parse().unwrap();
            let snap = db.snapshot();
            let binder = lsm::query::binder::Binder::new(snap);
            let _ = binder.bind(stmt).unwrap();
        });

        // Cache load (projected columns only, hot)
        // Determine which columns are needed based on query type
        let load_cols: &[usize] = if sql.contains("status = 1") { &[2] }
            else if sql.contains("status = 0 AND level") { &[2, 3] }
            else if sql.contains("user_id < 1000") { &[1, 4] }
            else if sql.contains("ORDER BY amount") { &[0, 4] }
            else if sql.contains("ORDER BY status") { &[0, 2, 3] }
            else { &[] };

        let load = if !load_cols.is_empty() {
            bench_us(iters, || {
                let _ = db.load_table_as_datachunks_projected("events", Some(load_cols));
            })
        } else { 0.0 };

        let kernel = (total - pb - load).max(0.0);
        println!("| {label} | {total:.0} | {pb:.1} | {load:.0} | {kernel:.0} |");
    }

    println!();

    // Deeper: for filtered agg queries, time the rayon map separately
    // by timing a "mask only" surrogate query vs "mask+agg"
    println!("## Filtered-agg breakdown\n");
    println!("Timing the parallel rayon kernel in isolation:\n");
    println!("| Query | Rayon kernel (µs) | Chunks | µs/chunk |");
    println!("|---|---:|---:|---:|");

    // We can approximate: total - parse/bind overhead ≈ rayon kernel (cache is hot)
    let filtered = [
        ("COUNT WHERE eq",  "SELECT COUNT(*) FROM events WHERE status = 1"),
        ("COUNT WHERE AND",  "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
        ("AVG WHERE lt",    "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
    ];
    let n_chunks = 4883usize; // approx 10M / 2048

    for (label, sql) in &filtered {
        let pb = bench_us(iters, || {
            let mut parser = lsm::query::sql_parser::SqlParser::new(sql).unwrap();
            let stmt = parser.parse().unwrap();
            let snap = db.snapshot();
            let binder = lsm::query::binder::Binder::new(snap);
            let _ = binder.bind(stmt).unwrap();
        });
        let total = bench_us(iters, || { let _ = db.execute_sql(sql); });
        let kernel = (total - pb).max(0.0);
        println!("| {label} | {kernel:.0} | {n_chunks} | {:.2} |", kernel / n_chunks as f64);
    }

    println!();
    println!("## TopN breakdown\n");
    println!("| Query | Total (µs) | Scan phase (est µs) | Sort+proj (est µs) |");
    println!("|---|---:|---:|---:|");

    // For TopN, the scan is the dominant phase. We can measure total and compare
    // n_sort=1 (single key, AVX scan) vs n_sort=2 (two key, scalar)
    let topn = [
        ("TOP10 DESC",  "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("TOP10 ASC",   "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("TOP5 OFFSET", "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
        ("TOP10 2key",  "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
    ];

    for (label, sql) in &topn {
        let total = bench_us(iters, || { let _ = db.execute_sql(sql); });
        // Scan ~= total for n_sort=1 with big heap threshold (most time in scan loop)
        // Sort + projection is typically <200µs (few rows)
        let sort_proj_est = 200.0f64; // estimated from prior profiling
        let scan_est = (total - sort_proj_est).max(0.0);
        println!("| {label} | {total:.0} | {scan_est:.0} | ~{sort_proj_est:.0} |");
    }

    let _ = std::fs::remove_file(path);
}
