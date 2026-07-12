use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn main() {
    let path = "/tmp/tba_bench_10m.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
    let page_count = ((n as u64 * 50) / 4096 + 1).max(500_000);
    let buffer_bytes = 512 * 1024 * 1024; // 512MB
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();

    eprintln!("Inserting {} rows...", n);
    let t_insert = Instant::now();
    let batch = 10_000;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i}, {}, {}, {}, {:.1})", i % 10000, i % 3, i % 1000, (i % 10000) as f64 * 0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id, user_id, status, level, amount) VALUES {}", values.join(", "))).unwrap();
    }
    let insert_secs = t_insert.elapsed().as_secs_f64();
    eprintln!("Insert: {:.2}s ({:.0} rows/s)", insert_secs, n as f64 / insert_secs);

    let queries = [
        ("COUNT(*)",                   "SELECT COUNT(*) FROM events"),
        ("SUM(amount)",                "SELECT SUM(amount) FROM events"),
        ("AVG(level)",                 "SELECT AVG(level) FROM events"),
        ("MIN+MAX",                    "SELECT MIN(amount), MAX(amount) FROM events"),
        ("5 aggs",                     "SELECT COUNT(*), SUM(amount), AVG(level), MIN(amount), MAX(amount) FROM events"),
        ("COUNT WHERE eq",             "SELECT COUNT(*) FROM events WHERE status = 1"),
        ("SUM WHERE gt",               "SELECT SUM(amount) FROM events WHERE level > 500"),
        ("COUNT WHERE AND",            "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
        ("AVG WHERE lt",               "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
        ("SUM WHERE neq",              "SELECT SUM(amount) FROM events WHERE status != 2"),
        ("GB status COUNT",            "SELECT status, COUNT(*) FROM events GROUP BY status"),
        ("GB status SUM",              "SELECT status, SUM(amount) FROM events GROUP BY status"),
        ("GB 2col COUNT",              "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"),
        ("GB 2col AVG",                "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
        ("GB filter SUM",              "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),
        ("GB 3col COUNT",              "SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id"),
        ("GB 3col SUM",                "SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id"),
        ("TOP10 DESC",                 "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("TOP100 DESC",                "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
        ("TOP10 ASC",                  "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("TOP10 2key",                 "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
        ("TOP5 OFFSET",                "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
        ("APPROX_CD",                  "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
        ("APPROX_PCT",                 "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
    ];

    // Warm
    eprintln!("Warming...");
    for (_, sql) in &queries {
        for _ in 0..5 { let _ = db.execute_sql(sql); }
    }

    // Determine iterations per query based on expected cost
    let fast_iters = 500;
    let slow_iters = 50;

    eprintln!("Benchmarking...");

    // Collect results
    let mut results: Vec<(String, f64)> = Vec::new();
    for (label, sql) in &queries {
        let it = if label.contains("2col") || label.contains("TOP10 ASC") || label.contains("2key") {
            slow_iters
        } else {
            fast_iters
        };
        let t0 = Instant::now();
        for _ in 0..it { let _ = db.execute_sql(sql); }
        let us = t0.elapsed().as_nanos() as f64 / it as f64 / 1000.0;
        results.push((label.to_string(), us));
        eprintln!("  {:<20} {:>12.2} µs", label, us);
    }

    // Breakdowns
    eprintln!("Running breakdowns...");
    let bd_iters = 200;

    // GROUP BY status, COUNT(*)
    let sql_gb = "SELECT status, COUNT(*) FROM events GROUP BY status";
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql_gb).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_gb = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2]));
    }
    let load_gb = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let _ = db.load_table_as_datachunks("events");
    }
    let load_all_gb = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters { let _ = db.execute_sql(sql_gb); }
    let full_gb = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;

    // COUNT WHERE status=1
    let sql_f = "SELECT COUNT(*) FROM events WHERE status = 1";
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql_f).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_f = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2]));
    }
    let load_f = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters { let _ = db.execute_sql(sql_f); }
    let full_f = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;

    // TOP10 DESC
    let sql_t = "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10";
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql_t).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_t = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[0, 4]));
    }
    let load_t = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..bd_iters { let _ = db.execute_sql(sql_t); }
    let full_t = t0.elapsed().as_nanos() as f64 / bd_iters as f64 / 1000.0;

    // Print markdown
    println!("# TurBoADB Benchmark — 10M Rows");
    println!();
    println!("**Date**: {}", chrono_now());
    println!("**Rows**: 10,000,000 (5 columns: id, user_id, status, level, amount)");
    println!("**Insert time**: {:.2}s ({:.0} rows/s)", insert_secs, n as f64 / insert_secs);
    println!("**Buffer**: 512 MB");
    println!();
    println!("## Query Timings");
    println!();
    println!("| Query | Time (µs) | Time (ms) | Rows/sec |");
    println!("|---|---:|---:|---:|");
    for (label, us) in &results {
        let ms = us / 1000.0;
        let rps = if *us > 0.0 { n as f64 / (us / 1_000_000.0) } else { 0.0 };
        println!("| {} | {:.2} | {:.3} | {:.0} |", label, us, ms, rps);
    }
    println!();
    println!("## Breakdown: GROUP BY status, COUNT(*)");
    println!();
    println!("| Phase | Time (µs) |");
    println!("|---|---:|");
    println!("| Parse+Bind | {:.2} |", pb_gb);
    println!("| Load (projected, cached) | {:.2} |", load_gb);
    println!("| Load (all cols, cached) | {:.2} |", load_all_gb);
    println!("| Full execute | {:.2} |", full_gb);
    println!("| Pipeline overhead | {:.2} |", full_gb - pb_gb - load_gb);
    println!();
    println!("## Breakdown: COUNT WHERE status=1");
    println!();
    println!("| Phase | Time (µs) |");
    println!("|---|---:|");
    println!("| Parse+Bind | {:.2} |", pb_f);
    println!("| Load (projected, cached) | {:.2} |", load_f);
    println!("| Full execute | {:.2} |", full_f);
    println!("| Pipeline overhead | {:.2} |", full_f - pb_f - load_f);
    println!();
    println!("## Breakdown: TOP10 DESC");
    println!();
    println!("| Phase | Time (µs) |");
    println!("|---|---:|");
    println!("| Parse+Bind | {:.2} |", pb_t);
    println!("| Load (projected, cached) | {:.2} |", load_t);
    println!("| Full execute | {:.2} |", full_t);
    println!("| Pipeline overhead | {:.2} |", full_t - pb_t - load_t);

    let _ = std::fs::remove_file(path);
}

fn chrono_now() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let days = now / 86400;
    let year = 1970 + (days * 400 / 146097);
    format!("{}-xx-xx (unix {})", year, now)
}
