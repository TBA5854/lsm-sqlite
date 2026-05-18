use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn main() {
    let path = "/tmp/tba_profile_all.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000usize;
    let page_count = ((n as u64 * 40 * 8) / 4096 + 1).max(8192);
    let buffer_bytes = (page_count as usize * 4096).min(128 * 1024 * 1024).max(4096 * 1024);
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();
    let batch = 100;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i}, {}, {}, {}, {:.1})", i % 10000, i % 3, i % 1000, (i % 10000) as f64 * 0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id, user_id, status, level, amount) VALUES {}", values.join(", "))).unwrap();
    }

    // Focus: break down GROUP BY status, COUNT(*) timing
    let sql = "SELECT status, COUNT(*) FROM events GROUP BY status";

    // Warm
    for _ in 0..200 { let _ = db.execute_sql(sql); }

    // Time data load only (cached)
    let iters = 5000;
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2])); // status=col 2
    }
    let load_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // Time full
    let t0 = Instant::now();
    for _ in 0..iters { let _ = db.execute_sql(sql); }
    let full_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // Parse+bind
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    println!("GROUP BY status, COUNT(*):");
    println!("  Parse+Bind:    {:>8.2} µs", pb_us);
    println!("  Data load:     {:>8.2} µs", load_us);
    println!("  Full execute:  {:>8.2} µs", full_us);
    println!("  Pipeline exec: {:>8.2} µs", full_us - pb_us - load_us);
    println!();

    // GROUP BY status, SUM(amount) — needs 2 cols
    let sql2 = "SELECT status, SUM(amount) FROM events GROUP BY status";
    for _ in 0..200 { let _ = db.execute_sql(sql2); }
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2, 4]));
    }
    let load2_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..iters { let _ = db.execute_sql(sql2); }
    let full2_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    println!("GROUP BY status, SUM(amount):");
    println!("  Data load:     {:>8.2} µs", load2_us);
    println!("  Full execute:  {:>8.2} µs", full2_us);
    println!("  Pipeline exec: {:>8.2} µs", full2_us - pb_us - load2_us);
    println!();

    // Filtered: COUNT WHERE status=1
    let sql3 = "SELECT COUNT(*) FROM events WHERE status = 1";
    for _ in 0..200 { let _ = db.execute_sql(sql3); }
    let t0 = Instant::now();
    for _ in 0..iters { let _ = db.execute_sql(sql3); }
    let full3_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    println!("COUNT WHERE status=1:  {:>8.2} µs", full3_us);

    // TOP 10 DESC
    let sql4 = "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10";
    for _ in 0..200 { let _ = db.execute_sql(sql4); }
    let t0 = Instant::now();
    for _ in 0..iters { let _ = db.execute_sql(sql4); }
    let full4_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    println!("TOP 10 DESC:           {:>8.2} µs", full4_us);

    // GROUP BY 2 cols
    let sql5 = "SELECT status, level, AVG(amount) FROM events GROUP BY status, level";
    for _ in 0..50 { let _ = db.execute_sql(sql5); }
    let t0 = Instant::now();
    let iters5 = 1000;
    for _ in 0..iters5 { let _ = db.execute_sql(sql5); }
    let full5_us = t0.elapsed().as_nanos() as f64 / iters5 as f64 / 1000.0;
    println!("GROUP BY 2 cols:       {:>8.2} µs", full5_us);

    let _ = std::fs::remove_file(path);
}
