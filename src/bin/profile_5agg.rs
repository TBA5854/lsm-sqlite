use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use lsm::query::sql_parser::SqlParser;
use lsm::query::binder::Binder;
use std::time::Instant;

fn main() {
    let path = "/tmp/tba_5agg.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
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
            .map(|i| format!("({i}, {}, {}, {}, {:.1})", i%10000, i%3, i%1000, (i%10000) as f64 * 0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id, user_id, status, level, amount) VALUES {}", values.join(", "))).unwrap();
    }

    let sql = "SELECT COUNT(*), SUM(amount), AVG(level), MIN(amount), MAX(amount) FROM events";

    // Warm (populate decoded cache)
    for _ in 0..10 { let _ = db.execute_sql(sql); }

    // Time parse only
    let iters = 10;
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = SqlParser::new(sql).unwrap();
        let _ = parser.parse().unwrap();
    }
    let parse_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // Time parse + bind
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = SqlParser::new(sql).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let parse_bind_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // Time full execute
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.execute_sql(sql);
    }
    let full_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // Time just data loading (cached path)
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[3, 4]));
    }
    let load_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    println!("Parse only:        {:>8.2} µs", parse_us);
    println!("Bind only:         {:>8.2} µs", parse_bind_us - parse_us);
    println!("Data load (cached):{:>8.2} µs", load_us);
    println!("Full execute:      {:>8.2} µs", full_us);
    println!("Exec - parse/bind: {:>8.2} µs", full_us - parse_bind_us);
    println!("Exec - load:       {:>8.2} µs", full_us - parse_bind_us - load_us);
    println!();

    // Compare: individual aggs
    let queries = [
        ("COUNT(*) only",   "SELECT COUNT(*) FROM events"),
        ("SUM(amount) only","SELECT SUM(amount) FROM events"),
        ("AVG(level) only", "SELECT AVG(level) FROM events"),
        ("MIN(amount) only","SELECT MIN(amount) FROM events"),
        ("MAX(amount) only","SELECT MAX(amount) FROM events"),
        ("5 aggs",          sql),
    ];
    for (label, q) in &queries {
        let t0 = Instant::now();
        for _ in 0..iters { let _ = db.execute_sql(q); }
        let us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
        println!("{:25} {:>8.2} µs", label, us);
    }

    let _ = std::fs::remove_file(path);
}
