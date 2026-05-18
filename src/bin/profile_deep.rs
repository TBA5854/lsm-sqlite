use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn main() {
    let path = "/tmp/tba_profile_deep.tba";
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

    let iters = 5000;

    // Warm all queries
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
        ("TOP10 DESC",                 "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("TOP100 DESC",                "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
        ("TOP10 ASC",                  "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("TOP10 2key",                 "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
        ("TOP5 OFFSET",                "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
        ("APPROX_CD",                  "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
        ("APPROX_PCT",                 "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
    ];

    for (_, sql) in &queries {
        for _ in 0..200 { let _ = db.execute_sql(sql); }
    }

    println!("{:<20} {:>10}", "Query", "Time(µs)");
    println!("{}", "-".repeat(32));

    for (label, sql) in &queries {
        let t0 = Instant::now();
        let it = if label.contains("2col") { 1000 } else { iters };
        for _ in 0..it { let _ = db.execute_sql(sql); }
        let us = t0.elapsed().as_nanos() as f64 / it as f64 / 1000.0;
        println!("{:<20} {:>10.2}", label, us);
    }

    // Deep breakdown for GROUP BY status, COUNT(*)
    println!("\n--- GROUP BY status, COUNT(*) breakdown ---");
    let sql = "SELECT status, COUNT(*) FROM events GROUP BY status";

    // 1. Parse only
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql).unwrap();
        let _ = parser.parse().unwrap();
    }
    let parse_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // 2. Parse + bind
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // 3. Data load (cached, projected)
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2]));
    }
    let load_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // 4. Data load (cached, NO projection — skip project_chunks)
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks("events");
    }
    let load_all_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    // 5. Full execute
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.execute_sql(sql);
    }
    let full_us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;

    println!("  Parse:         {:>8.2} µs", parse_us);
    println!("  Bind:          {:>8.2} µs", pb_us - parse_us);
    println!("  Load(proj):    {:>8.2} µs", load_us);
    println!("  Load(all):     {:>8.2} µs", load_all_us);
    println!("  Full execute:  {:>8.2} µs", full_us);
    println!("  Pipeline+rest: {:>8.2} µs", full_us - pb_us - load_us);

    // Deep breakdown for filtered query
    println!("\n--- COUNT WHERE status=1 breakdown ---");
    let sql_f = "SELECT COUNT(*) FROM events WHERE status = 1";
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql_f).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_f = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2]));
    }
    let load_f = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..iters { let _ = db.execute_sql(sql_f); }
    let full_f = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    println!("  Parse+Bind:    {:>8.2} µs", pb_f);
    println!("  Load:          {:>8.2} µs", load_f);
    println!("  Full:          {:>8.2} µs", full_f);
    println!("  Pipeline:      {:>8.2} µs", full_f - pb_f - load_f);

    // Deep breakdown for TOP10
    println!("\n--- TOP10 DESC breakdown ---");
    let sql_t = "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10";
    let t0 = Instant::now();
    for _ in 0..iters {
        let mut parser = lsm::query::sql_parser::SqlParser::new(sql_t).unwrap();
        let stmt = parser.parse().unwrap();
        let snapshot = db.snapshot();
        let binder = lsm::query::binder::Binder::new(snapshot);
        let _ = binder.bind(stmt).unwrap();
    }
    let pb_t = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..iters {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[0, 4]));
    }
    let load_t = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    let t0 = Instant::now();
    for _ in 0..iters { let _ = db.execute_sql(sql_t); }
    let full_t = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
    println!("  Parse+Bind:    {:>8.2} µs", pb_t);
    println!("  Load:          {:>8.2} µs", load_t);
    println!("  Full:          {:>8.2} µs", full_t);
    println!("  Pipeline:      {:>8.2} µs", full_t - pb_t - load_t);

    let _ = std::fs::remove_file(path);
}
