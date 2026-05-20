use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn main() {
    let path = "/tmp/tba_bench_big.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
    let n_users = 10_000usize;
    let page_count = ((n as u64 * 60) / 4096 + 1).max(600_000);
    let buffer_bytes = 512 * 1024 * 1024;
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));

    let categories = ["alpha", "beta", "gamma", "delta", "epsilon"];

    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE, category VARCHAR)").unwrap();
    db.execute_sql("CREATE TABLE users (user_id BIGINT, name VARCHAR, tier BIGINT)").unwrap();

    eprintln!("Inserting {} events...", n);
    let t_insert = Instant::now();
    let batch = 5_000;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!(
                "({i}, {}, {}, {}, {:.1}, '{}')",
                i % n_users, i % 3, i % 1000,
                (i % 10000) as f64 * 0.1,
                categories[i % categories.len()]
            ))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id, user_id, status, level, amount, category) VALUES {}", values.join(", "))).unwrap();
    }

    eprintln!("Inserting {} users...", n_users);
    let user_values: Vec<String> = (0..n_users)
        .map(|i| format!("({i}, 'user_{i}', {})", i % 5 + 1))
        .collect();
    db.execute_sql(&format!("INSERT INTO users (user_id, name, tier) VALUES {}", user_values.join(", "))).unwrap();

    let insert_secs = t_insert.elapsed().as_secs_f64();
    eprintln!("Insert: {:.2}s", insert_secs);

    let queries: &[(&str, &str)] = &[
        // Simple aggregates
        ("COUNT(*)",           "SELECT COUNT(*) FROM events"),
        ("SUM(amount)",        "SELECT SUM(amount) FROM events"),
        ("AVG(level)",         "SELECT AVG(level) FROM events"),
        ("MIN+MAX",            "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
        ("5 aggs",             "SELECT COUNT(*) AS cnt, SUM(amount) AS s, AVG(level) AS a, MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
        // Filtered aggregates
        ("COUNT WHERE eq",     "SELECT COUNT(*) FROM events WHERE status = 1"),
        ("SUM WHERE gt",       "SELECT SUM(amount) FROM events WHERE level > 500"),
        ("COUNT WHERE AND",    "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
        ("AVG WHERE lt",       "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
        ("SUM WHERE neq",      "SELECT SUM(amount) FROM events WHERE status != 2"),
        // GROUP BY 1-col
        ("GB status COUNT",    "SELECT status, COUNT(*) FROM events GROUP BY status"),
        ("GB status SUM",      "SELECT status, SUM(amount) FROM events GROUP BY status"),
        // GROUP BY 2-col
        ("GB 2col COUNT",      "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"),
        ("GB 2col AVG",        "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
        ("GB filter SUM",      "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),
        // GROUP BY 3-col
        ("GB 3col COUNT",      "SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id"),
        ("GB 3col SUM",        "SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id"),
        // GROUP BY string col
        ("GB cat COUNT",       "SELECT category, COUNT(*) FROM events GROUP BY category"),
        ("GB cat SUM",         "SELECT category, SUM(amount) FROM events GROUP BY category"),
        ("GB cat+status",      "SELECT category, status, COUNT(*) FROM events GROUP BY category, status"),
        // HAVING (parsed, may fall to generic)
        ("HAVING cnt>2M",      "SELECT status, COUNT(*) FROM events GROUP BY status HAVING COUNT(*) > 2000000"),
        ("HAVING sum",         "SELECT category, SUM(amount) FROM events GROUP BY category HAVING SUM(amount) > 500000"),
        // DISTINCT
        ("COUNT DISTINCT uid", "SELECT COUNT(DISTINCT user_id) FROM events"),
        ("COUNT DISTINCT cat", "SELECT COUNT(DISTINCT category) FROM events"),
        // TopN
        ("TOP10 DESC",         "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("TOP100 DESC",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
        ("TOP10 ASC",          "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("TOP10 2key",         "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
        ("TOP5 OFFSET",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
        // Cardinality filters
        ("CARD uid<100",       "SELECT COUNT(*) FROM events WHERE user_id < 100"),
        ("CARD lvl between",   "SELECT COUNT(*) FROM events WHERE level >= 200 AND level <= 400"),
        ("CARD multi-or",      "SELECT COUNT(*) FROM events WHERE status = 0 OR status = 2"),
        // Approx
        ("APPROX_CD uid",      "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
        ("APPROX_PCT amt",     "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
        // JOINs
        ("JOIN COUNT",         "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id"),
        ("JOIN SUM",           "SELECT SUM(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id"),
        ("JOIN GB tier",       "SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
        ("JOIN filtered",      "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2"),
        ("JOIN 2agg",          "SELECT u.tier, COUNT(*), AVG(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
        // Window functions
        ("WIN rank amt",       "SELECT id, amount, RANK() OVER (ORDER BY amount DESC) AS rnk FROM events LIMIT 1000"),
        ("WIN rownum",         "SELECT id, status, ROW_NUMBER() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM events LIMIT 1000"),
        ("WIN running sum",    "SELECT id, amount, SUM(amount) OVER (PARTITION BY status ORDER BY id) AS running FROM events LIMIT 1000"),
        ("WIN lag",            "SELECT id, amount, LAG(amount, 1) OVER (ORDER BY id) AS prev FROM events LIMIT 1000"),
    ];

    // Warm up all queries
    eprintln!("Warming...");
    for (_, sql) in queries {
        for _ in 0..3 {
            let _ = db.execute_sql(sql);
        }
    }

    eprintln!("Benchmarking...");
    let mut results: Vec<(String, Option<f64>)> = Vec::new();

    for (label, sql) in queries {
        let iters: usize = if label.contains("WIN") {
            10
        } else if label.contains("3col") || label.contains("2col") || label.contains("HAVING") || label.contains("DISTINCT") {
            30
        } else if label.contains("JOIN") {
            20
        } else {
            200
        };

        match db.execute_sql(sql) {
            Ok(_) => {
                let t0 = Instant::now();
                for _ in 0..iters {
                    let _ = db.execute_sql(sql);
                }
                let us = t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0;
                results.push((label.to_string(), Some(us)));
                eprintln!("  {:<24} {:>12.2} µs", label, us);
            }
            Err(e) => {
                results.push((label.to_string(), None));
                eprintln!("  {:<24} N/A  ({})", label, e);
            }
        }
    }

    // Output markdown
    println!("# TiBeAtDB Big Benchmark — 10M Events + 10K Users");
    println!();
    println!("**Date**: {}", chrono_now());
    println!("**Rows**: {} events (6 cols) + {} users (3 cols)", n, n_users);
    println!("**Insert time**: {:.2}s", insert_secs);
    println!("**Buffer**: 512 MB");
    println!();
    println!("## Query Timings");
    println!();
    println!("| Query | Time (µs) | Time (ms) |");
    println!("|---|---:|---:|");
    for (label, v) in &results {
        match v {
            Some(us) => println!("| {} | {:.2} | {:.3} |", label, us, us / 1000.0),
            None     => println!("| {} | N/A | N/A |", label),
        }
    }

    let _ = std::fs::remove_file(path);
}

fn chrono_now() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let days = now / 86400;
    let year = 1970 + (days * 400 / 146097);
    format!("{}-xx-xx (unix {})", year, now)
}
