// Cold-start benchmark: measures first-query latency (decoded_cache empty)
// alongside warm latency. Shows the decode overhead for each query shape.
use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn main() {
    let path = "/tmp/tba_bench_cold.tba";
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

    eprint!("Inserting {} events... ", n);
    let t0 = Instant::now();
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
    let user_values: Vec<String> = (0..n_users)
        .map(|i| format!("({i}, 'user_{i}', {})", i % 5 + 1))
        .collect();
    db.execute_sql(&format!("INSERT INTO users (user_id, name, tier) VALUES {}", user_values.join(", "))).unwrap();
    eprintln!("{:.1}s", t0.elapsed().as_secs_f64());

    let queries: &[(&str, &str)] = &[
        ("COUNT(*)",          "SELECT COUNT(*) FROM events"),
        ("SUM(amount)",       "SELECT SUM(amount) FROM events"),
        ("AVG(level)",        "SELECT AVG(level) FROM events"),
        ("MIN+MAX",           "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
        ("5 aggs",            "SELECT COUNT(*) AS cnt, SUM(amount) AS s, AVG(level) AS a, MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
        ("COUNT WHERE eq",    "SELECT COUNT(*) FROM events WHERE status = 1"),
        ("SUM WHERE gt",      "SELECT SUM(amount) FROM events WHERE level > 500"),
        ("COUNT WHERE AND",   "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
        ("AVG WHERE lt",      "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
        ("SUM WHERE neq",     "SELECT SUM(amount) FROM events WHERE status != 2"),
        ("GB status COUNT",   "SELECT status, COUNT(*) FROM events GROUP BY status"),
        ("GB status SUM",     "SELECT status, SUM(amount) FROM events GROUP BY status"),
        ("GB 2col COUNT",     "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"),
        ("GB 2col AVG",       "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
        ("GB filter SUM",     "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),
        ("GB 3col COUNT",     "SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id"),
        ("GB 3col SUM",       "SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id"),
        ("GB cat COUNT",      "SELECT category, COUNT(*) FROM events GROUP BY category"),
        ("GB cat SUM",        "SELECT category, SUM(amount) FROM events GROUP BY category"),
        ("GB cat+status",     "SELECT category, status, COUNT(*) FROM events GROUP BY category, status"),
        ("HAVING cnt>2M",     "SELECT status, COUNT(*) FROM events GROUP BY status HAVING COUNT(*) > 2000000"),
        ("HAVING sum",        "SELECT category, SUM(amount) FROM events GROUP BY category HAVING SUM(amount) > 500000"),
        ("COUNT DISTINCT uid","SELECT COUNT(DISTINCT user_id) FROM events"),
        ("COUNT DISTINCT cat","SELECT COUNT(DISTINCT category) FROM events"),
        ("TOP10 DESC",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
        ("TOP100 DESC",       "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
        ("TOP10 ASC",         "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
        ("TOP10 2key",        "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
        ("TOP5 OFFSET",       "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
        ("CARD uid<100",      "SELECT COUNT(*) FROM events WHERE user_id < 100"),
        ("CARD lvl between",  "SELECT COUNT(*) FROM events WHERE level >= 200 AND level <= 400"),
        ("CARD multi-or",     "SELECT COUNT(*) FROM events WHERE status = 0 OR status = 2"),
        ("APPROX_CD uid",     "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
        ("APPROX_PCT amt",    "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
        ("JOIN COUNT",        "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id"),
        ("JOIN SUM",          "SELECT SUM(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id"),
        ("JOIN GB tier",      "SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
        ("JOIN filtered",     "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2"),
        ("JOIN 2agg",         "SELECT u.tier, COUNT(*), AVG(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
        ("WIN rank amt",      "SELECT id, amount, RANK() OVER (ORDER BY amount DESC) AS rnk FROM events LIMIT 1000"),
        ("WIN rownum",        "SELECT id, status, ROW_NUMBER() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM events LIMIT 1000"),
        ("WIN running sum",   "SELECT id, amount, SUM(amount) OVER (PARTITION BY status ORDER BY id) AS running FROM events LIMIT 1000"),
        ("WIN lag",           "SELECT id, amount, LAG(amount, 1) OVER (ORDER BY id) AS prev FROM events LIMIT 1000"),
    ];

    // --- Cold pass: each query runs exactly once, decoded_cache empty ---
    eprintln!("Cold pass (first run, no warm-up)...");
    let mut cold: Vec<(&str, f64)> = Vec::new();
    for (label, sql) in queries {
        let t = Instant::now();
        let _ = db.execute_sql(sql);
        cold.push((label, t.elapsed().as_nanos() as f64 / 1000.0));
    }

    // --- Warm pass: 3 warm-up iterations then timed ---
    eprintln!("Warm pass (3 warm-up + timed)...");
    let mut warm: Vec<(&str, f64)> = Vec::new();
    for (label, sql) in queries {
        for _ in 0..3 { let _ = db.execute_sql(sql); }
        let iters = if label.contains("WIN rank") || label.contains("WIN rownum") { 5 }
                   else if label.contains("3col") || label.contains("2col") || label.contains("JOIN GB") || label.contains("JOIN 2agg") || label.contains("APPROX_PCT") { 20 }
                   else { 100 };
        let t = Instant::now();
        for _ in 0..iters { let _ = db.execute_sql(sql); }
        warm.push((label, t.elapsed().as_nanos() as f64 / iters as f64 / 1000.0));
    }

    // --- Output ---
    println!("# TurBoADB Cold-Start vs Warm Benchmark — 10M Events");
    println!();
    println!("**Rows**: {n} events + {n_users} users  ");
    println!("**Buffer**: 512 MB (all pages resident after insert, decoded_cache empty on cold)  ");
    println!();
    println!("| Query | Cold (µs) | Warm (µs) | Overhead |");
    println!("|---|---:|---:|---:|");
    for i in 0..queries.len() {
        let (label, _) = queries[i];
        let c = cold[i].1;
        let w = warm[i].1;
        let ratio = if w > 0.1 { c / w } else { 1.0 };
        let overhead = if ratio < 1.5 {
            format!("{:.1}×", ratio)
        } else if ratio < 5.0 {
            format!("**{:.1}×**", ratio)
        } else {
            format!("**{:.0}×**", ratio)
        };
        println!("| {} | {:>10.2} | {:>10.2} | {} |", label, c, w, overhead);
    }
}
