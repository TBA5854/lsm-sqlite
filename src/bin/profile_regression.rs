use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn bench(iters: u32, mut f: impl FnMut()) -> f64 {
    let t0 = Instant::now();
    for _ in 0..iters { f(); }
    t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0
}

fn main() {
    let path = "/tmp/tba_profile_reg.tba";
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
    let batch = 5_000;
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i},{},{},{},{:.1},'{}')", i%n_users, i%3, i%1000, (i%10000) as f64*0.1, categories[i%5]))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id,user_id,status,level,amount,category) VALUES {}", values.join(","))).unwrap();
    }
    let user_vals: Vec<String> = (0..n_users).map(|i| format!("({i},'u{i}',{})", i%5+1)).collect();
    db.execute_sql(&format!("INSERT INTO users (user_id,name,tier) VALUES {}", user_vals.join(","))).unwrap();

    let queries: &[(&str, &str, u32)] = &[
        // (label, sql, iters)
        // --- regressions ---
        ("GB status COUNT",   "SELECT status, COUNT(*) FROM events GROUP BY status", 200),
        ("HAVING cnt>2M",     "SELECT status, COUNT(*) FROM events GROUP BY status HAVING COUNT(*) > 2000000", 200),
        // --- losses ---
        ("GB 3col COUNT",     "SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id", 30),
        ("GB 3col SUM",       "SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id", 30),
        ("JOIN GB tier",      "SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier", 20),
        ("JOIN filtered",     "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2", 20),
        ("JOIN 2agg",         "SELECT u.tier, COUNT(*), AVG(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier", 20),
        ("APPROX_CD uid",     "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events", 30),
    ];

    // Warmup
    eprintln!("Warming...");
    for (_, sql, _) in queries {
        for _ in 0..5 { let _ = db.execute_sql(sql); }
    }

    // Phase breakdown: total, parse+bind, cache-load, kernel
    eprintln!("Profiling...\n");

    // col indices for needed_cols per query
    let load_specs: &[(&str, &[usize])] = &[
        ("GB status COUNT",   &[2]),           // status only
        ("HAVING cnt>2M",     &[2]),
        ("GB 3col COUNT",     &[2, 3, 1]),     // status, level, user_id
        ("GB 3col SUM",       &[2, 3, 1, 4]),  // + amount
        ("JOIN GB tier",      &[1]),            // left: user_id join key only (COUNT)
        ("JOIN filtered",     &[1, 2]),         // left: user_id, status
        ("JOIN 2agg",         &[1, 4]),         // left: user_id, amount
        ("APPROX_CD uid",     &[1]),            // user_id
    ];

    println!("# Loss & Regression Profile — 10M rows\n");
    println!("| Query | Total µs | Parse/Bind µs | Cache load µs | Kernel µs | Kernel% |");
    println!("|---|---:|---:|---:|---:|---:|");

    for (label, sql, iters) in queries {
        let total = bench(*iters, || { let _ = db.execute_sql(sql); });

        let pb = bench(*iters, || {
            use lsm::query::sql_parser::SqlParser;
            use lsm::query::binder::Binder;
            let mut p = SqlParser::new(sql).unwrap();
            let stmt = p.parse().unwrap();
            let snap = db.snapshot();
            let b = Binder::new(snap);
            let _ = b.bind(stmt);
        });

        let load_cols = load_specs.iter().find(|(l, _)| l == label).map(|(_, c)| *c).unwrap_or(&[]);
        let load = if !load_cols.is_empty() {
            bench(*iters, || {
                let _ = db.load_table_as_datachunks_projected("events", Some(load_cols));
            })
        } else { 0.0 };

        let kernel = (total - pb - load).max(0.0);
        let kpct = kernel / total * 100.0;
        println!("| {label} | {total:.0} | {pb:.1} | {load:.0} | {kernel:.0} | {kpct:.0}% |");
    }

    println!("\n## Cache load detail (events table, hot)\n");
    println!("| Cols loaded | Load µs | MB equiv |");
    println!("|---|---:|---:|");

    let col_load_tests: &[(&str, &[usize], f64)] = &[
        ("status only [bw=2]",          &[2],          2.5),
        ("status+level+user_id [i64]",   &[2, 3, 1],    78.0 * 3.0),
        ("all 5 int/float cols",         &[0,1,2,3,4],  78.0 * 5.0),
    ];
    for (label, cols, mb) in col_load_tests {
        let t = bench(200, || {
            let _ = db.load_table_as_datachunks_projected("events", Some(cols));
        });
        println!("| {label} | {t:.0} | ~{mb:.0} MB |");
    }

    println!("\n## PackedInt probe check (status column)\n");
    // Verify PackedInt is being used: compare direct load timing vs i64 scan timing
    // If cached as PackedInt (bw=2): 2.5MB read. If i64: 78MB read.
    // 2.5MB @ ~40GB/s L3 = ~62µs. 78MB @ ~40GB/s L3 = ~1950µs.
    // So load time tells us the encoding.
    let status_load = bench(500, || {
        let _ = db.load_table_as_datachunks_projected("events", Some(&[2]));
    });
    let expected_packed_mb = 2.5f64;
    let expected_i64_mb = 78.0f64;
    let implied_mb = status_load * 40.0; // ~40GB/s for L3 bandwidth
    println!("Status col load: {status_load:.1}µs");
    println!("Implied data read @ 40GB/s L3: {implied_mb:.0}MB");
    println!("PackedInt expected: ~{expected_packed_mb:.0}MB ({:.0}µs @ 40GB/s)", expected_packed_mb / 40.0 * 1_000_000.0 / 1_000.0);
    println!("i64 expected: ~{expected_i64_mb:.0}MB ({:.0}µs @ 40GB/s)", expected_i64_mb / 40.0 * 1_000_000.0 / 1_000.0);
    println!();
    if implied_mb < 15.0 {
        println!("→ PackedInt path IS hitting (cache reads ~{implied_mb:.0}MB)");
    } else {
        println!("→ PackedInt path NOT hitting — falling to i64 ({implied_mb:.0}MB scan)");
        println!("  Root cause: cache stores i64, as_packed_int() returns None");
    }

    println!("\n## JOIN phase breakdown\n");
    // For JOINs: time just the right-table build vs total to find bottleneck
    // Proxy: right-table load = users table load
    let right_load = bench(100, || {
        let _ = db.load_table_as_datachunks_projected("users", None);
    });
    let join_filtered_total = bench(20, || {
        let _ = db.execute_sql("SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2");
    });
    let join_gb_total = bench(20, || {
        let _ = db.execute_sql("SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier");
    });
    let left_probe_filtered = (join_filtered_total - right_load - pb_base(&mut db, "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2")).max(0.0);
    let left_probe_gb = (join_gb_total - right_load - pb_base(&mut db, "SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier")).max(0.0);

    println!("| Phase | JOIN filtered | JOIN GB tier |");
    println!("|---|---:|---:|");
    println!("| Right-table build (users, 10K rows) | {right_load:.0}µs | {right_load:.0}µs |");
    println!("| Left probe + agg (10M rows) | {left_probe_filtered:.0}µs | {left_probe_gb:.0}µs |");
    println!("| Total | {join_filtered_total:.0}µs | {join_gb_total:.0}µs |");
    println!("| DuckDB total | 15,457µs | 13,614µs |");
    println!();
    println!("DuckDB advantage: parallel probe with filter pushed into scan layer,");
    println!("hash table built from compressed data, SIMD equality check.");

    let _ = std::fs::remove_file(path);
}

fn pb_base(db: &mut Database, sql: &str) -> f64 {
    let iters = 20u32;
    let t0 = Instant::now();
    for _ in 0..iters {
        use lsm::query::sql_parser::SqlParser;
        use lsm::query::binder::Binder;
        let mut p = SqlParser::new(sql).unwrap();
        let stmt = p.parse().unwrap();
        let snap = db.snapshot();
        let b = Binder::new(snap);
        let _ = b.bind(stmt);
    }
    t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0
}
