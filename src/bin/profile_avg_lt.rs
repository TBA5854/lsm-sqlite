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
    let path = "/tmp/tba_avg_lt.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
    let page_count = ((n as u64 * 50) / 4096 + 1).max(500_000);
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, 512 << 20));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();

    eprint!("Inserting... ");
    for chunk_start in (0..n).step_by(10_000) {
        let end = (chunk_start + 10_000).min(n);
        let values: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i},{},{},{},{:.1})", i%10000, i%3, i%1000, (i%10000) as f64*0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events VALUES {}", values.join(","))).unwrap();
    }
    eprintln!("done");

    let variants = [
        ("AVG WHERE user_id<1000 (10%)",  "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
        ("AVG WHERE user_id<5000 (50%)",  "SELECT AVG(amount) FROM events WHERE user_id < 5000"),
        ("AVG WHERE level<500    (50%)",  "SELECT AVG(amount) FROM events WHERE level < 500"),
        ("AVG WHERE status<2     (67%)",  "SELECT AVG(amount) FROM events WHERE status < 2"),
        ("COUNT WHERE user_id<1000",      "SELECT COUNT(*) FROM events WHERE user_id < 1000"),
        ("SUM(amount) no filter",         "SELECT SUM(amount) FROM events"),
        ("SUM WHERE user_id<1000",        "SELECT SUM(amount) FROM events WHERE user_id < 1000"),
        ("COUNT(*) no filter",            "SELECT COUNT(*) FROM events"),
    ];

    eprintln!("Warming...");
    for (_, sql) in &variants {
        for _ in 0..10 { let _ = db.execute_sql(sql); }
    }

    let iters = 500u32;
    println!("{:<40} {:>10}", "Query", "TurBoADB µs");
    println!("{}", "-".repeat(52));
    for (label, sql) in &variants {
        let us = bench(iters, || { let _ = db.execute_sql(sql); });
        println!("{:<40} {:>10.0}", label, us);
    }

    // Rayon thread count effect
    println!("\n--- Rayon thread count effect on AVG WHERE lt ---");
    let sql = "SELECT AVG(amount) FROM events WHERE user_id < 1000";
    // Just measure current thread count
    let us = bench(iters, || { let _ = db.execute_sql(sql); });
    let nthreads = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0);
    println!("  Current ({nthreads} logical CPUs): {us:.0} µs");

    // Estimated per-thread work
    let n_chunks = 4883usize;
    println!("\n--- Per-chunk analysis ---");
    println!("  Chunks: {n_chunks}");
    println!("  Rows/chunk: ~{}", n / n_chunks);
    println!("  Bytes/chunk (user_id+amount): ~{} KB", (n / n_chunks * 16) / 1024);
    println!("  Total data read: ~{} MB", n_chunks * (n / n_chunks) * 16 / 1024 / 1024);
    println!("  At 40 GB/s DRAM: theoretical min = {:.1} ms",
        (n_chunks * (n / n_chunks) * 16) as f64 / (40e9 / 1000.0));
    println!("  Measured: {:.1} ms", us / 1000.0);

    let _ = std::fs::remove_file(path);
}
