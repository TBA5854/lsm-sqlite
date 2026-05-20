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
    let path = "/tmp/tba_diag_packed.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
    let page_count = ((n as u64 * 60) / 4096 + 1).max(600_000);
    let buffer_bytes = 512 * 1024 * 1024;
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE, category VARCHAR)").unwrap();

    eprintln!("Inserting...");
    let batch = 5_000;
    let cats = ["alpha", "beta", "gamma", "delta", "epsilon"];
    for chunk_start in (0..n).step_by(batch) {
        let end = (chunk_start + batch).min(n);
        let vals: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i},{},{},{},{:.1},'{}')", i%10000, i%3, i%1000, (i%10000) as f64*0.1, cats[i%5]))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id,user_id,status,level,amount,category) VALUES {}", vals.join(","))).unwrap();
    }

    // Warmup: run the query 5× to populate cache
    eprintln!("Warming...");
    for _ in 0..5 {
        let _ = db.execute_sql("SELECT status, COUNT(*) FROM events GROUP BY status");
    }

    // Verify cache encoding
    let (chunks, _) = db.load_table_as_datachunks_projected("events", Some(&[2])).unwrap();
    let col2 = chunks[0].column(2);
    println!("After warmup, status col (idx 2): packed={} i64={}",
        col2.as_packed_int().map_or("None".into(), |(_, bw, _, _)| format!("bw={bw}")),
        col2.as_i64_slice().map_or("None".into(), |s| format!("len={}", s.len())),
    );

    // Time the queries
    let gb_count  = bench(200, || { let _ = db.execute_sql("SELECT status, COUNT(*) FROM events GROUP BY status"); });
    let gb_sum    = bench(200, || { let _ = db.execute_sql("SELECT status, SUM(amount) FROM events GROUP BY status"); });
    let having    = bench(200, || { let _ = db.execute_sql("SELECT status, COUNT(*) FROM events GROUP BY status HAVING COUNT(*) > 2000000"); });
    // Baseline: load only the status column (Arc clone + project overhead)
    let load_only = bench(200, || { let _ = db.load_table_as_datachunks_projected("events", Some(&[2])); });

    println!("GB status COUNT:  {gb_count:.0}µs");
    println!("GB status SUM:    {gb_sum:.0}µs");
    println!("HAVING cnt>2M:    {having:.0}µs");
    println!("load+project only:{load_only:.0}µs  (Arc clone + DataChunk projection overhead)");
    println!("kernel for COUNT: {:.0}µs  (total - load)", (gb_count - load_only).max(0.0));
    println!("kernel for SUM:   {:.0}µs", (gb_sum - load_only).max(0.0));

    // Now force i64 path by loading all columns (forces cache to have mixed content)
    // then check if COUNT takes longer
    println!("\nForcing full-column load to compare paths...");
    let _ = db.load_table_as_datachunks_projected("events", None);
    let (all_chunks, _) = db.load_table_as_datachunks_projected("events", None).unwrap();
    let col2_full = all_chunks[0].column(2);
    println!("Full-load, status col: packed={} i64={}",
        col2_full.as_packed_int().map_or("None".into(), |(_, bw, _, _)| format!("bw={bw}")),
        col2_full.as_i64_slice().map_or("None".into(), |s| format!("len={}", s.len())),
    );
    let gb_count_full = bench(200, || { let _ = db.execute_sql("SELECT status, COUNT(*) FROM events GROUP BY status"); });
    println!("GB status COUNT (after full load): {gb_count_full:.0}µs");

    let _ = std::fs::remove_file(path);
}
