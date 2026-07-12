use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn bench_us(iters: u32, mut f: impl FnMut()) -> f64 {
    let t0 = Instant::now();
    for _ in 0..iters { f(); }
    t0.elapsed().as_nanos() as f64 / iters as f64 / 1000.0
}

struct QueryDef {
    label: &'static str,
    sql:   &'static str,
    proj_cols: &'static [usize],
    iters: u32,
}

fn main() {
    let queries = [
        QueryDef {
            label: "WIN rank amt",
            sql: "SELECT id, amount, RANK() OVER (ORDER BY amount DESC) AS rnk FROM events LIMIT 1000",
            proj_cols: &[0, 4],
            iters: 150,
        },
        QueryDef {
            label: "WIN rownum",
            sql: "SELECT id, status, ROW_NUMBER() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM events LIMIT 1000",
            proj_cols: &[0, 2, 4],
            iters: 150,
        },
    ];

    let path = "/tmp/tba_profile_windows.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 10_000_000usize;
    let page_count = ((n as u64 * 50) / 4096 + 1).max(500_000);
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, 512 * 1024 * 1024));
    db.execute_sql("CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE)").unwrap();

    eprintln!("Inserting {n} rows...");
    for chunk_start in (0..n).step_by(10_000) {
        let end = (chunk_start + 10_000).min(n);
        let vals: Vec<String> = (chunk_start..end)
            .map(|i| format!("({i},{},{},{},{:.1})", i % 10000, i % 3, i % 1000, (i % 10000) as f64 * 0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id,user_id,status,level,amount) VALUES {}", vals.join(","))).unwrap();
    }

    eprintln!("Warming...");
    for q in &queries {
        for _ in 0..8 {
            let _ = db.execute_sql(q.sql);
        }
    }

    println!("# Window Phase Breakdown — 10M Rows");
    println!();
    println!("**Columns**: `id(0) user_id(1) status(2) level(3) amount(4)`");
    println!();
    println!("| Query | Parse+Bind µs | Load µs | Total µs | Kernel µs | Kernel% |");
    println!("|---|---:|---:|---:|---:|---:|");

    for q in &queries {
        eprintln!("profiling: {}", q.label);

        let parse_bind = bench_us(q.iters, || {
            let mut parser = lsm::query::sql_parser::SqlParser::new(q.sql).unwrap();
            let stmt = parser.parse().unwrap();
            let snap = db.snapshot();
            let _ = lsm::query::binder::Binder::new(snap).bind(stmt).unwrap();
        });

        let proj: Vec<usize> = q.proj_cols.to_vec();
        let load = bench_us(q.iters, || {
            let _ = db.load_table_as_datachunks_projected("events", Some(&proj));
        });

        let total = bench_us(q.iters, || { let _ = db.execute_sql(q.sql); });
        let kernel = (total - parse_bind - load).max(0.0);
        let kpct = if total > 0.0 { kernel / total * 100.0 } else { 0.0 };
        println!("| {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.0}% |", q.label, parse_bind, load, total, kernel, kpct);
    }

    let _ = std::fs::remove_file(path);
}
