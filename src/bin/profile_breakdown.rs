/// Per-query execution phase breakdown for all benchmark queries.
/// Outputs markdown to stdout — append to results/query_profile.md
///
/// For each query measures independently:
///   Parse | Bind | Load (projected cols, hot cache) | Execute kernel (full - parse - bind - load)
use lsm::database::Database;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

struct QueryDef {
    label:    &'static str,
    sql:      &'static str,
    proj_cols: &'static [usize], // columns actually read by this query
    iters:    usize,
}

fn main() {
    let queries: &[QueryDef] = &[
        QueryDef { label: "COUNT WHERE eq",   sql: "SELECT COUNT(*) FROM events WHERE status = 1",                                        proj_cols: &[2],       iters: 200 },
        QueryDef { label: "SUM WHERE gt",     sql: "SELECT SUM(amount) FROM events WHERE level > 500",                                    proj_cols: &[3,4],     iters: 200 },
        QueryDef { label: "COUNT WHERE AND",  sql: "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200",                        proj_cols: &[2,3],     iters: 200 },
        QueryDef { label: "AVG WHERE lt",     sql: "SELECT AVG(amount) FROM events WHERE user_id < 1000",                                 proj_cols: &[1,4],     iters: 200 },
        QueryDef { label: "SUM WHERE neq",    sql: "SELECT SUM(amount) FROM events WHERE status != 2",                                    proj_cols: &[2,4],     iters: 200 },
        QueryDef { label: "GB status COUNT",  sql: "SELECT status, COUNT(*) FROM events GROUP BY status",                                 proj_cols: &[2],       iters: 200 },
        QueryDef { label: "GB status SUM",    sql: "SELECT status, SUM(amount) FROM events GROUP BY status",                              proj_cols: &[2,4],     iters: 200 },
        QueryDef { label: "GB 2col COUNT",    sql: "SELECT status, level, COUNT(*) FROM events GROUP BY status, level",                   proj_cols: &[2,3],     iters: 100 },
        QueryDef { label: "GB 2col AVG",      sql: "SELECT status, level, AVG(amount) FROM events GROUP BY status, level",                proj_cols: &[2,3,4],   iters: 100 },
        QueryDef { label: "GB filter SUM",    sql: "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status",            proj_cols: &[2,3,4],   iters: 200 },
        QueryDef { label: "TOP10 DESC",       sql: "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10",                         proj_cols: &[0,4],     iters: 200 },
        QueryDef { label: "TOP100 DESC",      sql: "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100",                        proj_cols: &[0,4],     iters: 200 },
        QueryDef { label: "TOP10 ASC",        sql: "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10",                          proj_cols: &[0,4],     iters: 200 },
        QueryDef { label: "TOP10 2key",       sql: "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10",       proj_cols: &[0,2,3],   iters: 100 },
        QueryDef { label: "TOP5 OFFSET",      sql: "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10",               proj_cols: &[0,4],     iters: 200 },
        QueryDef { label: "APPROX_CD",        sql: "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events",                                   proj_cols: &[1],       iters: 100 },
        QueryDef { label: "APPROX_PCT",       sql: "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events",                                  proj_cols: &[4],       iters: 100 },
    ];

    // ── build DB ──────────────────────────────────────────────────────────────
    let path = "/tmp/tba_profile_breakdown.tba";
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
            .map(|i| format!("({i},{},{},{},{:.1})", i%10000, i%3, i%1000, (i%10000) as f64*0.1))
            .collect();
        db.execute_sql(&format!("INSERT INTO events (id,user_id,status,level,amount) VALUES {}", vals.join(","))).unwrap();
    }
    eprintln!("Insert done. Warming all queries...");
    for q in queries { for _ in 0..8 { let _ = db.execute_sql(q.sql); } }

    // ── measure ───────────────────────────────────────────────────────────────
    struct Row { label: String, parse_us: f64, bind_us: f64, load_us: f64, full_us: f64 }
    let mut rows: Vec<Row> = Vec::new();

    for q in queries {
        eprintln!("  profiling: {}", q.label);
        let it = q.iters as f64;

        // Parse
        let t0 = Instant::now();
        for _ in 0..q.iters {
            let _ = lsm::query::sql_parser::SqlParser::new(q.sql).unwrap().parse().unwrap();
        }
        let parse_us = t0.elapsed().as_nanos() as f64 / it / 1000.0;

        // Bind (parse inside, subtract parse)
        let t0 = Instant::now();
        for _ in 0..q.iters {
            let stmt = lsm::query::sql_parser::SqlParser::new(q.sql).unwrap().parse().unwrap();
            let snap = db.snapshot();
            let _ = lsm::query::binder::Binder::new(snap).bind(stmt).unwrap();
        }
        let pb_us  = t0.elapsed().as_nanos() as f64 / it / 1000.0;
        let bind_us = (pb_us - parse_us).max(0.0);

        // Load projected columns (hot cache)
        let proj: Vec<usize> = q.proj_cols.to_vec();
        let t0 = Instant::now();
        for _ in 0..q.iters {
            let _ = db.load_table_as_datachunks_projected("events", Some(&proj));
        }
        let load_us = t0.elapsed().as_nanos() as f64 / it / 1000.0;

        // Full execution
        let t0 = Instant::now();
        for _ in 0..q.iters { let _ = db.execute_sql(q.sql); }
        let full_us = t0.elapsed().as_nanos() as f64 / it / 1000.0;

        rows.push(Row { label: q.label.to_string(), parse_us, bind_us, load_us, full_us });
    }

    // ── print markdown ────────────────────────────────────────────────────────
    let ts = unix_now();
    println!("# Query Execution Phase Breakdown — 10M Rows");
    println!();
    println!("**Date**: {} (unix {})", rough_date(ts), ts);
    println!("**Rows**: 10,000,000  **Buffer**: 512 MB");
    println!();
    println!("Columns: `id(0) user_id(1) status(2) level(3) amount(4)`");
    println!();
    println!("**Phases**:");
    println!("- **Parse** — SQL text → AST");
    println!("- **Bind** — AST → logical plan (catalog lookups, type resolution)");
    println!("- **Load** — decode projected columns from pages into DataChunks (hot buffer cache)");
    println!("- **Kernel** — actual computation (filter / aggregate / sort / merge) on loaded chunks");
    println!("- **Total** — end-to-end wall time per query");
    println!();

    for r in &rows {
        let kernel_us = (r.full_us - r.parse_us - r.bind_us - r.load_us).max(0.0);
        let total     = r.full_us;
        let pct = |v: f64| if total > 0.0 { format!("{:.1}%", v / total * 100.0) } else { "—".into() };

        println!("## {}", r.label);
        println!();
        println!("| Phase  | µs | % of total |");
        println!("|--------|---:|----------:|");
        println!("| Parse  | {:>8.1} | {} |", r.parse_us,  pct(r.parse_us));
        println!("| Bind   | {:>8.1} | {} |", r.bind_us,   pct(r.bind_us));
        println!("| Load   | {:>8.1} | {} |", r.load_us,   pct(r.load_us));
        println!("| Kernel | {:>8.1} | {} |", kernel_us,   pct(kernel_us));
        println!("| **Total** | **{:>8.1}** | 100% |", total);
        println!();
    }

    // Summary table
    println!("## Summary Table");
    println!();
    println!("| Query | Parse µs | Bind µs | Load µs | Kernel µs | Total µs | Load% | Kernel% |");
    println!("|-------|---:|---:|---:|---:|---:|---:|---:|");
    for r in &rows {
        let kernel_us = (r.full_us - r.parse_us - r.bind_us - r.load_us).max(0.0);
        let total     = r.full_us;
        let load_pct   = if total > 0.0 { r.load_us / total * 100.0 } else { 0.0 };
        let kernel_pct = if total > 0.0 { kernel_us / total * 100.0 } else { 0.0 };
        println!("| {} | {:.1} | {:.1} | {:.1} | {:.1} | {:.1} | {:.0}% | {:.0}% |",
            r.label, r.parse_us, r.bind_us, r.load_us, kernel_us, total, load_pct, kernel_pct);
    }
    println!();

    let _ = std::fs::remove_file(path);
}

fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
}

fn rough_date(ts: u64) -> String {
    let days = ts / 86400;
    let y = 1970 + days * 400 / 146097;
    format!("{}-xx-xx", y)
}
