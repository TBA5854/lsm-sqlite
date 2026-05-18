use lsm::database::Database;
use lsm::query::binder::Binder;
use lsm::query::sql_parser::SqlParser;
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;
use std::time::Instant;

fn make_db(rows: usize) -> Database {
    let path = std::env::temp_dir().join(format!("trace_{rows}.tba"));
    let _ = std::fs::remove_file(&path);
    let pages = ((rows as u64 * 40 * 8) / 4096 + 1).max(4096);
    let buf = (pages as usize * 4096).min(128*1024*1024).max(4096*1024);
    let file = std::fs::File::options().read(true).write(true).create(true).open(&path).unwrap();
    file.set_len(pages * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, pages);
    alloc.initialize_free_list(&[0,1,2]);
    Database::new(BufferManager::new(alloc, buf))
}

fn populate(db: &mut Database, rows: usize) {
    db.execute_sql("CREATE TABLE t (id BIGINT, v DOUBLE)").unwrap();
    for start in (0..rows).step_by(100) {
        let end = (start+100).min(rows);
        let vals: Vec<String> = (start..end).map(|i| format!("({i},{i}.0)")).collect();
        db.execute_sql(&format!("INSERT INTO t (id,v) VALUES {}", vals.join(","))).unwrap();
    }
}

fn med(mut v: Vec<u64>) -> u64 { v.sort_unstable(); v[v.len()/2] }
fn t<F: FnMut()->u64>(mut f: F, n: usize) -> u64 { med((0..n).map(|_| f()).collect()) }

fn main() {
    println!("{:>8}  {:>8}  {:>10}  {:>12}  {:>10}  {:>10}",
        "rows","groups","parse+bind","catalog.iter","snapshot","full_exec");
    println!("{}", "─".repeat(70));

    for &rows in &[1000usize, 5000, 10_000, 50_000, 100_000] {
        let mut db = make_db(rows);
        populate(&mut db, rows);
        for _ in 0..50 { db.execute_sql("SELECT COUNT(*) FROM t").unwrap(); }

        let n_groups = db.catalog().get_table("t").map(|t| t.row_groups.len()).unwrap_or(0);

        let t_parse = t(|| {
            let t0 = Instant::now();
            let mut p = SqlParser::new("SELECT COUNT(*) FROM t").unwrap();
            let stmt = p.parse().unwrap();
            let snap = db.catalog().snapshot(0);
            Binder::new(snap).bind(stmt).unwrap();
            t0.elapsed().as_micros() as u64
        }, 200);

        let t_iter = t(|| {
            let t0 = Instant::now();
            let meta = db.catalog().get_table("t").unwrap();
            let _: u64 = meta.row_groups.iter().map(|rg| rg.row_count).sum();
            t0.elapsed().as_micros() as u64
        }, 200);

        let t_snap = t(|| {
            let t0 = Instant::now();
            let _ = db.catalog().snapshot(0);
            t0.elapsed().as_micros() as u64
        }, 200);

        let t_full = t(|| {
            let t0 = Instant::now();
            db.execute_sql("SELECT COUNT(*) FROM t").unwrap();
            t0.elapsed().as_micros() as u64
        }, 200);

        println!("{rows:>8}  {n_groups:>8}  {t_parse:>9}µs  {t_iter:>11}µs  {t_snap:>9}µs  {t_full:>9}µs");
    }
}
