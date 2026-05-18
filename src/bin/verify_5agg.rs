use lsm::database::{Database, ExecResult};
use lsm::storage::buffer::BufferManager;
use lsm::storage::page::PageAllocator;

fn main() {
    let path = "/tmp/tba_verify.tba";
    let _ = std::fs::remove_file(path);
    let file = std::fs::File::options().read(true).write(true).create(true).open(path).unwrap();
    let n = 100usize;
    let page_count = 8192u64;
    let buffer_bytes = 4096 * 1024;
    file.set_len(page_count * 4096).unwrap();
    let mut alloc = PageAllocator::new(file, 4096, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let mut db = Database::new(BufferManager::new(alloc, buffer_bytes));
    db.execute_sql("CREATE TABLE t (a BIGINT, b DOUBLE)").unwrap();

    // Insert known values: a=1..100, b=1.0..100.0
    let values: Vec<String> = (1..=n)
        .map(|i| format!("({}, {:.1})", i, i as f64))
        .collect();
    db.execute_sql(&format!("INSERT INTO t (a, b) VALUES {}", values.join(", "))).unwrap();

    // Expected: COUNT=100, SUM(b)=5050.0, AVG(a)=50.5, MIN(b)=1.0, MAX(b)=100.0
    let result = db.execute_sql("SELECT COUNT(*), SUM(b), AVG(a), MIN(b), MAX(b) FROM t").unwrap();
    if let ExecResult::Query(qr) = result {
        println!("Columns: {:?}", qr.columns);
        println!("Row: {:?}", qr.rows[0]);

        let count = &qr.rows[0][0];
        let sum = &qr.rows[0][1];
        let avg = &qr.rows[0][2];
        let min = &qr.rows[0][3];
        let max = &qr.rows[0][4];

        assert_eq!(count, &lsm::types::Value::Int(100), "COUNT mismatch");
        match sum {
            lsm::types::Value::Float(v) => assert!((v - 5050.0).abs() < 0.01, "SUM mismatch: {}", v),
            other => panic!("SUM type mismatch: {:?}", other),
        }
        match avg {
            lsm::types::Value::Float(v) => assert!((v - 50.5).abs() < 0.01, "AVG mismatch: {}", v),
            other => panic!("AVG type mismatch: {:?}", other),
        }
        match min {
            lsm::types::Value::Float(v) => assert!((v - 1.0).abs() < 0.01, "MIN mismatch: {}", v),
            other => panic!("MIN type mismatch: {:?}", other),
        }
        match max {
            lsm::types::Value::Float(v) => assert!((v - 100.0).abs() < 0.01, "MAX mismatch: {}", v),
            other => panic!("MAX type mismatch: {:?}", other),
        }
        println!("ALL CORRECT!");
    }
    let _ = std::fs::remove_file(path);
}
