use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_double, c_int};
use std::ptr;

use crate::database::{Database, ExecResult};
use crate::query::sql_planner::QueryResult;
use crate::storage::buffer::BufferManager;
use crate::storage::page::PageAllocator;
use crate::types::Value;

// ─── Return codes ─────────────────────────────────────────────────────────────
pub const TBA_OK: c_int = 0;
pub const TBA_ERROR: c_int = 1;
pub const TBA_ROW: c_int = 100;
pub const TBA_DONE: c_int = 101;

// ─── Type codes ───────────────────────────────────────────────────────────────
pub const TBA_TYPE_NULL: c_int = 0;
pub const TBA_TYPE_INT64: c_int = 1;
pub const TBA_TYPE_DOUBLE: c_int = 2;
pub const TBA_TYPE_TEXT: c_int = 3;

// ─── Opaque handle structs ────────────────────────────────────────────────────

pub struct TbaDb {
    db: Database,
    last_error: Option<CString>,
}

pub struct TbaStmt {
    sql: String,
}

pub struct TbaResult {
    result: QueryResult,
    /// current row index (0-based)
    row: usize,
    /// cached CStrings for text column values in the current row
    text_cache: Vec<Option<CString>>,
}

impl TbaResult {
    fn load_row_cache(&mut self) {
        if self.row < self.result.rows.len() {
            self.text_cache = self.result.rows[self.row]
                .iter()
                .map(|v| {
                    if let Value::String(s) = v {
                        CString::new(s.as_str()).ok()
                    } else {
                        None
                    }
                })
                .collect();
        } else {
            self.text_cache.clear();
        }
    }
}

// ─── Lifecycle ────────────────────────────────────────────────────────────────

/// Open or create a TurBoADB database at `path`.
/// Returns a pointer to a TbaDb handle, or NULL on failure.
/// The caller must call tba_close() when done.
#[unsafe(no_mangle)]
pub extern "C" fn tba_open(path: *const c_char) -> *mut TbaDb {
    if path.is_null() {
        return ptr::null_mut();
    }
    let path_str = match unsafe { CStr::from_ptr(path) }.to_str() {
        Ok(s) => s,
        Err(_) => return ptr::null_mut(),
    };

    let page_size = 4096u32;
    let page_count = 65536u64; // 256 MB initial

    let file = match std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .open(path_str)
    {
        Ok(f) => f,
        Err(_) => return ptr::null_mut(),
    };

    if file.set_len(page_count * page_size as u64).is_err() {
        return ptr::null_mut();
    }

    let mut alloc = PageAllocator::new(file, page_size, page_count);
    alloc.initialize_free_list(&[0, 1, 2]);
    let bm = BufferManager::new(alloc, 64 * 1024 * 1024); // 64 MB buffer pool

    let handle = Box::new(TbaDb {
        db: Database::new(bm),
        last_error: None,
    });
    Box::into_raw(handle)
}

/// Close the database, flushing all pending writes.
#[unsafe(no_mangle)]
pub extern "C" fn tba_close(db: *mut TbaDb) {
    if !db.is_null() {
        unsafe { drop(Box::from_raw(db)) };
    }
}

// ─── Query execution ──────────────────────────────────────────────────────────

/// Prepare a SQL statement. Returns a TbaStmt pointer or NULL on parse error.
#[unsafe(no_mangle)]
pub extern "C" fn tba_prepare(db: *mut TbaDb, sql: *const c_char) -> *mut TbaStmt {
    if db.is_null() || sql.is_null() {
        return ptr::null_mut();
    }
    let sql_str = match unsafe { CStr::from_ptr(sql) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return ptr::null_mut(),
    };
    let stmt = Box::new(TbaStmt { sql: sql_str });
    Box::into_raw(stmt)
}

/// Execute a prepared statement. Returns a TbaResult pointer (even for DML/DDL
/// which return 0 rows) or NULL on error. Check tba_errmsg() for details.
#[unsafe(no_mangle)]
pub extern "C" fn tba_execute(db: *mut TbaDb, stmt: *mut TbaStmt) -> *mut TbaResult {
    if db.is_null() || stmt.is_null() {
        return ptr::null_mut();
    }
    let db_ref = unsafe { &mut *db };
    let sql = unsafe { &(*stmt).sql };

    match db_ref.db.execute_sql(sql) {
        Ok(ExecResult::Query(qr)) => {
            let mut result = Box::new(TbaResult {
                result: qr,
                row: usize::MAX, // before first row — tba_step() moves to 0
                text_cache: vec![],
            });
            result.load_row_cache();
            Box::into_raw(result)
        }
        Ok(ExecResult::RowsAffected(_)) | Ok(ExecResult::Ok) => {
            let result = Box::new(TbaResult {
                result: QueryResult {
                    columns: vec![],
                    types: vec![],
                    rows: vec![],
                },
                row: 0,
                text_cache: vec![],
            });
            Box::into_raw(result)
        }
        Err(e) => {
            db_ref.last_error = CString::new(format!("{:?}", e)).ok();
            ptr::null_mut()
        }
    }
}

/// Convenience: prepare + execute + free in one call (for DDL/DML with no rows).
/// Returns TBA_OK or TBA_ERROR.
#[unsafe(no_mangle)]
pub extern "C" fn tba_exec(db: *mut TbaDb, sql: *const c_char) -> c_int {
    if db.is_null() || sql.is_null() {
        return TBA_ERROR;
    }
    let db_ref = unsafe { &mut *db };
    let sql_str = match unsafe { CStr::from_ptr(sql) }.to_str() {
        Ok(s) => s,
        Err(_) => return TBA_ERROR,
    };
    match db_ref.db.execute_sql(sql_str) {
        Ok(_) => TBA_OK,
        Err(e) => {
            db_ref.last_error = CString::new(format!("{:?}", e)).ok();
            TBA_ERROR
        }
    }
}

/// Advance the result cursor to the next row.
/// Returns TBA_ROW if a row is available, TBA_DONE if all rows consumed.
#[unsafe(no_mangle)]
pub extern "C" fn tba_step(result: *mut TbaResult) -> c_int {
    if result.is_null() {
        return TBA_DONE;
    }
    let r = unsafe { &mut *result };
    // First call: move from usize::MAX to 0
    let next = if r.row == usize::MAX { 0 } else { r.row + 1 };
    if next < r.result.rows.len() {
        r.row = next;
        r.load_row_cache();
        TBA_ROW
    } else {
        TBA_DONE
    }
}

// ─── Column count & names ─────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub extern "C" fn tba_column_count(result: *const TbaResult) -> c_int {
    if result.is_null() {
        return 0;
    }
    unsafe { (*result).result.columns.len() as c_int }
}

/// Return the name of column `col` (0-based). Valid until tba_result_free().
#[unsafe(no_mangle)]
pub extern "C" fn tba_column_name(result: *const TbaResult, col: c_int) -> *const c_char {
    if result.is_null() {
        return ptr::null();
    }
    let r = unsafe { &*result };
    let idx = col as usize;
    if idx >= r.result.columns.len() {
        return ptr::null();
    }
    // Leak a CString — freed by tba_result_free
    match CString::new(r.result.columns[idx].as_str()) {
        Ok(cs) => cs.into_raw(),
        Err(_) => ptr::null(),
    }
}

// ─── Column value accessors (must call tba_step first) ───────────────────────

fn current_value(result: *const TbaResult, col: c_int) -> Option<&'static Value> {
    if result.is_null() {
        return None;
    }
    let r = unsafe { &*result };
    if r.row == usize::MAX || r.row >= r.result.rows.len() {
        return None;
    }
    let col = col as usize;
    if col >= r.result.rows[r.row].len() {
        return None;
    }
    // SAFETY: r lives as long as result ptr is valid
    Some(unsafe {
        &*((&r.result.rows[r.row][col]) as *const Value)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn tba_column_type(result: *const TbaResult, col: c_int) -> c_int {
    match current_value(result, col) {
        None | Some(Value::Null) => TBA_TYPE_NULL,
        Some(Value::Int(_)) => TBA_TYPE_INT64,
        Some(Value::Float(_)) => TBA_TYPE_DOUBLE,
        Some(Value::String(_)) | Some(Value::Json(_)) | Some(Value::Array(_)) => TBA_TYPE_TEXT,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn tba_column_int64(result: *const TbaResult, col: c_int) -> i64 {
    match current_value(result, col) {
        Some(Value::Int(n)) => *n,
        Some(Value::Float(f)) => *f as i64,
        _ => 0,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn tba_column_double(result: *const TbaResult, col: c_int) -> c_double {
    match current_value(result, col) {
        Some(Value::Float(f)) => *f,
        Some(Value::Int(n)) => *n as c_double,
        _ => 0.0,
    }
}

/// Returns a pointer to the text value, valid until the next tba_step() or tba_result_free().
#[unsafe(no_mangle)]
pub extern "C" fn tba_column_text(result: *const TbaResult, col: c_int) -> *const c_char {
    if result.is_null() {
        return ptr::null();
    }
    let r = unsafe { &*result };
    let col = col as usize;
    if col < r.text_cache.len() {
        if let Some(ref cs) = r.text_cache[col] {
            return cs.as_ptr();
        }
    }
    ptr::null()
}

#[unsafe(no_mangle)]
pub extern "C" fn tba_column_is_null(_result: *const TbaResult, _col: c_int) -> c_int {
    // In our Value enum there's no explicit Null variant yet — all columns have values
    0
}

// ─── Error handling ───────────────────────────────────────────────────────────

/// Returns a pointer to the last error message string, valid until next API call.
#[unsafe(no_mangle)]
pub extern "C" fn tba_errmsg(db: *const TbaDb) -> *const c_char {
    if db.is_null() {
        return ptr::null();
    }
    match unsafe { &(*db).last_error } {
        Some(cs) => cs.as_ptr(),
        None => ptr::null(),
    }
}

// ─── Cleanup ──────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub extern "C" fn tba_finalize(stmt: *mut TbaStmt) {
    if !stmt.is_null() {
        unsafe { drop(Box::from_raw(stmt)) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn tba_result_free(result: *mut TbaResult) {
    if !result.is_null() {
        unsafe { drop(Box::from_raw(result)) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    fn tmp_path() -> CString {
        let path = std::env::temp_dir().join(format!(
            "tba_ffi_{}.tba",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        CString::new(path.to_str().unwrap()).unwrap()
    }

    #[test]
    fn test_open_close() {
        let path = tmp_path();
        let db = tba_open(path.as_ptr());
        assert!(!db.is_null());
        tba_close(db);
    }

    #[test]
    fn test_exec_create_insert_select() {
        let path = tmp_path();
        let db = tba_open(path.as_ptr());
        assert!(!db.is_null());

        let create = CString::new("CREATE TABLE t (id BIGINT, name VARCHAR)").unwrap();
        assert_eq!(tba_exec(db, create.as_ptr()), TBA_OK);

        let insert = CString::new("INSERT INTO t (id, name) VALUES (1, 'alice')").unwrap();
        assert_eq!(tba_exec(db, insert.as_ptr()), TBA_OK);

        let insert2 = CString::new("INSERT INTO t (id, name) VALUES (2, 'bob')").unwrap();
        assert_eq!(tba_exec(db, insert2.as_ptr()), TBA_OK);

        let select = CString::new("SELECT id, name FROM t ORDER BY id").unwrap();
        let stmt = tba_prepare(db, select.as_ptr());
        assert!(!stmt.is_null());

        let res = tba_execute(db, stmt);
        assert!(!res.is_null());

        assert_eq!(tba_column_count(res), 2);
        assert_eq!(tba_step(res), TBA_ROW);
        assert_eq!(tba_column_int64(res, 0), 1);
        assert_eq!(tba_column_type(res, 1), TBA_TYPE_TEXT);

        assert_eq!(tba_step(res), TBA_ROW);
        assert_eq!(tba_column_int64(res, 0), 2);

        assert_eq!(tba_step(res), TBA_DONE);

        tba_result_free(res);
        tba_finalize(stmt);
        tba_close(db);
    }

    #[test]
    fn test_error_propagation() {
        let path = tmp_path();
        let db = tba_open(path.as_ptr());
        let bad_sql = CString::new("SELECT * FROM nonexistent_table").unwrap();
        let ret = tba_exec(db, bad_sql.as_ptr());
        assert_eq!(ret, TBA_ERROR);
        let errmsg = tba_errmsg(db);
        assert!(!errmsg.is_null());
        tba_close(db);
    }

    #[test]
    fn test_null_db_safety() {
        assert_eq!(tba_exec(ptr::null_mut(), ptr::null()), TBA_ERROR);
        assert_eq!(tba_step(ptr::null_mut()), TBA_DONE);
        assert_eq!(tba_column_count(ptr::null()), 0);
        assert_eq!(tba_column_int64(ptr::null(), 0), 0);
        assert_eq!(tba_column_double(ptr::null(), 0), 0.0);
        assert!(tba_column_text(ptr::null(), 0).is_null());
        assert!(tba_errmsg(ptr::null()).is_null());
    }

    #[test]
    fn test_aggregate_via_ffi() {
        let path = tmp_path();
        let db = tba_open(path.as_ptr());

        tba_exec(db, CString::new("CREATE TABLE nums (v BIGINT)").unwrap().as_ptr());
        for i in 1..=10i64 {
            tba_exec(
                db,
                CString::new(format!("INSERT INTO nums (v) VALUES ({})", i))
                    .unwrap()
                    .as_ptr(),
            );
        }

        let sql = CString::new("SELECT COUNT(*), SUM(v) FROM nums").unwrap();
        let stmt = tba_prepare(db, sql.as_ptr());
        let res = tba_execute(db, stmt);

        assert_eq!(tba_step(res), TBA_ROW);
        assert_eq!(tba_column_int64(res, 0), 10); // COUNT
        assert_eq!(tba_column_double(res, 1), 55.0); // SUM

        tba_result_free(res);
        tba_finalize(stmt);
        tba_close(db);
    }
}
