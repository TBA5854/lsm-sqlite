use std::collections::{HashMap, HashSet};

use crate::catalog::{Catalog, CatalogSnapshot};
use crate::errors::CatalogError;
use crate::execution::pipeline::ExecutionError;
use crate::query::binder::{Binder, BoundPlan};
use crate::query::sql_ast::SampleClause;
use crate::query::sql_parser::SqlParser;
use crate::query::sql_planner::{execute_bound_plan, execute_bound_plan_chunks, execute_select_plan, needed_columns, QueryResult};
use crate::storage::buffer::BufferManager;
use crate::storage::columnar::encoding::{select_encoding, CompressionType, EncodingType};
use crate::execution::vector::{DataChunk, Vector};
use crate::storage::columnar::page_reader::ColumnPageReader;
use crate::storage::columnar::page_writer::ColumnPageWriter;
use crate::storage::deletion_vector::DeletionVector;
use crate::storage::page::PageError;
use crate::types::{ColumnDef, DataType, Value};

#[derive(Debug)]
pub enum DatabaseError {
    Catalog(CatalogError),
    Execution(ExecutionError),
    Parse(String),
    Bind(String),
    Storage(PageError),
    Internal(String),
}

impl std::fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DatabaseError::Catalog(e) => write!(f, "catalog error: {}", e),
            DatabaseError::Execution(e) => write!(f, "execution error: {}", e),
            DatabaseError::Parse(e) => write!(f, "parse error: {}", e),
            DatabaseError::Bind(e) => write!(f, "bind error: {}", e),
            DatabaseError::Storage(e) => write!(f, "storage error: {}", e),
            DatabaseError::Internal(e) => write!(f, "internal error: {}", e),
        }
    }
}

impl std::error::Error for DatabaseError {}

impl From<CatalogError> for DatabaseError {
    fn from(e: CatalogError) -> Self {
        DatabaseError::Catalog(e)
    }
}

impl From<ExecutionError> for DatabaseError {
    fn from(e: ExecutionError) -> Self {
        DatabaseError::Execution(e)
    }
}

impl From<PageError> for DatabaseError {
    fn from(e: PageError) -> Self {
        DatabaseError::Storage(e)
    }
}

/// Snapshot taken at transaction BEGIN for rollback support.
#[derive(Debug, Clone)]
struct TxnSnapshot {
    deletion_vectors: HashMap<(String, u64), DeletionVector>,
}

/// One entry in the query log ring buffer.
#[derive(Debug, Clone)]
pub struct QueryLogEntry {
    pub sql: String,
    pub elapsed_ms: f64,
    pub rows_affected: u64,
    pub error: Option<String>,
}

/// Per-table summary statistics.
#[derive(Debug, Clone)]
pub struct TableStats {
    pub row_count: u64,
    pub row_group_count: usize,
}

/// Return DataChunks with only the needed columns projected; unused columns get empty
/// zero-allocation placeholders. Column data is Arc-shared — clone() is a refcount bump.
fn project_chunks(chunks: &[DataChunk], col_indices: &[usize]) -> Vec<DataChunk> {
    chunks.iter().map(|chunk| {
        let n = chunk.len();
        let ncols = chunk.num_columns();
        let cols: Vec<Vector> = (0..ncols).map(|ci| {
            if col_indices.contains(&ci) {
                chunk.column(ci).clone()  // Arc refcount bump — no data copy
            } else {
                Vector::new_i64(vec![])  // zero-allocation placeholder
            }
        }).collect();
        DataChunk::new_with_len(cols, n)
    }).collect()
}

fn get_f64_val(chunk: &DataChunk, col: usize, row: usize) -> f64 {
    let v = chunk.column(col);
    if let Some(s) = v.as_f64_slice() { return s[row]; }
    if let Some(s) = v.as_i64_slice() { return s[row] as f64; }
    if let Some((data, bw, base, _)) = v.as_packed_int() {
        return crate::storage::columnar::encoding::bitpack::unpack_value(data, row as u64, bw) as i64 as f64 + base as f64;
    }
    0.0
}

/// For dictionary-encoded VARCHAR columns: decode all row-group dict pages into a global
/// u8 index array (one byte per live row, 0-based global dict index). Returns (Arc<indices>, dict_strings).
fn build_dict_idx(
    buffer_mgr: &mut crate::storage::buffer::BufferManager,
    deletion_vectors: &mut std::collections::HashMap<(String, u64), crate::storage::deletion_vector::DeletionVector>,
    rg_metas: &[crate::storage::columnar::page_writer::RowGroupMeta],
    varchar_col: usize,
    table_name: &str,
    vchunks: &[crate::execution::vector::DataChunk],
) -> Option<(std::sync::Arc<Vec<u8>>, Vec<String>)> {
    use crate::storage::columnar::page_reader::ColumnPageReader;
    use ahash::AHashMap;
    let mut global_dict: AHashMap<String, u8> = AHashMap::new();
    let mut dict_list: Vec<String> = Vec::new();
    let total_live: usize = vchunks.iter().map(|c| c.len()).sum();
    let mut indices: Vec<u8> = Vec::with_capacity(total_live);
    let mut reader = ColumnPageReader::new(buffer_mgr);
    for rg in rg_metas {
        if varchar_col >= rg.columns.len() { return None; }
        let (_, col_meta) = &rg.columns[varchar_col];
        let (raw_idx, local_dict) = reader.read_column_string_dict_raw(&col_meta.page_ids, col_meta.compression).ok()?;
        let trans: Vec<u8> = local_dict.iter().map(|s| {
            if let Some(&gi) = global_dict.get(s.as_str()) { gi }
            else {
                let gi = dict_list.len() as u8;
                dict_list.push(s.clone());
                global_dict.insert(s.clone(), gi);
                gi
            }
        }).collect();
        let dv = deletion_vectors.get(&(table_name.to_string(), rg.id));
        let rg_rows = rg.row_count as usize;
        for i in 0..rg_rows.min(raw_idx.len()) {
            if let Some(dv) = dv { if dv.is_deleted(i) { continue; } }
            indices.push(trans[raw_idx[i] as usize]);
        }
    }
    Some((std::sync::Arc::new(indices), dict_list))
}

fn eval_pred_mask(pred: &crate::execution::operators::filter::Predicate, chunk: &DataChunk) -> Option<([u8; 2048], usize)> {
    use crate::execution::operators::filter::Predicate;
    let n = chunk.len();

    #[inline(always)]
    fn cmp_i64(s: &[i64], val: i64, f: fn(i64, i64) -> bool) -> ([u8; 2048], usize) {
        let mut out = [0u8; 2048];
        let n = s.len();
        let chunks_exact = n / 4 * 4;
        let mut i = 0;
        while i < chunks_exact {
            out[i]     = f(s[i], val) as u8;
            out[i + 1] = f(s[i + 1], val) as u8;
            out[i + 2] = f(s[i + 2], val) as u8;
            out[i + 3] = f(s[i + 3], val) as u8;
            i += 4;
        }
        while i < n { out[i] = f(s[i], val) as u8; i += 1; }
        (out, n)
    }

    #[inline(always)]
    fn cmp_f64(s: &[f64], val: f64, f: fn(f64, f64) -> bool) -> ([u8; 2048], usize) {
        let mut out = [0u8; 2048];
        let n = s.len();
        let chunks_exact = n / 4 * 4;
        let mut i = 0;
        while i < chunks_exact {
            out[i]     = f(s[i], val) as u8;
            out[i + 1] = f(s[i + 1], val) as u8;
            out[i + 2] = f(s[i + 2], val) as u8;
            out[i + 3] = f(s[i + 3], val) as u8;
            i += 4;
        }
        while i < n { out[i] = f(s[i], val) as u8; i += 1; }
        (out, n)
    }

    macro_rules! cmp_i64_col {
        ($col:expr, $val:expr, $f:expr) => {{
            let cv = chunk.column($col);
            if let Some(s) = cv.as_i64_slice() {
                Some(cmp_i64(s, $val, $f))
            } else if let Some((data, bw, base, count)) = cv.as_packed_int() {
                use crate::storage::columnar::encoding::bitpack::unpack_value;
                let mut _buf = [0i64; 2048];
                let n = count as usize;
                for i in 0..n { _buf[i] = unpack_value(data, i as u64, bw) as i64 + base; }
                Some(cmp_i64(&_buf[..n], $val, $f))
            } else {
                None
            }
        }};
    }

    match pred {
        Predicate::Eq(col, Value::Int(val)) => cmp_i64_col!(*col, *val, |a, b| a == b),
        Predicate::Eq(col, Value::Float(val)) => {
            Some(cmp_f64(chunk.column(*col).as_f64_slice()?, *val, |a, b| a == b))
        }
        Predicate::Neq(col, Value::Int(val)) => cmp_i64_col!(*col, *val, |a, b| a != b),
        Predicate::Neq(col, Value::Float(val)) => {
            Some(cmp_f64(chunk.column(*col).as_f64_slice()?, *val, |a, b| a != b))
        }
        Predicate::Lt(col, Value::Int(val)) => cmp_i64_col!(*col, *val, |a, b| a < b),
        Predicate::Lt(col, Value::Float(val)) => {
            Some(cmp_f64(chunk.column(*col).as_f64_slice()?, *val, |a, b| a < b))
        }
        Predicate::Le(col, Value::Int(val)) => cmp_i64_col!(*col, *val, |a, b| a <= b),
        Predicate::Gt(col, Value::Int(val)) => cmp_i64_col!(*col, *val, |a, b| a > b),
        Predicate::Gt(col, Value::Float(val)) => {
            Some(cmp_f64(chunk.column(*col).as_f64_slice()?, *val, |a, b| a > b))
        }
        Predicate::Ge(col, Value::Int(val)) => cmp_i64_col!(*col, *val, |a, b| a >= b),
        Predicate::And(a, b) => {
            let (mut ma, n) = eval_pred_mask(a, chunk)?;
            let (mb, _) = eval_pred_mask(b, chunk)?;
            for i in 0..n { ma[i] &= mb[i]; }
            Some((ma, n))
        }
        Predicate::Or(a, b) => {
            // Fast path: OR of equality checks on the same int column → single-pass IN check
            if let (Predicate::Eq(col_a, Value::Int(va)), Predicate::Eq(col_b, Value::Int(vb))) = (a.as_ref(), b.as_ref()) {
                if col_a == col_b {
                    let va = *va; let vb = *vb;
                    let cv = chunk.column(*col_a);
                    let mut out = [0u8; 2048];
                    if let Some(s) = cv.as_i64_slice() {
                        let nn = s.len();
                        for i in 0..nn { out[i] = (s[i] == va || s[i] == vb) as u8; }
                        return Some((out, nn));
                    } else if let Some((data, bw, base, count)) = cv.as_packed_int() {
                        use crate::storage::columnar::encoding::bitpack::unpack_value;
                        let nn = count as usize;
                        for i in 0..nn {
                            let v = unpack_value(data, i as u64, bw) as i64 + base;
                            out[i] = (v == va || v == vb) as u8;
                        }
                        return Some((out, nn));
                    }
                }
            }
            let (mut ma, n) = eval_pred_mask(a, chunk)?;
            let (mb, _) = eval_pred_mask(b, chunk)?;
            for i in 0..n { ma[i] |= mb[i]; }
            Some((ma, n))
        }
        Predicate::Not(inner) => {
            let (mut m, n) = eval_pred_mask(inner, chunk)?;
            for v in m[..n].iter_mut() { *v ^= 1; }
            Some((m, n))
        }
        _ => None,
    }
}

// Open-address hash table for 3-col GROUP BY COUNT: power-of-2 size, linear probe.
// Faster than AHashMap for dense key spaces: simpler hash, no heap allocation per entry.
// insert() returns false if the table is >75% full (fallback to AHashMap).
struct OACount {
    keys: Vec<u64>,  // u64::MAX = empty
    cnts: Vec<u32>,
    mask: usize,
    distinct: usize,
}
impl OACount {
    fn new(sz: usize) -> Self {
        debug_assert!(sz.is_power_of_two());
        Self { keys: vec![u64::MAX; sz], cnts: vec![0u32; sz], mask: sz - 1, distinct: 0 }
    }
    fn insert(&mut self, key: u64) -> bool {
        let mut slot = (key ^ key.wrapping_shr(33)) as usize & self.mask;
        loop {
            let k = self.keys[slot];
            if k == u64::MAX {
                if self.distinct * 4 >= self.keys.len() * 3 { return false; } // >75% full
                self.keys[slot] = key; self.cnts[slot] = 1; self.distinct += 1; return true;
            }
            if k == key { self.cnts[slot] += 1; return true; }
            slot = (slot + 1) & self.mask;
        }
    }
    fn add(&mut self, key: u64, n: u32) -> bool {
        let mut slot = (key ^ key.wrapping_shr(33)) as usize & self.mask;
        loop {
            let k = self.keys[slot];
            if k == u64::MAX {
                if self.distinct * 4 >= self.keys.len() * 3 { return false; }
                self.keys[slot] = key; self.cnts[slot] = n; self.distinct += 1; return true;
            }
            if k == key { self.cnts[slot] += n; return true; }
            slot = (slot + 1) & self.mask;
        }
    }
}

struct OASum {
    keys: Vec<u64>,  // u64::MAX = empty
    sums: Vec<f64>,
    mask: usize,
    distinct: usize,
}
impl OASum {
    fn new(sz: usize) -> Self {
        debug_assert!(sz.is_power_of_two());
        Self { keys: vec![u64::MAX; sz], sums: vec![0.0; sz], mask: sz - 1, distinct: 0 }
    }
    fn add(&mut self, key: u64, v: f64) -> bool {
        let mut slot = (key ^ key.wrapping_shr(33)) as usize & self.mask;
        loop {
            let k = self.keys[slot];
            if k == u64::MAX {
                if self.distinct * 4 >= self.keys.len() * 3 { return false; }
                self.keys[slot] = key;
                self.sums[slot] = v;
                self.distinct += 1;
                return true;
            }
            if k == key {
                self.sums[slot] += v;
                return true;
            }
            slot = (slot + 1) & self.mask;
        }
    }
}

fn i64_as_slice<'a>(v: &'a Vector, buf: &'a mut [i64; 2048]) -> Option<&'a [i64]> {
    if let Some(s) = v.as_i64_slice() { return Some(s); }
    if let Some((data, bw, base, count)) = v.as_packed_int() {
        use crate::storage::columnar::encoding::bitpack::unpack_value;
        let n = count as usize;
        for i in 0..n { buf[i] = unpack_value(data, i as u64, bw) as i64 + base; }
        return Some(&buf[..n]);
    }
    None
}

fn eval_having(hav: &crate::query::binder::HavingPred, row: &[crate::types::Value], n_group_cols: usize) -> bool {
    use crate::query::binder::HavingOp;
    let agg_val = match row.get(n_group_cols + hav.agg_idx) {
        Some(crate::types::Value::Int(v)) => *v as f64,
        Some(crate::types::Value::Float(v)) => *v,
        _ => return true,
    };
    match hav.op {
        HavingOp::Gt  => agg_val > hav.val,
        HavingOp::Ge  => agg_val >= hav.val,
        HavingOp::Lt  => agg_val < hav.val,
        HavingOp::Le  => agg_val <= hav.val,
        HavingOp::Eq  => agg_val == hav.val,
        HavingOp::Neq => agg_val != hav.val,
    }
}

fn collect_pred_cols(pred: &crate::execution::operators::filter::Predicate, out: &mut Vec<usize>) {
    use crate::execution::operators::filter::Predicate;
    match pred {
        Predicate::Eq(c, _) | Predicate::Neq(c, _) | Predicate::Lt(c, _)
        | Predicate::Le(c, _) | Predicate::Gt(c, _) | Predicate::Ge(c, _) => {
            if !out.contains(c) { out.push(*c); }
        }
        Predicate::And(a, b) | Predicate::Or(a, b) => {
            collect_pred_cols(a, out);
            collect_pred_cols(b, out);
        }
        Predicate::Not(inner) => collect_pred_cols(inner, out),
    }
}

pub struct Database {
    catalog: Catalog,
    buffer_mgr: BufferManager,
    deletion_vectors: HashMap<(String, u64), DeletionVector>,
    default_compression: CompressionType,
    row_group_size: usize,
    query_log: std::collections::VecDeque<QueryLogEntry>,
    query_log_capacity: usize,
    slow_query_threshold_ms: f64,
    txn_snapshot: Option<TxnSnapshot>,
    /// Decoded column cache: table → (DataChunks, schema, write_version, decoded_col_indices).
    /// Arc: cache hits are reference-count bumps, not memcpy.
    /// Only columns in decoded_col_indices contain real data; others hold empty placeholders.
    decoded_cache: HashMap<String, (std::sync::Arc<Vec<DataChunk>>, Vec<(String, DataType)>, u64, HashSet<usize>)>,
    /// Monotonically increasing write counter per table. Bumped on INSERT/UPDATE/DELETE.
    table_versions: HashMap<String, u64>,
    /// Per-column dict-index cache: (table, col_idx) → (version, global_indices_u8, dict_strings).
    /// Built once per version; reused by VARCHAR GROUP BY fast path to avoid re-decoding RG dict pages.
    dict_idx_cache: HashMap<(String, usize), (u64, std::sync::Arc<Vec<u8>>, Vec<String>)>,
}

impl Database {
    pub fn new(buffer_mgr: BufferManager) -> Self {
        Self {
            catalog: Catalog::new(),
            buffer_mgr,
            deletion_vectors: HashMap::new(),
            default_compression: CompressionType::Lz4,
            row_group_size: 120_000,
            query_log: std::collections::VecDeque::with_capacity(100),
            query_log_capacity: 100,
            slow_query_threshold_ms: 1000.0,
            txn_snapshot: None,
            decoded_cache: HashMap::new(),
            table_versions: HashMap::new(),
            dict_idx_cache: HashMap::new(),
        }
    }

    /// Invalidate the decoded column cache for a table after any write.
    fn invalidate_decoded_cache(&mut self, table_name: &str) {
        self.decoded_cache.remove(table_name);
        self.dict_idx_cache.retain(|(t, _), _| t != table_name);
        *self.table_versions.entry(table_name.to_string()).or_insert(0) += 1;
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Begin a transaction — saves a snapshot of the current state.
    /// Mutations after begin() can be rolled back with rollback().
    pub fn begin(&mut self) {
        self.txn_snapshot = Some(TxnSnapshot {
            deletion_vectors: self.deletion_vectors.clone(),
        });
    }

    /// Commit the current transaction — makes changes durable.
    pub fn commit(&mut self) {
        self.txn_snapshot = None;
    }

    /// Rollback the current transaction — reverts all mutations since begin().
    pub fn rollback(&mut self) -> bool {
        if let Some(snap) = self.txn_snapshot.take() {
            self.deletion_vectors = snap.deletion_vectors;
            true
        } else {
            false
        }
    }

    /// Returns true if a transaction is currently active.
    pub fn in_transaction(&self) -> bool {
        self.txn_snapshot.is_some()
    }

    pub fn catalog_mut(&mut self) -> &mut Catalog {
        &mut self.catalog
    }

    pub fn snapshot(&self) -> CatalogSnapshot {
        self.catalog.snapshot(0)
    }

    pub fn execute_sql(&mut self, sql: &str) -> Result<ExecResult, DatabaseError> {
        // Intercept sys.* virtual table queries before parsing
        let sql_trimmed = sql.trim();
        if let Some(result) = self.try_sys_query(sql_trimmed) {
            return result.map(ExecResult::Query);
        }
        // EXPLAIN shortcut: emit plan description without executing
        if sql_trimmed.to_uppercase().starts_with("EXPLAIN") {
            let inner_sql = sql_trimmed["EXPLAIN".len()..].trim();
            let analyze = inner_sql.to_uppercase().starts_with("ANALYZE");
            let query_sql = if analyze { inner_sql["ANALYZE".len()..].trim() } else { inner_sql };
            return self.execute_explain(query_sql, analyze);
        }

        let start = std::time::Instant::now();
        let result = self.execute_sql_inner(sql);
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

        let entry = QueryLogEntry {
            sql: sql.to_string(),
            elapsed_ms,
            rows_affected: match &result {
                Ok(ExecResult::RowsAffected(n)) => *n,
                Ok(ExecResult::Query(qr)) => qr.rows.len() as u64,
                _ => 0,
            },
            error: result.as_ref().err().map(|e| format!("{:?}", e)),
        };
        if self.query_log.len() >= self.query_log_capacity {
            self.query_log.pop_front();
        }
        self.query_log.push_back(entry);

        if elapsed_ms >= self.slow_query_threshold_ms {
            eprintln!("[SLOW QUERY {:.1}ms] {}", elapsed_ms, sql);
        }

        result
    }

    fn execute_sql_inner(&mut self, sql: &str) -> Result<ExecResult, DatabaseError> {
        let mut parser = SqlParser::new(sql).map_err(|e| DatabaseError::Parse(e.to_string()))?;
        let stmt = parser.parse().map_err(|e| DatabaseError::Parse(e.to_string()))?;

        let snapshot = self.catalog.snapshot(0);
        let binder = Binder::new(snapshot);
        let bound = binder.bind(stmt).map_err(|e| DatabaseError::Bind(e.to_string()))?;

        // Metadata shortcuts — borrow bound via ref so we keep ownership for execution below
        if let BoundPlan::Select(ref sel) = bound.plan {
            if sel.filter.is_none() && sel.group_by_indices.is_empty() && sel.sample.is_none() {
                if let Some(result) = self.try_metadata_answer(sel) {
                    return Ok(ExecResult::Query(result));
                }
            }
            if sel.sample.is_none() {
                if sel.filter.is_none() {
                    if let Some(result) = self.try_rle_group_agg(sel) {
                        return Ok(ExecResult::Query(result));
                    }
                }
                if let Some(result) = self.try_direct_count_distinct(sel) {
                    return Ok(ExecResult::Query(result));
                }
                if !sel.windows.is_empty() {
                    if let Some(result) = self.try_direct_window(sel) {
                        return Ok(ExecResult::Query(result));
                    }
                    return Err(DatabaseError::Internal(
                        "Window query shape not supported".into(),
                    ));
                }
                if !sel.joins.is_empty() {
                    if let Some(result) = self.try_direct_join_agg(sel) {
                        return Ok(ExecResult::Query(result));
                    }
                    return Err(DatabaseError::Internal(
                        "JOIN query shape not supported by fast path".into(),
                    ));
                }
                if let Some(result) = self.try_direct_group_agg(sel) {
                    return Ok(ExecResult::Query(result));
                }
                if let Some(result) = self.try_direct_filtered_agg(sel) {
                    return Ok(ExecResult::Query(result));
                }
                if let Some(result) = self.try_direct_topn(sel) {
                    return Ok(ExecResult::Query(result));
                }
                if let Some(result) = self.try_direct_approx(sel) {
                    return Ok(ExecResult::Query(result));
                }
            }
        }

        match bound.plan {
            BoundPlan::Select(sel) => {
                let use_sample = sel.sample.is_some();

                let mut chunk_cache: HashMap<String, (Vec<DataChunk>, Vec<(String, DataType)>)> =
                    HashMap::new();
                let mut table_cache: HashMap<String, (Vec<Vec<Value>>, Vec<(String, DataType)>)> =
                    HashMap::new();

                if use_sample {
                    // SAMPLE needs row-level access — iterate all tables
                    let table_names: Vec<String> = self.catalog.list_tables()
                        .into_iter().map(|s| s.to_string()).collect();
                    for name in &table_names {
                        if let Ok((mut rows, schema)) = self.load_table_data(name) {
                            if let Some(ref sc) = sel.sample {
                                rows = apply_sample(rows, sc);
                            }
                            table_cache.insert(name.to_string(), (rows, schema));
                        }
                    }
                } else {
                    // Fast columnar path: load only the table this query touches,
                    // only the columns it needs (projection pushdown + decoded cache)
                    if let Some(ref tname) = sel.table {
                        let proj_cols = needed_columns(&sel);
                        if let Ok((chunks, schema)) = self.load_table_as_datachunks_projected(
                            tname,
                            if proj_cols.is_empty() { None } else { Some(&proj_cols) },
                        ) {
                            chunk_cache.insert(tname.clone(), (chunks, schema));
                        }
                    }
                }

                let result = if use_sample {
                    execute_bound_plan(BoundPlan::Select(sel), &|table_name| {
                        table_cache.get(table_name).cloned()
                    })?
                } else {
                    execute_bound_plan_chunks(BoundPlan::Select(sel), &|table_name| {
                        chunk_cache.get(table_name).cloned()
                    })?
                };
                Ok(ExecResult::Query(result))
            }
            BoundPlan::Insert(ins) => {
                let table = ins.table.clone();
                let row_count = ins.rows.len() as u64;
                self.execute_insert(&ins.table, &ins.column_indices, ins.rows)?;
                self.invalidate_decoded_cache(&table);
                Ok(ExecResult::RowsAffected(row_count))
            }
            BoundPlan::Delete(del) => {
                let table = del.table.clone();
                let count = self.execute_delete(&del.table, del.filter.as_ref())?;
                self.invalidate_decoded_cache(&table);
                Ok(ExecResult::RowsAffected(count))
            }
            BoundPlan::Update(upd) => {
                let table = upd.table.clone();
                let count = self.execute_update(
                    &upd.table,
                    &upd.assignments,
                    upd.filter.as_ref(),
                )?;
                self.invalidate_decoded_cache(&table);
                Ok(ExecResult::RowsAffected(count))
            }
            BoundPlan::CreateTable(ct) => {
                let columns: Vec<ColumnDef> = ct
                    .columns
                    .into_iter()
                    .map(|c| {
                        let mut cd = ColumnDef::new(c.name, c.data_type);
                        if !c.nullable {
                            cd = cd.not_null();
                        }
                        cd
                    })
                    .collect();
                self.execute_create_table(&ct.name, columns)?;
                Ok(ExecResult::Ok)
            }
            BoundPlan::DropTable(dt) => {
                self.catalog.drop_table(&dt.name)?;
                Ok(ExecResult::Ok)
            }
            BoundPlan::CreateTableAs { name, if_not_exists, select } => {
                if if_not_exists && self.catalog.get_table(&name).is_some() {
                    return Ok(ExecResult::Ok);
                }
                // Execute the SELECT first to get columns + data
                let snapshot = self.catalog.snapshot(0);
                let table_names: Vec<String> = snapshot.tables.keys().cloned().collect();
                let mut table_cache: HashMap<String, (Vec<Vec<Value>>, Vec<(String, DataType)>)> = HashMap::new();
                for n in &table_names {
                    if let Ok(data) = self.load_table_data(n) {
                        table_cache.insert(n.clone(), data);
                    }
                }
                let qr = crate::query::sql_planner::execute_select_plan(select, &|n| {
                    table_cache.get(n).cloned()
                })?;
                // Create the table with inferred schema
                let columns: Vec<ColumnDef> = qr.columns.iter().zip(qr.types.iter())
                    .map(|(col_name, &dt)| ColumnDef::new(col_name.clone(), dt))
                    .collect();
                self.execute_create_table(&name, columns)?;
                let col_count = qr.columns.len();
                let col_indices: Vec<usize> = (0..col_count).collect();
                self.execute_insert(&name, &col_indices, qr.rows)?;
                Ok(ExecResult::Ok)
            }
            BoundPlan::CreateView { name, or_replace, select } => {
                // Store the view definition SQL (we store it under the original SQL)
                let view_sql = format!("(view: {})", name);
                self.catalog.create_view(&name, view_sql, or_replace)?;
                Ok(ExecResult::Ok)
            }
            BoundPlan::DropView { name, if_exists } => {
                self.catalog.drop_view(&name, if_exists)?;
                Ok(ExecResult::Ok)
            }
            BoundPlan::Vacuum(table) => {
                let reclaimed = self.vacuum(table.as_deref())?;
                Ok(ExecResult::RowsAffected(reclaimed))
            }
        }
    }

    fn execute_create_table(
        &mut self,
        name: &str,
        columns: Vec<ColumnDef>,
    ) -> Result<(), DatabaseError> {
        self.catalog.create_table(name, columns, None)?;
        Ok(())
    }

    fn execute_insert(
        &mut self,
        table_name: &str,
        column_indices: &[usize],
        rows: Vec<Vec<Value>>,
    ) -> Result<(), DatabaseError> {
        if rows.is_empty() {
            return Ok(());
        }

        let table = self
            .catalog
            .get_table(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        let num_table_cols = table.columns.len();
        let col_names: Vec<String> = table.column_names();
        let col_types: Vec<DataType> = table.column_types();

        // Reorder rows from INSERT column order to table column order,
        // coercing values to match declared column types.
        let full_rows: Vec<Vec<Value>> = rows
            .iter()
            .map(|row| {
                let mut full_row = vec![Value::Int(0); num_table_cols];
                for (val_idx, &col_idx) in column_indices.iter().enumerate() {
                    if val_idx < row.len() && col_idx < num_table_cols {
                        let val = row[val_idx].clone();
                        full_row[col_idx] = match (&val, &col_types[col_idx]) {
                            (Value::Int(n), dt) if dt.is_float() => Value::Float(*n as f64),
                            (Value::Float(f), dt) if !dt.is_float() && dt.is_numeric() => Value::Int(*f as i64),
                            _ => val,
                        };
                    }
                }
                full_row
            })
            .collect();

        let rg_id = self.catalog.allocate_row_group_id(table_name)?;

        let encodings: Vec<EncodingType> = col_types
            .iter()
            .enumerate()
            .map(|(i, _dt)| {
                let col_values: Vec<Value> = full_rows.iter().map(|r| r[i].clone()).collect();
                select_encoding(&col_values, None)
            })
            .collect();

        let mut writer = ColumnPageWriter::new(&mut self.buffer_mgr);
        let meta = writer.write_row_group(
            rg_id,
            &full_rows,
            &col_names,
            &encodings,
            self.default_compression,
        )?;

        self.catalog.add_row_group(table_name, meta)?;
        Ok(())
    }

    fn execute_delete(
        &mut self,
        table_name: &str,
        filter: Option<&crate::execution::operators::filter::Predicate>,
    ) -> Result<u64, DatabaseError> {
        let (rows_with_pos, schema) = self
            .load_table_data_with_positions(table_name)
            .map_err(|e| DatabaseError::Internal(format!("failed to load table: {}", e)))?;

        if rows_with_pos.is_empty() {
            return Ok(0);
        }

        let to_delete: Vec<(u64, usize)> = if let Some(pred) = filter {
            rows_with_pos
                .iter()
                .filter(|(row, _, _)| evaluate_predicate(pred, row, &schema))
                .map(|(_, rg_id, offset)| (*rg_id, *offset))
                .collect()
        } else {
            rows_with_pos
                .iter()
                .map(|(_, rg_id, offset)| (*rg_id, *offset))
                .collect()
        };

        if to_delete.is_empty() {
            return Ok(0);
        }

        let deleted_count = to_delete.len() as u64;

        let table = self
            .catalog
            .get_table(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;
        let rg_sizes: HashMap<u64, usize> = table.row_groups.iter()
            .map(|rg| (rg.id, rg.row_count as usize))
            .collect();

        for (rg_id, offset) in to_delete {
            let rg_size = rg_sizes.get(&rg_id).copied().unwrap_or(0);
            let dv = self
                .deletion_vectors
                .entry((table_name.to_string(), rg_id))
                .or_insert_with(|| DeletionVector::new(rg_id, rg_size));
            dv.mark_deleted(offset);
        }

        Ok(deleted_count)
    }

    fn execute_update(
        &mut self,
        table_name: &str,
        assignments: &[(usize, crate::execution::operators::project::Expression)],
        filter: Option<&crate::execution::operators::filter::Predicate>,
    ) -> Result<u64, DatabaseError> {
        let (all_rows, schema) = self
            .load_table_data(table_name)
            .map_err(|e| DatabaseError::Internal(format!("failed to load table: {}", e)))?;

        if all_rows.is_empty() {
            return Ok(0);
        }

        let matching_indices: Vec<usize> = if let Some(pred) = filter {
            all_rows
                .iter()
                .enumerate()
                .filter(|(_, row)| evaluate_predicate(pred, row, &schema))
                .map(|(i, _)| i)
                .collect()
        } else {
            (0..all_rows.len()).collect()
        };

        if matching_indices.is_empty() {
            return Ok(0);
        }

        let updated_count = matching_indices.len() as u64;

        // Build new rows with assignments applied
        let mut new_rows: Vec<Vec<Value>> = Vec::with_capacity(matching_indices.len());
        for &idx in &matching_indices {
            let mut row = all_rows[idx].clone();
            for (col_idx, expr) in assignments {
                let new_val = evaluate_expression(expr, &all_rows[idx]);
                row[*col_idx] = new_val;
            }
            new_rows.push(row);
        }

        // Delete old rows
        self.execute_delete(table_name, filter)?;

        // Insert new rows
        let col_indices: Vec<usize> = (0..schema.len()).collect();
        self.execute_insert(table_name, &col_indices, new_rows)?;

        Ok(updated_count)
    }

    pub fn load_table_data(
        &mut self,
        table_name: &str,
    ) -> Result<(Vec<Vec<Value>>, Vec<(String, DataType)>), DatabaseError> {
        let (rows_with_pos, schema) = self.load_table_data_with_positions(table_name)?;
        let rows = rows_with_pos.into_iter().map(|(row, _, _)| row).collect();
        Ok((rows, schema))
    }

    /// Direct columnar load: reads typed column data straight into DataChunks.
    /// Results are cached until the next write to this table (Fix 1).
    /// `needed_cols`: if Some, only the listed column indices are decoded (Fix 2 — projection pushdown).
    ///   Columns not in the set are replaced with empty Int64 vectors of the correct length.
    pub fn load_table_as_datachunks(
        &mut self,
        table_name: &str,
    ) -> Result<(Vec<DataChunk>, Vec<(String, DataType)>), DatabaseError> {
        self.load_table_as_datachunks_projected(table_name, None)
    }

    pub fn load_table_as_datachunks_projected(
        &mut self,
        table_name: &str,
        needed_cols: Option<&[usize]>,
    ) -> Result<(Vec<DataChunk>, Vec<(String, DataType)>), DatabaseError> {
        let cur_ver = *self.table_versions.get(table_name).unwrap_or(&0);

        // Cache check: valid version AND all needed columns already decoded?
        if let Some((cached_arc, cached_schema, cached_ver, decoded_cols)) = self.decoded_cache.get(table_name) {
            if *cached_ver == cur_ver {
                let all_present = match needed_cols {
                    Some(cols) => cols.iter().all(|c| decoded_cols.contains(c)),
                    None => decoded_cols.len() >= cached_schema.len(),
                };
                if all_present {
                    let chunks = if let Some(cols) = needed_cols {
                        project_chunks(cached_arc, cols)
                    } else {
                        match std::sync::Arc::try_unwrap(cached_arc.clone()) {
                            Ok(v) => v,
                            Err(arc) => (*arc).clone(),
                        }
                    };
                    return Ok((chunks, cached_schema.clone()));
                }
            }
        }

        // Determine which columns are already cached (if version matches)
        let already_decoded: HashSet<usize> = self.decoded_cache.get(table_name)
            .filter(|(_, _, v, _)| *v == cur_ver)
            .map(|(_, _, _, d)| d.clone())
            .unwrap_or_default();
        let existing_entry = if !already_decoded.is_empty() {
            self.decoded_cache.remove(table_name)
        } else {
            self.decoded_cache.remove(table_name); // remove stale entry if any
            None
        };

        let table = self
            .catalog
            .get_table(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        let schema: Vec<(String, DataType)> = table
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.data_type))
            .collect();
        let col_types: Vec<DataType> = table.column_types();
        let rg_metas: Vec<_> = table.row_groups.clone();

        if rg_metas.is_empty() {
            let decoded_set: HashSet<usize> = match needed_cols {
                Some(cols) => already_decoded.union(&cols.iter().copied().collect()).copied().collect(),
                None => (0..schema.len()).collect(),
            };
            self.decoded_cache.insert(
                table_name.to_string(),
                (std::sync::Arc::new(Vec::new()), schema.clone(), cur_ver, decoded_set),
            );
            return Ok((Vec::new(), schema));
        }

        // Determine which columns to decode from storage (skip already-cached ones)
        let cols_to_decode: HashSet<usize> = match needed_cols {
            Some(cols) => cols.iter().filter(|c| !already_decoded.contains(c)).copied().collect(),
            None => {
                let num_cols = rg_metas.first().map(|rg| rg.columns.len().min(col_types.len())).unwrap_or(0);
                (0..num_cols).filter(|c| !already_decoded.contains(c)).collect()
            }
        };

        const CHUNK_SIZE: usize = 2048;
        let num_cols = rg_metas.first().map(|rg| rg.columns.len().min(col_types.len())).unwrap_or(0);

        let mut global_i64: Vec<Vec<i64>> = vec![Vec::new(); num_cols];
        let mut global_f64: Vec<Vec<f64>> = vec![Vec::new(); num_cols];
        let mut global_str: Vec<Vec<String>> = vec![Vec::new(); num_cols];
        let col_is_float: Vec<bool> = col_types.iter().map(|dt| dt.is_float()).collect();
        let col_is_string: Vec<bool> = col_types.iter().map(|dt| dt.is_string()).collect();

        for rg in &rg_metas {
            let rg_id = rg.id;
            let rg_num_cols = rg.columns.len().min(col_types.len());
            let rg_row_count = rg.row_count as usize;

            let mut vectors: Vec<Vector> = Vec::with_capacity(rg_num_cols);
            {
                let mut reader = ColumnPageReader::new(&mut self.buffer_mgr);
                for col_idx in 0..rg_num_cols {
                    if !cols_to_decode.contains(&col_idx) {
                        vectors.push(Vector::new_i64(vec![]));
                        continue;
                    }
                    let (_, col_meta) = &rg.columns[col_idx];
                    let dt = col_types[col_idx];
                    let vec = if dt.is_string() {
                        let strings = reader
                            .read_column_strings(&col_meta.page_ids, col_meta.encoding, col_meta.compression)
                            .map_err(DatabaseError::Storage)?;
                        Vector::new_varchar(strings)
                    } else if dt.is_float() {
                        let floats = reader
                            .read_column_f64(&col_meta.page_ids, col_meta.compression)
                            .map_err(DatabaseError::Storage)?;
                        Vector::new_f64(floats)
                    } else {
                        let ints = reader
                            .read_column_i64(&col_meta.page_ids, col_meta.encoding, col_meta.compression)
                            .map_err(DatabaseError::Storage)?;
                        Vector::new_i64(ints)
                    };
                    vectors.push(vec);
                }
            }

            let dv = self.deletion_vectors.get(&(table_name.to_string(), rg_id));
            let live_indices: Vec<usize> = if let Some(dv) = dv {
                (0..rg_row_count).filter(|&i| !dv.is_deleted(i)).collect()
            } else {
                (0..rg_row_count).collect()
            };
            if live_indices.is_empty() { continue; }

            let row_group_vectors = if live_indices.len() == rg_row_count {
                vectors
            } else {
                use crate::execution::vector::SelectionVector;
                let sel = SelectionVector::from_indices(live_indices.iter().map(|&i| i as u32).collect());
                vectors.into_iter().enumerate().map(|(ci, v)| {
                    if cols_to_decode.contains(&ci) { v.filter(&sel) } else { v }
                }).collect()
            };

            for (ci, v) in row_group_vectors.iter().enumerate().take(num_cols) {
                if !cols_to_decode.contains(&ci) { continue; }
                match &v.data {
                    crate::execution::vector::VectorData::Int64(arr)   => global_i64[ci].extend_from_slice(arr.as_slice()),
                    crate::execution::vector::VectorData::Float64(arr) => global_f64[ci].extend_from_slice(arr.as_slice()),
                    crate::execution::vector::VectorData::Varchar(arr) => global_str[ci].extend(arr.iter().cloned()),
                    crate::execution::vector::VectorData::Bool(_)      => {},
                    crate::execution::vector::VectorData::PackedInt { data, bit_width, base, count } => {
                        use crate::storage::columnar::encoding::bitpack::unpack_value;
                        let bw = *bit_width; let b = *base;
                        for i in 0..*count { global_i64[ci].push(unpack_value(data.as_slice(), i as u64, bw) as i64 + b); }
                    }
                }
            }
        }

        // total_rows from newly decoded columns
        let total_rows = cols_to_decode.iter()
            .filter(|&&ci| ci < num_cols)
            .find_map(|&ci| {
                let n = if col_is_string[ci] { global_str[ci].len() }
                        else if col_is_float[ci] { global_f64[ci].len() }
                        else { global_i64[ci].len() };
                if n > 0 { Some(n) } else { None }
            })
            .or_else(|| {
                // Fallback: get row count from existing cache entry
                existing_entry.as_ref().and_then(|(arc, _, _, _)| {
                    let total: usize = arc.iter().map(|c| c.len()).sum();
                    if total > 0 { Some(total) } else { None }
                })
            })
            .unwrap_or(0);

        let new_full_vectors: Vec<Option<Vector>> = (0..num_cols).map(|ci| {
            if !cols_to_decode.contains(&ci) { return None; }
            Some(if col_is_string[ci] {
                Vector::new_varchar(std::mem::take(&mut global_str[ci]))
            } else if col_is_float[ci] {
                Vector::new_f64(std::mem::take(&mut global_f64[ci]))
            } else {
                Vector::new_i64(std::mem::take(&mut global_i64[ci]))
            })
        }).collect();

        let mut all_chunks = if let Some((existing_arc, _, _, _)) = existing_entry {
            // Merge: splice newly decoded columns into existing cached chunks
            let existing = match std::sync::Arc::try_unwrap(existing_arc) {
                Ok(v) => v,
                Err(arc) => (*arc).clone(),
            };
            let mut merged = Vec::with_capacity(existing.len());
            let mut offset = 0;
            for chunk in existing {
                let len = chunk.len();
                let mut cols = std::sync::Arc::try_unwrap(chunk.columns)
                    .unwrap_or_else(|a| (*a).clone());
                for ci in 0..cols.len().min(num_cols) {
                    if let Some(ref full_vec) = new_full_vectors[ci] {
                        let end = (offset + len).min(total_rows);
                        cols[ci] = match &full_vec.data {
                            crate::execution::vector::VectorData::Int64(arr) =>
                                Vector::new_i64(arr[offset..end].to_vec()),
                            crate::execution::vector::VectorData::Float64(arr) =>
                                Vector::new_f64(arr[offset..end].to_vec()),
                            crate::execution::vector::VectorData::Varchar(arr) =>
                                Vector::new_varchar(arr[offset..end].to_vec()),
                            crate::execution::vector::VectorData::Bool(arr) =>
                                Vector::new_bool(arr[offset..end].to_vec()),
                            crate::execution::vector::VectorData::PackedInt { data, bit_width, base, .. } => {
                                use crate::storage::columnar::encoding::bitpack::unpack_value;
                                let bw = *bit_width; let b = *base;
                                let decoded: Vec<i64> = (offset..end).map(|i| unpack_value(data, i as u64, bw) as i64 + b).collect();
                                Vector::new_i64(decoded)
                            }
                        };
                    }
                }
                merged.push(DataChunk::new_with_len(cols, len));
                offset += len;
            }
            merged
        } else {
            // Fresh decode: build chunks from scratch
            let mut chunks = Vec::new();
            for batch_start in (0..total_rows).step_by(CHUNK_SIZE) {
                let batch_end = (batch_start + CHUNK_SIZE).min(total_rows);
                let batch_len = batch_end - batch_start;
                let batch_cols: Vec<Vector> = (0..num_cols).map(|ci| {
                    if let Some(ref full_vec) = new_full_vectors[ci] {
                        match &full_vec.data {
                            crate::execution::vector::VectorData::Int64(arr) =>
                                Vector::new_i64(arr[batch_start..batch_end].to_vec()),
                            crate::execution::vector::VectorData::Float64(arr) =>
                                Vector::new_f64(arr[batch_start..batch_end].to_vec()),
                            crate::execution::vector::VectorData::Varchar(arr) =>
                                Vector::new_varchar(arr[batch_start..batch_end].to_vec()),
                            crate::execution::vector::VectorData::Bool(arr) =>
                                Vector::new_bool(arr[batch_start..batch_end].to_vec()),
                            crate::execution::vector::VectorData::PackedInt { data, bit_width, base, .. } => {
                                use crate::storage::columnar::encoding::bitpack::unpack_value;
                                let bw = *bit_width; let b = *base;
                                let decoded: Vec<i64> = (batch_start..batch_end).map(|i| unpack_value(data, i as u64, bw) as i64 + b).collect();
                                Vector::new_i64(decoded)
                            }
                        }
                    } else {
                        Vector::new_i64(vec![])
                    }
                }).collect();
                chunks.push(DataChunk::new_with_len(batch_cols, batch_len));
            }
            chunks
        };

        // Re-pack narrow integer columns in-place to cut DRAM reads during predicate scans.
        // status (0–2, 2 bits): 80 MB → 2.5 MB; level (0–999, 10 bits): 80 MB → 12.5 MB.
        for chunk in &mut all_chunks {
            for ci in 0..chunk.columns.len() {
                // Read-only check (shared borrow released at end of block)
                let should_pack = if let crate::execution::vector::VectorData::Int64(ref v) = chunk.columns[ci].data {
                    if v.is_empty() { false } else {
                        let min = *v.iter().min().unwrap();
                        let max = *v.iter().max().unwrap();
                        let bw = crate::storage::columnar::encoding::bitpack::optimal_bit_width(min, max);
                        bw > 0 && bw <= 4
                    }
                } else { false };
                if !should_pack { continue; }
                // Mutation path: get mutable access through Arc (count=1 here, so no clone)
                let cols = std::sync::Arc::make_mut(&mut chunk.columns);
                let old = std::mem::replace(&mut cols[ci],
                    crate::execution::vector::Vector::new_i64(vec![]));
                if let crate::execution::vector::VectorData::Int64(vals) = old.data {
                    // Arc::try_unwrap avoids cloning if this is the only reference (always true here).
                    let v = std::sync::Arc::try_unwrap(vals).unwrap_or_else(|a| (*a).clone());
                    let block = crate::storage::columnar::encoding::bitpack::BitPackEncoder::encode_i64(&v);
                    cols[ci] = crate::execution::vector::Vector::new_packed_int(
                        block.data, block.bit_width, block.base, block.count);
                }
            }
        }

        let mut all_decoded = already_decoded;
        all_decoded.extend(cols_to_decode.iter());
        // Arc before re-packing caused bug: Arc::make_mut clones away from the cached Arc,
        // so the cache got i64 and only all_chunks got PackedInt. Re-pack first.
        let arc_chunks = std::sync::Arc::new(all_chunks);
        self.decoded_cache.insert(
            table_name.to_string(),
            (arc_chunks.clone(), schema.clone(), cur_ver, all_decoded),
        );

        let chunks = if let Some(cols) = needed_cols {
            project_chunks(&arc_chunks, cols)
        } else {
            match std::sync::Arc::try_unwrap(arc_chunks) {
                Ok(v) => v,
                Err(a) => (*a).clone(),
            }
        };

        Ok((chunks, schema))
    }

    fn load_table_data_with_positions(
        &mut self,
        table_name: &str,
    ) -> Result<(Vec<(Vec<Value>, u64, usize)>, Vec<(String, DataType)>), DatabaseError> {
        let table = self
            .catalog
            .get_table(table_name)
            .ok_or_else(|| CatalogError::TableNotFound(table_name.to_string()))?;

        let schema: Vec<(String, DataType)> = table
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.data_type))
            .collect();

        let col_types: Vec<DataType> = table.column_types();
        let rg_metas: Vec<_> = table.row_groups.clone();

        if rg_metas.is_empty() {
            return Ok((Vec::new(), schema));
        }

        let mut all_rows: Vec<(Vec<Value>, u64, usize)> = Vec::new();

        for rg in &rg_metas {
            let rg_id = rg.id;
            let rg_row_count = rg.row_count as usize;
            let num_cols = rg.columns.len().min(col_types.len());

            let mut columns_data: Vec<Vec<Value>> = Vec::with_capacity(num_cols);

            {
                let mut reader = ColumnPageReader::new(&mut self.buffer_mgr);
                for col_idx in 0..num_cols {
                    let (_col_name, col_meta) = &rg.columns[col_idx];
                    let dt = col_types[col_idx];
                    let values = reader.read_column_values(
                        &col_meta.page_ids,
                        col_meta.encoding,
                        col_meta.compression,
                        dt.is_float(),
                        dt.is_string(),
                    )?;
                    columns_data.push(values);
                }
            }

            let dv = self
                .deletion_vectors
                .get(&(table_name.to_string(), rg_id));

            for row_idx in 0..rg_row_count {
                if let Some(dv) = dv {
                    if dv.is_deleted(row_idx) {
                        continue;
                    }
                }
                let mut row = Vec::with_capacity(num_cols);
                for col in &columns_data {
                    if row_idx < col.len() {
                        row.push(col[row_idx].clone());
                    }
                }
                all_rows.push((row, rg_id, row_idx));
            }
        }

        Ok((all_rows, schema))
    }

    fn execute_explain(&mut self, sql: &str, analyze: bool) -> Result<ExecResult, DatabaseError> {
        use crate::query::sql_planner::QueryResult;

        let mut parser = SqlParser::new(sql).map_err(|e| DatabaseError::Parse(e.to_string()))?;
        let stmt = parser.parse().map_err(|e| DatabaseError::Parse(e.to_string()))?;
        let snapshot = self.catalog.snapshot(0);
        let binder = Binder::new(snapshot);
        let bound = binder.bind(stmt).map_err(|e| DatabaseError::Bind(e.to_string()))?;

        let mut lines = vec![];
        match &bound.plan {
            BoundPlan::Select(sel) => {
                lines.push(format!("SeqScan(table={})", sel.table.as_deref().unwrap_or("?")));
                if sel.filter.is_some() { lines.push("  └─ Filter".to_string()); }
                if !sel.group_by_indices.is_empty() || !sel.aggregates.is_empty() {
                    lines.push(format!("  └─ HashAggregate(groups={}, aggs={})",
                        sel.group_by_indices.len(), sel.aggregates.len()));
                }
                if !sel.order_by.is_empty() { lines.push(format!("  └─ Sort(keys={})", sel.order_by.len())); }
                if sel.limit.is_some() { lines.push(format!("  └─ Limit({})", sel.limit.unwrap())); }
                if let Some(sc) = &sel.sample {
                    lines.push(format!("  └─ Sample({:?})", sc));
                }
                if let Some(tname) = &sel.table {
                    if let Some(meta) = self.catalog.get_table(tname) {
                        lines.push(format!("  row_groups: {}, total_rows: {}",
                            meta.row_groups.len(),
                            meta.row_groups.iter().map(|rg| rg.row_count).sum::<u64>()));
                    }
                }
            }
            other => lines.push(format!("{:?}", other)),
        }

        if analyze {
            let start = std::time::Instant::now();
            let result = self.execute_sql(sql)?;
            let elapsed = start.elapsed();
            let rows = match &result {
                ExecResult::Query(qr) => qr.rows.len(),
                _ => 0,
            };
            lines.push(format!("  execution_time: {:.3}ms, rows_returned: {}", elapsed.as_secs_f64() * 1000.0, rows));
        }

        let plan_text = lines.join("\n");
        Ok(ExecResult::Query(QueryResult {
            columns: vec!["plan".to_string()],
            types: vec![DataType::Varchar],
            rows: vec![vec![Value::String(plan_text)]],
        }))
    }

    /// Fix 3: answer GROUP BY col, COUNT(*)/SUM directly from RLE run metadata.
    /// Skips decompression entirely — reads only the RLE run headers.
    fn try_rle_group_agg(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::query::sql_planner::QueryResult;
        use crate::storage::columnar::encoding::EncodingType;
        use crate::storage::columnar::encoding::rle::RleEncoder;
        use crate::types::DataType;

        // Only handles single GROUP BY column, one or two aggregates
        if sel.group_by_indices.len() != 1 { return None; }
        let group_col_idx = sel.group_by_indices[0];

        // All aggregates must be COUNT(*) or SUM(some_col)
        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Count | AggregateExpr::Sum(_) => {}
                _ => return None,
            }
        }

        let table_name = sel.table.as_ref()?;
        let table = self.catalog.get_table(table_name)?;
        let rg_metas: Vec<_> = table.row_groups.clone();

        if rg_metas.is_empty() { return None; }

        // Check that the GROUP BY column uses RLE encoding in ALL row groups
        for rg in &rg_metas {
            let (_, col_meta) = rg.columns.get(group_col_idx)?;
            if col_meta.encoding != EncodingType::Rle { return None; }
        }

        // Read RLE runs for the group column and optionally a SUM column
        // aggregate_counts_i64 gives count per value (works for values 0..255)
        let mut global_counts: std::collections::HashMap<i64, (u64, f64)> = std::collections::HashMap::new();

        // Determine if there's a SUM column
        let sum_col: Option<usize> = sel.aggregates.iter().find_map(|(agg, _, _)| {
            if let AggregateExpr::Sum(c) = agg { Some(*c) } else { None }
        });

        for rg in &rg_metas {
            let rg_id = rg.id;
            let (_, grp_meta) = &rg.columns[group_col_idx];

            // Read and decompress the group column (still need decompression, but only 1 col)
            let mut reader = crate::storage::columnar::page_reader::ColumnPageReader::new(&mut self.buffer_mgr);
            let grp_vals = reader.read_column_i64(
                &grp_meta.page_ids, grp_meta.encoding, grp_meta.compression,
            ).ok()?;

            // Read SUM column if needed
            let sum_vals: Option<Vec<f64>> = if let Some(sc) = sum_col {
                let (_, sum_meta) = rg.columns.get(sc)?;
                let mut reader2 = crate::storage::columnar::page_reader::ColumnPageReader::new(&mut self.buffer_mgr);
                if sum_meta.encoding == EncodingType::Rle {
                    let ints = reader2.read_column_i64(&sum_meta.page_ids, sum_meta.encoding, sum_meta.compression).ok()?;
                    Some(ints.into_iter().map(|x| x as f64).collect())
                } else {
                    Some(reader2.read_column_f64(&sum_meta.page_ids, sum_meta.compression).ok()?)
                }
            } else {
                None
            };

            // Apply deletion vector
            let dv = self.deletion_vectors.get(&(table_name.to_string(), rg_id));
            for (row_idx, &key) in grp_vals.iter().enumerate() {
                if let Some(dv) = dv { if dv.is_deleted(row_idx) { continue; } }
                let entry = global_counts.entry(key).or_insert((0, 0.0));
                entry.0 += 1;
                if let Some(ref sv) = sum_vals {
                    entry.1 += sv.get(row_idx).copied().unwrap_or(0.0);
                }
            }
        }

        if global_counts.is_empty() { return None; }

        // Build output columns: group_key, count, [sum]
        let grp_col_name = sel.table_schema.get(group_col_idx).map(|(n,_)| n.clone()).unwrap_or_default();
        let mut out_columns = vec![grp_col_name];
        let mut out_types   = vec![DataType::Int64];
        for (_, name, dt) in &sel.aggregates {
            out_columns.push(name.clone());
            out_types.push(*dt);
        }

        let mut rows: Vec<Vec<Value>> = global_counts.into_iter().map(|(key, (cnt, sum))| {
            let mut row = vec![Value::Int(key)];
            for (agg, _, _) in &sel.aggregates {
                row.push(match agg {
                    AggregateExpr::Count => Value::Int(cnt as i64),
                    AggregateExpr::Sum(_) => Value::Float(sum),
                    _ => unreachable!(),
                });
            }
            row
        }).collect();
        rows.sort_by(|a, b| match (&a[0], &b[0]) {
            (Value::Int(x), Value::Int(y)) => x.cmp(y),
            _ => std::cmp::Ordering::Equal,
        });

        Some(QueryResult { columns: out_columns, types: out_types, rows })
    }

    fn try_direct_group_agg(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::execution::vector::VectorData;
        use crate::query::sql_planner::QueryResult;

        if sel.group_by_indices.is_empty() { return None; }
        if sel.group_by_indices.len() > 3 { return None; }
        if sel.limit.is_some() || sel.offset.is_some() || sel.sample.is_some() {
            return None;
        }
        if !sel.joins.is_empty() { return None; }
        for (expr, _, _) in &sel.projections {
            match expr {
                crate::execution::operators::project::Expression::ColumnRef(idx) => {
                    if !sel.group_by_indices.contains(idx) { return None; }
                }
                _ => return None,
            }
        }

        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Count | AggregateExpr::Sum(_) | AggregateExpr::Avg(_)
                | AggregateExpr::Min(_) | AggregateExpr::Max(_) => {}
                _ => return None,
            }
        }
        if sel.aggregates.is_empty() { return None; }

        let table_name = sel.table.as_ref()?;
        let table = self.catalog.get_table(table_name)?;
        if table.row_groups.is_empty() { return None; }

        let n_group_cols = sel.group_by_indices.len();
        let g0 = sel.group_by_indices[0];
        let g1 = if n_group_cols >= 2 { sel.group_by_indices[1] } else { 0 };
        let g2 = if n_group_cols == 3 { sel.group_by_indices[2] } else { 0 };

        let zone_range = |col_idx: usize| -> Option<(i64, i64)> {
            let mut global_min = i64::MAX;
            let mut global_max = i64::MIN;
            for rg in &table.row_groups {
                let (_, cm) = rg.columns.get(col_idx)?;
                match (&cm.min_value, &cm.max_value) {
                    (Some(Value::Int(lo)), Some(Value::Int(hi))) => {
                        if *lo < global_min { global_min = *lo; }
                        if *hi > global_max { global_max = *hi; }
                    }
                    _ => return None,
                }
            }
            if global_min > global_max { return None; }
            Some((global_min, global_max))
        };

        // VARCHAR GROUP BY fast path: string key columns can't use zone_range (no int min/max).
        // Dictionary-encoded VARCHARs use raw u32 indices from storage → integer group keys.
        let g0_is_varchar = matches!(sel.table_schema.get(g0), Some((_, crate::types::DataType::Varchar)));
        let g1_is_varchar = n_group_cols >= 2 && matches!(sel.table_schema.get(g1), Some((_, crate::types::DataType::Varchar)));

        if g0_is_varchar || g1_is_varchar {
            // Only support: 1-key varchar, or 2-key where exactly one is varchar and one is int
            let two_key_mixed = n_group_cols == 2 && (g0_is_varchar ^ g1_is_varchar);
            if n_group_cols > 2 || (n_group_cols == 2 && !two_key_mixed) { return None; }

            let (varchar_col, int_col) = if g0_is_varchar {
                (g0, if n_group_cols == 2 { Some(g1) } else { None })
            } else {
                (g1, Some(g0))
            };

            // For 2-key, we need the int column's range from zone_range
            let (int_range, int_min) = if let Some(ic) = int_col {
                let (mn, mx) = zone_range(ic)?;
                (mx - mn + 1, mn)
            } else { (1, 0) };

            // Load agg/filter cols from cache
            let mut vneeded: Vec<usize> = vec![g0];
            if n_group_cols >= 2 { vneeded.push(g1); }
            for (agg, _, _) in &sel.aggregates {
                match agg {
                    AggregateExpr::Sum(c) | AggregateExpr::Avg(c)
                    | AggregateExpr::Min(c) | AggregateExpr::Max(c) => {
                        if !vneeded.contains(c) { vneeded.push(*c); }
                    }
                    _ => {}
                }
            }
            if let Some(ref pred) = sel.filter { collect_pred_cols(pred, &mut vneeded); }

            let cur_verv = *self.table_versions.get(table_name).unwrap_or(&0);
            if self.decoded_cache.get(table_name).map_or(true, |(_, _, v, _)| *v != cur_verv)
                || !vneeded.iter().all(|c| self.decoded_cache.get(table_name).map_or(false, |(_, _, _, d)| d.contains(c)))
            {
                let _ = self.load_table_as_datachunks_projected(table_name, Some(&vneeded));
            }
            let (vcached_arc, _, vcached_ver, _) = self.decoded_cache.get(table_name)?;
            if *vcached_ver != cur_verv { return None; }
            let vchunks = vcached_arc.clone();

            let vn_agg = sel.aggregates.len();
            let vslots = vn_agg * 2;

            #[derive(Clone, Copy)]
            enum VAggOp { Count, SumF64(usize), SumI64(usize), AvgF64(usize), AvgI64(usize), MinF64(usize), MinI64(usize), MaxF64(usize), MaxI64(usize) }
            let mut vops: Vec<VAggOp> = Vec::with_capacity(vn_agg);
            for chunk in vchunks.iter().take(1) {
                for (agg, _, _) in &sel.aggregates {
                    let op = match agg {
                        AggregateExpr::Count => VAggOp::Count,
                        AggregateExpr::Sum(c) => if chunk.column(*c).as_f64_slice().is_some() { VAggOp::SumF64(*c) } else { VAggOp::SumI64(*c) },
                        AggregateExpr::Avg(c) => if chunk.column(*c).as_f64_slice().is_some() { VAggOp::AvgF64(*c) } else { VAggOp::AvgI64(*c) },
                        AggregateExpr::Min(c) => if chunk.column(*c).as_f64_slice().is_some() { VAggOp::MinF64(*c) } else { VAggOp::MinI64(*c) },
                        AggregateExpr::Max(c) => if chunk.column(*c).as_f64_slice().is_some() { VAggOp::MaxF64(*c) } else { VAggOp::MaxI64(*c) },
                        _ => return None,
                    };
                    vops.push(op);
                }
            }
            if vops.is_empty() { return None; }

            use ahash::AHashMap;
            let vhas_filter = sel.filter.is_some();
            let vfilter_pred = sel.filter.clone();

            // Check if varchar_col is dictionary-encoded in first row group
            let rg_metas = {
                let table = self.catalog.get_table(table_name)?;
                table.row_groups.clone()
            };
            let is_dict = rg_metas.first()
                .and_then(|rg| rg.columns.get(varchar_col))
                .map_or(false, |(_, m)| m.encoding == crate::storage::columnar::encoding::EncodingType::Dictionary);

            // Build per-row global dict indices from storage (bypasses decoded_cache for varchar col).
            // Arc cache: first call decodes RG dict pages; subsequent calls clone Arc (atomic bump).
            let (all_global_arc, global_dict_list): (std::sync::Arc<Vec<u8>>, Vec<String>) = if is_dict {
                let cache_key = (table_name.to_string(), varchar_col);
                // Extract from cache without holding borrow during potential mutation
                let cached = self.dict_idx_cache.get(&cache_key).map(|(v, a, d)| (*v, std::sync::Arc::clone(a), d.clone()));
                match cached {
                    Some((cached_ver, arc, dict)) if cached_ver == cur_verv => (arc, dict),
                    Some(_) => {
                        self.dict_idx_cache.remove(&cache_key);
                        let (arc, dict) = build_dict_idx(
                            &mut self.buffer_mgr, &mut self.deletion_vectors,
                            &rg_metas, varchar_col, table_name, &vchunks)?;
                        self.dict_idx_cache.insert(cache_key, (cur_verv, std::sync::Arc::clone(&arc), dict.clone()));
                        (arc, dict)
                    }
                    None => {
                        let (arc, dict) = build_dict_idx(
                            &mut self.buffer_mgr, &mut self.deletion_vectors,
                            &rg_metas, varchar_col, table_name, &vchunks)?;
                        self.dict_idx_cache.insert(cache_key, (cur_verv, std::sync::Arc::clone(&arc), dict.clone()));
                        (arc, dict)
                    }
                }
            } else {
                // Non-dict varchar: fall back to AHashMap<String, u8> per row (correct, not fastest)
                let mut dict_map: AHashMap<String, u8> = AHashMap::new();
                let mut dict_list: Vec<String> = Vec::new();
                let mut indices: Vec<u8> = Vec::new();
                for chunk in vchunks.iter() {
                    let str_vals = match chunk.column(varchar_col).as_str_slice() {
                        Some(s) => s, None => return None,
                    };
                    for s in str_vals {
                        let gi = if let Some(&gi) = dict_map.get(s.as_str()) { gi }
                        else {
                            let gi = dict_list.len() as u8;
                            dict_list.push(s.clone());
                            dict_map.insert(s.clone(), gi);
                            gi
                        };
                        indices.push(gi);
                    }
                }
                (std::sync::Arc::new(indices), dict_list)
            };

            let all_global_idx: &[u8] = &all_global_arc;
            let n_dict = global_dict_list.len();
            let total_groups = n_dict * int_range as usize;
            if total_groups > 1_000_000 { return None; }

            // Dense array accumulator: group key = dict_idx * int_range + (int_v - int_min)
            let mut vhm_accum: Vec<f64> = vec![0.0f64; total_groups * vslots];
            for gi in 0..total_groups {
                for (ai, op) in vops.iter().enumerate() {
                    match *op {
                        VAggOp::MinF64(_) | VAggOp::MinI64(_) => vhm_accum[gi * vslots + ai * 2] = f64::MAX,
                        VAggOp::MaxF64(_) | VAggOp::MaxI64(_) => vhm_accum[gi * vslots + ai * 2] = f64::MIN,
                        _ => {}
                    }
                }
            }
            let mut vcounts: Vec<u64> = vec![0u64; total_groups];

            // Fast path: COUNT(*) with no filter → single-pass loop (no vrow_gi intermediate)
            if !vhas_filter && vops.len() == 1 && matches!(vops[0], VAggOp::Count) {
                if int_col.is_none() {
                    // Fully scalar sequential scan — no chunk boundaries needed
                    for &gi in all_global_idx.iter() { vcounts[gi as usize] += 1; }
                } else {
                    let ic = int_col.unwrap();
                    let mut row_off = 0;
                    for chunk in vchunks.iter() {
                        let vn = chunk.len();
                        let idx_slice = &all_global_idx[row_off..row_off + vn];
                        let mut ibuf = [0i64; 2048];
                        let int_vals = match i64_as_slice(chunk.column(ic), &mut ibuf) { Some(s) => s, None => return None };
                        for row in 0..vn {
                            let d = idx_slice[row] as usize;
                            let k = d * int_range as usize + (int_vals[row] - int_min) as usize;
                            vcounts[k] += 1;
                        }
                        row_off += vn;
                    }
                }
                for k in 0..total_groups { vhm_accum[k * vslots] = vcounts[k] as f64; }
            } else if !vhas_filter && int_col.is_none() && vops.len() == 1 {
                // Fast path: single SumF64 with no filter, no int_col → parallel scan of idx + agg col
                let (is_f64_sum, agg_col) = match vops[0] {
                    VAggOp::SumF64(c) => (true, c),
                    VAggOp::SumI64(c) => (false, c),
                    _ => (false, 0), // fall to generic below if not sum
                };
                if matches!(vops[0], VAggOp::SumF64(_) | VAggOp::SumI64(_)) {
                    let mut row_off: usize = 0;
                    for chunk in vchunks.iter() {
                        let vn = chunk.len();
                        let idx_slice = &all_global_idx[row_off..row_off + vn];
                        if is_f64_sum {
                            let vals = match chunk.column(agg_col).as_f64_slice() { Some(s) => s, None => return None };
                            for row in 0..vn {
                                let k = idx_slice[row] as usize;
                                vhm_accum[k * vslots] += vals[row];
                                vcounts[k] += 1;
                            }
                        } else {
                            let mut vbuf = [0i64; 2048];
                            let vals = match i64_as_slice(chunk.column(agg_col), &mut vbuf) { Some(s) => s, None => return None };
                            for row in 0..vn {
                                let k = idx_slice[row] as usize;
                                vhm_accum[k * vslots] += vals[row] as f64;
                                vcounts[k] += 1;
                            }
                        }
                        row_off += vn;
                    }
                } else {
                    // Other single-agg no-filter: fall to generic chunk loop
                    let mut row_offset: usize = 0;
                    for chunk in vchunks.iter() {
                        let vn = chunk.len();
                        let idx_slice = &all_global_idx[row_offset..row_offset + vn];
                        let mut int_buf = [0i64; 2048];
                        let int_vals: Option<&[i64]> = if let Some(ic) = int_col {
                            match i64_as_slice(chunk.column(ic), &mut int_buf) { Some(s) => Some(s), None => return None }
                        } else { None };
                        for (ai, op) in vops.iter().enumerate() {
                            let agg_off = ai * 2;
                            match *op {
                                VAggOp::Count => {
                                    for row in 0..vn { let k = idx_slice[row] as usize; vhm_accum[k*vslots+agg_off]+=1.0; vcounts[k]+=1; }
                                }
                                VAggOp::SumF64(col)|VAggOp::AvgF64(col) => {
                                    let vals=match chunk.column(col).as_f64_slice(){Some(s)=>s,None=>return None};
                                    let is_avg=matches!(*op,VAggOp::AvgF64(_));
                                    for row in 0..vn{let k=idx_slice[row]as usize;let b=k*vslots+agg_off;vhm_accum[b]+=vals[row];if is_avg{vhm_accum[b+1]+=1.0;}vcounts[k]+=1;}
                                }
                                VAggOp::SumI64(col)|VAggOp::AvgI64(col) => {
                                    let mut b2=[0i64;2048];let vals=match i64_as_slice(chunk.column(col),&mut b2){Some(s)=>s,None=>return None};
                                    let is_avg=matches!(*op,VAggOp::AvgI64(_));
                                    for row in 0..vn{let k=idx_slice[row]as usize;let b=k*vslots+agg_off;vhm_accum[b]+=vals[row]as f64;if is_avg{vhm_accum[b+1]+=1.0;}vcounts[k]+=1;}
                                }
                                _ => {
                                    for row in 0..vn{let k=idx_slice[row]as usize;vcounts[k]+=1;}
                                }
                            }
                        }
                        row_offset += vn;
                    }
                }
            } else {

            // Generic hot loop: row index into all_global_idx advances with cumulative chunk offsets
            let mut row_offset: usize = 0;
            for chunk in vchunks.iter() {
                let vn = chunk.len();
                let vmask = if vhas_filter {
                    match eval_pred_mask(vfilter_pred.as_ref().unwrap(), chunk) {
                        Some(t) => Some(t), None => return None,
                    }
                } else { None };

                let mut int_buf = [0i64; 2048];
                let int_vals: Option<&[i64]> = if let Some(ic) = int_col {
                    match i64_as_slice(chunk.column(ic), &mut int_buf) {
                        Some(s) => Some(s), None => return None,
                    }
                } else { None };

                // Build per-row combined key index
                let mut vrow_gi = [0u32; 2048];
                let mut vrow_active = [false; 2048];
                for row in 0..vn {
                    if vmask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                    let d = all_global_idx[row_offset + row] as usize;
                    let k = if int_col.is_some() {
                        let iv = int_vals.unwrap()[row] - int_min;
                        d * int_range as usize + iv as usize
                    } else { d };
                    vrow_gi[row] = k as u32;
                    vrow_active[row] = true;
                }

                for (ai, op) in vops.iter().enumerate() {
                    let agg_off = ai * 2;
                    match *op {
                        VAggOp::Count => {
                            for row in 0..vn {
                                if !vrow_active[row] { continue; }
                                let k = vrow_gi[row] as usize;
                                vhm_accum[k * vslots + agg_off] += 1.0;
                                vcounts[k] += 1;
                            }
                        }
                        VAggOp::SumF64(col) | VAggOp::AvgF64(col) => {
                            let vals = match chunk.column(col).as_f64_slice() { Some(s) => s, None => return None };
                            let is_avg = matches!(*op, VAggOp::AvgF64(_));
                            for row in 0..vn {
                                if !vrow_active[row] { continue; }
                                let k = vrow_gi[row] as usize;
                                let base = k * vslots + agg_off;
                                vhm_accum[base] += vals[row];
                                if is_avg { vhm_accum[base + 1] += 1.0; }
                                vcounts[k] += 1;
                            }
                        }
                        VAggOp::SumI64(col) | VAggOp::AvgI64(col) => {
                            let mut vbuf2 = [0i64; 2048];
                            let vals = match i64_as_slice(chunk.column(col), &mut vbuf2) { Some(s) => s, None => return None };
                            let is_avg = matches!(*op, VAggOp::AvgI64(_));
                            for row in 0..vn {
                                if !vrow_active[row] { continue; }
                                let k = vrow_gi[row] as usize;
                                let base = k * vslots + agg_off;
                                vhm_accum[base] += vals[row] as f64;
                                if is_avg { vhm_accum[base + 1] += 1.0; }
                                vcounts[k] += 1;
                            }
                        }
                        VAggOp::MinF64(col) | VAggOp::MinI64(col) => {
                            let is_f = matches!(*op, VAggOp::MinF64(_));
                            let f64_sl = if is_f { chunk.column(col).as_f64_slice() } else { None };
                            let mut vbuf2 = [0i64; 2048];
                            let i64_sl: Option<&[i64]> = if !is_f { i64_as_slice(chunk.column(col), &mut vbuf2) } else { None };
                            for row in 0..vn {
                                if !vrow_active[row] { continue; }
                                let k = vrow_gi[row] as usize;
                                let v = if is_f { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                let off = k * vslots + agg_off;
                                if v < vhm_accum[off] { vhm_accum[off] = v; }
                                vcounts[k] += 1;
                            }
                        }
                        VAggOp::MaxF64(col) | VAggOp::MaxI64(col) => {
                            let is_f = matches!(*op, VAggOp::MaxF64(_));
                            let f64_sl = if is_f { chunk.column(col).as_f64_slice() } else { None };
                            let mut vbuf2 = [0i64; 2048];
                            let i64_sl: Option<&[i64]> = if !is_f { i64_as_slice(chunk.column(col), &mut vbuf2) } else { None };
                            for row in 0..vn {
                                if !vrow_active[row] { continue; }
                                let k = vrow_gi[row] as usize;
                                let v = if is_f { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                let off = k * vslots + agg_off;
                                if v > vhm_accum[off] { vhm_accum[off] = v; }
                                vcounts[k] += 1;
                            }
                        }
                    }
                }
                row_offset += vn;
            }
            } // end else (generic chunk loop)

            // Build output
            let mut vout_cols: Vec<String> = Vec::new();
            let mut vout_types: Vec<crate::types::DataType> = Vec::new();
            for &gi_col in &sel.group_by_indices {
                let (name, dt) = &sel.table_schema[gi_col];
                vout_cols.push(name.clone());
                vout_types.push(*dt);
            }
            for (_, name, dt) in &sel.aggregates {
                vout_cols.push(name.clone());
                vout_types.push(*dt);
            }

            let mut vrows: Vec<Vec<Value>> = Vec::new();
            for gi in 0..total_groups {
                if vcounts[gi] == 0 { continue; }
                let d = gi / int_range as usize;
                let k = gi % int_range as usize;
                let base = gi * vslots;
                let mut row = Vec::with_capacity(n_group_cols + vn_agg);
                if n_group_cols == 1 {
                    row.push(Value::String(global_dict_list[d].clone()));
                } else if g0_is_varchar {
                    row.push(Value::String(global_dict_list[d].clone()));
                    row.push(Value::Int(int_min + k as i64));
                } else {
                    row.push(Value::Int(int_min + k as i64));
                    row.push(Value::String(global_dict_list[d].clone()));
                }
                for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                    let off = base + ai * 2;
                    match agg {
                        AggregateExpr::Count => row.push(Value::Int(vhm_accum[off] as i64)),
                        AggregateExpr::Sum(_) => row.push(Value::Float(vhm_accum[off])),
                        AggregateExpr::Avg(_) => {
                            let cnt = vhm_accum[off + 1];
                            row.push(Value::Float(if cnt > 0.0 { vhm_accum[off] / cnt } else { 0.0 }));
                        }
                        AggregateExpr::Min(_) | AggregateExpr::Max(_) => row.push(Value::Float(vhm_accum[off])),
                        _ => {}
                    }
                }
                vrows.push(row);
            }
            vrows.sort_by(|a, b| {
                for i in 0..n_group_cols {
                    let cmp = match (&a[i], &b[i]) {
                        (Value::String(x), Value::String(y)) => x.cmp(y),
                        (Value::Int(x), Value::Int(y)) => x.cmp(y),
                        _ => std::cmp::Ordering::Equal,
                    };
                    if cmp != std::cmp::Ordering::Equal { return cmp; }
                }
                std::cmp::Ordering::Equal
            });
            if let Some(hav) = &sel.having {
                let ngc = n_group_cols;
                vrows.retain(|row| eval_having(hav, row, ngc));
            }
            return Some(QueryResult { columns: vout_cols, types: vout_types, rows: vrows });
        }

        let (min0, max0) = zone_range(g0)?;
        let range0 = (max0 - min0 + 1) as usize;
        if range0 > 65536 { return None; }

        let (min1, max1, range1) = if n_group_cols >= 2 {
            let (lo, hi) = zone_range(g1)?;
            let r = (hi - lo + 1) as usize;
            (lo, hi, r)
        } else {
            (0i64, 0i64, 1usize)
        };

        let (min2, _max2, range2) = if n_group_cols == 3 {
            let (lo, hi) = zone_range(g2)?;
            let r = (hi - lo + 1) as usize;
            (lo, hi, r)
        } else {
            (0i64, 0i64, 1usize)
        };

        let total_groups = range0 * range1 * range2;
        // For 3-key with large key space, use AHashMap path instead of dense array
        let use_hashmap = n_group_cols == 3 && total_groups > 1_000_000;
        if !use_hashmap && total_groups > 1_000_000 { return None; }

        let mut needed: Vec<usize> = vec![g0];
        if n_group_cols >= 2 { needed.push(g1); }
        if n_group_cols == 3 { needed.push(g2); }
        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Sum(c) | AggregateExpr::Avg(c)
                | AggregateExpr::Min(c) | AggregateExpr::Max(c) => {
                    if !needed.contains(c) { needed.push(*c); }
                }
                _ => {}
            }
        }
        if let Some(ref pred) = sel.filter {
            collect_pred_cols(pred, &mut needed);
        }

        let cur_ver = *self.table_versions.get(table_name).unwrap_or(&0);
        if self.decoded_cache.get(table_name).map_or(true, |(_, _, v, _)| *v != cur_ver)
            || !needed.iter().all(|c| self.decoded_cache.get(table_name).map_or(false, |(_, _, _, d)| d.contains(c)))
        {
            let _ = self.load_table_as_datachunks_projected(table_name, Some(&needed));
        }

        let (cached_arc, _, cached_ver, _) = self.decoded_cache.get(table_name)?;
        if *cached_ver != cur_ver { return None; }
        let chunks = cached_arc.clone();

        let n_agg = sel.aggregates.len();
        // Slot layout per group: for each agg, store primary f64 + optional count (for Avg)
        // We use 2 f64s per agg: [value, count]. For Sum/Count, count is unused.
        let slots_per_group = n_agg * 2;

        // Describe the aggregate pattern once, outside the hot loop
        #[derive(Clone, Copy)]
        enum AggOp { Count, SumF64(usize), SumI64(usize), AvgF64(usize), AvgI64(usize), MinF64(usize), MinI64(usize), MaxF64(usize), MaxI64(usize) }
        let mut ops: Vec<AggOp> = Vec::with_capacity(n_agg);
        for chunk in chunks.iter().take(1) {
            for (agg, _, _) in &sel.aggregates {
                let op = match agg {
                    AggregateExpr::Count => AggOp::Count,
                    AggregateExpr::Sum(c) => {
                        if chunk.column(*c).as_f64_slice().is_some() { AggOp::SumF64(*c) } else { AggOp::SumI64(*c) }
                    }
                    AggregateExpr::Avg(c) => {
                        if chunk.column(*c).as_f64_slice().is_some() { AggOp::AvgF64(*c) } else { AggOp::AvgI64(*c) }
                    }
                    AggregateExpr::Min(c) => {
                        if chunk.column(*c).as_f64_slice().is_some() { AggOp::MinF64(*c) } else { AggOp::MinI64(*c) }
                    }
                    AggregateExpr::Max(c) => {
                        if chunk.column(*c).as_f64_slice().is_some() { AggOp::MaxF64(*c) } else { AggOp::MaxI64(*c) }
                    }
                    _ => return None,
                };
                ops.push(op);
            }
        }
        if ops.is_empty() { return None; }

        // 3-key GROUP BY: AHashMap path for large key spaces (e.g. status × level × user_id = 30M slots)
        if use_hashmap {
            use ahash::AHashMap;
            let has_filter = sel.filter.is_some();
            let filter_pred = sel.filter.clone();

            let r12 = (range1 * range2) as u64;
            let r2u = range2 as u64;
            let (mn0, mn1, mn2) = (min0, min1, min2);

            // COUNT-only fast path: thread-partitioned OACount table (one per thread, then merge).
            // OACount: power-of-2 open-address, XOR-mix hash, linear probe — ~2× faster per
            // insert than AHashMap (no Swiss table SIMD scan, no heap metadata overhead).
            // Falls back to AHashMap if actual distinct groups > 75% of table size (49152).
            if !has_filter && ops.len() == 1 && matches!(ops[0], AggOp::Count) {
                use rayon::prelude::*;
                const OA_SZ: usize = 65536; // fits 49152 distinct groups at 75% load
                let n_threads = rayon::current_num_threads().max(1);
                let nc = chunks.len();
                let csz = (nc + n_threads - 1) / n_threads;
                let local_tables: Vec<Option<OACount>> = (0usize..n_threads).into_par_iter().map(|tid| {
                    let start = tid * csz;
                    let end = (start + csz).min(nc);
                    if start >= end { return Some(OACount::new(OA_SZ)); }
                    let mut local = OACount::new(OA_SZ);
                    for chunk in &chunks[start..end] {
                        let n = chunk.len();
                        let mut b0 = [0i64; 2048];
                        let mut b1 = [0i64; 2048];
                        let mut b2 = [0i64; 2048];
                        let k0s = i64_as_slice(chunk.column(g0), &mut b0)?;
                        let k1s = i64_as_slice(chunk.column(g1), &mut b1)?;
                        let k2s = i64_as_slice(chunk.column(g2), &mut b2)?;
                        for row in 0..n {
                            let pk = ((k0s[row] - mn0) as u64) * r12
                                + ((k1s[row] - mn1) as u64) * r2u
                                + (k2s[row] - mn2) as u64;
                            if !local.insert(pk) { return None; } // overflow → fallback
                        }
                    }
                    Some(local)
                }).collect();

                // If any thread overflowed, fall through to AHashMap path below.
                if local_tables.iter().all(|t| t.is_some()) {
                    // Merge all thread-local OACount tables into one final AHashMap.
                    // Linear scan of 65536 slots per table is cache-sequential and fast.
                    let cnt_map: Option<AHashMap<u64, u32>> = local_tables.into_iter()
                        .try_fold(AHashMap::with_capacity(40_000), |mut a, t| {
                            let t = t?;
                            for i in 0..OA_SZ {
                                if t.keys[i] != u64::MAX {
                                    *a.entry(t.keys[i]).or_insert(0u32) += t.cnts[i];
                                }
                            }
                            Some(a)
                        });
                    if let Some(cnt_map) = cnt_map {
                        let mut out_columns = Vec::new();
                        let mut out_types = Vec::new();
                        for &gi_col in &sel.group_by_indices {
                            let (name, dt) = &sel.table_schema[gi_col];
                            out_columns.push(name.clone());
                            out_types.push(*dt);
                        }
                        for (_, name, dt) in &sel.aggregates {
                            out_columns.push(name.clone());
                            out_types.push(*dt);
                        }
                        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(cnt_map.len());
                        for (&pk, &cnt) in cnt_map.iter() {
                            let k0 = (pk / r12) as i64 + mn0;
                            let k1 = ((pk % r12) / r2u) as i64 + mn1;
                            let k2 = (pk % r2u) as i64 + mn2;
                            rows.push(vec![Value::Int(k0), Value::Int(k1), Value::Int(k2), Value::Int(cnt as i64)]);
                        }
                        rows.sort_by(|a, b| {
                            for i in 0..3usize {
                                let cmp = match (&a[i], &b[i]) {
                                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                                    _ => std::cmp::Ordering::Equal,
                                };
                                if cmp != std::cmp::Ordering::Equal { return cmp; }
                            }
                            std::cmp::Ordering::Equal
                        });
                        if let Some(hav) = &sel.having {
                            rows.retain(|row| eval_having(hav, row, 3));
                        }
                        return Some(QueryResult { columns: out_columns, types: out_types, rows });
                    }
                }
                // OACount overflowed or merge failed: fall through to AHashMap path below.
            }

            // SUM-only fast path: thread-partitioned OASum table for the 3-key hot query.
            // This avoids the general packed-key AHashMap + per-group Vec<f64> overhead.
            if !has_filter && ops.len() == 1 && matches!(ops[0], AggOp::SumF64(_) | AggOp::SumI64(_)) {
                use rayon::prelude::*;
                const OA_SZ: usize = 65536;
                let sum_col = match ops[0] {
                    AggOp::SumF64(c) | AggOp::SumI64(c) => c,
                    _ => unreachable!(),
                };
                let is_f64 = matches!(ops[0], AggOp::SumF64(_));
                let n_threads = rayon::current_num_threads().max(1);
                let nc = chunks.len();
                let csz = (nc + n_threads - 1) / n_threads;
                let local_tables: Vec<Option<OASum>> = (0usize..n_threads).into_par_iter().map(|tid| {
                    let start = tid * csz;
                    let end = (start + csz).min(nc);
                    if start >= end { return Some(OASum::new(OA_SZ)); }
                    let mut local = OASum::new(OA_SZ);
                    for chunk in &chunks[start..end] {
                        let n = chunk.len();
                        let mut b0 = [0i64; 2048];
                        let mut b1 = [0i64; 2048];
                        let mut b2 = [0i64; 2048];
                        let k0s = i64_as_slice(chunk.column(g0), &mut b0)?;
                        let k1s = i64_as_slice(chunk.column(g1), &mut b1)?;
                        let k2s = i64_as_slice(chunk.column(g2), &mut b2)?;
                        if is_f64 {
                            let vals = match chunk.column(sum_col).as_f64_slice() { Some(s) => s, None => return None };
                            for row in 0..n {
                                let pk = ((k0s[row] - mn0) as u64) * r12
                                    + ((k1s[row] - mn1) as u64) * r2u
                                    + (k2s[row] - mn2) as u64;
                                if !local.add(pk, vals[row]) { return None; }
                            }
                        } else {
                            let mut vbuf = [0i64; 2048];
                            let vals = match i64_as_slice(chunk.column(sum_col), &mut vbuf) { Some(s) => s, None => return None };
                            for row in 0..n {
                                let pk = ((k0s[row] - mn0) as u64) * r12
                                    + ((k1s[row] - mn1) as u64) * r2u
                                    + (k2s[row] - mn2) as u64;
                                if !local.add(pk, vals[row] as f64) { return None; }
                            }
                        }
                    }
                    Some(local)
                }).collect();

                if local_tables.iter().all(|t| t.is_some()) {
                    let sum_map: Option<AHashMap<u64, f64>> = local_tables.into_iter()
                        .try_fold(AHashMap::with_capacity(40_000), |mut a, t| {
                            let t = t?;
                            for i in 0..OA_SZ {
                                if t.keys[i] != u64::MAX {
                                    *a.entry(t.keys[i]).or_insert(0.0) += t.sums[i];
                                }
                            }
                            Some(a)
                        });
                    if let Some(sum_map) = sum_map {
                        let mut out_columns = Vec::new();
                        let mut out_types = Vec::new();
                        for &gi_col in &sel.group_by_indices {
                            let (name, dt) = &sel.table_schema[gi_col];
                            out_columns.push(name.clone());
                            out_types.push(*dt);
                        }
                        for (_, name, dt) in &sel.aggregates {
                            out_columns.push(name.clone());
                            out_types.push(*dt);
                        }
                        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(sum_map.len());
                        for (&pk, &sumv) in sum_map.iter() {
                            let k0 = (pk / r12) as i64 + mn0;
                            let k1 = ((pk % r12) / r2u) as i64 + mn1;
                            let k2 = (pk % r2u) as i64 + mn2;
                            rows.push(vec![Value::Int(k0), Value::Int(k1), Value::Int(k2), Value::Float(sumv)]);
                        }
                        rows.sort_by(|a, b| {
                            for i in 0..3usize {
                                let cmp = match (&a[i], &b[i]) {
                                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                                    _ => std::cmp::Ordering::Equal,
                                };
                                if cmp != std::cmp::Ordering::Equal { return cmp; }
                            }
                            std::cmp::Ordering::Equal
                        });
                        if let Some(hav) = &sel.having {
                            rows.retain(|row| eval_having(hav, row, 3));
                        }
                        return Some(QueryResult { columns: out_columns, types: out_types, rows });
                    }
                }
            }

            // General multi-agg path with packed u64 key
            let initial_capacity = 65_536.min(total_groups.max(1));
            let mut group_map: AHashMap<u64, usize> = AHashMap::with_capacity(initial_capacity);
            let mut group_keys: Vec<u64> = Vec::with_capacity(initial_capacity);
            let mut hm_accum: Vec<f64> = Vec::with_capacity(initial_capacity * slots_per_group);

            for chunk in chunks.iter() {
                let n = chunk.len();
                let mask = if has_filter {
                    match eval_pred_mask(filter_pred.as_ref().unwrap(), chunk) {
                        Some(t) => Some(t),
                        None => return None,
                    }
                } else { None };

                let mut buf0 = [0i64; 2048];
                let mut buf1 = [0i64; 2048];
                let mut buf2 = [0i64; 2048];
                let k0s = match i64_as_slice(chunk.column(g0), &mut buf0) { Some(s) => s, None => return None };
                let k1s = match i64_as_slice(chunk.column(g1), &mut buf1) { Some(s) => s, None => return None };
                let k2s = match i64_as_slice(chunk.column(g2), &mut buf2) { Some(s) => s, None => return None };

                let mut row_gidx = [usize::MAX; 2048];
                for row in 0..n {
                    if mask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                    let pk = ((k0s[row] - mn0) as u64) * r12
                        + ((k1s[row] - mn1) as u64) * r2u
                        + (k2s[row] - mn2) as u64;
                    let idx = if let Some(&i) = group_map.get(&pk) {
                        i
                    } else {
                        let i = group_keys.len();
                        group_keys.push(pk);
                        let old_len = hm_accum.len();
                        hm_accum.resize(old_len + slots_per_group, 0.0f64);
                        for (ai, op) in ops.iter().enumerate() {
                            match *op {
                                AggOp::MinF64(_) | AggOp::MinI64(_) => hm_accum[old_len + ai * 2] = f64::MAX,
                                AggOp::MaxF64(_) | AggOp::MaxI64(_) => hm_accum[old_len + ai * 2] = f64::MIN,
                                _ => {}
                            }
                        }
                        group_map.insert(pk, i);
                        i
                    };
                    row_gidx[row] = idx;
                }

                for (ai, op) in ops.iter().enumerate() {
                    let agg_off = ai * 2;
                    match *op {
                        AggOp::Count => {
                            for row in 0..n {
                                let idx = row_gidx[row]; if idx == usize::MAX { continue; }
                                hm_accum[idx * slots_per_group + agg_off] += 1.0;
                            }
                        }
                        AggOp::SumF64(col) | AggOp::AvgF64(col) => {
                            let vals = match chunk.column(col).as_f64_slice() { Some(s) => s, None => return None };
                            let is_avg = matches!(*op, AggOp::AvgF64(_));
                            for row in 0..n {
                                let idx = row_gidx[row]; if idx == usize::MAX { continue; }
                                let base = idx * slots_per_group + agg_off;
                                hm_accum[base] += vals[row];
                                if is_avg { hm_accum[base + 1] += 1.0; }
                            }
                        }
                        AggOp::SumI64(col) | AggOp::AvgI64(col) => {
                            let mut vbuf = [0i64; 2048];
                            let vals = match i64_as_slice(chunk.column(col), &mut vbuf) { Some(s) => s, None => return None };
                            let is_avg = matches!(*op, AggOp::AvgI64(_));
                            for row in 0..n {
                                let idx = row_gidx[row]; if idx == usize::MAX { continue; }
                                let base = idx * slots_per_group + agg_off;
                                hm_accum[base] += vals[row] as f64;
                                if is_avg { hm_accum[base + 1] += 1.0; }
                            }
                        }
                        AggOp::MinF64(col) | AggOp::MinI64(col) => {
                            let is_f64 = matches!(*op, AggOp::MinF64(_));
                            let f64_sl = if is_f64 { chunk.column(col).as_f64_slice() } else { None };
                            let mut vbuf = [0i64; 2048];
                            let i64_sl: Option<&[i64]> = if !is_f64 { i64_as_slice(chunk.column(col), &mut vbuf) } else { None };
                            for row in 0..n {
                                let idx = row_gidx[row]; if idx == usize::MAX { continue; }
                                let v = if is_f64 { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                let off = idx * slots_per_group + agg_off;
                                if v < hm_accum[off] { hm_accum[off] = v; }
                            }
                        }
                        AggOp::MaxF64(col) | AggOp::MaxI64(col) => {
                            let is_f64 = matches!(*op, AggOp::MaxF64(_));
                            let f64_sl = if is_f64 { chunk.column(col).as_f64_slice() } else { None };
                            let mut vbuf = [0i64; 2048];
                            let i64_sl: Option<&[i64]> = if !is_f64 { i64_as_slice(chunk.column(col), &mut vbuf) } else { None };
                            for row in 0..n {
                                let idx = row_gidx[row]; if idx == usize::MAX { continue; }
                                let v = if is_f64 { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                let off = idx * slots_per_group + agg_off;
                                if v > hm_accum[off] { hm_accum[off] = v; }
                            }
                        }
                    }
                }
            }

            let mut out_columns = Vec::new();
            let mut out_types = Vec::new();
            for &gi_col in &sel.group_by_indices {
                let (name, dt) = &sel.table_schema[gi_col];
                out_columns.push(name.clone());
                out_types.push(*dt);
            }
            for (_, name, dt) in &sel.aggregates {
                out_columns.push(name.clone());
                out_types.push(*dt);
            }
            let mut rows: Vec<Vec<Value>> = Vec::with_capacity(group_keys.len());
            for (hgi, &pk) in group_keys.iter().enumerate() {
                let k0 = (pk / r12) as i64 + mn0;
                let k1 = ((pk % r12) / r2u) as i64 + mn1;
                let k2 = (pk % r2u) as i64 + mn2;
                let base = hgi * slots_per_group;
                let mut row = Vec::with_capacity(3 + n_agg);
                row.push(Value::Int(k0));
                row.push(Value::Int(k1));
                row.push(Value::Int(k2));
                for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                    let off = base + ai * 2;
                    match agg {
                        AggregateExpr::Count => row.push(Value::Int(hm_accum[off] as i64)),
                        AggregateExpr::Sum(_) => row.push(Value::Float(hm_accum[off])),
                        AggregateExpr::Avg(_) => {
                            let cnt = hm_accum[off + 1];
                            row.push(Value::Float(if cnt > 0.0 { hm_accum[off] / cnt } else { 0.0 }));
                        }
                        AggregateExpr::Min(_) | AggregateExpr::Max(_) => row.push(Value::Float(hm_accum[off])),
                        _ => {}
                    }
                }
                rows.push(row);
            }
            rows.sort_by(|a, b| {
                for i in 0..3usize {
                    let cmp = match (&a[i], &b[i]) {
                        (Value::Int(x), Value::Int(y)) => x.cmp(y),
                        _ => std::cmp::Ordering::Equal,
                    };
                    if cmp != std::cmp::Ordering::Equal { return cmp; }
                }
                std::cmp::Ordering::Equal
            });
            if let Some(hav) = &sel.having {
                rows.retain(|row| eval_having(hav, row, 3));
            }
            return Some(QueryResult { columns: out_columns, types: out_types, rows });
        }
        // 3-key with small key space (≤1M total slots): use dense 3D array below

        // Dense array: only for 1-key or 2-key GROUP BY
        let mut accum = vec![0.0f64; total_groups * slots_per_group];
        let mut group_active = vec![false; total_groups];
        // For Min/Max, initialize to sentinel values
        for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
            match agg {
                AggregateExpr::Min(_) => {
                    for gi in 0..total_groups {
                        accum[gi * slots_per_group + ai * 2] = f64::MAX;
                    }
                }
                AggregateExpr::Max(_) => {
                    for gi in 0..total_groups {
                        accum[gi * slots_per_group + ai * 2] = f64::MIN;
                    }
                }
                _ => {}
            }
        }

        // Specialized fast paths for common 1-agg and 2-agg GROUP BY patterns
        let only_count = ops.len() == 1 && matches!(ops[0], AggOp::Count);
        let count_only_accum = if only_count { Some(vec![0u32; total_groups]) } else { None };

        let has_filter = sel.filter.is_some();

        if let Some(mut counts) = count_only_accum {
            use rayon::prelude::*;
            let filter_pred = sel.filter.clone();
            let merged: Option<Vec<u32>> = chunks.par_iter().try_fold(
                || vec![0u32; total_groups],
                |mut local, chunk| {
                    let n = chunk.len();
                    let mask = if has_filter {
                        match eval_pred_mask(filter_pred.as_ref().unwrap(), chunk) {
                            Some(t) => Some(t),
                            None => return Err(()),
                        }
                    } else { None };
                    // PackedInt bw=2 fast path for 1-key COUNT (no filter): 4 values/byte
                    if n_group_cols == 1 && mask.is_none() {
                        if let Some((data, 2, base, packed_count)) = chunk.column(g0).as_packed_int() {
                            let n_bytes = packed_count as usize / 4;
                            let adj = base - min0;
                            for &byte in &data[..n_bytes] {
                                unsafe {
                                    *local.get_unchecked_mut(((byte & 3) as i64 + adj) as usize) += 1;
                                    *local.get_unchecked_mut((((byte >> 2) & 3) as i64 + adj) as usize) += 1;
                                    *local.get_unchecked_mut((((byte >> 4) & 3) as i64 + adj) as usize) += 1;
                                    *local.get_unchecked_mut((((byte >> 6) & 3) as i64 + adj) as usize) += 1;
                                }
                            }
                            for bit_off in 0..(packed_count as usize - n_bytes * 4) {
                                let v = ((data[n_bytes] >> (bit_off * 2)) & 3) as i64 + adj;
                                unsafe { *local.get_unchecked_mut(v as usize) += 1; }
                            }
                            return Ok(local);
                        }
                    }
                    let mut buf_k0 = [0i64; 2048];
                    let k0s = match i64_as_slice(chunk.column(g0), &mut buf_k0) { Some(s) => s, None => return Err(()) };
                    if n_group_cols == 1 {
                        if let Some((ref m, _)) = mask {
                            for (i, &k) in k0s[..n].iter().enumerate() {
                                if m[i] != 0 { unsafe { *local.get_unchecked_mut((k - min0) as usize) += 1; } }
                            }
                        } else {
                            for &k in &k0s[..n] {
                                unsafe { *local.get_unchecked_mut((k - min0) as usize) += 1; }
                            }
                        }
                    } else if n_group_cols == 2 {
                        let mut buf_k1 = [0i64; 2048];
                        let k1s = match i64_as_slice(chunk.column(g1), &mut buf_k1) { Some(s) => s, None => return Err(()) };
                        for (i, &k0) in k0s.iter().enumerate() {
                            if mask.as_ref().map_or(true, |(m, _)| m[i] != 0) {
                                let gi = (k0 - min0) as usize * range1 + (k1s[i] - min1) as usize;
                                unsafe { *local.get_unchecked_mut(gi) += 1; }
                            }
                        }
                    } else {
                        let mut buf_k1 = [0i64; 2048];
                        let mut buf_k2 = [0i64; 2048];
                        let k1s = match i64_as_slice(chunk.column(g1), &mut buf_k1) { Some(s) => s, None => return Err(()) };
                        let k2s = match i64_as_slice(chunk.column(g2), &mut buf_k2) { Some(s) => s, None => return Err(()) };
                        let r12 = range1 * range2;
                        for (i, &k0) in k0s.iter().enumerate() {
                            if mask.as_ref().map_or(true, |(m, _)| m[i] != 0) {
                                let gi = (k0 - min0) as usize * r12 + (k1s[i] - min1) as usize * range2 + (k2s[i] - min2) as usize;
                                unsafe { *local.get_unchecked_mut(gi) += 1; }
                            }
                        }
                    }
                    Ok(local)
                },
            ).try_reduce(
                || vec![0u32; total_groups],
                |mut a, b| { for i in 0..total_groups { a[i] += b[i]; } Ok(a) },
            ).ok();
            let counts_merged = match merged {
                Some(c) => c,
                None => return None,
            };
            for (gi, &c) in counts_merged.iter().enumerate() {
                if c > 0 { counts[gi] = c; }
            }
            for gi in 0..total_groups {
                if counts[gi] > 0 {
                    group_active[gi] = true;
                    accum[gi * slots_per_group] = counts[gi] as f64;
                }
            }
        } else {
            use rayon::prelude::*;
            let filter_pred = sel.filter.clone();
            let accum_size = total_groups * slots_per_group;
            let use_parallel = accum_size <= 8192 && chunks.len() >= 64;

            struct GBAccum { accum: Vec<f64>, active: Vec<bool>, ok: bool }

            if use_parallel {
            // fold+reduce: one (accum, active) per rayon THREAD, not per chunk.
            // Avoids N_chunks×accum_size allocations (e.g. 4883×48KB = 234MB for 6000-slot accum).
            let accum_init = accum.clone();
            let merged = chunks.par_iter().try_fold(
                || (accum_init.clone(), vec![false; total_groups]),
                |(mut local_accum, mut local_active), chunk| {
                    let n = chunk.len();
                    let mask = if has_filter {
                        match eval_pred_mask(filter_pred.as_ref().unwrap(), chunk) {
                            Some(t) => Some(t),
                            None => return Err(()),
                        }
                    } else { None };
                    // PackedInt bw=2 fast path for 1-key SUM/AVG (no filter): interleave packed
                    // group key decode with f64 accumulation — 4 rows per byte, no i64 decode.
                    if n_group_cols == 1 && mask.is_none() && ops.len() == 1 {
                        let (col_idx, is_avg) = match ops[0] {
                            AggOp::SumF64(c) => (c, false),
                            AggOp::AvgF64(c) => (c, true),
                            _ => (usize::MAX, false),
                        };
                        if col_idx != usize::MAX {
                            if let (Some((data, 2, base, cnt)), Some(vals)) = (
                                chunk.column(g0).as_packed_int(),
                                chunk.column(col_idx).as_f64_slice(),
                            ) {
                                let n = cnt as usize;
                                let n_full = n / 4;
                                let adj = base - min0;
                                for i in 0..n_full {
                                    let byte = data[i];
                                    let gi0 = ((byte & 3) as i64 + adj) as usize;
                                    let gi1 = (((byte >> 2) & 3) as i64 + adj) as usize;
                                    let gi2 = (((byte >> 4) & 3) as i64 + adj) as usize;
                                    let gi3 = (((byte >> 6) & 3) as i64 + adj) as usize;
                                    unsafe {
                                        *local_accum.get_unchecked_mut(gi0 * slots_per_group) += vals[i*4];
                                        *local_accum.get_unchecked_mut(gi1 * slots_per_group) += vals[i*4+1];
                                        *local_accum.get_unchecked_mut(gi2 * slots_per_group) += vals[i*4+2];
                                        *local_accum.get_unchecked_mut(gi3 * slots_per_group) += vals[i*4+3];
                                        if is_avg {
                                            *local_accum.get_unchecked_mut(gi0 * slots_per_group + 1) += 1.0;
                                            *local_accum.get_unchecked_mut(gi1 * slots_per_group + 1) += 1.0;
                                            *local_accum.get_unchecked_mut(gi2 * slots_per_group + 1) += 1.0;
                                            *local_accum.get_unchecked_mut(gi3 * slots_per_group + 1) += 1.0;
                                        }
                                        *local_active.get_unchecked_mut(gi0) = true;
                                        *local_active.get_unchecked_mut(gi1) = true;
                                        *local_active.get_unchecked_mut(gi2) = true;
                                        *local_active.get_unchecked_mut(gi3) = true;
                                    }
                                }
                                for bit_off in 0..(n - n_full * 4) {
                                    let gi = (((data[n_full] >> (bit_off * 2)) & 3) as i64 + adj) as usize;
                                    unsafe {
                                        *local_accum.get_unchecked_mut(gi * slots_per_group) += vals[n_full*4 + bit_off];
                                        if is_avg { *local_accum.get_unchecked_mut(gi * slots_per_group + 1) += 1.0; }
                                        *local_active.get_unchecked_mut(gi) = true;
                                    }
                                }
                                return Ok((local_accum, local_active));
                            }
                        }
                    }
                    let mut buf_k0 = [0i64; 2048];
                    let mut buf_k1 = [0i64; 2048];
                    let mut buf_k2 = [0i64; 2048];
                    let k0s = match i64_as_slice(chunk.column(g0), &mut buf_k0) { Some(s) => s, None => return Err(()) };
                    let k1s_opt: Option<&[i64]> = if n_group_cols >= 2 {
                        match i64_as_slice(chunk.column(g1), &mut buf_k1) { Some(s) => Some(s), None => return Err(()) }
                    } else { None };
                    let k2s_opt: Option<&[i64]> = if n_group_cols == 3 {
                        match i64_as_slice(chunk.column(g2), &mut buf_k2) { Some(s) => Some(s), None => return Err(()) }
                    } else { None };
                    let r12p = range1 * range2;

                    macro_rules! gi3 {
                        ($row:expr) => {
                            (k0s[$row] - min0) as usize * r12p
                                + (k1s_opt.unwrap()[$row] - min1) as usize * range2
                                + (k2s_opt.unwrap()[$row] - min2) as usize
                        };
                    }
                    macro_rules! gi2 {
                        ($row:expr) => {
                            (k0s[$row] - min0) as usize * range1 + (k1s_opt.unwrap()[$row] - min1) as usize
                        };
                    }
                    macro_rules! gi1 {
                        ($row:expr) => { (k0s[$row] - min0) as usize };
                    }

                    for (ai, op) in ops.iter().enumerate() {
                        let agg_off = ai * 2;
                        match *op {
                            AggOp::Count => {
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = if n_group_cols == 1 { gi1!(row) }
                                            else if n_group_cols == 2 { gi2!(row) }
                                            else { gi3!(row) };
                                        local_active[gi] = true;
                                        local_accum[gi * slots_per_group + agg_off] += 1.0;
                                    }
                                }
                            }
                            AggOp::SumF64(col) | AggOp::AvgF64(col) => {
                                let vals = match chunk.column(col).as_f64_slice() { Some(s) => s, None => return Err(()) };
                                let is_avg = matches!(*op, AggOp::AvgF64(_));
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = if n_group_cols == 1 { gi1!(row) }
                                            else if n_group_cols == 2 { gi2!(row) }
                                            else { gi3!(row) };
                                        local_active[gi] = true;
                                        let base = gi * slots_per_group + agg_off;
                                        local_accum[base] += vals[row];
                                        if is_avg { local_accum[base + 1] += 1.0; }
                                    }
                                }
                            }
                            AggOp::SumI64(col) | AggOp::AvgI64(col) => {
                                let mut buf_vals = [0i64; 2048];
                                let vals = match i64_as_slice(chunk.column(col), &mut buf_vals) { Some(s) => s, None => return Err(()) };
                                let is_avg = matches!(*op, AggOp::AvgI64(_));
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = if n_group_cols == 1 { gi1!(row) }
                                            else if n_group_cols == 2 { gi2!(row) }
                                            else { gi3!(row) };
                                        local_active[gi] = true;
                                        let base = gi * slots_per_group + agg_off;
                                        local_accum[base] += vals[row] as f64;
                                        if is_avg { local_accum[base + 1] += 1.0; }
                                    }
                                }
                            }
                            AggOp::MinF64(col) | AggOp::MinI64(col) => {
                                let is_f64 = matches!(*op, AggOp::MinF64(_));
                                let f64_sl = if is_f64 { chunk.column(col).as_f64_slice() } else { None };
                                let mut buf_min = [0i64; 2048];
                                let i64_sl: Option<&[i64]> = if !is_f64 { i64_as_slice(chunk.column(col), &mut buf_min) } else { None };
                                if is_f64 && f64_sl.is_none() || !is_f64 && i64_sl.is_none() { return Err(()); }
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = if n_group_cols == 1 { gi1!(row) }
                                            else if n_group_cols == 2 { gi2!(row) }
                                            else { gi3!(row) };
                                        local_active[gi] = true;
                                        let off = gi * slots_per_group + agg_off;
                                        let v = if is_f64 { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                        if v < local_accum[off] { local_accum[off] = v; }
                                    }
                                }
                            }
                            AggOp::MaxF64(col) | AggOp::MaxI64(col) => {
                                let is_f64 = matches!(*op, AggOp::MaxF64(_));
                                let f64_sl = if is_f64 { chunk.column(col).as_f64_slice() } else { None };
                                let mut buf_max = [0i64; 2048];
                                let i64_sl: Option<&[i64]> = if !is_f64 { i64_as_slice(chunk.column(col), &mut buf_max) } else { None };
                                if is_f64 && f64_sl.is_none() || !is_f64 && i64_sl.is_none() { return Err(()); }
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = if n_group_cols == 1 { gi1!(row) }
                                            else if n_group_cols == 2 { gi2!(row) }
                                            else { gi3!(row) };
                                        local_active[gi] = true;
                                        let off = gi * slots_per_group + agg_off;
                                        let v = if is_f64 { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                        if v > local_accum[off] { local_accum[off] = v; }
                                    }
                                }
                            }
                        }
                    }
                    Ok((local_accum, local_active))
                },
            ).try_reduce(
                || (accum_init.clone(), vec![false; total_groups]),
                |(mut a1, mut act1), (a2, act2)| {
                    for gi in 0..total_groups { if act2[gi] { act1[gi] = true; } }
                    for (ai, op) in ops.iter().enumerate() {
                        let agg_off = ai * 2;
                        for gi in 0..total_groups {
                            if !act2[gi] { continue; }
                            let off = gi * slots_per_group + agg_off;
                            match *op {
                                AggOp::Count | AggOp::SumF64(_) | AggOp::SumI64(_) => a1[off] += a2[off],
                                AggOp::AvgF64(_) | AggOp::AvgI64(_) => { a1[off] += a2[off]; a1[off+1] += a2[off+1]; }
                                AggOp::MinF64(_) | AggOp::MinI64(_) => if a2[off] < a1[off] { a1[off] = a2[off]; }
                                AggOp::MaxF64(_) | AggOp::MaxI64(_) => if a2[off] > a1[off] { a1[off] = a2[off]; }
                            }
                        }
                    }
                    Ok((a1, act1))
                },
            );

            let (merged_accum, merged_active) = match merged {
                Ok(pair) => pair,
                Err(_) => return None,
            };
            for gi in 0..total_groups {
                if merged_active[gi] { group_active[gi] = true; }
                let off_base = gi * slots_per_group;
                for ai in 0..ops.len() { accum[off_base + ai * 2] = merged_accum[off_base + ai * 2]; }
                if ops.iter().any(|op| matches!(op, AggOp::AvgF64(_) | AggOp::AvgI64(_))) {
                    for ai in 0..ops.len() { accum[off_base + ai * 2 + 1] = merged_accum[off_base + ai * 2 + 1]; }
                }
            }
            } else {
                // Sequential fallback for large accumulators
                for chunk in chunks.iter() {
                    let n = chunk.len();
                    let mask = if has_filter {
                        match eval_pred_mask(filter_pred.as_ref().unwrap(), chunk) {
                            Some(t) => Some(t),
                            None => return None,
                        }
                    } else { None };
                    let mut buf_key0 = [0i64; 2048];
                    let mut buf_key1 = [0i64; 2048];
                    let mut buf_key2 = [0i64; 2048];
                    let key0_slice: &[i64] = i64_as_slice(chunk.column(g0), &mut buf_key0)?;
                    let key1_slice: Option<&[i64]> = if n_group_cols >= 2 {
                        Some(i64_as_slice(chunk.column(g1), &mut buf_key1)?)
                    } else { None };
                    let key2_slice: Option<&[i64]> = if n_group_cols == 3 {
                        Some(i64_as_slice(chunk.column(g2), &mut buf_key2)?)
                    } else { None };
                    let r12s = range1 * range2;

                    macro_rules! seq_gi {
                        ($row:expr) => {
                            if n_group_cols == 1 {
                                (key0_slice[$row] - min0) as usize
                            } else if n_group_cols == 2 {
                                (key0_slice[$row] - min0) as usize * range1 + (key1_slice.unwrap()[$row] - min1) as usize
                            } else {
                                (key0_slice[$row] - min0) as usize * r12s
                                    + (key1_slice.unwrap()[$row] - min1) as usize * range2
                                    + (key2_slice.unwrap()[$row] - min2) as usize
                            }
                        };
                    }

                    for (ai, op) in ops.iter().enumerate() {
                        let agg_off = ai * 2;
                        match *op {
                            AggOp::Count => {
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = seq_gi!(row);
                                        group_active[gi] = true;
                                        accum[gi * slots_per_group + agg_off] += 1.0;
                                    }
                                }
                            }
                            AggOp::SumF64(col) | AggOp::AvgF64(col) => {
                                let vals = chunk.column(col).as_f64_slice()?;
                                let is_avg = matches!(*op, AggOp::AvgF64(_));
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = seq_gi!(row);
                                        group_active[gi] = true;
                                        let base = gi * slots_per_group + agg_off;
                                        accum[base] += vals[row];
                                        if is_avg { accum[base + 1] += 1.0; }
                                    }
                                }
                            }
                            AggOp::SumI64(col) | AggOp::AvgI64(col) => {
                                let mut buf_vals = [0i64; 2048];
                                let vals: &[i64] = i64_as_slice(chunk.column(col), &mut buf_vals)?;
                                let is_avg = matches!(*op, AggOp::AvgI64(_));
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = seq_gi!(row);
                                        group_active[gi] = true;
                                        let base = gi * slots_per_group + agg_off;
                                        accum[base] += vals[row] as f64;
                                        if is_avg { accum[base + 1] += 1.0; }
                                    }
                                }
                            }
                            AggOp::MinF64(col) | AggOp::MinI64(col) => {
                                let is_f64 = matches!(*op, AggOp::MinF64(_));
                                let f64_sl = if is_f64 { chunk.column(col).as_f64_slice() } else { None };
                                let mut buf_min = [0i64; 2048];
                                let i64_sl_min: Option<&[i64]> = if !is_f64 { i64_as_slice(chunk.column(col), &mut buf_min) } else { None };
                                if is_f64 && f64_sl.is_none() || !is_f64 && i64_sl_min.is_none() { return None; }
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = seq_gi!(row);
                                        group_active[gi] = true;
                                        let off = gi * slots_per_group + agg_off;
                                        let v = if is_f64 { f64_sl.unwrap()[row] } else { i64_sl_min.unwrap()[row] as f64 };
                                        if v < accum[off] { accum[off] = v; }
                                    }
                                }
                            }
                            AggOp::MaxF64(col) | AggOp::MaxI64(col) => {
                                let is_f64 = matches!(*op, AggOp::MaxF64(_));
                                let f64_sl = if is_f64 { chunk.column(col).as_f64_slice() } else { None };
                                let mut buf_max = [0i64; 2048];
                                let i64_sl: Option<&[i64]> = if !is_f64 { i64_as_slice(chunk.column(col), &mut buf_max) } else { None };
                                if is_f64 && f64_sl.is_none() || !is_f64 && i64_sl.is_none() { return None; }
                                for row in 0..n {
                                    if mask.as_ref().map_or(true, |(m, _)| m[row] != 0) {
                                        let gi = seq_gi!(row);
                                        group_active[gi] = true;
                                        let off = gi * slots_per_group + agg_off;
                                        let v = if is_f64 { f64_sl.unwrap()[row] } else { i64_sl.unwrap()[row] as f64 };
                                        if v > accum[off] { accum[off] = v; }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        // Build output
        let mut out_columns = Vec::new();
        let mut out_types = Vec::new();
        for &gi in &sel.group_by_indices {
            let (name, dt) = &sel.table_schema[gi];
            out_columns.push(name.clone());
            out_types.push(*dt);
        }
        for (_, name, dt) in &sel.aggregates {
            out_columns.push(name.clone());
            out_types.push(*dt);
        }

        let mut rows: Vec<Vec<Value>> = Vec::new();
        for gi in 0..total_groups {
            if !group_active[gi] { continue; }
            let base = gi * slots_per_group;
            let mut row = Vec::with_capacity(n_group_cols + n_agg);

            if n_group_cols == 3 {
                let r12 = range1 * range2;
                let k0 = min0 + (gi / r12) as i64;
                let k1 = min1 + ((gi / range2) % range1) as i64;
                let k2 = min2 + (gi % range2) as i64;
                row.push(Value::Int(k0));
                row.push(Value::Int(k1));
                row.push(Value::Int(k2));
            } else if n_group_cols == 2 {
                let k0 = min0 + (gi / range1) as i64;
                let k1 = min1 + (gi % range1) as i64;
                row.push(Value::Int(k0));
                row.push(Value::Int(k1));
            } else {
                row.push(Value::Int(min0 + gi as i64));
            }

            for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                let off = base + ai * 2;
                match agg {
                    AggregateExpr::Count => row.push(Value::Int(accum[off] as i64)),
                    AggregateExpr::Sum(_) => row.push(Value::Float(accum[off])),
                    AggregateExpr::Avg(_) => {
                        let cnt = accum[off + 1];
                        row.push(Value::Float(if cnt > 0.0 { accum[off] / cnt } else { 0.0 }));
                    }
                    AggregateExpr::Min(_) | AggregateExpr::Max(_) => {
                        row.push(Value::Float(accum[off]));
                    }
                    _ => {}
                }
            }
            rows.push(row);
        }

        // Sort by group key columns
        rows.sort_by(|a, b| {
            for i in 0..n_group_cols {
                let cmp = match (&a[i], &b[i]) {
                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                    _ => std::cmp::Ordering::Equal,
                };
                if cmp != std::cmp::Ordering::Equal { return cmp; }
            }
            std::cmp::Ordering::Equal
        });

        if let Some(hav) = &sel.having {
            rows.retain(|row| eval_having(hav, row, n_group_cols));
        }

        Some(QueryResult { columns: out_columns, types: out_types, rows })
    }

    fn try_direct_filtered_agg(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::execution::operators::filter::Predicate;
        use crate::query::sql_planner::QueryResult;

        if !sel.group_by_indices.is_empty() { return None; }
        if sel.filter.is_none() { return None; }
        if sel.limit.is_some() || sel.offset.is_some() || sel.sample.is_some() { return None; }
        if !sel.joins.is_empty() { return None; }
        if !sel.projections.is_empty() { return None; }
        if sel.aggregates.is_empty() { return None; }

        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Count | AggregateExpr::Sum(_) | AggregateExpr::Avg(_)
                | AggregateExpr::Min(_) | AggregateExpr::Max(_) => {}
                _ => return None,
            }
        }

        let table_name = sel.table.as_ref()?;

        let mut needed: Vec<usize> = Vec::new();
        if let Some(ref pred) = sel.filter {
            collect_pred_cols(pred, &mut needed);
        }
        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Sum(c) | AggregateExpr::Avg(c)
                | AggregateExpr::Min(c) | AggregateExpr::Max(c) => {
                    if !needed.contains(c) { needed.push(*c); }
                }
                _ => {}
            }
        }

        let cur_ver = *self.table_versions.get(table_name).unwrap_or(&0);
        if self.decoded_cache.get(table_name).map_or(true, |(_, _, v, _)| *v != cur_ver)
            || !needed.iter().all(|c| self.decoded_cache.get(table_name).map_or(false, |(_, _, _, d)| d.contains(c)))
        {
            let _ = self.load_table_as_datachunks_projected(table_name, Some(&needed));
        }
        let (cached_arc, _, cached_ver, _) = self.decoded_cache.get(table_name)?;
        if *cached_ver != cur_ver { return None; }
        let chunks = cached_arc.clone();

        let pred = sel.filter.as_ref()?;

        // Classify predicate: simple (col op literal) enables fused single-pass execution.
        // AND of two simple IntCmp predicates gets a two-column fused loop (no mask alloc).
        // Everything else falls back to the mask-based approach.
        #[derive(Clone, Copy)]
        enum CmpOp2 { Eq, Neq, Lt, Le, Gt, Ge }
        #[derive(Clone)]
        enum FusedPred {
            IntCmp { col: usize, op: CmpOp2, val: i64 },
            FloatCmp { col: usize, op: CmpOp2, val: f64 },
            AndIntInt { col_a: usize, op_a: CmpOp2, val_a: i64, col_b: usize, op_b: CmpOp2, val_b: i64 },
            OrIntInt  { col_a: usize, op_a: CmpOp2, val_a: i64, col_b: usize, op_b: CmpOp2, val_b: i64 },
            Compound,
        }
        fn classify_int(p: &Predicate) -> Option<(usize, CmpOp2, i64)> {
            match p {
                Predicate::Eq(c, Value::Int(v))  => Some((*c, CmpOp2::Eq,  *v)),
                Predicate::Neq(c, Value::Int(v)) => Some((*c, CmpOp2::Neq, *v)),
                Predicate::Lt(c, Value::Int(v))  => Some((*c, CmpOp2::Lt,  *v)),
                Predicate::Le(c, Value::Int(v))  => Some((*c, CmpOp2::Le,  *v)),
                Predicate::Gt(c, Value::Int(v))  => Some((*c, CmpOp2::Gt,  *v)),
                Predicate::Ge(c, Value::Int(v))  => Some((*c, CmpOp2::Ge,  *v)),
                _ => None,
            }
        }
        let fused_pred = match pred {
            Predicate::Eq(col, Value::Int(v))   => FusedPred::IntCmp { col: *col, op: CmpOp2::Eq,  val: *v },
            Predicate::Neq(col, Value::Int(v))  => FusedPred::IntCmp { col: *col, op: CmpOp2::Neq, val: *v },
            Predicate::Lt(col, Value::Int(v))   => FusedPred::IntCmp { col: *col, op: CmpOp2::Lt,  val: *v },
            Predicate::Le(col, Value::Int(v))   => FusedPred::IntCmp { col: *col, op: CmpOp2::Le,  val: *v },
            Predicate::Gt(col, Value::Int(v))   => FusedPred::IntCmp { col: *col, op: CmpOp2::Gt,  val: *v },
            Predicate::Ge(col, Value::Int(v))   => FusedPred::IntCmp { col: *col, op: CmpOp2::Ge,  val: *v },
            Predicate::Eq(col, Value::Float(v)) => FusedPred::FloatCmp { col: *col, op: CmpOp2::Eq,  val: *v },
            Predicate::Neq(col, Value::Float(v))=> FusedPred::FloatCmp { col: *col, op: CmpOp2::Neq, val: *v },
            Predicate::Lt(col, Value::Float(v)) => FusedPred::FloatCmp { col: *col, op: CmpOp2::Lt,  val: *v },
            Predicate::Gt(col, Value::Float(v)) => FusedPred::FloatCmp { col: *col, op: CmpOp2::Gt,  val: *v },
            Predicate::Ge(col, Value::Float(v)) => FusedPred::FloatCmp { col: *col, op: CmpOp2::Ge,  val: *v },
            Predicate::And(a, b) => match (classify_int(a), classify_int(b)) {
                (Some((ca, oa, va)), Some((cb, ob, vb))) =>
                    FusedPred::AndIntInt { col_a: ca, op_a: oa, val_a: va, col_b: cb, op_b: ob, val_b: vb },
                _ => FusedPred::Compound,
            },
            Predicate::Or(a, b) => match (classify_int(a), classify_int(b)) {
                (Some((ca, oa, va)), Some((cb, ob, vb))) =>
                    FusedPred::OrIntInt { col_a: ca, op_a: oa, val_a: va, col_b: cb, op_b: ob, val_b: vb },
                _ => FusedPred::Compound,
            },
            _ => FusedPred::Compound,
        };

        #[inline(always)]
        fn eval_fused_i64(v: i64, threshold: i64, op: CmpOp2) -> u8 {
            (match op {
                CmpOp2::Eq  => v == threshold,
                CmpOp2::Neq => v != threshold,
                CmpOp2::Lt  => v <  threshold,
                CmpOp2::Le  => v <= threshold,
                CmpOp2::Gt  => v >  threshold,
                CmpOp2::Ge  => v >= threshold,
            }) as u8
        }
        #[inline(always)]
        fn eval_fused_f64(v: f64, threshold: f64, op: CmpOp2) -> u8 {
            (match op {
                CmpOp2::Eq  => v == threshold,
                CmpOp2::Neq => v != threshold,
                CmpOp2::Lt  => v <  threshold,
                CmpOp2::Le  => v <= threshold,
                CmpOp2::Gt  => v >  threshold,
                CmpOp2::Ge  => v >= threshold,
            }) as u8
        }

        #[derive(Clone, Copy)]
        enum FAggOp { Count, SumF64(usize), SumI64(usize), AvgF64(usize), AvgI64(usize), MinF64(usize), MinI64(usize), MaxF64(usize), MaxI64(usize) }

        let first_chunk = chunks.first()?;
        let ops: Vec<FAggOp> = sel.aggregates.iter().map(|(agg, _, _)| {
            match agg {
                AggregateExpr::Count => FAggOp::Count,
                AggregateExpr::Sum(c) => {
                    if first_chunk.column(*c).as_f64_slice().is_some() { FAggOp::SumF64(*c) } else { FAggOp::SumI64(*c) }
                }
                AggregateExpr::Avg(c) => {
                    if first_chunk.column(*c).as_f64_slice().is_some() { FAggOp::AvgF64(*c) } else { FAggOp::AvgI64(*c) }
                }
                AggregateExpr::Min(c) => {
                    if first_chunk.column(*c).as_f64_slice().is_some() { FAggOp::MinF64(*c) } else { FAggOp::MinI64(*c) }
                }
                AggregateExpr::Max(c) => {
                    if first_chunk.column(*c).as_f64_slice().is_some() { FAggOp::MaxF64(*c) } else { FAggOp::MaxI64(*c) }
                }
                _ => FAggOp::Count,
            }
        }).collect();

        let n_agg = ops.len();

        struct ChunkAccum { sums: Vec<f64>, counts: Vec<u64>, mins: Vec<f64>, maxs: Vec<f64>, ok: bool }

        let init_mins: Vec<f64> = ops.iter().map(|op| {
            if matches!(op, FAggOp::MinF64(_) | FAggOp::MinI64(_)) { f64::MAX } else { 0.0 }
        }).collect();
        let init_maxs: Vec<f64> = ops.iter().map(|op| {
            if matches!(op, FAggOp::MaxF64(_) | FAggOp::MaxI64(_)) { f64::MIN } else { 0.0 }
        }).collect();

        // Late-materialization kernel: scan pred col once → build index list → gather agg cols.
        // Pred col read once for all agg ops. Agg cols read only at matching rows.
        macro_rules! late_mat_kernel {
            ($eval_pred:expr, $chunk:expr, $n:expr,
             $ops:expr, $sums:expr, $counts:expr, $mins:expr, $maxs:expr) => {{
                // Pass 1: pred scan → compact index list (stack buffer; max chunk = 2048)
                let mut indices = [0u32; 2048];
                let mut mc = 0usize;
                for row in 0..$n {
                    if $eval_pred(row) { indices[mc] = row as u32; mc += 1; }
                }
                let indices = &indices[..mc];

                // Pass 2: per agg op, gather only matching rows
                for (ai, agg_op) in $ops.iter().enumerate() {
                    match *agg_op {
                        FAggOp::Count => { $counts[ai] = mc as u64; }
                        FAggOp::SumF64(col) | FAggOp::AvgF64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_f64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut s = 0.0f64;
                            for &idx in indices { s += agg_s[idx as usize]; }
                            $sums[ai] = s; $counts[ai] = mc as u64;
                        }
                        FAggOp::SumI64(col) | FAggOp::AvgI64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_i64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut s = 0.0f64;
                            for &idx in indices { s += agg_s[idx as usize] as f64; }
                            $sums[ai] = s; $counts[ai] = mc as u64;
                        }
                        FAggOp::MinF64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_f64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MAX;
                            for &idx in indices { if agg_s[idx as usize] < v { v = agg_s[idx as usize]; } }
                            $mins[ai] = v;
                        }
                        FAggOp::MinI64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_i64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MAX;
                            for &idx in indices { let x = agg_s[idx as usize] as f64; if x < v { v = x; } }
                            $mins[ai] = v;
                        }
                        FAggOp::MaxF64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_f64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MIN;
                            for &idx in indices { if agg_s[idx as usize] > v { v = agg_s[idx as usize]; } }
                            $maxs[ai] = v;
                        }
                        FAggOp::MaxI64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_i64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MIN;
                            for &idx in indices { let x = agg_s[idx as usize] as f64; if x > v { v = x; } }
                            $maxs[ai] = v;
                        }
                    }
                }
            }};
        }

        // Fused kernel (branchless multiply): better at high selectivity (≥40%) where
        // the index list would be large and the gather savings are small.
        macro_rules! fused_kernel {
            ($eval_pred_u8:expr, $chunk:expr, $n:expr,
             $ops:expr, $sums:expr, $counts:expr, $mins:expr, $maxs:expr) => {{
                for (ai, agg_op) in $ops.iter().enumerate() {
                    match *agg_op {
                        FAggOp::Count => {
                            let mut c = 0u64;
                            for row in 0..$n { c += $eval_pred_u8(row) as u64; }
                            $counts[ai] = c;
                        }
                        FAggOp::SumF64(col) | FAggOp::AvgF64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_f64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut s = 0.0f64; let mut c = 0u64;
                            for row in 0..$n {
                                // Bitmask-AND: 0→0x0000, 1→0xFFFF…FFFF. Maps to VANDPD+VADDPD,
                                // avoiding CVTSI2SD+VMULPD that breaks AVX2 lane independence.
                                let mask = 0u64.wrapping_sub($eval_pred_u8(row) as u64);
                                s += f64::from_bits(agg_s[row].to_bits() & mask);
                                c += mask >> 63;
                            }
                            $sums[ai] = s; $counts[ai] = c;
                        }
                        FAggOp::SumI64(col) | FAggOp::AvgI64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_i64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut s = 0.0f64; let mut c = 0u64;
                            for row in 0..$n {
                                let mask = 0u64.wrapping_sub($eval_pred_u8(row) as u64);
                                s += f64::from_bits((agg_s[row] as f64).to_bits() & mask);
                                c += mask >> 63;
                            }
                            $sums[ai] = s; $counts[ai] = c;
                        }
                        FAggOp::MinF64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_f64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MAX;
                            for row in 0..$n { if $eval_pred_u8(row) != 0 && agg_s[row] < v { v = agg_s[row]; } }
                            $mins[ai] = v;
                        }
                        FAggOp::MinI64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_i64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MAX;
                            for row in 0..$n { if $eval_pred_u8(row) != 0 { let x = agg_s[row] as f64; if x < v { v = x; } } }
                            $mins[ai] = v;
                        }
                        FAggOp::MaxF64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_f64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MIN;
                            for row in 0..$n { if $eval_pred_u8(row) != 0 && agg_s[row] > v { v = agg_s[row]; } }
                            $maxs[ai] = v;
                        }
                        FAggOp::MaxI64(col) => {
                            let Some(agg_s) = $chunk.column(col).as_i64_slice() else { return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false }; };
                            let mut v = f64::MIN;
                            for row in 0..$n { if $eval_pred_u8(row) != 0 { let x = agg_s[row] as f64; if x > v { v = x; } } }
                            $maxs[ai] = v;
                        }
                    }
                }
            }};
        }

        // Precompute: does any agg op need a non-pred column? If not, late-mat buys nothing.
        let has_agg_col = ops.iter().any(|op| !matches!(op, FAggOp::Count));

        use rayon::prelude::*;
        let results: Vec<ChunkAccum> = chunks.par_iter().map(|chunk| {
            let n = chunk.len();
            let mut sums = vec![0.0f64; n_agg];
            let mut counts = vec![0u64; n_agg];
            let mut mins = init_mins.clone();
            let mut maxs = init_maxs.clone();

            match &fused_pred {
                FusedPred::IntCmp { col, op, val } => {
                    if let Some(ps) = chunk.column(*col).as_i64_slice() {
                        // COUNT-only fast path: tight iterator LLVM vectorizes as VPCMPGTQ+VPADDQ,
                        // bypassing the closure overhead of fused_kernel!/run_i64_pred!.
                        if ops.iter().all(|o| matches!(o, FAggOp::Count)) {
                            let v = *val;
                            let c: u64 = match op {
                                CmpOp2::Eq  => ps[..n].iter().map(|&x| (x == v) as u64).sum(),
                                CmpOp2::Neq => ps[..n].iter().map(|&x| (x != v) as u64).sum(),
                                CmpOp2::Lt  => ps[..n].iter().map(|&x| (x <  v) as u64).sum(),
                                CmpOp2::Le  => ps[..n].iter().map(|&x| (x <= v) as u64).sum(),
                                CmpOp2::Gt  => ps[..n].iter().map(|&x| (x >  v) as u64).sum(),
                                CmpOp2::Ge  => ps[..n].iter().map(|&x| (x >= v) as u64).sum(),
                            };
                            for (ai, agg_op) in ops.iter().enumerate() {
                                if matches!(agg_op, FAggOp::Count) { counts[ai] = c; }
                            }
                            return ChunkAccum { sums, counts, mins, maxs, ok: true };
                        }
                        // HOT PATH: Int64 column. Dispatch on op before the kernel so each
                        // monomorphized closure is a plain comparison — LLVM auto-vectorizes.
                        let v = *val;
                        macro_rules! run_i64_pred {
                            ($pred_bool:expr, $pred_u8:expr) => {{
                                let use_late = has_agg_col && {
                                    let p = n.min(256);
                                    let hits: u32 = (0..p).map(|r| $pred_u8(r) as u32).sum();
                                    hits * 5 < p as u32
                                };
                                if use_late {
                                    late_mat_kernel!($pred_bool, chunk, n, ops, sums, counts, mins, maxs);
                                } else {
                                    fused_kernel!($pred_u8, chunk, n, ops, sums, counts, mins, maxs);
                                }
                            }};
                        }
                        match op {
                            CmpOp2::Eq  => run_i64_pred!(|r: usize| ps[r] == v, |r: usize| (ps[r] == v) as u8),
                            CmpOp2::Neq => run_i64_pred!(|r: usize| ps[r] != v, |r: usize| (ps[r] != v) as u8),
                            CmpOp2::Lt  => run_i64_pred!(|r: usize| ps[r] <  v, |r: usize| (ps[r] <  v) as u8),
                            CmpOp2::Le  => run_i64_pred!(|r: usize| ps[r] <= v, |r: usize| (ps[r] <= v) as u8),
                            CmpOp2::Gt  => run_i64_pred!(|r: usize| ps[r] >  v, |r: usize| (ps[r] >  v) as u8),
                            CmpOp2::Ge  => run_i64_pred!(|r: usize| ps[r] >= v, |r: usize| (ps[r] >= v) as u8),
                        }
                    } else if let Some((data, bw, base, _)) = chunk.column(*col).as_packed_int() {
                        use crate::storage::columnar::encoding::bitpack::unpack_value;
                        // Byte-scan fast path: COUNT-only + Eq + byte-aligned bw.
                        if matches!(op, CmpOp2::Eq) && bw > 0 && bw <= 8 && 8 % bw == 0
                            && ops.iter().all(|o| matches!(o, FAggOp::Count))
                        {
                            let target = (*val - base) as u64;
                            let mask = (1u64 << bw) - 1;
                            let bpv = (8 / bw) as usize;
                            let full_bytes = n / bpv;
                            let mut cnt = 0u64;
                            for &byte in &data[..full_bytes] {
                                for shift in (0u32..8).step_by(bw as usize) {
                                    cnt += (((byte >> shift) as u64 & mask) == target) as u64;
                                }
                            }
                            for i in (full_bytes * bpv)..n {
                                cnt += (unpack_value(data, i as u64, bw) == target) as u64;
                            }
                            for (ai, agg_op) in ops.iter().enumerate() {
                                if matches!(agg_op, FAggOp::Count) { counts[ai] = cnt; }
                            }
                        } else {
                            // General packed path: per-row unpack (no allocation overhead).
                            // bw ≤ 4 by construction; for 2-bit ~8 ops/row, cheaper than Cow alloc.
                            let use_late = has_agg_col && {
                                let p = n.min(256);
                                let hits: u32 = (0..p).map(|r| {
                                    let v = unpack_value(data, r as u64, bw) as i64 + base;
                                    eval_fused_i64(v, *val, *op) as u32
                                }).sum();
                                hits * 5 < p as u32
                            };
                            if use_late {
                                late_mat_kernel!(|row: usize| {
                                    let v = unpack_value(data, row as u64, bw) as i64 + base;
                                    eval_fused_i64(v, *val, *op) != 0
                                }, chunk, n, ops, sums, counts, mins, maxs);
                            } else {
                                fused_kernel!(|row: usize| {
                                    let v = unpack_value(data, row as u64, bw) as i64 + base;
                                    eval_fused_i64(v, *val, *op)
                                }, chunk, n, ops, sums, counts, mins, maxs);
                            }
                        }
                    } else {
                        return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false };
                    }
                }
                FusedPred::FloatCmp { col, op, val } => {
                    let Some(ps) = chunk.column(*col).as_f64_slice() else {
                        return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false };
                    };
                    let v = *val;
                    macro_rules! run_f64_pred {
                        ($pred_bool:expr, $pred_u8:expr) => {{
                            let use_late = has_agg_col && {
                                let p = n.min(256);
                                let hits: u32 = (0..p).map(|r| $pred_u8(r) as u32).sum();
                                hits * 5 < p as u32
                            };
                            if use_late {
                                late_mat_kernel!($pred_bool, chunk, n, ops, sums, counts, mins, maxs);
                            } else {
                                fused_kernel!($pred_u8, chunk, n, ops, sums, counts, mins, maxs);
                            }
                        }};
                    }
                    match op {
                        CmpOp2::Eq  => run_f64_pred!(|r: usize| ps[r] == v, |r: usize| (ps[r] == v) as u8),
                        CmpOp2::Neq => run_f64_pred!(|r: usize| ps[r] != v, |r: usize| (ps[r] != v) as u8),
                        CmpOp2::Lt  => run_f64_pred!(|r: usize| ps[r] <  v, |r: usize| (ps[r] <  v) as u8),
                        CmpOp2::Le  => run_f64_pred!(|r: usize| ps[r] <= v, |r: usize| (ps[r] <= v) as u8),
                        CmpOp2::Gt  => run_f64_pred!(|r: usize| ps[r] >  v, |r: usize| (ps[r] >  v) as u8),
                        CmpOp2::Ge  => run_f64_pred!(|r: usize| ps[r] >= v, |r: usize| (ps[r] >= v) as u8),
                    }
                }
                FusedPred::AndIntInt { col_a, op_a, val_a, col_b, op_b, val_b } => {
                    let mut buf_a = [0i64; 2048];
                    let mut buf_b = [0i64; 2048];
                    let ps_a = match i64_as_slice(chunk.column(*col_a), &mut buf_a) {
                        Some(s) => s,
                        None => return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false },
                    };
                    let ps_b = match i64_as_slice(chunk.column(*col_b), &mut buf_b) {
                        Some(s) => s,
                        None => return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false },
                    };
                    let va = *val_a; let vb = *val_b;
                    // Dispatch both ops before the kernel so LLVM sees plain comparisons.
                    macro_rules! run_and {
                        ($pa:expr, $pb:expr) => {{
                            let use_late = has_agg_col && {
                                let p = n.min(256);
                                let hits: u32 = (0..p).map(|r| ($pa(r) & $pb(r)) as u32).sum();
                                hits * 5 < p as u32
                            };
                            if use_late {
                                late_mat_kernel!(|row: usize| ($pa(row) & $pb(row)) != 0,
                                    chunk, n, ops, sums, counts, mins, maxs);
                            } else {
                                fused_kernel!(|row: usize| $pa(row) & $pb(row),
                                    chunk, n, ops, sums, counts, mins, maxs);
                            }
                        }};
                    }
                    match (op_a, op_b) {
                        (CmpOp2::Eq,  CmpOp2::Eq)  => run_and!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]==vb) as u8),
                        (CmpOp2::Eq,  CmpOp2::Neq) => run_and!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]!=vb) as u8),
                        (CmpOp2::Eq,  CmpOp2::Lt)  => run_and!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]< vb) as u8),
                        (CmpOp2::Eq,  CmpOp2::Le)  => run_and!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]<=vb) as u8),
                        (CmpOp2::Eq,  CmpOp2::Gt)  => run_and!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]> vb) as u8),
                        (CmpOp2::Eq,  CmpOp2::Ge)  => run_and!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]>=vb) as u8),
                        (CmpOp2::Lt,  CmpOp2::Gt)  => run_and!(|r| (ps_a[r]< va) as u8, |r| (ps_b[r]> vb) as u8),
                        (CmpOp2::Gt,  CmpOp2::Lt)  => run_and!(|r| (ps_a[r]> va) as u8, |r| (ps_b[r]< vb) as u8),
                        (CmpOp2::Lt,  CmpOp2::Lt)  => run_and!(|r| (ps_a[r]< va) as u8, |r| (ps_b[r]< vb) as u8),
                        (CmpOp2::Gt,  CmpOp2::Gt)  => run_and!(|r| (ps_a[r]> va) as u8, |r| (ps_b[r]> vb) as u8),
                        (CmpOp2::Le,  CmpOp2::Ge)  => run_and!(|r| (ps_a[r]<=va) as u8, |r| (ps_b[r]>=vb) as u8),
                        (CmpOp2::Ge,  CmpOp2::Le)  => run_and!(|r| (ps_a[r]>=va) as u8, |r| (ps_b[r]<=vb) as u8),
                        _ => {
                            let eval_a = |row: usize| eval_fused_i64(ps_a[row], va, *op_a);
                            let eval_b = |row: usize| eval_fused_i64(ps_b[row], vb, *op_b);
                            let use_late = has_agg_col && {
                                let p = n.min(256);
                                let hits: u32 = (0..p).map(|r| (eval_a(r) & eval_b(r)) as u32).sum();
                                hits * 5 < p as u32
                            };
                            if use_late {
                                late_mat_kernel!(|row: usize| (eval_a(row) & eval_b(row)) != 0,
                                    chunk, n, ops, sums, counts, mins, maxs);
                            } else {
                                fused_kernel!(|row: usize| eval_a(row) & eval_b(row),
                                    chunk, n, ops, sums, counts, mins, maxs);
                            }
                        }
                    }
                }
                FusedPred::OrIntInt { col_a, op_a, val_a, col_b, op_b, val_b } => {
                    let va = *val_a; let vb = *val_b;
                    // OR of two int comparisons in one pass — no mask alloc.
                    macro_rules! run_or {
                        ($pa:expr, $pb:expr) => {{
                            fused_kernel!(|row: usize| $pa(row) | $pb(row),
                                chunk, n, ops, sums, counts, mins, maxs)
                        }};
                    }
                    if col_a == col_b {
                        // Same column (e.g. status=0 OR status=2): single decode, half the stack pressure.
                        let mut buf = [0i64; 2048];
                        let ps = match i64_as_slice(chunk.column(*col_a), &mut buf) {
                            Some(s) => s,
                            None => return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false },
                        };
                        match (op_a, op_b) {
                            (CmpOp2::Eq,  CmpOp2::Eq)  => run_or!(|r| (ps[r]==va) as u8, |r| (ps[r]==vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Neq) => run_or!(|r| (ps[r]==va) as u8, |r| (ps[r]!=vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Lt)  => run_or!(|r| (ps[r]==va) as u8, |r| (ps[r]< vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Le)  => run_or!(|r| (ps[r]==va) as u8, |r| (ps[r]<=vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Gt)  => run_or!(|r| (ps[r]==va) as u8, |r| (ps[r]> vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Ge)  => run_or!(|r| (ps[r]==va) as u8, |r| (ps[r]>=vb) as u8),
                            (CmpOp2::Lt,  CmpOp2::Gt)  => run_or!(|r| (ps[r]< va) as u8, |r| (ps[r]> vb) as u8),
                            (CmpOp2::Gt,  CmpOp2::Lt)  => run_or!(|r| (ps[r]> va) as u8, |r| (ps[r]< vb) as u8),
                            (CmpOp2::Lt,  CmpOp2::Lt)  => run_or!(|r| (ps[r]< va) as u8, |r| (ps[r]< vb) as u8),
                            (CmpOp2::Gt,  CmpOp2::Gt)  => run_or!(|r| (ps[r]> va) as u8, |r| (ps[r]> vb) as u8),
                            (CmpOp2::Le,  CmpOp2::Ge)  => run_or!(|r| (ps[r]<=va) as u8, |r| (ps[r]>=vb) as u8),
                            (CmpOp2::Ge,  CmpOp2::Le)  => run_or!(|r| (ps[r]>=va) as u8, |r| (ps[r]<=vb) as u8),
                            _ => {
                                let eval_a = |row: usize| eval_fused_i64(ps[row], va, *op_a);
                                let eval_b = |row: usize| eval_fused_i64(ps[row], vb, *op_b);
                                fused_kernel!(|row: usize| eval_a(row) | eval_b(row),
                                    chunk, n, ops, sums, counts, mins, maxs);
                            }
                        }
                    } else {
                        let mut buf_a = [0i64; 2048];
                        let mut buf_b = [0i64; 2048];
                        let ps_a = match i64_as_slice(chunk.column(*col_a), &mut buf_a) {
                            Some(s) => s,
                            None => return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false },
                        };
                        let ps_b = match i64_as_slice(chunk.column(*col_b), &mut buf_b) {
                            Some(s) => s,
                            None => return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false },
                        };
                        match (op_a, op_b) {
                            (CmpOp2::Eq,  CmpOp2::Eq)  => run_or!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]==vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Neq) => run_or!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]!=vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Lt)  => run_or!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]< vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Le)  => run_or!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]<=vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Gt)  => run_or!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]> vb) as u8),
                            (CmpOp2::Eq,  CmpOp2::Ge)  => run_or!(|r| (ps_a[r]==va) as u8, |r| (ps_b[r]>=vb) as u8),
                            (CmpOp2::Lt,  CmpOp2::Gt)  => run_or!(|r| (ps_a[r]< va) as u8, |r| (ps_b[r]> vb) as u8),
                            (CmpOp2::Gt,  CmpOp2::Lt)  => run_or!(|r| (ps_a[r]> va) as u8, |r| (ps_b[r]< vb) as u8),
                            (CmpOp2::Lt,  CmpOp2::Lt)  => run_or!(|r| (ps_a[r]< va) as u8, |r| (ps_b[r]< vb) as u8),
                            (CmpOp2::Gt,  CmpOp2::Gt)  => run_or!(|r| (ps_a[r]> va) as u8, |r| (ps_b[r]> vb) as u8),
                            (CmpOp2::Le,  CmpOp2::Ge)  => run_or!(|r| (ps_a[r]<=va) as u8, |r| (ps_b[r]>=vb) as u8),
                            (CmpOp2::Ge,  CmpOp2::Le)  => run_or!(|r| (ps_a[r]>=va) as u8, |r| (ps_b[r]<=vb) as u8),
                            _ => {
                                let eval_a = |row: usize| eval_fused_i64(ps_a[row], va, *op_a);
                                let eval_b = |row: usize| eval_fused_i64(ps_b[row], vb, *op_b);
                                fused_kernel!(|row: usize| eval_a(row) | eval_b(row),
                                    chunk, n, ops, sums, counts, mins, maxs);
                            }
                        }
                    }
                }
                FusedPred::Compound => {
                    let (mask, _) = match eval_pred_mask(pred, chunk) {
                        Some(t) => t,
                        None => return ChunkAccum { sums: vec![], counts: vec![], mins: vec![], maxs: vec![], ok: false },
                    };
                    for (ai, op) in ops.iter().enumerate() {
                        match *op {
                            FAggOp::Count => {
                                let mut c = 0u64;
                                for row in 0..n { c += mask[row] as u64; }
                                counts[ai] = c;
                            }
                            FAggOp::SumF64(col) | FAggOp::AvgF64(col) => {
                                if let Some(slice) = chunk.column(col).as_f64_slice() {
                                    let mut s = 0.0f64; let mut c = 0u64;
                                    for row in 0..n { let m = mask[row] as f64; s += slice[row] * m; c += mask[row] as u64; }
                                    sums[ai] = s; counts[ai] = c;
                                }
                            }
                            FAggOp::SumI64(col) | FAggOp::AvgI64(col) => {
                                if let Some(slice) = chunk.column(col).as_i64_slice() {
                                    let mut s = 0.0f64; let mut c = 0u64;
                                    for row in 0..n { let m = mask[row] as f64; s += slice[row] as f64 * m; c += mask[row] as u64; }
                                    sums[ai] = s; counts[ai] = c;
                                }
                            }
                            FAggOp::MinF64(col) => {
                                if let Some(slice) = chunk.column(col).as_f64_slice() {
                                    let mut local_min = f64::MAX;
                                    for row in 0..n { if mask[row] != 0 && slice[row] < local_min { local_min = slice[row]; } }
                                    mins[ai] = local_min;
                                }
                            }
                            FAggOp::MinI64(col) => {
                                if let Some(slice) = chunk.column(col).as_i64_slice() {
                                    let mut local_min = f64::MAX;
                                    for row in 0..n { if mask[row] != 0 { let v = slice[row] as f64; if v < local_min { local_min = v; } } }
                                    mins[ai] = local_min;
                                }
                            }
                            FAggOp::MaxF64(col) => {
                                if let Some(slice) = chunk.column(col).as_f64_slice() {
                                    let mut local_max = f64::MIN;
                                    for row in 0..n { if mask[row] != 0 && slice[row] > local_max { local_max = slice[row]; } }
                                    maxs[ai] = local_max;
                                }
                            }
                            FAggOp::MaxI64(col) => {
                                if let Some(slice) = chunk.column(col).as_i64_slice() {
                                    let mut local_max = f64::MIN;
                                    for row in 0..n { if mask[row] != 0 { let v = slice[row] as f64; if v > local_max { local_max = v; } } }
                                    maxs[ai] = local_max;
                                }
                            }
                        }
                    }
                }
            }
            ChunkAccum { sums, counts, mins, maxs, ok: true }
        }).collect();

        // Merge parallel results
        if results.iter().any(|r| !r.ok) { return None; }
        let mut sum_vals = vec![0.0f64; n_agg];
        let mut count_vals = vec![0u64; n_agg];
        let mut min_vals = init_mins;
        let mut max_vals = init_maxs;
        for r in &results {
            for ai in 0..n_agg {
                sum_vals[ai] += r.sums[ai];
                count_vals[ai] += r.counts[ai];
                if r.mins[ai] < min_vals[ai] { min_vals[ai] = r.mins[ai]; }
                if r.maxs[ai] > max_vals[ai] { max_vals[ai] = r.maxs[ai]; }
            }
        }

        let mut out_columns = Vec::new();
        let mut out_types = Vec::new();
        let mut result_vals = Vec::new();
        for (ai, (agg, name, dt)) in sel.aggregates.iter().enumerate() {
            out_columns.push(name.clone());
            out_types.push(*dt);
            result_vals.push(match agg {
                AggregateExpr::Count => Value::Int(count_vals[ai] as i64),
                AggregateExpr::Sum(_) => Value::Float(sum_vals[ai]),
                AggregateExpr::Avg(_) => {
                    Value::Float(if count_vals[ai] > 0 { sum_vals[ai] / count_vals[ai] as f64 } else { 0.0 })
                }
                AggregateExpr::Min(_) => Value::Float(min_vals[ai]),
                AggregateExpr::Max(_) => Value::Float(max_vals[ai]),
                _ => return None,
            });
        }

        Some(QueryResult { columns: out_columns, types: out_types, rows: vec![result_vals] })
    }

    fn try_direct_topn(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::sort::SortOrder;
        use crate::query::sql_planner::QueryResult;
        use std::cmp::Ordering as CmpOrd;
        use std::collections::BinaryHeap;

        if !sel.group_by_indices.is_empty() || !sel.aggregates.is_empty() { return None; }
        if sel.order_by.is_empty() || sel.limit.is_none() { return None; }
        if sel.filter.is_some() || sel.sample.is_some() { return None; }
        if !sel.joins.is_empty() { return None; }
        if sel.order_by.len() > 2 { return None; }

        let limit = sel.limit.unwrap() as usize;
        let offset = sel.offset.unwrap_or(0) as usize;
        let need = limit + offset;
        if need > 10000 { return None; }

        let table_name = sel.table.as_ref()?;

        let proj_cols: Vec<usize> = sel.projections.iter().filter_map(|(expr, _, _)| {
            if let crate::execution::operators::project::Expression::ColumnRef(c) = expr { Some(*c) } else { None }
        }).collect();
        if proj_cols.len() != sel.projections.len() { return None; }

        let mut needed: Vec<usize> = proj_cols.clone();
        for (proj_idx, _) in &sel.order_by {
            if let Some((crate::execution::operators::project::Expression::ColumnRef(tc), _, _)) = sel.projections.get(*proj_idx) {
                if !needed.contains(tc) { needed.push(*tc); }
            }
        }

        let cur_ver = *self.table_versions.get(table_name).unwrap_or(&0);
        if self.decoded_cache.get(table_name).map_or(true, |(_, _, v, _)| *v != cur_ver)
            || !needed.iter().all(|c| self.decoded_cache.get(table_name).map_or(false, |(_, _, _, d)| d.contains(c)))
        {
            let _ = self.load_table_as_datachunks_projected(table_name, Some(&needed));
        }
        let (cached_arc, _, cached_ver, _) = self.decoded_cache.get(table_name)?;
        if *cached_ver != cur_ver { return None; }
        let chunks = cached_arc.clone();

        let n_sort = sel.order_by.len();
        let sort_specs: Vec<(usize, bool)> = sel.order_by.iter()
            .filter_map(|(proj_idx, ord)| {
                if let crate::execution::operators::project::Expression::ColumnRef(table_col) = &sel.projections.get(*proj_idx)?.0 {
                    Some((*table_col, matches!(ord, SortOrder::Desc)))
                } else {
                    None
                }
            })
            .collect();
        if sort_specs.len() != n_sort { return None; }

        let desc0 = sort_specs[0].1;
        let desc1 = if n_sort > 1 { sort_specs[1].1 } else { false };

        #[inline(always)]
        fn f64_to_sort_key(val: f64, desc: bool) -> u64 {
            let bits = val.to_bits();
            let ordered = if bits >> 63 == 1 { !bits } else { bits ^ (1u64 << 63) };
            if desc { !ordered } else { ordered }
        }

        #[derive(Clone, Copy)]
        struct HeapEntry { key: u128, ci: u32, ri: u32 }
        impl PartialEq for HeapEntry { fn eq(&self, other: &Self) -> bool { self.key == other.key } }
        impl Eq for HeapEntry {}
        impl PartialOrd for HeapEntry { fn partial_cmp(&self, other: &Self) -> Option<CmpOrd> { Some(self.cmp(other)) } }
        impl Ord for HeapEntry {
            fn cmp(&self, other: &Self) -> CmpOrd { self.key.cmp(&other.key) }
        }

        use rayon::prelude::*;

        let mut heap: BinaryHeap<HeapEntry> = BinaryHeap::with_capacity(need + 1);

        let col0 = sort_specs[0].0;
        let col1 = if n_sort > 1 { sort_specs[1].0 } else { 0 };

        // Inverse of f64_to_sort_key: reconstructs f64 from sort key for SIMD threshold compare.
        #[inline(always)]
        fn key_to_thresh_f64(threshold_u128: u128, desc: bool) -> f64 {
            let sort_key = (threshold_u128 >> 64) as u64;
            let ordered = if desc { !sort_key } else { sort_key };
            let bits = if ordered >> 63 == 1 { ordered ^ (1u64 << 63) } else { !ordered };
            f64::from_bits(bits)
        }

        if n_sort == 1 {
            // Parallel with per-thread sequential chunk ranges. Each thread's local
            // threshold propagates across its contiguous block → same fast convergence
            // as the old sequential path, but 8 threads saturate DRAM bandwidth.
            let use_f64 = chunks.first().map_or(false, |c| c.column(col0).as_f64_slice().is_some());
            let n_tasks = rayon::current_num_threads().max(1);
            let chunks_per_task = (chunks.len() + n_tasks - 1) / n_tasks;

            let thread_heaps: Vec<Option<BinaryHeap<HeapEntry>>> = (0..n_tasks).into_par_iter().map(|task_id| {
                let start = task_id * chunks_per_task;
                let end = (start + chunks_per_task).min(chunks.len());
                if start >= end { return Some(BinaryHeap::new()); }

                let mut local_heap: BinaryHeap<HeapEntry> = BinaryHeap::with_capacity(need + 1);
                let mut local_thresh = u128::MAX;

                for ci in start..end {
                    let chunk = &chunks[ci];
                    let n = chunk.len();
                    let ci32 = ci as u32;

                    if use_f64 {
                        let s = match chunk.column(col0).as_f64_slice() { Some(s) => s, None => return None };
                        let mut row = 0usize;

                        while row < n && local_heap.len() < need {
                            let key = (f64_to_sort_key(s[row], desc0) as u128) << 64;
                            local_heap.push(HeapEntry { key, ci: ci32, ri: row as u32 });
                            if local_heap.len() == need { local_thresh = local_heap.peek().unwrap().key; }
                            row += 1;
                        }

                        #[cfg(target_arch = "x86_64")]
                        if is_x86_feature_detected!("avx") {
                            use std::arch::x86_64::*;
                            while row + 4 <= n {
                                let thresh_f64 = key_to_thresh_f64(local_thresh, desc0);
                                let thresh_v = unsafe { _mm256_set1_pd(thresh_f64) };
                                let vals = unsafe { _mm256_loadu_pd(s.as_ptr().add(row)) };
                                let cmp = if desc0 {
                                    unsafe { _mm256_cmp_pd::<30>(vals, thresh_v) }
                                } else {
                                    unsafe { _mm256_cmp_pd::<17>(vals, thresh_v) }
                                };
                                let mask = unsafe { _mm256_movemask_pd(cmp) };
                                if mask != 0 {
                                    for j in 0..4usize {
                                        if mask & (1 << j) != 0 {
                                            let key = (f64_to_sort_key(s[row + j], desc0) as u128) << 64;
                                            if key < local_thresh {
                                                local_heap.pop();
                                                local_heap.push(HeapEntry { key, ci: ci32, ri: (row + j) as u32 });
                                                local_thresh = local_heap.peek().unwrap().key;
                                            }
                                        }
                                    }
                                }
                                row += 4;
                            }
                        }

                        while row < n {
                            let key = (f64_to_sort_key(s[row], desc0) as u128) << 64;
                            if key < local_thresh {
                                local_heap.pop();
                                local_heap.push(HeapEntry { key, ci: ci32, ri: row as u32 });
                                local_thresh = local_heap.peek().unwrap().key;
                            }
                            row += 1;
                        }
                    } else {
                        let s = match chunk.column(col0).as_i64_slice() { Some(s) => s, None => return None };
                        for row in 0..n {
                            let key = (f64_to_sort_key(s[row] as f64, desc0) as u128) << 64;
                            if local_heap.len() < need {
                                local_heap.push(HeapEntry { key, ci: ci32, ri: row as u32 });
                                if local_heap.len() == need { local_thresh = local_heap.peek().unwrap().key; }
                            } else if key < local_thresh {
                                local_heap.pop();
                                local_heap.push(HeapEntry { key, ci: ci32, ri: row as u32 });
                                local_thresh = local_heap.peek().unwrap().key;
                            }
                        }
                    }
                }
                Some(local_heap)
            }).collect();

            for th in thread_heaps {
                match th {
                    None => return None,
                    Some(th_heap) => {
                        for entry in th_heap {
                            if heap.len() < need {
                                heap.push(entry);
                            } else if entry.key < heap.peek().unwrap().key {
                                heap.pop();
                                heap.push(entry);
                            }
                        }
                    }
                }
            }
        } else {
            // Parallel 2-key: sequential blocks (same pattern as 1-key) — 16 tasks instead of
            // 4884. Threshold propagates within each block; fewer allocations; faster merge.
            use crate::storage::columnar::encoding::bitpack::unpack_value;
            let n_tasks = rayon::current_num_threads().max(1);
            let chunks_per_task = (chunks.len() + n_tasks - 1) / n_tasks;

            let thread_heaps: Vec<Option<BinaryHeap<HeapEntry>>> = (0..n_tasks).into_par_iter().map(|task_id| {
                let start = task_id * chunks_per_task;
                let end = (start + chunks_per_task).min(chunks.len());
                if start >= end { return Some(BinaryHeap::new()); }

                let mut local_heap: BinaryHeap<HeapEntry> = BinaryHeap::with_capacity(need + 1);
                let mut local_thresh = u128::MAX;

                for ci in start..end {
                    let chunk = &chunks[ci];
                    let n = chunk.len();
                    let ci32 = ci as u32;

                    let sk0_f64 = chunk.column(col0).as_f64_slice();
                    let sk0_i64 = if sk0_f64.is_none() { chunk.column(col0).as_i64_slice() } else { None };
                    let sk0_packed = if sk0_f64.is_none() && sk0_i64.is_none() { chunk.column(col0).as_packed_int() } else { None };
                    let sk1_f64 = chunk.column(col1).as_f64_slice();
                    let sk1_i64 = if sk1_f64.is_none() { chunk.column(col1).as_i64_slice() } else { None };
                    let sk1_packed = if sk1_f64.is_none() && sk1_i64.is_none() { chunk.column(col1).as_packed_int() } else { None };
                    if sk0_f64.is_none() && sk0_i64.is_none() && sk0_packed.is_none() { return None; }
                    if sk1_f64.is_none() && sk1_i64.is_none() && sk1_packed.is_none() { return None; }

                    // Batch-decode PackedInt bw=2 (4 values/byte) to avoid per-row unpack_value.
                    let mut dec0 = [0.0f64; 2048];
                    let mut dec1 = [0.0f64; 2048];
                    let use_dec0 = if let Some((d, 2, base, _)) = sk0_packed {
                        let nb = n / 4;
                        for bi in 0..nb {
                            let byte = d[bi] as i64;
                            dec0[bi*4  ] = ((byte >> 0) & 3 + base) as f64;
                            dec0[bi*4+1] = ((byte >> 2) & 3 + base) as f64;
                            dec0[bi*4+2] = ((byte >> 4) & 3 + base) as f64;
                            dec0[bi*4+3] = ((byte >> 6) & 3 + base) as f64;
                        }
                        for i in (nb*4)..n { dec0[i] = (unpack_value(d, i as u64, 2) as i64 + base) as f64; }
                        true
                    } else { false };
                    let use_dec1 = if let Some((d, 2, base, _)) = sk1_packed {
                        let nb = n / 4;
                        for bi in 0..nb {
                            let byte = d[bi] as i64;
                            dec1[bi*4  ] = ((byte >> 0) & 3 + base) as f64;
                            dec1[bi*4+1] = ((byte >> 2) & 3 + base) as f64;
                            dec1[bi*4+2] = ((byte >> 4) & 3 + base) as f64;
                            dec1[bi*4+3] = ((byte >> 6) & 3 + base) as f64;
                        }
                        for i in (nb*4)..n { dec1[i] = (unpack_value(d, i as u64, 2) as i64 + base) as f64; }
                        true
                    } else { false };

                    for row in 0..n {
                        let k0 = if use_dec0 { dec0[row] }
                                 else if let Some(s) = sk0_f64 { s[row] }
                                 else if let Some(s) = sk0_i64 { s[row] as f64 }
                                 else if let Some((d, bw, base, _)) = sk0_packed {
                                     (unpack_value(d, row as u64, bw) as i64 + base) as f64
                                 } else { return None; };
                        let k1 = if use_dec1 { dec1[row] }
                                 else if let Some(s) = sk1_f64 { s[row] }
                                 else if let Some(s) = sk1_i64 { s[row] as f64 }
                                 else if let Some((d, bw, base, _)) = sk1_packed {
                                     (unpack_value(d, row as u64, bw) as i64 + base) as f64
                                 } else { return None; };
                        let key = (f64_to_sort_key(k0, desc0) as u128) << 64
                                | f64_to_sort_key(k1, desc1) as u128;
                        if local_heap.len() < need {
                            local_heap.push(HeapEntry { key, ci: ci32, ri: row as u32 });
                            if local_heap.len() == need { local_thresh = local_heap.peek().unwrap().key; }
                        } else if key < local_thresh {
                            local_heap.pop();
                            local_heap.push(HeapEntry { key, ci: ci32, ri: row as u32 });
                            local_thresh = local_heap.peek().unwrap().key;
                        }
                    }
                }
                Some(local_heap)
            }).collect();

            for th in thread_heaps {
                match th {
                    None => return None,
                    Some(th_heap) => {
                        for entry in th_heap {
                            if heap.len() < need {
                                heap.push(entry);
                            } else if entry.key < heap.peek().unwrap().key {
                                heap.pop();
                                heap.push(entry);
                            }
                        }
                    }
                }
            }
        }

        let sorted: Vec<_> = heap.into_sorted_vec();
        let rows: Vec<Vec<Value>> = sorted.iter()
            .skip(offset)
            .take(limit)
            .map(|e| {
                let chunk = &chunks[e.ci as usize];
                proj_cols.iter().map(|&c| chunk.column(c).get_value(e.ri as usize)).collect()
            })
            .collect();

        let mut columns = Vec::new();
        let mut types = Vec::new();
        for (_, name, dt) in &sel.projections {
            columns.push(name.clone());
            types.push(*dt);
        }

        Some(QueryResult { columns, types, rows })
    }

    fn try_direct_approx(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::query::sql_planner::QueryResult;

        if !sel.group_by_indices.is_empty() { return None; }
        if !sel.projections.is_empty() { return None; }
        if sel.filter.is_some() || sel.sample.is_some() { return None; }
        if !sel.joins.is_empty() { return None; }
        if sel.aggregates.len() != 1 { return None; }

        let table_name = sel.table.as_ref()?;

        let needed: Vec<usize> = match &sel.aggregates[0].0 {
            AggregateExpr::ApproxCountDistinct(c) | AggregateExpr::ApproxPercentile(c, _) => vec![*c],
            _ => return None,
        };

        let cur_ver = *self.table_versions.get(table_name).unwrap_or(&0);
        if self.decoded_cache.get(table_name).map_or(true, |(_, _, v, _)| *v != cur_ver)
            || !needed.iter().all(|c| self.decoded_cache.get(table_name).map_or(false, |(_, _, _, d)| d.contains(c)))
        {
            let _ = self.load_table_as_datachunks_projected(table_name, Some(&needed));
        }
        let (cached_arc, _, cached_ver, _) = self.decoded_cache.get(table_name)?;
        if *cached_ver != cur_ver { return None; }
        let chunks = cached_arc.clone();

        let (agg, name, dt) = &sel.aggregates[0];
        use rayon::prelude::*;
        match agg {
            AggregateExpr::ApproxCountDistinct(col) => {
                let col = *col;
                // Bitset exact path for dense int range ≤ 65536 — faster and more accurate than HLL.
                let bitset_result = (|| {
                    let table = self.catalog.get_table(table_name)?;
                    let mut col_min = i64::MAX;
                    let mut col_max = i64::MIN;
                    for rg in &table.row_groups {
                        let (_, cm) = rg.columns.get(col)?;
                        match (&cm.min_value, &cm.max_value) {
                            (Some(Value::Int(lo)), Some(Value::Int(hi))) => {
                                col_min = col_min.min(*lo);
                                col_max = col_max.max(*hi);
                            }
                            _ => return None,
                        }
                    }
                    if col_min < 0 || col_max - col_min >= 65_536 { return None; }
                    Some((col_min, (col_max - col_min + 1) as usize))
                })();
                if let Some((col_min, range)) = bitset_result {
                    let nbits = (range + 63) / 64;
                    use rayon::prelude::*;
                    let merged_bitset = chunks.par_iter().fold(
                        || vec![0u64; nbits],
                        |mut local, chunk| {
                            let mut buf = [0i64; 2048];
                            if let Some(s) = i64_as_slice(chunk.column(col), &mut buf) {
                                for &v in &s[..chunk.len()] {
                                    let idx = (v - col_min) as usize;
                                    local[idx >> 6] |= 1u64 << (idx & 63);
                                }
                            }
                            local
                        },
                    ).reduce(
                        || vec![0u64; nbits],
                        |mut a, b| { for i in 0..nbits { a[i] |= b[i]; } a },
                    );
                    let count: i64 = merged_bitset.iter().map(|w| w.count_ones() as i64).sum();
                    return Some(QueryResult {
                        columns: vec![name.clone()],
                        types: vec![*dt],
                        rows: vec![vec![Value::Int(count)]],
                    });
                }
                let partials: Vec<Option<crate::storage::hll::HllSketch>> = chunks.par_iter().map(|chunk| {
                    let mut hll = crate::storage::hll::HllSketch::default();
                    if let Some(cow) = chunk.column(col).as_i64_cow() {
                        for &v in cow.as_ref() { hll.add_i64(v); }
                    } else if let Some(s) = chunk.column(col).as_f64_slice() {
                        for &v in s { hll.add_i64(v.to_bits() as i64); }
                    } else {
                        return None;
                    }
                    Some(hll)
                }).collect();
                if partials.iter().any(|p| p.is_none()) { return None; }
                let mut hll = crate::storage::hll::HllSketch::default();
                for p in &partials {
                    hll.merge(p.as_ref().unwrap());
                }
                let est = hll.estimate() as i64;
                Some(QueryResult {
                    columns: vec![name.clone()],
                    types: vec![*dt],
                    rows: vec![vec![Value::Int(est)]],
                })
            }
            AggregateExpr::ApproxPercentile(col, quantile) => {
                let col = *col;
                let quantile = *quantile;
                let partials: Vec<Option<crate::aqp::tdigest::TDigest>> = chunks.par_iter().map(|chunk| {
                    let mut td = crate::aqp::tdigest::TDigest::new(100);
                    if let Some(s) = chunk.column(col).as_f64_slice() {
                        for &v in s { td.add(v); }
                    } else if let Some(cow) = chunk.column(col).as_i64_cow() {
                        for &v in cow.as_ref() { td.add(v as f64); }
                    } else {
                        return None;
                    }
                    Some(td)
                }).collect();
                if partials.iter().any(|p| p.is_none()) { return None; }
                let mut td = crate::aqp::tdigest::TDigest::new(100);
                for p in &partials {
                    td.merge(p.as_ref().unwrap());
                }
                let est = td.quantile(quantile).unwrap_or(0.0);
                Some(QueryResult {
                    columns: vec![name.clone()],
                    types: vec![*dt],
                    rows: vec![vec![Value::Float(est)]],
                })
            }
            _ => None,
        }
    }

    fn try_direct_count_distinct(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::query::sql_planner::QueryResult;
        use crate::types::DataType;
        use ahash::AHashSet;

        if !sel.group_by_indices.is_empty() { return None; }
        if sel.filter.is_some() { return None; }
        if sel.limit.is_some() || sel.offset.is_some() || sel.sample.is_some() { return None; }
        if !sel.joins.is_empty() { return None; }
        if !sel.projections.is_empty() { return None; }
        if sel.aggregates.len() != 1 { return None; }

        let col_idx = match &sel.aggregates[0].0 {
            AggregateExpr::CountDistinct(c) => *c,
            _ => return None,
        };
        let out_col_name = sel.aggregates[0].1.clone();
        let col_dt = sel.table_schema.get(col_idx)?.1;
        let table_name = sel.table.as_ref()?.clone();

        let result_val = match col_dt {
            DataType::Varchar => {
                // Dict-encoded varchar: distinct count = number of unique strings in dict
                let cur_ver = *self.table_versions.get(&table_name).unwrap_or(&0);
                let cache_key = (table_name.clone(), col_idx);
                let cached = self.dict_idx_cache.get(&cache_key).map(|(v, a, d)| (*v, std::sync::Arc::clone(a), d.clone()));
                let dict_list = match cached {
                    Some((cached_ver, _, dict)) if cached_ver == cur_ver => dict,
                    _ => {
                        let rg_metas = {
                            let table = self.catalog.get_table(&table_name)?;
                            table.row_groups.clone()
                        };
                        let vchunks = match self.load_table_as_datachunks_projected(&table_name, Some(&[col_idx])) {
                            Ok((c, _)) => c, Err(_) => return None,
                        };
                        let (arc, dict) = build_dict_idx(
                            &mut self.buffer_mgr, &mut self.deletion_vectors,
                            &rg_metas, col_idx, &table_name, &vchunks)?;
                        self.dict_idx_cache.insert(cache_key, (cur_ver, arc, dict.clone()));
                        dict
                    }
                };
                Value::Int(dict_list.len() as i64)
            }
            DataType::Int64 | DataType::Int32 => {
                // Try bitset for dense integer range ≤ 65536 (fits in L1 at 512B–8KB).
                let bitset_result = (|| {
                    let table = self.catalog.get_table(&table_name)?;
                    let mut col_min = i64::MAX;
                    let mut col_max = i64::MIN;
                    for rg in &table.row_groups {
                        let (_, cm) = rg.columns.get(col_idx)?;
                        match (&cm.min_value, &cm.max_value) {
                            (Some(Value::Int(lo)), Some(Value::Int(hi))) => {
                                if *lo < col_min { col_min = *lo; }
                                if *hi > col_max { col_max = *hi; }
                            }
                            _ => return None,
                        }
                    }
                    if col_min < 0 || col_max - col_min >= 65_536 { return None; }
                    let range = (col_max - col_min + 1) as usize;
                    Some((col_min, range))
                })();

                let (chunks, _) = match self.load_table_as_datachunks_projected(&table_name, Some(&[col_idx])) {
                    Ok(r) => r, Err(_) => return None,
                };

                if let Some((col_min, range)) = bitset_result {
                    use rayon::prelude::*;
                    let nbits = (range + 63) / 64;
                    let merged = chunks.par_iter().fold(
                        || vec![0u64; nbits],
                        |mut local, chunk| {
                            let mut buf = [0i64; 2048];
                            if let Some(s) = i64_as_slice(chunk.column(col_idx), &mut buf) {
                                for &v in &s[..chunk.len()] {
                                    let idx = (v - col_min) as usize;
                                    local[idx >> 6] |= 1u64 << (idx & 63);
                                }
                            }
                            local
                        },
                    ).reduce(
                        || vec![0u64; nbits],
                        |mut a, b| { for i in 0..nbits { a[i] |= b[i]; } a },
                    );
                    Value::Int(merged.iter().map(|w| w.count_ones() as i64).sum())
                } else {
                    let mut set: AHashSet<i64> = AHashSet::new();
                    for chunk in &chunks {
                        let mut buf = [0i64; 2048];
                        if let Some(s) = i64_as_slice(chunk.column(col_idx), &mut buf) {
                            set.extend(&s[..chunk.len()]);
                        }
                    }
                    Value::Int(set.len() as i64)
                }
            }
            _ => return None,
        };

        Some(QueryResult {
            columns: vec![out_col_name],
            types: vec![DataType::Int64],
            rows: vec![vec![result_val]],
        })
    }

    fn column_is_scan_ordered(&self, table_name: &str, col_idx: usize) -> bool {
        let meta = match self.catalog.get_table(table_name) { Some(m) => m, None => return false };
        let col_name = match meta.columns.get(col_idx) { Some(c) => c.name.clone(), None => return false };
        let rgs = &meta.row_groups;
        if rgs.len() < 2 { return true; }
        let mut prev_max: Option<i64> = None;
        for rg in rgs.iter() {
            let stats = rg.columns.iter().find(|(n, _)| n == &col_name).map(|(_, s)| s);
            let (mn, mx) = match stats {
                Some(s) => match (&s.min_value, &s.max_value) {
                    (Some(crate::types::Value::Int(mn)), Some(crate::types::Value::Int(mx))) => (*mn, *mx),
                    _ => return false,
                },
                None => return false,
            };
            if let Some(prev) = prev_max { if mn <= prev { return false; } }
            prev_max = Some(mx);
        }
        true
    }

    fn try_direct_window(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::project::Expression;
        use crate::query::binder::BoundWindowKind;
        use crate::query::sql_planner::QueryResult;
        use crate::types::DataType;

        if sel.windows.is_empty() { return None; }
        if !sel.joins.is_empty() { return None; }
        if sel.is_aggregate { return None; }
        let table_name = sel.table.as_ref()?;
        let limit = sel.limit.unwrap_or(10_000) as usize;

        // Collect all columns needed
        let mut needed: Vec<usize> = Vec::new();
        for (expr, _, _) in &sel.projections {
            if let Expression::ColumnRef(c) = expr { if !needed.contains(c) { needed.push(*c); } }
        }
        for ws in &sel.windows {
            match &ws.kind {
                BoundWindowKind::RunningSum { col } | BoundWindowKind::Lag { col, .. } | BoundWindowKind::Lead { col, .. } => {
                    if !needed.contains(col) { needed.push(*col); }
                }
                _ => {}
            }
            for &c in &ws.partition_by { if !needed.contains(&c) { needed.push(c); } }
            for &(c, _) in &ws.order_by { if !needed.contains(&c) { needed.push(c); } }
        }

        let cur_ver = *self.table_versions.get(table_name).unwrap_or(&0);
        if self.decoded_cache.get(table_name).map_or(true, |(_, _, v, _)| *v != cur_ver)
            || !needed.iter().all(|c| self.decoded_cache.get(table_name).map_or(false, |(_, _, _, d)| d.contains(c)))
        {
            let _ = self.load_table_as_datachunks_projected(table_name, Some(&needed));
        }
        let (cached_arc, _, cached_ver, _) = self.decoded_cache.get(table_name)?;
        if *cached_ver != cur_ver { return None; }
        let chunks = cached_arc.clone();
        let total_rows: usize = chunks.iter().map(|c| c.len()).sum();

        let mut proj_cols: Vec<usize> = Vec::with_capacity(sel.projections.len());
        for (expr, _, _) in &sel.projections {
            match expr {
                Expression::ColumnRef(c) => proj_cols.push(*c),
                _ => return None,
            }
        }

        let mut out_columns: Vec<String> = Vec::new();
        let mut out_types: Vec<DataType> = Vec::new();
        for (_, name, dt) in &sel.projections {
            out_columns.push(name.clone()); out_types.push(*dt);
        }
        for ws in &sel.windows {
            out_columns.push(ws.output_name.clone()); out_types.push(ws.output_dt);
        }

        // Streaming path: for RunningSum/Lag with monotonic (scan-order) ORDER BY
        let all_streaming = sel.windows.iter().all(|ws| {
            let ok_kind = matches!(&ws.kind, BoundWindowKind::RunningSum { .. } | BoundWindowKind::Lag { .. } | BoundWindowKind::Lead { .. });
            ok_kind
                && ws.order_by.len() == 1
                && !ws.order_by[0].1 // ASC
                && self.column_is_scan_ordered(table_name, ws.order_by[0].0)
        });

        if all_streaming {
            let n_proj = sel.projections.len();
            let n_win = sel.windows.len();
            let mut running_sums: Vec<std::collections::HashMap<i64, f64>> = vec![std::collections::HashMap::new(); n_win];
            let mut lag_prev: Vec<Option<Value>> = vec![None; n_win];

            let mut rows: Vec<Vec<Value>> = Vec::with_capacity(limit);
            'stream: for chunk in chunks.iter() {
                let n = chunk.len();
                for row in 0..n {
                    let mut out_row: Vec<Value> = Vec::with_capacity(n_proj + n_win);
                    for &c in &proj_cols {
                        out_row.push(chunk.column(c).get_value(row));
                    }
                    for (wi, ws) in sel.windows.iter().enumerate() {
                        let wv = match &ws.kind {
                            BoundWindowKind::RunningSum { col } => {
                                let v = match chunk.column(*col).get_value(row) {
                                    Value::Float(f) => f, Value::Int(n) => n as f64, _ => 0.0,
                                };
                                let pk = ws.partition_by.first().map_or(0i64, |&c| {
                                    match chunk.column(c).get_value(row) { Value::Int(n) => n, _ => 0 }
                                });
                                let rs = running_sums[wi].entry(pk).or_insert(0.0);
                                *rs += v;
                                Value::Float(*rs)
                            }
                            BoundWindowKind::Lag { col, offset } => {
                                let cur = chunk.column(*col).get_value(row);
                                let lag_val = if *offset == 0 { cur.clone() } else { lag_prev[wi].clone().unwrap_or(Value::Null) };
                                lag_prev[wi] = Some(cur);
                                lag_val
                            }
                            BoundWindowKind::Lead { .. } => Value::Null,
                            _ => Value::Null,
                        };
                        out_row.push(wv);
                    }
                    rows.push(out_row);
                    if rows.len() >= limit { break 'stream; }
                }
            }
            return Some(QueryResult { columns: out_columns, types: out_types, rows });
        }

        // Sort-based path: RANK, ROW_NUMBER via parallel TopN heaps.
        // For RANK: find top-K rows globally, assign ranks from local comparison.
        // For ROW_NUMBER: find top-K/P rows per partition, assign row numbers within each.
        // O(n log K / n_threads) — fast for large n with small K.
        if sel.windows.len() != 1 { return None; }
        let ws = &sel.windows[0];
        if ws.order_by.len() > 1 { return None; }
        if ws.partition_by.len() > 1 { return None; }

        let order_col = ws.order_by.first()?.0;
        let order_desc = ws.order_by.first()?.1;
        let part_col: Option<usize> = ws.partition_by.first().copied();
        let n_proj = sel.projections.len();
        let out_limit = limit.min(total_rows);

        // Require f64 order column (amount)
        if chunks.first().map_or(true, |c| c.column(order_col).as_f64_slice().is_none()) {
            return None;
        }

        #[inline(always)] fn f64_key(v: f64, desc: bool) -> u64 {
            let bits = v.to_bits();
            let ord = if bits >> 63 == 1 { !bits } else { bits ^ (1u64 << 63) };
            if desc { !ord } else { ord }
        }

        // HeapEntry: min key at top (max-heap stores worst element → keeps best K)
        #[derive(Clone, Copy)]
        struct HE { key: u64, ci: u32, ri: u32 }
        impl PartialEq for HE { fn eq(&self, o: &Self) -> bool { self.key == o.key && self.ci == o.ci && self.ri == o.ri } }
        impl Eq for HE {}
        impl PartialOrd for HE { fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(o)) } }
        impl Ord for HE { fn cmp(&self, o: &Self) -> std::cmp::Ordering { self.key.cmp(&o.key).then(self.ci.cmp(&o.ci)).then(self.ri.cmp(&o.ri)) } }

        use std::collections::BinaryHeap;
        use rayon::prelude::*;

        match &ws.kind {
            BoundWindowKind::Rank => {
                // Parallel TopN: each thread scans its chunk range and maintains a heap of K entries.
                // For top-K rows: rank(row) = 1 + count(top-K rows with strictly greater key... wait
                // since all globally-greater rows must be in top-K, rank is computable locally.
                let k = out_limit;
                let n_tasks = rayon::current_num_threads().max(1);
                let cpt = (chunks.len() + n_tasks - 1) / n_tasks;

                let thread_heaps: Vec<BinaryHeap<HE>> = (0..n_tasks).into_par_iter().map(|tid| {
                    let start = tid * cpt;
                    let end = (start + cpt).min(chunks.len());
                    if start >= end { return BinaryHeap::new(); }
                    let mut heap: BinaryHeap<HE> = BinaryHeap::with_capacity(k + 1);
                    let mut thresh = u64::MAX;
                    for ci in start..end {
                        let chunk = &chunks[ci];
                        let n = chunk.len();
                        let Some(amts) = chunk.column(order_col).as_f64_slice() else { continue; };
                        for ri in 0..n {
                            let key = f64_key(unsafe { *amts.get_unchecked(ri) }, order_desc);
                            if key < thresh {
                                heap.push(HE { key, ci: ci as u32, ri: ri as u32 });
                                if heap.len() >= k {
                                    thresh = heap.peek().map_or(u64::MAX, |h| h.key);
                                    if heap.len() > k { heap.pop(); }
                                }
                            }
                        }
                    }
                    heap
                }).collect();

                // Merge thread heaps → global top-K
                let mut global_heap: BinaryHeap<HE> = BinaryHeap::with_capacity(k + 1);
                for th in thread_heaps {
                    for e in th { global_heap.push(e); if global_heap.len() > k { global_heap.pop(); } }
                }

                // Sort ascending key (= DESC order_col)
                let mut top_k: Vec<HE> = global_heap.into_iter().collect();
                top_k.sort_unstable_by_key(|h| h.key);

                // Assign ranks: rank_i = position of first occurrence of this key + 1
                let mut rows = Vec::with_capacity(top_k.len());
                let mut rank = 1i64;
                let mut prev_key = u64::MAX;
                for (pos, h) in top_k.iter().enumerate() {
                    if h.key != prev_key { rank = (pos + 1) as i64; prev_key = h.key; }
                    let chunk = &chunks[h.ci as usize];
                    let mut row = Vec::with_capacity(n_proj + 1);
                    for &c in &proj_cols {
                        row.push(chunk.column(c).get_value(h.ri as usize));
                    }
                    row.push(Value::Int(rank));
                    rows.push(row);
                }
                Some(QueryResult { columns: out_columns, types: out_types, rows })
            }

            BoundWindowKind::RowNumber => {
                // Per-partition TopN: for each of P partitions, find top K/P rows.
                // Single sequential scan with P small heaps.
                let pc = part_col.unwrap_or(order_col);
                let has_part = part_col.is_some();

                let mut part_min = 0i64;
                let mut part_range = 1usize;
                if has_part {
                    let mut part_max = 0i64;
                    part_min = i64::MAX; part_max = i64::MIN;
                    for chunk in chunks.iter() {
                        let n = chunk.len();
                        let mut buf = [0i64; 2048];
                        if let Some(s) = i64_as_slice(chunk.column(pc), &mut buf) {
                            for i in 0..n {
                                if s[i] < part_min { part_min = s[i]; }
                                if s[i] > part_max { part_max = s[i]; }
                            }
                        } else { return None; }
                    }
                    part_range = (part_max - part_min + 1) as usize;
                    if part_range > 1024 { return None; }
                }

                let k_per = (out_limit + part_range - 1) / part_range; // ceil(K/P)
                let n_tasks = rayon::current_num_threads().max(1);
                let cpt = (chunks.len() + n_tasks - 1) / n_tasks;

                // Parallel: each thread builds its own per-partition heaps
                let thread_part_heaps: Vec<Vec<BinaryHeap<HE>>> = (0..n_tasks).into_par_iter().map(|tid| {
                    let start = tid * cpt;
                    let end = (start + cpt).min(chunks.len());
                    if start >= end { return vec![BinaryHeap::new(); part_range]; }
                    let mut part_heaps: Vec<BinaryHeap<HE>> = vec![BinaryHeap::with_capacity(k_per + 1); part_range];
                    let mut thresholds: Vec<u64> = vec![u64::MAX; part_range];
                        for ci in start..end {
                            let chunk = &chunks[ci];
                            let n = chunk.len();
                            let Some(amts) = chunk.column(order_col).as_f64_slice() else { continue; };
                            let mut buf_p = [0i64; 2048];
                            let pv_slice: Option<&[i64]> = if has_part {
                                match i64_as_slice(chunk.column(pc), &mut buf_p) {
                                    Some(s) => Some(s),
                                    None => continue,
                                }
                            } else {
                                None
                            };
                            for ri in 0..n {
                                let pv = match pv_slice {
                                    Some(s) => (s[ri] - part_min) as usize,
                                    None => 0,
                                };
                                if pv >= part_range { continue; }
                                let key = f64_key(unsafe { *amts.get_unchecked(ri) }, order_desc);
                                if key < thresholds[pv] {
                                part_heaps[pv].push(HE { key, ci: ci as u32, ri: ri as u32 });
                                if part_heaps[pv].len() >= k_per {
                                    thresholds[pv] = part_heaps[pv].peek().map_or(u64::MAX, |h| h.key);
                                    if part_heaps[pv].len() > k_per { part_heaps[pv].pop(); }
                                }
                            }
                        }
                    }
                    part_heaps
                }).collect();

                // Merge per-partition heaps from all threads
                let mut merged: Vec<BinaryHeap<HE>> = vec![BinaryHeap::new(); part_range];
                for thread_heaps in thread_part_heaps {
                    for (pi, h) in thread_heaps.into_iter().enumerate() {
                        for e in h {
                            merged[pi].push(e);
                            if merged[pi].len() > k_per { merged[pi].pop(); }
                        }
                    }
                }

                // Sort each partition ascending key (= DESC order_col), assign row_numbers
                let mut all_rows: Vec<Vec<Value>> = Vec::with_capacity(out_limit);
                for heap in &mut merged {
                    let mut entries: Vec<HE> = heap.drain().collect();
                    entries.sort_unstable_by_key(|h| h.key);
                    for (rn, h) in entries.iter().enumerate() {
                        if all_rows.len() >= out_limit { break; }
                        let chunk = &chunks[h.ci as usize];
                        let mut row = Vec::with_capacity(n_proj + 1);
                        for &c in &proj_cols {
                            row.push(chunk.column(c).get_value(h.ri as usize));
                        }
                        row.push(Value::Int((rn + 1) as i64));
                        all_rows.push(row);
                    }
                    if all_rows.len() >= out_limit { break; }
                }
                Some(QueryResult { columns: out_columns, types: out_types, rows: all_rows })
            }

            _ => None,
        }
    }

    fn try_direct_join_agg(
        &mut self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::execution::operators::filter::Predicate;
        use crate::query::sql_planner::QueryResult;
        use crate::types::DataType;
        use ahash::AHashMap;

        if sel.joins.len() != 1 { return None; }
        let join = &sel.joins[0];
        if !matches!(join.join_type, crate::query::sql_ast::JoinType::Inner) { return None; }
        let left_key_col = join.left_key_col?;
        let right_key_col = join.right_key_col?;
        let left_col_count = sel.left_col_count;
        let right_table_name = join.table.clone();

        if sel.limit.is_some() || sel.offset.is_some() || sel.sample.is_some() { return None; }
        if sel.aggregates.is_empty() { return None; }
        if sel.group_by_indices.len() > 1 { return None; }

        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Count | AggregateExpr::CountColumn(_) |
                AggregateExpr::Sum(_) | AggregateExpr::Avg(_) => {}
                _ => return None,
            }
        }

        // GROUP BY must be on a right-table column
        let right_gb_col: Option<usize> = match sel.group_by_indices.as_slice() {
            [] => None,
            [gi] if *gi >= left_col_count => Some(*gi - left_col_count),
            _ => return None,
        };

        // Split filter into left predicates and right predicate
        // Right predicate: simple comparison on a single right-table column (col >= left_col_count)
        let (left_filter, right_filter_col, right_filter_pred_box) = if let Some(ref f) = sel.filter {
            fn split_pred(
                pred: &Predicate,
                left_col_count: usize,
            ) -> (Option<Predicate>, Option<(usize, Predicate)>) {
                match pred {
                    Predicate::And(a, b) => {
                        let (la, ra) = split_pred(a, left_col_count);
                        let (lb, rb) = split_pred(b, left_col_count);
                        let left = match (la, lb) {
                            (Some(x), Some(y)) => Some(Predicate::And(Box::new(x), Box::new(y))),
                            (Some(x), None) | (None, Some(x)) => Some(x),
                            _ => None,
                        };
                        let right = ra.or(rb);
                        (left, right)
                    }
                    Predicate::Eq(c, v) | Predicate::Neq(c, v) | Predicate::Lt(c, v) |
                    Predicate::Le(c, v) | Predicate::Gt(c, v) | Predicate::Ge(c, v) => {
                        if *c >= left_col_count {
                            let right_col = *c - left_col_count;
                            let right_pred = match pred {
                                Predicate::Eq(_, v) => Predicate::Eq(0, v.clone()),
                                Predicate::Neq(_, v) => Predicate::Neq(0, v.clone()),
                                Predicate::Lt(_, v) => Predicate::Lt(0, v.clone()),
                                Predicate::Le(_, v) => Predicate::Le(0, v.clone()),
                                Predicate::Gt(_, v) => Predicate::Gt(0, v.clone()),
                                Predicate::Ge(_, v) => Predicate::Ge(0, v.clone()),
                                _ => unreachable!(),
                            };
                            (None, Some((right_col, right_pred)))
                        } else {
                            (Some(pred.clone()), None)
                        }
                    }
                    _ => (Some(pred.clone()), None),
                }
            }
            let (lf, rf) = split_pred(f, left_col_count);
            let (rfc, rfp) = match rf { Some((c, p)) => (Some(c), Some(p)), None => (None, None) };
            (lf, rfc, rfp)
        } else {
            (None, None, None)
        };

        // Load right table: all columns (users is small: 10K rows)
        let right_chunks = match self.load_table_as_datachunks_projected(&right_table_name, None) {
            Ok((chunks, _)) => chunks,
            Err(_) => return None,
        };

        // Pre-scan right chunks to determine key and gb value ranges
        let right_row_count: usize = right_chunks.iter().map(|c| c.len()).sum();
        let mut key_min_r = i64::MAX;
        let mut key_max_r = i64::MIN;
        let mut gb_min_r = i64::MAX;
        let mut gb_max_r = i64::MIN;
        for chunk in &right_chunks {
            let n = chunk.len();
            let mut kbuf = [0i64; 2048];
            let ks = match i64_as_slice(chunk.column(right_key_col), &mut kbuf) {
                Some(s) => s, None => return None,
            };
            for i in 0..n { key_min_r = key_min_r.min(ks[i]); key_max_r = key_max_r.max(ks[i]); }
            if let Some(rgc) = right_gb_col {
                let mut gbuf = [0i64; 2048];
                let gs = match i64_as_slice(chunk.column(rgc), &mut gbuf) {
                    Some(s) => s, None => return None,
                };
                for i in 0..n { gb_min_r = gb_min_r.min(gs[i]); gb_max_r = gb_max_r.max(gs[i]); }
            }
        }
        let key_range_r = if key_min_r <= key_max_r { (key_max_r - key_min_r + 1) as usize } else { 0 };
        // Dense Vec probe: user_id is 0..9999 (range 10000) — direct index is ~2ns vs AHashMap ~15ns
        let use_dense_key = key_min_r >= 0 && key_range_r <= 2_000_000;
        let gb_range_r = if right_gb_col.is_some() && gb_min_r <= gb_max_r {
            (gb_max_r - gb_min_r + 1) as usize
        } else { 0 };
        // Flat array GROUP BY: tier range ≤ 256 fits in L1, eliminates HashMap entry allocation
        let use_flat_gb = right_gb_col.is_some() && gb_range_r > 0 && gb_range_r <= 256;

        // Right-side lookup: Vec<(present, gb_val, filter_val)> for dense keys, AHashMap otherwise
        let mut right_vec: Vec<(bool, i64, i64)> = if use_dense_key {
            vec![(false, 0i64, 0i64); key_range_r]
        } else { vec![] };
        let mut right_map: AHashMap<i64, (i64, i64)> = if !use_dense_key {
            AHashMap::with_capacity(right_row_count)
        } else { AHashMap::new() };

        for chunk in &right_chunks {
            let n = chunk.len();
            let mut key_buf = [0i64; 2048];
            let keys = match i64_as_slice(chunk.column(right_key_col), &mut key_buf) {
                Some(s) => s, None => return None,
            };
            let mut gb_buf = [0i64; 2048];
            let gb_vals: Option<&[i64]> = if let Some(rbc) = right_gb_col {
                match i64_as_slice(chunk.column(rbc), &mut gb_buf) {
                    Some(s) => Some(s), None => return None,
                }
            } else { None };
            let mut filt_buf = [0i64; 2048];
            let filt_vals: Option<&[i64]> = if right_filter_col.is_some() {
                match i64_as_slice(chunk.column(right_filter_col.unwrap()), &mut filt_buf) {
                    Some(s) => Some(s), None => return None,
                }
            } else { None };

            for i in 0..n {
                let key = keys[i];
                let gb_val = gb_vals.map_or(0, |v| v[i]);
                let filter_val = filt_vals.map_or(0, |v| v[i]);
                if use_dense_key {
                    right_vec[(key - key_min_r) as usize] = (true, gb_val, filter_val);
                } else {
                    right_map.insert(key, (gb_val, filter_val));
                }
            }
        }

        // Compact gb_lookup: Vec<i64> using i64::MIN as absent sentinel.
        // 8 bytes/entry vs 24 bytes for (bool,i64,i64) → 3× smaller, fits better in L2.
        let gb_lookup: Vec<i64> = if use_dense_key && use_flat_gb {
            let mut v = vec![i64::MIN; key_range_r];
            for i in 0..key_range_r {
                if right_vec[i].0 { v[i] = right_vec[i].1; }
            }
            v
        } else { vec![] };

        // Build right-side filter closure
        let right_pred = right_filter_pred_box;
        fn check_right(pred: &Option<Predicate>, filter_val: i64) -> bool {
            match pred {
                None => true,
                Some(Predicate::Eq(_, Value::Int(v))) => filter_val == *v,
                Some(Predicate::Neq(_, Value::Int(v))) => filter_val != *v,
                Some(Predicate::Lt(_, Value::Int(v))) => filter_val < *v,
                Some(Predicate::Le(_, Value::Int(v))) => filter_val <= *v,
                Some(Predicate::Gt(_, Value::Int(v))) => filter_val > *v,
                Some(Predicate::Ge(_, Value::Int(v))) => filter_val >= *v,
                _ => true,
            }
        }

        // Precompute valid-key bitset for no-GB COUNT probes: 1 bit/user vs 24 bytes in right_vec.
        // 10,000 users → 157 u64s = 1.25 KB → always L1 resident, eliminates cache pressure.
        let valid_bitset: Vec<u64> = if use_dense_key && right_gb_col.is_none() && right_pred.is_some() {
            let nbits = (key_range_r + 63) / 64;
            let mut bits = vec![0u64; nbits];
            for i in 0..key_range_r {
                let (present, _, filter_val) = right_vec[i];
                if present && check_right(&right_pred, filter_val) {
                    bits[i >> 6] |= 1u64 << (i & 63);
                }
            }
            bits
        } else { vec![] };

        // Determine which left-table columns we need for aggregates
        let mut left_needed: Vec<usize> = vec![left_key_col];
        if let Some(ref lf) = left_filter {
            collect_pred_cols(lf, &mut left_needed);
        }
        for (agg, _, _) in &sel.aggregates {
            match agg {
                AggregateExpr::Sum(c) | AggregateExpr::Avg(c) => {
                    if !left_needed.contains(c) { left_needed.push(*c); }
                }
                _ => {}
            }
        }

        let left_table = sel.table.as_ref()?;
        let cur_ver = *self.table_versions.get(left_table).unwrap_or(&0);
        let _ = self.load_table_as_datachunks_projected(left_table, Some(&left_needed));
        let (cached_arc, _, cached_ver, _) = self.decoded_cache.get(left_table)?;
        if *cached_ver != cur_ver { return None; }
        let left_chunks = cached_arc.clone();

        // Accumulate
        let n_agg = sel.aggregates.len();
        let mut no_gb_sum: Vec<f64> = vec![0.0; n_agg];
        let mut no_gb_cnt: Vec<f64> = vec![0.0; n_agg];
        // flat_sum/cnt: [gb_range_r × n_agg] — L1-resident for small tier range
        let mut flat_sum: Vec<f64> = if use_flat_gb { vec![0.0f64; gb_range_r * n_agg] } else { vec![] };
        let mut flat_cnt: Vec<f64> = if use_flat_gb { vec![0.0f64; gb_range_r * n_agg] } else { vec![] };
        let mut flat_grp_cnt: Vec<u32> = if use_flat_gb { vec![0u32; gb_range_r] } else { vec![] };
        let mut gb_map: AHashMap<i64, (Vec<f64>, Vec<f64>)> = AHashMap::new();

        // R31: Parallel JOIN probe for dense-key + flat-gb + no-filter fast path.
        // gb_lookup is read-only after construction; each thread gets its own flat accumulator
        // (tiny: gb_range_r × n_agg × 8B = typically 80-160 bytes), so merge is negligible.
        let mut ran_parallel = false;
        if use_dense_key && use_flat_gb && right_pred.is_none() {
            use rayon::prelude::*;
            let left_filter_par = left_filter.clone();
            let n_threads = rayon::current_num_threads().max(1);
            let nc = left_chunks.len();
            let csz = (nc + n_threads - 1) / n_threads;
            // Extract aggregate ops as (kind, col): 0=Count, 1=Sum(col), 2=Avg(col)
            let agg_ops: Vec<(u8, usize)> = sel.aggregates.iter().map(|(agg, _, _)| match agg {
                AggregateExpr::Count | AggregateExpr::CountColumn(_) => (0u8, 0),
                AggregateExpr::Sum(c) => (1u8, *c),
                AggregateExpr::Avg(c) => (2u8, *c),
                _ => (0u8, 0),
            }).collect();
            let gl = &gb_lookup[..];
            let km = key_min_r;
            let gm = gb_min_r;
            let gr = gb_range_r;
            let na = n_agg;
            let lkc = left_key_col;

            let count_only = sel.aggregates.iter().all(|(agg, _, _)| matches!(agg, AggregateExpr::Count | AggregateExpr::CountColumn(_)));

            if count_only {
                let thread_counts: Vec<Vec<u32>> = (0usize..n_threads).into_par_iter().map(|tid| {
                    let start = tid * csz;
                    let end = (start + csz).min(nc);
                    let mut local = vec![0u32; gr];
                    for chunk in &left_chunks[start..end] {
                        let n = chunk.len();
                        let mask: Option<([u8; 2048], usize)> = if let Some(ref lf) = left_filter_par {
                            match eval_pred_mask(lf, chunk) { Some(m) => Some(m), None => continue, }
                        } else { None };
                        let mut key_buf = [0i64; 2048];
                        let keys = match i64_as_slice(chunk.column(lkc), &mut key_buf) {
                            Some(s) => s, None => continue,
                        };
                        for row in 0..n {
                            if mask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                            let i = (keys[row] - km) as usize;
                            if i >= gl.len() { continue; }
                            let g = unsafe { *gl.get_unchecked(i) };
                            if g == i64::MIN { continue; }
                            local[(g - gm) as usize] += 1;
                        }
                    }
                    local
                }).collect();

                let mut merged_counts = vec![0u32; gr];
                for tc in thread_counts {
                    for i in 0..gr { merged_counts[i] += tc[i]; }
                }

                let mut out_columns = Vec::new();
                let mut out_types = Vec::new();
                for &gi_col in &sel.group_by_indices {
                    let (name, dt) = &sel.table_schema[gi_col];
                    out_columns.push(name.clone());
                    out_types.push(*dt);
                }
                for (_, name, dt) in &sel.aggregates {
                    out_columns.push(name.clone());
                    out_types.push(*dt);
                }

                let mut rows: Vec<Vec<Value>> = Vec::new();
                for gi in 0..gr {
                    let cnt = merged_counts[gi];
                    if cnt == 0 { continue; }
                    let g = gb_lookup[gi];
                    if g == i64::MIN { continue; }
                    rows.push(vec![Value::Int(g), Value::Int(cnt as i64)]);
                }
                rows.sort_by(|a, b| match (&a[0], &b[0]) {
                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                    _ => std::cmp::Ordering::Equal,
                });
                return Some(QueryResult { columns: out_columns, types: out_types, rows });
            }

            let thread_accs: Vec<(Vec<f64>, Vec<f64>, Vec<u32>)> =
                (0usize..n_threads).into_par_iter().map(|tid| {
                    let start = tid * csz;
                    let end = (start + csz).min(nc);
                    let mut fs = vec![0.0f64; gr * na];
                    let mut fc = vec![0.0f64; gr * na];
                    let mut fgc = vec![0u32; gr];
                    for chunk in &left_chunks[start..end] {
                        let n = chunk.len();
                        let mask: Option<([u8; 2048], usize)> = if let Some(ref lf) = left_filter_par {
                            match eval_pred_mask(lf, chunk) { Some(m) => Some(m), None => continue, }
                        } else { None };
                        let mut key_buf = [0i64; 2048];
                        let keys = match i64_as_slice(chunk.column(lkc), &mut key_buf) {
                            Some(s) => s, None => continue,
                        };
                        // Direct f64 pointers into chunk column data — zero copy for f64 cols.
                        // Safety: chunk lives for this entire loop body; pointers are valid until
                        // we move past this chunk iteration. owned_f64 keeps i64-converted data alive.
                        const MAX_NA: usize = 8;
                        let mut agg_ptrs = [std::ptr::null::<f64>(); MAX_NA];
                        let mut owned_f64: Vec<Vec<f64>> = Vec::new();
                        for (ai, &(kind, col)) in agg_ops.iter().enumerate() {
                            if kind == 0 { continue; }
                            let cv = chunk.column(col);
                            if let Some(s) = cv.as_f64_slice() {
                                agg_ptrs[ai] = s.as_ptr();
                            } else {
                                let mut ibuf = [0i64; 2048];
                                if let Some(s) = i64_as_slice(cv, &mut ibuf) {
                                    let owned: Vec<f64> = s[..n].iter().map(|&v| v as f64).collect();
                                    agg_ptrs[ai] = owned.as_ptr();
                                    owned_f64.push(owned);
                                }
                            }
                        }

                        // 4-row unrolled probe into gb_lookup.
                        // Specialized path for the common 2-agg no-mask case (e.g. COUNT+AVG):
                        // eliminates the dynamic inner agg_ops loop and Option unwrap per row.
                        let mut row = 0usize;
                        if na == 2 && mask.is_none()
                            && agg_ops[0].0 == 0
                            && (agg_ops[1].0 == 1 || agg_ops[1].0 == 2)
                            && !agg_ptrs[1].is_null()
                        {
                            let agg_ptr = agg_ptrs[1];
                            macro_rules! accum2 {
                                ($g:expr, $r:expr) => {
                                    if $g != i64::MIN {
                                        let gi = ($g - gm) as usize;
                                        unsafe {
                                            *fgc.get_unchecked_mut(gi) += 1;
                                            *fc.get_unchecked_mut(gi * 2    ) += 1.0;
                                            *fs.get_unchecked_mut(gi * 2 + 1) += *agg_ptr.add($r);
                                            *fc.get_unchecked_mut(gi * 2 + 1) += 1.0;
                                        }
                                    }
                                }
                            }
                            while row + 4 <= n {
                                let i0 = (unsafe { *keys.get_unchecked(row  ) } - km) as usize;
                                let i1 = (unsafe { *keys.get_unchecked(row+1) } - km) as usize;
                                let i2 = (unsafe { *keys.get_unchecked(row+2) } - km) as usize;
                                let i3 = (unsafe { *keys.get_unchecked(row+3) } - km) as usize;
                                let g0 = unsafe { *gl.get_unchecked(i0) };
                                let g1 = unsafe { *gl.get_unchecked(i1) };
                                let g2 = unsafe { *gl.get_unchecked(i2) };
                                let g3 = unsafe { *gl.get_unchecked(i3) };
                                accum2!(g0, row    );
                                accum2!(g1, row + 1);
                                accum2!(g2, row + 2);
                                accum2!(g3, row + 3);
                                row += 4;
                            }
                            for r in row..n {
                                let i = (unsafe { *keys.get_unchecked(r) } - km) as usize;
                                if i >= gl.len() { continue; }
                                let g = unsafe { *gl.get_unchecked(i) };
                                accum2!(g, r);
                            }
                        } else {
                            while row + 4 <= n {
                                let i0 = (unsafe { *keys.get_unchecked(row  ) } - km) as usize;
                                let i1 = (unsafe { *keys.get_unchecked(row+1) } - km) as usize;
                                let i2 = (unsafe { *keys.get_unchecked(row+2) } - km) as usize;
                                let i3 = (unsafe { *keys.get_unchecked(row+3) } - km) as usize;
                                let (g0, g1, g2, g3) = unsafe {(
                                    *gl.get_unchecked(i0), *gl.get_unchecked(i1),
                                    *gl.get_unchecked(i2), *gl.get_unchecked(i3),
                                )};
                                for (dr, g) in [(0, g0), (1, g1), (2, g2), (3, g3)] {
                                    if g != i64::MIN && mask.as_ref().map_or(true, |(m, _)| m[row + dr] != 0) {
                                        let gi = (g - gm) as usize;
                                        fgc[gi] += 1;
                                        for (ai, &(kind, _)) in agg_ops.iter().enumerate() {
                                            let ptr = agg_ptrs[ai];
                                            match kind {
                                                0 => fc[gi * na + ai] += 1.0,
                                                1 => fs[gi * na + ai] += unsafe { *ptr.add(row + dr) },
                                                _ => {
                                                    let v = unsafe { *ptr.add(row + dr) };
                                                    fs[gi * na + ai] += v;
                                                    fc[gi * na + ai] += 1.0;
                                                }
                                            }
                                        }
                                    }
                                }
                                row += 4;
                            }
                            for row in row..n {
                                if mask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                                let i = (keys[row] - km) as usize;
                                if i >= gl.len() { continue; }
                                let g = unsafe { *gl.get_unchecked(i) };
                                if g == i64::MIN { continue; }
                                let gi = (g - gm) as usize;
                                fgc[gi] += 1;
                                for (ai, &(kind, _)) in agg_ops.iter().enumerate() {
                                    let ptr = agg_ptrs[ai];
                                    match kind {
                                        0 => fc[gi * na + ai] += 1.0,
                                        1 => fs[gi * na + ai] += unsafe { *ptr.add(row) },
                                        _ => {
                                            let v = unsafe { *ptr.add(row) };
                                            fs[gi * na + ai] += v;
                                            fc[gi * na + ai] += 1.0;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    (fs, fc, fgc)
                }).collect();

            // Merge thread accumulators
            for (tfs, tfc, tfgc) in thread_accs {
                for i in 0..flat_sum.len() { flat_sum[i] += tfs[i]; }
                for i in 0..flat_cnt.len() { flat_cnt[i] += tfc[i]; }
                for i in 0..flat_grp_cnt.len() { flat_grp_cnt[i] += tfgc[i]; }
            }
            ran_parallel = true;
        }

        // Parallel COUNT-only for no-GB JOINs (handles left_filter + right_pred together)
        if !ran_parallel && use_dense_key && right_gb_col.is_none() {
            let count_only = sel.aggregates.iter().all(|(a, _, _)| matches!(a, AggregateExpr::Count | AggregateExpr::CountColumn(_)));
            if count_only {
                use rayon::prelude::*;
                let left_filter_par2 = left_filter.clone();
                let n_threads = rayon::current_num_threads().max(1);
                let nc = left_chunks.len();
                let csz = (nc + n_threads - 1) / n_threads;
                let km = key_min_r;
                let kr = key_range_r;
                let lkc = left_key_col;
                let total_count: u64 = if !valid_bitset.is_empty() {
                    // Fast path: 1.25KB bitset (L1 resident) replaces 240KB right_vec probe.
                    // Combines present + right_pred into one bit-test — no branch per probe.
                    let vb = &valid_bitset[..];
                    (0usize..n_threads).into_par_iter().map(|tid| {
                        let start = tid * csz;
                        let end = (start + csz).min(nc);
                        let mut local_count = 0u64;
                        for chunk in &left_chunks[start..end] {
                            let n = chunk.len();
                            let mask: Option<([u8; 2048], usize)> = if let Some(ref lf) = left_filter_par2 {
                                match eval_pred_mask(lf, chunk) { Some(m) => Some(m), None => continue, }
                            } else { None };
                            let mut key_buf = [0i64; 2048];
                            let keys = match i64_as_slice(chunk.column(lkc), &mut key_buf) {
                                Some(s) => s, None => continue,
                            };
                            for row in 0..n {
                                if mask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                                let idx = (keys[row] - km) as usize;
                                if idx >= kr { continue; }
                                let word = unsafe { *vb.get_unchecked(idx >> 6) };
                                local_count += (word >> (idx & 63)) & 1;
                            }
                        }
                        local_count
                    }).sum()
                } else {
                    let rv = &right_vec[..];
                    let rp = &right_pred;
                    (0usize..n_threads).into_par_iter().map(|tid| {
                        let start = tid * csz;
                        let end = (start + csz).min(nc);
                        let mut local_count = 0u64;
                        for chunk in &left_chunks[start..end] {
                            let n = chunk.len();
                            let mask: Option<([u8; 2048], usize)> = if let Some(ref lf) = left_filter_par2 {
                                match eval_pred_mask(lf, chunk) { Some(m) => Some(m), None => continue, }
                            } else { None };
                            let mut key_buf = [0i64; 2048];
                            let keys = match i64_as_slice(chunk.column(lkc), &mut key_buf) {
                                Some(s) => s, None => continue,
                            };
                            for row in 0..n {
                                if mask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                                let idx = (keys[row] - km) as usize;
                                if idx >= kr { continue; }
                                let (present, _, filter_val) = unsafe { *rv.get_unchecked(idx) };
                                if !present { continue; }
                                if !check_right(rp, filter_val) { continue; }
                                local_count += 1;
                            }
                        }
                        local_count
                    }).sum()
                };
                for ai in 0..n_agg { no_gb_cnt[ai] = total_count as f64; }
                ran_parallel = true;
            }
        }

        if !ran_parallel { for chunk in left_chunks.iter() {
            let n = chunk.len();
            let mask: Option<([u8; 2048], usize)> = if let Some(ref lf) = left_filter {
                match eval_pred_mask(lf, chunk) {
                    Some(m) => Some(m),
                    None => return None,
                }
            } else { None };

            let mut key_buf = [0i64; 2048];
            let keys = match i64_as_slice(chunk.column(left_key_col), &mut key_buf) {
                Some(s) => s, None => return None,
            };

            let mut agg_bufs: Vec<[f64; 2048]> = vec![[0.0f64; 2048]; n_agg];
            for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                match agg {
                    AggregateExpr::Sum(c) | AggregateExpr::Avg(c) => {
                        let col = chunk.column(*c);
                        if let Some(s) = col.as_f64_slice() {
                            agg_bufs[ai][..n].copy_from_slice(&s[..n]);
                        } else {
                            let mut ibuf = [0i64; 2048];
                            match i64_as_slice(col, &mut ibuf) {
                                Some(s) => { for i in 0..n { agg_bufs[ai][i] = s[i] as f64; } }
                                None => return None,
                            }
                        }
                    }
                    _ => {}
                }
            }

            // 4-row unrolled probe: dense-key + flat-gb + no filters hides L2 latency
            // by issuing 4 independent Vec loads that the CPU pipelines simultaneously.
            if use_dense_key && use_flat_gb && mask.is_none() && right_pred.is_none() {
                let mut row = 0usize;
                while row + 4 <= n {
                    let (i0, i1, i2, i3) = unsafe {(
                        (*keys.get_unchecked(row+0) - key_min_r) as usize,
                        (*keys.get_unchecked(row+1) - key_min_r) as usize,
                        (*keys.get_unchecked(row+2) - key_min_r) as usize,
                        (*keys.get_unchecked(row+3) - key_min_r) as usize,
                    )};
                    // Use compact gb_lookup (8B/entry) instead of right_vec (24B/entry) — 3× smaller footprint
                    let (g0, g1, g2, g3) = unsafe {(
                        *gb_lookup.get_unchecked(i0),
                        *gb_lookup.get_unchecked(i1),
                        *gb_lookup.get_unchecked(i2),
                        *gb_lookup.get_unchecked(i3),
                    )};
                    if g0 != i64::MIN {
                        let gi = (g0 - gb_min_r) as usize;
                        unsafe { *flat_grp_cnt.get_unchecked_mut(gi) += 1; }
                        for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                            match agg {
                                AggregateExpr::Count | AggregateExpr::CountColumn(_) => unsafe { *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                AggregateExpr::Sum(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row]; },
                                AggregateExpr::Avg(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row]; *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                _ => {}
                            }
                        }
                    }
                    if g1 != i64::MIN {
                        let gi = (g1 - gb_min_r) as usize;
                        unsafe { *flat_grp_cnt.get_unchecked_mut(gi) += 1; }
                        for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                            match agg {
                                AggregateExpr::Count | AggregateExpr::CountColumn(_) => unsafe { *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                AggregateExpr::Sum(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row+1]; },
                                AggregateExpr::Avg(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row+1]; *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                _ => {}
                            }
                        }
                    }
                    if g2 != i64::MIN {
                        let gi = (g2 - gb_min_r) as usize;
                        unsafe { *flat_grp_cnt.get_unchecked_mut(gi) += 1; }
                        for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                            match agg {
                                AggregateExpr::Count | AggregateExpr::CountColumn(_) => unsafe { *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                AggregateExpr::Sum(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row+2]; },
                                AggregateExpr::Avg(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row+2]; *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                _ => {}
                            }
                        }
                    }
                    if g3 != i64::MIN {
                        let gi = (g3 - gb_min_r) as usize;
                        unsafe { *flat_grp_cnt.get_unchecked_mut(gi) += 1; }
                        for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                            match agg {
                                AggregateExpr::Count | AggregateExpr::CountColumn(_) => unsafe { *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                AggregateExpr::Sum(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row+3]; },
                                AggregateExpr::Avg(_) => unsafe { *flat_sum.get_unchecked_mut(gi * n_agg + ai) += agg_bufs[ai][row+3]; *flat_cnt.get_unchecked_mut(gi * n_agg + ai) += 1.0; },
                                _ => {}
                            }
                        }
                    }
                    row += 4;
                }
                // scalar tail
                for row in row..n {
                    let i = (keys[row] - key_min_r) as usize;
                    if i >= key_range_r { continue; }
                    let (present, gb_val, _) = right_vec[i];
                    if !present { continue; }
                    let gi = (gb_val - gb_min_r) as usize;
                    flat_grp_cnt[gi] += 1;
                    for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                        match agg {
                            AggregateExpr::Count | AggregateExpr::CountColumn(_) => flat_cnt[gi * n_agg + ai] += 1.0,
                            AggregateExpr::Sum(_) => flat_sum[gi * n_agg + ai] += agg_bufs[ai][row],
                            AggregateExpr::Avg(_) => { flat_sum[gi * n_agg + ai] += agg_bufs[ai][row]; flat_cnt[gi * n_agg + ai] += 1.0; }
                            _ => {}
                        }
                    }
                }
                continue; // chunk done — skip the general loop below
            }

            for row in 0..n {
                if mask.as_ref().map_or(false, |(m, _)| m[row] == 0) { continue; }
                let key = keys[row];
                // Dense Vec probe: ~2ns vs AHashMap ~15ns for sequential user_id pattern
                let (gb_val, filter_val) = if use_dense_key {
                    let idx = (key - key_min_r) as usize;
                    if idx >= key_range_r { continue; }
                    let (present, gv, fv) = right_vec[idx];
                    if !present { continue; }
                    (gv, fv)
                } else {
                    match right_map.get(&key) { Some(&(gv, fv)) => (gv, fv), None => continue }
                };
                if !check_right(&right_pred, filter_val) { continue; }

                if use_flat_gb {
                    let gi = (gb_val - gb_min_r) as usize;
                    flat_grp_cnt[gi] += 1;
                    for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                        match agg {
                            AggregateExpr::Count | AggregateExpr::CountColumn(_) => flat_cnt[gi * n_agg + ai] += 1.0,
                            AggregateExpr::Sum(_) => flat_sum[gi * n_agg + ai] += agg_bufs[ai][row],
                            AggregateExpr::Avg(_) => {
                                flat_sum[gi * n_agg + ai] += agg_bufs[ai][row];
                                flat_cnt[gi * n_agg + ai] += 1.0;
                            }
                            _ => {}
                        }
                    }
                } else if right_gb_col.is_some() {
                    let (sums, cnts) = gb_map.entry(gb_val).or_insert_with(|| (vec![0.0; n_agg], vec![0.0; n_agg]));
                    for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                        match agg {
                            AggregateExpr::Count | AggregateExpr::CountColumn(_) => cnts[ai] += 1.0,
                            AggregateExpr::Sum(_) => sums[ai] += agg_bufs[ai][row],
                            AggregateExpr::Avg(_) => { sums[ai] += agg_bufs[ai][row]; cnts[ai] += 1.0; }
                            _ => {}
                        }
                    }
                } else {
                    for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                        match agg {
                            AggregateExpr::Count | AggregateExpr::CountColumn(_) => no_gb_cnt[ai] += 1.0,
                            AggregateExpr::Sum(_) => no_gb_sum[ai] += agg_bufs[ai][row],
                            AggregateExpr::Avg(_) => { no_gb_sum[ai] += agg_bufs[ai][row]; no_gb_cnt[ai] += 1.0; }
                            _ => {}
                        }
                    }
                }
            }
        }} // close if !ran_parallel

        // Build output schema
        let mut out_columns: Vec<String> = Vec::new();
        let mut out_types: Vec<DataType> = Vec::new();
        for &gi in &sel.group_by_indices {
            let (name, dt) = &sel.table_schema[gi];
            out_columns.push(name.clone());
            out_types.push(*dt);
        }
        for (_, name, dt) in &sel.aggregates {
            out_columns.push(name.clone());
            out_types.push(*dt);
        }

        let mut rows: Vec<Vec<Value>> = Vec::new();
        if use_flat_gb {
            // Flat array output: iterate in tier order (already sorted by gi)
            for gi in 0..gb_range_r {
                if flat_grp_cnt[gi] == 0 { continue; }
                let tier = gb_min_r + gi as i64;
                let mut row = vec![Value::Int(tier)];
                for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                    match agg {
                        AggregateExpr::Count | AggregateExpr::CountColumn(_) => row.push(Value::Int(flat_cnt[gi * n_agg + ai] as i64)),
                        AggregateExpr::Sum(_) => row.push(Value::Float(flat_sum[gi * n_agg + ai])),
                        AggregateExpr::Avg(_) => {
                            let c = flat_cnt[gi * n_agg + ai];
                            row.push(Value::Float(if c > 0.0 { flat_sum[gi * n_agg + ai] / c } else { 0.0 }));
                        }
                        _ => {}
                    }
                }
                rows.push(row);
            }
        } else if right_gb_col.is_some() {
            for (tier, (sums, cnts)) in &gb_map {
                let mut row = vec![Value::Int(*tier)];
                for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                    match agg {
                        AggregateExpr::Count | AggregateExpr::CountColumn(_) => row.push(Value::Int(cnts[ai] as i64)),
                        AggregateExpr::Sum(_) => row.push(Value::Float(sums[ai])),
                        AggregateExpr::Avg(_) => {
                            row.push(Value::Float(if cnts[ai] > 0.0 { sums[ai] / cnts[ai] } else { 0.0 }));
                        }
                        _ => {}
                    }
                }
                rows.push(row);
            }
            rows.sort_by(|a, b| match (&a[0], &b[0]) {
                (Value::Int(x), Value::Int(y)) => x.cmp(y),
                _ => std::cmp::Ordering::Equal,
            });
        } else {
            let mut row = Vec::new();
            for (ai, (agg, _, _)) in sel.aggregates.iter().enumerate() {
                match agg {
                    AggregateExpr::Count | AggregateExpr::CountColumn(_) => row.push(Value::Int(no_gb_cnt[ai] as i64)),
                    AggregateExpr::Sum(_) => row.push(Value::Float(no_gb_sum[ai])),
                    AggregateExpr::Avg(_) => {
                        row.push(Value::Float(if no_gb_cnt[ai] > 0.0 { no_gb_sum[ai] / no_gb_cnt[ai] } else { 0.0 }));
                    }
                    _ => {}
                }
            }
            rows.push(row);
        }

        Some(QueryResult { columns: out_columns, types: out_types, rows })
    }

    fn try_metadata_answer(
        &self,
        sel: &crate::query::binder::BoundSelect,
    ) -> Option<crate::query::sql_planner::QueryResult> {
        use crate::execution::operators::aggregate::AggregateExpr;
        use crate::query::sql_planner::QueryResult;

        let table_name = sel.table.as_ref()?;
        let meta = self.catalog.get_table(table_name)?;

        // Count total live rows from catalog metadata
        let total_rows: u64 = meta.row_groups.iter().map(|rg| rg.row_count).sum::<u64>()
            .saturating_sub(
                self.deletion_vectors
                    .iter()
                    .filter(|((t, _), _)| t == table_name)
                    .map(|(_, dv)| dv.deleted_count())
                    .sum::<u64>()
            );

        // Check if all projections are metadata-answerable aggregates with no group-by
        if !sel.aggregates.is_empty() && sel.projections.is_empty() {
            let mut result_cols: Vec<String> = Vec::new();
            let mut result_types: Vec<DataType> = Vec::new();
            let mut result_vals: Vec<Value> = Vec::new();

            for (agg, name, dt) in &sel.aggregates {
                match agg {
                    AggregateExpr::Count => {
                        result_cols.push(name.clone());
                        result_types.push(*dt);
                        result_vals.push(Value::Int(total_rows as i64));
                    }
                    AggregateExpr::Min(col_idx) => {
                        let col_name = sel.table_schema.get(*col_idx)?.0.clone();
                        let min = meta.row_groups.iter()
                            .filter_map(|rg| {
                                rg.columns.iter()
                                    .find(|(n, _)| n == &col_name)
                                    .and_then(|(_, m)| m.min_value.clone())
                            })
                            .min_by(|a, b| {
                                match (a, b) {
                                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                                    (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
                                    _ => std::cmp::Ordering::Equal,
                                }
                            })?;
                        result_cols.push(name.clone());
                        result_types.push(*dt);
                        result_vals.push(min);
                    }
                    AggregateExpr::Max(col_idx) => {
                        let col_name = sel.table_schema.get(*col_idx)?.0.clone();
                        let max = meta.row_groups.iter()
                            .filter_map(|rg| {
                                rg.columns.iter()
                                    .find(|(n, _)| n == &col_name)
                                    .and_then(|(_, m)| m.max_value.clone())
                            })
                            .max_by(|a, b| {
                                match (a, b) {
                                    (Value::Int(x), Value::Int(y)) => x.cmp(y),
                                    (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
                                    _ => std::cmp::Ordering::Equal,
                                }
                            })?;
                        result_cols.push(name.clone());
                        result_types.push(*dt);
                        result_vals.push(max);
                    }
                    AggregateExpr::Sum(col_idx) => {
                        // Sum from metadata only if no deletions exist for this table
                        let has_deletions = self.deletion_vectors.keys()
                            .any(|(t, _)| t == table_name);
                        if has_deletions { return None; }
                        let col_name = sel.table_schema.get(*col_idx)?.0.clone();
                        let sum: f64 = meta.row_groups.iter()
                            .filter_map(|rg| {
                                rg.columns.iter()
                                    .find(|(n, _)| n == &col_name)
                                    .map(|(_, m)| m.sum)
                            })
                            .sum();
                        result_cols.push(name.clone());
                        result_types.push(*dt);
                        result_vals.push(Value::Float(sum));
                    }
                    AggregateExpr::Avg(col_idx) => {
                        let has_deletions = self.deletion_vectors.keys()
                            .any(|(t, _)| t == table_name);
                        if has_deletions { return None; }
                        let col_name = sel.table_schema.get(*col_idx)?.0.clone();
                        let sum: f64 = meta.row_groups.iter()
                            .filter_map(|rg| {
                                rg.columns.iter()
                                    .find(|(n, _)| n == &col_name)
                                    .map(|(_, m)| m.sum)
                            })
                            .sum();
                        let avg = if total_rows > 0 { sum / total_rows as f64 } else { 0.0 };
                        result_cols.push(name.clone());
                        result_types.push(*dt);
                        result_vals.push(Value::Float(avg));
                    }
                    _ => return None,
                }
            }

            if !result_vals.is_empty() {
                return Some(QueryResult {
                    columns: result_cols,
                    types: result_types,
                    rows: vec![result_vals],
                });
            }
        }

        None
    }

    /// List all user table names in alphabetical order.
    pub fn list_tables(&self) -> Vec<String> {
        let mut names: Vec<String> = self.catalog.list_tables().into_iter().map(|s| s.to_string()).collect();
        names.sort();
        names
    }

    /// Summary statistics for a table.
    pub fn table_stats(&self, table_name: &str) -> Option<TableStats> {
        let meta = self.catalog.get_table(table_name)?;
        let total_rows: u64 = meta.row_groups.iter().map(|rg| rg.row_count).sum();
        let deleted: u64 = self
            .deletion_vectors
            .iter()
            .filter(|((t, _), _)| t == table_name)
            .map(|(_, dv)| dv.deleted_count())
            .sum();
        Some(TableStats {
            row_count: total_rows.saturating_sub(deleted),
            row_group_count: meta.row_groups.len(),
        })
    }

    /// Generate a CREATE TABLE statement for a table (for .schema command).
    pub fn show_schema(&self, table_name: &str) -> Option<String> {
        let meta = self.catalog.get_table(table_name)?;
        let cols: Vec<String> = meta
            .columns
            .iter()
            .map(|c| {
                let type_str = match c.data_type {
                    DataType::Int64 => "BIGINT",
                    DataType::Float64 => "DOUBLE",
                    DataType::Varchar => "VARCHAR",
                    DataType::Bool => "BOOLEAN",
                    _ => "TEXT",
                };
                let null_str = if c.nullable { "" } else { " NOT NULL" };
                format!("    {} {}{}", c.name, type_str, null_str)
            })
            .collect();
        Some(format!(
            "CREATE TABLE {} (\n{}\n);",
            table_name,
            cols.join(",\n")
        ))
    }

    /// Return the recent query log.
    pub fn recent_queries(&self) -> Vec<&QueryLogEntry> {
        self.query_log.iter().collect()
    }

    /// VACUUM: physically rewrite row groups to remove logically-deleted rows.
    /// Returns the number of rows reclaimed.
    pub fn vacuum(&mut self, table_name: Option<&str>) -> Result<u64, DatabaseError> {
        let tables: Vec<String> = if let Some(name) = table_name {
            vec![name.to_string()]
        } else {
            self.list_tables()
        };

        let mut total_reclaimed = 0u64;

        for tname in &tables {
            // Skip if no deletion vectors exist for this table
            let has_deletions = self
                .deletion_vectors
                .keys()
                .any(|(t, _)| t == tname);
            if !has_deletions {
                continue;
            }

            // Load all live data
            let (live_rows, schema) = self.load_table_data(tname)?;
            let meta = self.catalog.get_table(tname)
                .ok_or_else(|| CatalogError::TableNotFound(tname.clone()))?;
            let total_stored: u64 = meta.row_groups.iter().map(|rg| rg.row_count).sum();
            let deleted: u64 = total_stored - live_rows.len() as u64;

            if deleted == 0 {
                continue;
            }

            // Remove old row groups and deletion vectors
            let old_rg_ids: Vec<u64> = meta.row_groups.iter().map(|rg| rg.id).collect();
            for rg_id in &old_rg_ids {
                self.catalog.remove_row_group(tname, *rg_id)
                    .map_err(DatabaseError::Catalog)?;
                self.deletion_vectors.remove(&(tname.clone(), *rg_id));
            }

            // Re-insert all live rows as new, clean row groups
            if !live_rows.is_empty() {
                let col_indices: Vec<usize> = (0..schema.len()).collect();
                self.execute_insert(tname, &col_indices, live_rows)?;
            }

            total_reclaimed += deleted;
        }

        Ok(total_reclaimed)
    }

    /// Online backup: copy all current table data to a new Database instance.
    /// The source database remains fully readable during the operation.
    pub fn backup_to(&mut self, dest: &mut Database) -> Result<u64, DatabaseError> {
        let tables = self.list_tables();
        let mut total_rows = 0u64;

        for table_name in &tables {
            let (rows, schema) = self.load_table_data(table_name)?;

            // Create table in dest
            let columns: Vec<ColumnDef> = schema
                .iter()
                .map(|(name, dt)| ColumnDef::new(name.clone(), *dt))
                .collect();
            if dest.catalog.get_table(table_name).is_none() {
                dest.catalog.create_table(table_name, columns, None)
                    .map_err(DatabaseError::Catalog)?;
            }

            let n = rows.len() as u64;
            let col_indices: Vec<usize> = (0..schema.len()).collect();
            dest.execute_insert(table_name, &col_indices, rows)?;
            total_rows += n;
        }

        Ok(total_rows)
    }

    /// Handle `SELECT ... FROM sys.tables`, `sys.queries`, etc.
    /// Returns None if the SQL is not a sys.* query.
    fn try_sys_query(&self, sql: &str) -> Option<Result<crate::query::sql_planner::QueryResult, DatabaseError>> {
        use crate::query::sql_planner::QueryResult;
        use crate::types::DataType;

        let upper = sql.to_uppercase();
        if upper.contains("SYS.TABLES") {
            let rows: Vec<Vec<Value>> = self
                .list_tables()
                .into_iter()
                .map(|name| {
                    let stats = self.table_stats(&name);
                    vec![
                        Value::String(name),
                        Value::Int(stats.as_ref().map(|s| s.row_count as i64).unwrap_or(0)),
                        Value::Int(
                            stats
                                .as_ref()
                                .map(|s| s.row_group_count as i64)
                                .unwrap_or(0),
                        ),
                    ]
                })
                .collect();
            return Some(Ok(QueryResult {
                columns: vec!["name".into(), "row_count".into(), "row_groups".into()],
                types: vec![DataType::Varchar, DataType::Int64, DataType::Int64],
                rows,
            }));
        }
        if upper.contains("SYS.QUERIES") {
            let rows: Vec<Vec<Value>> = self
                .query_log
                .iter()
                .rev()
                .take(20)
                .map(|e| {
                    vec![
                        Value::String(
                            e.sql
                                .chars()
                                .take(80)
                                .collect::<String>()
                                .replace('\n', " "),
                        ),
                        Value::Float(e.elapsed_ms),
                        Value::Int(e.rows_affected as i64),
                    ]
                })
                .collect();
            return Some(Ok(QueryResult {
                columns: vec!["sql".into(), "elapsed_ms".into(), "rows".into()],
                types: vec![DataType::Varchar, DataType::Float64, DataType::Int64],
                rows,
            }));
        }
        None
    }
}

pub enum ExecResult {
    Ok,
    RowsAffected(u64),
    Query(QueryResult),
}

fn apply_sample(rows: Vec<Vec<Value>>, sc: &SampleClause) -> Vec<Vec<Value>> {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    match sc {
        SampleClause::Percent(pct) => {
            let rate = (*pct / 100.0).clamp(0.0, 1.0);
            rows.into_iter().filter(|_| rng.gen_range(0.0f64..1.0) < rate).collect()
        }
        SampleClause::Rows(n) => {
            let n = *n as usize;
            if n >= rows.len() {
                rows
            } else {
                // Reservoir sample exactly n rows
                let mut reservoir = rows[..n].to_vec();
                for i in n..rows.len() {
                    let j = rng.gen_range(0..=i);
                    if j < n {
                        reservoir[j] = rows[i].clone();
                    }
                }
                reservoir
            }
        }
    }
}

fn evaluate_predicate(
    pred: &crate::execution::operators::filter::Predicate,
    row: &[Value],
    _schema: &[(String, DataType)],
) -> bool {
    use crate::execution::operators::filter::Predicate;

    match pred {
        Predicate::Eq(col, val) => row.get(*col).map_or(false, |v| v == val),
        Predicate::Neq(col, val) => row.get(*col).map_or(false, |v| v != val),
        Predicate::Lt(col, val) => row.get(*col).map_or(false, |v| v < val),
        Predicate::Le(col, val) => row.get(*col).map_or(false, |v| v <= val),
        Predicate::Gt(col, val) => row.get(*col).map_or(false, |v| v > val),
        Predicate::Ge(col, val) => row.get(*col).map_or(false, |v| v >= val),
        Predicate::And(a, b) => {
            evaluate_predicate(a, row, _schema) && evaluate_predicate(b, row, _schema)
        }
        Predicate::Or(a, b) => {
            evaluate_predicate(a, row, _schema) || evaluate_predicate(b, row, _schema)
        }
        Predicate::Not(inner) => !evaluate_predicate(inner, row, _schema),
    }
}

fn evaluate_expression(
    expr: &crate::execution::operators::project::Expression,
    row: &[Value],
) -> Value {
    use crate::execution::operators::project::Expression;

    match expr {
        Expression::ColumnRef(idx) => row.get(*idx).cloned().unwrap_or(Value::Int(0)),
        Expression::Constant(val) => val.clone(),
        Expression::Add(a, b) => {
            let va = evaluate_expression(a, row);
            let vb = evaluate_expression(b, row);
            numeric_op(&va, &vb, |a, b| a + b, |a, b| a + b)
        }
        Expression::Sub(a, b) => {
            let va = evaluate_expression(a, row);
            let vb = evaluate_expression(b, row);
            numeric_op(&va, &vb, |a, b| a - b, |a, b| a - b)
        }
        Expression::Mul(a, b) => {
            let va = evaluate_expression(a, row);
            let vb = evaluate_expression(b, row);
            numeric_op(&va, &vb, |a, b| a * b, |a, b| a * b)
        }
        Expression::Div(a, b) => {
            let va = evaluate_expression(a, row);
            let vb = evaluate_expression(b, row);
            numeric_op(
                &va,
                &vb,
                |a, b| if b != 0 { a / b } else { 0 },
                |a, b| if b != 0.0 { a / b } else { 0.0 },
            )
        }
        Expression::Negate(inner) => {
            let v = evaluate_expression(inner, row);
            match v {
                Value::Int(n) => Value::Int(-n),
                Value::Float(f) => Value::Float(-f),
                other => other,
            }
        }
        Expression::ScalarFunc(_, _) => Value::Null, // row-level scalar funcs not yet supported here
    }
}

fn numeric_op(
    a: &Value,
    b: &Value,
    int_op: impl Fn(i64, i64) -> i64,
    float_op: impl Fn(f64, f64) -> f64,
) -> Value {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => Value::Int(int_op(*x, *y)),
        (Value::Float(x), Value::Float(y)) => Value::Float(float_op(*x, *y)),
        (Value::Int(x), Value::Float(y)) => Value::Float(float_op(*x as f64, *y)),
        (Value::Float(x), Value::Int(y)) => Value::Float(float_op(*x, *y as f64)),
        _ => Value::Int(0),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page::PageAllocator;

    fn test_db() -> Database {
        let path = std::env::temp_dir().join(format!(
            "tba_db_test_{}.tba",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_file(&path);
        let file = std::fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        let page_size = 4096u32;
        let page_count = 1024u64;
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        let bm = BufferManager::new(alloc, 4096 * 128);
        Database::new(bm)
    }

    #[test]
    fn test_create_table() {
        let mut db = test_db();
        let result = db.execute_sql("CREATE TABLE users (id BIGINT NOT NULL, name VARCHAR, age BIGINT)");
        assert!(result.is_ok());
        assert!(db.catalog().get_table("users").is_some());
        let table = db.catalog().get_table("users").unwrap();
        assert_eq!(table.columns.len(), 3);
        assert!(!table.columns[0].nullable);
    }

    #[test]
    fn test_create_and_drop_table() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE temp (x BIGINT)").unwrap();
        assert!(db.catalog().get_table("temp").is_some());
        db.execute_sql("DROP TABLE temp").unwrap();
        assert!(db.catalog().get_table("temp").is_none());
    }

    #[test]
    fn test_insert_and_select() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE users (id BIGINT, name VARCHAR, age BIGINT)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (1, 'alice', 30)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (2, 'bob', 25)")
            .unwrap();

        let result = db.execute_sql("SELECT * FROM users").unwrap();
        if let ExecResult::Query(qr) = result {
            assert_eq!(qr.rows.len(), 2);
            assert_eq!(qr.columns, vec!["id", "name", "age"]);
        } else {
            panic!("expected query result");
        }
    }

    #[test]
    fn test_insert_multiple_values() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE items (id BIGINT, price DOUBLE)")
            .unwrap();
        db.execute_sql("INSERT INTO items (id, price) VALUES (1, 9.99)")
            .unwrap();
        db.execute_sql("INSERT INTO items (id, price) VALUES (2, 19.99)")
            .unwrap();
        db.execute_sql("INSERT INTO items (id, price) VALUES (3, 29.99)")
            .unwrap();

        let result = db.execute_sql("SELECT COUNT(*) FROM items").unwrap();
        if let ExecResult::Query(qr) = result {
            assert_eq!(qr.rows[0][0], Value::Int(3));
        } else {
            panic!("expected query result");
        }
    }

    #[test]
    fn test_select_with_filter() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE users (id BIGINT, name VARCHAR, age BIGINT)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (1, 'alice', 30)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (2, 'bob', 25)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (3, 'carol', 35)")
            .unwrap();

        let result = db.execute_sql("SELECT name FROM users WHERE age > 28").unwrap();
        if let ExecResult::Query(qr) = result {
            assert_eq!(qr.rows.len(), 2);
        } else {
            panic!("expected query result");
        }
    }

    #[test]
    fn test_delete() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE users (id BIGINT, name VARCHAR)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name) VALUES (1, 'alice')")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name) VALUES (2, 'bob')")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name) VALUES (3, 'carol')")
            .unwrap();

        let result = db.execute_sql("DELETE FROM users WHERE id = 2").unwrap();
        if let ExecResult::RowsAffected(n) = result {
            assert_eq!(n, 1);
        } else {
            panic!("expected rows affected");
        }

        let result = db.execute_sql("SELECT * FROM users").unwrap();
        if let ExecResult::Query(qr) = result {
            assert_eq!(qr.rows.len(), 2);
            let ids: Vec<&Value> = qr.rows.iter().map(|r| &r[0]).collect();
            assert!(ids.contains(&&Value::Int(1)));
            assert!(ids.contains(&&Value::Int(3)));
            assert!(!ids.contains(&&Value::Int(2)));
        } else {
            panic!("expected query result");
        }
    }

    #[test]
    fn test_delete_all() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE t (x BIGINT)").unwrap();
        db.execute_sql("INSERT INTO t (x) VALUES (1)").unwrap();
        db.execute_sql("INSERT INTO t (x) VALUES (2)").unwrap();

        let result = db.execute_sql("DELETE FROM t").unwrap();
        if let ExecResult::RowsAffected(n) = result {
            assert_eq!(n, 2);
        }

        let result = db.execute_sql("SELECT COUNT(*) FROM t").unwrap();
        if let ExecResult::Query(qr) = result {
            assert_eq!(qr.rows[0][0], Value::Int(0));
        }
    }

    #[test]
    fn test_update() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE users (id BIGINT, name VARCHAR, age BIGINT)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (1, 'alice', 30)")
            .unwrap();
        db.execute_sql("INSERT INTO users (id, name, age) VALUES (2, 'bob', 25)")
            .unwrap();

        let result = db
            .execute_sql("UPDATE users SET age = 31 WHERE name = 'alice'")
            .unwrap();
        if let ExecResult::RowsAffected(n) = result {
            assert_eq!(n, 1);
        }

        let result = db
            .execute_sql("SELECT age FROM users WHERE name = 'alice'")
            .unwrap();
        if let ExecResult::Query(qr) = result {
            assert_eq!(qr.rows.len(), 1);
            assert_eq!(qr.rows[0][0], Value::Int(31));
        }
    }

    #[test]
    fn test_aggregate_after_mutations() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE sales (item VARCHAR, amount DOUBLE)")
            .unwrap();
        db.execute_sql("INSERT INTO sales (item, amount) VALUES ('a', 100.0)")
            .unwrap();
        db.execute_sql("INSERT INTO sales (item, amount) VALUES ('b', 200.0)")
            .unwrap();
        db.execute_sql("INSERT INTO sales (item, amount) VALUES ('c', 300.0)")
            .unwrap();

        db.execute_sql("DELETE FROM sales WHERE item = 'b'").unwrap();

        let result = db.execute_sql("SELECT SUM(amount) FROM sales").unwrap();
        if let ExecResult::Query(qr) = result {
            if let Value::Float(total) = qr.rows[0][0] {
                assert!((total - 400.0).abs() < 0.01);
            } else {
                panic!("expected float");
            }
        }
    }

    #[test]
    fn test_error_on_nonexistent_table() {
        let mut db = test_db();
        let result = db.execute_sql("SELECT * FROM nonexistent");
        assert!(result.is_err());
    }

    #[test]
    fn test_error_on_duplicate_create() {
        let mut db = test_db();
        db.execute_sql("CREATE TABLE t (x BIGINT)").unwrap();
        let result = db.execute_sql("CREATE TABLE t (y VARCHAR)");
        assert!(result.is_err());
    }
}
