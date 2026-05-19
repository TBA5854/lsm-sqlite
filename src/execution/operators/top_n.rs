use crate::execution::operators::sort::SortOrder;
use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, Vector};
use crate::types::{DataType, Value};
use std::cmp::Ordering;

/// TopN: ORDER BY ... LIMIT K
///
/// Fast path 1 (single numeric key): heap of (f64, chunk_idx, row_idx) — no Value boxing.
/// Fast path 2 (two i64 keys): heap of (i128, chunk_idx, row_idx) — packs both keys, no boxing.
/// Fallback (3+ keys or non-numeric): Vec<Value> heap.
pub struct TopNOperator {
    sort_keys: Vec<(usize, SortOrder)>,
    k: usize,
    offset: usize,
    schema: Vec<(String, DataType)>,
    stats: RuntimeStats,

    // Fast path 1: single numeric key
    fast_heap: Vec<(f64, usize, usize)>,
    fast_chunks: Vec<DataChunk>,
    fast_key_col: usize,
    fast_asc: bool,
    use_fast: bool,

    // Fast path 2: two i64 keys packed into i128
    fast2_heap: Vec<(i128, usize, usize)>,
    use_fast2: bool,

    // Fallback path
    slow_heap: Vec<Vec<Value>>,
}

impl TopNOperator {
    pub fn new(
        sort_keys: Vec<(usize, SortOrder)>,
        k: usize,
        offset: usize,
        schema: Vec<(String, DataType)>,
    ) -> Self {
        let use_fast = sort_keys.len() == 1;
        let use_fast2 = sort_keys.len() == 2;
        let (fast_key_col, fast_asc) = if use_fast {
            let (col, ord) = sort_keys[0];
            (col, matches!(ord, SortOrder::Asc))
        } else {
            (0, true)
        };

        Self {
            sort_keys,
            k,
            offset,
            schema,
            stats: RuntimeStats::default(),
            fast_heap: Vec::with_capacity(k + 1),
            fast_chunks: Vec::new(),
            fast_key_col,
            fast_asc,
            use_fast,
            fast2_heap: Vec::with_capacity(k + 1),
            use_fast2,
            slow_heap: Vec::with_capacity(k + 1),
        }
    }

    // ── Fast path: numeric single-key heap ────────────────────────────────────

    fn fast_execute(&mut self, chunk: DataChunk) {
        let n = chunk.len();
        let need = self.k + self.offset;
        let chunk_idx = self.fast_chunks.len();

        // Extract the sort key as f64 slice (handles both i64 and f64 columns)
        let keys: Option<Vec<f64>> = {
            let col = chunk.column(self.fast_key_col);
            if let Some(s) = col.as_f64_slice() {
                Some(s[..n].to_vec())
            } else if let Some(s) = col.as_i64_slice() {
                Some(s[..n].iter().map(|&x| x as f64).collect())
            } else {
                None
            }
        };

        let Some(keys) = keys else {
            // Can't use fast path — fall through to slow
            self.use_fast = false;
            // Migrate any already-stored fast data to slow (collect first to avoid borrow conflict)
            let all_rows: Vec<Vec<Value>> = self.fast_chunks.iter()
                .flat_map(|ch| ch.iter_rows())
                .collect();
            self.fast_chunks.clear();
            self.fast_heap.clear();
            for row in all_rows { self.slow_heap_push(row); }
            for row in chunk.iter_rows() { self.slow_heap_push(row); }
            return;
        };

        // For descending, negate the key so the max-heap evicts the smallest
        // (i.e. we want to keep the largest, so "worst" = smallest = most negative after negation)
        let sign = if self.fast_asc { 1.0f64 } else { -1.0f64 };

        self.fast_chunks.push(chunk);

        for (row_idx, &raw_key) in keys.iter().enumerate().take(n) {
            if raw_key.is_nan() { continue; }
            let key = raw_key * sign; // now max-heap naturally keeps best

            if self.fast_heap.len() < need {
                self.fast_heap_push((key, chunk_idx, row_idx));
            } else if key < self.fast_heap[0].0 {
                // New row is better than the current worst — replace
                self.fast_heap_pop();
                self.fast_heap_push((key, chunk_idx, row_idx));
            }
        }
    }

    fn fast_heap_push(&mut self, item: (f64, usize, usize)) {
        self.fast_heap.push(item);
        let mut i = self.fast_heap.len() - 1;
        while i > 0 {
            let p = (i - 1) / 2;
            if self.fast_heap[i].0 > self.fast_heap[p].0 {
                self.fast_heap.swap(i, p);
                i = p;
            } else { break; }
        }
    }

    fn fast_heap_pop(&mut self) {
        if self.fast_heap.len() == 1 { self.fast_heap.pop(); return; }
        let last = self.fast_heap.pop().unwrap();
        self.fast_heap[0] = last;
        let mut i = 0;
        loop {
            let n = self.fast_heap.len();
            let mut largest = i;
            let l = 2*i+1; let r = 2*i+2;
            if l < n && self.fast_heap[l].0 > self.fast_heap[largest].0 { largest = l; }
            if r < n && self.fast_heap[r].0 > self.fast_heap[largest].0 { largest = r; }
            if largest == i { break; }
            self.fast_heap.swap(i, largest);
            i = largest;
        }
    }

    /// Column-first typed gather: avoids Value boxing for Int64/Float64 columns.
    /// `index_fn` maps each winner entry to (chunk_idx, row_idx).
    fn gather_typed<T, F>(&self, winners: &[T], index_fn: F) -> DataChunk
    where
        F: Fn(&T) -> (usize, usize),
    {
        let ncols = self.schema.len();
        let nrows = winners.len();
        let columns: Vec<Vector> = (0..ncols).map(|col_j| {
            // Try Int64 direct path
            let mut i64_vals: Vec<i64> = Vec::with_capacity(nrows);
            let mut all_i64 = true;
            for w in winners {
                let (ci, ri) = index_fn(w);
                match self.fast_chunks[ci].column(col_j).as_i64_slice() {
                    Some(s) if ri < s.len() => i64_vals.push(s[ri]),
                    _ => { all_i64 = false; break; }
                }
            }
            if all_i64 { return Vector::new_i64(i64_vals); }

            // Try Float64 direct path
            let mut f64_vals: Vec<f64> = Vec::with_capacity(nrows);
            let mut all_f64 = true;
            for w in winners {
                let (ci, ri) = index_fn(w);
                match self.fast_chunks[ci].column(col_j).as_f64_slice() {
                    Some(s) if ri < s.len() => f64_vals.push(s[ri]),
                    _ => { all_f64 = false; break; }
                }
            }
            if all_f64 { return Vector::new_f64(f64_vals); }

            // Fallback: Value boxing (handles PackedInt, Varchar, etc.)
            let vals: Vec<Value> = winners.iter()
                .map(|w| { let (ci, ri) = index_fn(w); self.fast_chunks[ci].column(col_j).get_value(ri) })
                .collect();
            Vector::from_values(&vals)
        }).collect();
        DataChunk::new(columns)
    }

    fn fast_finalize(&mut self) -> Option<DataChunk> {
        if self.fast_heap.is_empty() { return None; }
        let need = self.k + self.offset;

        // Sort heap entries by key (best first = smallest key after sign flip)
        let mut sorted = std::mem::take(&mut self.fast_heap);
        sorted.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(Ordering::Equal));
        sorted.truncate(need);

        let start = self.offset.min(sorted.len());
        let end   = (self.offset + self.k).min(sorted.len());
        let winners = &sorted[start..end];
        if winners.is_empty() { return None; }

        let chunk = self.gather_typed(winners, |&(_, ci, ri)| (ci, ri));
        self.stats.rows_out += winners.len() as u64;
        Some(chunk)
    }

    // ── Fast path 2: two i64 keys packed into u128 ───────────────────────────
    // Encoding: flip sign bit to map i64 order → natural u64 order.
    //   ASC:  sort_key(k) = (k as u64) ^ (1<<63)   — smaller i64 → smaller u64
    //   DESC: sort_key(k) = !((k as u64) ^ (1<<63)) — larger i64 → smaller u64
    // Pack: high 64 bits = sort_key(col0), low 64 bits = sort_key(col1).
    // Max-heap over u128: root = largest packed = "worst" kept element.

    fn fast2_execute(&mut self, chunk: DataChunk) {
        let need = self.k + self.offset;
        let (col0, ord0) = self.sort_keys[0];
        let (col1, ord1) = self.sort_keys[1];
        let asc0 = matches!(ord0, SortOrder::Asc);
        let asc1 = matches!(ord1, SortOrder::Asc);

        // Extract keys before moving chunk into storage
        let keys0: Vec<i64> = match chunk.column(col0).as_i64_slice() {
            Some(s) => s.to_vec(),
            None => {
                self.use_fast2 = false;
                let all_rows: Vec<Vec<Value>> = self.fast_chunks.iter().flat_map(|c| c.iter_rows()).collect();
                self.fast_chunks.clear(); self.fast2_heap.clear();
                for row in all_rows { self.slow_heap_push(row); }
                for row in chunk.iter_rows() { self.slow_heap_push(row); }
                return;
            }
        };
        let keys1: Vec<i64> = match chunk.column(col1).as_i64_slice() {
            Some(s) => s.to_vec(),
            None => {
                self.use_fast2 = false;
                let all_rows: Vec<Vec<Value>> = self.fast_chunks.iter().flat_map(|c| c.iter_rows()).collect();
                self.fast_chunks.clear(); self.fast2_heap.clear();
                for row in all_rows { self.slow_heap_push(row); }
                for row in chunk.iter_rows() { self.slow_heap_push(row); }
                return;
            }
        };

        let chunk_idx = self.fast_chunks.len();
        let n = chunk.len();
        self.fast_chunks.push(chunk);

        for row_idx in 0..n {
            let k0 = sort_key(keys0[row_idx], asc0) as u128;
            let k1 = sort_key(keys1[row_idx], asc1) as u128;
            let packed: i128 = ((k0 << 64) | k1) as i128; // cast for heap storage
            if self.fast2_heap.len() < need {
                self.fast2_heap_push((packed, chunk_idx, row_idx));
            } else if (packed as u128) < (self.fast2_heap[0].0 as u128) {
                self.fast2_heap_pop();
                self.fast2_heap_push((packed, chunk_idx, row_idx));
            }
        }
    }

    fn fast2_heap_push(&mut self, item: (i128, usize, usize)) {
        self.fast2_heap.push(item);
        let mut i = self.fast2_heap.len() - 1;
        while i > 0 {
            let p = (i - 1) / 2;
            if (self.fast2_heap[i].0 as u128) > (self.fast2_heap[p].0 as u128) { self.fast2_heap.swap(i, p); i = p; }
            else { break; }
        }
    }

    fn fast2_heap_pop(&mut self) {
        if self.fast2_heap.len() == 1 { self.fast2_heap.pop(); return; }
        let last = self.fast2_heap.pop().unwrap();
        self.fast2_heap[0] = last;
        let mut i = 0;
        loop {
            let n = self.fast2_heap.len();
            let mut largest = i;
            let l = 2*i+1; let r = 2*i+2;
            if l < n && (self.fast2_heap[l].0 as u128) > (self.fast2_heap[largest].0 as u128) { largest = l; }
            if r < n && (self.fast2_heap[r].0 as u128) > (self.fast2_heap[largest].0 as u128) { largest = r; }
            if largest == i { break; }
            self.fast2_heap.swap(i, largest); i = largest;
        }
    }

    fn fast2_finalize(&mut self) -> Option<DataChunk> {
        if self.fast2_heap.is_empty() { return None; }
        let need = self.k + self.offset;
        let mut sorted = std::mem::take(&mut self.fast2_heap);
        sorted.sort_by(|a, b| (a.0 as u128).cmp(&(b.0 as u128))); // smallest packed first = best first
        sorted.truncate(need);
        let start = self.offset.min(sorted.len());
        let end   = (self.offset + self.k).min(sorted.len());
        let winners = &sorted[start..end];
        if winners.is_empty() { return None; }

        let chunk = self.gather_typed(winners, |&(_, ci, ri)| (ci, ri));
        self.stats.rows_out += winners.len() as u64;
        Some(chunk)
    }

    // ── Slow path: Vec<Value> heap ────────────────────────────────────────────

    fn compare_rows(&self, a: &[Value], b: &[Value]) -> Ordering {
        for &(col, order) in &self.sort_keys {
            let av = a.get(col).unwrap_or(&Value::Null);
            let bv = b.get(col).unwrap_or(&Value::Null);
            let cmp = compare_values(av, bv);
            if cmp != Ordering::Equal {
                return match order {
                    SortOrder::Asc  => cmp,
                    SortOrder::Desc => cmp.reverse(),
                };
            }
        }
        Ordering::Equal
    }

    fn slow_heap_push(&mut self, row: Vec<Value>) {
        let need = self.k + self.offset;
        if self.slow_heap.len() < need {
            self.slow_heap.push(row);
            let mut i = self.slow_heap.len() - 1;
            while i > 0 {
                let p = (i-1)/2;
                if self.compare_rows(&self.slow_heap[i], &self.slow_heap[p]) == Ordering::Greater {
                    self.slow_heap.swap(i, p); i = p;
                } else { break; }
            }
        } else if !self.slow_heap.is_empty()
            && self.compare_rows(&row, &self.slow_heap[0]) == Ordering::Less
        {
            // Replace root
            self.slow_heap[0] = row;
            let mut i = 0;
            loop {
                let n = self.slow_heap.len();
                let mut largest = i;
                let l=2*i+1; let r=2*i+2;
                if l<n && self.compare_rows(&self.slow_heap[l],&self.slow_heap[largest])==Ordering::Greater { largest=l; }
                if r<n && self.compare_rows(&self.slow_heap[r],&self.slow_heap[largest])==Ordering::Greater { largest=r; }
                if largest==i { break; }
                self.slow_heap.swap(i,largest); i=largest;
            }
        }
    }

    fn slow_finalize(&mut self) -> Option<DataChunk> {
        if self.slow_heap.is_empty() { return None; }
        let mut sorted = std::mem::take(&mut self.slow_heap);
        sorted.sort_by(|a, b| self.compare_rows(a, b));
        let start = self.offset.min(sorted.len());
        let end   = (self.offset + self.k).min(sorted.len());
        let result_rows = &sorted[start..end];
        if result_rows.is_empty() { return None; }
        let ncols = self.schema.len();
        let mut col_vecs: Vec<Vec<Value>> = (0..ncols).map(|_| Vec::with_capacity(result_rows.len())).collect();
        for row in result_rows {
            for (ci, val) in row.iter().enumerate().take(ncols) {
                col_vecs[ci].push(val.clone());
            }
        }
        let columns: Vec<Vector> = col_vecs.into_iter().map(|v| Vector::from_values(&v)).collect();
        self.stats.rows_out += result_rows.len() as u64;
        Some(DataChunk::new(columns))
    }
}

impl PhysicalOperator for TopNOperator {
    fn execute(&mut self, input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError> {
        let chunk = match input { Some(c) => c, None => return Ok(None) };
        self.stats.rows_in += chunk.len() as u64;

        if self.use_fast {
            self.fast_execute(chunk);
        } else if self.use_fast2 {
            self.fast2_execute(chunk);
        } else {
            for row in chunk.iter_rows() { self.slow_heap_push(row); }
        }
        Ok(None)
    }

    fn finalize(&mut self) -> Result<Option<DataChunk>, ExecutionError> {
        if self.use_fast {
            Ok(self.fast_finalize())
        } else if self.use_fast2 {
            Ok(self.fast2_finalize())
        } else {
            Ok(self.slow_finalize())
        }
    }

    fn output_schema(&self) -> Vec<(String, DataType)> { self.schema.clone() }
    fn runtime_stats(&self) -> &RuntimeStats { &self.stats }
}

/// Map i64 → u64 preserving order, optionally inverting for DESC.
/// Flips the sign bit so two's-complement i64 maps to natural u64 ordering.
#[inline(always)]
fn sort_key(k: i64, asc: bool) -> u64 {
    let base = (k as u64) ^ (1u64 << 63);
    if asc { base } else { !base }
}

fn compare_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Int(x),   Value::Int(y))   => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Int(x),   Value::Float(y)) => (*x as f64).partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Float(x), Value::Int(y))   => x.partial_cmp(&(*y as f64)).unwrap_or(Ordering::Equal),
        (Value::String(x),Value::String(y))=> x.cmp(y),
        (Value::Null, Value::Null)         => Ordering::Equal,
        (Value::Null, _)                   => Ordering::Less,
        (_, Value::Null)                   => Ordering::Greater,
        _                                  => Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::operators::scan::InMemoryScanOperator;
    use crate::execution::pipeline::Pipeline;

    #[test]
    fn test_topn_basic() {
        let scan = InMemoryScanOperator::from_rows(
            (1..=10i64).map(|i| vec![Value::Int(i)]).collect(),
            vec![("v".into(), DataType::Int64)],
        );
        let topn = TopNOperator::new(vec![(0, SortOrder::Desc)], 3, 0, vec![("v".into(), DataType::Int64)]);
        let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(topn)]);
        let chunks = pipeline.execute().unwrap();
        let rows: Vec<Vec<Value>> = chunks.iter().flat_map(|c| c.iter_rows()).collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][0], Value::Int(10));
        assert_eq!(rows[1][0], Value::Int(9));
        assert_eq!(rows[2][0], Value::Int(8));
    }

    #[test]
    fn test_topn_asc_with_offset() {
        let scan = InMemoryScanOperator::from_rows(
            (1..=20i64).map(|i| vec![Value::Int(i)]).collect(),
            vec![("v".into(), DataType::Int64)],
        );
        let topn = TopNOperator::new(vec![(0, SortOrder::Asc)], 5, 3, vec![("v".into(), DataType::Int64)]);
        let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(topn)]);
        let chunks = pipeline.execute().unwrap();
        let rows: Vec<Vec<Value>> = chunks.iter().flat_map(|c| c.iter_rows()).collect();
        assert_eq!(rows.len(), 5);
        assert_eq!(rows[0][0], Value::Int(4));
        assert_eq!(rows[4][0], Value::Int(8));
    }

    #[test]
    fn test_topn_float() {
        let scan = InMemoryScanOperator::from_rows(
            vec![
                vec![Value::Float(3.14)],
                vec![Value::Float(1.0)],
                vec![Value::Float(99.9)],
                vec![Value::Float(2.71)],
                vec![Value::Float(0.5)],
            ],
            vec![("v".into(), DataType::Float64)],
        );
        let topn = TopNOperator::new(vec![(0, SortOrder::Desc)], 2, 0, vec![("v".into(), DataType::Float64)]);
        let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(topn)]);
        let chunks = pipeline.execute().unwrap();
        let rows: Vec<Vec<Value>> = chunks.iter().flat_map(|c| c.iter_rows()).collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], Value::Float(99.9));
        assert_eq!(rows[1][0], Value::Float(3.14));
    }
}
