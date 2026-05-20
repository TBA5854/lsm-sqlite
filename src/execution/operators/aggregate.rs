use crate::aqp::tdigest::TDigest;
use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, Vector};
use crate::storage::hll::HllSketch;
use crate::types::{DataType, Value};
use std::collections::HashMap;
use ahash::{AHashMap, AHashSet};

#[derive(Debug, Clone)]
pub enum AggregateExpr {
    Count,
    CountColumn(usize),
    Sum(usize),
    Avg(usize),
    Min(usize),
    Max(usize),
    /// APPROX_COUNT_DISTINCT(col) — uses HyperLogLog
    ApproxCountDistinct(usize),
    /// APPROX_PERCENTILE(col, quantile) — uses t-Digest
    ApproxPercentile(usize, f64),
    /// STDDEV(col) — sample standard deviation
    Stddev(usize),
    /// VARIANCE(col) — sample variance
    Variance(usize),
    /// STRING_AGG(col, sep) — concatenate strings with separator
    StringAgg(usize, String),
    /// COUNT(DISTINCT col) — exact distinct count
    CountDistinct(usize),
}

#[derive(Debug, Clone)]
enum AccumulatorState {
    Count(u64),
    Sum(f64),
    Avg { sum: f64, count: u64 },
    Min(Option<Value>),
    Max(Option<Value>),
    Hll(HllSketch),
    TDigest { digest: TDigest, quantile: f64 },
    /// Welford's online algorithm: (count, mean, M2)
    Welford { count: u64, mean: f64, m2: f64, is_stddev: bool },
    StringAgg { parts: Vec<String>, sep: String },
    CountDistinctAny(AHashSet<String>),
}

impl AccumulatorState {
    fn new(expr: &AggregateExpr) -> Self {
        match expr {
            AggregateExpr::Count | AggregateExpr::CountColumn(_) => AccumulatorState::Count(0),
            AggregateExpr::Sum(_) => AccumulatorState::Sum(0.0),
            AggregateExpr::Avg(_) => AccumulatorState::Avg { sum: 0.0, count: 0 },
            AggregateExpr::Min(_) => AccumulatorState::Min(None),
            AggregateExpr::Max(_) => AccumulatorState::Max(None),
            AggregateExpr::ApproxCountDistinct(_) => {
                AccumulatorState::Hll(HllSketch::default())
            }
            AggregateExpr::ApproxPercentile(_, q) => AccumulatorState::TDigest {
                digest: TDigest::new(100),
                quantile: *q,
            },
            AggregateExpr::Stddev(_) => AccumulatorState::Welford {
                count: 0, mean: 0.0, m2: 0.0, is_stddev: true,
            },
            AggregateExpr::Variance(_) => AccumulatorState::Welford {
                count: 0, mean: 0.0, m2: 0.0, is_stddev: false,
            },
            AggregateExpr::StringAgg(_, sep) => AccumulatorState::StringAgg {
                parts: vec![], sep: sep.clone(),
            },
            AggregateExpr::CountDistinct(_) => AccumulatorState::CountDistinctAny(AHashSet::new()),
        }
    }

    fn update(&mut self, value: &Value) {
        match self {
            AccumulatorState::Count(c) => *c += 1,
            AccumulatorState::Sum(s) => *s += value_to_f64(value),
            AccumulatorState::Avg { sum, count } => {
                *sum += value_to_f64(value);
                *count += 1;
            }
            AccumulatorState::Min(current) => {
                let replace = match current {
                    None => true,
                    Some(cur) => value_cmp(value, cur) == std::cmp::Ordering::Less,
                };
                if replace {
                    *current = Some(value.clone());
                }
            }
            AccumulatorState::Max(current) => {
                let replace = match current {
                    None => true,
                    Some(cur) => value_cmp(value, cur) == std::cmp::Ordering::Greater,
                };
                if replace {
                    *current = Some(value.clone());
                }
            }
            AccumulatorState::Hll(sketch) => {
                sketch.add_value(value);
            }
            AccumulatorState::TDigest { digest, .. } => {
                digest.add(value_to_f64(value));
            }
            AccumulatorState::Welford { count, mean, m2, .. } => {
                let x = value_to_f64(value);
                *count += 1;
                let delta = x - *mean;
                *mean += delta / *count as f64;
                let delta2 = x - *mean;
                *m2 += delta * delta2;
            }
            AccumulatorState::StringAgg { parts, .. } => {
                if let Value::String(s) = value {
                    parts.push(s.clone());
                }
            }
            AccumulatorState::CountDistinctAny(set) => {
                set.insert(format!("{:?}", value));
            }
        }
    }

    fn finalize(&self) -> Value {
        match self {
            AccumulatorState::Count(c) => Value::Int(*c as i64),
            AccumulatorState::Sum(s) => Value::Float(*s),
            AccumulatorState::Avg { sum, count } => {
                if *count == 0 {
                    Value::Float(0.0)
                } else {
                    Value::Float(*sum / *count as f64)
                }
            }
            AccumulatorState::Min(v) => v.clone().unwrap_or(Value::Int(0)),
            AccumulatorState::Max(v) => v.clone().unwrap_or(Value::Int(0)),
            AccumulatorState::Hll(sketch) => Value::Int(sketch.estimate() as i64),
            AccumulatorState::TDigest { digest, quantile } => {
                Value::Float(digest.quantile(*quantile).unwrap_or(0.0))
            }
            AccumulatorState::Welford { count, m2, is_stddev, .. } => {
                if *count < 2 {
                    Value::Float(0.0)
                } else {
                    let variance = m2 / (*count - 1) as f64;
                    Value::Float(if *is_stddev { variance.sqrt() } else { variance })
                }
            }
            AccumulatorState::StringAgg { parts, sep } => {
                Value::String(parts.join(sep.as_str()))
            }
            AccumulatorState::CountDistinctAny(set) => Value::Int(set.len() as i64),
        }
    }

    fn merge(&mut self, other: &AccumulatorState) {
        match (self, other) {
            (AccumulatorState::Count(a), AccumulatorState::Count(b)) => *a += b,
            (AccumulatorState::Sum(a), AccumulatorState::Sum(b)) => *a += b,
            (
                AccumulatorState::Avg { sum: s1, count: c1 },
                AccumulatorState::Avg { sum: s2, count: c2 },
            ) => {
                *s1 += s2;
                *c1 += c2;
            }
            (AccumulatorState::Min(a), AccumulatorState::Min(b)) => {
                if let Some(bv) = b {
                    let replace = match a {
                        None => true,
                        Some(av) => value_cmp(bv, av) == std::cmp::Ordering::Less,
                    };
                    if replace {
                        *a = Some(bv.clone());
                    }
                }
            }
            (AccumulatorState::Max(a), AccumulatorState::Max(b)) => {
                if let Some(bv) = b {
                    let replace = match a {
                        None => true,
                        Some(av) => value_cmp(bv, av) == std::cmp::Ordering::Greater,
                    };
                    if replace {
                        *a = Some(bv.clone());
                    }
                }
            }
            (AccumulatorState::Hll(a), AccumulatorState::Hll(b)) => a.merge(b),
            (
                AccumulatorState::TDigest { digest: d1, .. },
                AccumulatorState::TDigest { digest: d2, .. },
            ) => d1.merge(d2),
            (
                AccumulatorState::Welford { count: c1, mean: m1, m2: s1, .. },
                AccumulatorState::Welford { count: c2, mean: m2, m2: s2, .. },
            ) => {
                // Parallel Welford merge
                let n = *c1 + *c2;
                if n > 0 {
                    let delta = *m2 - *m1;
                    *s1 += s2 + delta * delta * (*c1 as f64 * *c2 as f64) / n as f64;
                    *m1 = (*m1 * *c1 as f64 + *m2 * *c2 as f64) / n as f64;
                    *c1 = n;
                }
            }
            (
                AccumulatorState::StringAgg { parts: p1, .. },
                AccumulatorState::StringAgg { parts: p2, .. },
            ) => p1.extend_from_slice(p2),
            (AccumulatorState::CountDistinctAny(a), AccumulatorState::CountDistinctAny(b)) => {
                a.extend(b.iter().cloned());
            }
            _ => {}
        }
    }
}

fn value_to_f64(v: &Value) -> f64 {
    match v {
        Value::Int(n) => *n as f64,
        Value::Float(f) => *f,
        _ => 0.0,
    }
}

fn value_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => {
            x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal)
        }
        (Value::Int(x), Value::Float(y)) => {
            (*x as f64).partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal)
        }
        (Value::Float(x), Value::Int(y)) => {
            x.partial_cmp(&(*y as f64)).unwrap_or(std::cmp::Ordering::Equal)
        }
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => std::cmp::Ordering::Equal,
    }
}

fn agg_expr_value(expr: &AggregateExpr, chunk: &DataChunk, row_idx: usize) -> Value {
    match expr {
        AggregateExpr::Count => Value::Int(1),
        AggregateExpr::CountColumn(col)
        | AggregateExpr::Sum(col)
        | AggregateExpr::Avg(col)
        | AggregateExpr::Min(col)
        | AggregateExpr::Max(col)
        | AggregateExpr::ApproxCountDistinct(col)
        | AggregateExpr::ApproxPercentile(col, _)
        | AggregateExpr::Stddev(col)
        | AggregateExpr::Variance(col)
        | AggregateExpr::StringAgg(col, _)
        | AggregateExpr::CountDistinct(col) => chunk.column(*col).get_value(row_idx),
    }
}

fn serialize_group_key(chunk: &DataChunk, row: usize, group_by: &[usize]) -> Vec<Value> {
    group_by
        .iter()
        .map(|&col| chunk.column(col).get_value(row))
        .collect()
}

pub struct HashAggregateOperator {
    group_by: Vec<usize>,
    aggregates: Vec<AggregateExpr>,
    output_names: Vec<String>,
    output_types: Vec<DataType>,
    groups: HashMap<Vec<Value>, Vec<AccumulatorState>>,
    /// Fast path: single-integer-column GROUP BY — AHashMap for fast integer hashing.
    i64_groups: Option<AHashMap<i64, Vec<f64>>>,
    /// Fast path: two-integer-column GROUP BY — AHashMap with packed i128 keys.
    i128_groups: Option<(AHashMap<i128, Vec<f64>>, usize)>, // (map, second_col_idx)
    no_group_accumulators: Option<Vec<AccumulatorState>>,
    stats: RuntimeStats,
}

impl HashAggregateOperator {
    pub fn new(
        group_by: Vec<usize>,
        aggregates: Vec<AggregateExpr>,
        output_names: Vec<String>,
        output_types: Vec<DataType>,
    ) -> Self {
        let no_group = if group_by.is_empty() {
            Some(aggregates.iter().map(|e| AccumulatorState::new(e)).collect())
        } else {
            None
        };
        Self {
            group_by,
            aggregates,
            output_names,
            output_types,
            groups: HashMap::new(),
            i64_groups: None,
            i128_groups: None,
            no_group_accumulators: no_group,
            stats: RuntimeStats::default(),
        }
    }

    /// Fast path for no-GROUP-BY aggregates: work directly on typed column slices.
    /// Fuses multiple aggregates on the same column into a single pass.
    /// Returns true if all aggregates were handled without per-row Value boxing.
    fn process_chunk_typed(&mut self, chunk: &DataChunk) -> bool {
        let accs = match self.no_group_accumulators.as_mut() {
            Some(a) => a,
            None => return false,
        };

        // Check all aggregates are supported types
        for expr in &self.aggregates {
            match expr {
                AggregateExpr::Count | AggregateExpr::CountColumn(_) |
                AggregateExpr::Sum(_) | AggregateExpr::Avg(_) |
                AggregateExpr::Min(_) | AggregateExpr::Max(_) => {}
                _ => return false,
            }
        }

        let len = chunk.len();

        // Group aggregates by source column to fuse passes.
        // Column index -> list of (accumulator_index, what_to_compute)
        // Special: Count has no column.
        for (i, expr) in self.aggregates.iter().enumerate() {
            match expr {
                AggregateExpr::Count => {
                    if let AccumulatorState::Count(c) = &mut accs[i] {
                        *c += len as u64;
                    }
                }
                AggregateExpr::CountColumn(col) => {
                    if let AccumulatorState::Count(c) = &mut accs[i] {
                        let vec = chunk.column(*col);
                        *c += (0..vec.len()).filter(|&j| !vec.is_null(j)).count() as u64;
                    }
                }
                _ => {} // handled in fused pass below
            }
        }

        // Collect column-based aggregates, grouped by column index
        struct ColAgg { acc_idx: usize, kind: u8 } // kind: 0=Sum, 1=Avg, 2=Min, 3=Max
        let mut col_groups: Vec<(usize, Vec<ColAgg>)> = Vec::new();

        for (i, expr) in self.aggregates.iter().enumerate() {
            let (col, kind) = match expr {
                AggregateExpr::Sum(c) => (*c, 0u8),
                AggregateExpr::Avg(c) => (*c, 1),
                AggregateExpr::Min(c) => (*c, 2),
                AggregateExpr::Max(c) => (*c, 3),
                _ => continue, // Count already handled
            };
            if let Some(entry) = col_groups.iter_mut().find(|(c, _)| *c == col) {
                entry.1.push(ColAgg { acc_idx: i, kind });
            } else {
                col_groups.push((col, vec![ColAgg { acc_idx: i, kind }]));
            }
        }

        // Single fused pass per column
        for (col, aggs) in &col_groups {
            let vec = chunk.column(*col);

            if let Some(slice) = vec.as_f64_slice() {
                // Determine what we need in one pass
                let need_sum = aggs.iter().any(|a| a.kind == 0 || a.kind == 1);
                let need_min = aggs.iter().any(|a| a.kind == 2);
                let need_max = aggs.iter().any(|a| a.kind == 3);

                let mut local_sum = 0.0f64;
                let mut local_min = f64::INFINITY;
                let mut local_max = f64::NEG_INFINITY;

                // Separate passes — each auto-vectorizes via SIMD
                if need_sum {
                    local_sum = slice.iter().sum::<f64>();
                }
                if need_min {
                    local_min = slice.iter().copied().fold(f64::INFINITY, f64::min);
                }
                if need_max {
                    local_max = slice.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                }

                for a in aggs {
                    match a.kind {
                        0 => { // Sum
                            if let AccumulatorState::Sum(s) = &mut accs[a.acc_idx] { *s += local_sum; }
                        }
                        1 => { // Avg
                            if let AccumulatorState::Avg { sum, count } = &mut accs[a.acc_idx] {
                                *sum += local_sum; *count += len as u64;
                            }
                        }
                        2 => { // Min
                            if local_min.is_finite() {
                                if let AccumulatorState::Min(cur) = &mut accs[a.acc_idx] {
                                    let replace = cur.as_ref().map_or(true, |c| local_min < value_to_f64(c));
                                    if replace { *cur = Some(Value::Float(local_min)); }
                                }
                            }
                        }
                        3 => { // Max
                            if local_max.is_finite() {
                                if let AccumulatorState::Max(cur) = &mut accs[a.acc_idx] {
                                    let replace = cur.as_ref().map_or(true, |c| local_max > value_to_f64(c));
                                    if replace { *cur = Some(Value::Float(local_max)); }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            } else if let Some(slice) = vec.as_i64_slice() {
                let need_sum = aggs.iter().any(|a| a.kind == 0 || a.kind == 1);
                let need_min = aggs.iter().any(|a| a.kind == 2);
                let need_max = aggs.iter().any(|a| a.kind == 3);

                let mut local_sum = 0.0f64;
                let mut local_min = i64::MAX;
                let mut local_max = i64::MIN;

                if need_sum {
                    local_sum = slice.iter().map(|&x| x as f64).sum::<f64>();
                }
                if need_min {
                    if let Some(&m) = slice.iter().min() { local_min = m; }
                }
                if need_max {
                    if let Some(&m) = slice.iter().max() { local_max = m; }
                }

                for a in aggs {
                    match a.kind {
                        0 => {
                            if let AccumulatorState::Sum(s) = &mut accs[a.acc_idx] { *s += local_sum; }
                        }
                        1 => {
                            if let AccumulatorState::Avg { sum, count } = &mut accs[a.acc_idx] {
                                *sum += local_sum; *count += len as u64;
                            }
                        }
                        2 => {
                            if local_min != i64::MAX {
                                if let AccumulatorState::Min(cur) = &mut accs[a.acc_idx] {
                                    let replace = cur.as_ref().map_or(true, |c| (local_min as f64) < value_to_f64(c));
                                    if replace { *cur = Some(Value::Int(local_min)); }
                                }
                            }
                        }
                        3 => {
                            if local_max != i64::MIN {
                                if let AccumulatorState::Max(cur) = &mut accs[a.acc_idx] {
                                    let replace = cur.as_ref().map_or(true, |c| (local_max as f64) > value_to_f64(c));
                                    if replace { *cur = Some(Value::Int(local_max)); }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            } else {
                return false;
            }
        }

        true
    }

    /// Fast path for single-integer-column GROUP BY.
    /// Uses HashMap<i64, Vec<f64>> — no Vec<Value> allocation per row.
    /// Returns true if the chunk was fully handled.
    fn try_process_group_i64(&mut self, chunk: &DataChunk) -> bool {
        if self.group_by.len() != 1 { return false; }

        // AVG, COUNT, SUM, MIN, MAX all supported — AVG uses 2 slots (sum + count)
        let all_numeric = self.aggregates.iter().all(|e| matches!(e,
            AggregateExpr::Count | AggregateExpr::CountColumn(_) |
            AggregateExpr::Sum(_) | AggregateExpr::Avg(_) |
            AggregateExpr::Min(_) | AggregateExpr::Max(_)
        ));
        if !all_numeric { return false; }

        let key_slice = match chunk.column(self.group_by[0]).as_i64_slice() {
            Some(s) => s,
            None => return false,
        };

        // Slot layout: AVG uses 2 slots (index i = sum, i+1 = count)
        let mut slot_offsets: Vec<usize> = Vec::with_capacity(self.aggregates.len());
        let mut total_slots = 0usize;
        for expr in &self.aggregates {
            slot_offsets.push(total_slots);
            total_slots += if matches!(expr, AggregateExpr::Avg(_)) { 2 } else { 1 };
        }
        let n_slots = total_slots;

        let agg_slices: Vec<Option<AggSlice>> = self.aggregates.iter().map(|expr| {
            let col = match expr {
                AggregateExpr::Count => return None,
                AggregateExpr::CountColumn(c) | AggregateExpr::Sum(c) |
                AggregateExpr::Avg(c) | AggregateExpr::Min(c) | AggregateExpr::Max(c) => *c,
                _ => return None,
            };
            let vec = chunk.column(col);
            if let Some(s) = vec.as_f64_slice() { Some(AggSlice::F64(s)) }
            else if let Some(s) = vec.as_i64_slice() { Some(AggSlice::I64(s)) }
            else { None }
        }).collect();

        let aggregates = &self.aggregates;
        let groups = self.i64_groups.get_or_insert_with(AHashMap::new);

        for (row_idx, &key) in key_slice.iter().enumerate() {
            let slots = groups.entry(key).or_insert_with(|| {
                let mut v = vec![0.0f64; n_slots];
                for (agg_idx, expr) in aggregates.iter().enumerate() {
                    let base = slot_offsets[agg_idx];
                    match expr {
                        AggregateExpr::Min(_) => v[base] = f64::MAX,
                        AggregateExpr::Max(_) => v[base] = f64::MIN,
                        _ => {}
                    }
                }
                v
            });
            for (agg_idx, (expr, agg_slice)) in aggregates.iter().zip(agg_slices.iter()).enumerate() {
                let base = slot_offsets[agg_idx];
                let row_val = match agg_slice {
                    Some(AggSlice::F64(s)) => s[row_idx],
                    Some(AggSlice::I64(s)) => s[row_idx] as f64,
                    None => 1.0,
                };
                match expr {
                    AggregateExpr::Count | AggregateExpr::CountColumn(_) => slots[base] += 1.0,
                    AggregateExpr::Sum(_)   => slots[base] += row_val,
                    AggregateExpr::Avg(_)   => { slots[base] += row_val; slots[base+1] += 1.0; }
                    AggregateExpr::Min(_)   => { if row_val < slots[base] { slots[base] = row_val; } }
                    AggregateExpr::Max(_)   => { if row_val > slots[base] { slots[base] = row_val; } }
                    _ => {}
                }
            }
        }
        true
    }

    /// Fast path: two-integer-column GROUP BY using packed i128 key (no Vec<Value> alloc).
    /// AVG uses 2 slots: [sum, count] stored consecutively (slot_offsets maps agg_idx → slot_idx).
    fn try_process_group_i128(&mut self, chunk: &DataChunk) -> bool {
        if self.group_by.len() != 2 { return false; }
        let all_numeric = self.aggregates.iter().all(|e| matches!(e,
            AggregateExpr::Count | AggregateExpr::CountColumn(_) |
            AggregateExpr::Sum(_) | AggregateExpr::Avg(_) |
            AggregateExpr::Min(_) | AggregateExpr::Max(_)
        ));
        if !all_numeric { return false; }

        let col0 = self.group_by[0];
        let col1 = self.group_by[1];

        let key0 = match chunk.column(col0).as_i64_slice() { Some(s) => s, None => return false };
        let key1 = match chunk.column(col1).as_i64_slice() { Some(s) => s, None => return false };

        // Compute slot layout: AVG uses 2 slots (sum at i, count at i+1), others use 1.
        // slot_offsets[agg_idx] = base slot index in the per-group Vec<f64>
        let mut slot_offsets: Vec<usize> = Vec::with_capacity(self.aggregates.len());
        let mut total_slots = 0usize;
        for expr in &self.aggregates {
            slot_offsets.push(total_slots);
            total_slots += if matches!(expr, AggregateExpr::Avg(_)) { 2 } else { 1 };
        }
        let n_slots = total_slots;

        // Pre-extract typed column slices
        let agg_slices: Vec<Option<(bool, &[f64], &[i64])>> = self.aggregates.iter().map(|expr| {
            let col = match expr {
                AggregateExpr::Count => return None,
                AggregateExpr::CountColumn(c)|AggregateExpr::Sum(c)|
                AggregateExpr::Avg(c)|AggregateExpr::Min(c)|AggregateExpr::Max(c) => *c,
                _ => return None,
            };
            let vec = chunk.column(col);
            if let Some(s) = vec.as_f64_slice() { return Some((true, s, &[][..])); }
            if let Some(s) = vec.as_i64_slice() { return Some((false, &[][..], s)); }
            None
        }).collect();

        let aggregates = &self.aggregates;
        let (map, _) = self.i128_groups.get_or_insert_with(|| (AHashMap::new(), col1));

        let n = chunk.len();
        for row_idx in 0..n {
            let packed: i128 = ((key0[row_idx] as i128) << 64) | ((key1[row_idx] as u64) as i128);
            let slots = map.entry(packed).or_insert_with(|| {
                let mut v = vec![0.0f64; n_slots];
                for (agg_idx, expr) in aggregates.iter().enumerate() {
                    let base = slot_offsets[agg_idx];
                    match expr {
                        AggregateExpr::Min(_) => v[base] = f64::MAX,
                        AggregateExpr::Max(_) => v[base] = f64::MIN,
                        _ => {}
                    }
                }
                v
            });
            for (agg_idx, (expr, agg_slice)) in aggregates.iter().zip(agg_slices.iter()).enumerate() {
                let base = slot_offsets[agg_idx];
                let row_val = match agg_slice {
                    Some((true,  f, _)) => f[row_idx],
                    Some((false, _, i)) => i[row_idx] as f64,
                    None => 1.0,
                };
                match expr {
                    AggregateExpr::Count|AggregateExpr::CountColumn(_) => slots[base] += 1.0,
                    AggregateExpr::Sum(_)   => slots[base] += row_val,
                    AggregateExpr::Avg(_)   => { slots[base] += row_val; slots[base+1] += 1.0; }
                    AggregateExpr::Min(_)   => { if row_val < slots[base] { slots[base] = row_val; } }
                    AggregateExpr::Max(_)   => { if row_val > slots[base] { slots[base] = row_val; } }
                    _ => {}
                }
            }
        }
        true
    }
}

/// Typed column slice reference used by try_process_group_i64
enum AggSlice<'a> {
    F64(&'a [f64]),
    I64(&'a [i64]),
}

impl PhysicalOperator for HashAggregateOperator {
    fn execute(&mut self, input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError> {
        let chunk = match input {
            Some(c) => c,
            None => return Ok(None),
        };

        self.stats.rows_in += chunk.len() as u64;

        // Fast path 1: no GROUP BY — typed slice aggregation (SIMD-friendly, no Value boxing)
        if self.group_by.is_empty() {
            if self.process_chunk_typed(&chunk) {
                return Ok(None);
            }
            // Fallback: row-by-row for complex aggregates (HLL, TDigest, etc.)
            let accs = self.no_group_accumulators.as_mut().unwrap();
            for row_idx in 0..chunk.len() {
                for (acc, expr) in accs.iter_mut().zip(self.aggregates.iter()) {
                    let val = agg_expr_value(expr, &chunk, row_idx);
                    acc.update(&val);
                }
            }
            return Ok(None);
        }

        // Fast path 2a: single-integer GROUP BY
        if self.try_process_group_i64(&chunk) {
            return Ok(None);
        }

        // Fast path 2b: two-integer GROUP BY — pack into i128 (no Vec<Value> alloc)
        if self.try_process_group_i128(&chunk) {
            return Ok(None);
        }

        // Fallback: general GROUP BY with Vec<Value> keys
        for row_idx in 0..chunk.len() {
            let key = serialize_group_key(&chunk, row_idx, &self.group_by);
            let aggregates = &self.aggregates;
            let accs = self.groups.entry(key).or_insert_with(|| {
                aggregates.iter().map(|e| AccumulatorState::new(e)).collect()
            });
            for (acc, expr) in accs.iter_mut().zip(aggregates.iter()) {
                let val = agg_expr_value(expr, &chunk, row_idx);
                acc.update(&val);
            }
        }

        Ok(None)
    }

    fn finalize(&mut self) -> Result<Option<DataChunk>, ExecutionError> {
        if self.group_by.is_empty() {
            if let Some(accs) = self.no_group_accumulators.take() {
                let values: Vec<Value> = accs.iter().map(|a| a.finalize()).collect();
                let mut columns = Vec::with_capacity(values.len());
                for val in &values {
                    columns.push(Vector::from_values(&[val.clone()]));
                }
                self.stats.rows_out += 1;
                return Ok(Some(DataChunk::new(columns)));
            }
            return Ok(None);
        }

        // Emit from the i64 fast-path groups if used
        if let Some(i64_groups) = self.i64_groups.take() {
            if i64_groups.is_empty() { return Ok(None); }
            // Rebuild slot offsets (same as try_process_group_i64)
            let mut slot_offsets: Vec<usize> = Vec::with_capacity(self.aggregates.len());
            let mut off = 0usize;
            for expr in &self.aggregates {
                slot_offsets.push(off);
                off += if matches!(expr, AggregateExpr::Avg(_)) { 2 } else { 1 };
            }
            let num_rows = i64_groups.len();
            let total_cols = 1 + self.aggregates.len();
            let mut col_values: Vec<Vec<Value>> = (0..total_cols).map(|_| Vec::with_capacity(num_rows)).collect();

            for (key, slots) in &i64_groups {
                col_values[0].push(Value::Int(*key));
                for (agg_idx, expr) in self.aggregates.iter().enumerate() {
                    let base = slot_offsets[agg_idx];
                    let val = match expr {
                        AggregateExpr::Count | AggregateExpr::CountColumn(_) => Value::Int(slots[base] as i64),
                        AggregateExpr::Avg(_) => {
                            let count = slots[base + 1];
                            Value::Float(if count > 0.0 { slots[base] / count } else { 0.0 })
                        }
                        AggregateExpr::Min(_) | AggregateExpr::Max(_) => {
                            let f = slots[base];
                            if f == f.trunc() && f.abs() < i64::MAX as f64 { Value::Int(f as i64) } else { Value::Float(f) }
                        }
                        _ => Value::Float(slots[base]),
                    };
                    col_values[1 + agg_idx].push(val);
                }
            }

            let columns: Vec<Vector> = col_values.into_iter().map(|vals| Vector::from_values(&vals)).collect();
            self.stats.rows_out += num_rows as u64;
            return Ok(Some(DataChunk::new(columns)));
        }

        // Emit from the i128 two-column fast path if used
        if let Some((i128_groups, _)) = self.i128_groups.take() {
            if i128_groups.is_empty() { return Ok(None); }
            let num_rows = i128_groups.len();
            // Rebuild slot_offsets (same logic as try_process_group_i128)
            let mut slot_offsets: Vec<usize> = Vec::with_capacity(self.aggregates.len());
            let mut total_slots = 0usize;
            for expr in &self.aggregates {
                slot_offsets.push(total_slots);
                total_slots += if matches!(expr, AggregateExpr::Avg(_)) { 2 } else { 1 };
            }
            let total_cols = 2 + self.aggregates.len();
            let mut col_values: Vec<Vec<Value>> = (0..total_cols).map(|_| Vec::with_capacity(num_rows)).collect();

            let mut rows: Vec<(i64, i64, Vec<f64>)> = i128_groups.into_iter().map(|(packed, slots)| {
                let k0 = (packed >> 64) as i64;
                let k1 = (packed & 0xFFFF_FFFF_FFFF_FFFFi128) as i64;
                (k0, k1, slots)
            }).collect();
            rows.sort_unstable_by_key(|(k0, k1, _)| (*k0, *k1));

            for (k0, k1, slots) in &rows {
                col_values[0].push(Value::Int(*k0));
                col_values[1].push(Value::Int(*k1));
                for (agg_idx, expr) in self.aggregates.iter().enumerate() {
                    let base = slot_offsets[agg_idx];
                    let val = match expr {
                        AggregateExpr::Count|AggregateExpr::CountColumn(_) => Value::Int(slots[base] as i64),
                        AggregateExpr::Avg(_) => {
                            let count = slots[base + 1];
                            Value::Float(if count > 0.0 { slots[base] / count } else { 0.0 })
                        }
                        AggregateExpr::Min(_)|AggregateExpr::Max(_) => {
                            let f = slots[base];
                            if f == f.trunc() && f.abs() < i64::MAX as f64 { Value::Int(f as i64) } else { Value::Float(f) }
                        }
                        _ => Value::Float(slots[base]),
                    };
                    col_values[2 + agg_idx].push(val);
                }
            }
            let columns: Vec<Vector> = col_values.into_iter().map(|v| Vector::from_values(&v)).collect();
            self.stats.rows_out += num_rows as u64;
            return Ok(Some(DataChunk::new(columns)));
        }

        if self.groups.is_empty() {
            return Ok(None);
        }

        let groups: Vec<(Vec<Value>, Vec<AccumulatorState>)> = self.groups.drain().collect();
        let num_rows = groups.len();
        let num_group_cols = self.group_by.len();
        let num_agg_cols = self.aggregates.len();
        let total_cols = num_group_cols + num_agg_cols;

        let mut col_values: Vec<Vec<Value>> = (0..total_cols)
            .map(|_| Vec::with_capacity(num_rows))
            .collect();

        for (key, accs) in &groups {
            for (i, val) in key.iter().enumerate() {
                col_values[i].push(val.clone());
            }
            for (i, acc) in accs.iter().enumerate() {
                col_values[num_group_cols + i].push(acc.finalize());
            }
        }

        let columns: Vec<Vector> = col_values
            .into_iter()
            .map(|vals| Vector::from_values(&vals))
            .collect();

        self.stats.rows_out += num_rows as u64;
        Ok(Some(DataChunk::new(columns)))
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        self.output_names
            .iter()
            .zip(self.output_types.iter())
            .map(|(n, t)| (n.clone(), *t))
            .collect()
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_chunk() -> DataChunk {
        DataChunk::new(vec![
            Vector::new_varchar(vec![
                "a".into(),
                "b".into(),
                "a".into(),
                "b".into(),
                "a".into(),
            ]),
            Vector::new_i64(vec![10, 20, 30, 40, 50]),
            Vector::new_f64(vec![1.5, 2.5, 3.5, 4.5, 5.5]),
        ])
    }

    #[test]
    fn test_aggregate_no_group() {
        let mut agg = HashAggregateOperator::new(
            vec![],
            vec![
                AggregateExpr::Count,
                AggregateExpr::Sum(1),
                AggregateExpr::Avg(2),
                AggregateExpr::Min(1),
                AggregateExpr::Max(1),
            ],
            vec![
                "cnt".into(),
                "sum_i".into(),
                "avg_f".into(),
                "min_i".into(),
                "max_i".into(),
            ],
            vec![
                DataType::Int64,
                DataType::Float64,
                DataType::Float64,
                DataType::Int64,
                DataType::Int64,
            ],
        );

        agg.execute(Some(test_chunk())).unwrap();
        let result = agg.finalize().unwrap().unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result.get_row(0)[0], Value::Int(5));
        assert_eq!(result.get_row(0)[1], Value::Float(150.0));
        assert!((value_to_f64(&result.get_row(0)[2]) - 3.5).abs() < 1e-10);
        assert_eq!(result.get_row(0)[3], Value::Int(10));
        assert_eq!(result.get_row(0)[4], Value::Int(50));
    }

    #[test]
    fn test_aggregate_group_by() {
        let mut agg = HashAggregateOperator::new(
            vec![0],
            vec![AggregateExpr::Count, AggregateExpr::Sum(1)],
            vec!["group".into(), "cnt".into(), "sum".into()],
            vec![DataType::Varchar, DataType::Int64, DataType::Float64],
        );

        agg.execute(Some(test_chunk())).unwrap();
        let result = agg.finalize().unwrap().unwrap();
        assert_eq!(result.len(), 2);

        let mut rows: Vec<Vec<Value>> = result.iter_rows().collect();
        rows.sort_by(|a, b| {
            if let (Value::String(x), Value::String(y)) = (&a[0], &b[0]) {
                x.cmp(y)
            } else {
                std::cmp::Ordering::Equal
            }
        });

        assert_eq!(rows[0][0], Value::String("a".into()));
        assert_eq!(rows[0][1], Value::Int(3));
        assert_eq!(rows[0][2], Value::Float(90.0));

        assert_eq!(rows[1][0], Value::String("b".into()));
        assert_eq!(rows[1][1], Value::Int(2));
        assert_eq!(rows[1][2], Value::Float(60.0));
    }

    #[test]
    fn test_aggregate_multiple_chunks() {
        let mut agg = HashAggregateOperator::new(
            vec![],
            vec![AggregateExpr::Count, AggregateExpr::Sum(0)],
            vec!["cnt".into(), "total".into()],
            vec![DataType::Int64, DataType::Float64],
        );

        let c1 = DataChunk::new(vec![Vector::new_i64(vec![1, 2, 3])]);
        let c2 = DataChunk::new(vec![Vector::new_i64(vec![4, 5])]);

        assert!(agg.execute(Some(c1)).unwrap().is_none());
        assert!(agg.execute(Some(c2)).unwrap().is_none());

        let result = agg.finalize().unwrap().unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result.get_row(0)[0], Value::Int(5));
        assert_eq!(result.get_row(0)[1], Value::Float(15.0));
    }

    #[test]
    fn test_aggregate_min_max_strings() {
        let mut agg = HashAggregateOperator::new(
            vec![],
            vec![AggregateExpr::Min(0), AggregateExpr::Max(0)],
            vec!["min_s".into(), "max_s".into()],
            vec![DataType::Varchar, DataType::Varchar],
        );

        let chunk = DataChunk::new(vec![Vector::new_varchar(vec![
            "banana".into(),
            "apple".into(),
            "cherry".into(),
        ])]);
        agg.execute(Some(chunk)).unwrap();
        let result = agg.finalize().unwrap().unwrap();
        assert_eq!(result.get_row(0)[0], Value::String("apple".into()));
        assert_eq!(result.get_row(0)[1], Value::String("cherry".into()));
    }

    #[test]
    fn test_approx_count_distinct() {
        let mut agg = HashAggregateOperator::new(
            vec![],
            vec![AggregateExpr::ApproxCountDistinct(0)],
            vec!["approx_distinct".into()],
            vec![DataType::Int64],
        );

        // 100 unique values
        let vals: Vec<i64> = (0..100).collect();
        let chunk = DataChunk::new(vec![Vector::new_i64(vals)]);
        agg.execute(Some(chunk)).unwrap();
        let result = agg.finalize().unwrap().unwrap();
        if let Value::Int(n) = result.get_row(0)[0] {
            assert!(n >= 80 && n <= 120, "HLL estimate out of range: {}", n);
        } else {
            panic!("expected Int");
        }
    }

    #[test]
    fn test_approx_percentile() {
        let mut agg = HashAggregateOperator::new(
            vec![],
            vec![AggregateExpr::ApproxPercentile(0, 0.5)],
            vec!["p50".into()],
            vec![DataType::Float64],
        );

        // Values 1..=100, median ≈ 50
        let vals: Vec<i64> = (1..=100).collect();
        let chunk = DataChunk::new(vec![Vector::new_i64(vals)]);
        agg.execute(Some(chunk)).unwrap();
        let result = agg.finalize().unwrap().unwrap();
        if let Value::Float(f) = result.get_row(0)[0] {
            assert!(f >= 40.0 && f <= 60.0, "p50 out of range: {}", f);
        } else {
            panic!("expected Float");
        }
    }
}
