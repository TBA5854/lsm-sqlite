use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, SelectionVector, VectorData};
use crate::types::{DataType, Value};

#[derive(Debug, Clone)]
pub enum Predicate {
    Eq(usize, Value),
    Neq(usize, Value),
    Lt(usize, Value),
    Le(usize, Value),
    Gt(usize, Value),
    Ge(usize, Value),
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
}

pub struct FilterOperator {
    predicate: Predicate,
    schema: Vec<(String, DataType)>,
    stats: RuntimeStats,
}

impl FilterOperator {
    pub fn new(predicate: Predicate, schema: Vec<(String, DataType)>) -> Self {
        Self {
            predicate,
            schema,
            stats: RuntimeStats::default(),
        }
    }
}

impl PhysicalOperator for FilterOperator {
    fn execute(
        &mut self,
        input: Option<DataChunk>,
    ) -> Result<Option<DataChunk>, ExecutionError> {
        let mut chunk = match input {
            Some(c) => c,
            None => return Ok(None),
        };

        self.stats.rows_in += chunk.physical_len() as u64;

        let sel = evaluate_predicate(&self.predicate, &chunk)?;

        if sel.is_empty() {
            self.stats.rows_out += 0;
            return Ok(Some(DataChunk::new(
                chunk.columns.iter().map(|c| {
                    match c.data_type() {
                        DataType::Int64 => crate::execution::vector::Vector::new_i64(vec![]),
                        DataType::Float64 => crate::execution::vector::Vector::new_f64(vec![]),
                        DataType::Varchar => crate::execution::vector::Vector::new_varchar(vec![]),
                        _ => crate::execution::vector::Vector::new_i64(vec![]),
                    }
                }).collect(),
            )));
        }

        let final_sel = if let Some(ref existing) = chunk.selection {
            existing.intersect(&sel)
        } else {
            sel
        };

        self.stats.rows_out += final_sel.len() as u64;
        chunk.set_selection(final_sel);
        chunk.compact();
        Ok(Some(chunk))
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        self.schema.clone()
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

fn evaluate_predicate(
    pred: &Predicate,
    chunk: &DataChunk,
) -> Result<SelectionVector, ExecutionError> {
    match pred {
        Predicate::Eq(col, val) => eval_comparison(chunk, *col, val, |cmp| cmp == std::cmp::Ordering::Equal),
        Predicate::Neq(col, val) => eval_comparison(chunk, *col, val, |cmp| cmp != std::cmp::Ordering::Equal),
        Predicate::Lt(col, val) => eval_comparison(chunk, *col, val, |cmp| cmp == std::cmp::Ordering::Less),
        Predicate::Le(col, val) => eval_comparison(chunk, *col, val, |cmp| cmp != std::cmp::Ordering::Greater),
        Predicate::Gt(col, val) => eval_comparison(chunk, *col, val, |cmp| cmp == std::cmp::Ordering::Greater),
        Predicate::Ge(col, val) => eval_comparison(chunk, *col, val, |cmp| cmp != std::cmp::Ordering::Less),
        Predicate::And(left, right) => {
            let l = evaluate_predicate(left, chunk)?;
            let r = evaluate_predicate(right, chunk)?;
            Ok(l.intersect(&r))
        }
        Predicate::Or(left, right) => {
            let l = evaluate_predicate(left, chunk)?;
            let r = evaluate_predicate(right, chunk)?;
            // Union: merge sorted indices
            let mut result = Vec::new();
            let (mut i, mut j) = (0, 0);
            while i < l.indices.len() && j < r.indices.len() {
                match l.indices[i].cmp(&r.indices[j]) {
                    std::cmp::Ordering::Equal => {
                        result.push(l.indices[i]);
                        i += 1;
                        j += 1;
                    }
                    std::cmp::Ordering::Less => {
                        result.push(l.indices[i]);
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        result.push(r.indices[j]);
                        j += 1;
                    }
                }
            }
            result.extend_from_slice(&l.indices[i..]);
            result.extend_from_slice(&r.indices[j..]);
            Ok(SelectionVector::from_indices(result))
        }
        Predicate::Not(inner) => {
            let inner_sel = evaluate_predicate(inner, chunk)?;
            let n = chunk.physical_len();
            let mut excluded = [false; 2048];
            for &idx in &inner_sel.indices {
                excluded[idx as usize] = true;
            }
            let inverted: Vec<u32> = (0..n as u32).filter(|&i| !excluded[i as usize]).collect();
            Ok(SelectionVector::from_indices(inverted))
        }
    }
}

fn eval_comparison(
    chunk: &DataChunk,
    col_idx: usize,
    target: &Value,
    cmp_fn: impl Fn(std::cmp::Ordering) -> bool,
) -> Result<SelectionVector, ExecutionError> {
    if col_idx >= chunk.num_columns() {
        return Err(ExecutionError::ColumnOutOfBounds {
            index: col_idx,
            count: chunk.num_columns(),
        });
    }

    let vec = chunk.column(col_idx);
    let n = vec.len();
    let mut indices = Vec::with_capacity(n / 4);

    match (&vec.data, target) {
        (VectorData::Int64(data), Value::Int(tv)) => {
            for i in 0..n {
                if !vec.is_null(i) && cmp_fn(data[i].cmp(tv)) {
                    indices.push(i as u32);
                }
            }
        }
        (VectorData::Float64(data), Value::Float(tv)) => {
            for i in 0..n {
                if !vec.is_null(i) {
                    if let Some(ord) = data[i].partial_cmp(tv) {
                        if cmp_fn(ord) {
                            indices.push(i as u32);
                        }
                    }
                }
            }
        }
        (VectorData::Float64(data), Value::Int(tv)) => {
            let tv_f = *tv as f64;
            for i in 0..n {
                if !vec.is_null(i) {
                    if let Some(ord) = data[i].partial_cmp(&tv_f) {
                        if cmp_fn(ord) {
                            indices.push(i as u32);
                        }
                    }
                }
            }
        }
        (VectorData::Int64(data), Value::Float(tv)) => {
            for i in 0..n {
                if !vec.is_null(i) {
                    let v_f = data[i] as f64;
                    if let Some(ord) = v_f.partial_cmp(tv) {
                        if cmp_fn(ord) {
                            indices.push(i as u32);
                        }
                    }
                }
            }
        }
        (VectorData::Varchar(data), Value::String(tv)) => {
            for i in 0..n {
                if !vec.is_null(i) && cmp_fn(data[i].cmp(tv)) {
                    indices.push(i as u32);
                }
            }
        }
        (VectorData::PackedInt { data, bit_width, base, count }, Value::Int(tv)) => {
            use crate::storage::columnar::encoding::bitpack::unpack_value;
            let bw = *bit_width; let b = *base; let c = *count as usize;
            for i in 0..n.min(c) {
                if !vec.is_null(i) {
                    let v = unpack_value(data, i as u64, bw) as i64 + b;
                    if cmp_fn(v.cmp(tv)) { indices.push(i as u32); }
                }
            }
        }
        _ => {
            return Err(ExecutionError::TypeMismatch(format!(
                "cannot compare {:?} with {:?}",
                vec.data_type(),
                target.data_type()
            )));
        }
    }

    Ok(SelectionVector::from_indices(indices))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::vector::Vector;

    fn test_chunk() -> (DataChunk, Vec<(String, DataType)>) {
        let chunk = DataChunk::new(vec![
            Vector::new_i64(vec![10, 20, 30, 40, 50]),
            Vector::new_varchar(vec![
                "a".into(), "b".into(), "c".into(), "d".into(), "e".into(),
            ]),
        ]);
        let schema = vec![
            ("id".into(), DataType::Int64),
            ("name".into(), DataType::Varchar),
        ];
        (chunk, schema)
    }

    #[test]
    fn test_filter_eq() {
        let (chunk, schema) = test_chunk();
        let mut filter = FilterOperator::new(Predicate::Eq(0, Value::Int(30)), schema);
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result.get_row(0)[0], Value::Int(30));
    }

    #[test]
    fn test_filter_gt() {
        let (chunk, schema) = test_chunk();
        let mut filter = FilterOperator::new(Predicate::Gt(0, Value::Int(30)), schema);
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_filter_and() {
        let (chunk, schema) = test_chunk();
        let pred = Predicate::And(
            Box::new(Predicate::Ge(0, Value::Int(20))),
            Box::new(Predicate::Le(0, Value::Int(40))),
        );
        let mut filter = FilterOperator::new(pred, schema);
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 3); // 20, 30, 40
    }

    #[test]
    fn test_filter_or() {
        let (chunk, schema) = test_chunk();
        let pred = Predicate::Or(
            Box::new(Predicate::Eq(0, Value::Int(10))),
            Box::new(Predicate::Eq(0, Value::Int(50))),
        );
        let mut filter = FilterOperator::new(pred, schema);
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_filter_string_eq() {
        let (chunk, schema) = test_chunk();
        let mut filter = FilterOperator::new(
            Predicate::Eq(1, Value::String("c".into())),
            schema,
        );
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result.get_row(0)[0], Value::Int(30));
    }

    #[test]
    fn test_filter_not() {
        let (chunk, schema) = test_chunk();
        let pred = Predicate::Not(Box::new(Predicate::Eq(0, Value::Int(30))));
        let mut filter = FilterOperator::new(pred, schema);
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 4);
    }

    #[test]
    fn test_filter_no_match() {
        let (chunk, schema) = test_chunk();
        let mut filter = FilterOperator::new(Predicate::Eq(0, Value::Int(999)), schema);
        let result = filter.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 0);
    }
}
