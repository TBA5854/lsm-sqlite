use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::DataChunk;
#[cfg(test)]
use crate::execution::vector::Vector;
use crate::types::{DataType, Value};

#[derive(Debug, Clone, Copy)]
pub enum SortOrder {
    Asc,
    Desc,
}

pub struct SortOperator {
    sort_keys: Vec<(usize, SortOrder)>,
    output_schema_cols: Vec<(String, DataType)>,
    collected_rows: Vec<Vec<Value>>,
    emitted: bool,
    stats: RuntimeStats,
}

impl SortOperator {
    pub fn new(
        sort_keys: Vec<(usize, SortOrder)>,
        output_schema_cols: Vec<(String, DataType)>,
    ) -> Self {
        Self {
            sort_keys,
            output_schema_cols,
            collected_rows: Vec::new(),
            emitted: false,
            stats: RuntimeStats::default(),
        }
    }
}

impl PhysicalOperator for SortOperator {
    fn execute(
        &mut self,
        input: Option<DataChunk>,
    ) -> Result<Option<DataChunk>, ExecutionError> {
        let chunk = match input {
            Some(c) => c,
            None => return Ok(None),
        };

        self.stats.rows_in += chunk.len() as u64;

        for row in chunk.iter_rows() {
            self.collected_rows.push(row);
        }

        Ok(None)
    }

    fn finalize(&mut self) -> Result<Option<DataChunk>, ExecutionError> {
        if self.emitted || self.collected_rows.is_empty() {
            return Ok(None);
        }

        let sort_keys = self.sort_keys.clone();
        self.collected_rows.sort_by(|a, b| {
            for &(col, order) in &sort_keys {
                let cmp = compare_values(&a[col], &b[col]);
                let cmp = match order {
                    SortOrder::Asc => cmp,
                    SortOrder::Desc => cmp.reverse(),
                };
                if cmp != std::cmp::Ordering::Equal {
                    return cmp;
                }
            }
            std::cmp::Ordering::Equal
        });

        let num_cols = if self.collected_rows.is_empty() {
            0
        } else {
            self.collected_rows[0].len()
        };

        let chunk = DataChunk::from_rows(&self.collected_rows, num_cols);
        self.stats.rows_out += chunk.len() as u64;
        self.emitted = true;
        Ok(Some(chunk))
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        self.output_schema_cols.clone()
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sort_asc() {
        let schema = vec![
            ("id".into(), DataType::Int64),
            ("name".into(), DataType::Varchar),
        ];
        let mut sort = SortOperator::new(vec![(0, SortOrder::Asc)], schema);

        let chunk = DataChunk::new(vec![
            Vector::new_i64(vec![30, 10, 20]),
            Vector::new_varchar(vec!["c".into(), "a".into(), "b".into()]),
        ]);

        assert!(sort.execute(Some(chunk)).unwrap().is_none());
        let result = sort.finalize().unwrap().unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(result.get_row(0), vec![Value::Int(10), Value::String("a".into())]);
        assert_eq!(result.get_row(1), vec![Value::Int(20), Value::String("b".into())]);
        assert_eq!(result.get_row(2), vec![Value::Int(30), Value::String("c".into())]);
    }

    #[test]
    fn test_sort_desc() {
        let schema = vec![("val".into(), DataType::Float64)];
        let mut sort = SortOperator::new(vec![(0, SortOrder::Desc)], schema);

        let chunk = DataChunk::new(vec![
            Vector::new_f64(vec![1.0, 3.0, 2.0]),
        ]);

        sort.execute(Some(chunk)).unwrap();
        let result = sort.finalize().unwrap().unwrap();

        assert_eq!(result.get_row(0)[0], Value::Float(3.0));
        assert_eq!(result.get_row(1)[0], Value::Float(2.0));
        assert_eq!(result.get_row(2)[0], Value::Float(1.0));
    }

    #[test]
    fn test_sort_multi_key() {
        let schema = vec![
            ("group".into(), DataType::Varchar),
            ("val".into(), DataType::Int64),
        ];
        let mut sort = SortOperator::new(
            vec![(0, SortOrder::Asc), (1, SortOrder::Desc)],
            schema,
        );

        let chunk = DataChunk::new(vec![
            Vector::new_varchar(vec!["b".into(), "a".into(), "a".into(), "b".into()]),
            Vector::new_i64(vec![1, 10, 20, 2]),
        ]);

        sort.execute(Some(chunk)).unwrap();
        let result = sort.finalize().unwrap().unwrap();

        assert_eq!(result.get_row(0), vec![Value::String("a".into()), Value::Int(20)]);
        assert_eq!(result.get_row(1), vec![Value::String("a".into()), Value::Int(10)]);
        assert_eq!(result.get_row(2), vec![Value::String("b".into()), Value::Int(2)]);
        assert_eq!(result.get_row(3), vec![Value::String("b".into()), Value::Int(1)]);
    }

    #[test]
    fn test_sort_multiple_chunks() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut sort = SortOperator::new(vec![(0, SortOrder::Asc)], schema);

        sort.execute(Some(DataChunk::new(vec![Vector::new_i64(vec![30, 10])]))).unwrap();
        sort.execute(Some(DataChunk::new(vec![Vector::new_i64(vec![20, 5])]))).unwrap();

        let result = sort.finalize().unwrap().unwrap();
        assert_eq!(result.len(), 4);
        assert_eq!(result.column(0).as_i64_slice().unwrap(), &[5, 10, 20, 30]);
    }

    #[test]
    fn test_sort_empty() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut sort = SortOperator::new(vec![(0, SortOrder::Asc)], schema);
        assert!(sort.finalize().unwrap().is_none());
    }
}
