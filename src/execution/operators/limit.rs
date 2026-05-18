use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, SelectionVector};
use crate::types::DataType;

pub struct LimitOperator {
    limit: u64,
    offset: u64,
    schema: Vec<(String, DataType)>,
    rows_seen: u64,
    rows_emitted: u64,
    stats: RuntimeStats,
}

impl LimitOperator {
    pub fn new(limit: u64, offset: u64, schema: Vec<(String, DataType)>) -> Self {
        Self {
            limit,
            offset,
            schema,
            rows_seen: 0,
            rows_emitted: 0,
            stats: RuntimeStats::default(),
        }
    }
}

impl PhysicalOperator for LimitOperator {
    fn execute(
        &mut self,
        input: Option<DataChunk>,
    ) -> Result<Option<DataChunk>, ExecutionError> {
        let mut chunk = match input {
            Some(c) => c,
            None => return Ok(None),
        };

        if self.rows_emitted >= self.limit {
            return Ok(Some(DataChunk::new(vec![])));
        }

        self.stats.rows_in += chunk.len() as u64;
        chunk.compact();

        let chunk_len = chunk.len();
        let mut indices = Vec::new();

        for i in 0..chunk_len {
            if self.rows_emitted >= self.limit {
                break;
            }
            if self.rows_seen < self.offset {
                self.rows_seen += 1;
                continue;
            }
            self.rows_seen += 1;
            self.rows_emitted += 1;
            indices.push(i as u32);
        }

        if indices.is_empty() {
            return Ok(Some(DataChunk::new(vec![])));
        }

        chunk.set_selection(SelectionVector::from_indices(indices));
        chunk.compact();
        self.stats.rows_out += chunk.len() as u64;
        Ok(Some(chunk))
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        self.schema.clone()
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::vector::Vector;
    use crate::types::Value;

    #[test]
    fn test_limit_basic() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut limit = LimitOperator::new(3, 0, schema);

        let chunk = DataChunk::new(vec![Vector::new_i64(vec![1, 2, 3, 4, 5])]);
        let result = limit.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result.column(0).as_i64_slice().unwrap(), &[1, 2, 3]);
    }

    #[test]
    fn test_limit_with_offset() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut limit = LimitOperator::new(2, 2, schema);

        let chunk = DataChunk::new(vec![Vector::new_i64(vec![10, 20, 30, 40, 50])]);
        let result = limit.execute(Some(chunk)).unwrap().unwrap();
        assert_eq!(result.len(), 2);
        assert_eq!(result.column(0).as_i64_slice().unwrap(), &[30, 40]);
    }

    #[test]
    fn test_limit_across_chunks() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut limit = LimitOperator::new(3, 0, schema);

        let c1 = DataChunk::new(vec![Vector::new_i64(vec![1, 2])]);
        let r1 = limit.execute(Some(c1)).unwrap().unwrap();
        assert_eq!(r1.len(), 2);

        let c2 = DataChunk::new(vec![Vector::new_i64(vec![3, 4, 5])]);
        let r2 = limit.execute(Some(c2)).unwrap().unwrap();
        assert_eq!(r2.len(), 1);
        assert_eq!(r2.column(0).as_i64_slice().unwrap(), &[3]);

        let c3 = DataChunk::new(vec![Vector::new_i64(vec![6, 7])]);
        let r3 = limit.execute(Some(c3)).unwrap().unwrap();
        assert_eq!(r3.len(), 0);
    }

    #[test]
    fn test_limit_offset_across_chunks() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut limit = LimitOperator::new(2, 3, schema);

        let c1 = DataChunk::new(vec![Vector::new_i64(vec![1, 2])]);
        let r1 = limit.execute(Some(c1)).unwrap().unwrap();
        assert_eq!(r1.len(), 0); // all skipped by offset

        let c2 = DataChunk::new(vec![Vector::new_i64(vec![3, 4, 5])]);
        let r2 = limit.execute(Some(c2)).unwrap().unwrap();
        assert_eq!(r2.len(), 2);
        assert_eq!(r2.column(0).as_i64_slice().unwrap(), &[4, 5]);
    }

    #[test]
    fn test_limit_none_input() {
        let schema = vec![("id".into(), DataType::Int64)];
        let mut limit = LimitOperator::new(10, 0, schema);
        assert!(limit.execute(None).unwrap().is_none());
    }
}
