use crate::execution::vector::DataChunk;
use crate::types::DataType;

#[derive(Debug, Clone, Default)]
pub struct RuntimeStats {
    pub rows_in: u64,
    pub rows_out: u64,
    pub bytes_processed: u64,
    pub elapsed_ns: u64,
}

pub trait PhysicalOperator: Send {
    fn execute(&mut self, input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError>;
    fn finalize(&mut self) -> Result<Option<DataChunk>, ExecutionError> {
        Ok(None)
    }
    fn output_schema(&self) -> Vec<(String, DataType)>;
    fn runtime_stats(&self) -> &RuntimeStats;
}

pub struct Pipeline {
    pub operators: Vec<Box<dyn PhysicalOperator>>,
}

impl Pipeline {
    pub fn new(operators: Vec<Box<dyn PhysicalOperator>>) -> Self {
        Self { operators }
    }

    pub fn execute(&mut self) -> Result<Vec<DataChunk>, ExecutionError> {
        let mut results = Vec::new();

        // Pull from source, push through chain
        loop {
            let mut chunk = self.operators[0].execute(None)?;
            if chunk.is_none() {
                break;
            }

            for op in self.operators.iter_mut().skip(1) {
                chunk = op.execute(chunk)?;
                if chunk.is_none() {
                    break;
                }
            }

            if let Some(c) = chunk {
                if !c.is_empty() {
                    results.push(c);
                }
            }
        }

        // Finalize each operator and push output through remaining chain
        let n = self.operators.len();
        for i in 0..n {
            while let Some(c) = self.operators[i].finalize()? {
                if c.is_empty() {
                    continue;
                }
                // Push finalized output through operators after i
                let mut chunk = Some(c);
                for j in (i + 1)..n {
                    chunk = self.operators[j].execute(chunk)?;
                    if chunk.is_none() {
                        break;
                    }
                }
                if let Some(c) = chunk {
                    if !c.is_empty() {
                        results.push(c);
                    }
                }
            }
        }

        // Final finalize pass for downstream pipeline breakers
        for i in 1..n {
            while let Some(c) = self.operators[i].finalize()? {
                if c.is_empty() {
                    continue;
                }
                let mut chunk = Some(c);
                for j in (i + 1)..n {
                    chunk = self.operators[j].execute(chunk)?;
                    if chunk.is_none() {
                        break;
                    }
                }
                if let Some(c) = chunk {
                    if !c.is_empty() {
                        results.push(c);
                    }
                }
            }
        }

        Ok(results)
    }

    pub fn output_schema(&self) -> Vec<(String, DataType)> {
        self.operators
            .last()
            .map(|op| op.output_schema())
            .unwrap_or_default()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ExecutionError {
    #[error("type mismatch: {0}")]
    TypeMismatch(String),
    #[error("division by zero")]
    DivisionByZero,
    #[error("column index out of bounds: {index} (have {count} columns)")]
    ColumnOutOfBounds { index: usize, count: usize },
    #[error("storage error: {0}")]
    Storage(#[from] crate::storage::page::PageError),
    #[error("internal error: {0}")]
    Internal(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::vector::Vector;

    struct CountingSource {
        remaining: usize,
        batch_size: usize,
        stats: RuntimeStats,
    }

    impl CountingSource {
        fn new(total: usize, batch_size: usize) -> Self {
            Self {
                remaining: total,
                batch_size,
                stats: RuntimeStats::default(),
            }
        }
    }

    impl PhysicalOperator for CountingSource {
        fn execute(&mut self, _input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError> {
            if self.remaining == 0 {
                return Ok(None);
            }
            let n = self.remaining.min(self.batch_size);
            self.remaining -= n;
            let start = (self.batch_size * 10) as i64 - (self.remaining + n) as i64;
            let values: Vec<i64> = (start..start + n as i64).collect();
            self.stats.rows_out += n as u64;
            Ok(Some(DataChunk::new(vec![Vector::new_i64(values)])))
        }

        fn output_schema(&self) -> Vec<(String, DataType)> {
            vec![("id".into(), DataType::Int64)]
        }

        fn runtime_stats(&self) -> &RuntimeStats {
            &self.stats
        }
    }

    #[test]
    fn test_pipeline_single_source() {
        let source = CountingSource::new(100, 50);
        let mut pipeline = Pipeline::new(vec![Box::new(source)]);
        let chunks = pipeline.execute().unwrap();
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        assert_eq!(total, 100);
    }
}
