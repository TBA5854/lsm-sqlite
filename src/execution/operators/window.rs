use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, Vector};
use crate::types::{DataType, Value};

/// Which window function to compute.
#[derive(Debug, Clone)]
pub enum WindowFunc {
    RowNumber,
    Rank,
    DenseRank,
    /// LAG(col, offset, default)
    Lag { col: usize, offset: usize, default: Value },
    /// LEAD(col, offset, default)
    Lead { col: usize, offset: usize, default: Value },
    /// SUM(col) OVER (PARTITION BY ... ORDER BY ...)
    RunningSum { col: usize },
}

/// Partition + order specification for a window.
#[derive(Debug, Clone)]
pub struct WindowSpec {
    pub func: WindowFunc,
    pub partition_by: Vec<usize>,
    pub order_by: Vec<(usize, bool)>, // (col, descending)
    pub output_name: String,
}

/// Window function operator — pipeline breaker. Collects all input, computes
/// window functions, appends result columns, emits the enriched DataChunk.
pub struct WindowOperator {
    specs: Vec<WindowSpec>,
    input_schema: Vec<(String, DataType)>,
    collected: Vec<DataChunk>,
    stats: RuntimeStats,
}

impl WindowOperator {
    pub fn new(specs: Vec<WindowSpec>, input_schema: Vec<(String, DataType)>) -> Self {
        Self {
            specs,
            input_schema,
            collected: vec![],
            stats: RuntimeStats::default(),
        }
    }
}

impl PhysicalOperator for WindowOperator {
    fn execute(&mut self, input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError> {
        if let Some(chunk) = input {
            self.stats.rows_in += chunk.len() as u64;
            self.collected.push(chunk);
        }
        Ok(None)
    }

    fn finalize(&mut self) -> Result<Option<DataChunk>, ExecutionError> {
        if self.collected.is_empty() {
            return Ok(None);
        }

        // Flatten collected chunks into column arrays
        let ncols = self.input_schema.len();
        let total_rows: usize = self.collected.iter().map(|c| c.len()).sum();
        let mut col_data: Vec<Vec<Value>> = (0..ncols)
            .map(|col| {
                let mut vals = Vec::with_capacity(total_rows);
                for chunk in &self.collected {
                    for row in 0..chunk.len() {
                        vals.push(chunk.column(col).get_value(row));
                    }
                }
                vals
            })
            .collect();

        // Compute each window function and append result column
        for spec in &self.specs {
            let result_col = compute_window(spec, &col_data, total_rows);
            col_data.push(result_col);
        }

        // Build output DataChunk
        let columns: Vec<Vector> = col_data
            .into_iter()
            .map(|vals| Vector::from_values(&vals))
            .collect();

        self.stats.rows_out += total_rows as u64;
        Ok(Some(DataChunk::new(columns)))
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        let mut schema = self.input_schema.clone();
        for spec in &self.specs {
            let dt = match &spec.func {
                WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank => DataType::Int64,
                WindowFunc::Lag { col, .. } | WindowFunc::Lead { col, .. } => {
                    self.input_schema.get(*col).map(|(_, dt)| *dt).unwrap_or(DataType::Int64)
                }
                WindowFunc::RunningSum { .. } => DataType::Float64,
            };
            schema.push((spec.output_name.clone(), dt));
        }
        schema
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

fn compute_window(spec: &WindowSpec, col_data: &[Vec<Value>], total_rows: usize) -> Vec<Value> {
    // Group rows by partition key
    let mut partitions: Vec<Vec<usize>> = vec![];
    let mut partition_map: std::collections::HashMap<Vec<Value>, usize> =
        std::collections::HashMap::new();

    for row in 0..total_rows {
        let key: Vec<Value> = spec
            .partition_by
            .iter()
            .map(|&col| col_data[col][row].clone())
            .collect();
        let idx = partition_map.len();
        let pid = *partition_map.entry(key).or_insert(idx);
        if pid == partitions.len() {
            partitions.push(vec![]);
        }
        partitions[pid].push(row);
    }

    if partitions.is_empty() {
        // No explicit partition — treat whole input as one partition
        partitions.push((0..total_rows).collect());
    }

    let mut result = vec![Value::Int(0); total_rows];

    for partition in &partitions {
        // Sort rows within partition by order_by
        let mut sorted_indices = partition.clone();
        sorted_indices.sort_by(|&a, &b| {
            for &(col, desc) in &spec.order_by {
                let va = &col_data[col][a];
                let vb = &col_data[col][b];
                let ord = value_cmp(va, vb);
                if ord != std::cmp::Ordering::Equal {
                    return if desc { ord.reverse() } else { ord };
                }
            }
            std::cmp::Ordering::Equal
        });

        match &spec.func {
            WindowFunc::RowNumber => {
                for (pos, &row_idx) in sorted_indices.iter().enumerate() {
                    result[row_idx] = Value::Int((pos + 1) as i64);
                }
            }
            WindowFunc::Rank => {
                let mut rank = 1i64;
                let mut prev_key: Option<Vec<Value>> = None;
                for (pos, &row_idx) in sorted_indices.iter().enumerate() {
                    let key: Vec<Value> = spec.order_by.iter().map(|&(c, _)| col_data[c][row_idx].clone()).collect();
                    if prev_key.as_ref() != Some(&key) {
                        rank = (pos + 1) as i64;
                        prev_key = Some(key);
                    }
                    result[row_idx] = Value::Int(rank);
                }
            }
            WindowFunc::DenseRank => {
                let mut rank = 0i64;
                let mut prev_key: Option<Vec<Value>> = None;
                for &row_idx in &sorted_indices {
                    let key: Vec<Value> = spec.order_by.iter().map(|&(c, _)| col_data[c][row_idx].clone()).collect();
                    if prev_key.as_ref() != Some(&key) {
                        rank += 1;
                        prev_key = Some(key);
                    }
                    result[row_idx] = Value::Int(rank);
                }
            }
            WindowFunc::Lag { col, offset, default } => {
                for (pos, &row_idx) in sorted_indices.iter().enumerate() {
                    result[row_idx] = if pos >= *offset {
                        col_data[*col][sorted_indices[pos - offset]].clone()
                    } else {
                        default.clone()
                    };
                }
            }
            WindowFunc::Lead { col, offset, default } => {
                let n = sorted_indices.len();
                for (pos, &row_idx) in sorted_indices.iter().enumerate() {
                    result[row_idx] = if pos + offset < n {
                        col_data[*col][sorted_indices[pos + offset]].clone()
                    } else {
                        default.clone()
                    };
                }
            }
            WindowFunc::RunningSum { col } => {
                let mut running = 0.0f64;
                for &row_idx in &sorted_indices {
                    running += match col_data[*col][row_idx] {
                        Value::Float(v) => v,
                        Value::Int(v) => v as f64,
                        _ => 0.0,
                    };
                    result[row_idx] = Value::Float(running);
                }
            }
        }
    }

    result
}

fn value_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::Int(x), Value::Float(y)) => (*x as f64).partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(x), Value::Int(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(std::cmp::Ordering::Equal),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        _ => std::cmp::Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rows_to_chunk(rows: Vec<Vec<Value>>) -> DataChunk {
        if rows.is_empty() {
            return DataChunk::new(vec![]);
        }
        let ncols = rows[0].len();
        let mut cols: Vec<Vec<Value>> = (0..ncols).map(|_| vec![]).collect();
        for row in &rows {
            for (i, v) in row.iter().enumerate() {
                cols[i].push(v.clone());
            }
        }
        DataChunk::new(cols.into_iter().map(|c| Vector::from_values(&c)).collect())
    }

    fn finalize(op: &mut WindowOperator, chunk: DataChunk) -> Vec<Vec<Value>> {
        op.execute(Some(chunk)).unwrap();
        let result = op.finalize().unwrap().unwrap();
        result.iter_rows().collect()
    }

    #[test]
    fn test_row_number() {
        let schema = vec![
            ("group".to_string(), DataType::Varchar),
            ("val".to_string(), DataType::Int64),
        ];
        let spec = WindowSpec {
            func: WindowFunc::RowNumber,
            partition_by: vec![0], // partition by group
            order_by: vec![(1, false)], // order by val ASC
            output_name: "rn".to_string(),
        };
        let mut op = WindowOperator::new(vec![spec], schema);

        let chunk = rows_to_chunk(vec![
            vec![Value::String("a".into()), Value::Int(3)],
            vec![Value::String("a".into()), Value::Int(1)],
            vec![Value::String("b".into()), Value::Int(2)],
            vec![Value::String("a".into()), Value::Int(2)],
            vec![Value::String("b".into()), Value::Int(1)],
        ]);

        let mut rows = finalize(&mut op, chunk);
        // Sort by group, val for deterministic check
        rows.sort_by(|a, b| {
            value_cmp(&a[0], &b[0]).then(value_cmp(&a[1], &b[1]))
        });

        // Group "a": vals 1,2,3 → rn 1,2,3
        // Group "b": vals 1,2 → rn 1,2
        let rns: Vec<i64> = rows.iter().map(|r| {
            if let Value::Int(n) = r[2] { n } else { 0 }
        }).collect();
        assert_eq!(rns, vec![1, 2, 3, 1, 2]);
    }

    #[test]
    fn test_rank() {
        let schema = vec![("val".to_string(), DataType::Int64)];
        let spec = WindowSpec {
            func: WindowFunc::Rank,
            partition_by: vec![],
            order_by: vec![(0, false)],
            output_name: "rnk".to_string(),
        };
        let mut op = WindowOperator::new(vec![spec], schema);

        let chunk = rows_to_chunk(vec![
            vec![Value::Int(10)],
            vec![Value::Int(20)],
            vec![Value::Int(20)],
            vec![Value::Int(30)],
        ]);

        let mut rows = finalize(&mut op, chunk);
        rows.sort_by(|a, b| value_cmp(&a[0], &b[0]));
        let ranks: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
        assert_eq!(ranks, vec![1, 2, 2, 4]); // 10→1, 20→2 (tie), 30→4
    }

    #[test]
    fn test_dense_rank() {
        let schema = vec![("val".to_string(), DataType::Int64)];
        let spec = WindowSpec {
            func: WindowFunc::DenseRank,
            partition_by: vec![],
            order_by: vec![(0, false)],
            output_name: "dr".to_string(),
        };
        let mut op = WindowOperator::new(vec![spec], schema);

        let chunk = rows_to_chunk(vec![
            vec![Value::Int(10)],
            vec![Value::Int(20)],
            vec![Value::Int(20)],
            vec![Value::Int(30)],
        ]);

        let mut rows = finalize(&mut op, chunk);
        rows.sort_by(|a, b| value_cmp(&a[0], &b[0]));
        let ranks: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
        assert_eq!(ranks, vec![1, 2, 2, 3]); // dense: no gaps
    }

    #[test]
    fn test_lag() {
        let schema = vec![("val".to_string(), DataType::Int64)];
        let spec = WindowSpec {
            func: WindowFunc::Lag { col: 0, offset: 1, default: Value::Int(-1) },
            partition_by: vec![],
            order_by: vec![(0, false)],
            output_name: "lag1".to_string(),
        };
        let mut op = WindowOperator::new(vec![spec], schema);

        let chunk = rows_to_chunk(vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]);

        let mut rows = finalize(&mut op, chunk);
        rows.sort_by(|a, b| value_cmp(&a[0], &b[0]));
        let lags: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
        assert_eq!(lags, vec![-1, 1, 2]);
    }

    #[test]
    fn test_lead() {
        let schema = vec![("val".to_string(), DataType::Int64)];
        let spec = WindowSpec {
            func: WindowFunc::Lead { col: 0, offset: 1, default: Value::Int(99) },
            partition_by: vec![],
            order_by: vec![(0, false)],
            output_name: "lead1".to_string(),
        };
        let mut op = WindowOperator::new(vec![spec], schema);

        let chunk = rows_to_chunk(vec![
            vec![Value::Int(1)],
            vec![Value::Int(2)],
            vec![Value::Int(3)],
        ]);

        let mut rows = finalize(&mut op, chunk);
        rows.sort_by(|a, b| value_cmp(&a[0], &b[0]));
        let leads: Vec<i64> = rows.iter().map(|r| if let Value::Int(n) = r[1] { n } else { 0 }).collect();
        assert_eq!(leads, vec![2, 3, 99]);
    }
}
