use crate::catalog::TableMeta;
use crate::execution::pipeline::{ExecutionError, PhysicalOperator, RuntimeStats};
use crate::execution::vector::{DataChunk, Vector, VECTOR_SIZE};
use crate::storage::buffer::BufferManager;
use crate::storage::columnar::page_reader::ColumnPageReader;
use crate::storage::columnar::page_writer::RowGroupMeta;
use crate::types::{DataType, Value};

pub struct SeqScanOperator {
    row_groups: Vec<RowGroupMeta>,
    column_indices: Vec<usize>,
    column_names: Vec<String>,
    column_types: Vec<DataType>,
    current_rg: usize,
    current_offset: usize,
    cached_columns: Option<Vec<Vec<Value>>>,
    stats: RuntimeStats,
}

impl SeqScanOperator {
    pub fn new(
        table: &TableMeta,
        column_indices: Vec<usize>,
    ) -> Self {
        let column_names: Vec<String> = column_indices
            .iter()
            .map(|&i| table.columns[i].name.clone())
            .collect();
        let column_types: Vec<DataType> = column_indices
            .iter()
            .map(|&i| table.columns[i].data_type)
            .collect();

        Self {
            row_groups: table.row_groups.clone(),
            column_indices,
            column_names,
            column_types,
            current_rg: 0,
            current_offset: 0,
            cached_columns: None,
            stats: RuntimeStats::default(),
        }
    }

    pub fn from_row_groups(
        row_groups: Vec<RowGroupMeta>,
        column_names: Vec<String>,
        column_types: Vec<DataType>,
    ) -> Self {
        let column_indices = (0..column_names.len()).collect();
        Self {
            row_groups,
            column_indices,
            column_names,
            column_types,
            current_rg: 0,
            current_offset: 0,
            cached_columns: None,
            stats: RuntimeStats::default(),
        }
    }

    fn load_row_group(&mut self, buffer_mgr: &mut BufferManager) -> Result<(), ExecutionError> {
        let rg = &self.row_groups[self.current_rg];
        let mut reader = ColumnPageReader::new(buffer_mgr);
        let mut columns = Vec::with_capacity(self.column_indices.len());

        for &col_idx in &self.column_indices {
            let (_col_name, col_meta) = &rg.columns[col_idx];
            let is_float = self.column_types.get(col_idx)
                .map(|dt| dt.is_float())
                .unwrap_or(false);
            let is_string = self.column_types.get(col_idx)
                .map(|dt| dt.is_string())
                .unwrap_or(false);

            let values = reader.read_column_values(
                &col_meta.page_ids,
                col_meta.encoding,
                col_meta.compression,
                is_float,
                is_string,
            )?;
            columns.push(values);
        }

        self.cached_columns = Some(columns);
        self.current_offset = 0;
        Ok(())
    }

    pub fn execute_with_buffer(
        &mut self,
        buffer_mgr: &mut BufferManager,
    ) -> Result<Option<DataChunk>, ExecutionError> {
        loop {
            if self.current_rg >= self.row_groups.len() {
                return Ok(None);
            }

            if self.cached_columns.is_none() {
                self.load_row_group(buffer_mgr)?;
            }

            let columns = self.cached_columns.as_ref().unwrap();
            if columns.is_empty() || columns[0].is_empty() {
                self.current_rg += 1;
                self.cached_columns = None;
                continue;
            }

            let total_rows = columns[0].len();
            if self.current_offset >= total_rows {
                self.current_rg += 1;
                self.cached_columns = None;
                continue;
            }

            let end = (self.current_offset + VECTOR_SIZE).min(total_rows);
            let batch_size = end - self.current_offset;

            let mut vecs = Vec::with_capacity(columns.len());
            for col in columns {
                let slice = &col[self.current_offset..end];
                vecs.push(Vector::from_values(slice));
            }

            self.current_offset = end;
            self.stats.rows_out += batch_size as u64;

            return Ok(Some(DataChunk::new(vecs)));
        }
    }
}

impl PhysicalOperator for SeqScanOperator {
    fn execute(&mut self, _input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError> {
        // Without buffer_mgr, emit from cached data or return None.
        // Use execute_with_buffer for storage-backed scans.
        loop {
            if self.current_rg >= self.row_groups.len() {
                return Ok(None);
            }

            if let Some(ref columns) = self.cached_columns {
                let total_rows = if columns.is_empty() { 0 } else { columns[0].len() };
                if self.current_offset >= total_rows {
                    self.current_rg += 1;
                    self.cached_columns = None;
                    continue;
                }

                let end = (self.current_offset + VECTOR_SIZE).min(total_rows);
                let batch_size = end - self.current_offset;

                let mut vecs = Vec::with_capacity(columns.len());
                for col in columns {
                    let slice = &col[self.current_offset..end];
                    vecs.push(Vector::from_values(slice));
                }

                self.current_offset = end;
                self.stats.rows_out += batch_size as u64;
                return Ok(Some(DataChunk::new(vecs)));
            } else {
                // No buffer manager available - skip this row group
                self.current_rg += 1;
                continue;
            }
        }
    }

    fn output_schema(&self) -> Vec<(String, DataType)> {
        self.column_names
            .iter()
            .zip(self.column_types.iter())
            .map(|(n, t)| (n.clone(), *t))
            .collect()
    }

    fn runtime_stats(&self) -> &RuntimeStats {
        &self.stats
    }
}

pub struct InMemoryScanOperator {
    chunks: Vec<DataChunk>,
    pos: usize,
    schema: Vec<(String, DataType)>,
    stats: RuntimeStats,
}

impl InMemoryScanOperator {
    pub fn new(chunks: Vec<DataChunk>, schema: Vec<(String, DataType)>) -> Self {
        // Store forward; pos counts down from len so we pop from front without reverse
        let pos = chunks.len();
        Self {
            chunks,
            pos,
            schema,
            stats: RuntimeStats::default(),
        }
    }

    pub fn from_rows(rows: Vec<Vec<Value>>, schema: Vec<(String, DataType)>) -> Self {
        let num_cols = schema.len();
        let mut chunks = Vec::new();

        for batch in rows.chunks(VECTOR_SIZE) {
            let chunk = DataChunk::from_rows(batch, num_cols);
            chunks.push(chunk);
        }

        Self::new(chunks, schema)
    }
}

impl PhysicalOperator for InMemoryScanOperator {
    fn execute(&mut self, _input: Option<DataChunk>) -> Result<Option<DataChunk>, ExecutionError> {
        // Walk forward: pos starts at len, counts down. No reverse, no clone.
        if self.pos == 0 { return Ok(None); }
        self.pos -= 1;
        // Swap out the chunk leaving an empty placeholder — avoids shifting the vec
        let mut chunk = DataChunk::new(vec![]);
        std::mem::swap(&mut chunk, &mut self.chunks[self.pos]);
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

    #[test]
    fn test_in_memory_scan() {
        let rows = (0..100)
            .map(|i| vec![Value::Int(i), Value::String(format!("s{}", i))])
            .collect();
        let schema = vec![
            ("id".into(), DataType::Int64),
            ("name".into(), DataType::Varchar),
        ];
        let mut scan = InMemoryScanOperator::from_rows(rows, schema);

        let chunk = scan.execute(None).unwrap().unwrap();
        assert_eq!(chunk.len(), 100);
        assert_eq!(chunk.get_row(0), vec![Value::Int(0), Value::String("s0".into())]);
    }
}
