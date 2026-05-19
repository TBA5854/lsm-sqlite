use crate::types::{DataType, Value};

pub const VECTOR_SIZE: usize = 2048;

#[derive(Debug, Clone)]
pub enum VectorData {
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Varchar(Vec<String>),
    Bool(Vec<bool>),
    /// Bit-packed integers: values[i] = base + unpack(data, i, bit_width)
    PackedInt { data: Vec<u8>, bit_width: u8, base: i64, count: u32 },
}

#[derive(Debug, Clone)]
pub struct Vector {
    pub data: VectorData,
    pub validity: Vec<bool>,
}

impl Vector {
    pub fn new_i64(values: Vec<i64>) -> Self {
        let len = values.len();
        Self {
            data: VectorData::Int64(values),
            validity: vec![true; len],
        }
    }

    pub fn new_f64(values: Vec<f64>) -> Self {
        let len = values.len();
        Self {
            data: VectorData::Float64(values),
            validity: vec![true; len],
        }
    }

    pub fn new_varchar(values: Vec<String>) -> Self {
        let len = values.len();
        Self {
            data: VectorData::Varchar(values),
            validity: vec![true; len],
        }
    }

    pub fn new_bool(values: Vec<bool>) -> Self {
        let len = values.len();
        Self {
            data: VectorData::Bool(values),
            validity: vec![true; len],
        }
    }

    pub fn new_packed_int(data: Vec<u8>, bit_width: u8, base: i64, count: u32) -> Self {
        Self {
            data: VectorData::PackedInt { data, bit_width, base, count },
            validity: vec![true; count as usize],
        }
    }

    /// Returns (data, bit_width, base, count) for packed integer columns.
    pub fn as_packed_int(&self) -> Option<(&[u8], u8, i64, u32)> {
        match &self.data {
            VectorData::PackedInt { data, bit_width, base, count } => Some((data, *bit_width, *base, *count)),
            _ => None,
        }
    }

    pub fn new_constant_i64(value: i64, len: usize) -> Self {
        Self {
            data: VectorData::Int64(vec![value; len]),
            validity: vec![true; len],
        }
    }

    pub fn new_constant_f64(value: f64, len: usize) -> Self {
        Self {
            data: VectorData::Float64(vec![value; len]),
            validity: vec![true; len],
        }
    }

    pub fn len(&self) -> usize {
        match &self.data {
            VectorData::Int64(v) => v.len(),
            VectorData::Float64(v) => v.len(),
            VectorData::Varchar(v) => v.len(),
            VectorData::Bool(v) => v.len(),
            VectorData::PackedInt { count, .. } => *count as usize,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_type(&self) -> DataType {
        match &self.data {
            VectorData::Int64(_) => DataType::Int64,
            VectorData::Float64(_) => DataType::Float64,
            VectorData::Varchar(_) => DataType::Varchar,
            VectorData::Bool(_) => DataType::Bool,
            VectorData::PackedInt { .. } => DataType::Int64,
        }
    }

    pub fn is_null(&self, idx: usize) -> bool {
        // Placeholder columns (empty validity) are treated as null
        if self.validity.is_empty() { return true; }
        !self.validity[idx]
    }

    pub fn set_null(&mut self, idx: usize) {
        self.validity[idx] = false;
    }

    pub fn get_value(&self, idx: usize) -> Value {
        // Placeholder columns return 0/null rather than panicking
        if self.is_null(idx) {
            return Value::Int(0);
        }
        match &self.data {
            VectorData::Int64(v)   => if idx < v.len() { Value::Int(v[idx]) }   else { Value::Int(0) },
            VectorData::Float64(v) => if idx < v.len() { Value::Float(v[idx]) } else { Value::Float(0.0) },
            VectorData::Varchar(v) => if idx < v.len() { Value::String(v[idx].clone()) } else { Value::String(String::new()) },
            VectorData::Bool(v)    => if idx < v.len() { Value::Int(if v[idx] { 1 } else { 0 }) } else { Value::Int(0) },
            VectorData::PackedInt { data, bit_width, base, count } => {
                if idx >= *count as usize { return Value::Int(0); }
                Value::Int(crate::storage::columnar::encoding::bitpack::unpack_value(data, idx as u64, *bit_width) as i64 + base)
            }
        }
    }

    pub fn as_i64_slice(&self) -> Option<&[i64]> {
        match &self.data {
            VectorData::Int64(v) => Some(v),
            _ => None,
        }
    }

    /// Returns i64 values as a Cow: borrows the slice for Int64 columns, decodes PackedInt on-the-fly.
    /// Callers that accept either packed or decoded data should prefer this over `as_i64_slice()`.
    pub fn as_i64_cow(&self) -> Option<std::borrow::Cow<[i64]>> {
        match &self.data {
            VectorData::Int64(v) => Some(std::borrow::Cow::Borrowed(v)),
            VectorData::PackedInt { data, bit_width, base, count } => {
                use crate::storage::columnar::encoding::bitpack::unpack_value;
                let bw = *bit_width; let b = *base;
                let decoded: Vec<i64> = (0..*count).map(|i| unpack_value(data, i as u64, bw) as i64 + b).collect();
                Some(std::borrow::Cow::Owned(decoded))
            }
            _ => None,
        }
    }

    pub fn as_f64_slice(&self) -> Option<&[f64]> {
        match &self.data {
            VectorData::Float64(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_str_slice(&self) -> Option<&[String]> {
        match &self.data {
            VectorData::Varchar(v) => Some(v),
            _ => None,
        }
    }

    pub fn filter(&self, sel: &SelectionVector) -> Self {
        // Placeholder columns (empty vec from project_chunks) pass through as empty.
        match &self.data {
            VectorData::Int64(v) => {
                if v.is_empty() { return Self { data: VectorData::Int64(vec![]), validity: vec![] }; }
                let filtered: Vec<i64> = sel.indices.iter().map(|&i| v[i as usize]).collect();
                let validity: Vec<bool> =
                    sel.indices.iter().map(|&i| self.validity[i as usize]).collect();
                Self {
                    data: VectorData::Int64(filtered),
                    validity,
                }
            }
            VectorData::Float64(v) => {
                if v.is_empty() { return Self { data: VectorData::Float64(vec![]), validity: vec![] }; }
                let filtered: Vec<f64> = sel.indices.iter().map(|&i| v[i as usize]).collect();
                let validity: Vec<bool> =
                    sel.indices.iter().map(|&i| self.validity[i as usize]).collect();
                Self {
                    data: VectorData::Float64(filtered),
                    validity,
                }
            }
            VectorData::Varchar(v) => {
                if v.is_empty() { return Self { data: VectorData::Varchar(vec![]), validity: vec![] }; }
                let filtered: Vec<String> =
                    sel.indices.iter().map(|&i| v[i as usize].clone()).collect();
                let validity: Vec<bool> =
                    sel.indices.iter().map(|&i| self.validity[i as usize]).collect();
                Self {
                    data: VectorData::Varchar(filtered),
                    validity,
                }
            }
            VectorData::Bool(v) => {
                if v.is_empty() { return Self { data: VectorData::Bool(vec![]), validity: vec![] }; }
                let filtered: Vec<bool> = sel.indices.iter().map(|&i| v[i as usize]).collect();
                let validity: Vec<bool> =
                    sel.indices.iter().map(|&i| self.validity[i as usize]).collect();
                Self {
                    data: VectorData::Bool(filtered),
                    validity,
                }
            }
            VectorData::PackedInt { data, bit_width, base, .. } => {
                use crate::storage::columnar::encoding::bitpack::unpack_value;
                let bw = *bit_width; let b = *base;
                let decoded: Vec<i64> = sel.indices.iter()
                    .map(|&i| unpack_value(data, i as u64, bw) as i64 + b)
                    .collect();
                let validity: Vec<bool> = sel.indices.iter().map(|&i| self.validity[i as usize]).collect();
                Self { data: VectorData::Int64(decoded), validity }
            }
        }
    }

    pub fn from_values(values: &[Value]) -> Self {
        if values.is_empty() {
            return Self::new_i64(vec![]);
        }
        match &values[0] {
            Value::Int(_) => {
                let v: Vec<i64> = values
                    .iter()
                    .map(|v| match v {
                        Value::Int(n) => *n,
                        _ => 0,
                    })
                    .collect();
                Self::new_i64(v)
            }
            Value::Float(_) => {
                let v: Vec<f64> = values
                    .iter()
                    .map(|v| match v {
                        Value::Float(f) => *f,
                        Value::Int(n) => *n as f64,
                        _ => 0.0,
                    })
                    .collect();
                Self::new_f64(v)
            }
            Value::String(_) | Value::Json(_) | Value::Array(_) | Value::Null => {
                let v: Vec<String> = values
                    .iter()
                    .map(|v| match v {
                        Value::String(s) | Value::Json(s) => s.clone(),
                        Value::Array(a) => format!("{:?}", a),
                        Value::Null => String::new(),
                        _ => String::new(),
                    })
                    .collect();
                Self::new_varchar(v)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct SelectionVector {
    pub indices: Vec<u32>,
}

impl SelectionVector {
    pub fn all(len: usize) -> Self {
        Self {
            indices: (0..len as u32).collect(),
        }
    }

    pub fn from_indices(indices: Vec<u32>) -> Self {
        Self { indices }
    }

    pub fn len(&self) -> usize {
        self.indices.len()
    }

    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    pub fn intersect(&self, other: &SelectionVector) -> Self {
        let mut result = Vec::new();
        let (mut i, mut j) = (0, 0);
        while i < self.indices.len() && j < other.indices.len() {
            match self.indices[i].cmp(&other.indices[j]) {
                std::cmp::Ordering::Equal => {
                    result.push(self.indices[i]);
                    i += 1;
                    j += 1;
                }
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Greater => j += 1,
            }
        }
        Self { indices: result }
    }
}

#[derive(Debug, Clone)]
pub struct DataChunk {
    pub columns: Vec<Vector>,
    pub selection: Option<SelectionVector>,
    /// Explicit row count override. When None, len() uses columns[0].len() (the normal path).
    /// Set by new_with_len() when placeholder columns may have wrong lengths.
    len_override: Option<usize>,
}

impl DataChunk {
    pub fn new(columns: Vec<Vector>) -> Self {
        Self { columns, selection: None, len_override: None }
    }

    /// Like new() but stores an explicit logical row count.
    /// Used when some column slots contain zero-allocation placeholders.
    pub fn new_with_len(columns: Vec<Vector>, len: usize) -> Self {
        Self { columns, selection: None, len_override: Some(len) }
    }

    pub fn column(&self, idx: usize) -> &Vector {
        &self.columns[idx]
    }

    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    pub fn len(&self) -> usize {
        if let Some(ref sel) = self.selection {
            sel.len()
        } else if let Some(n) = self.len_override {
            n
        } else if self.columns.is_empty() {
            0
        } else {
            self.columns[0].len()
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn physical_len(&self) -> usize {
        if let Some(n) = self.len_override {
            n
        } else if self.columns.is_empty() {
            0
        } else {
            self.columns[0].len()
        }
    }

    pub fn set_selection(&mut self, sel: SelectionVector) {
        self.selection = Some(sel);
    }

    pub fn compact(&mut self) {
        if let Some(ref sel) = self.selection {
            let new_len = sel.len();
            self.columns = self.columns.iter().map(|c| c.filter(sel)).collect();
            self.selection = None;
            // Placeholder columns (empty vecs from projection pushdown) stay empty
            // after filter, so columns[0].len() may be 0. Keep len_override to
            // preserve the correct logical row count.
            self.len_override = Some(new_len);
        }
    }

    pub fn replace_column(&mut self, idx: usize, v: Vector) {
        self.columns[idx] = v;
    }

    pub fn project(&self, col_indices: &[usize]) -> Self {
        let columns = col_indices.iter().map(|&i| self.columns[i].clone()).collect();
        Self {
            columns,
            selection: self.selection.clone(),
            len_override: None,
        }
    }

    pub fn get_row(&self, row_idx: usize) -> Vec<Value> {
        let physical_idx = if let Some(ref sel) = self.selection {
            sel.indices[row_idx] as usize
        } else {
            row_idx
        };
        self.columns.iter().map(|c| c.get_value(physical_idx)).collect()
    }

    pub fn iter_rows(&self) -> DataChunkRowIter<'_> {
        DataChunkRowIter {
            chunk: self,
            pos: 0,
        }
    }

    pub fn from_rows(rows: &[Vec<Value>], num_cols: usize) -> Self {
        if rows.is_empty() || num_cols == 0 {
            return Self::new(vec![]);
        }

        let mut col_values: Vec<Vec<Value>> = (0..num_cols).map(|_| Vec::with_capacity(rows.len())).collect();
        for row in rows {
            for (col_idx, val) in row.iter().enumerate() {
                if col_idx < num_cols {
                    col_values[col_idx].push(val.clone());
                }
            }
        }

        let columns = col_values.into_iter().map(|vals| Vector::from_values(&vals)).collect();
        Self::new(columns)
    }
}

pub struct DataChunkRowIter<'a> {
    chunk: &'a DataChunk,
    pos: usize,
}

impl<'a> Iterator for DataChunkRowIter<'a> {
    type Item = Vec<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.chunk.len() {
            return None;
        }
        let row = self.chunk.get_row(self.pos);
        self.pos += 1;
        Some(row)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vector_i64() {
        let v = Vector::new_i64(vec![10, 20, 30]);
        assert_eq!(v.len(), 3);
        assert_eq!(v.data_type(), DataType::Int64);
        assert_eq!(v.get_value(1), Value::Int(20));
        assert_eq!(v.as_i64_slice().unwrap(), &[10, 20, 30]);
    }

    #[test]
    fn test_vector_filter() {
        let v = Vector::new_i64(vec![10, 20, 30, 40, 50]);
        let sel = SelectionVector::from_indices(vec![1, 3]);
        let filtered = v.filter(&sel);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered.as_i64_slice().unwrap(), &[20, 40]);
    }

    #[test]
    fn test_selection_vector_intersect() {
        let a = SelectionVector::from_indices(vec![0, 2, 4, 6]);
        let b = SelectionVector::from_indices(vec![1, 2, 3, 4, 5]);
        let result = a.intersect(&b);
        assert_eq!(result.indices, vec![2, 4]);
    }

    #[test]
    fn test_datachunk_basic() {
        let chunk = DataChunk::new(vec![
            Vector::new_i64(vec![1, 2, 3]),
            Vector::new_varchar(vec!["a".into(), "b".into(), "c".into()]),
        ]);
        assert_eq!(chunk.len(), 3);
        assert_eq!(chunk.num_columns(), 2);
        assert_eq!(chunk.get_row(1), vec![Value::Int(2), Value::String("b".into())]);
    }

    #[test]
    fn test_datachunk_selection() {
        let mut chunk = DataChunk::new(vec![
            Vector::new_i64(vec![10, 20, 30, 40]),
            Vector::new_f64(vec![1.0, 2.0, 3.0, 4.0]),
        ]);
        chunk.set_selection(SelectionVector::from_indices(vec![1, 3]));
        assert_eq!(chunk.len(), 2);
        assert_eq!(chunk.get_row(0), vec![Value::Int(20), Value::Float(2.0)]);
        assert_eq!(chunk.get_row(1), vec![Value::Int(40), Value::Float(4.0)]);
    }

    #[test]
    fn test_datachunk_compact() {
        let mut chunk = DataChunk::new(vec![Vector::new_i64(vec![10, 20, 30, 40])]);
        chunk.set_selection(SelectionVector::from_indices(vec![0, 2]));
        chunk.compact();
        assert!(chunk.selection.is_none());
        assert_eq!(chunk.len(), 2);
        assert_eq!(chunk.column(0).as_i64_slice().unwrap(), &[10, 30]);
    }

    #[test]
    fn test_datachunk_project() {
        let chunk = DataChunk::new(vec![
            Vector::new_i64(vec![1, 2]),
            Vector::new_f64(vec![1.5, 2.5]),
            Vector::new_varchar(vec!["a".into(), "b".into()]),
        ]);
        let projected = chunk.project(&[0, 2]);
        assert_eq!(projected.num_columns(), 2);
        assert_eq!(projected.column(0).data_type(), DataType::Int64);
        assert_eq!(projected.column(1).data_type(), DataType::Varchar);
    }

    #[test]
    fn test_datachunk_iter_rows() {
        let chunk = DataChunk::new(vec![
            Vector::new_i64(vec![1, 2, 3]),
            Vector::new_varchar(vec!["a".into(), "b".into(), "c".into()]),
        ]);
        let rows: Vec<Vec<Value>> = chunk.iter_rows().collect();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[2], vec![Value::Int(3), Value::String("c".into())]);
    }

    #[test]
    fn test_datachunk_from_rows() {
        let rows = vec![
            vec![Value::Int(1), Value::String("a".into())],
            vec![Value::Int(2), Value::String("b".into())],
        ];
        let chunk = DataChunk::from_rows(&rows, 2);
        assert_eq!(chunk.len(), 2);
        assert_eq!(chunk.get_row(0), vec![Value::Int(1), Value::String("a".into())]);
    }

    #[test]
    fn test_vector_from_values() {
        let vals = vec![Value::Float(1.0), Value::Float(2.0)];
        let v = Vector::from_values(&vals);
        assert_eq!(v.data_type(), DataType::Float64);
        assert_eq!(v.as_f64_slice().unwrap(), &[1.0, 2.0]);
    }
}
