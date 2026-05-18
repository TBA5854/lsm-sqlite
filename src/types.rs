use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::storage::columnar::encoding::{CompressionType, EncodingType};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Varchar,
    Blob,
    Date,
    Timestamp,
    Null,
    Json,
    Array,
}

impl DataType {
    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
        )
    }

    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
    }

    pub fn is_float(&self) -> bool {
        matches!(self, DataType::Float32 | DataType::Float64)
    }

    pub fn is_string(&self) -> bool {
        matches!(self, DataType::Varchar)
    }
}

impl std::fmt::Display for DataType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DataType::Bool => write!(f, "BOOL"),
            DataType::Int8 => write!(f, "TINYINT"),
            DataType::Int16 => write!(f, "SMALLINT"),
            DataType::Int32 => write!(f, "INT"),
            DataType::Int64 => write!(f, "BIGINT"),
            DataType::UInt8 => write!(f, "UTINYINT"),
            DataType::UInt16 => write!(f, "USMALLINT"),
            DataType::UInt32 => write!(f, "UINT"),
            DataType::UInt64 => write!(f, "UBIGINT"),
            DataType::Float32 => write!(f, "FLOAT"),
            DataType::Float64 => write!(f, "DOUBLE"),
            DataType::Varchar => write!(f, "VARCHAR"),
            DataType::Blob => write!(f, "BLOB"),
            DataType::Date => write!(f, "DATE"),
            DataType::Timestamp => write!(f, "TIMESTAMP"),
            DataType::Null => write!(f, "NULL"),
            DataType::Json => write!(f, "JSON"),
            DataType::Array => write!(f, "ARRAY"),
        }
    }
}

impl Value {
    pub fn data_type(&self) -> DataType {
        match self {
            Value::Int(_) => DataType::Int64,
            Value::Float(_) => DataType::Float64,
            Value::String(_) => DataType::Varchar,
            Value::Json(_) => DataType::Json,
            Value::Array(_) => DataType::Array,
            Value::Null => DataType::Null,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub default_value: Option<Value>,
    pub encoding_hint: Option<EncodingType>,
    pub compression_hint: Option<CompressionType>,
}

impl ColumnDef {
    pub fn new(name: impl Into<String>, data_type: DataType) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable: true,
            default_value: None,
            encoding_hint: None,
            compression_hint: None,
        }
    }

    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    pub fn with_default(mut self, value: Value) -> Self {
        self.default_value = Some(value);
        self
    }

    pub fn with_encoding(mut self, encoding: EncodingType) -> Self {
        self.encoding_hint = Some(encoding);
        self
    }

    pub fn with_compression(mut self, compression: CompressionType) -> Self {
        self.compression_hint = Some(compression);
        self
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct RowDisk {
    pub version: u32,
    pub crc: u32,
    pub seq: u64,
    pub values: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ColumnMetadata {
    pub encoding: String,
    pub sum: f64,
    pub min: f64,
    pub max: f64,
    pub distinct_count: u64,
    #[serde(default)]
    pub run_count: u64,
    pub crc32: u32,
    #[serde(default)]
    pub indexes: Vec<ColumnIndexMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ColumnIndexMetadata {
    pub kind: String,
    pub file: String,
    #[serde(default)]
    pub values: Vec<i64>,
    pub row_count: u64,
    #[serde(default)]
    pub supports: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SegmentArtifactMetadata {
    pub kind: String,
    pub file: String,
    #[serde(default)]
    pub columns: Vec<String>,
    pub row_count: u64,
    #[serde(default)]
    pub sample_rate: f64,
    #[serde(default)]
    pub supports: Vec<String>,
}

impl ColumnMetadata {
    pub fn index(&self, kind: &str) -> Option<&ColumnIndexMetadata> {
        self.indexes.iter().find(|idx| idx.kind == kind)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GroupStatsData {
    pub values: Vec<i64>,
    pub counts: Vec<u64>,
    #[serde(default)]
    pub measure_sums: BTreeMap<String, Vec<f64>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RangeBlock {
    pub row_start: u64,
    pub row_count: u32,
    pub start_value: i64,
    pub end_value: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RangeBlocksData {
    pub blocks: Vec<RangeBlock>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SSTableMetadata {
    pub magic: String,
    pub row_count: u64,
    pub min_ts: i64,
    pub max_ts: i64,
    pub schema_version: u32,
    pub columns: BTreeMap<String, ColumnMetadata>,
    #[serde(default)]
    pub artifacts: Vec<SegmentArtifactMetadata>,
    pub checksum: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, PartialOrd)]
pub enum Value {
    Int(i64),
    Float(f64),
    String(String),
    /// JSON stored as a serialized JSON string
    Json(String),
    /// Homogeneous array of Values
    Array(Vec<Value>),
    Null,
}

impl Eq for Value {}

impl std::hash::Hash for Value {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Value::Int(v) => v.hash(state),
            Value::Float(v) => v.to_bits().hash(state),
            Value::String(v) | Value::Json(v) => v.hash(state),
            Value::Array(items) => items.hash(state),
            Value::Null => {}
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum ConfidenceFlag {
    High,
    Low,
    Exact,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub enum StoragePath {
    Row,
    Columnar,
    Mixed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum AggregateValue {
    Scalar(f64),
    Groups(Vec<(String, f64, ConfidenceFlag)>),
    Empty,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AqpSampleData {
    pub sample_rate: f64,
    pub row_count: u64,
    #[serde(default)]
    pub rows: Vec<RowDisk>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AqpDiagnostics {
    pub mode: String,
    pub source: String,
    pub sample_rate: f64,
    pub sample_rows: u64,
    pub estimated_error: f64,
    pub ci_lower: Option<f64>,
    pub ci_upper: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct QueryProfile {
    pub bloom_filter_ms: f64,
    pub sst_sampling_ms: f64,
    pub io_read_ms: f64,
    pub deserialization_ms: f64,
    pub crc_verify_ms: f64,
    pub filtering_ms: f64,
    pub aggregation_ms: f64,
    pub rayon_parallel: bool,
    pub rayon_threads_used: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryResult {
    pub value: AggregateValue,
    pub confidence: ConfidenceFlag,
    pub warnings: Vec<String>,
    pub storage_path: StoragePath,
    pub rows_scanned: u64,
    pub sampling_rate: f64,
    pub estimated_variance: f64,
    pub profile: QueryProfile,
    #[serde(default)]
    pub aqp: Option<AqpDiagnostics>,
    #[serde(default)]
    pub next_offset: Option<u64>,
}

pub fn get_value(row: &RowDisk, col: &str, config: &crate::config::Config) -> Option<Value> {
    let idx = config.schema.columns.iter().position(|c| c.name == col)?;
    row.values.get(idx).cloned()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct InsertionProfile {
    pub transposition_ms: f64,
    pub aggregation_ms: f64,
    pub io_write_ms: f64,
    pub metadata_serialize_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GenerationProfile {
    pub random_gen_ms: f64,
    pub allocation_ms: f64,
}
