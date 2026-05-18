use crate::storage::buffer::BufferManager;
use crate::storage::columnar::compression;
use crate::storage::columnar::encoding::bitpack::BitPackEncoder;
use crate::storage::columnar::encoding::dictionary::DictionaryEncoder;
use crate::storage::columnar::encoding::delta::DeltaEncoder;
use crate::storage::columnar::encoding::rle::RleEncoder;
use crate::storage::columnar::encoding::{CompressionType, EncodingType};
use crate::storage::page::{PageError, PageId, PageType, PAGE_HEADER_SIZE};
use crate::types::Value;

use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnChunkMeta {
    pub encoding: EncodingType,
    pub compression: CompressionType,
    pub page_ids: Vec<PageId>,
    pub row_count: u64,
    pub null_count: u64,
    pub min_value: Option<Value>,
    pub max_value: Option<Value>,
    pub sum: f64,
    pub distinct_count: u64,
    pub uncompressed_size: u64,
    pub compressed_size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RowGroupMeta {
    pub id: u64,
    pub row_count: u64,
    pub columns: Vec<(String, ColumnChunkMeta)>,
}

pub struct ColumnPageWriter<'a> {
    buffer_mgr: &'a mut BufferManager,
}

impl<'a> ColumnPageWriter<'a> {
    pub fn new(buffer_mgr: &'a mut BufferManager) -> Self {
        Self { buffer_mgr }
    }

    pub fn page_data_capacity(&self) -> usize {
        self.buffer_mgr.allocator().page_size as usize - PAGE_HEADER_SIZE
    }

    fn write_bytes_to_pages(&mut self, data: &[u8]) -> Result<Vec<PageId>, PageError> {
        let capacity = self.page_data_capacity();
        let mut page_ids = Vec::new();

        for chunk in data.chunks(capacity) {
            let pid = self.buffer_mgr.new_page(PageType::ColumnData)?;
            {
                let page = self.buffer_mgr.fetch_page_mut(pid)?;
                page.data[..chunk.len()].copy_from_slice(chunk);
                page.header.item_count = chunk.len() as u16;
            }
            self.buffer_mgr.unpin(pid);
            page_ids.push(pid);
        }

        Ok(page_ids)
    }

    pub fn write_column_i64(
        &mut self,
        values: &[i64],
        encoding: EncodingType,
        comp: CompressionType,
    ) -> Result<(Vec<PageId>, u64, u64), PageError> {
        let encoded = encode_i64(values, encoding);
        let uncompressed_size = encoded.len() as u64;
        let compressed = compression::compress(&encoded, comp)
            .map_err(PageError::Io)?;
        let compressed_size = compressed.len() as u64;
        let page_ids = self.write_bytes_to_pages(&compressed)?;
        Ok((page_ids, uncompressed_size, compressed_size))
    }

    pub fn write_column_f64(
        &mut self,
        values: &[f64],
        comp: CompressionType,
    ) -> Result<(Vec<PageId>, u64, u64), PageError> {
        let encoded: Vec<u8> = values.iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let uncompressed_size = encoded.len() as u64;
        let compressed = compression::compress(&encoded, comp)
            .map_err(PageError::Io)?;
        let compressed_size = compressed.len() as u64;
        let page_ids = self.write_bytes_to_pages(&compressed)?;
        Ok((page_ids, uncompressed_size, compressed_size))
    }

    pub fn write_column_strings(
        &mut self,
        values: &[String],
        encoding: EncodingType,
        comp: CompressionType,
    ) -> Result<(Vec<PageId>, u64, u64), PageError> {
        let encoded = encode_strings(values, encoding);
        let uncompressed_size = encoded.len() as u64;
        let compressed = compression::compress(&encoded, comp)
            .map_err(PageError::Io)?;
        let compressed_size = compressed.len() as u64;
        let page_ids = self.write_bytes_to_pages(&compressed)?;
        Ok((page_ids, uncompressed_size, compressed_size))
    }

    pub fn write_row_group(
        &mut self,
        row_group_id: u64,
        rows: &[Vec<Value>],
        col_names: &[String],
        encodings: &[EncodingType],
        comp: CompressionType,
    ) -> Result<RowGroupMeta, PageError> {
        if rows.is_empty() {
            return Ok(RowGroupMeta {
                id: row_group_id,
                row_count: 0,
                columns: Vec::new(),
            });
        }

        let num_cols = col_names.len();
        let num_rows = rows.len();
        let mut columns_meta = Vec::with_capacity(num_cols);

        for col_idx in 0..num_cols {
            let col_values: Vec<&Value> = rows.iter()
                .map(|row| &row[col_idx])
                .collect();

            let (page_ids, uncompressed_size, compressed_size, stats) =
                self.write_column_values(&col_values, encodings[col_idx], comp)?;

            columns_meta.push((
                col_names[col_idx].clone(),
                ColumnChunkMeta {
                    encoding: encodings[col_idx],
                    compression: comp,
                    page_ids,
                    row_count: num_rows as u64,
                    null_count: 0,
                    min_value: stats.min_value,
                    max_value: stats.max_value,
                    sum: stats.sum,
                    distinct_count: stats.distinct_count,
                    uncompressed_size,
                    compressed_size,
                },
            ));
        }

        Ok(RowGroupMeta {
            id: row_group_id,
            row_count: num_rows as u64,
            columns: columns_meta,
        })
    }

    fn write_column_values(
        &mut self,
        values: &[&Value],
        encoding: EncodingType,
        comp: CompressionType,
    ) -> Result<(Vec<PageId>, u64, u64, ColumnStats), PageError> {
        match values.first() {
            Some(Value::Int(_)) | None => {
                let i64_vals: Vec<i64> = values.iter().map(|v| match v {
                    Value::Int(n) => *n,
                    Value::Float(f) => *f as i64,
                    _ => 0,
                }).collect();
                let stats = compute_stats_i64(&i64_vals);
                let (page_ids, unc, comp_sz) = self.write_column_i64(&i64_vals, encoding, comp)?;
                Ok((page_ids, unc, comp_sz, stats))
            }
            Some(Value::Float(_)) => {
                let f64_vals: Vec<f64> = values.iter().map(|v| match v {
                    Value::Float(f) => *f,
                    Value::Int(n) => *n as f64,
                    _ => 0.0,
                }).collect();
                let stats = compute_stats_f64(&f64_vals);
                let (page_ids, unc, comp_sz) = self.write_column_f64(&f64_vals, comp)?;
                Ok((page_ids, unc, comp_sz, stats))
            }
            Some(Value::String(_)) | Some(Value::Json(_)) | Some(Value::Array(_)) | Some(Value::Null) => {
                let str_vals: Vec<String> = values.iter().map(|v| match v {
                    Value::String(s) | Value::Json(s) => s.clone(),
                    Value::Array(a) => format!("{:?}", a),
                    _ => String::new(),
                }).collect();
                let stats = compute_stats_string(&str_vals);
                let (page_ids, unc, comp_sz) = self.write_column_strings(&str_vals, encoding, comp)?;
                Ok((page_ids, unc, comp_sz, stats))
            }
        }
    }
}

struct ColumnStats {
    min_value: Option<Value>,
    max_value: Option<Value>,
    sum: f64,
    distinct_count: u64,
}

fn compute_stats_i64(values: &[i64]) -> ColumnStats {
    if values.is_empty() {
        return ColumnStats { min_value: None, max_value: None, sum: 0.0, distinct_count: 0 };
    }
    let min = *values.iter().min().unwrap();
    let max = *values.iter().max().unwrap();
    let sum: f64 = values.iter().map(|v| *v as f64).sum();
    let mut distinct = std::collections::HashSet::new();
    for v in values { distinct.insert(*v); }
    ColumnStats {
        min_value: Some(Value::Int(min)),
        max_value: Some(Value::Int(max)),
        sum,
        distinct_count: distinct.len() as u64,
    }
}

fn compute_stats_f64(values: &[f64]) -> ColumnStats {
    if values.is_empty() {
        return ColumnStats { min_value: None, max_value: None, sum: 0.0, distinct_count: 0 };
    }
    let min = values.iter().cloned().fold(f64::INFINITY, f64::min);
    let max = values.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let sum: f64 = values.iter().sum();
    ColumnStats {
        min_value: Some(Value::Float(min)),
        max_value: Some(Value::Float(max)),
        sum,
        distinct_count: 0,
    }
}

fn compute_stats_string(values: &[String]) -> ColumnStats {
    if values.is_empty() {
        return ColumnStats { min_value: None, max_value: None, sum: 0.0, distinct_count: 0 };
    }
    let min = values.iter().min().unwrap().clone();
    let max = values.iter().max().unwrap().clone();
    let mut distinct = std::collections::HashSet::new();
    for v in values { distinct.insert(v.clone()); }
    ColumnStats {
        min_value: Some(Value::String(min)),
        max_value: Some(Value::String(max)),
        sum: 0.0,
        distinct_count: distinct.len() as u64,
    }
}

fn encode_i64(values: &[i64], encoding: EncodingType) -> Vec<u8> {
    match encoding {
        EncodingType::Rle => {
            let runs = RleEncoder::encode_i64(values);
            let mut buf = Vec::new();
            buf.extend_from_slice(&(runs.len() as u64).to_le_bytes());
            for run in &runs {
                buf.extend_from_slice(&run.value.to_le_bytes());
                buf.extend_from_slice(&run.length.to_le_bytes());
            }
            buf
        }
        EncodingType::Delta => {
            let encoded = DeltaEncoder::encode_i64(values);
            bincode::serialize(&encoded).unwrap_or_default()
        }
        EncodingType::Dictionary => {
            let (page, indices) = DictionaryEncoder::encode(values);
            let packed = BitPackEncoder::encode_u32(&indices);
            let mut buf = Vec::new();
            let page_bytes = bincode::serialize(&page).unwrap_or_default();
            buf.extend_from_slice(&(page_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(&page_bytes);
            packed.write_to(&mut buf).unwrap();
            buf
        }
        EncodingType::BitPack => {
            let block = BitPackEncoder::encode_i64(values);
            let mut buf = Vec::new();
            block.write_to(&mut buf).unwrap();
            buf
        }
        EncodingType::Uncompressed => {
            values.iter().flat_map(|v| v.to_le_bytes()).collect()
        }
    }
}

fn encode_strings(values: &[String], encoding: EncodingType) -> Vec<u8> {
    match encoding {
        EncodingType::Dictionary => {
            let (page, indices) = DictionaryEncoder::encode_strings(values);
            let packed = BitPackEncoder::encode_u32(&indices);
            let mut buf = Vec::new();
            let page_bytes = bincode::serialize(&page).unwrap_or_default();
            buf.extend_from_slice(&(page_bytes.len() as u32).to_le_bytes());
            buf.extend_from_slice(&page_bytes);
            packed.write_to(&mut buf).unwrap();
            buf
        }
        _ => {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(values.len() as u64).to_le_bytes());
            for s in values {
                let bytes = s.as_bytes();
                buf.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                buf.extend_from_slice(bytes);
            }
            buf
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::page::PageAllocator;

    fn temp_buffer_manager(name: &str) -> BufferManager {
        let path = std::env::temp_dir().join(format!("tba_pw_{name}.tba"));
        let _ = std::fs::remove_file(&path);
        let file = std::fs::File::options()
            .read(true).write(true).create(true).truncate(true)
            .open(&path).unwrap();
        let page_size = 4096u32;
        let page_count = 256u64;
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        BufferManager::new(alloc, 4096 * 32)
    }

    #[test]
    fn test_write_i64_uncompressed() {
        let mut bm = temp_buffer_manager("i64_uncompressed");
        let mut writer = ColumnPageWriter::new(&mut bm);
        let values: Vec<i64> = (0..100).collect();
        let (page_ids, unc, comp) = writer.write_column_i64(&values, EncodingType::Uncompressed, CompressionType::None).unwrap();
        assert!(!page_ids.is_empty());
        assert_eq!(unc, 800);
        assert_eq!(comp, 800);
    }

    #[test]
    fn test_write_i64_bitpack_lz4() {
        let mut bm = temp_buffer_manager("i64_bitpack_lz4");
        let mut writer = ColumnPageWriter::new(&mut bm);
        let values: Vec<i64> = (1000..1100).collect();
        let (page_ids, _unc, comp) = writer.write_column_i64(&values, EncodingType::BitPack, CompressionType::Lz4).unwrap();
        assert!(!page_ids.is_empty());
        assert!(comp < 800); // should be much smaller
    }

    #[test]
    fn test_write_i64_dictionary_zstd() {
        let mut bm = temp_buffer_manager("i64_dict_zstd");
        let mut writer = ColumnPageWriter::new(&mut bm);
        let values: Vec<i64> = (0..500).map(|i| i % 5).collect();
        let (page_ids, _unc, _comp) = writer.write_column_i64(&values, EncodingType::Dictionary, CompressionType::Zstd).unwrap();
        assert!(!page_ids.is_empty());
    }

    #[test]
    fn test_write_row_group() {
        let mut bm = temp_buffer_manager("row_group");
        let mut writer = ColumnPageWriter::new(&mut bm);

        let rows: Vec<Vec<Value>> = (0..100).map(|i| {
            vec![
                Value::Int(i),
                Value::Float(i as f64 * 1.5),
                Value::String(format!("row_{}", i % 10)),
            ]
        }).collect();

        let col_names = vec!["id".into(), "amount".into(), "status".into()];
        let encodings = vec![EncodingType::Delta, EncodingType::Uncompressed, EncodingType::Dictionary];

        let meta = writer.write_row_group(1, &rows, &col_names, &encodings, CompressionType::Lz4).unwrap();
        assert_eq!(meta.row_count, 100);
        assert_eq!(meta.columns.len(), 3);
        assert_eq!(meta.columns[0].0, "id");
        assert!(meta.columns[0].1.min_value == Some(Value::Int(0)));
        assert!(meta.columns[0].1.max_value == Some(Value::Int(99)));
    }
}
