use crate::storage::buffer::BufferManager;
use crate::storage::columnar::compression;
use crate::storage::columnar::encoding::bitpack::{BitPackDecoder, BitPackedBlock};
use crate::storage::columnar::encoding::delta::{DeltaEncoded, DeltaEncoder};
use crate::storage::columnar::encoding::dictionary::{DictionaryDecoder, DictionaryPage, StringDictionaryPage};
use crate::storage::columnar::encoding::rle::{RleEncoder, RleRunI64};
use crate::storage::columnar::encoding::{CompressionType, EncodingType};
use crate::storage::page::{PageError, PageId};
use crate::types::Value;

pub struct ColumnPageReader<'a> {
    buffer_mgr: &'a mut BufferManager,
}

impl<'a> ColumnPageReader<'a> {
    pub fn new(buffer_mgr: &'a mut BufferManager) -> Self {
        Self { buffer_mgr }
    }

    fn read_pages(&mut self, page_ids: &[PageId]) -> Result<Vec<u8>, PageError> {
        let mut data = Vec::new();
        for &pid in page_ids {
            let page = self.buffer_mgr.fetch_page(pid)?;
            let len = page.header.item_count as usize;
            data.extend_from_slice(&page.data[..len]);
            self.buffer_mgr.unpin(pid);
        }
        Ok(data)
    }

    pub fn read_column_i64(
        &mut self,
        page_ids: &[PageId],
        encoding: EncodingType,
        comp: CompressionType,
    ) -> Result<Vec<i64>, PageError> {
        let compressed = self.read_pages(page_ids)?;
        let encoded = compression::decompress(&compressed, comp)
            .map_err(PageError::Io)?;
        decode_i64(&encoded, encoding)
    }

    pub fn read_column_f64(
        &mut self,
        page_ids: &[PageId],
        comp: CompressionType,
    ) -> Result<Vec<f64>, PageError> {
        let compressed = self.read_pages(page_ids)?;
        let decoded = compression::decompress(&compressed, comp)
            .map_err(PageError::Io)?;
        if decoded.len() % 8 != 0 {
            return Err(PageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "f64 data not aligned to 8 bytes",
            )));
        }
        Ok(decoded.chunks_exact(8)
            .map(|c| f64::from_le_bytes(c.try_into().unwrap()))
            .collect())
    }

    pub fn read_column_strings(
        &mut self,
        page_ids: &[PageId],
        encoding: EncodingType,
        comp: CompressionType,
    ) -> Result<Vec<String>, PageError> {
        let compressed = self.read_pages(page_ids)?;
        let encoded = compression::decompress(&compressed, comp)
            .map_err(PageError::Io)?;
        decode_strings(&encoded, encoding)
    }

    /// Read an integer column and return a Vector, keeping BitPack-encoded data with narrow
    /// bit_width (≤ 16) in packed form instead of decoding to Vec<i64>. This allows the caller
    /// to operate directly on compressed data (32x fewer memory reads for 2-bit columns).
    pub fn read_column_i64_vector(
        &mut self,
        page_ids: &[PageId],
        encoding: EncodingType,
        comp: CompressionType,
    ) -> Result<crate::execution::vector::Vector, PageError> {
        let compressed = self.read_pages(page_ids)?;
        let encoded = compression::decompress(&compressed, comp).map_err(PageError::Io)?;

        if encoding == EncodingType::BitPack && !encoded.is_empty() {
            let mut cursor = std::io::Cursor::new(&encoded);
            let block = BitPackedBlock::read_from(&mut cursor).map_err(PageError::Io)?;
            if block.bit_width <= 16 {
                return Ok(crate::execution::vector::Vector::new_packed_int(
                    block.data, block.bit_width, block.base, block.count,
                ));
            }
            // Wide bit_width — decode normally from the already-parsed block
            return Ok(crate::execution::vector::Vector::new_i64(
                crate::storage::columnar::encoding::bitpack::BitPackDecoder::decode_i64(&block)
            ));
        }

        Ok(crate::execution::vector::Vector::new_i64(decode_i64(&encoded, encoding)?))
    }

    /// For dictionary-encoded VARCHAR columns: return raw bit-packed indices and the per-page
    /// dictionary entries without decoding strings per row. Avoids all per-row string allocation.
    pub fn read_column_string_dict_raw(
        &mut self,
        page_ids: &[PageId],
        comp: CompressionType,
    ) -> Result<(Vec<u32>, Vec<String>), PageError> {
        let compressed = self.read_pages(page_ids)?;
        let encoded = compression::decompress(&compressed, comp).map_err(PageError::Io)?;
        if encoded.len() < 4 {
            return Ok((Vec::new(), Vec::new()));
        }
        let page_len = u32::from_le_bytes(encoded[..4].try_into().unwrap()) as usize;
        if encoded.len() < 4 + page_len {
            return Err(PageError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "String dictionary page data truncated",
            )));
        }
        let dict_page: StringDictionaryPage = bincode::deserialize(&encoded[4..4 + page_len])
            .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
        let mut cursor = std::io::Cursor::new(&encoded[4 + page_len..]);
        let packed = BitPackedBlock::read_from(&mut cursor).map_err(PageError::Io)?;
        let indices = BitPackDecoder::decode_u32(&packed);
        Ok((indices, dict_page.entries))
    }

    pub fn read_column_values(
        &mut self,
        page_ids: &[PageId],
        encoding: EncodingType,
        comp: CompressionType,
        is_float: bool,
        is_string: bool,
    ) -> Result<Vec<Value>, PageError> {
        if is_string {
            let strings = self.read_column_strings(page_ids, encoding, comp)?;
            Ok(strings.into_iter().map(Value::String).collect())
        } else if is_float {
            let floats = self.read_column_f64(page_ids, comp)?;
            Ok(floats.into_iter().map(Value::Float).collect())
        } else {
            let ints = self.read_column_i64(page_ids, encoding, comp)?;
            Ok(ints.into_iter().map(Value::Int).collect())
        }
    }
}

fn decode_i64(data: &[u8], encoding: EncodingType) -> Result<Vec<i64>, PageError> {
    match encoding {
        EncodingType::Rle => {
            if data.len() < 8 {
                return Ok(Vec::new());
            }
            let run_count = u64::from_le_bytes(data[..8].try_into().unwrap()) as usize;
            let body = &data[8..];
            let run_size = 12; // 8 bytes value + 4 bytes length (u32)
            let expected = run_count * run_size;
            if body.len() < expected {
                return Err(PageError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "RLE data truncated",
                )));
            }
            let runs: Vec<RleRunI64> = (0..run_count).map(|i| {
                let off = i * run_size;
                let value = i64::from_le_bytes(body[off..off+8].try_into().unwrap());
                let length = u32::from_le_bytes(body[off+8..off+12].try_into().unwrap());
                RleRunI64::new(value, length)
            }).collect();
            Ok(RleEncoder::decode_i64(&runs))
        }
        EncodingType::Delta => {
            let encoded: DeltaEncoded<i64> = bincode::deserialize(data)
                .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
            Ok(DeltaEncoder::decode_i64(&encoded).to_vec())
        }
        EncodingType::Dictionary => {
            if data.len() < 4 {
                return Ok(Vec::new());
            }
            let page_len = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
            if data.len() < 4 + page_len {
                return Err(PageError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "Dictionary page data truncated",
                )));
            }
            let dict_page: DictionaryPage = bincode::deserialize(&data[4..4+page_len])
                .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
            let mut cursor = std::io::Cursor::new(&data[4+page_len..]);
            let packed = BitPackedBlock::read_from(&mut cursor)
                .map_err(PageError::Io)?;
            let indices = BitPackDecoder::decode_u32(&packed);
            Ok(DictionaryDecoder::decode(&dict_page, &indices))
        }
        EncodingType::BitPack => {
            let mut cursor = std::io::Cursor::new(data);
            let block = BitPackedBlock::read_from(&mut cursor)
                .map_err(PageError::Io)?;
            Ok(BitPackDecoder::decode_i64(&block))
        }
        EncodingType::Uncompressed => {
            if data.len() % 8 != 0 {
                return Err(PageError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "i64 data not aligned to 8 bytes",
                )));
            }
            Ok(data.chunks_exact(8)
                .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
                .collect())
        }
    }
}

fn decode_strings(data: &[u8], encoding: EncodingType) -> Result<Vec<String>, PageError> {
    match encoding {
        EncodingType::Dictionary => {
            if data.len() < 4 {
                return Ok(Vec::new());
            }
            let page_len = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
            if data.len() < 4 + page_len {
                return Err(PageError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "String dictionary page data truncated",
                )));
            }
            let dict_page: StringDictionaryPage = bincode::deserialize(&data[4..4+page_len])
                .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
            let mut cursor = std::io::Cursor::new(&data[4+page_len..]);
            let packed = BitPackedBlock::read_from(&mut cursor)
                .map_err(PageError::Io)?;
            let indices = BitPackDecoder::decode_u32(&packed);
            Ok(DictionaryDecoder::decode_strings(&dict_page, &indices))
        }
        _ => {
            if data.len() < 8 {
                return Ok(Vec::new());
            }
            let count = u64::from_le_bytes(data[..8].try_into().unwrap()) as usize;
            let mut pos = 8;
            let mut result = Vec::with_capacity(count);
            for _ in 0..count {
                if pos + 4 > data.len() {
                    return Err(PageError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "String data truncated",
                    )));
                }
                let len = u32::from_le_bytes(data[pos..pos+4].try_into().unwrap()) as usize;
                pos += 4;
                if pos + len > data.len() {
                    return Err(PageError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "String value truncated",
                    )));
                }
                let s = String::from_utf8(data[pos..pos+len].to_vec())
                    .map_err(|e| PageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
                result.push(s);
                pos += len;
            }
            Ok(result)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::columnar::page_writer::ColumnPageWriter;
    use crate::storage::page::PageAllocator;

    fn temp_buffer_manager(name: &str) -> BufferManager {
        let path = std::env::temp_dir().join(format!("tba_pr_{name}.tba"));
        let _ = std::fs::remove_file(&path);
        let file = std::fs::File::options()
            .read(true).write(true).create(true).truncate(true)
            .open(&path).unwrap();
        let page_size = 4096u32;
        let page_count = 512u64;
        file.set_len(page_count * page_size as u64).unwrap();
        let mut alloc = PageAllocator::new(file, page_size, page_count);
        alloc.initialize_free_list(&[0, 1, 2]);
        BufferManager::new(alloc, 4096 * 64)
    }

    fn roundtrip_i64(name: &str, values: &[i64], enc: EncodingType, comp: CompressionType) {
        let mut bm = temp_buffer_manager(name);
        let page_ids = {
            let mut writer = ColumnPageWriter::new(&mut bm);
            let (pids, _, _) = writer.write_column_i64(values, enc, comp).unwrap();
            pids
        };
        bm.flush_all().unwrap();
        let mut reader = ColumnPageReader::new(&mut bm);
        let decoded = reader.read_column_i64(&page_ids, enc, comp).unwrap();
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_roundtrip_uncompressed_none() {
        let values: Vec<i64> = (0..200).collect();
        roundtrip_i64("unc_none", &values, EncodingType::Uncompressed, CompressionType::None);
    }

    #[test]
    fn test_roundtrip_bitpack_lz4() {
        let values: Vec<i64> = (1000..1200).collect();
        roundtrip_i64("bp_lz4", &values, EncodingType::BitPack, CompressionType::Lz4);
    }

    #[test]
    fn test_roundtrip_delta_zstd() {
        let values: Vec<i64> = (0..500).map(|i| i * 3).collect();
        roundtrip_i64("delta_zstd", &values, EncodingType::Delta, CompressionType::Zstd);
    }

    #[test]
    fn test_roundtrip_dictionary_lz4() {
        let values: Vec<i64> = (0..1000).map(|i| i % 5).collect();
        roundtrip_i64("dict_lz4", &values, EncodingType::Dictionary, CompressionType::Lz4);
    }

    #[test]
    fn test_roundtrip_rle_none() {
        let mut values = Vec::new();
        for v in [10, 20, 30] {
            for _ in 0..50 {
                values.push(v);
            }
        }
        roundtrip_i64("rle_none", &values, EncodingType::Rle, CompressionType::None);
    }

    #[test]
    fn test_roundtrip_f64_lz4() {
        let mut bm = temp_buffer_manager("f64_lz4");
        let values: Vec<f64> = (0..100).map(|i| i as f64 * 1.5).collect();
        let page_ids = {
            let mut writer = ColumnPageWriter::new(&mut bm);
            let (pids, _, _) = writer.write_column_f64(&values, CompressionType::Lz4).unwrap();
            pids
        };
        bm.flush_all().unwrap();
        let mut reader = ColumnPageReader::new(&mut bm);
        let decoded = reader.read_column_f64(&page_ids, CompressionType::Lz4).unwrap();
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_roundtrip_strings_dictionary() {
        let mut bm = temp_buffer_manager("str_dict");
        let values: Vec<String> = (0..200).map(|i| format!("status_{}", i % 5)).collect();
        let page_ids = {
            let mut writer = ColumnPageWriter::new(&mut bm);
            let (pids, _, _) = writer.write_column_strings(&values, EncodingType::Dictionary, CompressionType::Lz4).unwrap();
            pids
        };
        bm.flush_all().unwrap();
        let mut reader = ColumnPageReader::new(&mut bm);
        let decoded = reader.read_column_strings(&page_ids, EncodingType::Dictionary, CompressionType::Lz4).unwrap();
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_roundtrip_strings_uncompressed() {
        let mut bm = temp_buffer_manager("str_unc");
        let values: Vec<String> = (0..50).map(|i| format!("hello_world_{}", i)).collect();
        let page_ids = {
            let mut writer = ColumnPageWriter::new(&mut bm);
            let (pids, _, _) = writer.write_column_strings(&values, EncodingType::Uncompressed, CompressionType::None).unwrap();
            pids
        };
        bm.flush_all().unwrap();
        let mut reader = ColumnPageReader::new(&mut bm);
        let decoded = reader.read_column_strings(&page_ids, EncodingType::Uncompressed, CompressionType::None).unwrap();
        assert_eq!(decoded, values);
    }
}
