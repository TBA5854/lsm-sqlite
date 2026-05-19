use std::collections::HashMap;
use std::io::{Read, Write};

use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DictionaryPage {
    pub entries: Vec<i64>,
    pub index_width: u8,
}

pub struct DictionaryEncoder;
pub struct DictionaryDecoder;

impl DictionaryEncoder {
    pub fn encode(values: &[i64]) -> (DictionaryPage, Vec<u32>) {
        let mut value_to_idx: HashMap<i64, u32> = HashMap::new();
        let mut entries = Vec::new();
        let mut indices = Vec::with_capacity(values.len());

        for &v in values {
            let idx = match value_to_idx.get(&v) {
                Some(&idx) => idx,
                None => {
                    let idx = entries.len() as u32;
                    entries.push(v);
                    value_to_idx.insert(v, idx);
                    idx
                }
            };
            indices.push(idx);
        }

        let index_width = if entries.is_empty() {
            0
        } else {
            let max_idx = entries.len() - 1;
            if max_idx == 0 { 1 } else { (64 - (max_idx as u64).leading_zeros()) as u8 }
        };

        (DictionaryPage { entries, index_width }, indices)
    }

    pub fn encode_strings(values: &[String]) -> (StringDictionaryPage, Vec<u32>) {
        let mut value_to_idx: HashMap<String, u32> = HashMap::new();
        let mut entries = Vec::new();
        let mut indices = Vec::with_capacity(values.len());

        for v in values {
            let idx = match value_to_idx.get(v) {
                Some(&idx) => idx,
                None => {
                    let idx = entries.len() as u32;
                    entries.push(v.clone());
                    value_to_idx.insert(v.clone(), idx);
                    idx
                }
            };
            indices.push(idx);
        }

        let index_width = if entries.is_empty() {
            0
        } else {
            let max_idx = entries.len() - 1;
            if max_idx == 0 { 1 } else { (64 - (max_idx as u64).leading_zeros()) as u8 }
        };

        (StringDictionaryPage { entries, index_width }, indices)
    }

    pub fn should_use(values: &[i64]) -> bool {
        if values.len() < 2 { return false; }
        let mut seen = HashMap::new();
        for &v in values {
            *seen.entry(v).or_insert(0u32) += 1;
        }
        let distinct = seen.len();
        distinct < values.len() / 2 && distinct < 65536
    }

    pub fn should_use_strings(values: &[String]) -> bool {
        if values.len() < 2 { return false; }
        let mut seen = HashMap::new();
        for v in values {
            *seen.entry(v.as_str()).or_insert(0u32) += 1;
        }
        let distinct = seen.len();
        distinct < values.len() / 2 && distinct < 65536
    }
}

impl DictionaryDecoder {
    pub fn decode(page: &DictionaryPage, indices: &[u32]) -> Vec<i64> {
        indices.iter().map(|&idx| page.entries[idx as usize]).collect()
    }

    pub fn decode_strings(page: &StringDictionaryPage, indices: &[u32]) -> Vec<String> {
        indices.iter().map(|&idx| page.entries[idx as usize].clone()).collect()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StringDictionaryPage {
    pub entries: Vec<String>,
    pub index_width: u8,
}

impl DictionaryPage {
    pub fn write_to(&self, writer: &mut impl Write) -> std::io::Result<()> {
        let data = bincode::serialize(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        writer.write_all(&(data.len() as u32).to_le_bytes())?;
        writer.write_all(&data)?;
        Ok(())
    }

    pub fn read_from(reader: &mut impl Read) -> std::io::Result<Self> {
        let mut len_buf = [0u8; 4];
        reader.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut data = vec![0u8; len];
        reader.read_exact(&mut data)?;
        bincode::deserialize(&data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

impl StringDictionaryPage {
    pub fn write_to(&self, writer: &mut impl Write) -> std::io::Result<()> {
        let data = bincode::serialize(self)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))?;
        writer.write_all(&(data.len() as u32).to_le_bytes())?;
        writer.write_all(&data)?;
        Ok(())
    }

    pub fn read_from(reader: &mut impl Read) -> std::io::Result<Self> {
        let mut len_buf = [0u8; 4];
        reader.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;
        let mut data = vec![0u8; len];
        reader.read_exact(&mut data)?;
        bincode::deserialize(&data)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_i64() {
        let values = vec![10, 20, 10, 30, 20, 10, 30, 30, 10];
        let (page, indices) = DictionaryEncoder::encode(&values);

        assert_eq!(page.entries.len(), 3);
        assert!(page.index_width <= 2);

        let decoded = DictionaryDecoder::decode(&page, &indices);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_encode_decode_strings() {
        let values: Vec<String> = vec!["active", "inactive", "active", "pending", "active"]
            .into_iter().map(String::from).collect();
        let (page, indices) = DictionaryEncoder::encode_strings(&values);

        assert_eq!(page.entries.len(), 3);
        let decoded = DictionaryDecoder::decode_strings(&page, &indices);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_should_use() {
        let low_cardinality = vec![1, 2, 3, 1, 2, 3, 1, 2, 3, 1];
        assert!(DictionaryEncoder::should_use(&low_cardinality));

        let high_cardinality: Vec<i64> = (0..100).collect();
        assert!(!DictionaryEncoder::should_use(&high_cardinality));
    }

    #[test]
    fn test_roundtrip_serialization() {
        let values = vec![5, 10, 5, 15, 10];
        let (page, _) = DictionaryEncoder::encode(&values);

        let mut buf = Vec::new();
        page.write_to(&mut buf).unwrap();

        let mut cursor = std::io::Cursor::new(buf);
        let restored = DictionaryPage::read_from(&mut cursor).unwrap();
        assert_eq!(restored.entries, page.entries);
        assert_eq!(restored.index_width, page.index_width);
    }

    #[test]
    fn test_single_value() {
        let values = vec![42, 42, 42, 42];
        let (page, indices) = DictionaryEncoder::encode(&values);
        assert_eq!(page.entries, vec![42]);
        assert!(indices.iter().all(|&i| i == 0));
        let decoded = DictionaryDecoder::decode(&page, &indices);
        assert_eq!(decoded, values);
    }
}
