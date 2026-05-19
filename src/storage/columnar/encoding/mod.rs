pub mod bitpack;
pub mod delta;
pub mod dictionary;
pub mod rle;

use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EncodingType {
    Uncompressed,
    Rle,
    Delta,
    Dictionary,
    BitPack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CompressionType {
    None,
    Lz4,
    Zstd,
}

pub fn select_encoding(values: &[crate::types::Value], hint: Option<EncodingType>) -> EncodingType {
    if let Some(h) = hint {
        return h;
    }

    if values.is_empty() {
        return EncodingType::Uncompressed;
    }

    match &values[0] {
        crate::types::Value::Int(_) => select_encoding_i64(values),
        crate::types::Value::Float(_) => EncodingType::Uncompressed,
        crate::types::Value::String(_) | crate::types::Value::Json(_) => select_encoding_string(values),
        _ => EncodingType::Uncompressed,
    }
}

fn select_encoding_i64(values: &[crate::types::Value]) -> EncodingType {
    if values.len() < 2 {
        return EncodingType::Uncompressed;
    }

    let nums: Vec<i64> = values.iter().filter_map(|v| {
        if let crate::types::Value::Int(n) = v { Some(*n) } else { None }
    }).collect();

    if nums.len() < 2 {
        return EncodingType::Uncompressed;
    }

    let is_monotonic = nums.windows(2).all(|w| w[1] >= w[0])
        || nums.windows(2).all(|w| w[1] <= w[0]);
    if is_monotonic {
        return EncodingType::Delta;
    }

    let min = *nums.iter().min().unwrap();
    let max = *nums.iter().max().unwrap();
    let range = (max - min) as u64;
    if range <= 65535 {
        return EncodingType::BitPack;
    }

    if dictionary::DictionaryEncoder::should_use(&nums) {
        return EncodingType::Dictionary;
    }

    let mut sorted = nums.clone();
    sorted.sort();
    sorted.dedup();
    let distinct = sorted.len();
    if distinct < values.len() / 2 {
        return EncodingType::Rle;
    }

    EncodingType::Uncompressed
}

fn select_encoding_string(values: &[crate::types::Value]) -> EncodingType {
    if values.len() < 2 {
        return EncodingType::Uncompressed;
    }

    let strings: Vec<String> = values.iter().filter_map(|v| {
        if let crate::types::Value::String(s) = v { Some(s.clone()) } else { None }
    }).collect();

    if dictionary::DictionaryEncoder::should_use_strings(&strings) {
        return EncodingType::Dictionary;
    }

    EncodingType::Uncompressed
}
