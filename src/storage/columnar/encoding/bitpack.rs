use serde::{Serialize, Deserialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BitPackedBlock {
    pub base: i64,
    pub bit_width: u8,
    pub count: u32,
    pub data: Vec<u8>,
}

pub struct BitPackEncoder;
pub struct BitPackDecoder;

pub fn optimal_bit_width(min: i64, max: i64) -> u8 {
    if min == max { return 0; }
    let range = (max - min) as u64;
    (64 - range.leading_zeros()) as u8
}

impl BitPackEncoder {
    pub fn encode_i64(values: &[i64]) -> BitPackedBlock {
        if values.is_empty() {
            return BitPackedBlock { base: 0, bit_width: 0, count: 0, data: Vec::new() };
        }

        let min = *values.iter().min().unwrap();
        let max = *values.iter().max().unwrap();
        let bit_width = optimal_bit_width(min, max);

        if bit_width == 0 {
            return BitPackedBlock { base: min, bit_width: 0, count: values.len() as u32, data: Vec::new() };
        }

        let total_bits = values.len() as u64 * bit_width as u64;
        let total_bytes = ((total_bits + 7) / 8) as usize;
        let mut data = vec![0u8; total_bytes];

        let mask = if bit_width >= 64 { u64::MAX } else { (1u64 << bit_width) - 1 };

        let mut bit_pos: u64 = 0;
        for &v in values {
            let residual = ((v - min) as u64) & mask;
            pack_bits(&mut data, bit_pos, residual, bit_width);
            bit_pos += bit_width as u64;
        }

        BitPackedBlock { base: min, bit_width, count: values.len() as u32, data }
    }

    pub fn encode_u32(values: &[u32]) -> BitPackedBlock {
        if values.is_empty() {
            return BitPackedBlock { base: 0, bit_width: 0, count: 0, data: Vec::new() };
        }

        let min = *values.iter().min().unwrap() as i64;
        let max = *values.iter().max().unwrap() as i64;
        let bit_width = optimal_bit_width(min, max);

        if bit_width == 0 {
            return BitPackedBlock { base: min, bit_width: 0, count: values.len() as u32, data: Vec::new() };
        }

        let total_bits = values.len() as u64 * bit_width as u64;
        let total_bytes = ((total_bits + 7) / 8) as usize;
        let mut data = vec![0u8; total_bytes];

        let mask = if bit_width >= 64 { u64::MAX } else { (1u64 << bit_width) - 1 };

        let mut bit_pos: u64 = 0;
        for &v in values {
            let residual = ((v as i64 - min) as u64) & mask;
            pack_bits(&mut data, bit_pos, residual, bit_width);
            bit_pos += bit_width as u64;
        }

        BitPackedBlock { base: min, bit_width, count: values.len() as u32, data }
    }
}

impl BitPackDecoder {
    pub fn decode_i64(block: &BitPackedBlock) -> Vec<i64> {
        if block.count == 0 { return Vec::new(); }
        if block.bit_width == 0 {
            return vec![block.base; block.count as usize];
        }

        let mut result = Vec::with_capacity(block.count as usize);
        let mask = if block.bit_width >= 64 { u64::MAX } else { (1u64 << block.bit_width) - 1 };

        let mut bit_pos: u64 = 0;
        for _ in 0..block.count {
            let residual = unpack_bits(&block.data, bit_pos, block.bit_width) & mask;
            result.push(block.base + residual as i64);
            bit_pos += block.bit_width as u64;
        }

        result
    }

    pub fn decode_u32(block: &BitPackedBlock) -> Vec<u32> {
        if block.count == 0 { return Vec::new(); }
        if block.bit_width == 0 {
            return vec![block.base as u32; block.count as usize];
        }

        let mut result = Vec::with_capacity(block.count as usize);
        let mask = if block.bit_width >= 64 { u64::MAX } else { (1u64 << block.bit_width) - 1 };

        let mut bit_pos: u64 = 0;
        for _ in 0..block.count {
            let residual = unpack_bits(&block.data, bit_pos, block.bit_width) & mask;
            result.push((block.base + residual as i64) as u32);
            bit_pos += block.bit_width as u64;
        }

        result
    }
}

/// Unpack a single value at `index` from bit-packed `data` with `bit_width` bits per value.
pub fn unpack_value(data: &[u8], index: u64, bit_width: u8) -> u64 {
    unpack_bits(data, index * bit_width as u64, bit_width)
}

pub fn pack_value(data: &mut [u8], index: u64, value: u64, bit_width: u8) {
    pack_bits(data, index * bit_width as u64, value, bit_width);
}

fn pack_bits(data: &mut [u8], bit_offset: u64, value: u64, bit_width: u8) {
    if bit_width == 0 { return; }

    let mut remaining = bit_width as u64;
    let mut val = value;
    let mut bit_pos = bit_offset;

    while remaining > 0 {
        let byte_idx = (bit_pos / 8) as usize;
        let bit_in_byte = (bit_pos % 8) as u32;
        let bits_avail = 8 - bit_in_byte as u64;
        let bits_to_write = remaining.min(bits_avail);

        let mask = if bits_to_write >= 64 { u64::MAX } else { (1u64 << bits_to_write) - 1 };
        let fragment = (val & mask) as u8;
        data[byte_idx] |= fragment << bit_in_byte;

        val >>= bits_to_write;
        bit_pos += bits_to_write;
        remaining -= bits_to_write;
    }
}

fn unpack_bits(data: &[u8], bit_offset: u64, bit_width: u8) -> u64 {
    if bit_width == 0 { return 0; }

    let mut result: u64 = 0;
    let mut remaining = bit_width as u64;
    let mut bit_pos = bit_offset;
    let mut shift = 0u32;

    while remaining > 0 {
        let byte_idx = (bit_pos / 8) as usize;
        let bit_in_byte = (bit_pos % 8) as u32;
        let bits_avail = 8 - bit_in_byte as u64;
        let bits_to_read = remaining.min(bits_avail);

        let mask = if bits_to_read >= 64 { u64::MAX } else { (1u64 << bits_to_read) - 1 };
        let fragment = ((data[byte_idx] >> bit_in_byte) as u64) & mask;
        result |= fragment << shift;

        shift += bits_to_read as u32;
        bit_pos += bits_to_read;
        remaining -= bits_to_read;
    }

    result
}

impl BitPackedBlock {
    pub fn write_to(&self, writer: &mut impl std::io::Write) -> std::io::Result<()> {
        writer.write_all(&self.base.to_le_bytes())?;
        writer.write_all(&[self.bit_width])?;
        writer.write_all(&self.count.to_le_bytes())?;
        writer.write_all(&(self.data.len() as u32).to_le_bytes())?;
        writer.write_all(&self.data)?;
        Ok(())
    }

    pub fn read_from(reader: &mut impl std::io::Read) -> std::io::Result<Self> {
        let mut buf8 = [0u8; 8];
        reader.read_exact(&mut buf8)?;
        let base = i64::from_le_bytes(buf8);

        let mut bw = [0u8; 1];
        reader.read_exact(&mut bw)?;
        let bit_width = bw[0];

        let mut buf4 = [0u8; 4];
        reader.read_exact(&mut buf4)?;
        let count = u32::from_le_bytes(buf4);

        reader.read_exact(&mut buf4)?;
        let data_len = u32::from_le_bytes(buf4) as usize;

        let mut data = vec![0u8; data_len];
        reader.read_exact(&mut data)?;

        Ok(Self { base, bit_width, count, data })
    }

    pub fn size_bytes(&self) -> usize {
        8 + 1 + 4 + 4 + self.data.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_roundtrip_i64() {
        let values: Vec<i64> = vec![100, 105, 102, 110, 103, 107, 101];
        let block = BitPackEncoder::encode_i64(&values);
        let decoded = BitPackDecoder::decode_i64(&block);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_roundtrip_u32() {
        let values: Vec<u32> = vec![0, 3, 1, 7, 2, 5, 4, 6];
        let block = BitPackEncoder::encode_u32(&values);
        let decoded = BitPackDecoder::decode_u32(&block);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_constant_values() {
        let values = vec![42i64; 100];
        let block = BitPackEncoder::encode_i64(&values);
        assert_eq!(block.bit_width, 0);
        assert!(block.data.is_empty());
        let decoded = BitPackDecoder::decode_i64(&block);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_narrow_range() {
        let values: Vec<i64> = vec![1000, 1001, 1002, 1003];
        let block = BitPackEncoder::encode_i64(&values);
        assert_eq!(block.bit_width, 2);
        assert_eq!(block.base, 1000);
        let decoded = BitPackDecoder::decode_i64(&block);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_wide_range() {
        let values: Vec<i64> = vec![0, 1_000_000];
        let block = BitPackEncoder::encode_i64(&values);
        assert!(block.bit_width >= 20);
        let decoded = BitPackDecoder::decode_i64(&block);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_empty() {
        let values: Vec<i64> = vec![];
        let block = BitPackEncoder::encode_i64(&values);
        assert_eq!(block.count, 0);
        let decoded = BitPackDecoder::decode_i64(&block);
        assert!(decoded.is_empty());
    }

    #[test]
    fn test_single_bit() {
        let values: Vec<i64> = vec![0, 1, 0, 1, 1, 0, 1, 0];
        let block = BitPackEncoder::encode_i64(&values);
        assert_eq!(block.bit_width, 1);
        assert_eq!(block.data.len(), 1);
        let decoded = BitPackDecoder::decode_i64(&block);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_serialization_roundtrip() {
        let values: Vec<i64> = vec![100, 200, 150, 175, 125];
        let block = BitPackEncoder::encode_i64(&values);

        let mut buf = Vec::new();
        block.write_to(&mut buf).unwrap();

        let mut cursor = std::io::Cursor::new(buf);
        let restored = BitPackedBlock::read_from(&mut cursor).unwrap();

        let decoded = BitPackDecoder::decode_i64(&restored);
        assert_eq!(decoded, values);
    }

    #[test]
    fn test_optimal_bit_width() {
        assert_eq!(optimal_bit_width(0, 0), 0);
        assert_eq!(optimal_bit_width(0, 1), 1);
        assert_eq!(optimal_bit_width(0, 3), 2);
        assert_eq!(optimal_bit_width(0, 7), 3);
        assert_eq!(optimal_bit_width(0, 255), 8);
        assert_eq!(optimal_bit_width(100, 103), 2);
    }
}
