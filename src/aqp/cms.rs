use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use crate::types::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CountMinSketch {
    pub width: usize,
    pub depth: usize,
    table: Vec<Vec<u64>>,
    seeds: Vec<u64>,
    pub total_count: u64,
}

impl CountMinSketch {
    pub fn new(width: usize, depth: usize) -> Self {
        let seeds: Vec<u64> = (0..depth)
            .map(|i| 0x9e3779b97f4a7c15u64.wrapping_mul(i as u64 + 1))
            .collect();
        Self {
            width,
            depth,
            table: vec![vec![0u64; width]; depth],
            seeds,
            total_count: 0,
        }
    }

    pub fn with_error_rate(epsilon: f64, delta: f64) -> Self {
        let width = ((std::f64::consts::E / epsilon).ceil() as usize).max(8);
        let depth = ((1.0 / delta).ln().ceil() as usize).max(3);
        Self::new(width, depth)
    }

    fn hash_value(value: &Value, seed: u64) -> u64 {
        let mut hasher = DefaultHasher::new();
        seed.hash(&mut hasher);
        match value {
            Value::Int(n) => n.hash(&mut hasher),
            Value::Float(f) => f.to_bits().hash(&mut hasher),
            Value::String(s) | Value::Json(s) => s.hash(&mut hasher),
            Value::Array(a) => a.hash(&mut hasher),
            Value::Null => 0u8.hash(&mut hasher),
        }
        hasher.finish()
    }

    pub fn add(&mut self, value: &Value, count: u64) {
        for (row, &seed) in self.seeds.iter().enumerate() {
            let hash = Self::hash_value(value, seed);
            let col = (hash as usize) % self.width;
            self.table[row][col] = self.table[row][col].saturating_add(count);
        }
        self.total_count = self.total_count.saturating_add(count);
    }

    pub fn estimate(&self, value: &Value) -> u64 {
        self.seeds
            .iter()
            .enumerate()
            .map(|(row, &seed)| {
                let hash = Self::hash_value(value, seed);
                let col = (hash as usize) % self.width;
                self.table[row][col]
            })
            .min()
            .unwrap_or(0)
    }

    pub fn merge(&mut self, other: &CountMinSketch) {
        assert_eq!(self.width, other.width, "CMS width mismatch");
        assert_eq!(self.depth, other.depth, "CMS depth mismatch");
        for row in 0..self.depth {
            for col in 0..self.width {
                self.table[row][col] =
                    self.table[row][col].saturating_add(other.table[row][col]);
            }
        }
        self.total_count = self.total_count.saturating_add(other.total_count);
    }

    pub fn heavy_hitters(&self, values: &[Value], min_frequency: f64) -> Vec<(Value, u64)> {
        let threshold = (self.total_count as f64 * min_frequency) as u64;
        values
            .iter()
            .filter_map(|v| {
                let est = self.estimate(v);
                if est >= threshold {
                    Some((v.clone(), est))
                } else {
                    None
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_count() {
        let mut cms = CountMinSketch::new(100, 4);
        let val = Value::Int(42);
        cms.add(&val, 5);
        assert!(cms.estimate(&val) >= 5);
    }

    #[test]
    fn test_different_values() {
        let mut cms = CountMinSketch::new(100, 4);
        for i in 0..50i64 {
            cms.add(&Value::Int(i), 1);
        }
        cms.add(&Value::Int(99), 100);
        assert!(cms.estimate(&Value::Int(99)) >= 100);
        assert!(cms.estimate(&Value::Int(0)) >= 1);
    }

    #[test]
    fn test_merge() {
        let mut cms1 = CountMinSketch::new(100, 4);
        let mut cms2 = CountMinSketch::new(100, 4);
        let val = Value::String("hello".into());
        cms1.add(&val, 10);
        cms2.add(&val, 5);
        cms1.merge(&cms2);
        assert!(cms1.estimate(&val) >= 15);
        assert_eq!(cms1.total_count, 15);
    }

    #[test]
    fn test_overestimate_not_underestimate() {
        let mut cms = CountMinSketch::new(200, 5);
        let val = Value::Int(7);
        for _ in 0..100 {
            cms.add(&val, 1);
        }
        assert!(cms.estimate(&val) >= 100);
    }

    #[test]
    fn test_with_error_rate() {
        let cms = CountMinSketch::with_error_rate(0.01, 0.05);
        assert!(cms.width >= 8);
        assert!(cms.depth >= 3);
    }
}
