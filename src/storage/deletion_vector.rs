use serde::{Deserialize, Serialize};

use crate::storage::bitmap::Bitmap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeletionVector {
    row_group_id: u64,
    bitmap: Bitmap,
    deleted_count: u64,
}

impl DeletionVector {
    pub fn new(row_group_id: u64, row_count: usize) -> Self {
        Self {
            row_group_id,
            bitmap: Bitmap::new(row_count),
            deleted_count: 0,
        }
    }

    pub fn mark_deleted(&mut self, row_offset: usize) {
        if !self.bitmap.contains(row_offset) {
            self.bitmap.set(row_offset);
            self.deleted_count += 1;
        }
    }

    pub fn is_deleted(&self, row_offset: usize) -> bool {
        self.bitmap.contains(row_offset)
    }

    pub fn deleted_count(&self) -> u64 {
        self.deleted_count
    }

    pub fn row_group_id(&self) -> u64 {
        self.row_group_id
    }

    pub fn total_rows(&self) -> usize {
        self.bitmap.len()
    }

    pub fn deletion_ratio(&self) -> f64 {
        if self.bitmap.len() == 0 {
            return 0.0;
        }
        self.deleted_count as f64 / self.bitmap.len() as f64
    }

    pub fn live_row_indices(&self) -> Vec<usize> {
        let mut indices = Vec::new();
        for i in 0..self.bitmap.len() {
            if !self.bitmap.contains(i) {
                indices.push(i);
            }
        }
        indices
    }

    pub fn merge(&mut self, other: &DeletionVector) {
        for i in 0..self.bitmap.len().min(other.bitmap.len()) {
            if other.bitmap.contains(i) && !self.bitmap.contains(i) {
                self.bitmap.set(i);
                self.deleted_count += 1;
            }
        }
    }

    pub fn serialize(&self) -> Vec<u8> {
        bincode::serialize(self).unwrap_or_default()
    }

    pub fn deserialize(data: &[u8]) -> Option<Self> {
        bincode::deserialize(data).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_basic_deletion() {
        let mut dv = DeletionVector::new(1, 100);
        assert_eq!(dv.deleted_count(), 0);
        assert!(!dv.is_deleted(5));

        dv.mark_deleted(5);
        assert!(dv.is_deleted(5));
        assert_eq!(dv.deleted_count(), 1);

        // Marking same row again doesn't double-count
        dv.mark_deleted(5);
        assert_eq!(dv.deleted_count(), 1);
    }

    #[test]
    fn test_deletion_ratio() {
        let mut dv = DeletionVector::new(1, 10);
        dv.mark_deleted(0);
        dv.mark_deleted(1);
        dv.mark_deleted(2);
        assert!((dv.deletion_ratio() - 0.3).abs() < 1e-10);
    }

    #[test]
    fn test_live_row_indices() {
        let mut dv = DeletionVector::new(1, 5);
        dv.mark_deleted(1);
        dv.mark_deleted(3);
        assert_eq!(dv.live_row_indices(), vec![0, 2, 4]);
    }

    #[test]
    fn test_merge() {
        let mut dv1 = DeletionVector::new(1, 10);
        dv1.mark_deleted(0);
        dv1.mark_deleted(2);

        let mut dv2 = DeletionVector::new(1, 10);
        dv2.mark_deleted(2);
        dv2.mark_deleted(4);

        dv1.merge(&dv2);
        assert_eq!(dv1.deleted_count(), 3); // 0, 2, 4
        assert!(dv1.is_deleted(0));
        assert!(dv1.is_deleted(2));
        assert!(dv1.is_deleted(4));
    }

    #[test]
    fn test_serialize_roundtrip() {
        let mut dv = DeletionVector::new(42, 100);
        dv.mark_deleted(10);
        dv.mark_deleted(50);

        let bytes = dv.serialize();
        let dv2 = DeletionVector::deserialize(&bytes).unwrap();
        assert_eq!(dv2.row_group_id(), 42);
        assert_eq!(dv2.deleted_count(), 2);
        assert!(dv2.is_deleted(10));
        assert!(dv2.is_deleted(50));
        assert!(!dv2.is_deleted(11));
    }
}
