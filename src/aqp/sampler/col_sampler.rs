use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;

pub struct ColumnSampler;

impl ColumnSampler {
    pub fn sample_segments(segments: &[String], rate: f64, seed: u64) -> Vec<String> {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        segments.iter()
            .filter(|_| rng.gen_bool(rate.min(1.0).max(0.0)))
            .cloned()
            .collect()
    }

    pub fn should_sample_row_group(segment_idx: usize, group_idx: usize, rate: f64, global_seed: u64) -> bool {
        // RNG: same row-offset seeding logic: seed = global_seed + (segment_index * MAX + group_index)
        let seed = global_seed + (segment_idx as u64 * 1_000_000) + group_idx as u64;
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        rng.gen_bool(rate.min(1.0).max(0.0))
    }
}
