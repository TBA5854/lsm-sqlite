pub struct AccuracyCalculator;

impl AccuracyCalculator {
    pub fn calculate_sampling_rate(accuracy_target: f64, k: f64) -> f64 {
        let rate = (1.0 - accuracy_target).powf(k);
        rate.max(0.0001).min(1.0)
    }

    pub fn split_sampling_rate(sampling_rate: f64) -> (f64, f64) {
        let sst_rate = sampling_rate.sqrt();
        let row_rate = sampling_rate.sqrt();
        (sst_rate, row_rate)
    }

    pub fn calculate_required_sample_size(variance: f64, accuracy_target: f64, k: f64) -> f64 {
        if variance == 0.0 {
            return 100.0;
        }
        let target_error = 1.0 - accuracy_target;
        let n = (k * variance.sqrt() / target_error).powi(2);
        n.max(100.0)
    }

    pub fn parse_mode(mode: &str) -> AqpMode {
        match mode.to_lowercase().as_str() {
            "fast" => AqpMode::Fast,
            "accurate" => AqpMode::Accurate,
            "off" => AqpMode::Off,
            _ => AqpMode::Balanced,
        }
    }

    pub fn mode_settings(mode: AqpMode) -> AqpSettings {
        match mode {
            AqpMode::Fast => AqpSettings {
                accuracy_target: 0.8,
                k: 1.5,
                use_sampling: true,
                sample_rate: 0.1,
                tdigest_compression: 50,
                min_filtered_rows: 50,
                max_relative_error: 0.2,
            },
            AqpMode::Balanced => AqpSettings {
                accuracy_target: 0.9,
                k: 2.0,
                use_sampling: true,
                sample_rate: 0.3,
                tdigest_compression: 100,
                min_filtered_rows: 100,
                max_relative_error: 0.1,
            },
            AqpMode::Accurate => AqpSettings {
                accuracy_target: 0.99,
                k: 3.0,
                use_sampling: false,
                sample_rate: 1.0,
                tdigest_compression: 200,
                min_filtered_rows: 200,
                max_relative_error: 0.01,
            },
            AqpMode::Off => AqpSettings {
                accuracy_target: 1.0,
                k: 1.0,
                use_sampling: false,
                sample_rate: 1.0,
                tdigest_compression: 100,
                min_filtered_rows: 0,
                max_relative_error: 0.0,
            },
        }
    }

    /// 95% confidence interval around an estimated mean/sum using CLT.
    /// Uses finite-population correction when total_size is known.
    pub fn confidence_interval(
        estimate: f64,
        sample_size: u64,
        total_size: u64,
        std_dev: f64,
    ) -> (f64, f64) {
        if sample_size == 0 {
            return (f64::NEG_INFINITY, f64::INFINITY);
        }
        let n = sample_size as f64;
        let n_total = total_size as f64;
        let z = 1.96; // 95% confidence
        let fpc = if total_size > 0 && sample_size < total_size {
            ((n_total - n) / n_total).sqrt()
        } else {
            1.0
        };
        let margin = z * (std_dev / n.sqrt()) * fpc;
        (estimate - margin, estimate + margin)
    }

    /// Confidence interval for a proportion p = count / sample_size (Wald interval).
    pub fn proportion_confidence_interval(count: u64, sample_size: u64) -> (f64, f64) {
        if sample_size == 0 {
            return (0.0, 1.0);
        }
        let n = sample_size as f64;
        let p = count as f64 / n;
        let z = 1.96;
        let margin = z * (p * (1.0 - p) / n).sqrt();
        ((p - margin).max(0.0), (p + margin).min(1.0))
    }

    /// Returns true when a confidence interval [lower, upper] is tight enough
    /// relative to its midpoint to satisfy the accuracy target.
    /// accuracy_target = 0.95 means the interval width must be ≤ 10% of midpoint
    /// (i.e., ±5%).
    pub fn meets_target(lower: f64, upper: f64, accuracy_target: f64) -> bool {
        let midpoint = (lower + upper) / 2.0;
        if midpoint.abs() < 1e-12 {
            return upper - lower < 1e-9;
        }
        let relative_half_width = (upper - lower) / (2.0 * midpoint.abs());
        relative_half_width <= (1.0 - accuracy_target)
    }

    /// Neyman-optimal allocation: assign sample rates per stratum proportional
    /// to stratum size × estimated std_dev (proxy: sqrt(size)).
    pub fn stratified_rates(group_sizes: &[u64], target_accuracy: f64) -> Vec<f64> {
        if group_sizes.is_empty() {
            return vec![];
        }
        let weights: Vec<f64> = group_sizes
            .iter()
            .map(|&s| (s as f64) * (s as f64).sqrt())
            .collect();
        let total_weight: f64 = weights.iter().sum();
        if total_weight == 0.0 {
            return vec![1.0; group_sizes.len()];
        }
        // Base rate from the target: use (1 - target) as the allowable error
        let base_rate = (1.0 - target_accuracy).max(0.01);
        weights
            .iter()
            .map(|&w| (w / total_weight / base_rate).clamp(0.01, 1.0))
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AqpMode {
    Fast,
    Balanced,
    Accurate,
    Off,
}

#[derive(Debug, Clone)]
pub struct AqpSettings {
    pub accuracy_target: f64,
    pub k: f64,
    pub use_sampling: bool,
    pub sample_rate: f64,
    pub tdigest_compression: usize,
    pub min_filtered_rows: usize,
    pub max_relative_error: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_confidence_interval_known_distribution() {
        // Mean = 100, std_dev = 10, sample = 100, total = 1000
        let (lo, hi) = AccuracyCalculator::confidence_interval(100.0, 100, 1000, 10.0);
        assert!(lo < 100.0 && hi > 100.0);
        assert!((hi - lo) < 5.0);
    }

    #[test]
    fn test_proportion_ci() {
        let (lo, hi) = AccuracyCalculator::proportion_confidence_interval(50, 100);
        assert!((lo - 0.402).abs() < 0.01);
        assert!((hi - 0.598).abs() < 0.01);
    }

    #[test]
    fn test_meets_target() {
        assert!(AccuracyCalculator::meets_target(95.0, 105.0, 0.90));
        assert!(!AccuracyCalculator::meets_target(80.0, 120.0, 0.95));
    }

    #[test]
    fn test_stratified_rates_sum() {
        let sizes = vec![100u64, 500, 200, 50];
        let rates = AccuracyCalculator::stratified_rates(&sizes, 0.90);
        assert_eq!(rates.len(), 4);
        for r in &rates {
            assert!(*r > 0.0 && *r <= 1.0);
        }
    }

    #[test]
    fn test_zero_sample_ci() {
        let (lo, hi) = AccuracyCalculator::confidence_interval(0.0, 0, 100, 1.0);
        assert!(lo.is_infinite() || hi.is_infinite());
    }
}
