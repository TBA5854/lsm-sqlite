use crate::aqp::accuracy::AccuracyCalculator;
use crate::aqp::tdigest::TDigest;
use crate::storage::hll::HllSketch;
use crate::types::Value;

/// One intermediate or final estimate produced during progressive execution.
#[derive(Debug, Clone)]
pub struct ProgressiveResult {
    pub current_estimate: f64,
    pub confidence_interval: (f64, f64),
    pub rows_processed: u64,
    pub rows_total: u64,
    pub is_final: bool,
}

impl ProgressiveResult {
    pub fn progress_pct(&self) -> f64 {
        if self.rows_total == 0 {
            100.0
        } else {
            (self.rows_processed as f64 / self.rows_total as f64) * 100.0
        }
    }
}

/// Which aggregate function to compute progressively.
#[derive(Debug, Clone)]
pub enum ProgressiveAgg {
    Sum,
    Count,
    /// Approximate distinct count via HLL
    ApproxCountDistinct,
    /// Approximate percentile via t-Digest
    ApproxPercentile(f64),
}

/// Drives row-group-by-row-group progressive aggregate execution.
pub struct ProgressiveExecutor {
    accuracy_target: f64,
}

impl ProgressiveExecutor {
    pub fn new(accuracy_target: f64) -> Self {
        Self { accuracy_target }
    }

    /// Execute a progressive aggregate over pre-loaded row groups.
    /// Each row group is supplied as a `Vec<f64>` of the relevant column values.
    /// `callback` is invoked after each row group with an intermediate result.
    /// Returns the final result (exact or early-stopped approximate).
    pub fn execute<F>(
        &self,
        agg: &ProgressiveAgg,
        row_groups: &[Vec<f64>],
        mut callback: F,
    ) -> ProgressiveResult
    where
        F: FnMut(&ProgressiveResult),
    {
        let rows_total: u64 = row_groups.iter().map(|rg| rg.len() as u64).sum();
        let mut rows_processed = 0u64;

        match agg {
            ProgressiveAgg::Sum | ProgressiveAgg::Count => {
                self.run_sum_count(agg, row_groups, rows_total, &mut rows_processed, &mut callback)
            }
            ProgressiveAgg::ApproxCountDistinct => {
                self.run_hll(row_groups, rows_total, &mut rows_processed, &mut callback)
            }
            ProgressiveAgg::ApproxPercentile(q) => {
                self.run_percentile(*q, row_groups, rows_total, &mut rows_processed, &mut callback)
            }
        }
    }

    fn run_sum_count<F>(
        &self,
        agg: &ProgressiveAgg,
        row_groups: &[Vec<f64>],
        rows_total: u64,
        rows_processed: &mut u64,
        callback: &mut F,
    ) -> ProgressiveResult
    where
        F: FnMut(&ProgressiveResult),
    {
        let is_count = matches!(agg, ProgressiveAgg::Count);
        let mut running_sum = 0.0f64;
        let mut running_count = 0u64;
        let mut all_values: Vec<f64> = Vec::new();

        for rg in row_groups {
            if is_count {
                running_sum += rg.len() as f64;
            } else {
                running_sum += rg.iter().sum::<f64>();
            }
            running_count += rg.len() as u64;
            all_values.extend_from_slice(rg);
            *rows_processed += rg.len() as u64;

            let std_dev = sample_std_dev(&all_values);
            let scale = if rows_total > 0 {
                rows_total as f64 / running_count as f64
            } else {
                1.0
            };
            let estimate = running_sum * scale;
            let (lo, hi) = AccuracyCalculator::confidence_interval(
                estimate,
                running_count,
                rows_total,
                std_dev * scale,
            );

            let is_final = *rows_processed >= rows_total
                || AccuracyCalculator::meets_target(lo, hi, self.accuracy_target);

            let result = ProgressiveResult {
                current_estimate: estimate,
                confidence_interval: (lo, hi),
                rows_processed: *rows_processed,
                rows_total,
                is_final,
            };
            callback(&result);
            if is_final {
                return result;
            }
        }

        ProgressiveResult {
            current_estimate: running_sum,
            confidence_interval: (running_sum, running_sum),
            rows_processed: *rows_processed,
            rows_total,
            is_final: true,
        }
    }

    fn run_hll<F>(
        &self,
        row_groups: &[Vec<f64>],
        rows_total: u64,
        rows_processed: &mut u64,
        callback: &mut F,
    ) -> ProgressiveResult
    where
        F: FnMut(&ProgressiveResult),
    {
        let mut sketch = HllSketch::default();

        for rg in row_groups {
            for &v in rg {
                sketch.add_value(&Value::Int(v as i64));
            }
            *rows_processed += rg.len() as u64;

            let estimate = sketch.estimate();
            let scale = if rows_total > 0 && *rows_processed < rows_total {
                rows_total as f64 / *rows_processed as f64
            } else {
                1.0
            };
            let scaled = estimate * scale;
            let margin = scaled * 0.05; // HLL has ~2% std error; use 5% as CI
            let is_final = *rows_processed >= rows_total;

            let result = ProgressiveResult {
                current_estimate: scaled,
                confidence_interval: (scaled - margin, scaled + margin),
                rows_processed: *rows_processed,
                rows_total,
                is_final,
            };
            callback(&result);
            if is_final {
                return result;
            }
        }

        let final_est = sketch.estimate();
        ProgressiveResult {
            current_estimate: final_est,
            confidence_interval: (final_est * 0.95, final_est * 1.05),
            rows_processed: *rows_processed,
            rows_total,
            is_final: true,
        }
    }

    fn run_percentile<F>(
        &self,
        quantile: f64,
        row_groups: &[Vec<f64>],
        rows_total: u64,
        rows_processed: &mut u64,
        callback: &mut F,
    ) -> ProgressiveResult
    where
        F: FnMut(&ProgressiveResult),
    {
        let mut digest = TDigest::new(100);

        for rg in row_groups {
            for &v in rg {
                digest.add(v);
            }
            *rows_processed += rg.len() as u64;

            let estimate = digest.quantile(quantile).unwrap_or(0.0);
            let margin = estimate.abs() * 0.05;
            let is_final = *rows_processed >= rows_total;

            let result = ProgressiveResult {
                current_estimate: estimate,
                confidence_interval: (estimate - margin, estimate + margin),
                rows_processed: *rows_processed,
                rows_total,
                is_final,
            };
            callback(&result);
            if is_final {
                return result;
            }
        }

        let final_est = digest.quantile(quantile).unwrap_or(0.0);
        ProgressiveResult {
            current_estimate: final_est,
            confidence_interval: (final_est * 0.95, final_est * 1.05),
            rows_processed: *rows_processed,
            rows_total,
            is_final: true,
        }
    }
}

fn sample_std_dev(values: &[f64]) -> f64 {
    let n = values.len();
    if n < 2 {
        return 0.0;
    }
    let mean = values.iter().sum::<f64>() / n as f64;
    let variance = values.iter().map(|&v| (v - mean).powi(2)).sum::<f64>() / (n - 1) as f64;
    variance.sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_progressive_sum_converges() {
        let executor = ProgressiveExecutor::new(0.90);
        let rgs: Vec<Vec<f64>> = (1..=10).map(|i| vec![i as f64 * 10.0; 100]).collect();
        let mut callback_count = 0;
        let result = executor.execute(&ProgressiveAgg::Sum, &rgs, |_| {
            callback_count += 1;
        });
        assert!(result.is_final);
        assert!(callback_count >= 1);
        assert!(result.current_estimate > 0.0);
    }

    #[test]
    fn test_progressive_count() {
        let executor = ProgressiveExecutor::new(0.95);
        let rgs: Vec<Vec<f64>> = vec![vec![0.0; 1000], vec![0.0; 500]];
        let result = executor.execute(&ProgressiveAgg::Count, &rgs, |_| {});
        assert!(result.is_final);
        assert!((result.current_estimate - 1500.0).abs() < 1.0);
    }

    #[test]
    fn test_progressive_percentile() {
        let executor = ProgressiveExecutor::new(0.90);
        let values: Vec<f64> = (1..=1000).map(|i| i as f64).collect();
        let rgs = vec![values];
        let result = executor.execute(&ProgressiveAgg::ApproxPercentile(0.5), &rgs, |_| {});
        assert!(result.is_final);
        assert!(result.current_estimate >= 400.0 && result.current_estimate <= 600.0);
    }

    #[test]
    fn test_progress_pct() {
        let r = ProgressiveResult {
            current_estimate: 100.0,
            confidence_interval: (95.0, 105.0),
            rows_processed: 500,
            rows_total: 1000,
            is_final: false,
        };
        assert!((r.progress_pct() - 50.0).abs() < 1e-9);
    }

    #[test]
    fn test_approx_count_distinct_progressive() {
        let executor = ProgressiveExecutor::new(0.90);
        let values: Vec<f64> = (0..200).map(|i| i as f64).collect();
        let rgs = vec![values];
        let result = executor.execute(&ProgressiveAgg::ApproxCountDistinct, &rgs, |_| {});
        assert!(result.is_final);
        // Should be roughly 200 distinct values
        assert!(result.current_estimate > 100.0);
    }
}
