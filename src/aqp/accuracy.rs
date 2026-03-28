pub struct AccuracyCalculator;

impl AccuracyCalculator {
    pub fn calculate_sampling_rate(accuracy_target: f64, k: f64) -> f64 {
        // Simple intuitive sampling: higher target = more samples
        // We use accuracy_target as a baseline.
        let rate = accuracy_target.max(0.01).min(1.0);
        
        rate
    }

    pub fn split_sampling_rate(sampling_rate: f64) -> (f64, f64) {
        let sst_rate = sampling_rate.sqrt();
        let row_rate = sampling_rate.sqrt();
        (sst_rate, row_rate)
    }
}
