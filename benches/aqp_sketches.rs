use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use lsm::aqp::cms::CountMinSketch;
use lsm::aqp::tdigest::TDigest;
use lsm::storage::hll::HllSketch;
use lsm::types::Value;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use rand::Rng;

fn make_i64_data(n: usize) -> Vec<i64> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    (0..n).map(|_| rng.gen_range(0..10_000i64)).collect()
}

fn make_f64_data(n: usize) -> Vec<f64> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    (0..n).map(|_| rng.gen_range(0.0..10_000.0f64)).collect()
}

// ─── HLL benchmarks ───────────────────────────────────────────────────────────

fn bench_hll(c: &mut Criterion) {
    let mut group = c.benchmark_group("hll");

    for n in [1_000usize, 10_000, 100_000] {
        let data = make_i64_data(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("add", n), &data, |b, d| {
            b.iter(|| {
                let mut hll = HllSketch::default();
                for &v in d {
                    hll.add_i64(v);
                }
                hll
            });
        });

        // estimate: build once, then bench just the estimate call
        let mut hll = HllSketch::default();
        for &v in &data {
            hll.add_i64(v);
        }
        group.bench_function(BenchmarkId::new("estimate", n), |b| {
            b.iter(|| hll.estimate());
        });
    }

    // merge: two sketches with 10K elements each
    {
        let data_a = make_i64_data(10_000);
        let data_b: Vec<i64> = data_a.iter().map(|x| x + 5000).collect();
        let mut hll_a = HllSketch::default();
        let mut hll_b = HllSketch::default();
        for &v in &data_a { hll_a.add_i64(v); }
        for &v in &data_b { hll_b.add_i64(v); }
        group.bench_function("merge_10k_each", |b| {
            b.iter(|| {
                let mut merged = hll_a.clone();
                merged.merge(&hll_b);
                merged
            });
        });
    }

    group.finish();
}

// ─── TDigest benchmarks ───────────────────────────────────────────────────────

fn bench_tdigest(c: &mut Criterion) {
    let mut group = c.benchmark_group("tdigest");

    for n in [1_000usize, 10_000] {
        let data = make_f64_data(n);
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("add_100", n), &data, |b, d| {
            b.iter(|| {
                let mut td = TDigest::new(100);
                for &v in d {
                    td.add(v);
                }
                td
            });
        });

        let mut td = TDigest::new(100);
        for &v in &data { td.add(v); }
        group.bench_function(BenchmarkId::new("quantile_p99", n), |b| {
            b.iter(|| td.quantile(0.99));
        });
    }

    // merge two digests
    {
        let data = make_f64_data(10_000);
        let mut td_a = TDigest::new(100);
        let mut td_b = TDigest::new(100);
        for (i, &v) in data.iter().enumerate() {
            if i % 2 == 0 { td_a.add(v); } else { td_b.add(v); }
        }
        group.bench_function("merge_5k_each", |b| {
            b.iter(|| {
                let mut merged = td_a.clone();
                merged.merge(&td_b);
                merged
            });
        });
    }

    group.finish();
}

// ─── Count-Min Sketch benchmarks ─────────────────────────────────────────────

fn bench_cms(c: &mut Criterion) {
    let mut group = c.benchmark_group("cms");
    let width = 1024usize;
    let depth = 5usize;

    for n in [1_000usize, 10_000, 100_000] {
        let data: Vec<Value> = make_i64_data(n).into_iter().map(Value::Int).collect();
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("add", n), &data, |b, d| {
            b.iter(|| {
                let mut cms = CountMinSketch::new(width, depth);
                for v in d {
                    cms.add(v, 1);
                }
                cms
            });
        });

        let mut cms = CountMinSketch::new(width, depth);
        for v in &data { cms.add(v, 1); }
        let probe = Value::Int(42);
        group.bench_function(BenchmarkId::new("estimate", n), |b| {
            b.iter(|| cms.estimate(&probe));
        });
    }

    group.finish();
}

criterion_group!(benches, bench_hll, bench_tdigest, bench_cms);
criterion_main!(benches);
