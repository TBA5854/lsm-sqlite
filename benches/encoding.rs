use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use lsm::storage::columnar::encoding::{
    bitpack::{BitPackDecoder, BitPackEncoder},
    delta::DeltaEncoder,
    dictionary::{DictionaryDecoder, DictionaryEncoder},
    rle::RleEncoder,
};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use rand::Rng;

// ─── Data generation helpers ──────────────────────────────────────────────────

fn gen_narrow_range(n: usize, base: i64, width: i64) -> Vec<i64> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    (0..n).map(|_| base + rng.gen_range(0..width)).collect()
}

fn gen_sorted_low_card(n: usize, cardinality: usize) -> Vec<i64> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    let mut v: Vec<i64> = (0..n)
        .map(|_| rng.gen_range(0..cardinality as i64))
        .collect();
    v.sort_unstable();
    v
}

fn gen_monotonic(n: usize) -> Vec<i64> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    let mut acc = 0i64;
    (0..n)
        .map(|_| {
            acc += rng.gen_range(1..10);
            acc
        })
        .collect()
}

fn gen_medium_card_i64(n: usize, cardinality: usize) -> Vec<i64> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    (0..n).map(|_| rng.gen_range(0..cardinality as i64)).collect()
}

fn gen_strings(n: usize, cardinality: usize) -> Vec<String> {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    let dict: Vec<String> = (0..cardinality)
        .map(|i| format!("value_{:06}", i))
        .collect();
    (0..n).map(|_| dict[rng.gen_range(0..cardinality)].clone()).collect()
}

// ─── BitPack benchmarks ───────────────────────────────────────────────────────

fn bench_bitpack(c: &mut Criterion) {
    let mut group = c.benchmark_group("bitpack");

    for n in [1_000usize, 10_000, 100_000] {
        let data = gen_narrow_range(n, 1_000_000, 1_000);
        let encoded = BitPackEncoder::encode_i64(&data);

        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("encode", n), &data, |b, d| {
            b.iter(|| BitPackEncoder::encode_i64(d));
        });

        group.bench_with_input(BenchmarkId::new("decode", n), &encoded, |b, e| {
            b.iter(|| BitPackDecoder::decode_i64(e));
        });
    }

    group.finish();
}

// ─── RLE benchmarks ───────────────────────────────────────────────────────────

fn bench_rle(c: &mut Criterion) {
    let mut group = c.benchmark_group("rle");

    for (n, card) in [(10_000usize, 4usize), (100_000, 4), (10_000, 64), (100_000, 64)] {
        let data = gen_sorted_low_card(n, card);
        let encoded = RleEncoder::encode_i64(&data);

        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(
            BenchmarkId::new("encode", format!("n{n}_c{card}")),
            &data,
            |b, d| b.iter(|| RleEncoder::encode_i64(d)),
        );

        group.bench_with_input(
            BenchmarkId::new("decode", format!("n{n}_c{card}")),
            &encoded,
            |b, e| b.iter(|| RleEncoder::decode_i64(e)),
        );
    }

    // aggregate directly on runs without full decode: count per value
    let data = gen_sorted_low_card(100_000, 4);
    let encoded = RleEncoder::encode_i64(&data);
    group.throughput(Throughput::Elements(100_000u64));
    group.bench_function("aggregate_counts_on_runs", |b| {
        b.iter(|| RleEncoder::aggregate_counts_i64(&encoded));
    });

    group.finish();
}

// ─── Delta benchmarks ─────────────────────────────────────────────────────────

fn bench_delta(c: &mut Criterion) {
    let mut group = c.benchmark_group("delta");

    for n in [1_000usize, 10_000, 100_000] {
        let data = gen_monotonic(n);
        let encoded = DeltaEncoder::encode_i64(&data);

        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("encode", n), &data, |b, d| {
            b.iter(|| DeltaEncoder::encode_i64(d));
        });

        group.bench_with_input(BenchmarkId::new("decode", n), &encoded, |b, e| {
            b.iter(|| DeltaEncoder::decode_i64(e));
        });
    }

    group.finish();
}

// ─── Dictionary benchmarks ────────────────────────────────────────────────────

fn bench_dictionary(c: &mut Criterion) {
    let mut group = c.benchmark_group("dictionary");

    for (n, card) in [(10_000usize, 32usize), (100_000, 32), (10_000, 256), (100_000, 256)] {
        let data_i64 = gen_medium_card_i64(n, card);
        let data_str = gen_strings(n, card);

        group.throughput(Throughput::Elements(n as u64));

        let label = format!("n{n}_c{card}");

        group.bench_with_input(
            BenchmarkId::new("encode_i64", &label),
            &data_i64,
            |b, d| b.iter(|| DictionaryEncoder::encode(d)),
        );

        let (dict, indices) = DictionaryEncoder::encode(&data_i64);
        group.bench_with_input(
            BenchmarkId::new("decode_i64", &label),
            &(dict, indices),
            |b, (d, idx)| b.iter(|| DictionaryDecoder::decode(d, idx)),
        );

        group.bench_with_input(
            BenchmarkId::new("encode_str", &label),
            &data_str,
            |b, d| b.iter(|| DictionaryEncoder::encode_strings(d)),
        );
    }

    group.finish();
}

criterion_group!(benches, bench_bitpack, bench_rle, bench_delta, bench_dictionary);
criterion_main!(benches);
