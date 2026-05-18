use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use lsm::storage::columnar::compression::{compress, decompress};
use lsm::storage::columnar::encoding::CompressionType;
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use rand::Rng;

/// Structured (compressible) data: repeating pattern with low entropy.
fn make_compressible_bytes(size_bytes: usize) -> Vec<u8> {
    // Simulate RLE-encoded column: short repeating sequences with small variances
    let mut out = Vec::with_capacity(size_bytes);
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    while out.len() < size_bytes {
        let val: u8 = rng.gen_range(0..16);
        let run: usize = rng.gen_range(4..32);
        for _ in 0..run.min(size_bytes - out.len()) {
            out.push(val);
        }
    }
    out
}

/// High-entropy (incompressible) data: random bytes.
fn make_incompressible_bytes(size_bytes: usize) -> Vec<u8> {
    let mut rng = ChaCha8Rng::seed_from_u64(99);
    (0..size_bytes).map(|_| rng.gen_range(0u8..=255u8)).collect()
}

fn bench_compression(c: &mut Criterion) {
    let profiles: &[(&str, fn(usize) -> Vec<u8>)] = &[
        ("compressible", make_compressible_bytes),
        ("incompressible", make_incompressible_bytes),
    ];

    for &(label, data_fn) in profiles {
        let mut group = c.benchmark_group(format!("compression/{label}"));

        for size in [4 * 1024usize, 64 * 1024, 1024 * 1024] {
            let data = data_fn(size);
            group.throughput(Throughput::Bytes(size as u64));

            let lz4_compressed = compress(&data, CompressionType::Lz4).unwrap();
            let zstd_compressed = compress(&data, CompressionType::Zstd).unwrap();

            group.bench_with_input(BenchmarkId::new("lz4/compress", size), &data, |b, d| {
                b.iter(|| compress(d, CompressionType::Lz4).unwrap());
            });

            group.bench_with_input(
                BenchmarkId::new("lz4/decompress", size),
                &lz4_compressed,
                |b, compressed| {
                    b.iter(|| decompress(compressed, CompressionType::Lz4).unwrap());
                },
            );

            group.bench_with_input(BenchmarkId::new("zstd/compress", size), &data, |b, d| {
                b.iter(|| compress(d, CompressionType::Zstd).unwrap());
            });

            group.bench_with_input(
                BenchmarkId::new("zstd/decompress", size),
                &zstd_compressed,
                |b, compressed| {
                    b.iter(|| decompress(compressed, CompressionType::Zstd).unwrap());
                },
            );
        }

        group.finish();
    }
}

criterion_group!(benches, bench_compression);
criterion_main!(benches);
