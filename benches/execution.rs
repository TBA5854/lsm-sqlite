use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use lsm::execution::operators::aggregate::{AggregateExpr, HashAggregateOperator};
use lsm::execution::operators::filter::{FilterOperator, Predicate};
use lsm::execution::operators::project::{Expression, ProjectOperator};
use lsm::execution::operators::scan::InMemoryScanOperator;
use lsm::execution::operators::sort::{SortOperator, SortOrder};
use lsm::execution::pipeline::{PhysicalOperator, Pipeline};
use lsm::execution::vector::{DataChunk, Vector};
use lsm::types::{DataType, Value};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use rand::Rng;

const VECTOR_SIZE: usize = 2048;

fn make_i64_chunk(n: usize) -> DataChunk {
    let mut rng = ChaCha8Rng::seed_from_u64(42);
    let ids: Vec<i64> = (0..n).map(|i| i as i64).collect();
    let vals: Vec<i64> = (0..n).map(|_| rng.gen_range(0..1000i64)).collect();
    let status: Vec<i64> = (0..n).map(|_| rng.gen_range(0..3i64)).collect();
    DataChunk::new(vec![
        Vector::new_i64(ids),
        Vector::new_i64(vals),
        Vector::new_i64(status),
    ])
}

fn make_chunks(total_rows: usize) -> Vec<DataChunk> {
    let full = total_rows / VECTOR_SIZE;
    let rem = total_rows % VECTOR_SIZE;
    let mut chunks: Vec<DataChunk> = (0..full).map(|_| make_i64_chunk(VECTOR_SIZE)).collect();
    if rem > 0 {
        chunks.push(make_i64_chunk(rem));
    }
    chunks
}

fn schema_3col() -> Vec<(String, DataType)> {
    vec![
        ("id".into(), DataType::Int64),
        ("val".into(), DataType::Int64),
        ("status".into(), DataType::Int64),
    ]
}

// ─── Filter benchmarks ────────────────────────────────────────────────────────

fn bench_filter(c: &mut Criterion) {
    let mut group = c.benchmark_group("filter");
    let schema = schema_3col();

    // selectivities via threshold on val in [0, 1000)
    for (label, threshold) in [("1pct", 990i64), ("10pct", 900i64), ("50pct", 500i64)] {
        let chunk = make_i64_chunk(VECTOR_SIZE);
        group.throughput(Throughput::Elements(VECTOR_SIZE as u64));

        group.bench_function(BenchmarkId::new("i64_gt", label), |b| {
            b.iter(|| {
                let mut filter =
                    FilterOperator::new(Predicate::Gt(1, Value::Int(threshold)), schema.clone());
                filter.execute(Some(chunk.clone())).unwrap()
            });
        });
    }

    // Compound AND predicate: val > 200 AND val < 800
    let chunk = make_i64_chunk(VECTOR_SIZE);
    group.bench_function("compound_and", |b| {
        b.iter(|| {
            let pred = Predicate::And(
                Box::new(Predicate::Gt(1, Value::Int(200))),
                Box::new(Predicate::Lt(1, Value::Int(800))),
            );
            let mut filter = FilterOperator::new(pred, schema.clone());
            filter.execute(Some(chunk.clone())).unwrap()
        });
    });

    group.finish();
}

// ─── Sort benchmarks ──────────────────────────────────────────────────────────

fn bench_sort(c: &mut Criterion) {
    let mut group = c.benchmark_group("sort");

    for n in [2_048usize, 20_480, 102_400] {
        let chunks = make_chunks(n);
        let schema = schema_3col();
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("i64_asc", n), &chunks, |b, chunks| {
            b.iter(|| {
                let scan =
                    InMemoryScanOperator::new(chunks.clone(), schema.clone());
                let sort = SortOperator::new(
                    vec![(1, SortOrder::Asc)],
                    schema.clone(),
                );
                let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(sort)]);
                pipeline.execute().unwrap()
            });
        });
    }

    group.finish();
}

// ─── Project benchmarks ───────────────────────────────────────────────────────

fn bench_project(c: &mut Criterion) {
    let mut group = c.benchmark_group("project");
    let schema = schema_3col();
    let chunk = make_i64_chunk(VECTOR_SIZE);
    group.throughput(Throughput::Elements(VECTOR_SIZE as u64));

    // narrow: select 1 of 3 columns
    group.bench_function("select_1_of_3", |b| {
        b.iter(|| {
            let mut proj = ProjectOperator::new(
                vec![Expression::ColumnRef(1)],
                vec!["val".into()],
                vec![DataType::Int64],
            );
            proj.execute(Some(chunk.clone())).unwrap()
        });
    });

    // computed: val * 2
    group.bench_function("computed_mul2", |b| {
        b.iter(|| {
            let mut proj = ProjectOperator::new(
                vec![Expression::Mul(
                    Box::new(Expression::ColumnRef(1)),
                    Box::new(Expression::Constant(Value::Int(2))),
                )],
                vec!["val2".into()],
                vec![DataType::Int64],
            );
            proj.execute(Some(chunk.clone())).unwrap()
        });
    });

    group.finish();
}

// ─── Aggregate benchmarks ─────────────────────────────────────────────────────

fn bench_aggregate(c: &mut Criterion) {
    let mut group = c.benchmark_group("aggregate");

    let n = 20_480usize;
    let chunks = make_chunks(n);
    let schema = schema_3col();
    group.throughput(Throughput::Elements(n as u64));

    // No GROUP BY — total SUM(val)
    group.bench_function("sum_no_group", |b| {
        b.iter(|| {
            let scan = InMemoryScanOperator::new(chunks.clone(), schema.clone());
            let agg = HashAggregateOperator::new(
                vec![],
                vec![AggregateExpr::Sum(1)],
                vec!["sum_val".into()],
                vec![DataType::Float64],
            );
            let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
            pipeline.execute().unwrap()
        });
    });

    // GROUP BY status (3 groups)
    group.bench_function("sum_group_by_3", |b| {
        b.iter(|| {
            let scan = InMemoryScanOperator::new(chunks.clone(), schema.clone());
            let agg = HashAggregateOperator::new(
                vec![2],
                vec![AggregateExpr::Sum(1)],
                vec!["status".into(), "sum_val".into()],
                vec![DataType::Int64, DataType::Float64],
            );
            let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
            pipeline.execute().unwrap()
        });
    });

    // COUNT DISTINCT via HLL (approx)
    group.bench_function("approx_count_distinct", |b| {
        b.iter(|| {
            let scan = InMemoryScanOperator::new(chunks.clone(), schema.clone());
            let agg = HashAggregateOperator::new(
                vec![],
                vec![AggregateExpr::ApproxCountDistinct(0)],
                vec!["approx_cnt".into()],
                vec![DataType::Float64],
            );
            let mut pipeline = Pipeline::new(vec![Box::new(scan), Box::new(agg)]);
            pipeline.execute().unwrap()
        });
    });

    group.finish();
}

// ─── Combined scan → filter → agg pipeline ───────────────────────────────────

fn bench_scan_filter_agg(c: &mut Criterion) {
    let mut group = c.benchmark_group("scan_filter_agg");

    for n in [10_000usize, 100_000] {
        let chunks = make_chunks(n);
        let schema = schema_3col();
        group.throughput(Throughput::Elements(n as u64));

        group.bench_with_input(BenchmarkId::new("count_where_gt500", n), &chunks, |b, chunks| {
            b.iter(|| {
                let scan = InMemoryScanOperator::new(chunks.clone(), schema.clone());
                let filter = FilterOperator::new(Predicate::Gt(1, Value::Int(500)), schema.clone());
                let agg = HashAggregateOperator::new(
                    vec![],
                    vec![AggregateExpr::Count],
                    vec!["cnt".into()],
                    vec![DataType::Int64],
                );
                let mut pipeline = Pipeline::new(vec![
                    Box::new(scan),
                    Box::new(filter),
                    Box::new(agg),
                ]);
                pipeline.execute().unwrap()
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_filter,
    bench_sort,
    bench_project,
    bench_aggregate,
    bench_scan_filter_agg
);
criterion_main!(benches);
