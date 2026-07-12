# TurBoADB Benchmark — 10M Rows

**Date**: 2026-05-19  
**Rows**: 10,000,000 (5 columns: id, user_id, status, level, amount)  
**Insert time**: 12.47s (801,628 rows/s)  
**Buffer**: 512 MB  
**Branch**: `perf-profile` (rayon parallel aggs + AVX SIMD TopN + u128 sort key + fused pred + APPROX rayon)

## Query Timings

| Query | Time (µs) | Time (ms) | Throughput |
|---|---:|---:|---:|
| COUNT(\*) | 1.36 | 0.001 | metadata |
| SUM(amount) | 10.66 | 0.011 | metadata |
| AVG(level) | 6.17 | 0.006 | metadata |
| MIN+MAX | 32.75 | 0.033 | metadata |
| 5 aggs | 53.41 | 0.053 | metadata |
| COUNT WHERE eq | 3,139 | 3.1 | 3.19B rows/s |
| SUM WHERE gt | 5,500 | 5.5 | 1.82B rows/s |
| COUNT WHERE AND | 5,583 | 5.6 | 1.79B rows/s |
| AVG WHERE lt | 5,536 | 5.5 | 1.81B rows/s |
| SUM WHERE neq | 5,537 | 5.5 | 1.81B rows/s |
| GB status COUNT | 3,782 | 3.8 | 2.64B rows/s |
| GB status SUM | 6,416 | 6.4 | 1.56B rows/s |
| GB 2col COUNT | 5,799 | 5.8 | 1.72B rows/s |
| GB 2col AVG | 11,993 | 12.0 | 834M rows/s |
| GB filter SUM | 6,452 | 6.5 | 1.55B rows/s |
| TOP10 DESC | 6,308 | 6.3 | 1.59B rows/s |
| TOP100 DESC | 6,337 | 6.3 | 1.58B rows/s |
| TOP10 ASC | 6,011 | 6.0 | 1.66B rows/s |
| TOP10 2key | 5,296 | 5.3 | 1.89B rows/s |
| TOP5 OFFSET | 5,898 | 5.9 | 1.70B rows/s |
| APPROX\_CD | 15,966 | 16.0 | 626M rows/s |
| APPROX\_PCT | 35,027 | 35.0 | 285M rows/s |

## Breakdown: TOP10 DESC (hot cache)

| Phase | Time (µs) |
|---|---:|
| Parse+Bind | 1.5 |
| Load (2 cols, cached) | 1 |
| Scan (AVX 4-wide f64 cmp) | 6,480 |
| Sort/project | 7 |

## Key Observations

1. **Metadata queries**: sub-50µs — zero data scan.
2. **Filtered aggs**: 2.2-2.4x faster vs baseline (rayon + fused predicate + branchless mask).
3. **GROUP BY**: 2.2-3.4x faster vs baseline (rayon COUNT, split per-op loops).
4. **TopN 1-key**: 1.27-1.37x faster vs previous (AVX 4-wide scan, 20x faster than scalar pre-rayon baseline).
5. **TopN 2-key**: 4.25x faster vs baseline (u128 composite key + rayon parallel heaps).
6. **APPROX**: 4.7x / 3.4x faster vs baseline (rayon parallel sketch merge).
