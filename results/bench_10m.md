# TiBeAtDB Benchmark — 10M Rows

**Date**: 2026-05-18  
**Rows**: 10,000,000 (5 columns: id, user_id, status, level, amount)  
**Insert time**: 12.47s (801,628 rows/s)  
**Buffer**: 512 MB  
**Branch**: `perf-profile` (streaming heap + branchless mask + split-op loops + target-cpu=native)

## Query Timings

| Query | Time (µs) | Time (ms) | Throughput |
|---|---:|---:|---:|
| COUNT(\*) | 1.30 | 0.001 | metadata |
| SUM(amount) | 10.13 | 0.010 | metadata |
| AVG(level) | 5.94 | 0.006 | metadata |
| MIN+MAX | 26.86 | 0.027 | metadata |
| 5 aggs | 46.41 | 0.046 | metadata |
| COUNT WHERE eq | 6,819 | 6.8 | 1.47B rows/s |
| SUM WHERE gt | 13,336 | 13.3 | 750M rows/s |
| COUNT WHERE AND | 13,341 | 13.3 | 750M rows/s |
| AVG WHERE lt | 13,439 | 13.4 | 744M rows/s |
| SUM WHERE neq | 13,459 | 13.5 | 743M rows/s |
| GB status COUNT | 8,410 | 8.4 | 1.19B rows/s |
| GB status SUM | 16,691 | 16.7 | 599M rows/s |
| GB 2col COUNT | 11,226 | 11.2 | 891M rows/s |
| GB 2col AVG | 27,559 | 27.6 | 363M rows/s |
| GB filter SUM | 22,140 | 22.1 | 452M rows/s |
| TOP10 DESC | 8,036 | 8.0 | 1.24B rows/s |
| TOP100 DESC | 8,395 | 8.4 | 1.19B rows/s |
| TOP10 ASC | 7,803 | 7.8 | 1.28B rows/s |
| TOP10 2key | 22,533 | 22.5 | 444M rows/s |
| TOP5 OFFSET | 8,074 | 8.1 | 1.24B rows/s |
| APPROX\_CD | 75,744 | 75.7 | 132M rows/s |
| APPROX\_PCT | 119,588 | 119.6 | 84M rows/s |

## Breakdown: GROUP BY status, COUNT(*)

| Phase | Time (µs) |
|---|---:|
| Parse+Bind | 2.07 |
| Load (1 col, cached) | 14,506 |
| Load (all 5 cols, cached) | 64,856 |
| Full execute (shortcut) | 8,455 |

## Breakdown: COUNT WHERE status=1

| Phase | Time (µs) |
|---|---:|
| Parse+Bind | 3.37 |
| Load (1 col, cached) | 13,119 |
| Full execute (shortcut) | 6,813 |

## Breakdown: TOP10 DESC

| Phase | Time (µs) |
|---|---:|
| Parse+Bind | 1.49 |
| Load (2 cols, cached) | 25,860 |
| Full execute (shortcut) | 8,136 |

## Key Observations

1. **Metadata queries**: sub-50µs — unchanged, zero data scan.
2. **Filtered aggs**: 1.5-2x faster (branchless mask + per-agg loops + target-cpu=native).
3. **GROUP BY**: 1.5x faster (split per-op accumulation loops).
4. **TopN**: 16-25x faster (streaming BinaryHeap eliminates 240MB allocation + O(N) sort).
5. **TopN ASC/multi-key**: now handled by shortcut (was falling through to pipeline).
