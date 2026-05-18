# Optimization Results — Before/After (10M Rows)

**Optimizations applied**:
1. `target-cpu=native` (AVX2/FMA auto-vectorization)
2. Streaming BinaryHeap for TopN (O(N log K) vs O(N log N), O(K) vs O(N) memory)
3. `eval_pred_mask` → `Vec<u8>` with 4-wide unrolled comparisons, bitwise AND/OR
4. Filtered agg: split per-aggregate branchless loops
5. GROUP BY: split per-op accumulation loops
6. TopN re-enabled for ASC + multi-key sort orders

## TiBeAtDB Before → After

| Query | Before (µs) | After (µs) | Speedup |
|---|---:|---:|---:|
| COUNT(\*) | 1.31 | 1.30 | 1.0x |
| SUM(amount) | 9.32 | 10.13 | — |
| AVG(level) | 6.18 | 5.94 | 1.0x |
| MIN+MAX | 28.08 | 26.86 | 1.0x |
| 5 aggs | 46.99 | 46.41 | 1.0x |
| COUNT WHERE eq | 13,283 | 6,819 | **1.9x** |
| SUM WHERE gt | 22,730 | 13,336 | **1.7x** |
| COUNT WHERE AND | 21,406 | 13,341 | **1.6x** |
| AVG WHERE lt | 13,985 | 13,439 | 1.0x |
| SUM WHERE neq | 22,529 | 13,459 | **1.7x** |
| GB status COUNT | 8,202 | 8,410 | — |
| GB status SUM | 25,579 | 16,691 | **1.5x** |
| GB 2col COUNT | 10,083 | 11,226 | — |
| GB 2col AVG | 41,360 | 27,559 | **1.5x** |
| GB filter SUM | 24,935 | 22,140 | 1.1x |
| TOP10 DESC | 176,743 | 8,036 | **22.0x** |
| TOP100 DESC | 189,398 | 8,395 | **22.6x** |
| TOP10 ASC | 126,514 | 7,803 | **16.2x** |
| TOP10 2key | 162,688 | 22,533 | **7.2x** |
| TOP5 OFFSET | 200,009 | 8,074 | **24.8x** |
| APPROX\_CD | 91,309 | 75,744 | 1.2x |
| APPROX\_PCT | 125,368 | 119,588 | 1.0x |

## 4-Engine Comparison (post-optimization wins)

| Engine | Wins Before | Wins After |
|---|---:|---:|
| TiBeAtDB | 6 | 10 |
| DuckDB | 14 | 10 |
| SQLite | 0 | 0 |
| Polars | 0 | 0 |

## New wins for TiBeAtDB
- TOP10 DESC (8.0ms vs DuckDB 9.7ms)
- TOP100 DESC (8.4ms vs DuckDB 8.6ms)
- TOP10 ASC (7.8ms vs DuckDB 9.4ms)
- TOP5 OFFSET (8.1ms vs DuckDB 9.3ms)

## Remaining gaps vs DuckDB
- Filtered aggs: TiBeAtDB 7-13ms vs DuckDB 4-7ms (~2x)
- GROUP BY SUM: TiBeAtDB 16.7ms vs DuckDB 7.2ms (~2.3x)
- GROUP BY filter SUM: TiBeAtDB 22.1ms vs DuckDB 8.7ms (~2.5x)
