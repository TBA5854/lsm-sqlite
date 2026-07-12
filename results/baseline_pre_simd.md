# Pre-SIMD Baseline — 10M Rows

**Date**: 2026-05-18  
**Branch**: `perf-profile` (per-column cache + TopN fixes, before SIMD optimizations)  
**Rows**: 10,000,000 (5 columns: id, user_id, status, level, amount)  
**Buffer**: 512 MB  

## TurBoADB Query Timings

| Query | µs | ms | Throughput |
|---|---:|---:|---:|
| COUNT(\*) | 1.31 | 0.001 | metadata |
| SUM(amount) | 9.32 | 0.009 | metadata |
| AVG(level) | 6.18 | 0.006 | metadata |
| MIN+MAX | 28.08 | 0.028 | metadata |
| 5 aggs | 46.99 | 0.047 | metadata |
| COUNT WHERE eq | 13,283 | 13.3 | 753M rows/s |
| SUM WHERE gt | 22,730 | 22.7 | 440M rows/s |
| COUNT WHERE AND | 21,406 | 21.4 | 467M rows/s |
| AVG WHERE lt | 13,985 | 14.0 | 715M rows/s |
| SUM WHERE neq | 22,529 | 22.5 | 444M rows/s |
| GB status COUNT | 8,202 | 8.2 | 1.22B rows/s |
| GB status SUM | 25,579 | 25.6 | 391M rows/s |
| GB 2col COUNT | 10,083 | 10.1 | 992M rows/s |
| GB 2col AVG | 41,360 | 41.4 | 242M rows/s |
| GB filter SUM | 24,935 | 24.9 | 401M rows/s |
| TOP10 DESC | 176,743 | 176.7 | 57M rows/s |
| TOP100 DESC | 189,398 | 189.4 | 53M rows/s |
| TOP10 ASC | 126,514 | 126.5 | 79M rows/s |
| TOP10 2key | 162,688 | 162.7 | 61M rows/s |
| TOP5 OFFSET | 200,009 | 200.0 | 50M rows/s |
| APPROX\_CD | 91,309 | 91.3 | 110M rows/s |
| APPROX\_PCT | 125,368 | 125.4 | 80M rows/s |

## 4-Engine Comparison

| Query | TurBoADB | SQLite | DuckDB | Polars | Best |
|---|---:|---:|---:|---:|---|
| COUNT(*) | **1.31** | 5,210 | 571 | 16.03 | TurBoADB |
| SUM(amount) | **9.32** | 297,383 | 3,319 | 2,997 | TurBoADB |
| AVG(level) | **6.18** | 250,051 | 3,519 | 4,928 | TurBoADB |
| MIN+MAX | **28.08** | 454,963 | 10,110 | 8,714 | TurBoADB |
| 5 aggs | **46.99** | 770,330 | 12,842 | 11,252 | TurBoADB |
| COUNT WHERE eq | 13,283 | 214,372 | **3,428** | 15,661 | DuckDB |
| SUM WHERE gt | 22,730 | 293,263 | **5,850** | 17,831 | DuckDB |
| COUNT WHERE AND | 21,406 | 237,040 | **6,777** | 23,026 | DuckDB |
| AVG WHERE lt | 13,985 | 236,979 | **4,176** | 6,976 | DuckDB |
| SUM WHERE neq | 22,529 | 306,425 | **6,503** | 23,090 | DuckDB |
| GB status COUNT | 8,202 | 1,474,359 | **4,779** | 10,137 | DuckDB |
| GB status SUM | 25,579 | 1,793,616 | **7,577** | 11,784 | DuckDB |
| GB 2col COUNT | **10,083** | 3,295,885 | 37,951 | 243,192 | TurBoADB |
| GB 2col AVG | 41,360 | 3,638,584 | **38,332** | 345,064 | DuckDB |
| GB filter SUM | 24,935 | 1,011,348 | **8,256** | 27,534 | DuckDB |
| TOP10 DESC | 176,743 | 331,430 | **9,715** | 168,402 | DuckDB |
| TOP100 DESC | 189,398 | 330,576 | **8,712** | 171,107 | DuckDB |
| TOP10 ASC | 126,514 | 324,512 | **9,641** | 134,219 | DuckDB |
| TOP10 2key | 162,688 | 336,991 | **8,239** | 227,124 | DuckDB |
| TOP5 OFFSET | 200,009 | 333,853 | **9,837** | 268,495 | DuckDB |

**Wins**: TurBoADB: 6, SQLite: 0, DuckDB: 14, Polars: 0

## Phase Breakdowns

### GROUP BY status, COUNT(*)
| Phase | µs |
|---|---:|
| Parse+Bind | 3.46 |
| Load (1 col, cached) | 16,425 |
| Load (all 5 cols, cached) | 67,041 |
| Full execute (shortcut) | 8,764 |

### COUNT WHERE status=1
| Phase | µs |
|---|---:|
| Parse+Bind | 3.72 |
| Load (1 col, cached) | 13,304 |
| Full execute (shortcut) | 14,314 |

### TOP10 DESC
| Phase | µs |
|---|---:|
| Parse+Bind | 1.60 |
| Load (2 cols, cached) | 27,723 |
| Full execute (shortcut) | 185,838 |
| Pipeline overhead | 158,113 |

## Insert Performance
- **TurBoADB**: 12.28s (814,152 rows/s)
- **SQLite**: 7.69s
- **DuckDB**: 127.03s
- **Polars**: 0.00s (DataFrame from numpy, no insert)
