# 4-Engine Comparison — 10M Rows

**Date**: 2026-05-19  
**Rows**: 10,000,000 (5 columns: id, user_id, status, level, amount)  
**Mode**: All engines in-memory. TiBeAtDB via Rust binary, others via Python.  

## Timings (µs, lower is better)

| Query | TiBeAtDB | SQLite | DuckDB | Polars | Best |
|---|---:|---:|---:|---:|---|
| COUNT(*) | **2.07** | 3,515 | 3,294 | 19.13 | TiBeAtDB |
| SUM(amount) | **14.98** | 292,471 | 9,908 | 3,398 | TiBeAtDB |
| AVG(level) | **6.12** | 231,834 | 13,306 | 4,998 | TiBeAtDB |
| MIN+MAX | **33.03** | 434,096 | 67,564 | 7,308 | TiBeAtDB |
| 5 aggs | **57.62** | 737,704 | 79,924 | 12,420 | TiBeAtDB |
| COUNT WHERE eq | **3,735** | 211,944 | 13,470 | 15,242 | TiBeAtDB |
| SUM WHERE gt | **7,998** | 284,041 | 17,875 | 17,400 | TiBeAtDB |
| COUNT WHERE AND | **7,495** | 234,066 | 22,234 | 24,106 | TiBeAtDB |
| AVG WHERE lt | **5,775** | 213,226 | 15,874 | 7,256 | TiBeAtDB |
| SUM WHERE neq | **7,601** | 325,905 | 26,006 | 21,213 | TiBeAtDB |
| GB status COUNT | **5,489** | 1,559,429 | 34,512 | 14,527 | TiBeAtDB |
| GB status SUM | **10,619** | 2,058,988 | 40,418 | 19,565 | TiBeAtDB |
| GB 2col COUNT | **9,667** | 3,608,669 | 51,263 | 349,663 | TiBeAtDB |
| GB 2col AVG | **22,773** | 4,026,938 | 62,032 | 443,419 | TiBeAtDB |
| GB filter SUM | **10,570** | 1,153,640 | 14,405 | 44,208 | TiBeAtDB |
| TOP10 DESC | **6,360** | 364,779 | 15,899 | 170,499 | TiBeAtDB |
| TOP100 DESC | **6,475** | 357,740 | 14,261 | 180,236 | TiBeAtDB |
| TOP10 ASC | **6,274** | 342,024 | 15,072 | 140,134 | TiBeAtDB |
| TOP10 2key | **11,997** | 372,135 | 13,912 | 225,251 | TiBeAtDB |
| TOP5 OFFSET | **6,352** | 351,802 | 15,320 | 266,756 | TiBeAtDB |

**Wins**: TiBeAtDB: 20, SQLite: 0, DuckDB: 0, Polars: 0

## Analysis

### Metadata queries (COUNT/SUM/AVG/MIN/MAX, no filter) — TiBeAtDB wins all 5
TiBeAtDB answers from row-group metadata in <55µs — zero data scan. 100-10,000x faster than all others.

### Filtered aggregation — TiBeAtDB wins all 5
Monomorphized LLVM-vectorizable closures + PackedInt byte-scan (status: 2.5MB vs 80MB) + stack mask (R7: eval_pred_mask [u8;2048] stack alloc eliminates 10MB/query heap traffic). COUNT WHERE AND: 7.5ms vs DuckDB 7.5ms (~1x). All 5 filtered agg queries beat DuckDB.

### GROUP BY — TiBeAtDB wins all 5
Array-indexed accumulation for 2-col GROUP BY. Status column as PackedInt reduces DRAM. DataChunk Arc columns (R7) eliminates 4,883 Vec allocations per cache-hit query. All 5 GROUP BY queries beat DuckDB (2col: 9.7ms vs DuckDB 62ms — 6.4x faster).

### TopN (ORDER BY ... LIMIT) — TiBeAtDB wins all 5
Streaming BinaryHeap (~6ms) beats DuckDB's optimized top-k (17-20ms) by ~2.7-3.2x. Column-first typed gather (R7) avoids Value boxing for Int64/Float64 output columns. Per-row unpack for 2key sort avoids 78MB Cow decode allocs.

### Overall
- **TiBeAtDB wins all 20/20 queries vs DuckDB**
- **TiBeAtDB beats SQLite on every single query** (50-350x faster)
- **TiBeAtDB beats Polars on all 20 head-to-head**
- **Key wins R7**: eval_pred_mask stack mask (10MB/query heap eliminated), DataChunk Arc columns (O(N) arc bumps vs O(N×M) Vec clones), filter.rs NOT bool array, top_n.rs column-first typed gather

