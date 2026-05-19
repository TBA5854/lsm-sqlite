# TiBeAtDB — Performance Optimization Handoff

**Branch**: `perf-profile`  
**Date**: 2025-05-18  
**Tests**: 435 passing, 0 failing  
**Primary file**: `src/database.rs` (2277 lines, untracked — new file this branch)

---

## What Was Done

Systematic optimization of all 22 benchmark queries (run via `cargo run --release --bin profile_deep`). Six pipeline-bypass shortcuts were added to `src/database.rs::execute_sql_inner()` that intercept queries before the full pipeline (parse → bind → pipeline build → operator chain → finalize → chunks_to_rows) executes. Each shortcut works directly on the **decoded cache** (`Arc<Vec<DataChunk>>`) using typed slice access (`as_i64_slice()` / `as_f64_slice()`), avoiding per-row `Value` boxing entirely.

### Shortcuts implemented (in call order, lines 308–332 of database.rs)

| Shortcut | Queries Covered | How It Works |
|---|---|---|
| `try_metadata_answer` | COUNT(*), MIN(col), MAX(col) | Reads row_group metadata, zero data scan |
| `try_rle_group_agg` | GROUP BY on RLE-encoded cols | Aggregates directly on run-length encoded runs |
| `try_direct_group_agg` | All GROUP BY (1-2 cols, ±filter) | Array-indexed accumulation when key range < 65536, falls back to HashMap |
| `try_direct_filtered_agg` | COUNT/SUM/AVG/MIN/MAX WHERE ... | Typed slice iteration with `eval_pred_mask` boolean mask |
| `try_direct_topn` | ORDER BY ... LIMIT N [OFFSET M] | Two-phase: collect lightweight (f64, f64, chunk_idx, row_idx) tuples → partial sort → materialize only winners |
| `try_direct_approx` | APPROX_COUNT_DISTINCT, APPROX_PERCENTILE | Direct HLL/TDigest population from typed slices |

### Performance Results (10K rows, µs)

| Query | Before | After | Speedup |
|---|---|---|---|
| COUNT(*) | ~15 | 0.84 | metadata |
| SUM(amount) | ~20 | 2.09 | typed |
| AVG(level) | ~18 | 1.71 | typed |
| MIN+MAX | ~25 | 3.96 | metadata |
| 5 aggs | ~45 | 6.48 | typed |
| COUNT WHERE eq | ~35 | 12.16 | 2.9x |
| SUM WHERE gt | ~50 | 18.84 | 2.7x |
| COUNT WHERE AND | ~46 | 17.54 | 2.6x |
| AVG WHERE lt | ~35 | 12.92 | 2.7x |
| SUM WHERE neq | ~50 | 19.63 | 2.5x |
| GB status COUNT | ~87 | 36.89 | 2.4x |
| GB status SUM | ~95 | 61.40 | 1.5x |
| GB 2col COUNT | ~473 | 140.18 | 3.4x |
| GB 2col AVG | ~518 | 152.25 | 3.4x |
| GB filter SUM | ~66 | 25.68 | 2.6x |
| TOP10 DESC | ~51 | 40.57 | 1.3x |
| TOP100 DESC | ~76 | 44.13 | 1.7x |
| TOP10 ASC | ~32 | 49.41 | 0.6x (regression) |
| TOP10 2key | ~47 | 82.93 | 0.6x (regression) |
| TOP5 OFFSET | ~53 | 42.80 | 1.2x |
| APPROX_CD | ~144 | 82.52 | 1.7x |
| APPROX_PCT | ~143 | 66.42 | 2.2x |

---

## Known Issues & Regressions

### 1. TopN ASC & 2-key regressions
`TOP10 ASC` (49µs, was 32µs) and `TOP10 2key` (83µs, was 47µs) are slower with the shortcut than without. The shortcut converts all values to `f64` for comparison, which works fine for DESC single-key but adds overhead for ASC (same iteration, less benefit) and 2-key (double the sort key work). **Fix options**: (a) bail out of shortcut for multi-key/ASC and let the pipeline handle it, or (b) specialize the comparison further.

### 2. Decoded cache decodes ALL columns
`load_table_as_datachunks_projected()` (line 662) always decodes every column for the table on a cache miss, then applies projection after. The `needed_cols` parameter is only used for the *returned* result, not the decode. This is correct for caching (subsequent queries with different projections hit the cache), but the initial decode of a 5-column table when you only need 1 column is wasteful. The user flagged this: **"after compaction do not read unwanted stuff"**.

**What this means**: After context compaction (conversation reset), the next query will see a cache miss and re-decode all columns. If the query only needs `status` for `SELECT COUNT(*) FROM events WHERE status = 1`, it still decodes `id`, `user_id`, `level`, `amount` unnecessarily.

**Fix approach**: Store per-column decoded data in the cache instead of full DataChunks. Cache structure becomes `HashMap<String, HashMap<usize, Arc<Vec<ColumnData>>>>` — one Arc per column. Decode only requested columns on miss, add to the per-column cache incrementally.

### 3. `project_chunks` clones data
`project_chunks()` (line 87) clones the needed columns even though the source is `Arc<Vec<DataChunk>>`. The shortcut methods avoid this by using `cached_arc.clone()` (Arc bump, not data copy) and accessing columns directly. But the pipeline fallback path at line 361–367 still calls `load_table_as_datachunks_projected` which calls `project_chunks` which clones. This only matters for the non-shortcut fallback path.

---

## Architecture Notes

### Decoded Cache
```
decoded_cache: HashMap<String, (Arc<Vec<DataChunk>>, Vec<(String, DataType)>, u64)>
                                 │                      │                       │
                                 │                      │                       └─ table version (write counter)
                                 │                      └─ schema (col name, type)
                                 └─ ALL columns, chunked into 2048-row DataChunks
```
- Cache is invalidated on INSERT/UPDATE/DELETE via `invalidate_decoded_cache(table_name)` which bumps `table_versions[table]` and removes the entry.
- Shortcut methods all follow the same pattern: check cache version → if stale, call `load_table_as_datachunks(table)` → get `Arc` clone → iterate typed slices.

### eval_pred_mask (line 117)
Evaluates a `Predicate` enum directly on typed column slices, returning `Option<Vec<bool>>`. Returns `None` for unsupported predicate shapes (complex AND/OR nesting beyond 2 levels, string predicates, etc.), which causes the calling shortcut to bail out and fall through to the full pipeline.

Supported predicates: `Eq/Neq/Gt/Lt/Gte/Lte` on i64/f64, `And(box, box)`, `Or(box, box)`, `Not(box)`.

### BoundSelect.order_by indices
**Critical**: `sel.order_by` stores `Vec<(usize, SortOrder)>` where `usize` is the **output/projection position**, NOT the table column index. To get the actual table column: `sel.projections[proj_idx].0` → `Expression::ColumnRef(table_col)`. This was a bug that caused 5 TopN test failures before being fixed.

---

## File Inventory

### Core source (modified/new)
| File | Status | Notes |
|---|---|---|
| `src/database.rs` | **New, untracked** | Main optimization target, 2277 lines, all shortcuts live here |
| `src/lib.rs` | Modified | Added module declarations for new subsystems |
| `src/storage/page.rs` | New | Page allocator for single-file format |
| `src/storage/buffer.rs` | New | Buffer manager with clock eviction |
| `src/storage/wal.rs` | New | Write-ahead log |
| `src/catalog/` | New | Table catalog with B+tree |
| `src/execution/` | New | Vectorized push-based pipeline engine |
| `src/query/binder.rs` | New | Name resolution + type checking |
| `src/query/sql_parser.rs` | New | Hand-rolled recursive descent SQL parser |
| `src/ffi/` | New | C ABI exports |
| `src/aqp/cms.rs` | New | Count-Min Sketch |
| `src/aqp/progressive.rs` | New | Progressive query refinement |
| `tests/` | New | Integration tests (202 tests in test files + 189 unit + 44 integration) |

### Benchmark/profiling files
| File | Purpose |
|---|---|
| `src/bin/profile_deep.rs` | **Primary benchmark**: 22 queries + breakdowns at 10K rows |
| `src/bin/profile_5agg.rs` | 5-aggregate benchmark at 10M rows |
| `src/bin/profile_all.rs` | GROUP BY breakdown at 10K rows |
| `src/bin/profile_harness.rs` | Full profiling harness |
| `src/bin/verify_5agg.rs` | Correctness verification for 5-agg query |
| `src/bin/test_topn.rs` | **Temp**: TopN debugging, should be cleaned up |
| `src/bin/trace_count.rs` | Pipeline tracing for COUNT queries |
| `benches/e2e_sql.rs` | Criterion benchmarks (22 queries at 1K/10K/100K) |
| `benches/encoding.rs` | Encoding microbenchmarks |
| `benches/compression.rs` | LZ4/ZSTD throughput |
| `benches/aqp_sketches.rs` | HLL/TDigest/CMS benchmarks |
| `benches/execution.rs` | Pipeline operator benchmarks |
| `benches/compare.py` | 4-engine comparison (SQLite/DuckDB/Polars) |
| `benches/all_dbs_table.py` | Markdown table generator from results |
| `benches/generate_charts.py` | Chart generation from results JSON |

### Results (not in git)
| Dir | Contents |
|---|---|
| `results/` | Benchmark history (JSON, TXT) across optimization iterations |
| `bench_results/` | Criterion output + charts |
| `profiling/` | Flamegraph SVGs for 8 query types |

---

## What's Next (Priority Order)

### 1. Fix decoded cache to decode only needed columns
The user's request: "after compaction do not read unwanted stuff." Currently `load_table_as_datachunks` decodes ALL columns on cache miss. Change the cache structure to per-column storage so only requested columns are decoded. This helps first-query-after-cache-miss performance significantly for narrow queries on wide tables.

### 2. Fix TopN regressions
`TOP10 ASC` and `TOP10 2key` are slower with the shortcut. Either: (a) add early bail-out conditions so these fall through to the pipeline, or (b) specialize the comparison for ascending order and multi-key sorts.

### 3. Run updated criterion benchmarks
```bash
cargo bench --bench e2e_sql
```
The criterion results in `bench_results/e2e_sql.txt` are from before the latest shortcuts. Need a fresh run.

### 4. Run 4-engine comparison with TiBeAtDB included
The `results/results.json` only has SQLite/DuckDB/Polars at 1K scale — TiBeAtDB was not integrated. The compare.py script calls TiBeAtDB via CLI subprocess. Need to verify the CLI path works and run at larger scales (10K, 100K, 1M).

### 5. Commit the work
`src/database.rs` and many new files are untracked. A large commit (or split into logical commits) is needed.

### 6. Clean up temp binaries
`src/bin/test_topn.rs` was for debugging and can be removed.

---

## How to Run

```bash
# All tests
cargo test

# Quick benchmark (10K rows, 22 queries)
cargo run --release --bin profile_deep

# Criterion benchmarks
cargo bench --bench e2e_sql

# 4-engine comparison
pip install duckdb polars
python benches/compare.py --scales 1000,10000 --iterations 10

# Flamegraphs (requires perf + inferno)
bash profiling/run_flamegraphs.sh
```

---

## Key Code Locations

| What | Where |
|---|---|
| Shortcut dispatch | `src/database.rs:308–332` |
| `try_metadata_answer` | `src/database.rs` (search for fn name) |
| `try_direct_group_agg` | `src/database.rs:~1062` |
| `try_direct_filtered_agg` | `src/database.rs` (search for fn name) |
| `try_direct_topn` | `src/database.rs:~1443` |
| `try_direct_approx` | `src/database.rs` (search for fn name) |
| `eval_pred_mask` | `src/database.rs:117` |
| `project_chunks` | `src/database.rs:87` |
| Decoded cache struct | `src/database.rs:191` |
| Cache invalidation | `src/database.rs:214` |
| Full decode path | `src/database.rs:662–832` |
| BoundSelect definition | `src/query/binder.rs` |
| order_by index mapping | `src/query/binder.rs` (resolve_output_index) |
| Benchmark queries | `src/bin/profile_deep.rs:30–53` |
