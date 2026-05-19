# TiBeAtDB — Claude Code Context

**Branch**: `perf-profile` | **Main**: `feature/columnar-phase-3`  
**Schema**: `id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE` (5 cols, NO country)  
**Bench**: `cargo run --release --bin bench_10m` then `python3 benches/compare_10m.py` — always sequential, never simultaneous  
**Tests**: `cargo test --lib` — 189 tests must pass after every change  
**Rule**: Always run TiBeAtDB bench then DuckDB comparison back-to-back for thermally-normalized ratios. Never conclude from absolute numbers alone.

---

## Current State (R8)

**22/22 wins vs DuckDB** (in-memory, 10M rows). Key numbers:

| Query | TiBeAtDB | DuckDB | Ratio |
|---|---:|---:|---|
| COUNT(*) | 2.1 µs | 544 µs | 259x |
| COUNT WHERE eq | 3,735 µs | ~7,500 µs | 2.0x |
| GB 2col COUNT | 9,484 µs | ~62,000 µs | 6.5x |
| GB 3col COUNT | 126,106 µs | 242,051 µs | 1.9x |
| TOP10 DESC | 6,360 µs | ~22,000 µs | 3.5x |

Full table in `results/compare_10m.md`.

## Optimizations Applied (R1–R8)

| Round | What | Where |
|---|---|---|
| R1–R3 | Direct columnar shortcuts in execute_sql_inner() bypassing full pipeline | `src/database.rs` |
| R4 | PackedInt encoding (bw ≤ 4) for status/narrow cols; per-row unpack in filter.rs | `src/execution/vector.rs`, `filter.rs` |
| R5 | Monomorphized predicate closures (LLVM AVX2); stack buffer in late_mat_kernel!; i64_as_slice() eliminates as_i64_cow() | `src/database.rs` |
| R6 | `Option<Vec<bool>>` validity (zero-alloc clone); PackedInt preserved through filter/compact; remove hot eprintln! | `src/execution/vector.rs`, `col_pipeline.rs` |
| R7 | eval_pred_mask stack mask; DataChunk Arc columns; filter.rs NOT bool array + pre-alloc; TopN column-first typed gather | `src/database.rs`, `filter.rs`, `top_n.rs`, `vector.rs` |
| R8 | 3-key GROUP BY AHashMap fast path (status×level×user_id: 126ms vs DuckDB 242ms); dictionary encoding commit | `src/database.rs`, `encoding/dictionary.rs` |

---

## Open Issues by Category

### Category A — Compression benefits lost in execution

| # | Issue | Notes |
|---|---|---|
| A1 | Cold load decodes to i64 then re-packs bw≤4 | One-time cost on cache miss; columns bw>4 (level, user_id) never packed by design |
| A2 | `as_i64_cow()` still used in GROUP BY key path | Hot for GB+filter (e.g. GB filter SUM). Monomorphized FusedPred path bypasses it for pure filtered-agg |
| A3 | `eval_pred_mask()` cmp_i64_col! uses `as_i64_cow()` | Affects GB+filter combined queries on PackedInt columns |

### Category B — Repeated allocation / materialization

| # | Issue | Notes |
|---|---|---|
| B1 | ~~`project_chunks()` clones all selected vectors every call~~ | **FIXED R7** — DataChunk.columns is Arc<Vec<Vector>>; clone = Arc bump |
| B2 | ~~Cache hit clones chunks + schema~~ | **FIXED R7** — same Arc fix |
| B3 | `Arc::try_unwrap(arc.clone())` fallback copies all chunks | If Arc has >1 owner, full deep copy of all chunks |
| B4 | `filter.rs`: fresh Vec per `eval_comparison` call | Not on benchmark hot path (database.rs bypasses FilterOperator) |
| B5 | ~~`eval_pred_mask()` allocates `vec![0u8; 2048]` per chunk per predicate~~ | **FIXED R7** — returns `([u8;2048], usize)` stack tuple |
| B6 | AND reuses mask in-place; OR allocates second mask; ~~NOT uses HashSet~~ | **NOT FIXED R7** — bool[2048] array |
| B7 | ~~`Vector::filter()` decodes PackedInt to Vec<i64>~~ | **FIXED R6** — now re-packs raw bits, preserves encoding |
| B8 | `filter()` copies all selected data into new Vecs | By pipeline design — lazy selection vectors would require bigger refactor |

### Category C — Row materialization / de-vectorization

| # | Issue | Notes |
|---|---|---|
| C1 | `sort.rs`: full `Vec<Vec<Value>>` materialization + row sort | Only matters for ORDER BY without LIMIT that misses database.rs direct TopN |
| C2 | `scan.rs SeqScanOperator`: reads `Vec<Value>` then `Vector::from_values()` | Anti-columnar; only used by generic pipeline, not benchmarked paths |
| C3 | `aggregate.rs` GROUP BY fallback: `Vec<Value>` key per row | Generic pipeline only; benchmark GB goes through database.rs direct path |
| C5 | ~~`top_n.rs` finalize via `get_row()` → Value → `from_rows()`~~ | **FIXED R7** — gather_typed() column-first, zero Value boxing for Int64/Float64 |
| C6 | `get_value()` boxes every scalar + clones strings | Used by every row-boundary crossing; unavoidable without arena strings |

### Category D — Generic Value-based execution

| # | Issue | Notes |
|---|---|---|
| D1 | `aggregate.rs`: `value_to_f64`, clone for min/max/string agg | Generic fallback; not on benchmark hot path |
| D2 | `serialize_group_key()` allocates `Vec<Value>` per row | Generic fallback only |
| D3 | `project.rs`: UPPER/LOWER/TRIM/CONCAT allocate new String | Unavoidable without arena/view strings |
| D4 | `sort.rs`: comparator branches on Value type each compare | Row-sort comparator; not benchmarked |

### Category E — Fallback cliffs / fast-path misses

| # | Issue | Notes |
|---|---|---|
| E1 | ~~`aggregate.rs`: fast paths narrow → Vec<Value> fallback~~ | **FIXED R8** — 3-key AHashMap path in database.rs; narrow 3-key still falls to generic |
| E2 | `top_n.rs`: fast paths require exact numeric slice shape | database.rs handles 1-key and 2-key (with per-row unpack); generic operator cliffs |
| E3 | ~~`filter.rs`: no PackedInt branch~~ | **FIXED R4** |
| E4 | `scan.rs` row-group scan is row/value-oriented | SeqScanOperator reads typed storage into Vec<Value> |

### Concrete Smells (numbered)

| # | Smell | Status |
|---|---|---|
| 1 | ~~Cache-hit cloning instead of zero-copy~~ | **FIXED R7** — Arc DataChunk columns |
| 2 | `col_indices.contains(&ci)` linear scan in project_chunks | Open (O(5), negligible for this schema) |
| 6 | CountColumn null scan via iterator | Open |
| 7 | Fused aggregate does multi-pass (each pass LLVM-vectorized) | Partially mitigated |
| 8 | Sort entirely row-oriented | Open |
| 9 | Filter eagerly compacts (no lazy selection) | Open — pipeline design |
| 10 | ~~NOT filter uses HashSet inversion~~ | **FIXED R7** — bool[2048] array |
| 11 | OR filter merges two materialized selection vectors | Acceptable (sorted merge O(n)) |
| 12 | SeqScan: typed storage → Value → typed vector | Open |
| 16 | TopN fallback state migration via row materialization | Open |
| 17 | ~~TopN finalize via Value boxing~~ | **FIXED R7** — gather_typed() for generic TopNOperator |
| 18 | ProjectOperator clones ColumnRef columns | Open |
| 19 | ProjectOperator always compacts before projection | Open |
| 20–21 | String scalar funcs + JSON paths allocate aggressively | Open |
| 22 | Window operator: row/value heavy | Open — not benchmarked |
| 23 | Columnar pipeline: per-segment reader recreation | Open |
| 24 | ~~col_pipeline.rs hot-path eprintln! (pruning log)~~ | **FIXED R6** |
| 25 | Strategy engine fragmentation across 3+ engines | Architectural debt |
| 26–40 | Clone density, format!, HashMap, get_row/iter_rows, string cloning | Open — mostly non-benchmark paths |

---

## Highest-Value Next Targets (post-R8)

All major hot-path issues from R1-R8 are resolved. Remaining open items are generic-pipeline-only
(0% bench coverage) or architectural. Possible directions:

1. **Dense 3-key GROUP BY** — When `range0×range1×range2 ≤ 1M`, fall back to generic instead of dense 3D array (current TODO in database.rs). Low priority: only hits narrow 3rd columns.
2. **4+ key GROUP BY AHashMap** — Extend `try_direct_group_agg()` guard from `> 3` to `> 4`; use `AHashMap<[i64;4], _>` or pack into u128.
3. **C1/D4: Sort operator typed comparison** — Only matters for unbounded ORDER BY (no bench query); sort.rs currently row-oriented.
4. **aggregate.rs generic fallback** — String keys, mixed agg sets still use `HashMap<Vec<Value>, _>` with per-row alloc; 0% bench coverage.
5. **Lazy selection vectors (B8)** — Eliminate eager compact after filter; pipeline redesign, significant effort.
