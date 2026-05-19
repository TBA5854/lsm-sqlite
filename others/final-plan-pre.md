# TiBeAtDB — Single-File Embedded OLAP Database

## Context
Evolve the existing LSM/AQE Rust codebase into a production-grade embedded OLAP database. Think "SQLite for analytics" — one data file, fast columnar scans, full CRUD, approximate query processing, and a C ABI so any language can use it. Target: KBs to 500GB in a single file.

---

## Design Decisions (Confirmed)

| Decision | Choice |
|----------|--------|
| Starting point | Evolve existing LSM codebase |
| Language | Rust |
| Name | TiBeAtDB (crate/binary: `tba`) |
| API surface | Rust library + C ABI (FFI) |
| SQL support | Full subset: aggregations, JOINs, subqueries, CTEs, window functions |
| SQL parser | Evolve the hand-rolled recursive-descent parser |
| Concurrency | Start single-writer/multi-reader, evolve to multi-writer |
| Mutability | Full CRUD (insert, update, delete) |
| Update strategy | Memtable-style: delete-old + insert-new (no delta stores) |
| Performance priority | Configurable (read-optimized vs write-optimized vs balanced) |
| AQP | Carry forward + improve (HLL, t-digest, sampling, APPROX_* functions) |
| File strategy | Single `.tba` data file + optional `.tba-wal` sidecar |
| Page size | Configurable at DB creation (default 256KB, DuckDB-aligned) |
| Vector layout | Arrow-compatible memory layout (zero-copy interop) |
| Optimizer | Rule-based + physical property propagation (Calcite-inspired) |
| Runtime adapt | Adaptive Query Execution from day 1 (Spark-inspired) |
| Decode pushdown | Predicate pushdown into column decoders (Parquet/ClickHouse) |
| Late materialization | Fetch filter columns first, remaining columns only for passing rows |
| Statistics | Three-level: file → row-group → page (ORC-inspired) |
| Sparse index | ClickHouse-style sorted marks per granule for ORDER BY key |
| Sort key | Optional per-table ORDER BY key (CREATE TABLE ... ORDER BY) |
| Vector types | Flat + Constant + Dictionary + Sequence (DuckDB-style lazy eval) |
| String repr | Inline (≤12 bytes) + overflow buffer (DuckDB-style) |
| Encoded agg | Compression-aware aggregation (SUM on RLE, COUNT DISTINCT on dict) |
| Vectorized hash | SIMD CRC32c/xxHash3 for hash join/aggregate (process 2048 keys/call) |
| Partial agg | Pushdown partial aggregation into scan (1 partial result per row group) |
| Bloom join | Build bloom filter on join build side, push to probe scan for row group skipping |
| Result cache | Cache query results keyed by (query_hash, table_version) |
| Encoding hints | Per-column ENCODING/COMPRESSION hints at CREATE TABLE |
| I/O prefetch | Morsel-aware prefetch (fadvise WILLNEED for next morsel) |
| Shared dicts | Cross-row-group shared dictionaries for stable-cardinality columns |
| Bulk load | COPY/import fast path: skip WAL, write directly to row groups |
| Auto-AQP | Transparent approximation for slow queries (SET auto_aqp = true) |
| Data interop | COPY FROM/TO CSV and Parquet |
| Bindings | Python (pip) + Node.js (npm) wrappers over C ABI |
| REPL | Dot-commands, tab completion, progress indicator, multi-format output |
| Introspection | information_schema virtual tables, VACUUM command |
| DX | Auto-create DB on first open, schema inference for CSV, helpful error messages |
| Observability | Query log + slow query log + sys.* virtual tables |
| Ecosystem | SQLite-compatible C API shape (Phase 7), Arrow Flight SQL (Phase 8+) |
| Views | CREATE VIEW + CREATE MATERIALIZED VIEW (auto-refresh) |
| Time travel | AS OF TIMESTAMP queries via old catalog snapshots (Iceberg-inspired) |
| Constraints | NOT NULL, CHECK, PRIMARY KEY, UNIQUE, FOREIGN KEY |
| UDFs | Rust UDFs via API + CREATE FUNCTION in SQL |
| Gen columns | GENERATED ALWAYS AS (expr) — computed at insert time |
| Complex types | JSON, Array\<T\>, Map\<K,V\> with full function suites |
| Modern SQL | QUALIFY, SAMPLE, ASOF JOIN, regex functions |
| Partitioning | Hidden partitioning with automatic pruning (Iceberg-inspired) |
| Backup | Online backup: consistent snapshot copy while DB is open |
| Extensions | Loadable .tba_extension plugins (new functions, types, format readers) |
| Geo extension | POINT type, ST_Distance, ST_Within, spatial index (first-party extension) |
| FTS extension | Full-text search index on VARCHAR, MATCH() function (first-party extension) |

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────┐
│                    C ABI / Rust API                  │
├─────────────────────────────────────────────────────┤
│                   SQL Frontend                       │
│  Parser → Binder → Logical Plan → Optimizer          │
├─────────────────────────────────────────────────────┤
│                 Execution Engine                     │
│  Physical Planner → Vectorized Pipelines             │
│  (push-based, morsel-driven parallelism)             │
├─────────────────────────────────────────────────────┤
│                  Storage Engine                      │
│  Buffer Manager → Page Cache → Columnar Pages        │
│  WAL → Checkpoint → Compaction                       │
├─────────────────────────────────────────────────────┤
│              Single-File Format (.tba)            │
│  Header │ Page Allocator │ Columnar Row Groups │     │
│  Catalog │ Indexes │ Free List │ Footer              │
└─────────────────────────────────────────────────────┘
```

---

## Phase 1: Single-File Storage Engine

**Goal**: Replace the multi-file LSM layout with a single `.tba` file.

### 1.1 File Format Layout

```
┌──────────────────────────────────────────────┐
│ File Header (1 page)                         │
│  magic: "TBAD"                               │
│  version: u32                                │
│  page_size: u32                              │
│  page_count: u64                             │
│  free_list_page: u64                         │
│  catalog_root_page: u64                      │
│  checkpoint_lsn: u64                         │
│  flags: u64                                  │
├──────────────────────────────────────────────┤
│ Free List Pages                              │
│  Bitmap: 1 bit per page (allocated/free)     │
├──────────────────────────────────────────────┤
│ Catalog Pages (B+tree)                       │
│  Table definitions, column schemas           │
│  Row group directory                         │
│  Index metadata                              │
├──────────────────────────────────────────────┤
│ Data Pages (bulk of the file)                │
│  Row Group 0:                                │
│    Column 0 pages (compressed)               │
│    Column 1 pages (compressed)               │
│    ...                                       │
│    Column stats page (min/max/null_count)     │
│  Row Group 1: ...                            │
│  Row Group N: ...                            │
├──────────────────────────────────────────────┤
│ Index Pages                                  │
│  Bloom filters, zone maps, bitmap indexes    │
│  HLL sketches, t-digest, group stats         │
├──────────────────────────────────────────────┤
│ Footer (1 page)                              │
│  Checksum of header, catalog root pointer    │
│  Redundant copy for crash recovery           │
└──────────────────────────────────────────────┘
```

### 1.2 Page Allocator
- **Roaring Bitmap** free list from day 1 (via `roaring` crate, Druid-inspired)
- Page types: Header, FreeList, Catalog, Data, Index, Overflow
- Each page has: `page_id: u64, page_type: u8, checksum: u32`
- Allocate: find first set bit in Roaring bitmap, clear it
- Free: set bit in Roaring bitmap
- Roaring compresses well on sparse free lists while being equally fast on dense
- **Reuse from**: `src/storage/bitmap.rs` (word-level bitmap ops for non-free-list bitmaps)

### 1.3 Row Groups
- Configurable size (default: 120K rows, matching DuckDB)
- Each row group holds all columns for a horizontal slice of the table
- Column data within a row group stored in consecutive pages
- Per-column zone maps (min, max, null_count, distinct_count) stored in a stats page
- **Reuse from**: `src/types.rs::ColumnMetadata` (already has sum/min/max/distinct)

### 1.4 Column Encoding (per-page)
Carry forward existing encodings, add new ones:

| Encoding | When to use | Existing? |
|----------|-------------|-----------|
| RLE | Low cardinality, sorted | Yes (`src/storage/columnar/encoding/rle.rs`) |
| Delta | Monotonic integers (timestamps, IDs) | Yes (`src/storage/columnar/encoding/delta.rs`) |
| Dictionary | Medium cardinality strings/ints | **New** |
| Bit-packing | Small-range integers after frame-of-reference | **New** |
| FSST | String columns (fast static symbol table) | **New** |
| Uncompressed | Fallback / high-entropy data | Yes (bincode path) |

Then apply general-purpose compression on top: LZ4 (default, fast) or ZSTD (better ratio).

### 1.5 WAL (sidecar file: `.tba-wal`)
- Append-only log of mutations (INSERT, UPDATE, DELETE)
- Record format: `LSN | TxnID | TableID | Operation | Payload | CRC`
- Checkpoint: flush WAL into main data file, truncate WAL
- On open: replay WAL to recover uncommitted-but-durable transactions
- **Reuse from**: SSTable writer's CRC + serialization patterns

### 1.6 Buffer Manager
- **I/O via pread/pwrite** (not mmap — full control over eviction and I/O ordering, DuckDB-aligned)
- Page cache: clock eviction, configurable memory budget
- Pin/unpin semantics for pages in use
- Dirty page tracking for write-back
- Out-of-core: spill to temp pages when memory exhausted

### Files to modify/create
- **Modify**: `src/storage/mod.rs` (add `page`, `wal`, `buffer` modules)
- **Create**: `src/storage/page.rs` (page allocator, page types, read/write)
- **Create**: `src/storage/buffer.rs` (buffer manager, LRU cache, pin/unpin)
- **Create**: `src/storage/wal.rs` (write-ahead log)
- **Create**: `src/storage/format.rs` (file header, footer, magic bytes)
- **Modify**: `src/storage/columnar/writer.rs` (write to pages instead of files)
- **Modify**: `src/storage/columnar/reader.rs` (read from pages instead of files)
- **Keep**: `src/storage/columnar/encoding/` (RLE, delta — reuse as-is)
- **Keep**: `src/storage/bloom/filter.rs` (reuse)
- **Keep**: `src/storage/bitmap.rs` (reuse for free-list + indexes)
- **Keep**: `src/storage/hll.rs` (reuse for AQP)

---

## Phase 2: Catalog & Multi-Table Support

**Goal**: Support multiple tables in one file with a proper catalog.

### 2.1 Catalog B+tree
- Stored in catalog pages within the data file
- Maps: `table_name → TableMeta { columns, row_groups, indexes, stats }`
- Schema evolution: add/drop columns with defaults
- **Reuse from**: `src/config.rs::Schema` (column definitions)

### 2.2 Table Operations
- `CREATE TABLE name (col type, ...) [ORDER BY (col1, col2)]` — allocate catalog entry + initial row group, optional sort key
- `DROP TABLE name` — mark pages free, remove catalog entry
- `ALTER TABLE` — modify catalog, lazy column migration
- `VACUUM [table]` — trigger compaction on row groups with high deletion ratio, defragment file
- **information_schema**: virtual tables (`information_schema.tables`, `information_schema.columns`) backed by catalog queries — standard SQL metadata introspection
- **System tables** (`sys.*`): `sys.queries` (recent queries with timing), `sys.cache_stats` (buffer pool hit rate), `sys.row_groups` (per-table row group details), `sys.indexes` (bloom/zone map/sparse index info), `sys.config` (current config values). All queryable via standard SQL
- **Query log**: ring buffer of recent queries with timing. Slow query log flags queries exceeding `slow_query_threshold` (default 1s). Accessible via `sys.queries` or CLI `.queries` command

### 2.3 Data Types
Expand beyond current `Value` enum:

| Type | Rust repr | Current? |
|------|-----------|----------|
| INT8/16/32/64 | i8/i16/i32/i64 | Partial (i64 only) |
| UINT8/16/32/64 | u8-u64 | **New** |
| FLOAT32/64 | f32/f64 | Partial (f64 only) |
| BOOL | bool | **New** |
| VARCHAR | String | Yes |
| BLOB | Vec<u8> | **New** |
| DATE/TIMESTAMP | i64 (epoch) | **New** (distinct type) |
| INTERVAL | months/days/microseconds | **New** |
| DECIMAL(p,s) | i128 + scale | **New** |
| JSON | serde_json::Value | **New** (semi-structured analytics) |
| ARRAY\<T\> | Vec\<Value\> | **New** (nested/denormalized data) |
| MAP\<K,V\> | Vec\<(Value,Value)\> | **New** |
| NULL | — | **New** (proper null bitmap) |

### Files to modify/create
- **Create**: `src/catalog/mod.rs` (catalog B+tree, table metadata)
- **Create**: `src/catalog/schema.rs` (schema definitions, evolution)
- **Modify**: `src/types.rs` (expand Value enum, add null bitmaps)
- **Modify**: `src/config.rs` (new column types)

---

## Phase 3: Execution Engine Overhaul

**Goal**: Vectorized push-based execution with morsel-driven parallelism.

### 3.1 Vector Format
- Fixed-size vectors: 2048 values (fits L1 cache)
- Columnar: one vector per column in a DataChunk
- Null bitmap: 1 bit per value in each vector
- Selection vector: indices of active (non-filtered) rows
- **Reuse from**: `src/utils/aligned_vec.rs` (64-byte aligned for SIMD)

### 3.2 Operators (push-based pipeline)

```
Source (Scan) → Filter → Project → Aggregate → Sink
                  ↓
              HashJoin ← Source (Build side)
```

| Operator | Description | Existing? |
|----------|-------------|-----------|
| SeqScan | Scan row groups, emit DataChunks | Partial (col_pipeline) |
| IndexScan | B+tree index scan for point/range lookups (used by UPDATE/DELETE) | **New** |
| Filter | Evaluate predicate on vectors | Partial (PredicateExpr) |
| Project | Select/compute columns | **New** |
| HashAggregate | GROUP BY with **custom hash table** (open addressing, inline keys) | Partial (aggregator) |
| OrderBy | Sort with external merge | **New** |
| HashJoin | Build/probe **custom hash table** | **New** |
| SortMergeJoin | Merge two sorted inputs | **New** |
| NestedLoopJoin | Fallback for cross/theta joins | **New** |
| Limit/Offset | Row limiting | Partial |
| WindowFunction | OVER() clauses | **New** |
| TopN | Combined sort + limit | **New** |

**Custom Hash Table**: Open addressing with linear probing, inline key storage (avoid Vec<Value> allocation per key), SIMD-accelerated probing for large tables. Used by both HashAggregate and HashJoin operators.

**Vectorized Hashing**: Hash computation over entire vectors at once using hardware CRC32c or xxHash3. Process 2048 keys per call → feed into hash table build/probe. SIMD-friendly: process 4-8 hashes in parallel per instruction.

### 3.3 Morsel-Driven Parallelism
- Divide row groups into morsels (~10K rows each)
- Worker thread pool grabs morsels from a shared queue
- Each pipeline stage processes one morsel at a time
- Thread-local aggregation → merge at pipeline end
- **Morsel-aware I/O prefetch**: while processing morsel N, prefetch pages for morsel N+1 (`posix_fadvise(WILLNEED)` or async pread). Hides I/O latency behind computation
- **Reuse from**: `rayon` dependency (already present for data parallelism)

### 3.4 Data Skipping & Late Materialization
- **Multi-level statistics** (ORC-inspired): file-level aggregate stats (total rows, global min/max per column) → row-group-level zone maps → page-level zone maps. Pruning at every granularity before touching data
- Zone maps: skip row groups/pages where min/max excludes the predicate
- Bloom filters: skip row groups for point lookups
- Bitmap indexes: direct answer for low-cardinality equality filters
- **Predicate pushdown into decoders**: for dictionary-encoded columns, check if predicate value exists in dictionary before decoding any rows — skip entire chunk if absent (Parquet/ClickHouse technique)
- **Metadata-only query answering**: COUNT(*) → use row_count from catalog. MIN(col)/MAX(col) → use zone map min/max. No data scan needed
- **Late materialization**: process filter columns first → get SelectionVector of passing rows → fetch remaining projected columns only at those positions. Critical for wide tables where queries touch few columns. Execution order: scan filter columns → evaluate predicate → use SelectionVector to selectively read remaining columns
- **Reuse from**: All index structures from `src/storage/columnar/writer.rs`

### 3.5 Sparse Primary Index (ClickHouse-inspired)
- Per-table optional **ORDER BY key** (specified at CREATE TABLE time)
- Row groups stored sorted by this key
- **Sparse index**: sorted array of (first_key_value, row_group_id, row_offset) — one entry per granule (~8K rows)
- Enables granule-level skipping for range queries on the sort key (binary search on marks)
- NOT a B+tree — just a flat sorted array, cache-friendly, zero maintenance cost
- Complements zone maps: zone maps work on any column, sparse index gives sub-row-group precision on the sort key

### 3.6 Adaptive Query Execution (Spark-inspired, full AQE from day 1)
- **Runtime statistics collection**: each operator tracks actual row counts, data sizes, execution time as morsels flow through
- **Hash join memory fallback**: if hash join build side exceeds memory budget at runtime → fall back to grace hash join (partition to disk) or sort-merge join
- **Runtime join type switching**: if build side turns out much smaller than estimated → switch sort-merge to hash join, or vice versa
- **Partition coalescing**: merge under-utilized morsels when actual data is much smaller than estimated
- **Hybrid hash GROUP BY**: if aggregate hash table exceeds memory, partition data into buckets on disk, process each bucket independently
- **AQP early termination**: if progressive AQP result meets accuracy target after N row groups, stop scanning remaining
- **Bloom filter join**: build bloom filter on hash join build side, push to scan of probe side to pre-filter entire row groups before probing
- Infrastructure: `RuntimeStats { rows_in: u64, rows_out: u64, bytes_processed: u64, elapsed_ns: u64 }` collected per-operator per-morsel, fed to `AdaptiveController` which can trigger plan mutations between pipeline stages

### Files to modify/create
- **Create**: `src/execution/mod.rs` (module root)
- **Create**: `src/execution/vector.rs` (DataChunk, Vector, SelectionVector)
- **Create**: `src/execution/pipeline.rs` (push-based pipeline executor)
- **Create**: `src/execution/operators/` (scan, filter, project, join, aggregate, sort, window, limit)
- **Create**: `src/execution/scheduler.rs` (morsel scheduler, work stealing)
- **Modify**: `src/query/executor/col_pipeline.rs` (refactor into new operator model)
- **Keep**: `src/query/executor/aggregator.rs` (refactor into HashAggregate operator)

---

## Phase 4: SQL Frontend Expansion

**Goal**: Full SQL subset with proper planning and optimization.

### 4.1 Parser Expansion (hand-rolled recursive descent, gradual build-up)

**Tier 1 (Phase 1-2)**: Minimal viable SQL
| Feature | Current? |
|---------|----------|
| SELECT with expressions, aliases, DISTINCT | Partial |
| FROM with table aliases | Partial |
| WHERE (=, <>, <, >, <=, >=, AND, OR, NOT, IN, BETWEEN, LIKE, IS NULL) | Partial |
| GROUP BY + COUNT, SUM, AVG, MIN, MAX | Partial |
| HAVING, ORDER BY ASC/DESC, LIMIT, OFFSET | Partial |
| INSERT INTO ... VALUES | **New** |
| CREATE TABLE / DROP TABLE | **New** |
| NOT NULL, CHECK constraints | **New** |

**Tier 2 (Phase 3-4)**: Standard OLAP
| Feature | Status |
|---------|--------|
| JOINs (INNER, LEFT, RIGHT, FULL OUTER, CROSS) | **New** |
| Subqueries (scalar, EXISTS, IN (subquery)) | **New** |
| CTEs (WITH ... AS) | **New** |
| UNION / UNION ALL / INTERSECT / EXCEPT | **New** |
| CASE WHEN ... THEN ... ELSE ... END | **New** |
| CAST / type coercion | **New** |
| INSERT INTO ... SELECT | **New** |
| UPDATE ... SET ... WHERE | **New** |
| DELETE FROM ... WHERE | **New** |
| Built-in functions: string (UPPER, LOWER, TRIM, SUBSTRING, CONCAT, LENGTH), math (ABS, CEIL, FLOOR, ROUND, SQRT, MOD), date (CURRENT_DATE, DATE_PART, DATE_TRUNC, EXTRACT), NULL (COALESCE, NULLIF) | **New** |
| Table-generating functions: `generate_series(start, stop, step)`, `unnest(array)` | **New** |
| COPY FROM/TO CSV, COPY FROM/TO PARQUET | **New** |
| CREATE VIEW / DROP VIEW | **New** |
| PRIMARY KEY, UNIQUE, FOREIGN KEY constraints | **New** |

**Tier 3 (Phase 5+)**: Power features
| Feature | Status |
|---------|--------|
| Window functions (ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD) + frames | **New** |
| EXPLAIN (physical plan) / EXPLAIN ANALYZE (with timing + row counts) | **New** |
| CREATE TABLE AS SELECT (CTAS) | **New** |
| ALTER TABLE (ADD/DROP/RENAME COLUMN) | **New** |
| FILTER clause on aggregates | **New** |
| GROUPING SETS / CUBE / ROLLUP | **New** |
| Advanced aggregates: STDDEV, VARIANCE, STRING_AGG | **New** |
| CREATE MATERIALIZED VIEW (auto-refresh on INSERT) | **New** |
| Time travel: `SELECT ... AS OF TIMESTAMP '...'` (Iceberg-inspired) | **New** |
| Generated columns: `col GENERATED ALWAYS AS (expr)` | **New** |
| User-defined functions: Rust UDFs via API + CREATE FUNCTION in SQL | **New** |
| QUALIFY clause (filter on window function results without subquery) | **New** |
| SAMPLE clause (`SELECT ... USING SAMPLE 10%`) | **New** |
| ASOF JOIN (nearest-timestamp match for time-series) | **New** |
| Regex: regexp_matches, regexp_replace, regexp_extract | **New** |
| JSON functions: json_extract, json_array_length, json_each, ->> operator | **New** |
| Array functions: array_agg, unnest, array_length, array_contains | **New** |
| Map functions: map_keys, map_values, map_from_entries | **New** |
| Table partitioning: PARTITION BY (col) with hidden partition pruning | **New** |

**Tier 4 (Future)**: Exotic
| Feature | Status |
|---------|--------|
| COPY FROM/TO CSV | **New** (Tier 2 — essential for data import/export) |
| COPY FROM/TO PARQUET | **New** (Tier 2 — analytics interop) |
| Recursive CTEs, LATERAL joins | Deferred |
| PIVOT / UNPIVOT | Deferred |
| Prepared statements with parameters | Deferred |

**AQP tier (throughout)**: APPROX_COUNT_DISTINCT, APPROX_PERCENTILE, APPROX_SUM, WITHIN clause, SET aqp_mode

### 4.2 Binder
- Resolve table/column names against catalog
- Type checking and implicit coercion
- Scope management for subqueries and CTEs

### 4.3 Logical Optimizer
Rule-based rewrites (ordered by priority):

1. **Predicate pushdown** — push filters below joins/projections
2. **Projection pushdown** — only read needed columns
3. **Constant folding** — evaluate constant expressions at plan time
4. **Filter simplification** — merge AND/OR, eliminate tautologies
5. **Join reordering** — heuristic or cost-based (start with heuristic)
6. **Common subexpression elimination** — share scans across CTEs
7. **Limit pushdown** — push LIMIT into scans when possible
8. **AQP injection** — auto-replace exact aggregates with APPROX variants when accuracy target allows

### 4.4 Physical Property Propagation (Calcite-inspired)
- Each physical operator declares **output properties**: sort order, partitioning, estimated cardinality
- Planner propagates **required properties** top-down (e.g. ORDER BY requires sorted output)
- If an operator's output already satisfies the required property, skip redundant Sort/Repartition
- Enables: merge join when both inputs pre-sorted, skip sort for ORDER BY on already-sorted scan, pipelined aggregation on pre-sorted GROUP BY keys
- `PhysicalProperties { sort_order: Vec<(usize, SortOrder)>, partitioning: Partitioning }`

### 4.5 Physical Planner
- Convert logical operators to physical operators
- Choose join algorithm (hash vs sort-merge vs nested-loop) based on:
  - Table sizes (from catalog stats)
  - Available memory
  - Sort order of inputs (via physical property propagation — prefer merge join when pre-sorted)
- Choose scan strategy (full scan vs index scan vs zone-map skip)

### Files to modify/create
- **Modify**: `src/query/parser.rs` (major expansion — JOINs, DDL, DML, subqueries)
- **Create**: `src/query/binder.rs` (name resolution, type checking)
- **Create**: `src/query/optimizer.rs` (logical optimization rules)
- **Modify**: `src/query/planner.rs` (physical plan generation)
- **Modify**: `src/query/ast.rs` (expand AST nodes for new SQL features)
- **Keep**: `src/aqp/accuracy.rs` (reuse for optimizer AQP injection)

---

## Phase 5: CRUD & Transactions

**Goal**: Full insert/update/delete with transactional guarantees.

### 5.1 Insert Path
1. Parse INSERT → write rows to WAL
2. Buffer in memtable (in-memory row group being built)
3. When memtable reaches row group size → flush as new row group pages in data file
4. Update catalog with new row group metadata
- **Reuse from**: `src/storage/memtable.rs` (BTreeMap buffer)

**Bulk load fast path** (COPY / `tba import`):
- Skip WAL entirely — write directly to row groups
- Sort by table's ORDER BY key if defined
- Build all indexes (bloom, zone map, sparse index) in one pass
- 10-100x faster than row-by-row INSERT for initial data loading
- Trades durability (no WAL = no crash recovery mid-load) for speed
- Triggered by `COPY ... FROM` or CLI `tba import`

**Schema inference** (DuckDB-style):
- `COPY FROM 'file.csv'` without a prior CREATE TABLE → auto-detect column names from header, infer types from first N rows (integers, floats, dates, strings)
- `CREATE TABLE events AS SELECT * FROM read_csv('data.csv')` — CTAS with auto-inference
- Parquet files carry their own schema → always auto-inferred
- Reduces friction: no manual CREATE TABLE needed for exploratory analysis

### 5.2 Update Path (memtable-style: delete-old + insert-new)
1. Parse UPDATE → identify affected row groups via zone maps / bloom filters
2. Scan to find matching rows → get (row_group_id, row_offset) pairs
3. Mark old rows as deleted in deletion vector (bitmap flip)
4. Read old row values, apply SET expressions to produce new rows
5. Insert new rows into memtable (same path as INSERT)
6. Log to WAL for crash recovery
- **Benefit**: One code path for all mutations through memtable. No delta store merge overhead on reads.

### 5.3 Delete Path
- Deletion vector per row group: bitmap of deleted row IDs
- Scans skip deleted rows (selection vector)
- Periodic vacuum: rewrite row groups to physically remove deleted rows
- **Reuse from**: `src/storage/bitmap.rs` (bitmap operations)

### 5.4 Transaction Model
- Start simple: **snapshot isolation** via row-group versioning
- Each transaction sees a consistent snapshot of row group versions
- Commit: make new row groups visible atomically (catalog pointer swap)
- Rollback: discard new pages, mark free
- **Time travel**: retain N old catalog snapshots (configurable `max_snapshots`, default 100). `SELECT * FROM events AS OF TIMESTAMP '2024-01-15'` resolves to the catalog snapshot active at that time → reads old row group versions. Old row groups not vacuumed until all referencing snapshots expire. Iceberg-inspired.
- Future: upgrade to full MVCC with undo buffers

### Files to modify/create
- **Modify**: `src/storage/memtable.rs` (typed insert buffer, not just BTreeMap<u64, RowDisk>)
- **Create**: `src/storage/deletion_vector.rs` (per-row-group delete bitmaps)
- **Create**: `src/transaction/mod.rs` (transaction manager, snapshot isolation)
- **Create**: `src/transaction/snapshot.rs` (consistent read snapshots)
- **Modify**: `src/storage/wal.rs` (transaction commit/abort records)

---

## Phase 6: AQP Improvements

**Goal**: Make approximate query processing a first-class differentiator.

### 6.1 Carry Forward (from existing codebase)
- HLL sketches for APPROX_COUNT_DISTINCT (`src/aqp/tdigest.rs`, `src/storage/hll.rs`)
- t-Digest for APPROX_PERCENTILE (`src/aqp/tdigest.rs`)
- Reservoir sampling (`src/aqp/sampler/reservoir.rs`)
- Row/SST sampling (`src/aqp/sampler/`)
- Accuracy calculator + estimator (`src/aqp/accuracy.rs`, `src/aqp/estimator.rs`)

### 6.2 New AQP Features
| Feature | Description |
|---------|-------------|
| Count-Min Sketch | Frequency estimation for GROUP BY heavy hitters |
| Stratified sampling | Per-group sampling for better GROUP BY accuracy |
| Progressive refinement | Return early approximate result, refine as more row groups scanned |
| Confidence intervals | Return (estimate, lower_bound, upper_bound) for all APPROX results |
| Sketch merging | Merge sketches across row groups efficiently |
| Auto-AQP | Optimizer can transparently use AQP when query has `WITHIN accuracy_target` clause |

### 6.3 SQL Syntax — Explicit AQP
```sql
SELECT APPROX_COUNT_DISTINCT(user_id) FROM events;
SELECT APPROX_PERCENTILE(latency, 0.99) FROM requests;
SELECT APPROX_SUM(revenue) FROM sales WITHIN 0.95;  -- 95% accuracy
SET aqp_mode = 'fast' | 'balanced' | 'accurate' | 'off';
```

### 6.4 Transparent Auto-AQP Mode
- `SET auto_aqp = true;` — engine automatically uses approximation for any query estimated to take >N seconds
- Optimizer rewrites exact aggregates (COUNT DISTINCT, percentile, SUM over large tables) into APPROX variants transparently
- Result includes `confidence: Approximate` flag + confidence interval so user knows it's approximate
- No SQL syntax change required from the user — just flip the setting
- Can combine with accuracy target: `SET auto_aqp_target = 0.99;` — only approximate if result will be within 1% of exact

### Files to modify/create
- **Create**: `src/aqp/cms.rs` (Count-Min Sketch)
- **Create**: `src/aqp/progressive.rs` (progressive refinement)
- **Modify**: `src/aqp/accuracy.rs` (confidence intervals, auto-AQP)
- **Modify**: `src/aqp/sampler/` (stratified sampling)
- **Keep**: `src/aqp/tdigest.rs`, `src/storage/hll.rs` (enhance, don't rewrite)

---

## Phase 7: C ABI & External Bindings

**Goal**: Expose TiBeAtDB via a stable C API.

### 7.1 C API Surface
```c
// Lifecycle
tba_db*    tba_open(const char* path, tba_config* config);
void          tba_close(tba_db* db);

// Queries
tba_stmt*  tba_prepare(tba_db* db, const char* sql);
tba_result* tba_execute(tba_stmt* stmt);
int           tba_step(tba_result* result);  // iterate rows

// Row access
int64_t       tba_column_int64(tba_result* result, int col);
double        tba_column_double(tba_result* result, int col);
const char*   tba_column_text(tba_result* result, int col);
int           tba_column_is_null(tba_result* result, int col);

// Transactions
int           tba_begin(tba_db* db);
int           tba_commit(tba_db* db);
int           tba_rollback(tba_db* db);

// Error handling
const char*   tba_errmsg(tba_db* db);
int           tba_errcode(tba_db* db);
```

### 7.2 Language Bindings (built on C ABI)

**Python** (`pip install tbadb`):
- ctypes wrapper around `libtba.so/dylib`
- Pythonic API: `db = tbadb.connect("data.tba")`, `df = db.sql("SELECT ...")` → returns list of dicts or integrates with pandas/polars
- Arrow export: `db.sql("...").to_arrow()` → zero-copy PyArrow table (uses Arrow-compatible memory layout)
- Priority binding — most analytics users are in Python

**Node.js** (`npm install tbadb`):
- N-API (native addon) wrapping C ABI
- Async API: `const db = await tba.open("data.tba")`, `const rows = await db.query("SELECT ...")`
- Streaming results for large result sets

### 7.3 Files to create
- **Create**: `src/ffi/mod.rs` (C ABI exports, `#[no_mangle] extern "C"`)
- **Create**: `include/tba.h` (C header file)
- **Create**: `bindings/python/` (ctypes wrapper, setup.py)
- **Create**: `bindings/nodejs/` (N-API addon, package.json)
- **Modify**: `Cargo.toml` (add `crate-type = ["cdylib", "staticlib"]`)

---

## Phase 8: Concurrency Evolution

**Goal**: Evolve from single-threaded to multi-writer.

### Layer 1 (Phase 1-5): Single-writer, single-reader
- No locking, simplest possible path
- One connection at a time

### Layer 2: Single-writer, multi-reader
- Readers get snapshot isolation (see consistent state)
- Writer holds exclusive lock on WAL + catalog
- Readers use old page versions (CoW or MVCC)

### Layer 3: Multi-writer, multi-reader
- Row-group level locking (different writers touch different row groups)
- Optimistic concurrency control for conflicting writes
- WAL serializes commits

### Layer 4: SQLite-Compatible C API Shape (Phase 7)
- Match SQLite's function naming convention where practical (`tba_open` ≈ `sqlite3_open`, `tba_step` ≈ `sqlite3_step`)
- Enables existing SQLite wrapper libraries in many languages to work with minimal adaptation
- NOT binary/wire compatibility — just a familiar C API surface

### Layer 5: Arrow Flight SQL Server (Phase 8+)
- Optional server mode: `tba serve <path> --port 8080`
- Implements Arrow Flight SQL protocol — any Flight SQL client (DBeaver, DataGrip, Tableau, JDBC/ODBC) can connect
- Native columnar transport — no row-by-row serialization overhead
- Turns embedded TiBeAtDB into a network-accessible analytics engine

### Files to create (incrementally)
- **Create**: `src/concurrency/lock.rs` (file-level and row-group-level locks)
- **Create**: `src/concurrency/mvcc.rs` (multi-version concurrency control)
- **Create**: `src/server/flight.rs` (Arrow Flight SQL server, Phase 8+)
- **Modify**: `src/transaction/` (add conflict detection, commit ordering)

---

## Implementation Order (Revised — 10 Phases)

```
Phase 1   ████████████  Storage engine foundation
Phase 2   ██████        Catalog + multi-table + constraints
Phase 3   ████████████  Vectorized execution engine
Phase 4   ████████████  SQL frontend (Tier 1-2)
Phase 5   ████████      CRUD + transactions + time travel
Phase 6   ██████        AQP + auto-AQP
Phase 7   ████████      C ABI + Python + Node.js bindings
Phase 8a  ██████        SQL power features (Tier 3)
Phase 8b  ██████        Engine optimizations + DX
Phase 9   ██████        Extensions + advanced types + server
Phase 10  ████████      Concurrency + production hardening
```

### Phase 1: Storage Engine Foundation
- Single-file format (.tba), page allocator (Roaring bitmap), pread/pwrite I/O
- Buffer manager (clock eviction, pin/unpin, dirty tracking)
- WAL sidecar (.tba-wal), crash recovery
- Column encodings: RLE, Delta, Dictionary, BitPack (carry forward + new)
- LZ4/ZSTD compression on top
- Auto encoding selector (ORC-inspired)

### Phase 2: Catalog + Multi-Table
- Catalog B+tree in data pages
- CREATE TABLE ... ORDER BY, DROP TABLE, ALTER TABLE
- Data types: all integer/float widths, Bool, Varchar, Blob, Date, Timestamp, Interval, Decimal
- NOT NULL, CHECK constraints
- information_schema virtual tables
- Schema validation

### Phase 3: Vectorized Execution Engine
- Arrow-compatible Vector (Flat, Constant, Dictionary, Sequence types)
- String inlining (≤12 bytes inline, overflow buffer)
- DataChunk, SelectionVector
- Custom hash table (open addressing, inline keys, xxHash3 SIMD)
- Push-based pipeline executor, morsel-driven parallelism
- Physical operators: SeqScan, Filter, Project, HashAggregate, Sort, Limit, TopN
- Late materialization, morsel-aware I/O prefetch
- Physical property propagation (Calcite-inspired)
- RuntimeStats infrastructure for AQE

### Phase 4: SQL Frontend (Tier 1-2)
- Parser expansion: JOINs, subqueries, CTEs, UNION, CASE, CAST
- INSERT, UPDATE, DELETE statements
- Built-in functions: string, math, date, NULL handling, regex
- generate_series(), COPY FROM/TO CSV
- Binder (name resolution, type checking, scope management)
- Logical optimizer (predicate pushdown, projection pushdown, constant folding, join reordering)
- Physical planner (join algorithm selection, scan strategy)
- EXPLAIN / EXPLAIN ANALYZE

### Phase 5: CRUD + Transactions + Time Travel
- Insert path: WAL → memtable → flush to row groups
- Update path: memtable-style (delete-old + insert-new via deletion vectors)
- Delete path: deletion vectors + periodic vacuum
- Snapshot isolation via catalog versioning
- Time travel: retain old snapshots, AS OF TIMESTAMP queries
- Bulk load fast path (skip WAL for COPY)
- Schema inference for CSV/Parquet import
- VACUUM command

### Phase 6: AQP + Auto-AQP
- Carry forward: HLL, t-digest, reservoir sampling
- New: Count-Min Sketch, progressive refinement, confidence intervals
- APPROX_* functions, WITHIN clause
- Auto-AQP mode (transparent approximation for slow queries)
- Stratified sampling for GROUP BY accuracy
- AQP early termination (stop scan when accuracy target met)

### Phase 7: API Surface
- C ABI (SQLite-compatible function shape)
- Python binding (pip install tbadb, ctypes wrapper, Arrow export)
- Node.js binding (N-API addon, async API)
- CLI: REPL with dot-commands, tab completion, progress indicator, multi-format output
- Query log + slow query log + sys.* virtual tables

### Phase 8a: SQL Power Features (Tier 3)
- Window functions (ROW_NUMBER, RANK, LAG, LEAD + frame specs)
- QUALIFY clause, SAMPLE clause, ASOF JOIN
- Views + materialized views (auto-refresh)
- Generated columns
- PRIMARY KEY, UNIQUE, FOREIGN KEY constraints
- GROUPING SETS / CUBE / ROLLUP
- Advanced aggregates: STDDEV, VARIANCE, STRING_AGG
- CREATE TABLE AS SELECT (CTAS)
- User-defined functions (Rust API + CREATE FUNCTION)
- COPY FROM/TO PARQUET

### Phase 8b: Engine Optimizations + DX
- Metadata-only query answering (COUNT/MIN/MAX from zone maps)
- Result caching (query_hash + table_version keyed)
- Partial aggregation pushdown (pre-aggregate per row group during scan)
- Compression-aware aggregation (SUM on RLE, COUNT DISTINCT on dict)
- Predicate pushdown into decoders (dictionary check before decode)
- Shared dictionaries, encoding hints per column
- Full AQE (hash join spill, runtime join switching, bloom filter joins, partition coalescing, hybrid hash GROUP BY)

### Phase 9: Extensions + Advanced Types + Server
- Extension system: loadable .tba_extension plugins
- JSON type + json_extract, json_each, ->> operator
- Array<T> + Map<K,V> types + functions
- Geo extension: POINT, ST_Distance, ST_Within, spatial index
- FTS extension: full-text index, MATCH()
- Arrow Flight SQL server mode
- Online backup (consistent snapshot copy)
- Table partitioning (hidden, auto-pruning, Iceberg-inspired)
- Sparse primary index (ClickHouse-style sorted marks)

### Phase 10: Concurrency + Production Hardening
- Single-writer/multi-reader with snapshot isolation
- Multi-writer with row-group level locking (aspirational)
- MVCC with undo buffers
- Performance tuning, benchmark suite
- File portability testing (cross-platform)
- Multi-level statistics (file + row-group + page)

**Dependencies**: 1→2→3→4→5 (linear foundation). 6 can start after 3. 7 after 5. 8a and 8b are independent of each other. 8a/8b/9/10 can be interleaved.

---

## What We Keep From the Existing Codebase

| Component | File | Reuse Strategy |
|-----------|------|----------------|
| RLE encoding | `src/storage/columnar/encoding/rle.rs` | Keep as-is |
| Delta encoding | `src/storage/columnar/encoding/delta.rs` | Keep as-is |
| Bloom filter | `src/storage/bloom/filter.rs` | Keep, embed in page format |
| Bitmap ops | `src/storage/bitmap.rs` | Reuse for deletion vectors, null bitmaps, bitmap indexes (free list uses Roaring crate) |
| HLL sketch | `src/storage/hll.rs` | Keep as-is |
| t-Digest | `src/aqp/tdigest.rs` | Keep, add merge ops |
| Aligned vectors | `src/utils/aligned_vec.rs` | Core of vectorized engine |
| Memtable | `src/storage/memtable.rs` | Refactor for typed inserts |
| Column metadata | `src/types.rs` | Extend for new types |
| Zone map stats | `src/storage/columnar/writer.rs` | Refactor into page writer |
| Compaction logic | `src/storage/compaction/merger.rs` | Adapt for in-file compaction |
| Predicate eval | `src/query/ast.rs::PredicateExpr` | Keep, extend for new ops |
| Accuracy calc | `src/aqp/accuracy.rs` | Keep + enhance |
| Sampling | `src/aqp/sampler/` | Keep all three samplers |
| Config system | `src/config.rs` | Extend for new options |

## What We Retire

| Component | Why |
|-----------|-----|
| Multi-file SSTable reader/writer | Replaced by single-file page I/O |
| Legacy columnar format (`sstable/columnar.rs`) | Already deprecated |
| CSV loader as primary ingestion | Deferred to future plan (CLI `tba import` convenience command) |
| REPL (in current form) | Replace with proper CLI using C API |
| StorageManager's file-scanning logic | Catalog replaces file discovery |

---

## Verification Plan

### Unit Tests
- Page allocator: alloc/free/reuse cycles, bitmap correctness
- Encodings: round-trip all types through all encodings
- Buffer manager: eviction under memory pressure, dirty page writeback
- WAL: crash recovery simulation (write partial records, verify replay)
- Catalog: CRUD operations on table metadata

### Integration Tests
- End-to-end: CREATE TABLE → INSERT → SELECT → verify results
- JOIN correctness: hash join vs sort-merge vs nested-loop produce same results
- Transaction isolation: concurrent readers see consistent snapshots
- Crash recovery: kill process mid-write, reopen, verify data integrity
- AQP accuracy: APPROX results within confidence bounds of exact results

### Benchmarks
- Scan throughput: rows/sec for full table scan (compare with DuckDB)
- Aggregation: GROUP BY with varying cardinality
- Ingestion: INSERT throughput (rows/sec)
- File size: compression ratio vs Parquet for same dataset
- Memory: peak RSS under varying buffer pool sizes

### Compatibility
- C ABI: test from C, Python (ctypes), and Go (cgo)
- File portability: create on Linux, read on macOS

---
---

# PART 2: Per-File, Per-Function Granular Architecture

Every file TiBeAtDB needs, every struct, every function, every data flow — in implementation order.

---

## src/lib.rs (modify)

Current: re-exports `aqp`, `config`, `datagen`, `driver`, `errors`, `ingestion`, `query`, `repl`, `storage`, `types`, `utils`.

New module tree:
```rust
pub mod types;        // core data types (expanded)
pub mod errors;       // error types (expanded)
pub mod config;       // configuration (expanded)
pub mod storage;      // storage engine (major overhaul)
pub mod catalog;      // NEW: table catalog
pub mod query;        // SQL frontend (major expansion)
pub mod execution;    // NEW: vectorized execution engine
pub mod aqp;          // approximate query processing (enhanced)
pub mod transaction;  // NEW: transaction manager
pub mod concurrency;  // NEW: locking & MVCC
pub mod ffi;          // NEW: C ABI exports
pub mod utils;        // utilities (expanded)
pub mod datagen;      // keep for testing/benchmarks
```

Retire: `driver` (empty), `ingestion` (placeholder), `repl` (replaced by CLI).

---

## src/types.rs (major expansion)

### Current State
- `Value` enum: `Int(i64)`, `Float(f64)`, `String(String)`
- `RowDisk`: version, crc, seq, values
- `ColumnMetadata`, `SSTableMetadata`, `AggregateValue`, `QueryResult`

### New/Modified Types

```rust
/// Logical data types for the type system
enum DataType {
    Bool,
    Int8, Int16, Int32, Int64,
    UInt8, UInt16, UInt32, UInt64,
    Float32, Float64,
    Decimal { precision: u8, scale: u8 },
    Varchar { max_len: Option<u32> },
    Blob,
    Date,          // days since epoch (i32)
    Timestamp,     // microseconds since epoch (i64)
    Interval,
    Null,
}

/// Physical value representation (expanded from current Value)
enum Value {
    Null,
    Bool(bool),
    Int8(i8), Int16(i16), Int32(i32), Int64(i64),
    UInt8(u8), UInt16(u16), UInt32(u32), UInt64(u64),
    Float32(f32), Float64(f64),
    Decimal(i128, u8),     // (unscaled_value, scale)
    Varchar(String),
    Blob(Vec<u8>),
    Date(i32),
    Timestamp(i64),
    Interval { months: i32, days: i32, microseconds: i64 },  // PostgreSQL-style interval
}
```

### Functions
- `Value::data_type(&self) -> DataType` — return the DataType for a Value
- `Value::coerce_to(target: DataType) -> Result<Value>` — implicit type coercion
- `Value::compare(&self, other: &Value) -> Ordering` — cross-type comparison
- `Value::as_i64(&self) -> Option<i64>` — safe extraction helpers (one per type)
- `Value::size_bytes(&self) -> usize` — memory footprint
- `DataType::is_numeric(&self) -> bool`
- `DataType::is_integer(&self) -> bool`
- `DataType::is_comparable(&self, other: &DataType) -> bool`
- `DataType::common_type(a: &DataType, b: &DataType) -> Option<DataType>` — find widest compatible type

### ColumnMetadata (expanded)
```rust
struct ColumnMetadata {
    name: String,
    data_type: DataType,
    encoding: EncodingType,
    compression: CompressionType,
    null_count: u64,
    distinct_count: u64,
    min_value: Option<Value>,
    max_value: Option<Value>,
    sum: Option<f64>,
    page_ids: Vec<u64>,        // pages holding this column's data
    index_page_ids: Vec<u64>,  // pages holding indexes for this column
}
```

### RowGroupMetadata
```rust
struct RowGroupMetadata {
    id: u64,
    row_count: u64,
    columns: Vec<ColumnMetadata>,
    deletion_vector_page: Option<u64>,
    created_txn: u64,
    min_row_id: u64,
    max_row_id: u64,
}
```

### QueryProfile (for EXPLAIN ANALYZE)
```rust
struct QueryProfile {
    total_elapsed_ns: u64,
    planning_ns: u64,
    execution_ns: u64,
    rows_scanned: u64,
    rows_returned: u64,
    row_groups_scanned: u64,
    row_groups_skipped: u64,       // via zone maps / bloom / sparse index
    pages_read: u64,
    cache_hits: u64,
    cache_misses: u64,
    bytes_read: u64,
    peak_memory: usize,
    operator_profiles: Vec<OperatorProfile>,  // per-operator breakdown
}

struct OperatorProfile {
    operator_name: String,         // "SeqScan", "HashAggregate", etc.
    rows_in: u64,
    rows_out: u64,
    elapsed_ns: u64,
    peak_memory: usize,
}
```

### ConfidenceFlag
```rust
enum ConfidenceFlag {
    Exact,                // result is exact (no approximation)
    Approximate,          // used AQP sketches/sampling
    Progressive,          // partial result, still refining
}
```

### QueryResult (enhanced)
```rust
struct QueryResult {
    columns: Vec<String>,
    data_types: Vec<DataType>,
    chunks: Vec<DataChunk>,        // vectorized results
    row_count: u64,
    confidence: ConfidenceFlag,
    confidence_interval: Option<(f64, f64)>,  // (lower, upper)
    warnings: Vec<String>,
    profile: Option<QueryProfile>, // populated when EXPLAIN ANALYZE
    sampling_rate: Option<f64>,
    cached: bool,                  // true if served from result cache
}
```

---

## src/errors.rs (expand)

### New Error Variants
```rust
enum StorageError {
    // ... existing ...
    PageCorrupted { page_id: u64, expected_crc: u32, actual_crc: u32 },
    PageOutOfBounds { page_id: u64, page_count: u64 },
    FreeListFull,
    WalCorrupted { offset: u64, reason: String },
    WalReplayFailed { lsn: u64, reason: String },
    BufferPoolExhausted { requested: usize, available: usize },
    FileFormatInvalid { magic: [u8; 4] },
    VersionMismatch { file_version: u32, supported: u32 },
}

enum CatalogError {
    TableNotFound(String),
    TableAlreadyExists(String),
    ColumnNotFound { table: String, column: String },
    SchemaEvolutionConflict(String),
    TypeMismatch { expected: DataType, got: DataType },
}

enum TransactionError {
    WriteConflict { txn_id: u64, conflicting_txn: u64 },
    SnapshotExpired { txn_id: u64 },
    DeadlockDetected,
    RollbackRequired(String),
}

enum ExecutionError {
    TypeMismatch { operator: String, left: DataType, right: DataType },
    DivisionByZero,
    OverflowError,
    OutOfMemory { required: usize },
    JoinKeyMismatch,
    WindowFrameInvalid(String),
}

enum QueryError {
    ParseError { position: usize, message: String, sql_context: String },  // includes "  ^^^" position marker
    BindError { message: String, suggestions: Vec<String> },  // "column 'usr_id' not found, did you mean 'user_id'?"
    PlanError(String),
    UnsupportedFeature(String),     // valid SQL but not yet implemented
}
```

---

## src/config.rs (expand)

### TbaConfig (replaces current Config)
```rust
struct TbaConfig {
    // Storage
    page_size: u32,                      // default: 262144 (256KB)
    row_group_size: u64,                 // default: 122880 (120K)
    default_compression: CompressionType, // default: LZ4
    auto_encoding: bool,                 // default: true (ORC-style auto-select)

    // Buffer Manager
    buffer_pool_size: usize,             // default: 256MB
    max_memory: usize,                   // default: 80% of system RAM

    // WAL
    wal_enabled: bool,                   // default: true
    wal_sync_mode: WalSyncMode,          // Immediate | Batched | None
    checkpoint_interval_secs: u64,       // default: 30

    // Performance profile
    profile: PerformanceProfile,         // ReadOptimized | WriteOptimized | Balanced

    // AQP
    aqp_mode: AqpMode,                   // Off | Fast | Balanced | Accurate
    accuracy_target: f64,                // default: 0.95
    aqp_k: u32,                          // default: 2

    // Execution
    result_cache_size: usize,            // default: 67108864 (64MB), 0 = disabled
    prefetch_enabled: bool,              // default: true (morsel-aware I/O prefetch)

    // Concurrency
    max_readers: u32,                    // default: 64
    max_writers: u32,                    // default: 1 (phase 1)
}
```

### Functions
- `TbaConfig::default() -> Self`
- `TbaConfig::load_from_file(path: &Path) -> Result<Self>`
- `TbaConfig::save_to_file(&self, path: &Path) -> Result<()>`
- `TbaConfig::with_profile(profile: PerformanceProfile) -> Self` — preset configs
- `TbaConfig::validate(&self) -> Result<()>` — sanity checks

---

## src/storage/mod.rs (restructure)

```rust
pub mod page;       // NEW: page allocator & page I/O
pub mod buffer;     // NEW: buffer manager & page cache
pub mod wal;        // NEW: write-ahead log
pub mod format;     // NEW: file header, footer, magic
pub mod memtable;   // KEEP: in-memory write buffer (refactored)
pub mod columnar;   // KEEP: encoding/decoding (refactored for pages)
pub mod bloom;      // KEEP: bloom filters
pub mod bitmap;     // KEEP: bitmap operations (for deletion vectors, null bitmaps; free list uses `roaring` crate)
pub mod hll;        // KEEP: HyperLogLog
pub mod compaction;  // KEEP: adapted for in-file compaction
pub mod deletion_vector; // NEW: per-row-group delete bitmaps
```

Retire: `sstable/` (entire module — replaced by page-based I/O), `csv_loader.rs` (replace with INSERT), `flush.rs` (replaced by buffer manager flush), `manager.rs` (replaced by catalog + buffer manager).

---

## src/storage/format.rs (new)

### Constants
```rust
const MAGIC: [u8; 4] = *b"TBAD"; // TBA Database
const FORMAT_VERSION: u32 = 1;
const HEADER_SIZE: usize = 128;    // fixed, fits in any page size
const FOOTER_SIZE: usize = 64;
```

### FileHeader
```rust
#[repr(C)]
struct FileHeader {
    magic: [u8; 4],           // "TBAD"
    version: u32,             // format version
    page_size: u32,           // bytes per page
    page_count: u64,          // total pages in file
    free_list_page: u64,      // first page of free list
    catalog_root_page: u64,   // root page of catalog B+tree
    checkpoint_lsn: u64,      // last checkpointed WAL LSN
    next_txn_id: u64,         // next transaction ID to assign
    next_row_group_id: u64,   // next row group ID
    flags: u64,               // feature flags (compression support, etc.)
    created_at: u64,          // timestamp
    checksum: u32,            // CRC32 of header fields
    _reserved: [u8; 48],      // future use, pad to 128 bytes (4+4+4+8+8+8+8+8+8+8+8+4+48=128)
}
```

### FileFooter
```rust
#[repr(C)]
struct FileFooter {
    magic: [u8; 4],           // "TBAD" (redundant for recovery)
    catalog_root_page: u64,   // redundant copy
    page_count: u64,          // redundant copy
    checkpoint_lsn: u64,      // redundant copy
    checksum: u32,            // CRC32 of footer fields
    _reserved: [u8; 32],      // pad to 64 bytes (4+8+8+8+4+32=64)
}
```

### Functions
- `FileHeader::new(page_size: u32) -> Self`
- `FileHeader::read(file: &File) -> Result<Self>`
- `FileHeader::write(&self, file: &mut File) -> Result<()>`
- `FileHeader::validate(&self) -> Result<()>` — check magic, version, checksum
- `FileFooter::read(file: &File, page_size: u32) -> Result<Self>`
- `FileFooter::write(&self, file: &mut File, offset: u64) -> Result<()>`
- `create_database(path: &Path, config: &TbaConfig) -> Result<()>` — initialize new .tba file with header, empty free list, empty catalog, footer
- `open_database(path: &Path) -> Result<FileHeader>` — read & validate header
- `open_or_create(path: &Path, config: &TbaConfig) -> Result<FileHeader>` — auto-create DB file on first open (SQLite-style UX — no separate "create" step needed)

---

## src/storage/page.rs (new)

### PageId & PageType
```rust
type PageId = u64;

#[repr(u8)]
enum PageType {
    Header = 0,
    FreeList = 1,
    Catalog = 2,
    ColumnData = 3,
    ColumnIndex = 4,
    RowGroupMeta = 5,
    DeletionVector = 6,
    SparseIndex = 7,       // ClickHouse-style sorted marks for ORDER BY key
    Overflow = 8,
    Temp = 9,
}
```

### PageHeader (first bytes of every page)
```rust
#[repr(C)]
struct PageHeader {
    page_id: PageId,       // 8 bytes
    page_type: u8,         // 1 byte
    flags: u8,             // 1 byte (dirty, pinned, compressed)
    item_count: u16,       // 2 bytes — number of items in page
    free_space_offset: u16, // 2 bytes — start of free space
    checksum: u32,         // 4 bytes — CRC32 of page content
    _reserved: [u8; 6],    // pad to 24 bytes
}
// Usable space per page = page_size - 24
```

### RawPage
```rust
struct RawPage {
    header: PageHeader,
    data: Vec<u8>,         // page_size - sizeof(PageHeader)
}
```

### PageAllocator
```rust
struct PageAllocator {
    file: File,
    page_size: u32,
    page_count: u64,
    free_bitmap: RoaringBitmap,  // Roaring bitmap, set bits = free pages
    free_list_pages: Vec<PageId>,
}
```

### PageAllocator Functions
- `PageAllocator::new(file: File, header: &FileHeader) -> Self`
- `PageAllocator::load_free_list(&mut self) -> Result<()>` — read free list pages from file
- `PageAllocator::allocate(&mut self) -> Result<PageId>` — find first free bit, clear it, extend file if needed
- `PageAllocator::allocate_contiguous(&mut self, count: u64) -> Result<PageId>` — allocate N consecutive pages (for large row groups)
- `PageAllocator::free(&mut self, page_id: PageId) -> Result<()>` — set bit to free
- `PageAllocator::free_batch(&mut self, page_ids: &[PageId]) -> Result<()>` — free multiple pages
- `PageAllocator::flush_free_list(&mut self) -> Result<()>` — write free bitmap back to file
- `PageAllocator::extend_file(&mut self, additional_pages: u64) -> Result<()>` — grow file
- `PageAllocator::read_page(&self, page_id: PageId) -> Result<RawPage>` — read page from disk
- `PageAllocator::write_page(&mut self, page: &RawPage) -> Result<()>` — write page to disk
- `PageAllocator::total_pages(&self) -> u64`
- `PageAllocator::free_pages(&self) -> u64`
- `PageAllocator::used_pages(&self) -> u64`
- `PageAllocator::fragmentation_ratio(&self) -> f64` — free_pages / total_pages

---

## src/storage/buffer.rs (new)

### BufferFrame
```rust
struct BufferFrame {
    page: RawPage,
    page_id: PageId,
    pin_count: u32,         // number of active users
    is_dirty: bool,         // modified since load
    last_accessed: u64,     // for clock eviction
    lsn: u64,              // last LSN that modified this page
}
```

### BufferManager
```rust
struct BufferManager {
    allocator: PageAllocator,
    frames: HashMap<PageId, usize>,  // page_id → frame_pool index
    frame_pool: Vec<BufferFrame>,
    max_frames: usize,               // = buffer_pool_size / page_size
    clock_hand: usize,               // for clock eviction
    stats: BufferStats,
}

struct BufferStats {
    cache_hits: u64,
    cache_misses: u64,
    pages_written: u64,
    pages_read: u64,
    evictions: u64,
}
```

### BufferManager Functions
- `BufferManager::new(allocator: PageAllocator, pool_size: usize) -> Self`
- `BufferManager::fetch_page(&mut self, page_id: PageId) -> Result<&BufferFrame>` — load page into cache, pin it. Cache hit or miss + evict if needed
- `BufferManager::fetch_page_mut(&mut self, page_id: PageId) -> Result<&mut BufferFrame>` — same but marks dirty
- `BufferManager::new_page(&mut self, page_type: PageType) -> Result<PageId>` — allocate + create empty frame
- `BufferManager::pin(&mut self, page_id: PageId)` — increment pin count
- `BufferManager::unpin(&mut self, page_id: PageId)` — decrement pin count, make evictable
- `BufferManager::mark_dirty(&mut self, page_id: PageId)` — flag for write-back
- `BufferManager::flush_page(&mut self, page_id: PageId) -> Result<()>` — write dirty page to disk
- `BufferManager::flush_all(&mut self) -> Result<()>` — write all dirty pages
- `BufferManager::evict_one(&mut self) -> Result<()>` — clock algorithm: find unpinned frame, flush if dirty, reclaim
- `BufferManager::free_page(&mut self, page_id: PageId) -> Result<()>` — remove from cache + free in allocator
- `BufferManager::stats(&self) -> &BufferStats`
- `BufferManager::hit_rate(&self) -> f64` — cache_hits / (cache_hits + cache_misses)

---

## src/storage/wal.rs (new)

### WalRecord
```rust
#[repr(u8)]
enum WalOperation {
    Insert = 1,
    Update = 2,
    Delete = 3,
    CreateTable = 4,
    DropTable = 5,
    AlterTable = 6,
    Checkpoint = 7,
    TxnBegin = 8,
    TxnCommit = 9,
    TxnAbort = 10,
    PageWrite = 11,    // physical logging: before/after image of page
}

struct WalRecord {
    lsn: u64,               // log sequence number (monotonic)
    txn_id: u64,             // transaction that produced this record
    operation: WalOperation,
    table_id: Option<u64>,
    payload: Vec<u8>,        // operation-specific data
    prev_lsn: u64,           // previous LSN for this transaction (for undo chain)
    checksum: u32,           // CRC32 of entire record
}
```

### WalWriter
```rust
struct WalWriter {
    file: File,              // .tba-wal file
    current_lsn: u64,
    buffer: Vec<u8>,         // write buffer (batch before fsync)
    sync_mode: WalSyncMode,
    file_size: u64,
}
```

### WalWriter Functions
- `WalWriter::create(path: &Path, sync_mode: WalSyncMode) -> Result<Self>`
- `WalWriter::open(path: &Path) -> Result<Self>` — open existing WAL
- `WalWriter::append(&mut self, record: WalRecord) -> Result<u64>` — write record, return LSN
- `WalWriter::flush(&mut self) -> Result<()>` — flush buffer to disk
- `WalWriter::sync(&mut self) -> Result<()>` — fsync to durable storage
- `WalWriter::current_lsn(&self) -> u64`
- `WalWriter::truncate(&mut self, up_to_lsn: u64) -> Result<()>` — remove records up to LSN (after checkpoint)

### WalReader
```rust
struct WalReader {
    file: File,
    current_offset: u64,
}
```

### WalReader Functions
- `WalReader::open(path: &Path) -> Result<Self>`
- `WalReader::read_next(&mut self) -> Result<Option<WalRecord>>` — read next record, validate CRC
- `WalReader::seek_to_lsn(&mut self, lsn: u64) -> Result<()>` — position at specific LSN
- `WalReader::iter_from(&mut self, lsn: u64) -> WalIterator` — iterate records from LSN forward
- `WalReader::collect_active_txns(&mut self) -> Result<Vec<u64>>` — find uncommitted transactions

### WalRecovery
```rust
struct WalRecovery;
```

### WalRecovery Functions
- `WalRecovery::replay(wal_path: &Path, buffer_mgr: &mut BufferManager) -> Result<u64>` — replay all committed records, return highest LSN
- `WalRecovery::undo_uncommitted(wal_path: &Path, buffer_mgr: &mut BufferManager, active_txns: &[u64]) -> Result<()>` — undo effects of aborted transactions
- `WalRecovery::needs_recovery(data_path: &Path, wal_path: &Path) -> Result<bool>` — check if WAL exists and has un-checkpointed records

### Checkpoint
```rust
struct Checkpointer {
    buffer_mgr: Arc<Mutex<BufferManager>>,
    wal_writer: Arc<Mutex<WalWriter>>,
    interval: Duration,
}
```

### Checkpointer Functions
- `Checkpointer::new(buffer_mgr, wal_writer, interval) -> Self`
- `Checkpointer::checkpoint(&self) -> Result<()>` — flush all dirty pages, write checkpoint record to WAL, update header LSN, truncate WAL
- `Checkpointer::start_background_thread(&self) -> JoinHandle<()>` — periodic checkpoint

---

## src/storage/memtable.rs (refactor)

### Current State
- `BTreeMap<u64, RowDisk>` keyed by user_id
- Static `GLOBAL_SEQ` for ordering

### New Design
```rust
struct Memtable {
    rows: Vec<Vec<Value>>,       // row-oriented buffer (will transpose on flush)
    schema: Vec<(String, DataType)>,
    row_count: u64,
    size_bytes: u64,             // approximate memory usage
    max_rows: u64,               // flush threshold (= row_group_size)
    max_bytes: usize,            // memory flush threshold
    txn_ids: Vec<u64>,           // which txn inserted each row
}
```

### Functions
- `Memtable::new(schema: Vec<(String, DataType)>, max_rows: u64, max_bytes: usize) -> Self`
- `Memtable::insert(&mut self, row: Vec<Value>, txn_id: u64) -> Result<()>` — append row, track size
- `Memtable::should_flush(&self) -> bool` — row_count >= max_rows || size_bytes >= max_bytes
- `Memtable::drain(&mut self) -> Vec<Vec<Value>>` — take all rows, reset to empty
- `Memtable::scan(&self, predicate: Option<&PredicateExpr>, columns: &[usize]) -> Vec<Vec<Value>>` — scan memtable with optional filter, project specific columns
- `Memtable::row_count(&self) -> u64`
- `Memtable::size_bytes(&self) -> u64`
- `Memtable::clear(&mut self)`
- `Memtable::schema(&self) -> &[(String, DataType)]`

---

## src/storage/columnar/encoding/mod.rs (expand)

### Current: `rle.rs`, `delta.rs`
### Add: `dictionary.rs`, `bitpack.rs`, `fsst.rs`

### EncodingType
```rust
enum EncodingType {
    Uncompressed,
    Rle,
    Delta,
    Dictionary,    // NEW
    BitPack,       // NEW
    Fsst,          // NEW
}

enum CompressionType {
    None,
    Lz4,
    Zstd,
}
```

### src/storage/columnar/encoding/dictionary.rs (new)
```rust
struct DictionaryEncoder;
struct DictionaryDecoder;

struct DictionaryPage {
    entries: Vec<Value>,          // unique values
    index_width: u8,             // bits per index (ceil(log2(entries.len())))
}
```

Functions:
- `DictionaryEncoder::encode(values: &[Value]) -> Result<(DictionaryPage, Vec<u32>)>` — build dictionary, return indices
- `DictionaryEncoder::should_use(values: &[Value]) -> bool` — true if distinct_count < values.len() / 2
- `DictionaryDecoder::decode(dict: &DictionaryPage, indices: &[u32]) -> Vec<Value>`
- `DictionaryPage::write(writer: &mut impl Write) -> Result<()>`
- `DictionaryPage::read(reader: &mut impl Read) -> Result<Self>`

### src/storage/columnar/encoding/bitpack.rs (new)
```rust
struct BitPackEncoder;
struct BitPackDecoder;

struct BitPackedBlock {
    base: i64,         // frame-of-reference base value
    bit_width: u8,     // bits per value after subtracting base
    count: u32,        // number of values
    data: Vec<u8>,     // packed bits
}
```

Functions:
- `BitPackEncoder::encode_i64(values: &[i64]) -> BitPackedBlock` — compute min as base, bit_width = ceil(log2(max - min + 1)), pack
- `BitPackEncoder::encode_u32(values: &[u32]) -> BitPackedBlock` — for dictionary indices
- `BitPackDecoder::decode_i64(block: &BitPackedBlock) -> Vec<i64>` — unpack, add base
- `BitPackedBlock::write(writer: &mut impl Write) -> Result<()>`
- `BitPackedBlock::read(reader: &mut impl Read) -> Result<Self>`
- `optimal_bit_width(min: i64, max: i64) -> u8`

### src/storage/columnar/encoding/fsst.rs (new)
```rust
struct FsstEncoder {
    symbol_table: [Option<Vec<u8>>; 256],  // up to 256 symbols
    symbol_count: u8,
}
struct FsstDecoder;
```

Functions:
- `FsstEncoder::train(corpus: &[&str]) -> Self` — build symbol table from sample strings
- `FsstEncoder::encode(&self, input: &str) -> Vec<u8>` — replace substrings with symbol bytes
- `FsstDecoder::decode(table: &FsstEncoder, encoded: &[u8]) -> String`
- `FsstEncoder::write(writer: &mut impl Write) -> Result<()>` — serialize symbol table
- `FsstEncoder::read(reader: &mut impl Read) -> Result<Self>`

### Shared Dictionaries
- For stable-cardinality columns (country codes, status enums), share one dictionary across all row groups
- `SharedDictionary { dict_page_id: PageId, entries: Vec<Value> }` stored in catalog per-column
- New row groups reference the shared dictionary instead of building per-row-group dictionaries
- Saves space (one dictionary vs N copies) + enables cross-row-group set operations on dictionary indices directly

### Auto Encoding Selector (in columnar/writer.rs)
```rust
fn select_encoding(values: &[Value], data_type: &DataType, hints: Option<EncodingType>) -> EncodingType
```
Logic (ORC-inspired, with user hint override):
0. If user provided `encoding_hint` at CREATE TABLE → use that (user knows their data)
1. If `data_type` is Bool → BitPack (1 bit per value)
2. If `data_type` is integer and values are monotonic → Delta
3. If `data_type` is integer and (max - min) < 2^16 → BitPack (frame-of-reference)
4. If distinct_count < len / 10 → RLE (if sorted) or Dictionary (if unsorted)
5. If `data_type` is Varchar → FSST if avg_len > 8, else Dictionary
6. Fallback → Uncompressed

---

## src/storage/columnar/writer.rs (refactor)

### Current: writes columns to individual files in a directory
### New: writes columns to pages via BufferManager

### ColumnPageWriter
```rust
struct ColumnPageWriter<'a> {
    buffer_mgr: &'a mut BufferManager,
    page_size: u32,
}
```

Functions:
- `ColumnPageWriter::write_column(&mut self, values: &[Value], data_type: &DataType, encoding: EncodingType, compression: CompressionType) -> Result<Vec<PageId>>` — encode values → compress → split into pages → write via buffer manager → return page IDs
- `ColumnPageWriter::write_row_group(&mut self, rows: &[Vec<Value>], schema: &[(String, DataType)]) -> Result<RowGroupMetadata>` — transpose rows to columns → select encoding per column → write each column → write stats page → return metadata
- `ColumnPageWriter::write_zone_map(&mut self, col_meta: &ColumnMetadata) -> Result<PageId>` — write min/max/null_count/distinct_count as a page
- `ColumnPageWriter::build_indexes(&mut self, column_values: &[Value], col_name: &str) -> Result<Vec<PageId>>` — build bloom + bitmap + HLL + t-digest indexes, write as pages, return page IDs

### Reuse from existing writer:
- `compute_column_stats()` — min, max, sum, distinct_count calculation
- RLE/delta encoding calls
- Bloom filter construction
- HLL/t-digest/bitmap index construction

---

## src/storage/columnar/reader.rs (refactor)

### Current: reads from files using mmap or owned bytes
### New: reads from pages via BufferManager

### ColumnPageReader
```rust
struct ColumnPageReader<'a> {
    buffer_mgr: &'a BufferManager,
}
```

Functions:
- `ColumnPageReader::read_column(&self, page_ids: &[PageId], data_type: &DataType, encoding: EncodingType, compression: CompressionType) -> Result<Vec<Value>>` — fetch pages → decompress → decode → return values
- `ColumnPageReader::read_column_i64(&self, page_ids: &[PageId], encoding: EncodingType) -> Result<Vec<i64>>` — type-specialized fast path
- `ColumnPageReader::read_column_f64(&self, page_ids: &[PageId], encoding: EncodingType) -> Result<Vec<f64>>`
- `ColumnPageReader::read_column_vectorized(&self, page_ids: &[PageId], data_type: &DataType, encoding: EncodingType) -> Result<Vector>` — read directly into Arrow-compatible Vector format
- `ColumnPageReader::predicate_check_dictionary(&self, page_ids: &[PageId], predicate: &PredicateExpr) -> Result<PredicateResult>` — for dictionary-encoded columns: read only the dictionary page, check if predicate value exists in dictionary entries. Returns `Skip` (value absent, skip entire chunk), `All` (all rows match), or `Scan` (must decode and filter). Avoids full decode when predicate eliminates the chunk
- `ColumnPageReader::read_zone_map(&self, page_id: PageId) -> Result<ColumnMetadata>`
- `ColumnPageReader::read_bloom_filter(&self, page_id: PageId) -> Result<BloomFilterWrapper>`
- `ColumnPageReader::read_bitmap_index(&self, page_id: PageId) -> Result<Vec<Bitmap>>`
- `ColumnPageReader::read_hll(&self, page_id: PageId) -> Result<HllSketch>`
- `ColumnPageReader::read_tdigest(&self, page_id: PageId) -> Result<TDigest>`

---

## src/storage/deletion_vector.rs (new)

### DeletionVector
```rust
struct DeletionVector {
    row_group_id: u64,
    bitmap: Bitmap,           // reuse from src/storage/bitmap.rs
    deleted_count: u64,
}
```

Functions:
- `DeletionVector::new(row_group_id: u64, row_count: u64) -> Self` — empty (no deletes)
- `DeletionVector::mark_deleted(&mut self, row_offset: u64)` — set bit
- `DeletionVector::is_deleted(&self, row_offset: u64) -> bool` — check bit
- `DeletionVector::deleted_count(&self) -> u64`
- `DeletionVector::deletion_ratio(&self) -> f64` — deleted / total, used to trigger vacuum
- `DeletionVector::to_selection_vector(&self, total_rows: u64) -> Vec<u32>` — invert: return indices of NON-deleted rows for vectorized scan
- `DeletionVector::write_to_page(&self, buffer_mgr: &mut BufferManager) -> Result<PageId>`
- `DeletionVector::read_from_page(buffer_mgr: &BufferManager, page_id: PageId) -> Result<Self>`
- `DeletionVector::merge(&mut self, other: &DeletionVector)` — union of deleted sets

---

## src/storage/compaction/ (adapt for in-file)

### Retain: `merger.rs` core merge logic (k-way merge with dedup)
### Modify: operate on page IDs instead of file paths

### InFileCompactor
```rust
struct InFileCompactor<'a> {
    buffer_mgr: &'a mut BufferManager,
    catalog: &'a mut Catalog,
}
```

Functions:
- `InFileCompactor::compact_row_group(&mut self, rg_id: u64) -> Result<u64>` — rewrite row group: apply deletion vector → new clean row group → free old pages → return new row group ID
- `InFileCompactor::merge_row_groups(&mut self, rg_ids: &[u64]) -> Result<u64>` — merge multiple small row groups into one large one (k-way merge on sort key)
- `InFileCompactor::vacuum_table(&mut self, table_name: &str) -> Result<VacuumStats>` — compact all row groups with high deletion ratio
- `InFileCompactor::defragment(&mut self) -> Result<()>` — rearrange pages to reduce fragmentation (move data toward file start, truncate)

### Retire: `stcs.rs`, `lcs.rs`, `scheduler.rs`, `engine.rs` — these are multi-file LSM strategies. Replace with simpler in-file row-group compaction.

---

## src/catalog/mod.rs (new)

### Catalog
```rust
struct Catalog {
    tables: HashMap<String, TableMeta>,
    buffer_mgr: Arc<Mutex<BufferManager>>,
    root_page: PageId,
}

struct TableMeta {
    id: u64,
    name: String,
    schema: Vec<ColumnDef>,
    row_groups: Vec<RowGroupMetadata>,
    total_rows: u64,
    created_at: u64,
    updated_at: u64,
    sort_key: Option<Vec<String>>,        // ORDER BY key columns (ClickHouse-style)
    sparse_index_page: Option<PageId>,    // sparse index for sort key
}

struct ColumnDef {
    name: String,
    data_type: DataType,
    nullable: bool,
    default_value: Option<Value>,
    column_id: u16,           // stable ID for schema evolution
    encoding_hint: Option<EncodingType>,     // user override: ENCODING DELTA
    compression_hint: Option<CompressionType>, // user override: COMPRESSION ZSTD
}
```

### Catalog Functions
- `Catalog::create(buffer_mgr: Arc<Mutex<BufferManager>>) -> Result<Self>` — initialize empty catalog, write root page
- `Catalog::load(buffer_mgr: Arc<Mutex<BufferManager>>, root_page: PageId) -> Result<Self>` — read catalog from pages
- `Catalog::create_table(&mut self, name: &str, columns: Vec<ColumnDef>) -> Result<u64>` — allocate table ID, write catalog page
- `Catalog::drop_table(&mut self, name: &str) -> Result<()>` — remove table, free all its pages
- `Catalog::get_table(&self, name: &str) -> Option<&TableMeta>`
- `Catalog::get_table_mut(&mut self, name: &str) -> Option<&mut TableMeta>`
- `Catalog::list_tables(&self) -> Vec<&str>`
- `Catalog::add_row_group(&mut self, table: &str, rg: RowGroupMetadata) -> Result<()>`
- `Catalog::remove_row_group(&mut self, table: &str, rg_id: u64) -> Result<()>`
- `Catalog::alter_add_column(&mut self, table: &str, col: ColumnDef) -> Result<()>` — add column with default
- `Catalog::alter_drop_column(&mut self, table: &str, col_name: &str) -> Result<()>`
- `Catalog::flush(&mut self) -> Result<()>` — write catalog state to pages
- `Catalog::table_stats(&self, table: &str) -> Option<TableStats>` — row count, size, row group count
- `Catalog::snapshot(&self) -> CatalogSnapshot` — immutable copy for readers (Iceberg-style)

### CatalogSnapshot (for snapshot isolation)
```rust
struct CatalogSnapshot {
    tables: HashMap<String, TableMeta>,  // frozen copy
    snapshot_txn: u64,                   // transaction ID at snapshot time
}
```

Functions:
- `CatalogSnapshot::get_table(&self, name: &str) -> Option<&TableMeta>`
- `CatalogSnapshot::visible_row_groups(&self, table: &str) -> Vec<&RowGroupMetadata>` — only row groups created before snapshot_txn

---

## src/catalog/schema.rs (new)

### Schema Operations
```rust
struct SchemaValidator;
```

Functions:
- `SchemaValidator::validate_insert(table: &TableMeta, values: &[Value]) -> Result<()>` — type check each value against column def
- `SchemaValidator::validate_types(expected: &[DataType], actual: &[Value]) -> Result<Vec<Value>>` — coerce types where possible
- `SchemaValidator::resolve_column(table: &TableMeta, name: &str) -> Result<(usize, &ColumnDef)>` — find column by name, return index + def
- `SchemaValidator::check_nullable(table: &TableMeta, values: &[Option<Value>]) -> Result<()>` — ensure non-nullable columns have values
- `SchemaValidator::apply_defaults(table: &TableMeta, partial_values: &mut Vec<Option<Value>>)` — fill missing columns with defaults

---

## src/execution/mod.rs (new)

```rust
pub mod vector;     // DataChunk, Vector, SelectionVector (Arrow-compatible layout)
pub mod pipeline;   // push-based pipeline executor
pub mod scheduler;  // morsel scheduler
pub mod operators;  // all physical operators
pub mod hash_table; // custom open-addressing hash table for aggregates + joins
pub mod adaptive;   // Adaptive Query Execution (Spark-inspired runtime re-optimization)
pub mod properties; // physical property propagation (Calcite-inspired)

// --- adaptive.rs ---
// struct AdaptiveController {
//     memory_budget: usize,
//     stats: Vec<RuntimeStats>,      // per-operator
//     triggers: Vec<AdaptiveTrigger>,
// }
// enum AdaptiveTrigger {
//     HashJoinSpill { threshold_bytes: usize },   // hash→grace hash/sort-merge
//     JoinTypeSwitch { cardinality_ratio: f64 },   // runtime join re-selection
//     PartitionCoalesce { min_morsel_rows: u64 },  // merge small morsels
//     AqpEarlyStop { accuracy_target: f64 },       // stop scan when accurate enough
//     AggregateSpill { threshold_bytes: usize },   // hash agg → hybrid hash
// }
pub mod result_cache; // query result caching keyed by (query_hash, table_version)
```

---

## src/execution/vector.rs (new)

### Arrow-Compatible Memory Layout
Vectors use **Arrow-compatible buffer layout** for zero-copy interop with Arrow-based tools (DataFusion, Polars, PyArrow). This means:
- Fixed-width types: contiguous values buffer (64-byte aligned via `AlignedVec`)
- Validity bitmap: 1 bit per row, Arrow convention (1 = valid, 0 = null), packed LSB-first
- Variable-width (Varchar): offsets buffer (`Vec<i32>` or `Vec<i64>`) + data buffer (concatenated strings)
- No per-element heap allocation for strings — offsets into a flat data buffer

### Vector (single column of data)
```rust
enum VectorData {
    Bool(AlignedVec<u8>),        // bit-packed, 1 bit per value (Arrow boolean)
    Int8(AlignedVec<i8>),
    Int16(AlignedVec<i16>),
    Int32(AlignedVec<i32>),
    Int64(AlignedVec<i64>),
    UInt8(AlignedVec<u8>),
    UInt16(AlignedVec<u16>),
    UInt32(AlignedVec<u32>),
    UInt64(AlignedVec<u64>),
    Float32(AlignedVec<f32>),
    Float64(AlignedVec<f64>),
    Varchar { offsets: Vec<i32>, data: Vec<u8> },  // Arrow string layout
    // ... others
}

struct Vector {
    data: VectorData,
    validity: AlignedVec<u8>,  // null bitmap (Arrow-style: 1 = valid, 0 = null, bit-packed)
    len: usize,
}
```

### Vector Functions
- `Vector::new(data_type: DataType, capacity: usize) -> Self`
- `Vector::with_values_i64(values: Vec<i64>) -> Self`
- `Vector::with_values_f64(values: Vec<f64>) -> Self`
- `Vector::with_values_str(values: Vec<String>) -> Self`
- `Vector::len(&self) -> usize`
- `Vector::is_null(&self, idx: usize) -> bool`
- `Vector::set_null(&mut self, idx: usize)`
- `Vector::get_value(&self, idx: usize) -> Value` — extract single value (slow path)
- `Vector::data_type(&self) -> DataType`
- `Vector::as_i64_slice(&self) -> Option<&[i64]>` — zero-copy access for tight loops
- `Vector::as_f64_slice(&self) -> Option<&[f64]>`
- `Vector::filter(&self, selection: &SelectionVector) -> Vector` — compact using selection
- `Vector::constant(value: Value, len: usize) -> Vector` — broadcast single value

### SelectionVector
```rust
struct SelectionVector {
    indices: Vec<u32>,   // indices of selected rows
}
```

Functions:
- `SelectionVector::all(len: usize) -> Self` — [0, 1, 2, ..., len-1]
- `SelectionVector::from_bitmap(bitmap: &Bitmap) -> Self` — set bits → indices
- `SelectionVector::intersect(&self, other: &SelectionVector) -> SelectionVector` — AND
- `SelectionVector::union(&self, other: &SelectionVector) -> SelectionVector` — OR
- `SelectionVector::len(&self) -> usize`
- `SelectionVector::is_empty(&self) -> bool`

### DataChunk (multiple columns)
```rust
struct DataChunk {
    columns: Vec<Vector>,
    selection: Option<SelectionVector>,  // if present, only selected rows are active
    len: usize,                         // logical row count
}
```

Functions:
- `DataChunk::new(columns: Vec<Vector>) -> Self`
- `DataChunk::column(&self, idx: usize) -> &Vector`
- `DataChunk::column_mut(&mut self, idx: usize) -> &mut Vector`
- `DataChunk::num_columns(&self) -> usize`
- `DataChunk::len(&self) -> usize` — logical rows (respects selection)
- `DataChunk::physical_len(&self) -> usize` — actual vector lengths
- `DataChunk::project(&self, column_indices: &[usize]) -> DataChunk` — select columns
- `DataChunk::append(&mut self, other: &DataChunk)` — concatenate chunks
- `DataChunk::compact(&mut self)` — apply selection vector, remove unselected rows, clear selection
- `DataChunk::set_selection(&mut self, sel: SelectionVector)`

### Specialized Vector Types (DuckDB-inspired, avoid unnecessary materialization)
```rust
enum VectorType {
    Flat,           // standard: values buffer + validity bitmap
    Constant,       // single value broadcast to all rows (no 2048 copies)
    Dictionary {    // indices into shared dictionary (lazy decompression)
        dictionary: Box<Vector>,     // unique values
        indices: AlignedVec<u32>,    // per-row index into dictionary
    },
    Sequence {      // arithmetic sequence: base + step (e.g., row_number())
        base: i64,
        step: i64,
    },
}
```
- `ConstantVector`: stores 1 value + length. Used for WHERE col = 42 (broadcast constant), expression evaluation, NULLs fill for outer joins
- `DictionaryVector`: stores dictionary + indices. Avoids decompressing dictionary-encoded column data — operate on indices directly, resolve to values only when needed
- Operators should propagate vector types: filter on DictionaryVector → filter the indices, don't materialize

### String Inlining (DuckDB-inspired)
- Short strings (≤12 bytes): stored inline in a 16-byte slot (4 bytes length + 12 bytes data)
- Long strings: 4 bytes length + 4 bytes offset into overflow buffer
- `StringVector { inline_data: AlignedVec<[u8; 16]>, overflow: Vec<u8> }`
- Avoids heap allocation for common short strings (status codes, country codes, boolean-like strings)
- Transparent to operators: `get_str(idx) -> &str` handles both cases

**VECTOR_SIZE constant**: `const VECTOR_SIZE: usize = 2048;` — all vectors target this size for L1 cache alignment.

---

## src/execution/pipeline.rs (new)

### Physical Properties (Calcite-inspired)
```rust
struct PhysicalProperties {
    sort_order: Vec<(usize, SortOrder)>,  // output sort guarantee (empty = unsorted)
    partitioning: Partitioning,
    estimated_cardinality: Option<u64>,
}

enum Partitioning {
    Unknown,
    SinglePartition,
    HashPartitioned(Vec<usize>),  // column indices
}
```

### RuntimeStats (for Adaptive Query Execution)
```rust
struct RuntimeStats {
    rows_in: u64,
    rows_out: u64,
    bytes_processed: u64,
    elapsed_ns: u64,
    peak_memory: usize,
}
```

### Operator Trait
```rust
trait PhysicalOperator: Send {
    /// Called once before execution to initialize state
    fn init(&mut self) -> Result<()>;

    /// Push-based: receive a chunk, produce output chunks
    /// Returns None when this operator has no more output for this input
    fn execute(&mut self, input: Option<DataChunk>) -> Result<Option<DataChunk>>;

    /// Called after execution to clean up
    fn finalize(&mut self) -> Result<Option<DataChunk>>;

    /// Schema of output columns
    fn output_schema(&self) -> Vec<(String, DataType)>;

    /// Physical properties of output (sort order, partitioning)
    fn output_properties(&self) -> PhysicalProperties;

    /// Runtime statistics collected during execution
    fn runtime_stats(&self) -> &RuntimeStats;
}
```

### Pipeline
```rust
struct Pipeline {
    operators: Vec<Box<dyn PhysicalOperator>>,
    sink: Box<dyn Sink>,
}

trait Sink: Send {
    fn consume(&mut self, chunk: DataChunk) -> Result<()>;
    fn finalize(&mut self) -> Result<()>;
}
```

### Pipeline Functions
- `Pipeline::new(operators: Vec<Box<dyn PhysicalOperator>>, sink: Box<dyn Sink>) -> Self`
- `Pipeline::execute(&mut self) -> Result<()>` — drive source → operators → sink
- `Pipeline::execute_morsel(&mut self, morsel: DataChunk) -> Result<()>` — process one morsel through the pipeline

### PipelineExecutor
```rust
struct PipelineExecutor {
    pipelines: Vec<Pipeline>,
    thread_pool: rayon::ThreadPool,
}
```

Functions:
- `PipelineExecutor::new(pipelines: Vec<Pipeline>, parallelism: usize) -> Self`
- `PipelineExecutor::execute_all(&mut self) -> Result<Vec<DataChunk>>` — execute pipelines, merge results
- `PipelineExecutor::execute_pipeline(&mut self, pipeline_idx: usize) -> Result<()>` — single pipeline execution with morsel-driven parallelism

---

## src/execution/scheduler.rs (new)

### MorselScheduler
```rust
struct MorselScheduler {
    row_groups: Vec<RowGroupMetadata>,
    morsel_size: usize,            // default: 10240 (10K rows)
    next_morsel: AtomicUsize,      // work-stealing counter
}

struct Morsel {
    row_group_id: u64,
    offset: u64,      // start row within row group
    count: u64,        // number of rows in this morsel
}
```

Functions:
- `MorselScheduler::new(row_groups: Vec<RowGroupMetadata>, morsel_size: usize) -> Self`
- `MorselScheduler::next_morsel(&self) -> Option<Morsel>` — atomic fetch-and-add, return next morsel or None if done
- `MorselScheduler::total_morsels(&self) -> usize`
- `MorselScheduler::reset(&self)` — reset counter for re-execution

---

## src/execution/operators/ (new directory)

### src/execution/operators/mod.rs
```rust
pub mod scan;
pub mod index_scan;
pub mod filter;
pub mod project;
pub mod aggregate;
pub mod hash_join;
pub mod sort_merge_join;
pub mod nested_loop_join;
pub mod sort;
pub mod limit;
pub mod top_n;
pub mod window;
```

### src/execution/hash_table.rs (new)
```rust
struct CustomHashTable {
    entries: AlignedVec<u8>,        // flat buffer: [hash(8) | key_inline(K) | payload(P)] per slot
    capacity: usize,                // power of 2
    count: usize,
    key_size: usize,                // bytes per inline key (fixed for a given table instance)
    payload_size: usize,            // bytes per payload slot
    hash_fn: HashFunction,          // xxHash3 or CRC32c
}

enum HashFunction { XxHash3, Crc32c }
```

Functions:
- `CustomHashTable::new(key_size: usize, payload_size: usize, initial_capacity: usize) -> Self`
- `CustomHashTable::insert(&mut self, hash: u64, key: &[u8], payload: &[u8]) -> *mut u8` — open addressing with linear probing, returns pointer to payload slot for in-place update
- `CustomHashTable::probe(&self, hash: u64, key: &[u8]) -> Option<&[u8]>` — look up, return payload
- `CustomHashTable::probe_vectorized(&self, hashes: &[u64], keys: &[&[u8]]) -> Vec<Option<&[u8]>>` — SIMD-accelerated batch probe
- `CustomHashTable::resize(&mut self)` — double capacity, rehash all entries
- `CustomHashTable::iter(&self) -> HashTableIter` — iterate all occupied slots
- `CustomHashTable::memory_usage(&self) -> usize`

Key design: inline key storage avoids `Vec<Value>` allocation per key. Keys are serialized into fixed-width byte slices. Variable-length keys (strings) use a hash + prefix for the inline slot and store full key in overflow buffer for collision resolution.

---

### src/execution/operators/scan.rs
```rust
struct SeqScanOperator {
    reader: ColumnPageReader,
    row_groups: Vec<RowGroupMetadata>,
    current_rg: usize,
    columns_needed: Vec<usize>,       // column indices to read
    deletion_vectors: HashMap<u64, DeletionVector>,
    zone_map_predicate: Option<PredicateExpr>,  // for row group skipping
}
```

Functions:
- `SeqScanOperator::new(reader, row_groups, columns, predicate) -> Self`
- `init()` — preload zone maps, skip row groups that fail predicate. Check sparse index for sort-key predicates. Apply bloom filter join filter if present.
- `execute(None)` — read next morsel from current row group, advance to next when exhausted. Apply deletion vector as selection. Return DataChunk or None when all row groups done.
- `finalize()` — None
- `can_skip_row_group(rg: &RowGroupMetadata, pred: &PredicateExpr) -> bool` — zone map check
- `set_bloom_filter(&mut self, bf: BloomFilter)` — receive pushed-down bloom filter from join operator for row group pre-filtering

**Partial aggregation pushdown**: when the scan feeds directly into an aggregate with no intervening join, the scan can produce partial aggregates per row group instead of raw DataChunks. For a query like `SELECT SUM(amount) FROM events WHERE status = 'active'`, each row group emits one partial sum instead of 120K rows. The final HashAggregate just merges partial results. Enabled by the physical planner when it detects Scan → Filter → Aggregate patterns.

### src/execution/operators/filter.rs
```rust
struct FilterOperator {
    predicate: PredicateExpr,
}
```

Functions:
- `execute(input)` — evaluate predicate on each row of the chunk, produce SelectionVector of passing rows, apply to chunk. Return filtered chunk.
- `evaluate_predicate_vectorized(pred: &PredicateExpr, chunk: &DataChunk) -> SelectionVector` — evaluate on vectors, not row-by-row. For comparison ops: compare vector against constant → bitmap → SelectionVector.

### src/execution/operators/project.rs
```rust
struct ProjectOperator {
    expressions: Vec<Expression>,    // columns to output, may include computed expressions
    output_names: Vec<String>,
}

enum Expression {
    ColumnRef(usize),                // reference input column by index
    Constant(Value),
    BinaryOp { op: BinaryOp, left: Box<Expression>, right: Box<Expression> },
    UnaryOp { op: UnaryOp, operand: Box<Expression> },
    Function { name: String, args: Vec<Expression> },
    Cast { expr: Box<Expression>, target: DataType },
    Case { conditions: Vec<(Expression, Expression)>, else_expr: Option<Box<Expression>> },
}
```

Functions:
- `execute(input)` — evaluate each expression on the chunk → produce output chunk with projected/computed columns
- `evaluate_expression(expr: &Expression, chunk: &DataChunk) -> Result<Vector>` — recursive evaluation

### src/execution/operators/aggregate.rs
```rust
struct HashAggregateOperator {
    group_by: Vec<usize>,            // column indices for GROUP BY
    aggregates: Vec<AggregateExpr>,
    hash_table: CustomHashTable,     // open addressing, inline keys — maps group keys → AccumulatorStates
}

enum AggregateExpr {
    Count,
    CountDistinct(usize),            // column index
    Sum(usize),
    Avg(usize),
    Min(usize),
    Max(usize),
    ApproxCountDistinct(usize),      // uses HLL
    ApproxPercentile(usize, f64),    // uses t-digest
}

enum AccumulatorState {
    Count(u64),
    Sum(f64),
    Avg { sum: f64, count: u64 },
    Min(Value),
    Max(Value),
    Hll(HllSketch),
    TDigest(TDigest),
}
```

Functions:
- `execute(input)` — for each row: hash group-by keys → look up or create accumulator → update accumulators. Return None (accumulating).
- `finalize()` — iterate hash table → produce output chunks with group keys + aggregate results
- `update_accumulator(state: &mut AccumulatorState, value: &Value)` — per-type update
- `merge_accumulators(a: &mut AccumulatorState, b: &AccumulatorState)` — for parallel aggregation (thread-local → global merge)

**Compression-aware aggregation**: when input is a DictionaryVector or RLE-encoded:
- SUM on RLE = Σ(value × run_length), no decode needed
- COUNT on RLE = Σ(run_lengths)
- MIN/MAX on DictionaryVector = min/max of dictionary entries
- COUNT DISTINCT on DictionaryVector = dictionary.len()
- Streaming aggregation: for pre-sorted GROUP BY keys (via table sort key), aggregate in streaming fashion without hash table — O(1) memory

### src/execution/operators/hash_join.rs
```rust
struct HashJoinOperator {
    join_type: JoinType,             // Inner, Left, Right, Full, Semi, Anti
    build_key_indices: Vec<usize>,   // join key columns from build side
    probe_key_indices: Vec<usize>,   // join key columns from probe side
    hash_table: CustomHashTable,     // open addressing, inline keys, SIMD probing
    bloom_filter: Option<BloomFilter>, // pushed to probe-side scan for row group pre-filtering
    build_done: bool,
}

enum JoinType { Inner, Left, Right, Full, Cross, Semi, Anti }
```

Functions:
- `execute(input)` — Phase 1 (build_done=false): accumulate build-side chunks into hash table. Phase 2 (build_done=true): probe each chunk against hash table → emit joined chunks.
- `build(&mut self, chunk: DataChunk)` — hash join keys → insert into hash table
- `probe(&self, chunk: &DataChunk) -> DataChunk` — for each probe row, look up matching build rows, produce combined output
- `finalize()` — for Left/Full joins: emit unmatched build rows with NULLs

### src/execution/operators/sort_merge_join.rs
```rust
struct SortMergeJoinOperator {
    join_type: JoinType,
    left_key: Vec<usize>,
    right_key: Vec<usize>,
    left_buffer: Vec<DataChunk>,     // sorted left input
    right_buffer: Vec<DataChunk>,    // sorted right input
}
```

Functions:
- `execute(input)` — buffer both sides until both finalized
- `finalize()` — merge-join the two sorted streams → emit matched pairs

### src/execution/operators/nested_loop_join.rs
```rust
struct NestedLoopJoinOperator {
    join_type: JoinType,
    condition: Option<PredicateExpr>,  // theta join condition
    build_chunks: Vec<DataChunk>,
}
```

Functions:
- `execute(input)` — Phase 1: collect build side. Phase 2: for each probe chunk × each build chunk, evaluate condition → emit matches.
- `finalize()` — emit unmatched for outer joins

### src/execution/operators/sort.rs
```rust
struct SortOperator {
    sort_keys: Vec<(usize, SortOrder)>,  // (column_index, Asc/Desc)
    collected: Vec<DataChunk>,
    memory_limit: usize,
    temp_pages: Vec<PageId>,           // for external sort spill
}

enum SortOrder { Asc, Desc, AscNullsFirst, DescNullsLast }
```

Functions:
- `execute(input)` — accumulate chunks. If memory_limit exceeded → sort current batch → spill to temp pages → clear memory.
- `finalize()` — if no spill: in-memory sort → emit sorted chunks. If spilled: external merge sort across temp pages → emit.
- `compare_rows(a: &DataChunk, row_a: usize, b: &DataChunk, row_b: usize, keys: &[(usize, SortOrder)]) -> Ordering`

### src/execution/operators/limit.rs
```rust
struct LimitOperator {
    limit: u64,
    offset: u64,
    rows_seen: u64,
    rows_emitted: u64,
}
```

Functions:
- `execute(input)` — skip first `offset` rows, emit up to `limit` rows, then return None forever

### src/execution/operators/top_n.rs
```rust
struct TopNOperator {
    sort_keys: Vec<(usize, SortOrder)>,
    n: usize,
    heap: BinaryHeap<ScoredRow>,     // min-heap of top N rows
}
```

Functions:
- `execute(input)` — push each row into bounded heap (cheaper than full sort + limit)
- `finalize()` — drain heap → emit sorted DataChunk

### src/execution/operators/window.rs
```rust
struct WindowOperator {
    partition_by: Vec<usize>,
    order_by: Vec<(usize, SortOrder)>,
    functions: Vec<WindowFunction>,
    buffer: Vec<DataChunk>,
}

enum WindowFunction {
    RowNumber,
    Rank,
    DenseRank,
    Lag { column: usize, offset: usize, default: Option<Value> },
    Lead { column: usize, offset: usize, default: Option<Value> },
    Sum { column: usize },
    Avg { column: usize },
    Min { column: usize },
    Max { column: usize },
    FirstValue { column: usize },
    LastValue { column: usize },
    NthValue { column: usize, n: usize },
}
```

Functions:
- `execute(input)` — collect all input
- `finalize()` — partition by keys → sort within partitions → compute window functions → append result columns → emit

---

## src/query/ast.rs (major expansion)

### New AST Nodes

```rust
/// Top-level statement
enum Statement {
    Select(SelectStmt),
    Insert(InsertStmt),
    Update(UpdateStmt),
    Delete(DeleteStmt),
    CreateTable(CreateTableStmt),
    DropTable(DropTableStmt),
    AlterTable(AlterTableStmt),
    Set(SetStmt),           // SET aqp_mode = 'fast'
    Begin,
    Commit,
    Rollback,
    Explain(Box<Statement>),
}

struct SelectStmt {
    with: Option<Vec<CteClause>>,     // WITH ... AS
    columns: Vec<SelectExpr>,
    from: Vec<TableRef>,
    joins: Vec<JoinClause>,
    filter: Option<PredicateExpr>,     // WHERE
    group_by: Vec<Expression>,
    having: Option<PredicateExpr>,
    order_by: Vec<OrderByExpr>,
    limit: Option<u64>,
    offset: Option<u64>,
    set_op: Option<(SetOp, Box<SelectStmt>)>,  // UNION/INTERSECT/EXCEPT
    accuracy: Option<f64>,             // WITHIN clause for AQP
}

struct CteClause {
    name: String,
    columns: Option<Vec<String>>,
    query: Box<SelectStmt>,
}

enum SelectExpr {
    Star,                              // *
    Expression(Expression, Option<String>),  // expr AS alias
}

enum TableRef {
    Table { name: String, alias: Option<String> },
    Subquery { query: Box<SelectStmt>, alias: String },
    Cte(String),
}

struct JoinClause {
    join_type: JoinType,
    table: TableRef,
    condition: JoinCondition,
}

enum JoinCondition {
    On(PredicateExpr),
    Using(Vec<String>),
    Natural,
}

struct InsertStmt {
    table: String,
    columns: Option<Vec<String>>,
    source: InsertSource,
}

enum InsertSource {
    Values(Vec<Vec<Expression>>),      // VALUES (...), (...)
    Select(Box<SelectStmt>),           // INSERT INTO ... SELECT
}

struct UpdateStmt {
    table: String,
    assignments: Vec<(String, Expression)>,  // SET col = expr
    filter: Option<PredicateExpr>,
}

struct DeleteStmt {
    table: String,
    filter: Option<PredicateExpr>,
}

struct CreateTableStmt {
    name: String,
    columns: Vec<ColumnDef>,
    if_not_exists: bool,
    order_by: Option<Vec<String>>,  // CREATE TABLE ... ORDER BY (col1, col2) — ClickHouse-style sort key
}

struct DropTableStmt {
    name: String,
    if_exists: bool,
}

struct AlterTableStmt {
    table: String,
    action: AlterAction,
}

enum AlterAction {
    AddColumn(ColumnDef),
    DropColumn(String),
    RenameColumn { old: String, new: String },
}

struct OrderByExpr {
    expression: Expression,
    order: SortOrder,
    nulls: NullsOrder,      // First | Last
}

enum SetOp { Union, UnionAll, Intersect, Except }
```

### Existing PredicateExpr — keep and extend
Add: `In(Box<Expression>, Vec<Expression>)`, `Exists(Box<SelectStmt>)`, `Between(Box<Expression>, Box<Expression>, Box<Expression>)`, `Like(Box<Expression>, String)`, `IsNull(Box<Expression>)`, `IsNotNull(Box<Expression>)`

---

## src/query/parser.rs (major expansion)

### Current: parses SELECT with COUNT/SUM/AVG, WHERE, GROUP BY, LIMIT, OFFSET
### New: full SQL subset

### Parser Structure
```rust
struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

enum Token {
    // Keywords
    Select, From, Where, GroupBy, Having, OrderBy, Limit, Offset,
    Insert, Into, Values, Update, Set, Delete,
    Create, Drop, Alter, Table, Column, Add,
    Join, Inner, Left, Right, Full, Outer, Cross, On, Using, Natural,
    And, Or, Not, In, Exists, Between, Like, Is, Null,
    As, Case, When, Then, Else, End, Cast,
    With, Union, Intersect, Except, All,
    Asc, Desc, Nulls, First, Last,
    Begin, Commit, Rollback, Explain,
    Within, Confidence,   // AQP extensions
    True, False,
    // Literals
    Integer(i64), Float(f64), StringLit(String),
    // Identifiers
    Ident(String),
    // Operators
    Plus, Minus, Star, Slash, Percent,
    Eq, Neq, Lt, Gt, Le, Ge,
    LParen, RParen, Comma, Semicolon, Dot,
    // Functions
    Count, Sum, Avg, Min, Max,
    ApproxCountDistinct, ApproxPercentile, ApproxSum,
    RowNumber, Rank, DenseRank, Lag, Lead,
    Over, Partition, By, Rows, Range, Unbounded, Preceding, Following, Current, Row,
}
```

### Parser Functions
- `Parser::new(input: &str) -> Self`
- `Parser::parse(&mut self) -> Result<Statement>` — entry point
- `Parser::tokenize(input: &str) -> Result<Vec<Token>>` — lexer
- `parse_select(&mut self) -> Result<SelectStmt>`
- `parse_with_clause(&mut self) -> Result<Vec<CteClause>>`
- `parse_select_columns(&mut self) -> Result<Vec<SelectExpr>>`
- `parse_from_clause(&mut self) -> Result<Vec<TableRef>>`
- `parse_join_clause(&mut self) -> Result<Vec<JoinClause>>`
- `parse_where_clause(&mut self) -> Result<Option<PredicateExpr>>`
- `parse_group_by(&mut self) -> Result<Vec<Expression>>`
- `parse_having(&mut self) -> Result<Option<PredicateExpr>>`
- `parse_order_by(&mut self) -> Result<Vec<OrderByExpr>>`
- `parse_limit_offset(&mut self) -> Result<(Option<u64>, Option<u64>)>`
- `parse_set_operation(&mut self) -> Result<Option<(SetOp, Box<SelectStmt>)>>`
- `parse_expression(&mut self) -> Result<Expression>` — arithmetic, function calls, CASE
- `parse_predicate(&mut self) -> Result<PredicateExpr>` — boolean expressions (existing, expand)
- `parse_insert(&mut self) -> Result<InsertStmt>`
- `parse_update(&mut self) -> Result<UpdateStmt>`
- `parse_delete(&mut self) -> Result<DeleteStmt>`
- `parse_create_table(&mut self) -> Result<CreateTableStmt>`
- `parse_drop_table(&mut self) -> Result<DropTableStmt>`
- `parse_alter_table(&mut self) -> Result<AlterTableStmt>`
- `parse_data_type(&mut self) -> Result<DataType>` — INT, BIGINT, FLOAT, VARCHAR(n), etc.
- `parse_window_spec(&mut self) -> Result<WindowSpec>` — OVER (PARTITION BY ... ORDER BY ... ROWS/RANGE ...)

Reuse: existing recursive-descent structure, predicate parsing with precedence (OR > AND > NOT > comparison). Extend with new operators and statement types.

---

## src/query/binder.rs (new)

### Binder
```rust
struct Binder {
    catalog: CatalogSnapshot,
    scope_stack: Vec<BindingScope>,
}

struct BindingScope {
    tables: HashMap<String, TableMeta>,        // alias → table
    columns: HashMap<String, (usize, DataType)>, // name → (index, type)
    ctes: HashMap<String, BoundSelect>,
}
```

Functions:
- `Binder::new(catalog: CatalogSnapshot) -> Self`
- `Binder::bind_statement(&mut self, stmt: Statement) -> Result<BoundStatement>`
- `Binder::bind_select(&mut self, select: SelectStmt) -> Result<BoundSelect>` — resolve table names → catalog lookup, resolve column names → column indices, type-check expressions, resolve CTEs
- `Binder::bind_insert(&mut self, insert: InsertStmt) -> Result<BoundInsert>` — resolve table, validate column types match values
- `Binder::bind_update(&mut self, update: UpdateStmt) -> Result<BoundUpdate>`
- `Binder::bind_delete(&mut self, delete: DeleteStmt) -> Result<BoundDelete>`
- `Binder::resolve_column(&self, name: &str) -> Result<(String, usize, DataType)>` — search scope stack for column, return (table, index, type)
- `Binder::resolve_table(&self, name: &str) -> Result<&TableMeta>`
- `Binder::type_check_expression(&self, expr: &Expression) -> Result<DataType>` — infer return type
- `Binder::push_scope(&mut self, scope: BindingScope)`
- `Binder::pop_scope(&mut self)`

---

## src/query/optimizer.rs (new)

### LogicalPlan Nodes (relational algebra IR, Calcite-inspired)
```rust
enum LogicalPlan {
    Scan { table: String, columns: Vec<usize>, filter: Option<PredicateExpr> },
    Filter { input: Box<LogicalPlan>, predicate: PredicateExpr },
    Project { input: Box<LogicalPlan>, expressions: Vec<Expression> },
    Aggregate { input: Box<LogicalPlan>, group_by: Vec<usize>, aggregates: Vec<AggregateExpr> },
    Join { left: Box<LogicalPlan>, right: Box<LogicalPlan>, join_type: JoinType, condition: PredicateExpr },
    Sort { input: Box<LogicalPlan>, order_by: Vec<OrderByExpr> },
    Limit { input: Box<LogicalPlan>, limit: u64, offset: u64 },
    Union { left: Box<LogicalPlan>, right: Box<LogicalPlan>, all: bool },
    Window { input: Box<LogicalPlan>, functions: Vec<WindowFunction>, partition_by: Vec<usize>, order_by: Vec<OrderByExpr> },
    Subquery { plan: Box<LogicalPlan>, alias: String },
    Empty,  // for queries that return no rows
}
```

### Optimizer
```rust
struct Optimizer {
    rules: Vec<Box<dyn OptimizationRule>>,
    stats: CatalogSnapshot,
}

trait OptimizationRule {
    fn name(&self) -> &str;
    fn apply(&self, plan: LogicalPlan) -> Result<LogicalPlan>;
    fn applicable(&self, plan: &LogicalPlan) -> bool;
}
```

### Concrete Rules
```rust
struct PredicatePushdown;     // push filters below joins & projections
struct ProjectionPushdown;    // only read needed columns
struct ConstantFolding;       // evaluate constant expressions at plan time
struct FilterSimplification;  // merge AND/OR, eliminate tautologies, contradictions
struct JoinReorder;           // reorder joins by estimated cardinality (smallest first)
struct LimitPushdown;         // push LIMIT into scans when possible
struct AqpInjection;          // replace exact aggregates with APPROX when WITHIN clause present
struct SubqueryFlattening;    // convert correlated subqueries to joins where possible
```

Functions:
- `Optimizer::new(stats: CatalogSnapshot) -> Self`
- `Optimizer::optimize(&self, plan: LogicalPlan) -> Result<LogicalPlan>` — apply each rule in order until no rule changes the plan (fixpoint)
- `PredicatePushdown::apply(plan)` — walk tree, if Filter above Join, split predicate into parts that reference only left/only right/both, push single-table predicates below join
- `ProjectionPushdown::apply(plan)` — walk tree, for each Scan node, intersect with columns actually needed by ancestors
- `ConstantFolding::apply(plan)` — evaluate expressions with all-constant inputs at plan time
- `JoinReorder::apply(plan)` — for multi-way joins, reorder by ascending estimated cardinality using catalog row counts

---

## src/query/planner.rs (major refactor)

### PhysicalPlanner
```rust
struct PhysicalPlanner {
    catalog: CatalogSnapshot,
    buffer_mgr: Arc<Mutex<BufferManager>>,
    config: TbaConfig,
}
```

Functions:
- `PhysicalPlanner::plan(&self, logical: LogicalPlan) -> Result<Vec<Pipeline>>` — convert logical plan to physical pipelines, propagate physical properties, inject AQE hooks
- `PhysicalPlanner::plan_scan(&self, table: &str, columns: &[usize], filter: Option<&PredicateExpr>) -> Result<Box<dyn PhysicalOperator>>` — create SeqScanOperator with zone map predicate + sparse index lookup if table has sort key. Enable late materialization: scan filter columns first, remaining columns via SelectionVector
- `PhysicalPlanner::plan_join(&self, join_type: JoinType, condition: &PredicateExpr, left_card: u64, right_card: u64, left_props: &PhysicalProperties, right_props: &PhysicalProperties) -> Result<Box<dyn PhysicalOperator>>` — choose hash join (small build side), sort-merge (both inputs pre-sorted on join key — check physical properties), or nested loop (theta join / tiny inputs). Build bloom filter for probe-side pushdown
- `PhysicalPlanner::plan_aggregate(&self, group_by: &[usize], aggregates: &[AggregateExpr], input_props: &PhysicalProperties) -> Result<Box<dyn PhysicalOperator>>` — if input pre-sorted on GROUP BY keys → streaming aggregation (O(1) memory). Otherwise → HashAggregateOperator. Detect partial aggregation pushdown opportunity (Scan→Filter→Aggregate pattern)
- `PhysicalPlanner::plan_sort(&self, order_by: &[OrderByExpr], input_card: u64, input_props: &PhysicalProperties) -> Result<Box<dyn PhysicalOperator>>` — if input already sorted in required order (check physical properties) → skip sort entirely. Else: in-memory or external sort based on cardinality
- `PhysicalPlanner::check_result_cache(&self, query_hash: u64) -> Option<QueryResult>` — check result cache before planning
- `PhysicalPlanner::can_answer_from_metadata(&self, plan: &LogicalPlan) -> Option<QueryResult>` — detect COUNT(*)/MIN/MAX answerable from zone maps alone
- `PhysicalPlanner::estimate_cardinality(&self, plan: &LogicalPlan) -> u64` — use catalog stats
- `PhysicalPlanner::build_pipelines(&self, root: Box<dyn PhysicalOperator>) -> Vec<Pipeline>` — split at pipeline breakers (joins, sorts) into separate pipelines, attach AdaptiveController

---

## src/transaction/mod.rs (new)

```rust
pub mod manager;
pub mod snapshot;
```

### src/transaction/manager.rs
```rust
struct TransactionManager {
    next_txn_id: AtomicU64,
    active_txns: RwLock<HashMap<u64, TransactionState>>,
    catalog: Arc<Mutex<Catalog>>,
    wal: Arc<Mutex<WalWriter>>,
    buffer_mgr: Arc<Mutex<BufferManager>>,
}

struct TransactionState {
    txn_id: u64,
    start_time: u64,
    snapshot: CatalogSnapshot,
    new_row_groups: Vec<u64>,         // row groups created by this txn
    deleted_in_row_groups: Vec<u64>,  // row groups with deletion vector changes
    new_pages: Vec<PageId>,           // pages allocated by this txn
    status: TxnStatus,
}

enum TxnStatus { Active, Committed, Aborted }
```

Functions:
- `TransactionManager::new(catalog, wal, buffer_mgr) -> Self`
- `TransactionManager::begin(&self) -> Result<u64>` — assign txn_id, take catalog snapshot, write TxnBegin to WAL
- `TransactionManager::commit(&self, txn_id: u64) -> Result<()>` — write TxnCommit to WAL, make new row groups visible in catalog, release snapshot
- `TransactionManager::rollback(&self, txn_id: u64) -> Result<()>` — write TxnAbort to WAL, free new pages, undo deletion vector changes
- `TransactionManager::get_snapshot(&self, txn_id: u64) -> Result<&CatalogSnapshot>`
- `TransactionManager::is_active(&self, txn_id: u64) -> bool`
- `TransactionManager::insert_rows(&self, txn_id: u64, table: &str, rows: Vec<Vec<Value>>) -> Result<()>` — buffer in memtable, flush to row group if full
- `TransactionManager::delete_rows(&self, txn_id: u64, table: &str, row_group_id: u64, offsets: &[u64]) -> Result<()>` — mark in deletion vector
- `TransactionManager::update_rows(&self, txn_id: u64, table: &str, filter: &PredicateExpr, assignments: &[(usize, Expression)]) -> Result<()>` — scan for matching rows, mark deleted, insert updated rows into memtable

---

## src/concurrency/mod.rs (new)

```rust
pub mod lock;
pub mod mvcc;
```

### src/concurrency/lock.rs
```rust
struct FileLock {
    path: PathBuf,
    lock_file: File,       // .tba-lock file
}

struct RowGroupLock {
    locks: RwLock<HashMap<u64, RwLock<()>>>,  // row_group_id → lock
}
```

Functions:
- `FileLock::acquire_exclusive(path: &Path) -> Result<Self>` — create lock file, fail if exists
- `FileLock::acquire_shared(path: &Path) -> Result<Self>` — shared reader lock
- `FileLock::release(self)`
- `RowGroupLock::read_lock(&self, rg_id: u64) -> RwLockReadGuard`
- `RowGroupLock::write_lock(&self, rg_id: u64) -> RwLockWriteGuard`

---

## src/aqp/ (enhancements)

### src/aqp/cms.rs (new — Count-Min Sketch)
```rust
struct CountMinSketch {
    width: usize,
    depth: usize,
    table: Vec<Vec<u64>>,     // depth × width
    hash_seeds: Vec<u64>,
    total_count: u64,
}
```

Functions:
- `CountMinSketch::new(width: usize, depth: usize) -> Self`
- `CountMinSketch::add(&mut self, item: &Value, count: u64)` — hash to each row, add count
- `CountMinSketch::estimate(&self, item: &Value) -> u64` — min across all rows
- `CountMinSketch::merge(&mut self, other: &CountMinSketch)` — element-wise add
- `CountMinSketch::write(writer: &mut impl Write) -> Result<()>`
- `CountMinSketch::read(reader: &mut impl Read) -> Result<Self>`

### src/aqp/progressive.rs (new)
```rust
struct ProgressiveResult {
    current_estimate: f64,
    confidence_interval: (f64, f64),
    rows_processed: u64,
    rows_total: u64,
    is_final: bool,
}

struct ProgressiveExecutor {
    accuracy_target: f64,
    callback: Box<dyn Fn(ProgressiveResult)>,
}
```

Functions:
- `ProgressiveExecutor::new(accuracy_target: f64, callback: impl Fn(ProgressiveResult) + 'static) -> Self`
- `ProgressiveExecutor::execute(&self, plan: LogicalPlan) -> Result<QueryResult>` — execute row group by row group, emit progressive results via callback after each, stop early if confidence interval meets accuracy target

### src/aqp/accuracy.rs (modify)
Add:
- `AccuracyCalculator::confidence_interval(estimate: f64, sample_size: u64, total_size: u64) -> (f64, f64)` — Wald interval for proportions, CLT for means
- `AccuracyCalculator::stratified_rate(group_sizes: &[u64], target_accuracy: f64) -> Vec<f64>` — per-stratum sample rates (Neyman allocation)
- `AccuracyCalculator::meets_target(interval: (f64, f64), target: f64) -> bool` — check if interval width is within target

---

## src/ffi/mod.rs (new)

### C ABI Exports
```rust
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_double};

#[repr(C)]
pub struct TbaDb { /* opaque */ }

#[repr(C)]
pub struct TbaStmt { /* opaque */ }

#[repr(C)]
pub struct TbaResult { /* opaque */ }

#[repr(C)]
pub struct TbaConfig { /* C-visible config subset */ }

#[no_mangle]
pub extern "C" fn tba_open(path: *const c_char, config: *const TbaConfig) -> *mut TbaDb
// Opens or creates database. Returns null on error.

#[no_mangle]
pub extern "C" fn tba_close(db: *mut TbaDb)
// Flushes, checkpoints, releases all resources.

#[no_mangle]
pub extern "C" fn tba_prepare(db: *mut TbaDb, sql: *const c_char) -> *mut TbaStmt
// Parse + bind + optimize. Returns null on error.

#[no_mangle]
pub extern "C" fn tba_execute(stmt: *mut TbaStmt) -> *mut TbaResult
// Execute prepared statement. Returns result set.

#[no_mangle]
pub extern "C" fn tba_step(result: *mut TbaResult) -> c_int
// Advance to next row. Returns TBA_ROW (100) or TBA_DONE (101).

#[no_mangle]
pub extern "C" fn tba_column_count(result: *mut TbaResult) -> c_int

#[no_mangle]
pub extern "C" fn tba_column_name(result: *mut TbaResult, col: c_int) -> *const c_char

#[no_mangle]
pub extern "C" fn tba_column_type(result: *mut TbaResult, col: c_int) -> c_int

#[no_mangle]
pub extern "C" fn tba_column_int64(result: *mut TbaResult, col: c_int) -> i64

#[no_mangle]
pub extern "C" fn tba_column_double(result: *mut TbaResult, col: c_int) -> c_double

#[no_mangle]
pub extern "C" fn tba_column_text(result: *mut TbaResult, col: c_int) -> *const c_char

#[no_mangle]
pub extern "C" fn tba_column_is_null(result: *mut TbaResult, col: c_int) -> c_int

#[no_mangle]
pub extern "C" fn tba_begin(db: *mut TbaDb) -> c_int
// Returns 0 on success, error code otherwise.

#[no_mangle]
pub extern "C" fn tba_commit(db: *mut TbaDb) -> c_int

#[no_mangle]
pub extern "C" fn tba_rollback(db: *mut TbaDb) -> c_int

#[no_mangle]
pub extern "C" fn tba_exec(db: *mut TbaDb, sql: *const c_char) -> c_int
// Convenience: prepare + execute + finalize in one call. For DDL/DML without results.

#[no_mangle]
pub extern "C" fn tba_errmsg(db: *mut TbaDb) -> *const c_char
// Returns last error message.

#[no_mangle]
pub extern "C" fn tba_errcode(db: *mut TbaDb) -> c_int
// Returns last error code.

#[no_mangle]
pub extern "C" fn tba_finalize(stmt: *mut TbaStmt)
// Free prepared statement.

#[no_mangle]
pub extern "C" fn tba_result_free(result: *mut TbaResult)
// Free result set.
```

---

## src/main.rs (rewrite)

### New: thin CLI wrapper around the Rust API
```rust
fn main() {
    // Parse CLI args: tba <command> [args]
    // Commands:
    //   tba open <path>           — open DB, start REPL
    //   tba query <path> <sql>    — one-shot query
    //   tba import <path> <csv>   — bulk import CSV
    //   tba info <path>           — print DB stats
    //   tba compact <path>        — run compaction
    //   tba verify <path>         — verify file integrity
//   tba backup <src> <dst>    — online backup (consistent snapshot copy)
//   tba serve <path> --port   — Arrow Flight SQL server mode
}
```

Functions:
- `run_repl(db: &TbaDb)` — interactive SQL REPL with rustyline + tab completion for table/column names
- `run_query(db: &TbaDb, sql: &str) -> Result<()>` — execute + print results
- `import_csv(db: &TbaDb, csv_path: &str) -> Result<()>` — bulk INSERT from CSV
- `print_info(db: &TbaDb)` — table count, row counts, file size, compression ratio
- `format_result(result: &QueryResult, format: OutputFormat) -> String` — table, JSON, or CSV output

**REPL dot-commands** (SQLite-inspired):
- `.tables` — list all tables
- `.schema [table]` — show CREATE TABLE statement
- `.timer on|off` — show query execution time
- `.mode table|json|csv` — output format
- `.import <file> <table>` — bulk load CSV/Parquet into table
- `.export <query> <file>` — export query results to CSV/Parquet
- `.stats` — show database statistics (file size, row groups, cache hit rate)
- `.explain <query>` — show physical plan without executing

**Progress indicator**: for queries scanning >1 second, display live progress bar showing `[████░░░░░░] 42% | 5/12 row groups | ~3s remaining` using RuntimeStats from the execution engine

---

## include/tba.h (new)

```c
#ifndef TBA_H
#define TBA_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct TbaDb TbaDb;
typedef struct TbaStmt TbaStmt;
typedef struct TbaResult TbaResult;

/* Return codes */
#define TBA_OK       0
#define TBA_ERROR    1
#define TBA_ROW      100
#define TBA_DONE     101

/* Type codes */
#define TBA_TYPE_NULL    0
#define TBA_TYPE_INT64   1
#define TBA_TYPE_DOUBLE  2
#define TBA_TYPE_TEXT    3
#define TBA_TYPE_BLOB   4
#define TBA_TYPE_BOOL   5

/* Lifecycle */
TbaDb*     tba_open(const char* path, const char* config_json);
void          tba_close(TbaDb* db);

/* Query */
TbaStmt*   tba_prepare(TbaDb* db, const char* sql);
TbaResult* tba_execute(TbaStmt* stmt);
int           tba_exec(TbaDb* db, const char* sql);
int           tba_step(TbaResult* result);

/* Column access */
int           tba_column_count(TbaResult* result);
const char*   tba_column_name(TbaResult* result, int col);
int           tba_column_type(TbaResult* result, int col);
int64_t       tba_column_int64(TbaResult* result, int col);
double        tba_column_double(TbaResult* result, int col);
const char*   tba_column_text(TbaResult* result, int col);
int           tba_column_is_null(TbaResult* result, int col);

/* Transactions */
int           tba_begin(TbaDb* db);
int           tba_commit(TbaDb* db);
int           tba_rollback(TbaDb* db);

/* Error */
const char*   tba_errmsg(TbaDb* db);
int           tba_errcode(TbaDb* db);

/* Cleanup */
void          tba_finalize(TbaStmt* stmt);
void          tba_result_free(TbaResult* result);

#ifdef __cplusplus
}
#endif

#endif /* TBA_H */
```

---

## Cargo.toml Changes

### New Dependencies
```toml
[dependencies]
# Keep existing
rayon = "1"
bincode = "1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
toml = "0.8"
thiserror = "1"
crc32fast = "1"
rand = "0.8"
rand_chacha = "0.3"
rustyline = "14"
bytemuck = { version = "1", features = ["derive"] }
bloomfilter = "1"
csv = "1"

# New
lz4_flex = "0.11"          # LZ4 compression (pure Rust)
zstd = "0.13"              # ZSTD compression
roaring = "0.10"           # Roaring Bitmaps (Druid-inspired upgrade)
parking_lot = "0.12"       # faster RwLock/Mutex
crossbeam = "0.8"          # lock-free data structures
clap = { version = "4", features = ["derive"] }  # CLI argument parsing
xxhash-rust = { version = "0.8", features = ["xxh3"] }  # vectorized hashing for joins/aggregation
parquet = "53"             # Parquet read/write for COPY FROM/TO PARQUET
arrow = "53"               # Arrow interop (same version as parquet crate)
indicatif = "0.17"         # progress bars for long queries in REPL
serde_json = "1"           # JSON type support (already listed above, ensure kept)
regex = "1"                # regex functions
arrow-flight = "53"        # Arrow Flight SQL server (Phase 8+)
tonic = "0.12"             # gRPC for Flight SQL
libloading = "0.8"         # dynamic library loading for extensions

# Remove
# pyo3 — replaced by C ABI
# memmap2 — using pread/pwrite, not mmap

[lib]
name = "tba"
crate-type = ["lib", "cdylib", "staticlib"]
```

---

## Full Data Flow Traces

### INSERT INTO events (user_id, status, amount) VALUES (1, 'active', 99.5)

```
1. Parser::parse("INSERT INTO events ...")
   → InsertStmt { table: "events", values: [[Int(1), Varchar("active"), Float(99.5)]] }

2. Binder::bind_insert(stmt)
   → catalog.get_table("events") → TableMeta { columns: [user_id:Int64, status:Varchar, amount:Float64] }
   → SchemaValidator::validate_insert(table, values) → Ok (types match)
   → BoundInsert { table_id: 1, values: [[Int64(1), Varchar("active"), Float64(99.5)]] }

3. TransactionManager::insert_rows(txn_id, "events", rows)
   → WalWriter::append(WalRecord { op: Insert, payload: serialized_rows })
   → Memtable::insert(row, txn_id)
   → if Memtable::should_flush():
       → rows = Memtable::drain()
       → ColumnPageWriter::write_row_group(rows, schema)
         → select_encoding per column:
           user_id: Delta (monotonic ints)
           status:  Dictionary (low cardinality strings)
           amount:  Uncompressed (random floats)
         → compress each encoded column with LZ4
         → BufferManager::new_page(ColumnData) × N pages
         → build_indexes:
           → BloomFilterWrapper for user_id
           → HllSketch for each column
           → TDigest for amount
           → build_equality_bitmaps for status
         → write stats page (zone maps)
         → return RowGroupMetadata
       → Catalog::add_row_group("events", rg_meta)
```

### SELECT SUM(amount) FROM events WHERE status = 'active'

```
1. Parser::parse("SELECT SUM(amount) ...")
   → SelectStmt { columns: [Sum("amount")], from: "events", filter: Eq("status", "active") }

2. Binder::bind_select(stmt)
   → resolve "events" → TableMeta
   → resolve "amount" → column index 2, Float64
   → resolve "status" → column index 1, Varchar
   → BoundSelect

3. Logical plan:
   Aggregate(Sum(col=2),
     Filter(Eq(col=1, "active"),
       Scan("events", cols=[1,2])))

4. Optimizer::optimize(plan):
   → PredicatePushdown: push Filter into Scan
   → ProjectionPushdown: Scan only needs cols [1,2]
   → Result: Aggregate(Sum(col=2), Scan("events", cols=[1,2], filter=Eq(col=1,"active")))

5. PhysicalPlanner::plan(logical):
   → SeqScanOperator:
     → for each row group: check zone map for status column
       → if min_value="active" and max_value="active" → must scan
       → if "active" not in [min, max] range → SKIP entire row group
     → for row groups with bitmap index on status:
       → read bitmap for value "active" → SelectionVector of matching rows
       → read only column 2 (amount) at those positions
   → FilterOperator (if no bitmap available):
     → evaluate_predicate_vectorized on status column → SelectionVector
   → HashAggregateOperator:
     → no GROUP BY → single accumulator
     → Sum: accumulate f64 values from amount column

6. PipelineExecutor::execute_all()
   → MorselScheduler splits row groups into morsels
   → worker threads process: Scan → Filter → Aggregate (thread-local)
   → merge thread-local accumulators → final Sum

7. Result: QueryResult { value: Scalar(sum), confidence: Exact }
```

### UPDATE events SET amount = amount * 1.1 WHERE user_id = 42

```
1. Parser::parse("UPDATE events ...")
   → UpdateStmt { table: "events", assignments: [("amount", BinaryOp(Mul, Col("amount"), Const(1.1)))], filter: Eq("user_id", 42) }

2. Binder resolves columns, type-checks expression

3. Execution (memtable-style: delete-old + insert-new):
   → Scan with filter user_id = 42:
     → Bloom filter check per row group → skip row groups where user_id 42 definitely absent
     → Zone map check → skip row groups where min_user_id > 42 or max_user_id < 42
     → For matching row groups: find row offset(s) where user_id = 42
   → For each matching (row_group_id, row_offset):
     → Read full row: (user_id=42, status="active", amount=99.5)
     → Mark old row as deleted: DeletionVector::mark_deleted(row_offset)
     → Compute new row: (user_id=42, status="active", amount=109.45)
     → Memtable::insert(new_row, txn_id)  // same path as INSERT
     → WalWriter::append(WalRecord { op: Update, ... })
   → If memtable full → flush to new row group (same as INSERT flush)
```

### Crash Recovery Flow

```
1. tba_open("data.tba"):
   → FileHeader::read() → validate magic, version
   → WalRecovery::needs_recovery("data.tba", "data.tba-wal")?
   → If yes:
     a. WalReader::collect_active_txns() → find uncommitted txns
     b. WalRecovery::replay(wal_path, buffer_mgr)
        → for each committed record: apply to buffer manager pages
     c. WalRecovery::undo_uncommitted(active_txns)
        → for each aborted txn: undo changes using prev_lsn chain
     d. BufferManager::flush_all() → write recovered state to .tba
     e. WalWriter::truncate(last_replayed_lsn)
   → Catalog::load(buffer_mgr, header.catalog_root_page)
   → Ready for queries
```

---
---

# Deferred / Future Ideas (extract to `future-ideas.md` post plan mode)

Items explicitly deferred from the initial implementation phases:

| Item | Description | Rationale |
|------|-------------|-----------|
| DoubleDelta encoding | Store double-differences for near-constant-increment sequences (timestamps, sensor data) | Useful for time-series OLAP but not critical for core. Add when time-series workloads are targeted |
| Gorilla/XOR encoding | XOR-based float encoding for time-series (used by ClickHouse, Prometheus) | Niche: only benefits float columns with temporal correlation |
| Decimal(p,s) full precision | Full arbitrary-precision Decimal with configurable (precision, scale) | Complex i128 arithmetic. Use simplified Decimal128 (38 digits, fixed scale) initially. Upgrade later |
| FSST complexity | Full FSST (Fast Static Symbol Table) string encoding | Complex training algorithm. Defer until string-heavy workloads justify the effort |
| Multi-writer (Layer 3) details | Row-group level locking, optimistic concurrency, multi-writer WAL | Kept as Phase 8 in plan but extremely hard. DuckDB/SQLite don't do this. Aspirational |
| ART Index | Adaptive Radix Tree for point lookups (DuckDB uses this) | Could accelerate point queries but not critical for OLAP scan workloads |
| JIT/Compilepartitionedd execution | Whole-stage code generation (Spark Tungsten style) | Start vectorized, add JIT later if benchmarks show interpreter overhead |
| Rollup at ingestion | Pre-aggregate at write time for known query patterns (Druid style) | Powerful optimization but requires query pattern knowledge upfront |
| Materialized views | User-defined pre-computed views that auto-update on base table changes | Complex to implement correctly with transactions. Defer until demand is clear |