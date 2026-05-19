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

# PART 2: Complete File Architecture — Text-Only Specification

Every file TiBeAtDB needs, organized by folder structure. For each file: purpose, structs/enums with field descriptions, and every function with its inputs, processing logic, and outputs. No code — text descriptions only.

---

## Complete Directory Tree

```
tba/
├── Cargo.toml                          # Project manifest (modify)
├── include/
│   └── tba.h                           # C API header (new)
├── bindings/
│   ├── python/                         # Python ctypes wrapper (new)
│   └── nodejs/                         # Node.js N-API addon (new)
├── src/
│   ├── lib.rs                          # Crate root, module re-exports (modify)
│   ├── main.rs                         # CLI entry point + REPL (rewrite)
│   ├── types.rs                        # Core data types + value representation (major expansion)
│   ├── errors.rs                       # Error types for all subsystems (expand)
│   ├── config.rs                       # Database configuration (expand)
│   ├── storage/
│   │   ├── mod.rs                      # Storage module root (restructure)
│   │   ├── format.rs                   # File header, footer, magic bytes (new)
│   │   ├── page.rs                     # Page allocator + page I/O (new)
│   │   ├── buffer.rs                   # Buffer manager + page cache (new)
│   │   ├── wal.rs                      # Write-ahead log (new)
│   │   ├── memtable.rs                 # In-memory write buffer (refactor)
│   │   ├── deletion_vector.rs          # Per-row-group delete bitmaps (new)
│   │   ├── bitmap.rs                   # Bit-level operations (keep)
│   │   ├── hll.rs                      # HyperLogLog sketches (keep)
│   │   ├── bloom/
│   │   │   └── filter.rs              # Bloom filter (keep, embed in pages)
│   │   ├── columnar/
│   │   │   ├── mod.rs                 # Columnar module root
│   │   │   ├── writer.rs             # Column-to-page writer (refactor)
│   │   │   ├── reader.rs             # Page-to-column reader (refactor)
│   │   │   └── encoding/
│   │   │       ├── mod.rs            # Encoding types + auto-selector (expand)
│   │   │       ├── rle.rs            # Run-length encoding (keep)
│   │   │       ├── delta.rs          # Delta encoding (keep)
│   │   │       ├── dictionary.rs     # Dictionary encoding (new)
│   │   │       ├── bitpack.rs        # Bit-packing with frame-of-reference (new)
│   │   │       └── fsst.rs           # Fast Static Symbol Table for strings (new)
│   │   └── compaction/
│   │       └── merger.rs             # In-file row-group compaction (adapt)
│   ├── catalog/
│   │   ├── mod.rs                      # Table catalog B+tree (new)
│   │   └── schema.rs                   # Schema validation + evolution (new)
│   ├── query/
│   │   ├── mod.rs                      # Query module root
│   │   ├── ast.rs                      # Abstract syntax tree nodes (major expansion)
│   │   ├── parser.rs                   # Recursive-descent SQL parser (major expansion)
│   │   ├── binder.rs                   # Name resolution + type checking (new)
│   │   ├── optimizer.rs                # Logical optimization rules (new)
│   │   └── planner.rs                  # Physical plan generation (major refactor)
│   ├── execution/
│   │   ├── mod.rs                      # Execution engine root (new)
│   │   ├── vector.rs                   # Arrow-compatible vectors + DataChunk (new)
│   │   ├── pipeline.rs                 # Push-based pipeline executor (new)
│   │   ├── scheduler.rs               # Morsel-driven work scheduler (new)
│   │   ├── hash_table.rs              # Custom open-addressing hash table (new)
│   │   ├── adaptive.rs                # Adaptive Query Execution controller (new)
│   │   ├── result_cache.rs            # Query result cache (new)
│   │   └── operators/
│   │       ├── mod.rs                 # Operator module root (new)
│   │       ├── scan.rs                # Sequential scan operator (new)
│   │       ├── index_scan.rs          # B+tree index scan operator (new)
│   │       ├── filter.rs              # Predicate filter operator (new)
│   │       ├── project.rs             # Column projection + expression eval (new)
│   │       ├── aggregate.rs           # Hash/streaming aggregate (new)
│   │       ├── hash_join.rs           # Hash join operator (new)
│   │       ├── sort_merge_join.rs     # Sort-merge join operator (new)
│   │       ├── nested_loop_join.rs    # Nested-loop / cross join (new)
│   │       ├── sort.rs                # In-memory + external merge sort (new)
│   │       ├── limit.rs               # LIMIT/OFFSET operator (new)
│   │       ├── top_n.rs               # Combined sort+limit via bounded heap (new)
│   │       └── window.rs              # Window function operator (new)
│   ├── aqp/
│   │   ├── mod.rs                      # AQP module root
│   │   ├── tdigest.rs                  # t-Digest for percentiles (keep + add merge)
│   │   ├── accuracy.rs                 # Accuracy calculator (enhance)
│   │   ├── estimator.rs                # Cardinality estimator (keep)
│   │   ├── cms.rs                      # Count-Min Sketch (new)
│   │   ├── progressive.rs              # Progressive refinement executor (new)
│   │   └── sampler/
│   │       ├── mod.rs                 # Sampler module root (keep)
│   │       ├── reservoir.rs           # Reservoir sampling (keep)
│   │       ├── row.rs                 # Row-level sampling (keep)
│   │       └── sst.rs                 # SSTable/row-group sampling (keep)
│   ├── transaction/
│   │   ├── mod.rs                      # Transaction module root (new)
│   │   ├── manager.rs                  # Transaction lifecycle management (new)
│   │   └── snapshot.rs                 # Catalog snapshot for isolation (new)
│   ├── concurrency/
│   │   ├── mod.rs                      # Concurrency module root (new)
│   │   ├── lock.rs                     # File-level + row-group-level locks (new)
│   │   └── mvcc.rs                     # Multi-version concurrency control (new, Phase 10)
│   ├── ffi/
│   │   └── mod.rs                      # C ABI exports (new)
│   ├── utils/
│   │   ├── mod.rs                      # Utilities root
│   │   └── aligned_vec.rs             # 64-byte aligned memory (keep)
│   └── datagen/                        # Test data generation (keep)
└── tests/                              # Integration tests
```

**Modules to retire**: `driver` (empty), `ingestion` (placeholder), `repl` (replaced by CLI), `sstable/` (replaced by page I/O), `storage/manager.rs` (replaced by catalog + buffer manager), `storage/flush.rs` (replaced by buffer manager flush), `storage/csv_loader.rs` (replaced by COPY FROM).

---

## src/lib.rs [modify]

**Purpose**: Crate root. Declares and re-exports all top-level modules.

**Current state**: Re-exports `aqp`, `config`, `datagen`, `driver`, `errors`, `ingestion`, `query`, `repl`, `storage`, `types`, `utils`.

**New state**: Re-exports `types`, `errors`, `config`, `storage`, `catalog`, `query`, `execution`, `aqp`, `transaction`, `concurrency`, `ffi`, `utils`, `datagen`. Removes `driver`, `ingestion`, `repl`.

No functions — module declarations only.

---

## src/types.rs [major expansion]

**Purpose**: Core data types, value representation, metadata structs, and query result types used throughout the entire codebase.

### Enums

**DataType** — Logical SQL data types for the type system.
- Bool: boolean true/false
- Int8, Int16, Int32, Int64: signed integers of varying widths
- UInt8, UInt16, UInt32, UInt64: unsigned integers of varying widths
- Float32, Float64: IEEE 754 floating point
- Decimal: carries precision (total digits, max 38) and scale (digits after decimal point)
- Varchar: variable-length string, optionally length-capped
- Blob: raw binary data
- Date: calendar date (stored as days since Unix epoch, i32)
- Timestamp: microseconds since Unix epoch (i64)
- Interval: duration with months (i32), days (i32), and microseconds (i64) components — PostgreSQL-style
- Null: represents the absence of a known type

**Value** — Physical value representation. Expanded from current 3-variant enum (Int/Float/String) to full type coverage.
- Null: no value
- Bool(bool): true or false
- Int8 through UInt64: all integer width variants, each carrying its native Rust type
- Float32(f32), Float64(f64): floating-point values
- Decimal: unscaled i128 value paired with u8 scale (e.g., 12345 with scale 2 = 123.45)
- Varchar(String): variable-length string
- Blob(Vec of bytes): raw binary
- Date(i32): days since epoch
- Timestamp(i64): microseconds since epoch
- Interval: three fields — months (i32), days (i32), microseconds (i64)

**ConfidenceFlag** — Tags whether a query result is exact, approximate (used AQP), or progressive (partial, still refining).

### Structs

**ColumnMetadata** — Statistics and location info for one column within a row group.
- name (String): column name
- data_type (DataType): logical type
- encoding (EncodingType): how values are encoded (RLE, Delta, Dictionary, BitPack, FSST, Uncompressed)
- compression (CompressionType): post-encoding compression (None, LZ4, ZSTD)
- null_count (u64): number of null values
- distinct_count (u64): approximate distinct value count
- min_value (optional Value): minimum non-null value (zone map lower bound)
- max_value (optional Value): maximum non-null value (zone map upper bound)
- sum (optional f64): sum of numeric values (for metadata-only query answering)
- page_ids (list of u64): which pages in the data file hold this column's encoded data
- index_page_ids (list of u64): which pages hold indexes (bloom filter, bitmap, HLL, t-digest) for this column

**RowGroupMetadata** — Metadata for a horizontal slice of a table (all columns for N rows).
- id (u64): unique identifier
- row_count (u64): number of rows in this group
- columns (list of ColumnMetadata): per-column stats and page locations
- deletion_vector_page (optional u64): page holding the deletion bitmap, if any rows deleted
- created_txn (u64): transaction ID that created this row group
- min_row_id (u64): first logical row ID
- max_row_id (u64): last logical row ID

**QueryProfile** — Performance breakdown of a query execution (populated by EXPLAIN ANALYZE).
- total_elapsed_ns (u64): wall-clock time for entire query
- planning_ns (u64): time spent in parsing + binding + optimization + physical planning
- execution_ns (u64): time spent executing the physical plan
- rows_scanned (u64): total rows read from storage
- rows_returned (u64): rows in the final result
- row_groups_scanned (u64): row groups actually read
- row_groups_skipped (u64): row groups skipped via zone maps, bloom filters, or sparse index
- pages_read (u64): number of pages fetched from disk
- cache_hits (u64): buffer manager cache hits
- cache_misses (u64): buffer manager cache misses
- bytes_read (u64): total bytes read from disk
- peak_memory (usize): maximum memory used during execution
- operator_profiles (list of OperatorProfile): per-operator breakdown

**OperatorProfile** — Performance stats for a single physical operator.
- operator_name (String): e.g. "SeqScan", "HashAggregate", "HashJoin"
- rows_in (u64): rows received as input
- rows_out (u64): rows produced as output
- elapsed_ns (u64): time spent in this operator
- peak_memory (usize): maximum memory used by this operator

**QueryResult** — The output of executing a query.
- columns (list of String): column names in the result
- data_types (list of DataType): type of each result column
- chunks (list of DataChunk): vectorized result data (2048-row chunks)
- row_count (u64): total rows in result
- confidence (ConfidenceFlag): Exact, Approximate, or Progressive
- confidence_interval (optional pair of f64): lower and upper bound if approximate
- warnings (list of String): any warnings generated during execution
- profile (optional QueryProfile): only populated when running EXPLAIN ANALYZE
- sampling_rate (optional f64): if sampling was used, what fraction of data was read
- cached (bool): true if result was served from the result cache

### Functions

**Value::data_type**
- Input: reference to self (a Value)
- Processing: pattern-match on the Value variant to determine its logical DataType
- Output: the corresponding DataType enum variant

**Value::coerce_to**
- Input: self (consumed), target DataType
- Processing: attempt to convert the value to the target type. Integer widening (Int8→Int64) always succeeds. Float→Int truncates. String→Int parses. Incompatible conversions (e.g., Blob→Int) return error.
- Output: Result containing the coerced Value, or a TypeMismatch error

**Value::compare**
- Input: reference to self, reference to another Value
- Processing: if both are the same type, compare directly. If different numeric types, widen both to the common type (via DataType::common_type), then compare. Null compares as less than any non-null. Non-comparable types (e.g., Blob vs Int) return error.
- Output: Ordering (Less, Equal, Greater)

**Value::as_i64** (and analogous: as_f64, as_str, as_bool, etc.)
- Input: reference to self
- Processing: if the Value is an integer variant, extract and widen/narrow to i64. Otherwise return None.
- Output: Option containing the i64 value, or None if wrong type

**Value::size_bytes**
- Input: reference to self
- Processing: return the approximate in-memory footprint. Fixed-width types return their size (1 for Bool, 8 for Int64, etc.). Varchar returns 24 + string length (String struct overhead + heap allocation). Blob returns 24 + vec length.
- Output: usize byte count

**DataType::is_numeric**
- Input: reference to self
- Processing: returns true for all integer, unsigned integer, float, and decimal variants
- Output: bool

**DataType::is_integer**
- Input: reference to self
- Processing: returns true for Int8/16/32/64 and UInt8/16/32/64
- Output: bool

**DataType::is_comparable**
- Input: reference to self, reference to another DataType
- Processing: returns true if the two types can be meaningfully compared (numerics with numerics, strings with strings, dates with dates/timestamps). Blob is only comparable with Blob.
- Output: bool

**DataType::common_type**
- Input: two DataType references
- Processing: find the widest type that can represent both without loss. Int8 + Int32 → Int32. Int64 + Float64 → Float64. Int + Decimal → Decimal. Varchar + anything non-string → None.
- Output: Option containing the common DataType, or None if incompatible

---

## src/errors.rs [expand]

**Purpose**: Centralized error types for every subsystem. Each error category is a separate enum, all unified under a top-level TbaError that wraps them. Uses `thiserror` for derive macros.

### Enums

**StorageError** — Errors from the storage engine (pages, buffer, WAL, file format).
- PageCorrupted: a page failed CRC validation. Carries page_id, expected CRC, and actual CRC.
- PageOutOfBounds: attempted to access a page_id beyond the file's page_count.
- FreeListFull: no free pages available and file cannot be extended.
- WalCorrupted: WAL file has invalid data at a given byte offset. Carries offset and human-readable reason.
- WalReplayFailed: crash recovery could not replay a specific LSN. Carries LSN and reason.
- BufferPoolExhausted: all buffer frames are pinned, cannot evict. Carries requested bytes and available bytes.
- FileFormatInvalid: file does not start with "TBAD" magic bytes. Carries the actual 4 bytes found.
- VersionMismatch: file was created with a newer format version than this binary supports. Carries file_version and max supported version.

**CatalogError** — Errors from table catalog operations.
- TableNotFound: no table with the given name exists. Carries the name.
- TableAlreadyExists: CREATE TABLE attempted on a name already in use.
- ColumnNotFound: the specified column does not exist in the specified table. Carries table name and column name.
- SchemaEvolutionConflict: ALTER TABLE change conflicts with existing data (e.g., adding NOT NULL to a column with existing nulls).
- TypeMismatch: a value's type does not match the column's declared type. Carries expected DataType and actual DataType.

**TransactionError** — Errors from the transaction manager.
- WriteConflict: two transactions modified the same row group. Carries both transaction IDs.
- SnapshotExpired: the transaction's catalog snapshot has been garbage-collected (too old). Carries the transaction ID.
- DeadlockDetected: circular lock dependency found.
- RollbackRequired: the transaction must be rolled back due to an internal error. Carries reason string.

**ExecutionError** — Errors from the vectorized execution engine.
- TypeMismatch: an operator received incompatible types. Carries operator name, left type, and right type.
- DivisionByZero: arithmetic division by zero during expression evaluation.
- OverflowError: integer overflow during arithmetic.
- OutOfMemory: execution exceeded memory budget. Carries the number of bytes required.
- JoinKeyMismatch: join key column counts differ between left and right sides.
- WindowFrameInvalid: window frame specification is invalid (e.g., negative offset). Carries description.

**QueryError** — Errors from the SQL frontend (parser, binder, planner).
- ParseError: SQL syntax error. Carries character position, message, and a snippet of SQL context with a "^^^" position marker for user-friendly display.
- BindError: name resolution or type-checking failure. Carries message and a list of suggestions (e.g., "column 'usr_id' not found, did you mean 'user_id'?" via edit-distance matching).
- PlanError: the optimizer or planner could not produce a valid plan. Carries reason.
- UnsupportedFeature: the SQL is valid but uses a feature not yet implemented. Carries feature description.

No functions in this file — all error types are data-only enums with Display and Error trait implementations auto-derived via thiserror.

---

## src/config.rs [expand]

**Purpose**: Database configuration. Replaces the current Config struct with TbaConfig covering all subsystems: storage, buffer manager, WAL, performance profile, AQP, execution, and concurrency.

### Enums

**WalSyncMode** — Controls how aggressively WAL writes are fsynced.
- Immediate: fsync after every WAL record (safest, slowest)
- Batched: buffer WAL writes, fsync periodically (balanced)
- None: no fsync, rely on OS buffer (fastest, risk of data loss on crash)

**PerformanceProfile** — Presets that tune multiple settings at once.
- ReadOptimized: larger buffer pool, aggressive compression, bigger row groups
- WriteOptimized: smaller row groups, less compression, faster flushes
- Balanced: middle-ground defaults

**AqpMode** — Controls approximate query processing behavior.
- Off: only exact results
- Fast: use approximation whenever possible for speed
- Balanced: approximate only when estimated speedup exceeds 2x
- Accurate: approximate only when explicitly requested via APPROX_* functions

### Structs

**TbaConfig** — Master configuration struct for the entire database.
- page_size (u32, default 262144 = 256KB): size of each page in the data file. Set at DB creation, immutable after.
- row_group_size (u64, default 122880 = 120K rows): number of rows per row group before flushing.
- default_compression (CompressionType, default LZ4): post-encoding compression algorithm.
- auto_encoding (bool, default true): whether the auto encoding selector picks the best encoding per column (ORC-style).
- buffer_pool_size (usize, default 268435456 = 256MB): total memory for the page cache.
- max_memory (usize, default 80% of system RAM): hard memory ceiling for the entire database process.
- wal_enabled (bool, default true): whether WAL is active. Disabling skips durability for maximum write speed.
- wal_sync_mode (WalSyncMode, default Batched): fsync strategy for WAL writes.
- checkpoint_interval_secs (u64, default 30): seconds between automatic WAL checkpoints.
- profile (PerformanceProfile, default Balanced): performance preset.
- aqp_mode (AqpMode, default Off): approximate query processing mode.
- accuracy_target (f64, default 0.95): target accuracy for APPROX queries and auto-AQP.
- aqp_k (u32, default 2): number of hash functions for AQP sketches.
- result_cache_size (usize, default 67108864 = 64MB): memory budget for query result cache. 0 disables caching.
- prefetch_enabled (bool, default true): whether morsel-aware I/O prefetch is active (posix_fadvise WILLNEED).
- max_readers (u32, default 64): maximum concurrent read connections.
- max_writers (u32, default 1): maximum concurrent write connections (1 in early phases).

### Functions

**TbaConfig::default**
- Input: none
- Processing: construct a TbaConfig with all default values as listed above
- Output: TbaConfig instance

**TbaConfig::load_from_file**
- Input: filesystem path to a TOML config file
- Processing: read the file, deserialize via `toml` crate, overlay parsed values onto defaults (missing fields keep defaults)
- Output: Result containing TbaConfig, or IO/parse error

**TbaConfig::save_to_file**
- Input: reference to self, filesystem path
- Processing: serialize all fields to TOML format, write to file
- Output: Result with unit or IO error

**TbaConfig::with_profile**
- Input: a PerformanceProfile variant
- Processing: start from defaults, override specific fields based on profile. ReadOptimized sets larger buffer_pool_size (512MB), larger row_group_size (200K), ZSTD compression. WriteOptimized sets smaller row_group_size (50K), None compression, smaller checkpoint_interval (10s).
- Output: TbaConfig with profile-tuned values

**TbaConfig::validate**
- Input: reference to self
- Processing: check invariants. page_size must be a power of 2 and between 4KB and 1MB. row_group_size must be between 1000 and 10M. buffer_pool_size must be at least 4 * page_size. accuracy_target must be between 0.0 and 1.0.
- Output: Result with unit or a validation error describing the violated constraint

---

## src/storage/mod.rs [restructure]

**Purpose**: Storage module root. Declares sub-modules for the storage engine.

**Sub-modules declared**: page, buffer, wal, format, memtable, columnar, bloom, bitmap, hll, compaction, deletion_vector.

**Modules retired**: sstable (entire module, replaced by page-based I/O), csv_loader (replaced by COPY FROM / INSERT), flush (replaced by buffer manager flush), manager (replaced by catalog + buffer manager).

No structs or functions — module declarations only.

---

## src/storage/format.rs [new]

**Purpose**: Defines the on-disk file format — header, footer, magic bytes, and version. Provides functions to create, open, and validate .tba database files.

### Constants
- MAGIC: 4 bytes "TBAD" — identifies a TiBeAtDB file
- FORMAT_VERSION: u32 = 1 — incremented on breaking format changes
- HEADER_SIZE: 128 bytes — fixed, fits in any page size
- FOOTER_SIZE: 64 bytes — redundant copy of critical header fields for crash recovery

### Structs

**FileHeader** — First 128 bytes of the .tba file. C-repr for stable binary layout.
- magic (4 bytes): "TBAD" identifier
- version (u32): format version for forward compatibility
- page_size (u32): bytes per page, set at creation, immutable
- page_count (u64): total number of pages in the file
- free_list_page (u64): page ID of the first free list page
- catalog_root_page (u64): page ID of the catalog B+tree root
- checkpoint_lsn (u64): highest LSN that has been checkpointed (WAL entries before this are safe to discard)
- next_txn_id (u64): next transaction ID to assign
- next_row_group_id (u64): next row group ID to assign
- flags (u64): feature flags bitmask (which compression algorithms are in use, etc.)
- created_at (u64): Unix timestamp of database creation
- checksum (u32): CRC32 of all preceding header fields for integrity validation
- reserved (48 bytes): zero-filled padding for future fields. Total: 4+4+4+8+8+8+8+8+8+8+8+4+48 = 128 bytes.

**FileFooter** — Last 64 bytes of the .tba file. Redundant copy of critical pointers for crash recovery — if the header is corrupted, the footer provides a fallback.
- magic (4 bytes): "TBAD" repeated for validation
- catalog_root_page (u64): redundant copy of catalog root pointer
- page_count (u64): redundant copy of total page count
- checkpoint_lsn (u64): redundant copy of checkpoint LSN
- checksum (u32): CRC32 of all preceding footer fields
- reserved (32 bytes): padding. Total: 4+8+8+8+4+32 = 64 bytes.

### Functions

**FileHeader::new**
- Input: page_size (u32)
- Processing: initialize all fields to defaults — magic="TBAD", version=1, page_count=0, all page pointers=0, next_txn_id=1, next_row_group_id=1, flags=0, created_at=current Unix timestamp, checksum computed over all fields
- Output: FileHeader instance

**FileHeader::read**
- Input: file handle positioned at offset 0
- Processing: pread 128 bytes from offset 0, deserialize fields from their fixed offsets in the byte buffer
- Output: Result containing FileHeader or StorageError

**FileHeader::write**
- Input: reference to self, mutable file handle
- Processing: compute CRC32 over all fields, serialize to 128-byte buffer, pwrite at offset 0
- Output: Result with unit or IO error

**FileHeader::validate**
- Input: reference to self
- Processing: check magic == "TBAD", version <= FORMAT_VERSION, recompute CRC32 and compare to stored checksum. If any check fails, return FileFormatInvalid or VersionMismatch error.
- Output: Result with unit or error

**FileFooter::read**
- Input: file handle, page_size (to compute footer offset = file_size - 64)
- Processing: pread 64 bytes from end of file, deserialize fields
- Output: Result containing FileFooter or error

**FileFooter::write**
- Input: reference to self, mutable file handle, byte offset where footer begins
- Processing: compute CRC32, serialize to 64-byte buffer, pwrite at given offset
- Output: Result with unit or IO error

**create_database**
- Input: filesystem path, TbaConfig reference
- Processing: create new file, write FileHeader with config's page_size, allocate initial free list page (all bits set = all free), allocate catalog root page (empty B+tree), write FileFooter at end, fsync
- Output: Result with unit or IO error

**open_database**
- Input: filesystem path
- Processing: open file read-write, read FileHeader, call validate. If validation fails, try reading FileFooter and recovering from it.
- Output: Result containing validated FileHeader or error

**open_or_create**
- Input: filesystem path, TbaConfig reference
- Processing: if file exists, call open_database. If file does not exist, call create_database then open_database. SQLite-style UX — no separate "create" step needed.
- Output: Result containing FileHeader or error

---

## src/storage/page.rs [new]

**Purpose**: Page-level I/O and allocation. Defines page types, the on-page header layout, and the Roaring bitmap-based free list allocator. All disk I/O goes through this layer using pread/pwrite (not mmap).

### Type Aliases
- PageId: u64 — unique identifier for a page (its ordinal position in the file)

### Enums

**PageType** — Discriminator byte stored in every page header. Values 0-9:
- Header (0): the file header page
- FreeList (1): serialized Roaring bitmap tracking which pages are free
- Catalog (2): B+tree nodes for the table catalog
- ColumnData (3): encoded + compressed column values for a row group
- ColumnIndex (4): bloom filters, bitmap indexes, HLL sketches, t-digests for a column
- RowGroupMeta (5): serialized RowGroupMetadata for a row group
- DeletionVector (6): bitmap of deleted row offsets within a row group
- SparseIndex (7): ClickHouse-style sorted marks array for ORDER BY key
- Overflow (8): continuation data for values that span multiple pages
- Temp (9): scratch pages used by external sort or hash join spill

### Structs

**PageHeader** — First 24 bytes of every page on disk. C-repr for stable layout.
- page_id (u64, 8 bytes): which page this is
- page_type (u8, 1 byte): PageType discriminator
- flags (u8, 1 byte): bit flags — bit 0: is_compressed, bit 1: is_leaf (for B+tree pages), remaining reserved
- item_count (u16, 2 bytes): number of logical items stored in this page (e.g., number of values, number of B+tree keys)
- free_space_offset (u16, 2 bytes): byte offset where free space begins within the page data region
- checksum (u32, 4 bytes): CRC32 of the entire page content (header + data)
- reserved (6 bytes): padding to reach 24 bytes total
- Usable data space per page = page_size - 24

**RawPage** — In-memory representation of a page.
- header (PageHeader): the 24-byte header
- data (byte vector): payload of page_size - 24 bytes

**PageAllocator** — Manages which pages are free and handles low-level page I/O.
- file (File): open file handle for the .tba file
- page_size (u32): bytes per page
- page_count (u64): total pages currently in the file
- free_bitmap (RoaringBitmap): from the `roaring` crate. Set bits = free pages. Roaring compresses well for sparse free lists while remaining fast for dense ranges.
- free_list_pages (list of PageId): which pages store the serialized Roaring bitmap

### Functions

**PageAllocator::new**
- Input: file handle, FileHeader reference
- Processing: initialize with file's page_size and page_count from header, create empty RoaringBitmap
- Output: PageAllocator instance (call load_free_list next to populate the bitmap)

**PageAllocator::load_free_list**
- Input: mutable reference to self
- Processing: read each free list page from disk, deserialize the Roaring bitmap from the concatenated page payloads
- Output: Result with unit (bitmap is now populated) or IO error

**PageAllocator::allocate**
- Input: mutable reference to self
- Processing: find the first set bit in the Roaring bitmap (first free page). Clear that bit (mark as allocated). If no free bits exist, call extend_file to grow the file by a batch of pages (e.g., 256 at a time), set those new bits, then allocate from them.
- Output: Result containing the allocated PageId

**PageAllocator::allocate_contiguous**
- Input: mutable reference to self, count (u64) — number of consecutive pages needed
- Processing: scan the Roaring bitmap for a run of `count` consecutive set bits. If found, clear all of them. If not found, extend the file to guarantee a contiguous range at the end.
- Output: Result containing the first PageId of the contiguous range

**PageAllocator::free**
- Input: mutable reference to self, page_id
- Processing: set the bit for page_id in the Roaring bitmap (mark as free). Does NOT zero the page on disk — the data remains until overwritten.
- Output: Result with unit

**PageAllocator::free_batch**
- Input: mutable reference to self, slice of PageIds
- Processing: iterate and set each bit in the Roaring bitmap. More efficient than calling free() in a loop because Roaring can batch internal container operations.
- Output: Result with unit

**PageAllocator::flush_free_list**
- Input: mutable reference to self
- Processing: serialize the Roaring bitmap to bytes, split into page-sized chunks, write each chunk to the free list pages. If the serialized bitmap is larger than the existing free list pages, allocate additional pages (careful: must not use the same free list being written).
- Output: Result with unit

**PageAllocator::extend_file**
- Input: mutable reference to self, additional_pages (u64)
- Processing: extend the file by additional_pages * page_size bytes (ftruncate or write zeros). Update page_count. Set the new page IDs as free in the Roaring bitmap. Update the file header's page_count.
- Output: Result with unit

**PageAllocator::read_page**
- Input: reference to self, page_id
- Processing: compute byte offset = page_id * page_size. pread page_size bytes from the file at that offset. Deserialize PageHeader from first 24 bytes. Validate CRC32 checksum — if mismatch, return PageCorrupted error.
- Output: Result containing RawPage

**PageAllocator::write_page**
- Input: mutable reference to self, RawPage reference
- Processing: compute CRC32 over the entire page (header fields + data), store in header.checksum. Serialize header + data into a page_size byte buffer. pwrite at offset = page_id * page_size.
- Output: Result with unit

**PageAllocator::total_pages**
- Input: reference to self
- Processing: return page_count field
- Output: u64

**PageAllocator::free_pages**
- Input: reference to self
- Processing: return the cardinality (count of set bits) in the Roaring bitmap
- Output: u64

**PageAllocator::used_pages**
- Input: reference to self
- Processing: return total_pages - free_pages
- Output: u64

**PageAllocator::fragmentation_ratio**
- Input: reference to self
- Processing: compute free_pages / total_pages as f64. A high ratio means lots of wasted space that VACUUM could reclaim.
- Output: f64 between 0.0 and 1.0

---

## src/storage/buffer.rs [new]

**Purpose**: Buffer manager — the in-memory page cache layer between the execution engine and disk. All page access goes through the buffer manager. Uses a clock eviction algorithm and pin/unpin semantics to manage which pages stay in memory.

### Structs

**BufferFrame** — One slot in the page cache holding a single page.
- page (RawPage): the cached page data
- page_id (PageId): which page is in this frame
- pin_count (u32): number of active users currently referencing this frame. A frame with pin_count > 0 cannot be evicted.
- is_dirty (bool): true if the page has been modified since it was loaded from disk. Dirty pages must be flushed before eviction.
- last_accessed (u64): monotonic counter value at last access, used by clock eviction to approximate LRU.
- lsn (u64): the WAL LSN of the last modification to this page. Used during checkpoint to ensure WAL records are flushed before the page.

**BufferStats** — Counters for monitoring cache performance.
- cache_hits (u64): number of page requests satisfied from cache
- cache_misses (u64): number of page requests requiring disk I/O
- pages_written (u64): total pages written to disk (flushes)
- pages_read (u64): total pages read from disk
- evictions (u64): number of frames reclaimed via eviction

**BufferManager** — Manages the pool of BufferFrames, handles cache lookup, eviction, and coordinates with the PageAllocator for disk I/O.
- allocator (PageAllocator): owned page allocator for reading/writing pages to disk
- frames (HashMap of PageId to usize): maps a page_id to its index in the frame_pool vector for O(1) lookup
- frame_pool (vector of BufferFrame): fixed-size array of frames, allocated at startup
- max_frames (usize): capacity of the pool, computed as buffer_pool_size / page_size
- clock_hand (usize): current position of the clock eviction pointer, wraps around the frame_pool
- stats (BufferStats): running performance counters

### Functions

**BufferManager::new**
- Input: PageAllocator (takes ownership), pool_size in bytes
- Processing: compute max_frames = pool_size / page_size. Pre-allocate frame_pool with max_frames empty frames. Initialize clock_hand to 0, stats to all zeros.
- Output: BufferManager instance

**BufferManager::fetch_page**
- Input: mutable reference to self, page_id
- Processing: look up page_id in the frames map. If found (cache hit), increment stats.cache_hits, increment pin_count, update last_accessed, return reference to the frame. If not found (cache miss), increment stats.cache_misses. If frame_pool is full, call evict_one to free a slot. Read the page from disk via allocator.read_page. Place it in the freed frame slot, set pin_count=1, add to frames map.
- Output: Result containing immutable reference to the BufferFrame

**BufferManager::fetch_page_mut**
- Input: mutable reference to self, page_id
- Processing: same as fetch_page, but additionally marks the frame as dirty (is_dirty = true). Returns a mutable reference so the caller can modify the page data in place.
- Output: Result containing mutable reference to the BufferFrame

**BufferManager::new_page**
- Input: mutable reference to self, PageType
- Processing: call allocator.allocate() to get a fresh PageId. Create an empty RawPage with the given PageType. If frame_pool is full, evict one frame. Place the new page in a frame with pin_count=1 and is_dirty=true (it's new, so it needs to be written).
- Output: Result containing the new PageId

**BufferManager::pin**
- Input: mutable reference to self, page_id
- Processing: look up frame, increment its pin_count. Prevents eviction while the caller is using the page.
- Output: none (panics if page_id not in cache — caller must have fetched it first)

**BufferManager::unpin**
- Input: mutable reference to self, page_id
- Processing: look up frame, decrement pin_count. When pin_count reaches 0, the frame becomes eligible for eviction.
- Output: none

**BufferManager::mark_dirty**
- Input: mutable reference to self, page_id
- Processing: set the frame's is_dirty flag to true. This ensures the page will be flushed to disk before eviction or during checkpoint.
- Output: none

**BufferManager::flush_page**
- Input: mutable reference to self, page_id
- Processing: if the frame is dirty, write it to disk via allocator.write_page. Clear the is_dirty flag. Increment stats.pages_written.
- Output: Result with unit or IO error

**BufferManager::flush_all**
- Input: mutable reference to self
- Processing: iterate all frames in the pool, flush every dirty page. Used during checkpoint and shutdown.
- Output: Result with unit

**BufferManager::evict_one**
- Input: mutable reference to self
- Processing: starting from clock_hand, scan the frame_pool looking for a frame with pin_count == 0. For each candidate: if recently accessed (access bit set), clear the bit and advance. If not recently accessed, this is the victim. If victim is dirty, flush it first. Remove from frames map. Advance clock_hand. Increment stats.evictions. If a full loop completes with no evictable frame (all pinned), return BufferPoolExhausted error.
- Output: Result with unit (the frame slot is now available for reuse)

**BufferManager::free_page**
- Input: mutable reference to self, page_id
- Processing: if the page is cached, remove it from the frame_pool and frames map (no flush needed — the page is being discarded). Call allocator.free(page_id) to return it to the free list.
- Output: Result with unit

**BufferManager::stats**
- Input: reference to self
- Processing: return reference to the BufferStats struct
- Output: reference to BufferStats

**BufferManager::hit_rate**
- Input: reference to self
- Processing: compute cache_hits / (cache_hits + cache_misses). Returns 0.0 if no accesses yet.
- Output: f64 between 0.0 and 1.0

---

## src/storage/wal.rs [new]

**Purpose**: Write-Ahead Log stored in a sidecar file (.tba-wal). All mutations are logged here before modifying data pages, ensuring crash recovery. Contains the WAL record format, writer, reader, recovery logic, and background checkpointer.

### Enums

**WalOperation** — Discriminator for what kind of mutation a WAL record represents. Values 1-11:
- Insert (1): new rows added to a table
- Update (2): rows modified (encoded as delete-old + insert-new)
- Delete (3): rows marked as deleted in a deletion vector
- CreateTable (4): new table added to catalog
- DropTable (5): table removed from catalog
- AlterTable (6): schema change (add/drop/rename column)
- Checkpoint (7): marker indicating all prior records have been flushed to the data file
- TxnBegin (8): transaction started
- TxnCommit (9): transaction committed — all its changes are durable
- TxnAbort (10): transaction aborted — all its changes must be undone
- PageWrite (11): physical logging — stores before-image and after-image of a page for undo/redo

### Structs

**WalRecord** — One entry in the WAL.
- lsn (u64): Log Sequence Number, monotonically increasing. Unique identifier for this record.
- txn_id (u64): which transaction produced this record
- operation (WalOperation): what kind of mutation
- table_id (optional u64): which table is affected (None for transaction control records)
- payload (byte vector): operation-specific serialized data. For Insert: serialized row values. For Delete: row group ID + row offsets. For PageWrite: page_id + before-image + after-image.
- prev_lsn (u64): the previous LSN produced by this same transaction. Forms a backward chain used during undo — walk prev_lsn links to find all records for a transaction.
- checksum (u32): CRC32 of the entire record (all fields above). Used to detect truncated/corrupted records during recovery.

**WalWriter** — Appends records to the WAL file.
- file (File): open file handle for the .tba-wal sidecar
- current_lsn (u64): next LSN to assign
- buffer (byte vector): in-memory write buffer. Records accumulate here before being flushed to disk. Batching reduces syscall overhead.
- sync_mode (WalSyncMode): controls when buffer is fsynced — Immediate (after every record), Batched (periodically), or None (never, OS decides).
- file_size (u64): current size of the WAL file in bytes

**WalReader** — Reads records sequentially from the WAL file.
- file (File): open file handle for reading
- current_offset (u64): byte position of the next record to read

**WalRecovery** — Stateless helper for crash recovery. No fields — all methods are associated functions.

**Checkpointer** — Background thread that periodically flushes dirty pages and truncates the WAL.
- buffer_mgr (Arc-Mutex-wrapped BufferManager): shared reference to the buffer manager
- wal_writer (Arc-Mutex-wrapped WalWriter): shared reference to the WAL writer
- interval (Duration): time between checkpoints (from config.checkpoint_interval_secs)

### Functions

**WalWriter::create**
- Input: filesystem path for the .tba-wal file, WalSyncMode
- Processing: create a new file (or truncate existing), initialize current_lsn to 1, allocate empty buffer
- Output: Result containing WalWriter instance

**WalWriter::open**
- Input: filesystem path to existing .tba-wal file
- Processing: open file, scan to find the highest valid LSN (read records until EOF or CRC failure), set current_lsn to highest + 1, position file pointer at end for appending
- Output: Result containing WalWriter instance

**WalWriter::append**
- Input: mutable reference to self, WalRecord (with lsn field set to 0 — writer assigns it)
- Processing: assign current_lsn to the record, increment current_lsn. Serialize the record to bytes. Compute CRC32 and store in record.checksum. Append serialized bytes to the buffer. If sync_mode is Immediate, call flush + sync immediately.
- Output: Result containing the assigned LSN (u64)

**WalWriter::flush**
- Input: mutable reference to self
- Processing: write the entire buffer contents to the file via a single write syscall. Clear the buffer. Update file_size.
- Output: Result with unit or IO error

**WalWriter::sync**
- Input: mutable reference to self
- Processing: call fsync on the file descriptor to ensure all written data is on durable storage
- Output: Result with unit or IO error

**WalWriter::current_lsn**
- Input: reference to self
- Processing: return current_lsn value
- Output: u64

**WalWriter::truncate**
- Input: mutable reference to self, up_to_lsn (u64)
- Processing: all records with LSN <= up_to_lsn have been checkpointed (safely in the data file). Rewrite the WAL file to contain only records with LSN > up_to_lsn. In practice: read remaining records into memory, truncate the file, write them back. Reset file_size.
- Output: Result with unit

**WalReader::open**
- Input: filesystem path
- Processing: open file for reading, set current_offset to 0
- Output: Result containing WalReader

**WalReader::read_next**
- Input: mutable reference to self
- Processing: read the next record starting at current_offset. Deserialize fields. Validate CRC32 — if checksum fails, the record is corrupt (likely a torn write during crash), return None to indicate end of valid data. Advance current_offset past this record.
- Output: Result containing Option of WalRecord — Some if valid record read, None if EOF or corruption

**WalReader::seek_to_lsn**
- Input: mutable reference to self, target lsn (u64)
- Processing: scan forward from current position, reading and skipping records until finding one with the target LSN. This is a linear scan (WAL records are variable-length, so no random access by LSN).
- Output: Result with unit or error if LSN not found

**WalReader::iter_from**
- Input: mutable reference to self, start_lsn (u64)
- Processing: seek to the given LSN, return an iterator adapter that calls read_next repeatedly
- Output: WalIterator (implements Iterator yielding WalRecords)

**WalReader::collect_active_txns**
- Input: mutable reference to self
- Processing: scan the entire WAL from beginning. Track transaction state: TxnBegin adds to "active" set, TxnCommit/TxnAbort removes from it. At end of scan, the remaining entries in the "active" set are transactions that started but never committed or aborted — these are the ones that need undo during recovery.
- Output: Result containing a vector of transaction IDs that were active (uncommitted) at crash time

**WalRecovery::needs_recovery**
- Input: path to data file, path to WAL file
- Processing: check if WAL file exists. If it does, read the data file header to get checkpoint_lsn. Open WAL and check if any records have LSN > checkpoint_lsn. If so, recovery is needed.
- Output: Result containing bool

**WalRecovery::replay**
- Input: path to WAL file, mutable reference to BufferManager
- Processing: open WAL reader. For each record from the checkpoint_lsn forward: if the record's transaction was committed (check by scanning ahead for TxnCommit), apply its effects. For Insert: add rows to the appropriate memtable/row group. For Delete: update deletion vectors. For PageWrite: apply the after-image to the page via buffer manager. Track the highest LSN replayed.
- Output: Result containing the highest replayed LSN (u64)

**WalRecovery::undo_uncommitted**
- Input: path to WAL file, mutable reference to BufferManager, slice of active transaction IDs
- Processing: for each active (uncommitted) transaction, walk its WAL records backward using the prev_lsn chain. For each record: undo the effect. For Insert: remove the inserted rows. For Delete: clear the deletion vector bits. For PageWrite: apply the before-image. This restores the database to a consistent state with only committed data.
- Output: Result with unit

**Checkpointer::new**
- Input: Arc-Mutex-wrapped BufferManager, Arc-Mutex-wrapped WalWriter, checkpoint interval Duration
- Processing: store references and interval
- Output: Checkpointer instance

**Checkpointer::checkpoint**
- Input: reference to self
- Processing: (1) lock buffer manager, flush all dirty pages to disk. (2) lock WAL writer, append a Checkpoint record with the current LSN. (3) update the file header's checkpoint_lsn field. (4) truncate the WAL up to the checkpoint LSN. After this, all data is safely in the .tba file and the WAL can be discarded.
- Output: Result with unit

**Checkpointer::start_background_thread**
- Input: reference to self (must be 'static lifetime via Arc)
- Processing: spawn a thread that loops: sleep for `interval`, then call checkpoint(). Runs until the database is closed.
- Output: JoinHandle for the spawned thread

---

## src/storage/memtable.rs [refactor]

**Purpose**: In-memory write buffer for newly inserted rows. Rows accumulate here in row-oriented format until the memtable reaches its size threshold, then they are flushed to a new row group in columnar format. Refactored from the current BTreeMap-based design to a typed, schema-aware buffer.

### Structs

**Memtable** — Row-oriented write buffer for one table.
- rows (vector of vector of Value): each inner vector is one row, column-ordered to match the table schema. Row-oriented for fast INSERT; transposed to columnar on flush.
- schema (vector of (String, DataType) pairs): column names and types, matching the table definition
- row_count (u64): number of rows currently buffered
- size_bytes (u64): approximate total memory consumed by all buffered rows (sum of Value::size_bytes for each value)
- max_rows (u64): flush threshold — when row_count reaches this, should_flush returns true. Typically set to config.row_group_size (120K).
- max_bytes (usize): memory-based flush threshold — flush even if row_count is below max_rows if memory usage exceeds this
- txn_ids (vector of u64): parallel vector tracking which transaction inserted each row (same length as rows). Used during rollback to discard rows from aborted transactions.

### Functions

**Memtable::new**
- Input: schema (vector of (String, DataType) pairs), max_rows (u64), max_bytes (usize)
- Processing: store schema and thresholds, initialize rows and txn_ids as empty vectors, set row_count and size_bytes to 0
- Output: Memtable instance

**Memtable::insert**
- Input: mutable reference to self, row (vector of Value), txn_id (u64)
- Processing: validate that row length matches schema length (return error if not). Compute the memory footprint of the row by summing size_bytes for each Value. Append the row to the rows vector. Append txn_id to txn_ids. Increment row_count and add to size_bytes.
- Output: Result with unit or schema mismatch error

**Memtable::should_flush**
- Input: reference to self
- Processing: return true if row_count >= max_rows OR size_bytes >= max_bytes
- Output: bool

**Memtable::drain**
- Input: mutable reference to self
- Processing: take ownership of all rows (swap with empty vector). Reset row_count to 0, size_bytes to 0, clear txn_ids. The caller receives the rows and is responsible for flushing them to a row group.
- Output: vector of vector of Value (the drained rows)

**Memtable::scan**
- Input: reference to self, optional predicate (PredicateExpr reference), column indices to project (slice of usize)
- Processing: iterate all rows. For each row, if a predicate is provided, evaluate it against the row — skip rows that don't match. For matching rows, extract only the columns specified by the projection indices. This is used when a query needs to read recently-inserted data that hasn't been flushed yet.
- Output: vector of vector of Value (matching projected rows)

**Memtable::row_count**
- Input: reference to self
- Output: u64 — current number of buffered rows

**Memtable::size_bytes**
- Input: reference to self
- Output: u64 — approximate memory consumption

**Memtable::clear**
- Input: mutable reference to self
- Processing: drop all rows, reset counters to 0, clear txn_ids
- Output: none

**Memtable::schema**
- Input: reference to self
- Output: slice of (String, DataType) pairs

---

## src/storage/columnar/encoding/mod.rs [expand]

**Purpose**: Encoding module root. Declares encoding sub-modules, defines the EncodingType and CompressionType enums, and contains the auto encoding selector function.

### Enums

**EncodingType** — How column values are encoded before compression.
- Uncompressed: raw values with no encoding transformation
- Rle: run-length encoding — stores (value, run_length) pairs. Best for low-cardinality sorted columns.
- Delta: stores first value + differences between consecutive values. Best for monotonic sequences (timestamps, auto-increment IDs).
- Dictionary: maps each unique value to an integer index, stores indices instead of values. Best for medium-cardinality columns (status codes, country names).
- BitPack: frame-of-reference encoding — subtracts a base value, then packs the residuals into the minimum number of bits. Best for integers in a narrow range.
- Fsst: Fast Static Symbol Table — learns common byte sequences from string data, replaces them with single-byte codes. Best for long strings with repetitive substrings (URLs, log messages).

**CompressionType** — General-purpose compression applied on top of encoded data.
- None: no compression
- Lz4: fast compression with moderate ratio (default — decompresses at ~4 GB/s)
- Zstd: slower compression with better ratio (configurable levels, good for archival)

### Functions

**select_encoding** (auto encoding selector, ORC-inspired)
- Input: slice of Values to encode, DataType of the column, optional EncodingType hint (from user's CREATE TABLE ENCODING clause)
- Processing: if user provided an encoding_hint, use it unconditionally (user knows their data best). Otherwise apply heuristics in order: (0) Bool columns → BitPack (1 bit per value). (1) Integer columns where values are monotonically increasing/decreasing → Delta. (2) Integer columns where (max - min) fits in 16 bits → BitPack with frame-of-reference. (3) Any column where distinct_count < len / 10 → RLE if values are sorted, Dictionary if unsorted. (4) Varchar columns with average string length > 8 bytes → FSST, otherwise Dictionary. (5) Fallback → Uncompressed.
- Output: the selected EncodingType

---

## src/storage/columnar/encoding/rle.rs [keep]

**Purpose**: Run-length encoding. Already implemented in the existing codebase. Kept as-is.

Encodes a sequence of values as (value, run_length) pairs. Effective when consecutive identical values are common (sorted low-cardinality columns). Existing encode/decode functions are reused unchanged.

---

## src/storage/columnar/encoding/delta.rs [keep]

**Purpose**: Delta encoding. Already implemented. Kept as-is.

Stores the first value verbatim, then the difference between each consecutive pair. Extremely effective for monotonic sequences where deltas are small or constant. Existing encode/decode functions are reused unchanged.

---

## src/storage/columnar/encoding/dictionary.rs [new]

**Purpose**: Dictionary encoding — maps each unique value to a small integer index, stores the dictionary (list of unique values) separately from the indices array.

### Structs

**DictionaryPage** — The dictionary itself.
- entries (vector of Value): the unique values, ordered by first occurrence
- index_width (u8): number of bits needed per index = ceil(log2(entries.len())). Used by downstream BitPack encoding of the indices.

**DictionaryEncoder** — Stateless encoder.

**DictionaryDecoder** — Stateless decoder.

### Functions

**DictionaryEncoder::encode**
- Input: slice of Values
- Processing: scan values, build a HashMap mapping each unique value to its index (0, 1, 2, ...). Collect unique values into the entries list. Produce an indices array where each original value is replaced by its dictionary index. Compute index_width from the dictionary size.
- Output: Result containing a tuple of (DictionaryPage, vector of u32 indices)

**DictionaryEncoder::should_use**
- Input: slice of Values
- Processing: count distinct values. If distinct_count < values.len() / 2 (i.e., on average each value appears at least twice), dictionary encoding will save space. Also check that the dictionary itself isn't too large (distinct_count < 65536 for reasonable index_width).
- Output: bool — true if dictionary encoding is recommended

**DictionaryDecoder::decode**
- Input: DictionaryPage reference, slice of u32 indices
- Processing: for each index, look up the corresponding value in entries. Clone the value.
- Output: vector of Values (decoded)

**DictionaryPage::write**
- Input: reference to self, mutable writer implementing Write trait
- Processing: serialize entries count, index_width, then each entry value using bincode/custom serialization
- Output: Result with unit

**DictionaryPage::read**
- Input: mutable reader implementing Read trait
- Processing: deserialize entries count, index_width, then each entry value
- Output: Result containing DictionaryPage

---

## src/storage/columnar/encoding/bitpack.rs [new]

**Purpose**: Bit-packing with frame-of-reference. Encodes integer values by subtracting a base value (minimum), then packing the residuals into the minimum number of bits. Extremely space-efficient for integers in a narrow range.

### Structs

**BitPackedBlock** — One block of bit-packed integers.
- base (i64): frame-of-reference base value (the minimum value in the block)
- bit_width (u8): number of bits per value after subtracting base. Computed as ceil(log2(max - min + 1)).
- count (u32): number of values encoded in this block
- data (byte vector): tightly packed bits — values are packed consecutively with no byte alignment between values

**BitPackEncoder** — Stateless encoder.

**BitPackDecoder** — Stateless decoder.

### Functions

**BitPackEncoder::encode_i64**
- Input: slice of i64 values
- Processing: find min and max. Compute bit_width = ceil(log2(max - min + 1)), minimum 1 bit. Set base = min. For each value, compute (value - base), pack the result into bit_width bits in the output byte buffer. Pack values LSB-first, advancing a bit cursor.
- Output: BitPackedBlock

**BitPackEncoder::encode_u32**
- Input: slice of u32 values (typically dictionary indices)
- Processing: same algorithm as encode_i64 but operating on unsigned values. Base = min u32 value.
- Output: BitPackedBlock

**BitPackDecoder::decode_i64**
- Input: BitPackedBlock reference
- Processing: iterate count times, extracting bit_width bits starting from the current bit cursor. Add base to each extracted value. Advance cursor.
- Output: vector of i64 values

**BitPackedBlock::write**
- Input: reference to self, mutable writer
- Processing: write base (8 bytes), bit_width (1 byte), count (4 bytes), then the packed data bytes
- Output: Result with unit

**BitPackedBlock::read**
- Input: mutable reader
- Processing: read base, bit_width, count, compute expected data length = ceil(count * bit_width / 8), read that many bytes
- Output: Result containing BitPackedBlock

**optimal_bit_width** (free function)
- Input: min (i64), max (i64)
- Processing: compute the range = max - min. Return ceil(log2(range + 1)), minimum 1.
- Output: u8

---

## src/storage/columnar/encoding/fsst.rs [new]

**Purpose**: Fast Static Symbol Table encoding for strings. Learns common multi-byte sequences from a sample of strings, assigns each a single-byte code, then compresses strings by replacing occurrences with codes. Achieves 2-4x compression on typical string columns without the overhead of general-purpose compression.

### Structs

**FsstEncoder** — Trained symbol table.
- symbol_table (array of 256 optional byte vectors): each slot maps a single-byte code (0-255) to the multi-byte sequence it represents. Not all slots are used.
- symbol_count (u8): number of symbols actually assigned

**FsstDecoder** — Stateless; uses the encoder's symbol table for decoding.

### Functions

**FsstEncoder::train**
- Input: slice of string references (a sample of the column's values)
- Processing: count all 2-byte, 3-byte, and 4-byte substrings across the corpus. Greedily select the substring that would save the most bytes if replaced by a 1-byte code. Assign it code 0. Repeat for codes 1, 2, ... up to 255 or until no substring saves bytes. The escape byte (255) is reserved for literal bytes that don't match any symbol.
- Output: FsstEncoder with a trained symbol table

**FsstEncoder::encode**
- Input: reference to self, input string
- Processing: scan the input left-to-right. At each position, find the longest symbol in the symbol table that matches the current position (greedy longest-match). If a match is found, emit its 1-byte code and advance past the matched substring. If no match, emit the escape byte followed by the literal byte.
- Output: byte vector (compressed representation)

**FsstDecoder::decode**
- Input: FsstEncoder reference (for the symbol table), encoded byte slice
- Processing: scan the encoded bytes. For each byte: if it's a symbol code (code < symbol_count), look up the corresponding multi-byte sequence and append it to the output. If it's the escape byte, the next byte is a literal — append it directly.
- Output: String (decompressed)

**FsstEncoder::write**
- Input: reference to self, mutable writer
- Processing: serialize symbol_count, then for each used symbol: its code (u8), length (u8), and bytes
- Output: Result with unit

**FsstEncoder::read**
- Input: mutable reader
- Processing: deserialize symbol_count, then each symbol's code, length, and bytes into the symbol_table array
- Output: Result containing FsstEncoder

---

## Shared Dictionaries (cross-file concept, stored in catalog)

**Purpose**: For columns with stable, low cardinality (country codes, status enums, boolean-like strings), maintain one dictionary shared across all row groups instead of a separate dictionary per row group.

**SharedDictionary** struct (stored as part of ColumnDef in the catalog):
- dict_page_id (PageId): the page where the shared dictionary is persisted
- entries (vector of Value): the dictionary values, loaded into memory

**How it works**: When the auto encoding selector picks Dictionary encoding for a column that has a SharedDictionary, new row groups encode their indices against the shared dictionary rather than building a per-row-group dictionary. This saves space (one dictionary copy vs N copies) and enables cross-row-group operations directly on dictionary indices (e.g., filtering by index rather than decoding to values).

---

## src/storage/columnar/writer.rs [refactor]

**Purpose**: Writes column data into pages via the BufferManager. Refactored from writing to individual files in a directory to writing to pages within the single .tba file. Reuses existing stat computation, encoding, and index construction logic.

### Structs

**ColumnPageWriter** — Writes columnar data to pages.
- buffer_mgr (mutable reference to BufferManager): for allocating and writing pages
- page_size (u32): page size for splitting encoded data into page-sized chunks

### Functions

**ColumnPageWriter::write_column**
- Input: mutable reference to self, slice of Values, DataType, EncodingType, CompressionType
- Processing: (1) encode the values using the specified encoding (delegates to rle/delta/dictionary/bitpack/fsst encoders). (2) Compress the encoded bytes using the specified compression (LZ4 or ZSTD). (3) Split the compressed output into chunks of (page_size - PageHeader size). (4) Allocate a page for each chunk via buffer_mgr.new_page(ColumnData). (5) Write the chunk data into each page.
- Output: Result containing vector of PageIds (the pages that hold this column's data)

**ColumnPageWriter::write_row_group**
- Input: mutable reference to self, slice of rows (each row is a vector of Values), schema (slice of (String, DataType) pairs)
- Processing: (1) transpose the row-oriented data into column-oriented arrays — one array per column. (2) For each column: call select_encoding to pick the best encoding, then call write_column to encode+compress+write. (3) Call compute_column_stats on each column to get min/max/null_count/distinct_count/sum. (4) Call build_indexes for each column. (5) Write a zone map stats page. (6) Assemble RowGroupMetadata with all page IDs and stats.
- Output: Result containing RowGroupMetadata

**ColumnPageWriter::write_zone_map**
- Input: mutable reference to self, ColumnMetadata reference
- Processing: serialize the min_value, max_value, null_count, and distinct_count into a page of type ColumnIndex. Allocate and write the page.
- Output: Result containing PageId of the stats page

**ColumnPageWriter::build_indexes**
- Input: mutable reference to self, slice of column Values, column name
- Processing: (1) build a BloomFilter from the values and write to a ColumnIndex page. (2) Build an HLL sketch and write to a page. (3) If the column is numeric, build a t-Digest and write to a page. (4) If the column is low-cardinality, build equality bitmap indexes and write to a page. Return all page IDs.
- Output: Result containing vector of PageIds for the index pages

**Reused from existing writer**: compute_column_stats (min/max/sum/distinct_count), RLE/delta encoding calls, bloom filter construction, HLL/t-digest/bitmap index construction.

---

## src/storage/columnar/reader.rs [refactor]

**Purpose**: Reads column data from pages via the BufferManager. Refactored from reading files (mmap or owned bytes) to reading pages from the single .tba file. Supports type-specialized fast paths and predicate pushdown into decoders.

### Enums

**PredicateResult** — Result of checking a predicate against a dictionary-encoded column without fully decoding.
- Skip: the predicate value does not exist in the dictionary — skip the entire chunk, zero rows can match
- All: all dictionary entries satisfy the predicate — all rows match, no filtering needed
- Scan: some entries match, some don't — must decode and filter row by row

### Structs

**ColumnPageReader** — Reads column data from pages.
- buffer_mgr (reference to BufferManager): for fetching pages from cache/disk

### Functions

**ColumnPageReader::read_column**
- Input: reference to self, slice of PageIds, DataType, EncodingType, CompressionType
- Processing: (1) fetch each page from the buffer manager. (2) Concatenate page data payloads. (3) Decompress using the specified compression algorithm. (4) Decode using the specified encoding (delegates to rle/delta/dictionary/bitpack/fsst decoders). (5) Convert decoded raw bytes into a vector of Values of the specified DataType.
- Output: Result containing vector of Values

**ColumnPageReader::read_column_i64**
- Input: reference to self, slice of PageIds, EncodingType
- Processing: same as read_column but skips the Value boxing — decodes directly into a contiguous i64 array. Avoids per-value heap allocation, important for tight numeric scan loops.
- Output: Result containing vector of i64

**ColumnPageReader::read_column_f64**
- Input: reference to self, slice of PageIds, EncodingType
- Processing: same as read_column_i64 but for f64 values
- Output: Result containing vector of f64

**ColumnPageReader::read_column_vectorized**
- Input: reference to self, slice of PageIds, DataType, EncodingType
- Processing: same as read_column but writes directly into an Arrow-compatible Vector (using AlignedVec buffers and validity bitmap). For dictionary-encoded columns, returns a DictionaryVector (indices + shared dictionary) without decoding — enables lazy evaluation.
- Output: Result containing Vector

**ColumnPageReader::predicate_check_dictionary**
- Input: reference to self, slice of PageIds (for a dictionary-encoded column), PredicateExpr reference
- Processing: read only the dictionary page (first page, containing the DictionaryPage with all unique values). Evaluate the predicate against each dictionary entry. If no entries match → return Skip. If all entries match → return All. If some match → return Scan. This avoids decoding the full column data when the predicate eliminates the entire chunk.
- Output: Result containing PredicateResult

**ColumnPageReader::read_zone_map**
- Input: reference to self, PageId of the stats page
- Processing: fetch the page, deserialize ColumnMetadata (min, max, null_count, distinct_count)
- Output: Result containing ColumnMetadata

**ColumnPageReader::read_bloom_filter**
- Input: reference to self, PageId
- Processing: fetch the page, deserialize the BloomFilter
- Output: Result containing BloomFilterWrapper

**ColumnPageReader::read_bitmap_index**
- Input: reference to self, PageId
- Processing: fetch the page, deserialize the equality bitmap index (one Bitmap per distinct value)
- Output: Result containing vector of Bitmaps

**ColumnPageReader::read_hll**
- Input: reference to self, PageId
- Processing: fetch the page, deserialize the HyperLogLog sketch
- Output: Result containing HllSketch

**ColumnPageReader::read_tdigest**
- Input: reference to self, PageId
- Processing: fetch the page, deserialize the t-Digest
- Output: Result containing TDigest

---

## src/storage/deletion_vector.rs [new]

**Purpose**: Per-row-group bitmap tracking which rows have been logically deleted. Deleted rows are not physically removed until compaction/VACUUM — the deletion vector tells scan operators to skip them.

### Structs

**DeletionVector** — Bitmap of deleted row offsets within a single row group.
- row_group_id (u64): which row group this deletion vector belongs to
- bitmap (Bitmap): reuses the existing Bitmap type from src/storage/bitmap.rs. One bit per row — bit set = deleted.
- deleted_count (u64): cached count of deleted rows for fast ratio computation

### Functions

**DeletionVector::new**
- Input: row_group_id (u64), row_count (u64)
- Processing: create a bitmap with row_count bits, all cleared (no deletes). Set deleted_count to 0.
- Output: DeletionVector instance

**DeletionVector::mark_deleted**
- Input: mutable reference to self, row_offset (u64) — the position within the row group
- Processing: set the bit at row_offset. Increment deleted_count.
- Output: none

**DeletionVector::is_deleted**
- Input: reference to self, row_offset (u64)
- Processing: check if the bit at row_offset is set
- Output: bool

**DeletionVector::deleted_count**
- Input: reference to self
- Output: u64

**DeletionVector::deletion_ratio**
- Input: reference to self
- Processing: compute deleted_count / total_rows (bitmap length). A high ratio (e.g., > 0.3) signals that this row group should be compacted.
- Output: f64 between 0.0 and 1.0

**DeletionVector::to_selection_vector**
- Input: reference to self, total_rows (u64)
- Processing: iterate all bit positions. Collect the indices where the bit is NOT set (non-deleted rows) into a vector of u32. This becomes the SelectionVector used by the scan operator to skip deleted rows in vectorized processing.
- Output: vector of u32 (indices of live rows)

**DeletionVector::write_to_page**
- Input: reference to self, mutable BufferManager reference
- Processing: serialize the row_group_id, deleted_count, and bitmap bytes. Allocate a page of type DeletionVector. Write the serialized data.
- Output: Result containing PageId

**DeletionVector::read_from_page**
- Input: BufferManager reference, PageId
- Processing: fetch the page. Deserialize row_group_id, deleted_count, and bitmap from the page data.
- Output: Result containing DeletionVector

**DeletionVector::merge**
- Input: mutable reference to self, reference to another DeletionVector
- Processing: bitwise OR the other bitmap into self's bitmap. Update deleted_count to the new popcount. Used when multiple delete operations affect the same row group within a transaction.
- Output: none

---

## src/storage/compaction/merger.rs [adapt]

**Purpose**: In-file row group compaction. Adapted from the existing multi-file LSM compaction logic to operate on page IDs within the single .tba file instead of separate SSTable files. The core k-way merge with dedup logic is retained.

### Structs

**InFileCompactor** — Performs compaction operations within the data file.
- buffer_mgr (mutable reference to BufferManager): for reading old pages and writing new ones
- catalog (mutable reference to Catalog): for updating row group metadata after compaction

**VacuumStats** — Statistics returned after a VACUUM operation.
- row_groups_compacted (u64): number of row groups rewritten
- rows_removed (u64): number of deleted rows physically removed
- pages_freed (u64): number of pages returned to the free list
- bytes_reclaimed (u64): approximate disk space reclaimed

### Functions

**InFileCompactor::compact_row_group**
- Input: mutable reference to self, row_group_id (u64)
- Processing: (1) read the row group's deletion vector. (2) Read all columns from the row group's pages. (3) Apply the deletion vector — keep only non-deleted rows. (4) Write the surviving rows as a new row group (via ColumnPageWriter). (5) Update the catalog to point to the new row group. (6) Free all pages of the old row group (data pages, index pages, deletion vector page).
- Output: Result containing the new row group ID

**InFileCompactor::merge_row_groups**
- Input: mutable reference to self, slice of row_group_ids
- Processing: (1) read all specified row groups. (2) If the table has a sort key, perform a k-way merge on the sort key columns (reuses existing merger.rs merge logic). (3) Apply deletion vectors from all input row groups. (4) Write the merged, deduplicated rows as one new row group. (5) Update catalog. (6) Free all old pages. Useful for consolidating many small row groups from individual INSERT statements.
- Output: Result containing the new row group ID

**InFileCompactor::vacuum_table**
- Input: mutable reference to self, table name
- Processing: (1) scan all row groups for the table. (2) For each row group with deletion_ratio > 0.3 (configurable threshold), call compact_row_group. (3) If any row groups are smaller than half the target size, call merge_row_groups on adjacent small groups. (4) Collect statistics.
- Output: Result containing VacuumStats

**InFileCompactor::defragment**
- Input: mutable reference to self
- Processing: scan the free list for fragmentation. If free pages are interspersed with used pages, relocate used pages toward the beginning of the file (read page, allocate a new page at a lower ID, write data there, update all references in the catalog, free the old page). Once all used pages are packed at the front, truncate the file. This is an expensive operation best run during maintenance windows.
- Output: Result with unit

**Retired modules**: stcs.rs, lcs.rs, scheduler.rs, engine.rs — these implement Size-Tiered and Leveled Compaction Strategies for the multi-file LSM design. No longer needed with in-file row group compaction.

---

## src/catalog/mod.rs [new]

**Purpose**: Table catalog persisted as a B+tree in the data file. Maps table names to table metadata including schema, row group directory, indexes, and statistics. Provides snapshot isolation for readers via immutable catalog copies.

### Structs

**Catalog** — The mutable catalog, used by the writer.
- tables (HashMap of String to TableMeta): in-memory cache of all table metadata, keyed by table name
- buffer_mgr (Arc-Mutex-wrapped BufferManager): shared reference for reading/writing catalog pages
- root_page (PageId): the page ID of the B+tree root in the data file

**TableMeta** — All metadata for one table.
- id (u64): unique table identifier, assigned at creation
- name (String): table name
- schema (vector of ColumnDef): column definitions in order
- row_groups (vector of RowGroupMetadata): all row groups belonging to this table, ordered by creation
- total_rows (u64): sum of row_count across all row groups minus deleted rows
- created_at (u64): Unix timestamp of table creation
- updated_at (u64): Unix timestamp of last modification
- sort_key (optional vector of String): column names forming the ORDER BY key (ClickHouse-style). If set, row groups are stored sorted by these columns, and a sparse index is maintained for granule-level skipping.
- sparse_index_page (optional PageId): page holding the sparse primary index (sorted marks array) for the sort key. Only present if sort_key is set.

**ColumnDef** — Definition of one column within a table.
- name (String): column name
- data_type (DataType): logical SQL type
- nullable (bool): whether NULL values are allowed. Default true.
- default_value (optional Value): default value for INSERT statements that omit this column
- column_id (u16): stable numeric identifier that does not change when columns are added/dropped. Used to match data in old row groups to the current schema during schema evolution.
- encoding_hint (optional EncodingType): user-specified encoding override from CREATE TABLE (e.g., ENCODING DELTA). If set, the auto encoding selector is bypassed for this column.
- compression_hint (optional CompressionType): user-specified compression override (e.g., COMPRESSION ZSTD).

**CatalogSnapshot** — Immutable, frozen copy of the catalog at a specific transaction point. Used by readers for snapshot isolation — readers see a consistent view even as the writer modifies the live catalog.
- tables (HashMap of String to TableMeta): deep copy of all table metadata
- snapshot_txn (u64): the transaction ID at which this snapshot was taken. Row groups created after this txn are not visible.

**TableStats** — Summary statistics for a table (returned by table_stats).
- row_count (u64): total live rows
- row_group_count (u64): number of row groups
- total_size_bytes (u64): approximate disk space used
- deletion_ratio (f64): fraction of rows that are logically deleted but not yet vacuumed

### Functions

**Catalog::create**
- Input: Arc-Mutex-wrapped BufferManager
- Processing: allocate a new page of type Catalog for the B+tree root. Initialize it as an empty leaf node. Store the root PageId. Initialize the tables map as empty.
- Output: Result containing Catalog instance

**Catalog::load**
- Input: Arc-Mutex-wrapped BufferManager, root_page PageId
- Processing: read the B+tree starting from root_page. Traverse all leaf nodes, deserializing TableMeta entries from each. Populate the in-memory tables HashMap.
- Output: Result containing Catalog instance with all tables loaded

**Catalog::create_table**
- Input: mutable reference to self, table name, vector of ColumnDef
- Processing: check if name already exists (return TableAlreadyExists if so). Assign a new table ID. Create TableMeta with empty row_groups, total_rows=0, timestamps=now. Insert into the tables map. Write the new entry to the B+tree pages.
- Output: Result containing the new table ID (u64)

**Catalog::drop_table**
- Input: mutable reference to self, table name
- Processing: look up the table (return TableNotFound if missing). Collect all page IDs used by the table: row group data pages, index pages, deletion vector pages, sparse index page. Free all of them via buffer_mgr. Remove the table from the in-memory map and the B+tree.
- Output: Result with unit

**Catalog::get_table**
- Input: reference to self, table name
- Processing: look up in the tables HashMap
- Output: Option containing immutable reference to TableMeta

**Catalog::get_table_mut**
- Input: mutable reference to self, table name
- Processing: look up in the tables HashMap
- Output: Option containing mutable reference to TableMeta

**Catalog::list_tables**
- Input: reference to self
- Processing: collect all keys from the tables HashMap
- Output: vector of string references (table names)

**Catalog::add_row_group**
- Input: mutable reference to self, table name, RowGroupMetadata
- Processing: look up the table (error if not found). Append the row group to the table's row_groups vector. Add the row group's row_count to total_rows. Update updated_at timestamp. Mark the catalog B+tree page as dirty.
- Output: Result with unit

**Catalog::remove_row_group**
- Input: mutable reference to self, table name, row_group_id
- Processing: find and remove the row group from the table's row_groups vector. Subtract its row_count from total_rows. Does NOT free pages — that's the compactor's job.
- Output: Result with unit

**Catalog::alter_add_column**
- Input: mutable reference to self, table name, ColumnDef for the new column
- Processing: append the new ColumnDef to the table's schema. Existing row groups don't need rewriting — when reading old row groups that lack this column, the reader fills in the default_value (or NULL if nullable). This is lazy schema evolution.
- Output: Result with unit

**Catalog::alter_drop_column**
- Input: mutable reference to self, table name, column name to drop
- Processing: mark the column as dropped in the schema (by removing its ColumnDef). Old row groups still have the column's data pages — they're ignored during reads and cleaned up during compaction.
- Output: Result with unit

**Catalog::flush**
- Input: mutable reference to self
- Processing: serialize the entire tables map into B+tree pages. Write all modified catalog pages via buffer_mgr.
- Output: Result with unit

**Catalog::table_stats**
- Input: reference to self, table name
- Processing: look up the table, compute summary stats from its metadata (total rows, row group count, sum of page counts for size estimate, average deletion ratio).
- Output: Option containing TableStats

**Catalog::snapshot**
- Input: reference to self
- Processing: deep-clone the entire tables HashMap and the current transaction ID into a new CatalogSnapshot. This is an O(N) operation where N is total metadata size — typically small (KBs).
- Output: CatalogSnapshot instance

**CatalogSnapshot::get_table**
- Input: reference to self, table name
- Processing: look up in the frozen tables map
- Output: Option containing immutable reference to TableMeta

**CatalogSnapshot::visible_row_groups**
- Input: reference to self, table name
- Processing: get the table, filter its row_groups to include only those where created_txn <= snapshot_txn. Row groups created by later transactions are invisible to this snapshot.
- Output: vector of references to RowGroupMetadata

---

## src/catalog/schema.rs [new]

**Purpose**: Schema validation and type checking. Stateless helper functions that validate INSERT values against table schema, resolve column names, check nullability constraints, and apply default values.

### Structs

**SchemaValidator** — Stateless; all methods are associated functions.

### Functions

**SchemaValidator::validate_insert**
- Input: TableMeta reference, slice of Values (one per column)
- Processing: check that the number of values matches the number of columns. For each value, compare its DataType against the column's declared DataType. If mismatched, attempt implicit coercion via Value::coerce_to. If coercion fails, return TypeMismatch error. Also check NOT NULL constraints — if a column is not nullable and the value is Null, return error.
- Output: Result with unit if all values are valid

**SchemaValidator::validate_types**
- Input: slice of expected DataTypes, slice of actual Values
- Processing: for each (expected, actual) pair, check type compatibility. If the actual value's type differs from expected, attempt coercion. Collect the coerced values into a new vector.
- Output: Result containing vector of Values (coerced where needed), or TypeMismatch error

**SchemaValidator::resolve_column**
- Input: TableMeta reference, column name (string)
- Processing: search the table's schema for a ColumnDef with the matching name (case-insensitive). Return its index in the schema and a reference to the ColumnDef.
- Output: Result containing (usize, ColumnDef reference), or ColumnNotFound error

**SchemaValidator::check_nullable**
- Input: TableMeta reference, slice of optional Values (None = value not provided)
- Processing: for each column, if the column is NOT nullable and the corresponding value is None (not provided) or is Value::Null, check if a default_value exists. If no default and not nullable, return error.
- Output: Result with unit

**SchemaValidator::apply_defaults**
- Input: TableMeta reference, mutable vector of optional Values
- Processing: for each column index where the value is None (not provided by the INSERT statement), fill in the column's default_value. If no default exists and the column is nullable, fill in Value::Null. Modifies the vector in place.
- Output: none (modifies input vector)

---

## src/execution/mod.rs [new]

**Purpose**: Execution engine module root. Declares sub-modules for the vectorized execution engine.

**Sub-modules declared**: vector, pipeline, scheduler, operators, hash_table, adaptive, properties, result_cache.

---

## src/execution/vector.rs [new]

**Purpose**: Core vectorized data structures — Vector, DataChunk, and SelectionVector. All use Arrow-compatible memory layouts for zero-copy interop with Arrow-based tools (DataFusion, Polars, PyArrow).

### Constants

**VECTOR_SIZE**: 2048 — all vectors target this number of elements. Chosen to fit in L1 cache (2048 × 8 bytes = 16KB for i64, well within 32-64KB L1 data cache).

### Design Principles — Arrow-Compatible Memory Layout
- Fixed-width types (Int8 through Float64): contiguous values buffer, 64-byte aligned via AlignedVec from src/utils/aligned_vec.rs
- Validity bitmap: 1 bit per row, Arrow convention (1 = valid/non-null, 0 = null), packed LSB-first
- Variable-width (Varchar): offsets buffer (vector of i32) where offset[i] is the byte position of string i in the data buffer, plus data buffer (concatenated string bytes). No per-element heap allocation.

### Enums

**VectorData** — Type-erased storage for one column of values.
- Bool: bit-packed booleans in an AlignedVec of u8 (1 bit per value, Arrow boolean layout)
- Int8, Int16, Int32, Int64: AlignedVec of the corresponding signed integer type
- UInt8, UInt16, UInt32, UInt64: AlignedVec of the corresponding unsigned integer type
- Float32, Float64: AlignedVec of f32/f64
- Varchar: offsets (vector of i32) + data (vector of u8) — Arrow string layout

**VectorType** — Specialized representations to avoid unnecessary materialization (DuckDB-inspired).
- Flat: standard layout — values buffer + validity bitmap. Default for most operations.
- Constant: single value broadcast to all rows. Stores 1 value + a length. No 2048 copies. Used for literal constants in WHERE clauses, expression evaluation, and NULL fills for outer joins. Operators read the same value for every row index.
- Dictionary: indices into a shared dictionary vector. Stores a dictionary (Box of Vector containing unique values) and indices (AlignedVec of u32, one per row). Avoids decompressing dictionary-encoded column data — operators can work on indices directly and resolve to values only when needed (e.g., for output). Filter on a DictionaryVector filters the indices, not the values.
- Sequence: arithmetic sequence base + step. Represents row_number()-like columns without materializing 2048 values. Value at index i = base + i × step.

### Structs

**Vector** — One column of data for up to VECTOR_SIZE rows.
- data (VectorData): the typed values buffer
- validity (AlignedVec of u8): null bitmap. Arrow convention: bit set = valid, bit clear = null. Packed LSB-first.
- len (usize): number of logical elements (may be less than VECTOR_SIZE for the last chunk)

**SelectionVector** — List of active row indices within a DataChunk. Used to skip filtered/deleted rows without physically removing them.
- indices (vector of u32): sorted list of row indices that are "active". Only these rows are processed by operators.

**DataChunk** — A batch of columns, each a Vector, representing up to VECTOR_SIZE rows.
- columns (vector of Vector): one Vector per column
- selection (optional SelectionVector): if present, only the rows at these indices are logically active. Operators iterate over selection indices rather than all rows.
- len (usize): logical row count (= selection.len() if selection present, else vectors' len)

**StringVector** — Specialized string representation with inlining (DuckDB-inspired).
- inline_data (AlignedVec of 16-byte arrays): each slot is 16 bytes. Short strings (≤12 bytes) are stored inline: 4 bytes for length + 12 bytes for the string data. Long strings: 4 bytes for length + 4 bytes for offset into overflow buffer + 8 bytes unused.
- overflow (vector of u8): concatenated data for strings longer than 12 bytes. The offset in the inline slot points into this buffer.
- Transparent to operators: get_str(idx) returns a string slice regardless of whether the string is inline or overflow.

### Functions

**Vector::new**
- Input: DataType, capacity (usize)
- Processing: allocate the appropriate VectorData variant with the given capacity. Allocate validity bitmap with all bits set (all valid). Set len to 0.
- Output: Vector instance

**Vector::with_values_i64**
- Input: vector of i64 values
- Processing: create VectorData::Int64 with an AlignedVec containing the values. Set validity to all-valid. Set len to values length.
- Output: Vector instance

**Vector::with_values_f64**
- Input: vector of f64 values
- Processing: same as with_values_i64 but for Float64
- Output: Vector instance

**Vector::with_values_str**
- Input: vector of String values
- Processing: build Arrow string layout — compute offsets (cumulative byte lengths), concatenate all strings into data buffer. Set validity to all-valid.
- Output: Vector instance

**Vector::len**
- Input: reference to self
- Output: usize — number of elements

**Vector::is_null**
- Input: reference to self, index (usize)
- Processing: check bit at position `index` in the validity bitmap. Bit clear = null.
- Output: bool — true if the value at index is null

**Vector::set_null**
- Input: mutable reference to self, index (usize)
- Processing: clear the bit at position `index` in the validity bitmap
- Output: none

**Vector::get_value**
- Input: reference to self, index (usize)
- Processing: check validity — if null, return Value::Null. Otherwise, extract the value from the VectorData at the given index and wrap it in the appropriate Value variant. This is the slow path (involves boxing); use typed slice access for tight loops.
- Output: Value

**Vector::data_type**
- Input: reference to self
- Processing: pattern-match on VectorData variant to determine the DataType
- Output: DataType

**Vector::as_i64_slice**
- Input: reference to self
- Processing: if VectorData is Int64, return a reference to the underlying AlignedVec as a slice. Otherwise return None. Zero-copy access — no allocation.
- Output: Option containing i64 slice reference

**Vector::as_f64_slice**
- Input: reference to self
- Processing: same as as_i64_slice but for Float64
- Output: Option containing f64 slice reference

**Vector::filter**
- Input: reference to self, SelectionVector reference
- Processing: create a new Vector containing only the values at the indices specified in the SelectionVector. Copy values from the original to the new vector in order. Copy validity bits correspondingly.
- Output: new Vector (compacted)

**Vector::constant**
- Input: Value, length (usize)
- Processing: create a ConstantVector that returns the same value for every index. Stores the value once, not length times.
- Output: Vector with VectorType::Constant

**SelectionVector::all**
- Input: length (usize)
- Processing: create indices [0, 1, 2, ..., length-1]
- Output: SelectionVector

**SelectionVector::from_bitmap**
- Input: Bitmap reference
- Processing: iterate all bit positions. Collect indices where the bit is set into the indices vector.
- Output: SelectionVector

**SelectionVector::intersect**
- Input: reference to self, reference to another SelectionVector
- Processing: since both indices vectors are sorted, merge-intersect them — walk both in parallel, collect indices present in both.
- Output: new SelectionVector (intersection)

**SelectionVector::union**
- Input: reference to self, reference to another SelectionVector
- Processing: merge-union the two sorted indices vectors — collect all unique indices from both.
- Output: new SelectionVector (union)

**SelectionVector::len**
- Input: reference to self
- Output: usize — number of selected indices

**SelectionVector::is_empty**
- Input: reference to self
- Output: bool

**DataChunk::new**
- Input: vector of Vectors
- Processing: set len to the first vector's len (all must be equal). Set selection to None.
- Output: DataChunk instance

**DataChunk::column**
- Input: reference to self, column index (usize)
- Output: immutable reference to the Vector at that index

**DataChunk::column_mut**
- Input: mutable reference to self, column index (usize)
- Output: mutable reference to the Vector at that index

**DataChunk::num_columns**
- Input: reference to self
- Output: usize

**DataChunk::len**
- Input: reference to self
- Processing: if selection is present, return selection.len(). Otherwise return the underlying vector len.
- Output: usize — logical row count

**DataChunk::physical_len**
- Input: reference to self
- Processing: return the underlying vector len, ignoring any selection
- Output: usize

**DataChunk::project**
- Input: reference to self, slice of column indices
- Processing: create a new DataChunk containing only the Vectors at the specified indices. Copy the selection vector if present.
- Output: new DataChunk with projected columns

**DataChunk::append**
- Input: mutable reference to self, reference to another DataChunk
- Processing: for each column, append the other chunk's vector data to this chunk's vector. Both must have the same number of columns. If either has a selection, compact both first.
- Output: none (modifies self)

**DataChunk::compact**
- Input: mutable reference to self
- Processing: if a selection vector is present, apply it — for each column, call Vector::filter with the selection. Replace columns with the filtered versions. Clear the selection. Update len. If no selection, this is a no-op.
- Output: none (modifies self)

**DataChunk::set_selection**
- Input: mutable reference to self, SelectionVector
- Processing: store the selection vector. Update len to selection.len().
- Output: none

---

## src/execution/pipeline.rs [new]

**Purpose**: Push-based pipeline executor, the PhysicalOperator trait, and runtime statistics infrastructure. Pipelines are chains of operators where data flows from source through transformations to a sink.

### Enums

**Partitioning** — How data is distributed across threads.
- Unknown: partitioning is not known
- SinglePartition: all data in one partition (no parallelism)
- HashPartitioned: data is hash-partitioned on the specified column indices

**SortOrder** — Direction for ORDER BY.
- Asc: ascending, nulls last
- Desc: descending, nulls last
- AscNullsFirst: ascending, nulls first
- DescNullsLast: descending, nulls last (explicit)

### Structs

**PhysicalProperties** — Declares what guarantees an operator's output provides (Calcite-inspired). Used by the planner to skip redundant sorts and choose join algorithms.
- sort_order (vector of (usize, SortOrder) pairs): output sort guarantee — lists column indices and their sort direction. Empty means unsorted.
- partitioning (Partitioning): how the output is distributed
- estimated_cardinality (optional u64): estimated number of output rows

**RuntimeStats** — Per-operator statistics collected during execution, fed to the AdaptiveController for runtime plan mutations.
- rows_in (u64): total rows received as input
- rows_out (u64): total rows produced as output
- bytes_processed (u64): total bytes processed
- elapsed_ns (u64): wall-clock nanoseconds spent in this operator
- peak_memory (usize): maximum memory used at any point

### Traits

**PhysicalOperator** — Interface that all physical operators implement. Must be Send (for cross-thread morsel processing).

- **init**: called once before execution to initialize internal state (e.g., preload zone maps, allocate hash table). Input: mutable self. Output: Result with unit.

- **execute**: push-based — receives an input DataChunk (or None for source operators), processes it, and produces an output DataChunk. Returns None when this operator has no more output for this input. Input: mutable self, optional DataChunk. Output: Result containing optional DataChunk.

- **finalize**: called after all input has been consumed. Operators that buffer data (aggregates, sorts, joins) emit their final results here. Input: mutable self. Output: Result containing optional DataChunk.

- **output_schema**: returns the names and types of this operator's output columns. Input: reference to self. Output: vector of (String, DataType) pairs.

- **output_properties**: returns the physical properties (sort order, partitioning, cardinality) of this operator's output. The planner uses this to avoid inserting redundant Sort operators. Input: reference to self. Output: PhysicalProperties.

- **runtime_stats**: returns the operator's collected RuntimeStats. Input: reference to self. Output: reference to RuntimeStats.

**Sink** — Terminal consumer of pipeline output. Must be Send.

- **consume**: receives a DataChunk from the pipeline. Input: mutable self, DataChunk. Output: Result with unit.
- **finalize**: called when all data has been consumed. Input: mutable self. Output: Result with unit.

### Structs (continued)

**Pipeline** — A chain of operators ending in a sink.
- operators (vector of boxed PhysicalOperators): the operator chain, first element is the source
- sink (boxed Sink): terminal consumer (e.g., ResultCollector, or another pipeline's build side)

**PipelineExecutor** — Orchestrates execution of multiple pipelines with parallelism.
- pipelines (vector of Pipelines): all pipelines to execute. Multiple pipelines arise from pipeline breakers (joins, sorts).
- thread_pool (rayon ThreadPool): worker threads for morsel-driven parallelism

### Functions

**Pipeline::new**
- Input: vector of boxed PhysicalOperators, boxed Sink
- Processing: store operators and sink
- Output: Pipeline instance

**Pipeline::execute**
- Input: mutable reference to self
- Processing: call init() on all operators. Drive the source operator (first in chain) by repeatedly calling execute(None) to get morsels. Pass each morsel through the remaining operators in sequence. Feed final output to the sink via consume(). When source returns None, call finalize() on each operator (may produce additional output for buffering operators). Call finalize() on the sink.
- Output: Result with unit

**Pipeline::execute_morsel**
- Input: mutable reference to self, DataChunk (one morsel)
- Processing: pass the morsel through each operator in the chain via execute(Some(chunk)). Feed the final output to the sink. Used by the parallel executor — each worker thread processes one morsel independently.
- Output: Result with unit

**PipelineExecutor::new**
- Input: vector of Pipelines, parallelism level (usize = number of worker threads)
- Processing: create a rayon ThreadPool with the specified number of threads. Store pipelines.
- Output: PipelineExecutor instance

**PipelineExecutor::execute_all**
- Input: mutable reference to self
- Processing: execute pipelines in dependency order (e.g., build side of a join must complete before probe side starts). For each pipeline, use the MorselScheduler to divide work into morsels. Dispatch morsels to worker threads via the rayon pool. Each thread processes its morsel through the pipeline independently, writing to thread-local sinks. After all morsels complete, merge thread-local results.
- Output: Result containing vector of DataChunks (the final query result)

**PipelineExecutor::execute_pipeline**
- Input: mutable reference to self, pipeline index (usize)
- Processing: execute a single pipeline with morsel-driven parallelism. Split the source's row groups into morsels. Workers grab morsels atomically (fetch-and-add on the scheduler). Each morsel flows through the operator chain independently.
- Output: Result with unit

---

## src/execution/scheduler.rs [new]

**Purpose**: Morsel-driven work scheduler. Divides row groups into fixed-size morsels (default 10K rows) and distributes them to worker threads via atomic counters (work-stealing pattern).

### Structs

**Morsel** — One unit of work: a contiguous slice of rows from a single row group.
- row_group_id (u64): which row group this morsel comes from
- offset (u64): starting row index within the row group
- count (u64): number of rows in this morsel

**MorselScheduler** — Distributes morsels to worker threads.
- row_groups (vector of RowGroupMetadata): all row groups to scan
- morsel_size (usize): default 10240 (10K rows). Tuned so that a morsel's column data fits in L2 cache.
- next_morsel (AtomicUsize): global counter — threads atomically fetch-and-add to grab the next morsel without locks

### Functions

**MorselScheduler::new**
- Input: vector of RowGroupMetadata, morsel_size (usize)
- Processing: precompute the total number of morsels across all row groups (sum of ceil(rg.row_count / morsel_size) for each row group). Initialize next_morsel to 0.
- Output: MorselScheduler instance

**MorselScheduler::next_morsel**
- Input: reference to self (uses atomic internally, so no &mut needed)
- Processing: atomically fetch-and-increment next_morsel. Map the global morsel index to a specific (row_group_id, offset, count) by walking the row_groups list. If the index exceeds total morsels, return None (all work done).
- Output: Option containing Morsel, or None if all morsels have been claimed

**MorselScheduler::total_morsels**
- Input: reference to self
- Processing: return the precomputed total morsel count
- Output: usize

**MorselScheduler::reset**
- Input: reference to self
- Processing: reset next_morsel to 0 for re-execution
- Output: none

---

## src/execution/hash_table.rs [new]

**Purpose**: Custom open-addressing hash table optimized for hash joins and hash aggregations. Avoids per-key heap allocation by inlining keys into fixed-width slots. Uses xxHash3 or CRC32c for vectorized hashing.

### Enums

**HashFunction** — Which hash function to use.
- XxHash3: fast general-purpose hash, good distribution, SIMD-friendly
- Crc32c: hardware-accelerated on x86 (SSE4.2), extremely fast for short keys

### Structs

**CustomHashTable** — Open-addressing hash table with linear probing and inline key storage.
- entries (AlignedVec of u8): flat memory buffer. Each slot is laid out as: [hash: 8 bytes | key: key_size bytes | payload: payload_size bytes]. Slots are contiguous in memory for cache-friendly probing.
- capacity (usize): total number of slots, always a power of 2 for fast modulo via bitmask
- count (usize): number of occupied slots
- key_size (usize): fixed number of bytes per key inline slot. Determined at construction based on the GROUP BY / join key types.
- payload_size (usize): fixed number of bytes per payload slot. For aggregation: accumulator state. For joins: build-side row data.
- hash_fn (HashFunction): which hash function to use

**Design rationale**: Standard HashMap allocates a heap object per entry (key Vec, value Vec). For hash joins/aggregates processing millions of groups, this creates massive allocation overhead. The custom table stores everything in one flat buffer — each slot is key_size + payload_size + 8 bytes, packed contiguously. Linear probing is cache-friendly because consecutive probes hit consecutive cache lines. Variable-length keys (strings) store a hash + prefix inline for fast rejection; the full key goes in a separate overflow buffer and is only checked on hash+prefix collision.

### Functions

**CustomHashTable::new**
- Input: key_size (usize), payload_size (usize), initial_capacity (usize)
- Processing: round initial_capacity up to the next power of 2. Allocate entries buffer of capacity × (8 + key_size + payload_size) bytes, zero-initialized. Zero hash = empty slot sentinel.
- Output: CustomHashTable instance

**CustomHashTable::insert**
- Input: mutable reference to self, hash (u64), key (byte slice), payload (byte slice)
- Processing: compute slot index = hash & (capacity - 1). Linear probe: if slot is empty (hash == 0), write hash+key+payload, increment count, return pointer to payload area. If slot has same hash and key matches, return pointer to existing payload (for in-place accumulator update). If slot is occupied with different key, advance to next slot. If load factor exceeds 0.7, trigger resize first.
- Output: mutable raw pointer to the payload bytes of the (new or existing) slot

**CustomHashTable::probe**
- Input: reference to self, hash (u64), key (byte slice)
- Processing: compute slot index. Linear probe until finding a matching slot (same hash AND same key bytes) or an empty slot (key not present).
- Output: Option containing byte slice reference to the payload, or None if not found

**CustomHashTable::probe_vectorized**
- Input: reference to self, slice of hashes (u64), slice of key byte slices
- Processing: for each (hash, key) pair, perform a probe. SIMD optimization: load 4-8 hash values from consecutive slots simultaneously and compare against the target hash using SIMD compare instructions. This reduces branch mispredictions for large tables.
- Output: vector of Option containing byte slice references

**CustomHashTable::resize**
- Input: mutable reference to self
- Processing: allocate a new entries buffer with 2× capacity. Iterate all occupied slots in the old buffer. For each, recompute its slot index in the new buffer (same hash, new mask) and insert. Free the old buffer.
- Output: none

**CustomHashTable::iter**
- Input: reference to self
- Processing: return an iterator that walks through the entries buffer, yielding occupied slots (where hash != 0)
- Output: HashTableIter (yields (hash, key_slice, payload_slice) tuples)

**CustomHashTable::memory_usage**
- Input: reference to self
- Processing: return capacity × slot_size (the total allocation)
- Output: usize in bytes

---

## src/execution/adaptive.rs [new]

**Purpose**: Adaptive Query Execution controller (Spark-inspired). Monitors RuntimeStats from each operator during execution and triggers plan mutations when runtime conditions differ from planner estimates.

### Enums

**AdaptiveTrigger** — Conditions that cause runtime plan changes.
- HashJoinSpill: hash join build side exceeds threshold_bytes → fall back to grace hash join (partition to disk) or sort-merge join
- JoinTypeSwitch: actual cardinality ratio differs from estimate by more than cardinality_ratio → switch join algorithm at runtime
- PartitionCoalesce: morsels have fewer than min_morsel_rows → merge under-utilized morsels to reduce scheduling overhead
- AqpEarlyStop: progressive AQP result meets accuracy_target → stop scanning remaining row groups
- AggregateSpill: aggregate hash table exceeds threshold_bytes → switch to hybrid hash GROUP BY (partition to disk, process each bucket independently)

### Structs

**AdaptiveController** — Monitors operators and triggers plan mutations.
- memory_budget (usize): total memory allowed for the query
- stats (vector of RuntimeStats): per-operator stats, updated after each morsel
- triggers (vector of AdaptiveTrigger): conditions to check

### Functions

**AdaptiveController::new**
- Input: memory_budget (usize), list of AdaptiveTriggers
- Processing: store budget and triggers, initialize empty stats vector
- Output: AdaptiveController instance

**AdaptiveController::check_triggers**
- Input: mutable reference to self, operator index (usize), RuntimeStats for that operator
- Processing: for each trigger, check if the condition is met (e.g., hash table memory > threshold). If triggered, return the appropriate plan mutation (e.g., "switch hash join to sort-merge join for operator X").
- Output: Option containing a PlanMutation enum describing what to change

**AdaptiveController::update_stats**
- Input: mutable reference to self, operator index, RuntimeStats
- Processing: store/update the stats for the given operator
- Output: none

---

## src/execution/result_cache.rs [new]

**Purpose**: Caches query results keyed by (query_hash, table_version). If the same query is run again and no data has changed, the cached result is returned instantly.

### Structs

**ResultCache** — LRU cache of query results.
- entries (LinkedHashMap of CacheKey to QueryResult): ordered by last access for LRU eviction
- max_bytes (usize): memory budget for the cache (from config.result_cache_size)
- current_bytes (usize): approximate memory used by cached results

**CacheKey** — Composite key for cache lookup.
- query_hash (u64): hash of the normalized SQL string (ignoring whitespace, case)
- table_versions (vector of (String, u64) pairs): table name + the latest row_group_id at query time. If any table has gained/lost row groups since, the cache entry is stale.

### Functions

**ResultCache::new**
- Input: max_bytes (usize)
- Processing: initialize empty LinkedHashMap, set current_bytes to 0. If max_bytes is 0, caching is disabled.
- Output: ResultCache instance

**ResultCache::get**
- Input: reference to self, CacheKey reference
- Processing: look up the key in the map. If found, verify that table_versions still match the current catalog state (the caller must pass current versions). If versions match, return the cached QueryResult (with cached=true flag). If stale, evict the entry.
- Output: Option containing reference to QueryResult

**ResultCache::put**
- Input: mutable reference to self, CacheKey, QueryResult
- Processing: compute the approximate memory size of the result (row_count × average row size). If adding it would exceed max_bytes, evict LRU entries until there's room. Insert the entry. Update current_bytes.
- Output: none

**ResultCache::invalidate_table**
- Input: mutable reference to self, table name
- Processing: scan all cache entries. Remove any whose table_versions include the given table name. Called when a table is modified (INSERT, UPDATE, DELETE).
- Output: none

---

## src/execution/operators/mod.rs [new]

**Purpose**: Operator module root. Declares sub-modules for all physical operators.

**Sub-modules declared**: scan, index_scan, filter, project, aggregate, hash_join, sort_merge_join, nested_loop_join, sort, limit, top_n, window.

---

## src/execution/operators/scan.rs [new]

**Purpose**: Sequential scan operator — reads row groups from storage, applies zone map / bloom filter / sparse index skipping, handles deletion vectors, and supports late materialization and partial aggregation pushdown.

### Structs

**SeqScanOperator** — Source operator that reads column data from row groups.
- reader (ColumnPageReader): for reading column data from pages
- row_groups (vector of RowGroupMetadata): all row groups to scan (from catalog snapshot)
- current_rg (usize): index into row_groups of the row group currently being scanned
- columns_needed (vector of usize): column indices to read (from projection pushdown)
- deletion_vectors (HashMap of u64 to DeletionVector): cached deletion vectors keyed by row_group_id
- zone_map_predicate (optional PredicateExpr): predicate used for row group skipping via zone maps
- bloom_join_filter (optional BloomFilter): bloom filter pushed down from a hash join operator for row group pre-filtering

### Functions

**SeqScanOperator (init)**
- Input: mutable self
- Processing: preload zone maps for all row groups. For each row group, check the zone map predicate — if the predicate's value falls outside the column's [min, max] range, mark the row group as skipped. Also check the bloom filter (if pushed from a join) against each row group's bloom filter — if no overlap, skip. If the table has a sort key and the predicate is on the sort key column, binary search the sparse index for the specific granules to read, skipping the rest. Load deletion vectors for non-skipped row groups.
- Output: Result with unit

**SeqScanOperator (execute)**
- Input: mutable self, None (source operator, no input)
- Processing: read the next morsel (VECTOR_SIZE rows) from the current row group. For each column in columns_needed, call reader.read_column_vectorized to get an Arrow-compatible Vector. Assemble a DataChunk. If the row group has a deletion vector, convert it to a SelectionVector and attach to the chunk. Advance the offset within the row group. When the current row group is exhausted, advance to the next non-skipped row group. If morsel-aware I/O prefetch is enabled, issue posix_fadvise(WILLNEED) for the next morsel's pages before returning the current morsel.
- Output: Result containing optional DataChunk — Some with data, or None when all row groups are exhausted

**SeqScanOperator (finalize)**
- Output: None (source operators have nothing to finalize)

**SeqScanOperator::can_skip_row_group**
- Input: RowGroupMetadata reference, PredicateExpr reference
- Processing: for each column referenced in the predicate, check the zone map (min/max). For equality predicates: if target value < min or target value > max, skip. For range predicates: if range doesn't overlap [min, max], skip. For IS NULL: if null_count == 0, skip. Also check bloom filter if available — probe the bloom filter for the predicate value, skip if definitely absent.
- Output: bool — true if the row group can be skipped

**SeqScanOperator::set_bloom_filter**
- Input: mutable reference to self, BloomFilter
- Processing: store the bloom filter. During init, it will be used to pre-filter row groups — probe each row group's own bloom filter against the join filter. Row groups with no overlap are skipped entirely.
- Output: none

**Late materialization**: when columns_needed includes both filter columns and output columns, the scan reads filter columns first, evaluates the predicate to get a SelectionVector, then reads remaining output columns only for the passing rows. This avoids reading wide output columns for rows that will be filtered out.

**Partial aggregation pushdown**: when the planner detects a Scan → Filter → Aggregate pattern with no intervening join, it configures the scan to produce partial aggregates per row group (one partial SUM/COUNT/MIN/MAX per row group) instead of raw DataChunks. The final HashAggregate merges these partial results — dramatically reduces data volume.

---

## src/execution/operators/index_scan.rs [new]

**Purpose**: B+tree index scan for point and range lookups. Used by UPDATE and DELETE to quickly find rows matching a WHERE clause, rather than scanning all row groups.

### Structs

**IndexScanOperator** — Reads specific rows identified by an index lookup.
- reader (ColumnPageReader): for reading column data
- index_results (vector of (u64, u64) pairs): (row_group_id, row_offset) pairs from the index lookup
- current_pos (usize): position in index_results being processed
- columns_needed (vector of usize): columns to read

### Functions

**IndexScanOperator (execute)**
- Input: mutable self, None
- Processing: read the next batch of (row_group_id, row_offset) pairs from index_results. For each, read the specified columns at the given row offset. Assemble a DataChunk. Advance current_pos.
- Output: Result containing optional DataChunk

---

## src/execution/operators/filter.rs [new]

**Purpose**: Evaluates a predicate expression against each row in a DataChunk, producing a SelectionVector of rows that pass the filter.

### Structs

**FilterOperator** — Filters rows based on a predicate.
- predicate (PredicateExpr): the filter condition

### Functions

**FilterOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: call evaluate_predicate_vectorized on the chunk. This produces a SelectionVector of passing row indices. Attach the SelectionVector to the chunk (intersecting with any existing selection). If no rows pass, return an empty chunk.
- Output: Result containing optional DataChunk (filtered)

**evaluate_predicate_vectorized**
- Input: PredicateExpr reference, DataChunk reference
- Processing: evaluate the predicate on entire vectors rather than row-by-row. For a comparison like `col = 42`: get the column's Vector, compare each element against the constant 42, produce a bitmap of matches, convert to SelectionVector. For AND: intersect the SelectionVectors of sub-predicates. For OR: union them. For NOT: invert. This vectorized approach is 5-10x faster than row-at-a-time evaluation due to better branch prediction and SIMD-friendly memory access.
- Output: SelectionVector

---

## src/execution/operators/project.rs [new]

**Purpose**: Column projection and expression evaluation. Selects output columns and evaluates computed expressions (arithmetic, function calls, CASE, CAST).

### Enums

**Expression** — A computable expression in the physical plan.
- ColumnRef(usize): reference to an input column by index — no computation, just pass through
- Constant(Value): a literal value — produces a ConstantVector
- BinaryOp: operator (Add/Sub/Mul/Div/Mod/Eq/Neq/Lt/Gt/Le/Ge/And/Or) applied to two sub-expressions
- UnaryOp: operator (Not/Negate/IsNull/IsNotNull) applied to one sub-expression
- Function: named function call with argument expressions (e.g., UPPER(col), SQRT(col), COALESCE(a, b))
- Cast: type conversion of a sub-expression to a target DataType
- Case: CASE WHEN ... THEN ... ELSE ... END — list of (condition, result) pairs plus optional else

### Structs

**ProjectOperator** — Evaluates expressions to produce output columns.
- expressions (vector of Expression): one per output column
- output_names (vector of String): column names for the output

### Functions

**ProjectOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: for each expression, call evaluate_expression to produce an output Vector. Assemble the output Vectors into a new DataChunk with the projected column names.
- Output: Result containing optional DataChunk

**evaluate_expression**
- Input: Expression reference, DataChunk reference
- Processing: recursive evaluation. ColumnRef: return the referenced column Vector directly (zero-copy). Constant: create a ConstantVector. BinaryOp: evaluate left and right sub-expressions, then apply the operator element-wise across the two result Vectors (e.g., for Add on Int64: zip the two i64 slices and add). UnaryOp: evaluate operand, apply operator per element. Function: look up the function by name in the function registry, call it with the evaluated argument Vectors. Cast: evaluate the sub-expression, then convert each element to the target type. Case: evaluate conditions in order, for each row pick the first condition that's true, use the corresponding result.
- Output: Result containing a Vector (the evaluated column)

---

## src/execution/operators/aggregate.rs [new]

**Purpose**: Hash aggregate and streaming aggregate operators. Supports standard aggregates (COUNT, SUM, AVG, MIN, MAX) and approximate aggregates (APPROX_COUNT_DISTINCT via HLL, APPROX_PERCENTILE via t-digest).

### Enums

**AggregateExpr** — Specifies which aggregate function to compute and on which column.
- Count: COUNT(*) — count all rows
- CountDistinct(usize): COUNT(DISTINCT col) — exact distinct count using a HashSet
- Sum(usize): SUM(col) — sum of numeric column
- Avg(usize): AVG(col) — average (tracks sum and count internally)
- Min(usize): MIN(col) — minimum value
- Max(usize): MAX(col) — maximum value
- ApproxCountDistinct(usize): APPROX_COUNT_DISTINCT(col) — uses HLL sketch
- ApproxPercentile(usize, f64): APPROX_PERCENTILE(col, quantile) — uses t-digest

**AccumulatorState** — Internal state for one aggregate function within one group.
- Count(u64): running count
- Sum(f64): running sum
- Avg: compound state with sum (f64) and count (u64)
- Min(Value): current minimum
- Max(Value): current maximum
- Hll(HllSketch): HyperLogLog sketch for approximate distinct count
- TDigest(TDigest): t-Digest for approximate percentiles

### Structs

**HashAggregateOperator** — Groups rows by key columns and computes aggregates using the custom hash table.
- group_by (vector of usize): column indices for GROUP BY keys
- aggregates (vector of AggregateExpr): which aggregates to compute
- hash_table (CustomHashTable): maps serialized group keys to AccumulatorState arrays. Open addressing, inline keys — no per-group heap allocation.

### Functions

**HashAggregateOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: for each row in the chunk (respecting SelectionVector): serialize the GROUP BY key columns into a byte slice. Hash the key via xxHash3. Probe the hash table — if the group exists, get a pointer to its AccumulatorStates. If new, insert with initialized accumulators. Update each accumulator with the row's aggregate column value. Return None (still accumulating — the operator is a pipeline breaker).
- Output: Result containing None (buffering mode)

**HashAggregateOperator (finalize)**
- Input: mutable self
- Processing: iterate all occupied slots in the hash table. For each group: deserialize the key bytes back to Values, extract final results from each AccumulatorState (e.g., Avg → sum/count). Produce output DataChunks with group key columns + aggregate result columns.
- Output: Result containing optional DataChunk (the aggregated results)

**update_accumulator**
- Input: mutable AccumulatorState reference, Value reference
- Processing: match on the state type. Count: increment by 1. Sum: add value as f64. Avg: add to sum, increment count. Min: if value < current, replace. Max: if value > current, replace. Hll: add value's hash. TDigest: add value as f64.
- Output: none

**merge_accumulators**
- Input: mutable AccumulatorState (target), AccumulatorState reference (source)
- Processing: merge source into target. Count: add. Sum: add. Avg: add sums, add counts. Min: take smaller. Max: take larger. Hll: merge sketches. TDigest: merge digests. Used for parallel aggregation — each thread has local accumulators, then they're merged into the global result.
- Output: none

**Compression-aware aggregation**: the aggregate operator detects when its input is a DictionaryVector or RLE-encoded data and takes shortcuts. SUM on RLE: multiply each value by its run length and sum. COUNT on RLE: sum the run lengths. MIN/MAX on DictionaryVector: scan the dictionary entries (much smaller than the data). COUNT DISTINCT on DictionaryVector: return dictionary.len(). These shortcuts avoid decoding the full column data.

**Streaming aggregation**: when the input is pre-sorted on the GROUP BY keys (detected via PhysicalProperties from the upstream operator or the table's sort key), the operator uses a streaming approach instead of a hash table. It walks through the sorted input, switching accumulators whenever the group key changes. This uses O(1) memory regardless of group count — no hash table needed.

---

## src/execution/operators/hash_join.rs [new]

**Purpose**: Hash join operator — builds a hash table on the smaller (build) side, then probes it with each chunk from the larger (probe) side. Supports all join types.

### Enums

**JoinType** — SQL join variants.
- Inner: only matching rows
- Left: all rows from left + matching right (NULLs for non-matches)
- Right: all rows from right + matching left
- Full: all rows from both (NULLs for non-matches on either side)
- Cross: cartesian product (no condition)
- Semi: left rows where a match exists in right (no right columns in output)
- Anti: left rows where NO match exists in right

### Structs

**HashJoinOperator** — Two-phase hash join.
- join_type (JoinType): which join variant
- build_key_indices (vector of usize): column indices of join keys on the build side
- probe_key_indices (vector of usize): column indices of join keys on the probe side
- hash_table (CustomHashTable): stores build-side rows keyed by join key hash. Open addressing with inline keys and SIMD-accelerated probing.
- bloom_filter (optional BloomFilter): built during the build phase. Pushed to the probe-side scan operator so it can skip entire row groups where no join match is possible.
- build_done (bool): false during build phase, true during probe phase

### Functions

**HashJoinOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: two phases. Phase 1 (build_done=false): the input comes from the build side. Call build() to insert build rows into the hash table. Optionally add join key values to the bloom filter. Return None (accumulating). Phase 2 (build_done=true): the input comes from the probe side. Call probe() for each probe chunk. Return matched output chunks.
- Output: Result containing optional DataChunk

**build**
- Input: mutable reference to self, DataChunk
- Processing: for each row in the chunk: extract join key columns, serialize to bytes, hash via xxHash3. Insert into the hash table with the full build row as payload. If bloom_filter is active, add the hash to it.
- Output: none

**probe**
- Input: reference to self, DataChunk reference
- Processing: for each row in the probe chunk: extract join key columns, hash them, probe the hash table. If a match is found, concatenate the probe row + build row into an output row. For Inner join, only emit matches. For Left join, emit unmatched probe rows with NULL build columns. For Semi, emit the probe row once (no build columns). For Anti, emit probe rows with no match.
- Output: DataChunk (joined results)

**HashJoinOperator (finalize)**
- Input: mutable self
- Processing: for Left and Full joins: iterate the hash table for build rows that were never matched. Emit them with NULL probe columns (Full) or do nothing (Left — unmatched probe rows already emitted). For Right join: similar but for unmatched probe rows tracked during probe phase.
- Output: Result containing optional DataChunk

---

## src/execution/operators/sort_merge_join.rs [new]

**Purpose**: Sort-merge join — merges two pre-sorted inputs on their join keys. Preferred by the planner when both inputs are already sorted on the join key (detected via PhysicalProperties), avoiding the cost of building a hash table.

### Structs

**SortMergeJoinOperator** — Merge-joins two sorted streams.
- join_type (JoinType): which join variant
- left_key (vector of usize): join key column indices for left side
- right_key (vector of usize): join key column indices for right side
- left_buffer (vector of DataChunk): buffered sorted left input
- right_buffer (vector of DataChunk): buffered sorted right input

### Functions

**SortMergeJoinOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: buffer chunks from both sides. The pipeline executor ensures left chunks arrive before right chunks (or the operator tracks which side each chunk comes from).
- Output: None (buffering)

**SortMergeJoinOperator (finalize)**
- Input: mutable self
- Processing: walk both sorted streams simultaneously with two cursors. Compare current left key vs current right key. If equal, emit the joined row and advance both (handling duplicates by tracking group boundaries). If left < right, advance left (emit with NULLs for Left/Full joins). If right < left, advance right (emit with NULLs for Right/Full joins). Continue until both streams are exhausted.
- Output: Result containing optional DataChunk

---

## src/execution/operators/nested_loop_join.rs [new]

**Purpose**: Nested-loop join — fallback for cross joins and theta joins (non-equi conditions). O(N×M) complexity, only used for small inputs or when no equi-condition exists.

### Structs

**NestedLoopJoinOperator** — Cross-product with optional filter.
- join_type (JoinType): which join variant
- condition (optional PredicateExpr): theta join condition (evaluated per row pair)
- build_chunks (vector of DataChunk): collected build-side data

### Functions

**NestedLoopJoinOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: Phase 1: collect build-side chunks. Phase 2: for each probe chunk, cross it with every build chunk. For each (probe_row, build_row) pair, evaluate the condition (if any). If the condition passes (or no condition for cross join), emit the combined row.
- Output: Result containing optional DataChunk

**NestedLoopJoinOperator (finalize)**
- Processing: for outer join types, emit unmatched rows with NULLs.
- Output: Result containing optional DataChunk

---

## src/execution/operators/sort.rs [new]

**Purpose**: Sort operator — in-memory sort with fallback to external merge sort when data exceeds memory limits. Pipeline breaker (must collect all input before producing output).

### Structs

**SortOperator** — Sorts input by specified keys.
- sort_keys (vector of (usize, SortOrder) pairs): column index and direction for each sort key
- collected (vector of DataChunk): buffered input chunks
- memory_limit (usize): maximum memory for in-memory sort before spilling to disk
- temp_pages (vector of PageId): pages used for external sort spill runs

### Functions

**SortOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: append the chunk to collected. Estimate total memory usage. If memory exceeds memory_limit, sort the current collected chunks in memory, write the sorted run to temp pages (via buffer manager), and clear collected. This creates spill files for later merge.
- Output: None (buffering)

**SortOperator (finalize)**
- Input: mutable self
- Processing: if no spilling occurred: sort all collected chunks in memory using the sort keys. Emit sorted DataChunks. If spilling occurred: sort the remaining in-memory data as one more run. Perform a k-way merge across all spill runs + the in-memory run. Read from temp pages and in-memory data simultaneously, merge-sort them, emit sorted DataChunks. Free temp pages when done.
- Output: Result containing optional DataChunk

**compare_rows**
- Input: two DataChunks, row index in each, sort key specifications
- Processing: for each sort key in order: extract the values from both rows at the key's column index. Compare using Value::compare. If Asc, use natural ordering. If Desc, reverse. If values are equal, move to the next sort key. NullsFirst/NullsLast determines null placement.
- Output: Ordering (Less, Equal, Greater)

---

## src/execution/operators/limit.rs [new]

**Purpose**: LIMIT and OFFSET operator — skips the first `offset` rows, then emits up to `limit` rows, then stops producing output.

### Structs

**LimitOperator**
- limit (u64): maximum rows to emit
- offset (u64): rows to skip before emitting
- rows_seen (u64): counter of total rows received so far
- rows_emitted (u64): counter of rows emitted so far

### Functions

**LimitOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: for each row in the chunk (respecting selection): if rows_seen < offset, increment rows_seen and skip the row. If rows_seen >= offset and rows_emitted < limit, include the row in the output and increment rows_emitted. If rows_emitted >= limit, return None for this and all future calls (done). Apply these rules via a SelectionVector on the chunk.
- Output: Result containing optional DataChunk — Some with the selected rows, or None if limit reached

---

## src/execution/operators/top_n.rs [new]

**Purpose**: Combined sort + limit optimization. Instead of sorting all data and then taking the top N, maintains a bounded min-heap of size N. Much faster than full sort for ORDER BY ... LIMIT queries on large datasets — O(rows × log N) instead of O(rows × log rows).

### Structs

**TopNOperator**
- sort_keys (vector of (usize, SortOrder) pairs): sort specification
- n (usize): number of rows to keep (= LIMIT value)
- heap (BinaryHeap of ScoredRow): bounded min-heap. ScoredRow wraps a row's Values with comparison based on sort_keys.

### Functions

**TopNOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: for each row in the chunk: if heap size < n, push the row. If heap size == n, compare the row against the heap's minimum. If the new row would rank higher, replace the minimum. This maintains the top N rows at all times without storing the full dataset.
- Output: None (accumulating)

**TopNOperator (finalize)**
- Input: mutable self
- Processing: drain the heap, sort the N rows by sort_keys (the heap doesn't maintain full sort order — it only guarantees the min). Emit the sorted top N rows as DataChunks.
- Output: Result containing optional DataChunk

---

## src/execution/operators/window.rs [new]

**Purpose**: Window function operator — computes window functions (ROW_NUMBER, RANK, LAG, LEAD, running SUM/AVG/MIN/MAX) over partitioned and ordered input. Pipeline breaker: must collect all input to compute window results.

### Enums

**WindowFunction** — Which window function to compute and on which column.
- RowNumber: assigns sequential numbers 1, 2, 3... within each partition
- Rank: assigns rank with gaps (1, 2, 2, 4...)
- DenseRank: assigns rank without gaps (1, 2, 2, 3...)
- Lag: value from a previous row. Specifies column, offset (how many rows back), and default value if no prior row exists.
- Lead: value from a subsequent row. Same parameters as Lag but forward.
- Sum(usize): running sum of a column within the window frame
- Avg(usize): running average within the window frame
- Min(usize): running minimum within the window frame
- Max(usize): running maximum within the window frame
- FirstValue(usize): first value in the window frame
- LastValue(usize): last value in the window frame
- NthValue(usize, usize): Nth value in the window frame (column index, N)

### Structs

**WindowOperator** — Computes window functions over partitioned data.
- partition_by (vector of usize): column indices to partition on (empty = whole input is one partition)
- order_by (vector of (usize, SortOrder) pairs): sort specification within each partition
- functions (vector of WindowFunction): which window functions to compute
- buffer (vector of DataChunk): collected input data

### Functions

**WindowOperator (execute)**
- Input: mutable self, input DataChunk
- Processing: append chunk to buffer. Return None (collecting all input — window functions need the full partition to compute LAG/LEAD/RANK correctly).
- Output: None

**WindowOperator (finalize)**
- Input: mutable self
- Processing: (1) concatenate all buffered chunks into one logical dataset. (2) If partition_by is non-empty, group rows by the partition key columns. (3) Within each partition, sort by order_by keys. (4) For each window function, walk through the partition and compute results: RowNumber assigns 1..N. Rank/DenseRank compare adjacent rows for ties. Lag/Lead look at offset positions. Running aggregates (Sum/Avg/Min/Max) use the specified frame (default: UNBOUNDED PRECEDING to CURRENT ROW). (5) Append the computed window function results as new columns to the existing data. (6) Emit the augmented DataChunks.
- Output: Result containing optional DataChunk

---

## src/query/ast.rs [major expansion]

**Purpose**: Abstract Syntax Tree node definitions for all SQL statements. The parser produces these AST nodes, which are then consumed by the binder for name/type resolution.

### Enums

**Statement** — Top-level SQL statement.
- Select(SelectStmt): a SELECT query
- Insert(InsertStmt): INSERT INTO ... VALUES / SELECT
- Update(UpdateStmt): UPDATE ... SET ... WHERE
- Delete(DeleteStmt): DELETE FROM ... WHERE
- CreateTable(CreateTableStmt): CREATE TABLE ...
- DropTable(DropTableStmt): DROP TABLE ...
- AlterTable(AlterTableStmt): ALTER TABLE ... ADD/DROP/RENAME COLUMN
- Set(SetStmt): SET variable = value (e.g., SET aqp_mode = 'fast')
- Begin: BEGIN TRANSACTION
- Commit: COMMIT
- Rollback: ROLLBACK
- Explain(boxed Statement): EXPLAIN or EXPLAIN ANALYZE wrapping another statement

**SelectExpr** — One item in the SELECT column list.
- Star: SELECT * — all columns
- Expression(Expression, optional String alias): a computed expression with optional AS alias

**TableRef** — A table reference in the FROM clause.
- Table: a named table with optional alias (e.g., FROM events e)
- Subquery: a parenthesized SELECT with a mandatory alias (e.g., FROM (SELECT ...) AS sub)
- Cte: reference to a CTE defined in the WITH clause

**JoinCondition** — How two tables are joined.
- On(PredicateExpr): explicit ON condition (e.g., ON a.id = b.id)
- Using(vector of String): USING clause with column names (e.g., USING (user_id))
- Natural: NATURAL JOIN — implicit match on all same-named columns

**InsertSource** — Where INSERT rows come from.
- Values: literal value lists (e.g., VALUES (1, 'a'), (2, 'b'))
- Select: results of a subquery (e.g., INSERT INTO ... SELECT ...)

**AlterAction** — What ALTER TABLE does.
- AddColumn(ColumnDef): add a new column with type and optional default
- DropColumn(String): remove a column by name
- RenameColumn: rename old name to new name

**SetOp** — Set operations between two SELECT queries.
- Union: combine results, deduplicate
- UnionAll: combine results, keep duplicates
- Intersect: only rows present in both
- Except: rows in first but not second

**NullsOrder** — Where NULLs sort.
- First: NULLs before non-null values
- Last: NULLs after non-null values

### Structs

**SelectStmt** — A complete SELECT query.
- with (optional vector of CteClause): WITH ... AS common table expressions
- columns (vector of SelectExpr): the SELECT list
- from (vector of TableRef): FROM clause tables
- joins (vector of JoinClause): JOIN clauses
- filter (optional PredicateExpr): WHERE condition
- group_by (vector of Expression): GROUP BY expressions
- having (optional PredicateExpr): HAVING condition (post-aggregation filter)
- order_by (vector of OrderByExpr): ORDER BY specifications
- limit (optional u64): LIMIT count
- offset (optional u64): OFFSET count
- set_op (optional tuple of SetOp and boxed SelectStmt): UNION/INTERSECT/EXCEPT with another query
- accuracy (optional f64): WITHIN clause for AQP (e.g., WITHIN 0.95 means 95% accuracy target)

**CteClause** — One CTE in a WITH clause.
- name (String): CTE name
- columns (optional vector of String): explicit column names (e.g., WITH cte(a, b) AS ...)
- query (boxed SelectStmt): the CTE's defining query

**JoinClause** — A single JOIN operation.
- join_type (JoinType): Inner/Left/Right/Full/Cross
- table (TableRef): the table to join
- condition (JoinCondition): ON/USING/NATURAL

**InsertStmt** — INSERT statement.
- table (String): target table name
- columns (optional vector of String): explicit column list (if omitted, all columns in order)
- source (InsertSource): VALUES or SELECT

**UpdateStmt** — UPDATE statement.
- table (String): target table
- assignments (vector of (String, Expression) pairs): SET column = expression
- filter (optional PredicateExpr): WHERE clause limiting which rows to update

**DeleteStmt** — DELETE statement.
- table (String): target table
- filter (optional PredicateExpr): WHERE clause limiting which rows to delete

**CreateTableStmt** — CREATE TABLE statement.
- name (String): table name
- columns (vector of ColumnDef): column definitions
- if_not_exists (bool): IF NOT EXISTS flag
- order_by (optional vector of String): ORDER BY key columns for ClickHouse-style sort key

**DropTableStmt** — DROP TABLE statement.
- name (String): table name
- if_exists (bool): IF EXISTS flag

**AlterTableStmt** — ALTER TABLE statement.
- table (String): table name
- action (AlterAction): what to change

**OrderByExpr** — One ORDER BY specification.
- expression (Expression): what to sort by (usually a column reference)
- order (SortOrder): Asc/Desc/AscNullsFirst/DescNullsLast
- nulls (NullsOrder): First or Last

### PredicateExpr Extensions (keep existing, add new variants)
Existing predicate expression type is extended with:
- In: checks if an expression's value is in a list of expressions
- Exists: checks if a subquery returns any rows
- Between: checks if a value falls within a range (lower AND upper bound)
- Like: string pattern matching with % and _ wildcards
- IsNull: checks if an expression is NULL
- IsNotNull: checks if an expression is not NULL

---

## src/query/parser.rs [major expansion]

**Purpose**: Recursive-descent SQL parser. Tokenizes input SQL into tokens, then parses tokens into AST nodes. Evolves the existing hand-rolled parser to support the full SQL subset.

### Enums

**Token** — Lexical tokens produced by the tokenizer. Categories:
- Keywords: Select, From, Where, GroupBy, Having, OrderBy, Limit, Offset, Insert, Into, Values, Update, Set, Delete, Create, Drop, Alter, Table, Column, Add, Join, Inner, Left, Right, Full, Outer, Cross, On, Using, Natural, And, Or, Not, In, Exists, Between, Like, Is, Null, As, Case, When, Then, Else, End, Cast, With, Union, Intersect, Except, All, Asc, Desc, Nulls, First, Last, Begin, Commit, Rollback, Explain, Within, Confidence, True, False
- Literals: Integer(i64), Float(f64), StringLit(String)
- Identifiers: Ident(String) — unquoted or quoted identifiers
- Operators: Plus, Minus, Star, Slash, Percent, Eq, Neq, Lt, Gt, Le, Ge
- Punctuation: LParen, RParen, Comma, Semicolon, Dot
- Functions: Count, Sum, Avg, Min, Max, ApproxCountDistinct, ApproxPercentile, ApproxSum
- Window: RowNumber, Rank, DenseRank, Lag, Lead, Over, Partition, By, Rows, Range, Unbounded, Preceding, Following, Current, Row

### Structs

**Parser** — Recursive-descent parser state.
- tokens (vector of Token): the tokenized input
- pos (usize): current position in the token stream

### Functions

**Parser::new**
- Input: SQL string
- Processing: call tokenize to produce a token vector, set pos to 0
- Output: Parser instance

**Parser::tokenize** (static)
- Input: SQL string
- Processing: scan the string character by character. Identify keywords (case-insensitive), string literals (single-quoted), integer and float literals, identifiers (alphanumeric + underscore), operators, and punctuation. Skip whitespace and comments (-- to end of line, /* ... */). On unrecognized character, return ParseError with position.
- Output: Result containing vector of Tokens

**Parser::parse**
- Input: mutable reference to self
- Processing: entry point. Peek at the first token to determine statement type: SELECT → parse_select, INSERT → parse_insert, UPDATE → parse_update, DELETE → parse_delete, CREATE → parse_create_table, DROP → parse_drop_table, ALTER → parse_alter_table, SET → parse_set, BEGIN/COMMIT/ROLLBACK → return the transaction control statement, EXPLAIN → parse_explain (which wraps another statement), WITH → parse_with_clause then parse_select. Return ParseError for unrecognized first token.
- Output: Result containing Statement

**parse_select**
- Input: mutable self
- Processing: parse SELECT keyword. Call parse_select_columns. If FROM, call parse_from_clause. Parse optional JOIN clauses via parse_join_clause. If WHERE, call parse_where_clause. If GROUP BY, call parse_group_by. If HAVING, call parse_having. If ORDER BY, call parse_order_by. Parse LIMIT/OFFSET via parse_limit_offset. Check for WITHIN clause (AQP accuracy target). Check for set operations (UNION/INTERSECT/EXCEPT).
- Output: Result containing SelectStmt

**parse_with_clause**
- Input: mutable self
- Processing: consume WITH keyword. Parse one or more CTE definitions: name, optional column list in parens, AS, parenthesized SELECT query. CTEs are separated by commas.
- Output: Result containing vector of CteClause

**parse_select_columns**
- Input: mutable self
- Processing: parse comma-separated list. * becomes SelectExpr::Star. Otherwise parse an expression with optional AS alias.
- Output: Result containing vector of SelectExpr

**parse_from_clause**
- Input: mutable self
- Processing: parse comma-separated table references. Each can be a table name with optional alias, or a parenthesized subquery with mandatory alias.
- Output: Result containing vector of TableRef

**parse_join_clause**
- Input: mutable self
- Processing: parse optional join keywords (INNER/LEFT/RIGHT/FULL/CROSS + JOIN). Parse the joined table. Parse ON condition, USING column list, or detect NATURAL. Can be called repeatedly for multiple joins.
- Output: Result containing vector of JoinClause

**parse_where_clause**
- Input: mutable self
- Processing: consume WHERE keyword, then call parse_predicate to parse a boolean expression
- Output: Result containing optional PredicateExpr

**parse_expression**
- Input: mutable self
- Processing: recursive-descent expression parser with operator precedence. Lowest precedence: OR. Then AND. Then NOT. Then comparisons (=, <>, <, >, <=, >=). Then addition/subtraction. Then multiplication/division/modulo. Then unary minus/NOT. Then primary expressions (literals, identifiers, function calls, parenthesized expressions, CASE WHEN, CAST). Function calls are detected when an identifier is followed by '(' — parse arguments comma-separated until ')'. CASE: parse WHEN/THEN pairs, optional ELSE, END.
- Output: Result containing Expression

**parse_predicate**
- Input: mutable self
- Processing: wraps parse_expression with additional predicate-specific parsing. Handles IN (expression list or subquery), EXISTS (subquery), BETWEEN ... AND ..., LIKE, IS NULL, IS NOT NULL. Operator precedence: OR binds loosest, then AND, then NOT, then comparison operators.
- Output: Result containing PredicateExpr

**parse_insert, parse_update, parse_delete**
- Input: mutable self
- Processing: parse the respective SQL statement syntax. INSERT: table name, optional column list, VALUES or SELECT. UPDATE: table name, SET assignments, optional WHERE. DELETE: FROM table name, optional WHERE.
- Output: Result containing the respective statement struct

**parse_create_table**
- Input: mutable self
- Processing: consume CREATE TABLE, optional IF NOT EXISTS. Parse table name. Parse column definitions in parentheses: name, data type (via parse_data_type), optional constraints (NOT NULL, DEFAULT value, ENCODING hint, COMPRESSION hint). Parse optional ORDER BY clause after the column definitions.
- Output: Result containing CreateTableStmt

**parse_drop_table, parse_alter_table**
- Input: mutable self
- Processing: standard DDL parsing. ALTER: table name, then ADD COLUMN/DROP COLUMN/RENAME COLUMN.
- Output: Result containing the respective statement struct

**parse_data_type**
- Input: mutable self
- Processing: parse SQL type names and map to DataType. INT/INTEGER → Int32. BIGINT → Int64. SMALLINT → Int16. TINYINT → Int8. FLOAT/REAL → Float32. DOUBLE → Float64. BOOL/BOOLEAN → Bool. VARCHAR(N) → Varchar with max_len. TEXT → Varchar with no max. BLOB → Blob. DATE → Date. TIMESTAMP → Timestamp. INTERVAL → Interval. DECIMAL(P,S) → Decimal with precision and scale.
- Output: Result containing DataType

**parse_window_spec**
- Input: mutable self
- Processing: consume OVER followed by parenthesized specification. Parse optional PARTITION BY column list. Parse optional ORDER BY. Parse optional frame: ROWS or RANGE, BETWEEN start AND end, where start/end can be UNBOUNDED PRECEDING, N PRECEDING, CURRENT ROW, N FOLLOWING, UNBOUNDED FOLLOWING.
- Output: Result containing WindowSpec struct

**Reuse**: existing recursive-descent structure and predicate parsing with precedence. All existing parse functions are extended rather than replaced.

---

## src/query/binder.rs [new]

**Purpose**: Name resolution and type checking. Takes raw AST nodes (which use string names) and resolves them against the catalog to produce bound nodes (which use column indices and verified types). Manages scoping for subqueries, CTEs, and JOIN aliases.

### Structs

**Binder** — Stateful name resolver.
- catalog (CatalogSnapshot): immutable catalog for table/column lookups
- scope_stack (vector of BindingScope): stack of name resolution scopes. Inner scopes (subqueries, CTEs) can shadow outer scopes.

**BindingScope** — One level of name resolution context.
- tables (HashMap of String to TableMeta): table alias → table metadata. Populated when a table is referenced in FROM or JOIN.
- columns (HashMap of String to (usize, DataType)): column name → (column index, type). Populated from the tables in scope. Ambiguous names (same column name in multiple tables) require table qualification.
- ctes (HashMap of String to BoundSelect): CTE name → its bound query result. Available for reference within the scope.

### Functions

**Binder::new**
- Input: CatalogSnapshot
- Processing: store the catalog, initialize scope_stack with one empty scope
- Output: Binder instance

**Binder::bind_statement**
- Input: mutable reference to self, Statement
- Processing: dispatch to the appropriate bind method based on statement type
- Output: Result containing BoundStatement (a type-checked, index-resolved version of the AST)

**Binder::bind_select**
- Input: mutable reference to self, SelectStmt
- Processing: (1) if WITH clause exists, bind each CTE and register it in the current scope. (2) For each table in FROM, look up in catalog and register in scope. (3) For each JOIN, look up the joined table and register. (4) Resolve all column references in SELECT, WHERE, GROUP BY, HAVING, ORDER BY against the scope — convert string column names to (table_index, column_index) pairs. (5) Type-check all expressions — verify that operators receive compatible types, function arguments have correct types, etc. (6) Verify GROUP BY / aggregate consistency (non-aggregated columns must appear in GROUP BY).
- Output: Result containing BoundSelect, or BindError with suggestions if a name can't be resolved

**Binder::bind_insert**
- Input: mutable reference to self, InsertStmt
- Processing: resolve table name against catalog. If column list is provided, resolve each column name. Validate that the number of values matches the number of columns. Type-check each value against the column's DataType.
- Output: Result containing BoundInsert

**Binder::bind_update**
- Input: mutable reference to self, UpdateStmt
- Processing: resolve table. For each assignment, resolve the column name and type-check the expression. Bind the WHERE clause if present.
- Output: Result containing BoundUpdate

**Binder::bind_delete**
- Input: mutable reference to self, DeleteStmt
- Processing: resolve table. Bind the WHERE clause if present.
- Output: Result containing BoundDelete

**Binder::resolve_column**
- Input: reference to self, column name (string)
- Processing: search the scope stack from innermost to outermost. For each scope, check the columns map. If found in exactly one table, return (table_name, column_index, DataType). If found in multiple tables, return BindError "ambiguous column reference". If not found, compute edit distance against all known column names and return BindError with suggestions (e.g., "did you mean 'user_id'?").
- Output: Result containing (String, usize, DataType)

**Binder::resolve_table**
- Input: reference to self, table name (string)
- Processing: search scopes for the table alias or name. Check CTEs first, then table aliases, then catalog.
- Output: Result containing reference to TableMeta

**Binder::type_check_expression**
- Input: reference to self, Expression reference
- Processing: recursively infer the return type. ColumnRef → look up column type. Constant → value's type. BinaryOp → compute result type from operand types (e.g., Int64 + Float64 → Float64). Function → look up function signature and validate argument types. Cast → the target type. Verify type compatibility at each node.
- Output: Result containing DataType

**Binder::push_scope / pop_scope**
- Input: mutable reference to self, BindingScope (for push)
- Processing: push a new scope onto the stack (for entering a subquery or CTE) or pop the top scope (for leaving)
- Output: none

---

## src/query/optimizer.rs [new]

**Purpose**: Logical query optimization. Takes a LogicalPlan (relational algebra tree) and applies a series of rewrite rules to produce an equivalent but more efficient plan. Rules are applied iteratively until no rule changes the plan (fixpoint).

### Enums

**LogicalPlan** — Relational algebra intermediate representation (Calcite-inspired).
- Scan: read a table. Fields: table name, column indices to read, optional filter predicate.
- Filter: apply a predicate. Fields: input plan, predicate expression.
- Project: select/compute columns. Fields: input plan, list of expressions.
- Aggregate: GROUP BY + aggregation. Fields: input plan, group-by column indices, aggregate expressions.
- Join: combine two inputs. Fields: left plan, right plan, join type, join condition.
- Sort: order rows. Fields: input plan, order-by expressions.
- Limit: restrict row count. Fields: input plan, limit count, offset count.
- Union: combine two queries. Fields: left plan, right plan, all flag (true = keep duplicates).
- Window: compute window functions. Fields: input plan, window functions, partition-by columns, order-by expressions.
- Subquery: a named sub-plan. Fields: inner plan, alias string.
- Empty: produces no rows (for queries that are trivially false).

### Traits

**OptimizationRule** — Interface for one rewrite rule.
- name: returns a human-readable name for the rule (for EXPLAIN output)
- applicable: checks if the rule can potentially transform this plan (quick check to avoid unnecessary work)
- apply: transforms the plan and returns the rewritten version. If no change is possible, returns the input unchanged.

### Structs

**Optimizer** — Applies rules to a LogicalPlan.
- rules (vector of boxed OptimizationRules): ordered list of rules to apply
- stats (CatalogSnapshot): table statistics for cardinality estimation

**Concrete rule implementations** (each implements OptimizationRule):
- PredicatePushdown: push filters below joins and projections so data is filtered as early as possible
- ProjectionPushdown: track which columns are actually needed by downstream operators and only read those from scans
- ConstantFolding: evaluate expressions with all-constant inputs at plan time (e.g., 1 + 2 → 3)
- FilterSimplification: merge cascaded AND/OR, eliminate tautologies (x OR TRUE → TRUE), eliminate contradictions (x AND FALSE → FALSE)
- JoinReorder: for multi-way joins, reorder by ascending estimated cardinality (smallest tables first to minimize intermediate result sizes)
- LimitPushdown: push LIMIT into scans when possible (e.g., SELECT * FROM t LIMIT 10 → scan only first row group)
- AqpInjection: when a query has a WITHIN accuracy clause, replace exact aggregates (COUNT DISTINCT, percentiles) with their APPROX_* equivalents
- SubqueryFlattening: convert correlated subqueries to equivalent joins (e.g., WHERE x IN (SELECT ...) → semi-join)

### Functions

**Optimizer::new**
- Input: CatalogSnapshot (for cardinality estimates)
- Processing: create the ordered list of rules: PredicatePushdown, ProjectionPushdown, ConstantFolding, FilterSimplification, JoinReorder, LimitPushdown, AqpInjection, SubqueryFlattening
- Output: Optimizer instance

**Optimizer::optimize**
- Input: reference to self, LogicalPlan
- Processing: apply each rule in order. After all rules have been applied, check if the plan changed. If yes, repeat the entire rule set (fixpoint iteration). If no rule changed the plan, return it. Limit iterations to prevent infinite loops (e.g., max 10 rounds).
- Output: Result containing the optimized LogicalPlan

**PredicatePushdown::apply**
- Input: LogicalPlan
- Processing: walk the plan tree. If a Filter node sits above a Join node, analyze the predicate's column references. Predicates that reference only left-side columns are pushed below the join to filter the left input. Predicates that reference only right-side columns are pushed to filter the right input. Predicates that reference both sides stay as the join condition.
- Output: transformed LogicalPlan

**ProjectionPushdown::apply**
- Input: LogicalPlan
- Processing: walk the plan tree top-down, tracking which columns are actually referenced by each node's parent. At Scan nodes, restrict the column list to only the columns actually needed upstream. This eliminates reading unused columns from disk.
- Output: transformed LogicalPlan

**ConstantFolding::apply**
- Input: LogicalPlan
- Processing: walk all expressions in the plan. If an expression's inputs are all constants (no column references), evaluate it at plan time and replace with the result. E.g., WHERE x > 1 + 2 becomes WHERE x > 3.
- Output: transformed LogicalPlan

**JoinReorder::apply**
- Input: LogicalPlan
- Processing: identify chains of inner joins. For each chain, estimate the cardinality of each table using catalog stats (row_count). Reorder so that the smallest table is joined first (reduces the size of intermediate hash tables). Uses a greedy heuristic, not full dynamic programming.
- Output: transformed LogicalPlan

---

## src/query/planner.rs [major refactor]

**Purpose**: Physical plan generation. Converts optimized LogicalPlan nodes into concrete PhysicalOperator instances, chooses algorithms (hash join vs sort-merge, in-memory sort vs external), and assembles operators into executable Pipelines. Uses physical property propagation to avoid redundant operations.

### Structs

**PhysicalPlanner** — Converts logical plans to physical pipelines.
- catalog (CatalogSnapshot): for table metadata and statistics
- buffer_mgr (Arc-Mutex-wrapped BufferManager): shared reference for storage access
- config (TbaConfig): configuration for memory limits, prefetch, etc.

### Functions

**PhysicalPlanner::plan**
- Input: reference to self, LogicalPlan
- Processing: first check the result cache (via query hash). If cached and still valid, return immediately. Then check if the query can be answered from metadata alone (COUNT(*)/MIN/MAX from zone maps). If not, recursively convert each LogicalPlan node to a PhysicalOperator, propagating PhysicalProperties bottom-up. Finally, call build_pipelines to split the operator tree at pipeline breakers.
- Output: Result containing vector of Pipelines

**PhysicalPlanner::plan_scan**
- Input: reference to self, table name, column indices, optional filter predicate
- Processing: look up the table in the catalog. Get all visible row groups (from the snapshot). Create a SeqScanOperator with the row groups, column indices, and filter predicate. If the table has a sort key and the filter is on a sort key column, configure the sparse index for granule-level skipping. Set up late materialization: the scan reads filter columns first, evaluates the predicate to get a SelectionVector, then reads remaining columns only for passing rows.
- Output: Result containing boxed PhysicalOperator

**PhysicalPlanner::plan_join**
- Input: reference to self, JoinType, join condition, estimated cardinalities of left and right, PhysicalProperties of left and right
- Processing: choose the join algorithm: (1) If both inputs are pre-sorted on the join key (check output_properties), use SortMergeJoin — no hash table needed. (2) If one side is much smaller than the other, use HashJoin with the smaller side as build. Build a bloom filter on the build side's join keys and push it to the probe-side scan for row group pre-filtering. (3) If the join condition is non-equi (theta join) or both sides are tiny, use NestedLoopJoin. Configure the AdaptiveController to switch join type at runtime if actual cardinalities differ from estimates.
- Output: Result containing boxed PhysicalOperator

**PhysicalPlanner::plan_aggregate**
- Input: reference to self, GROUP BY column indices, aggregate expressions, input PhysicalProperties
- Processing: check if the input is pre-sorted on the GROUP BY keys (via output_properties from the input operator). If sorted, use streaming aggregation (O(1) memory, no hash table). If not sorted, use HashAggregateOperator. Also detect partial aggregation pushdown: if the plan is Scan → Filter → Aggregate with no join, configure the scan to produce per-row-group partial aggregates instead of raw DataChunks.
- Output: Result containing boxed PhysicalOperator

**PhysicalPlanner::plan_sort**
- Input: reference to self, ORDER BY expressions, estimated input cardinality, input PhysicalProperties
- Processing: check if the input is already sorted in the required order (compare the required sort specification against the input's output_properties.sort_order). If the existing sort order satisfies the requirement, skip the Sort operator entirely. Otherwise, if estimated cardinality × row_size fits in memory, use in-memory sort. If not, configure external merge sort with spill to temp pages.
- Output: Result containing boxed PhysicalOperator (or None if sort is skipped)

**PhysicalPlanner::check_result_cache**
- Input: reference to self, query hash (u64)
- Processing: look up the hash in the ResultCache. Verify table versions haven't changed since the result was cached.
- Output: Option containing QueryResult if cache hit and still valid

**PhysicalPlanner::can_answer_from_metadata**
- Input: reference to self, LogicalPlan reference
- Processing: detect simple aggregate queries answerable from metadata alone. COUNT(*) with no filter → return sum of row_count from all row groups. MIN(col) → return the global minimum across all row groups' zone maps. MAX(col) → return the global maximum. These bypass the entire execution engine.
- Output: Option containing QueryResult if answerable from metadata

**PhysicalPlanner::estimate_cardinality**
- Input: reference to self, LogicalPlan reference
- Processing: recursive cardinality estimation. Scan → table's total_rows. Filter → total_rows × selectivity estimate (default 0.1 for equality, 0.33 for range). Join → left_card × right_card × selectivity. Aggregate → estimated distinct groups. Used for cost-based decisions in plan_join and plan_sort.
- Output: u64

**PhysicalPlanner::build_pipelines**
- Input: reference to self, root PhysicalOperator (boxed)
- Processing: walk the operator tree. Pipeline breakers (HashJoin, Sort, HashAggregate, Window) split the tree into separate pipelines. Build side of a hash join becomes one pipeline. Probe side becomes another. Sorts accumulate input in one pipeline and emit in another. Attach an AdaptiveController to each pipeline for runtime monitoring.
- Output: vector of Pipelines in dependency order (build-side pipelines before probe-side)

---

## src/transaction/mod.rs [new]

**Purpose**: Transaction module root. Declares sub-modules for transaction lifecycle management and snapshot isolation.

**Sub-modules declared**: manager, snapshot.

---

## src/transaction/manager.rs [new]

**Purpose**: Transaction lifecycle management — begin, commit, rollback. Coordinates between the WAL, memtable, catalog, and buffer manager to provide atomic multi-statement transactions with snapshot isolation. All mutation operations (INSERT, UPDATE, DELETE) flow through this manager.

### Enums

**TxnStatus** — Current state of a transaction.
- Active: transaction is in progress, accepting operations
- Committed: transaction has been durably committed — all changes are visible to new readers
- Aborted: transaction has been rolled back — all changes have been undone

### Structs

**TransactionManager** — Central coordinator for all transaction operations.
- next_txn_id (AtomicU64): monotonically increasing counter for assigning unique transaction IDs. Atomic for lock-free ID generation.
- active_txns (RwLock-wrapped HashMap of u64 to TransactionState): maps transaction IDs to their current state. RwLock allows concurrent readers (checking transaction status) with exclusive writers (begin/commit/rollback).
- catalog (Arc-Mutex-wrapped Catalog): shared reference to the mutable catalog for making committed row groups visible
- wal (Arc-Mutex-wrapped WalWriter): shared reference to the WAL for logging all mutations
- buffer_mgr (Arc-Mutex-wrapped BufferManager): shared reference for page-level storage operations

**TransactionState** — Tracks everything about one active transaction for commit/rollback.
- txn_id (u64): this transaction's unique identifier
- start_time (u64): Unix timestamp when the transaction began (for timeout detection)
- snapshot (CatalogSnapshot): frozen catalog state at transaction start — this transaction sees only row groups that existed at begin time
- new_row_groups (vector of u64): row group IDs created by this transaction. On commit, these become visible in the catalog. On rollback, their pages are freed.
- deleted_in_row_groups (vector of u64): row group IDs where this transaction modified deletion vectors. On rollback, those deletion vector changes must be undone.
- new_pages (vector of PageId): all pages allocated by this transaction. On rollback, all are returned to the free list.
- status (TxnStatus): current transaction state

### Functions

**TransactionManager::new**
- Input: Arc-Mutex-wrapped Catalog, Arc-Mutex-wrapped WalWriter, Arc-Mutex-wrapped BufferManager
- Processing: store references. Initialize next_txn_id to the value from the file header's next_txn_id field. Initialize active_txns as an empty HashMap.
- Output: TransactionManager instance

**TransactionManager::begin**
- Input: reference to self
- Processing: atomically fetch-and-increment next_txn_id to get a fresh transaction ID. Take a catalog snapshot (deep clone of the current catalog state). Create a TransactionState with status=Active, empty row group and page lists. Insert into active_txns. Lock the WAL and append a TxnBegin record with the new txn_id.
- Output: Result containing the new transaction ID (u64)

**TransactionManager::commit**
- Input: reference to self, txn_id (u64)
- Processing: look up the transaction in active_txns (error if not found or not Active). Lock the WAL and append a TxnCommit record. Lock the catalog and make all new_row_groups visible by calling catalog.add_row_group for each. Update the transaction's status to Committed. Remove the transaction from active_txns. The catalog snapshot is dropped, freeing memory.
- Output: Result with unit, or TransactionError if the transaction doesn't exist or has already been committed/aborted

**TransactionManager::rollback**
- Input: reference to self, txn_id (u64)
- Processing: look up the transaction in active_txns (error if not found or not Active). Lock the WAL and append a TxnAbort record. For each row group in deleted_in_row_groups, undo the deletion vector changes (clear the bits that this transaction set). For each page in new_pages, call buffer_mgr.free_page to return it to the free list. For each row group in new_row_groups, remove it from the catalog if it was partially added. Update status to Aborted. Remove from active_txns.
- Output: Result with unit

**TransactionManager::get_snapshot**
- Input: reference to self, txn_id (u64)
- Processing: look up the transaction in active_txns. Return a reference to its CatalogSnapshot. This snapshot provides a consistent view of the database as it existed when the transaction began — queries within this transaction use this snapshot for table/row group lookups.
- Output: Result containing reference to CatalogSnapshot, or TransactionError if transaction not found

**TransactionManager::is_active**
- Input: reference to self, txn_id (u64)
- Processing: check if the txn_id exists in active_txns and its status is Active
- Output: bool

**TransactionManager::insert_rows**
- Input: reference to self, txn_id (u64), table name (string), vector of rows (each row is a vector of Values)
- Processing: verify the transaction is active. Lock the WAL and append an Insert record with the serialized rows. For each row, call memtable.insert(row, txn_id) to buffer it in the in-memory write buffer. If memtable.should_flush() returns true, drain the memtable and write a new row group via ColumnPageWriter::write_row_group. Record the new row group ID in the transaction's new_row_groups list. Record all allocated page IDs in new_pages.
- Output: Result with unit

**TransactionManager::delete_rows**
- Input: reference to self, txn_id (u64), table name (string), row_group_id (u64), row offsets (slice of u64)
- Processing: verify the transaction is active. Lock the WAL and append a Delete record with the row_group_id and offsets. Load or create the DeletionVector for the specified row group. For each offset, call deletion_vector.mark_deleted(offset). Write the updated deletion vector to its page. Record the row_group_id in the transaction's deleted_in_row_groups list.
- Output: Result with unit

**TransactionManager::update_rows**
- Input: reference to self, txn_id (u64), table name (string), filter predicate (PredicateExpr reference), assignments (slice of (column_index, Expression) pairs)
- Processing: verify the transaction is active. Execute a scan using the transaction's catalog snapshot to find rows matching the filter. For each matching row at (row_group_id, row_offset): (1) read the full row values from storage. (2) Call delete_rows to mark the old row as deleted. (3) Apply the assignment expressions to produce new values — evaluate each Expression against the old row, replacing the specified columns. (4) Call insert_rows with the new row. Lock the WAL and append an Update record. This implements the memtable-style update strategy: delete-old + insert-new through existing paths.
- Output: Result with unit

---

## src/transaction/snapshot.rs [new]

**Purpose**: Catalog snapshot management for snapshot isolation and time travel queries. Provides the mechanism for retaining old catalog versions so that AS OF TIMESTAMP queries can resolve to the catalog state at a previous point in time.

### Structs

**SnapshotManager** — Manages a ring buffer of historical catalog snapshots for time travel support.
- snapshots (vector of (u64, u64, CatalogSnapshot) tuples): each entry is (txn_id, unix_timestamp, frozen_catalog). Ordered by txn_id ascending.
- max_snapshots (usize): maximum number of historical snapshots to retain (from config, default 100)

### Functions

**SnapshotManager::new**
- Input: max_snapshots (usize)
- Processing: initialize snapshots as an empty vector with the given capacity
- Output: SnapshotManager instance

**SnapshotManager::save_snapshot**
- Input: mutable reference to self, txn_id (u64), timestamp (u64), CatalogSnapshot
- Processing: append the snapshot to the list. If the list exceeds max_snapshots, remove the oldest entry (first element). The removed snapshot's row groups may now be eligible for physical removal by VACUUM — row groups referenced only by expired snapshots can be freed.
- Output: none

**SnapshotManager::get_snapshot_at_timestamp**
- Input: reference to self, target_timestamp (u64)
- Processing: binary search the snapshots list for the entry with the largest timestamp that is less than or equal to target_timestamp. This is the catalog state that was active at that point in time. If target_timestamp is older than the oldest retained snapshot, return SnapshotExpired error.
- Output: Result containing reference to CatalogSnapshot, or TransactionError::SnapshotExpired

**SnapshotManager::get_snapshot_at_txn**
- Input: reference to self, target_txn_id (u64)
- Processing: binary search for the snapshot with the given txn_id or the nearest preceding one
- Output: Result containing reference to CatalogSnapshot

**SnapshotManager::oldest_retained_txn**
- Input: reference to self
- Processing: return the txn_id of the oldest snapshot in the list. Row groups created before this txn_id and not referenced by any current snapshot can be safely vacuumed.
- Output: Option containing u64 (None if no snapshots retained)

---

## src/concurrency/mod.rs [new]

**Purpose**: Concurrency module root. Declares sub-modules for file-level and row-group-level locking, and multi-version concurrency control.

**Sub-modules declared**: lock, mvcc.

---

## src/concurrency/lock.rs [new]

**Purpose**: File-level and row-group-level locking for controlling concurrent access to the database. File locks prevent multiple writers from corrupting the WAL. Row-group locks allow fine-grained concurrent access in multi-reader and future multi-writer scenarios.

### Structs

**FileLock** — Advisory file lock using a sidecar .tba-lock file. Prevents multiple processes from opening the same database in write mode simultaneously.
- path (PathBuf): filesystem path to the .tba-lock sidecar file
- lock_file (File): open file handle — holding the handle maintains the lock. Dropped on release.

**RowGroupLock** — Per-row-group reader-writer locks for fine-grained concurrency within a single database connection.
- locks (RwLock-wrapped HashMap of u64 to RwLock of unit): maps row_group_id to its reader-writer lock. The outer RwLock protects the map itself (for adding new row groups). Each inner RwLock controls access to one row group — multiple readers can hold it simultaneously, but a writer gets exclusive access.

### Functions

**FileLock::acquire_exclusive**
- Input: filesystem path to the .tba database file
- Processing: compute the lock file path by appending "-lock" to the database path (e.g., "data.tba-lock"). Attempt to create the file with O_CREAT | O_EXCL flags — this atomically fails if the file already exists (another process holds the lock). If creation succeeds, hold the file handle. If it fails, return a StorageError indicating the database is already locked.
- Output: Result containing FileLock instance, or error if already locked

**FileLock::acquire_shared**
- Input: filesystem path to the .tba database file
- Processing: compute the lock file path. Open the file (create if needed) and acquire a shared flock (fcntl advisory lock). Multiple processes can hold shared locks simultaneously — they all have read access. A shared lock blocks exclusive lock acquisition.
- Output: Result containing FileLock instance

**FileLock::release**
- Input: self (consumed)
- Processing: close the file handle. For exclusive locks, delete the .tba-lock file so other processes can acquire it. For shared locks, release the flock — no file deletion needed.
- Output: none (Drop trait implementation ensures cleanup even on panic)

**RowGroupLock::new**
- Input: none
- Processing: initialize with an empty HashMap wrapped in a RwLock
- Output: RowGroupLock instance

**RowGroupLock::read_lock**
- Input: reference to self, row_group_id (u64)
- Processing: acquire a read lock on the outer map. Look up the row_group_id. If not found, upgrade to a write lock on the map, insert a new RwLock for this row_group_id, downgrade back. Then acquire a read lock on the inner RwLock for the row group. Multiple threads can hold read locks on the same row group simultaneously.
- Output: RwLockReadGuard — held by the caller, released when dropped

**RowGroupLock::write_lock**
- Input: reference to self, row_group_id (u64)
- Processing: same map lookup as read_lock, but acquire a write lock on the inner RwLock. This blocks until all readers release their locks on this row group. Only one writer can hold the lock at a time. Used during DELETE (modifying deletion vectors) and compaction.
- Output: RwLockWriteGuard — held by the caller, released when dropped

---

## src/concurrency/mvcc.rs [new — Phase 10]

**Purpose**: Multi-version concurrency control for the future multi-writer phase. Provides undo buffers and version chains so that multiple writers can operate on different row groups simultaneously with proper conflict detection. Deferred to Phase 10 — the initial implementation uses simpler single-writer locking.

### Structs

**VersionChain** — Links multiple versions of a row for MVCC visibility checks.
- row_group_id (u64): which row group contains this row
- row_offset (u64): position within the row group
- versions (vector of RowVersion): ordered from newest to oldest

**RowVersion** — One version of a row.
- txn_id (u64): the transaction that created this version
- committed (bool): whether the creating transaction has committed
- is_delete (bool): true if this version represents a deletion (tombstone)
- values (optional vector of Value): the row data (None for deletes)

**ConflictDetector** — Checks whether two concurrent transactions conflict.
- No persistent state — all methods are pure functions over TransactionState inputs

### Functions

**VersionChain::visible_version**
- Input: reference to self, reader_txn_id (u64)
- Processing: walk the versions list from newest to oldest. For each version: if its txn_id equals reader_txn_id (the reader's own write), it's visible. If its txn_id is less than reader_txn_id and committed is true, it's visible. Return the first visible version found. If the visible version is a delete, return None (the row has been deleted from this transaction's perspective).
- Output: Option containing reference to vector of Value

**ConflictDetector::check_write_write**
- Input: TransactionState reference (txn A), TransactionState reference (txn B)
- Processing: compare deleted_in_row_groups lists. If any row_group_id appears in both, the transactions conflict — both tried to modify deletion vectors in the same row group. Also check if both transactions' new_row_groups reference the same table with the same sort key range (overlapping key ranges could cause sort order violations).
- Output: bool — true if conflict detected

**ConflictDetector::resolve**
- Input: conflicting txn_id_a (u64), conflicting txn_id_b (u64)
- Processing: apply first-committer-wins rule. The transaction that committed first keeps its changes. The other must be rolled back. Return the ID of the transaction that must abort.
- Output: u64 — the transaction ID that must be rolled back

---

## src/aqp/ (enhancements)

### src/aqp/cms.rs [new]

**Purpose**: Count-Min Sketch — a probabilistic data structure for estimating the frequency of elements in a data stream. Used for identifying heavy hitters in GROUP BY queries (e.g., "top 100 most frequent user_ids") without storing all distinct values. Always overestimates, never underestimates.

### Structs

**CountMinSketch** — A 2D array of counters with multiple hash functions.
- width (usize): number of columns in the counter table. Larger width → lower error rate. Typically set to ceil(e / epsilon) where epsilon is the desired error bound.
- depth (usize): number of rows, each using a different hash function. More rows → lower probability of overestimation. Typically 4-7 rows suffice.
- table (vector of vectors of u64): the depth × width counter matrix. Each row is a separate counter array hashed by a different hash function.
- hash_seeds (vector of u64): one random seed per row, used to produce independent hash functions. Generated at creation time.
- total_count (u64): total number of items added across all insertions. Used to normalize frequency estimates into proportions.

### Functions

**CountMinSketch::new**
- Input: width (usize), depth (usize)
- Processing: allocate a depth × width matrix of zeros. Generate `depth` random u64 seeds for the hash functions. Set total_count to 0.
- Output: CountMinSketch instance

**CountMinSketch::add**
- Input: mutable reference to self, item (Value reference), count (u64)
- Processing: for each row i (0 to depth-1), hash the item using hash_seeds[i] to produce an index in [0, width). Increment table[i][index] by count. Increment total_count by count.
- Output: none

**CountMinSketch::estimate**
- Input: reference to self, item (Value reference)
- Processing: for each row i, hash the item using hash_seeds[i] to get the index. Read table[i][index]. Return the minimum value across all rows. The minimum is the tightest upper bound on the true count — each row may overcount due to hash collisions, but the row with the fewest collisions gives the best estimate.
- Output: u64 — estimated frequency (always >= true frequency)

**CountMinSketch::merge**
- Input: mutable reference to self, reference to another CountMinSketch
- Processing: verify both sketches have the same width, depth, and hash_seeds (they must have been created with the same parameters to be mergeable). For each cell (i, j), add other.table[i][j] to self.table[i][j]. Add other.total_count to self.total_count. Used for merging per-row-group sketches into a global sketch.
- Output: none

**CountMinSketch::write**
- Input: reference to self, mutable writer implementing Write trait
- Processing: serialize width, depth, hash_seeds, the entire counter table, and total_count
- Output: Result with unit

**CountMinSketch::read**
- Input: mutable reader implementing Read trait
- Processing: deserialize width, depth, hash_seeds, counter table, and total_count
- Output: Result containing CountMinSketch

---

### src/aqp/progressive.rs [new]

**Purpose**: Progressive query refinement — executes aggregate queries row group by row group, emitting increasingly accurate intermediate results after each row group. Allows users to see approximate answers within seconds even on huge datasets, and supports early termination when the estimate is "good enough" (confidence interval meets the accuracy target).

### Structs

**ProgressiveResult** — One intermediate result emitted during progressive execution.
- current_estimate (f64): the current aggregate value based on row groups processed so far
- confidence_interval (pair of f64): lower and upper bounds of the estimate at 95% confidence. Computed using Central Limit Theorem for means/sums, Wald interval for proportions.
- rows_processed (u64): how many rows have been scanned so far
- rows_total (u64): total rows in all row groups (known from catalog metadata). Used to compute progress percentage.
- is_final (bool): true if all row groups have been processed or the accuracy target has been met — no further refinement is coming

**ProgressiveExecutor** — Drives row-group-by-row-group execution with callbacks.
- accuracy_target (f64): target confidence interval width (e.g., 0.95 means the interval must be within 5% of the estimate). When the interval is tight enough, execution stops early.
- callback (boxed function taking ProgressiveResult): called after each row group is processed. The caller (e.g., the REPL) uses this to display live-updating results to the user.

### Functions

**ProgressiveExecutor::new**
- Input: accuracy_target (f64), callback (function taking ProgressiveResult, must be 'static and implement Fn)
- Processing: store both parameters. The callback is boxed for dynamic dispatch since the executor doesn't know the concrete type.
- Output: ProgressiveExecutor instance

**ProgressiveExecutor::execute**
- Input: reference to self, LogicalPlan (must be an aggregate query — progressive execution is only meaningful for aggregates)
- Processing: (1) extract the list of row groups from the scan node. (2) Initialize running accumulators for each aggregate function (same AccumulatorState types used by HashAggregateOperator). (3) For each row group: read and process the data, update accumulators with the row group's contribution. After processing, compute the current estimate and confidence interval via AccuracyCalculator::confidence_interval. Invoke the callback with a ProgressiveResult (is_final=false). Check if the confidence interval meets the accuracy target via AccuracyCalculator::meets_target — if so, set is_final=true and stop scanning remaining row groups. (4) If all row groups are processed without early termination, invoke the callback one final time with is_final=true. (5) Package the final result as a QueryResult with ConfidenceFlag set to Approximate (if stopped early) or Exact (if all row groups were scanned).
- Output: Result containing QueryResult

---

### src/aqp/accuracy.rs [modify]

**Purpose**: Existing accuracy calculator enhanced with confidence interval computation, stratified sampling rate calculation, and target-checking for progressive and auto-AQP features. The existing accuracy estimation and error bound functions are kept unchanged.

### New Functions (added to existing AccuracyCalculator)

**AccuracyCalculator::confidence_interval**
- Input: estimate (f64), sample_size (u64), total_size (u64)
- Processing: compute a 95% confidence interval around the estimate. For means and sums, use the Central Limit Theorem: margin = z_0.975 × (std_dev / sqrt(sample_size)) × finite_population_correction, where z_0.975 ≈ 1.96 and finite_population_correction = sqrt((total_size - sample_size) / total_size). For proportions, use the Wald interval: margin = z_0.975 × sqrt(p × (1-p) / sample_size). Return (estimate - margin, estimate + margin).
- Output: pair of f64 (lower_bound, upper_bound)

**AccuracyCalculator::stratified_rate**
- Input: group_sizes (slice of u64, one per stratum/group), target_accuracy (f64)
- Processing: compute per-stratum sample rates using Neyman allocation — allocate more samples to strata with higher variance (estimated from group size as a proxy). For each stratum: sample_rate = (group_size × estimated_stddev) / sum_of_all(group_size × estimated_stddev). Scale all rates so the total sample achieves the target_accuracy. Clamp each rate to [0.0, 1.0].
- Output: vector of f64 — one sample rate per stratum

**AccuracyCalculator::meets_target**
- Input: interval (pair of f64 — lower and upper bounds), target (f64)
- Processing: compute the relative width of the interval: width = (upper - lower) / abs(midpoint). Check if (1.0 - width) >= target. For example, if the interval is (95, 105) with midpoint 100, relative width is 0.10, so accuracy is 0.90 — this would NOT meet a target of 0.95.
- Output: bool — true if the interval is tight enough to meet the accuracy target

---

## src/ffi/mod.rs [new]

**Purpose**: C ABI exports — the stable foreign function interface that allows any language with C FFI capability (Python, Node.js, Go, Java, Ruby, C#, etc.) to use TiBeAtDB. All functions use `extern "C"` linkage and `#[no_mangle]` to produce predictable symbol names in the compiled shared library (libtba.so / libtba.dylib). The API shape deliberately mirrors SQLite's for familiarity.

### Constants (exposed via C header)
- TBA_OK (0): operation succeeded
- TBA_ERROR (1): operation failed — call tba_errmsg for details
- TBA_ROW (100): tba_step found another row to read
- TBA_DONE (101): tba_step has no more rows
- TBA_TYPE_NULL (0): column value is NULL
- TBA_TYPE_INT64 (1): column value is a 64-bit signed integer
- TBA_TYPE_DOUBLE (2): column value is a 64-bit float
- TBA_TYPE_TEXT (3): column value is a UTF-8 string
- TBA_TYPE_BLOB (4): column value is raw binary data
- TBA_TYPE_BOOL (5): column value is a boolean

### Structs (all opaque to C callers)

**TbaDb** — Opaque handle to an open database. Internally wraps the Rust Database struct containing the BufferManager, Catalog, TransactionManager, WAL, and config. C callers receive a raw pointer and pass it to every API function. repr(C) for ABI stability.

**TbaStmt** — Opaque handle to a prepared statement. Internally wraps the parsed, bound, and optimized query plan — ready for execution. Created by tba_prepare, consumed by tba_execute, freed by tba_finalize.

**TbaResult** — Opaque handle to a query result set. Internally wraps a cursor over the DataChunks produced by the execution engine. tba_step advances the cursor row by row. Column accessor functions read from the current row.

### Functions

**tba_open**
- Input: path (C string pointer to the database file path), config_json (C string pointer to optional JSON configuration, or null for defaults)
- Processing: convert the C string to a Rust string. If config_json is non-null, parse it as JSON and build a TbaConfig from it. Call open_or_create to open or create the database file. Initialize all subsystems (BufferManager, Catalog, WAL, TransactionManager). If WAL recovery is needed, perform it. Allocate a TbaDb struct on the heap and return a raw pointer to it. On error, store the error message in thread-local storage and return null.
- Output: raw mutable pointer to TbaDb, or null on failure

**tba_close**
- Input: db (raw mutable pointer to TbaDb)
- Processing: flush all dirty pages via BufferManager::flush_all. Run a final checkpoint to truncate the WAL. Update the file header with the latest checkpoint_lsn and next_txn_id. Close the file handle. Release the FileLock. Drop all Rust objects. Free the heap allocation. After this call, the pointer is invalid.
- Output: none (void)

**tba_prepare**
- Input: db (raw pointer to TbaDb), sql (C string pointer)
- Processing: convert the C string to a Rust string. Call Parser::parse to produce an AST. Call Binder::bind_statement to resolve names and check types. Call Optimizer::optimize to apply logical rewrites. Call PhysicalPlanner::plan to produce the physical execution plan. Allocate a TbaStmt on the heap containing the ready-to-execute plan. On parse/bind/plan error, store the error message and return null.
- Output: raw mutable pointer to TbaStmt, or null on failure

**tba_execute**
- Input: stmt (raw mutable pointer to TbaStmt)
- Processing: extract the physical plan from the statement. Call PipelineExecutor::execute_all to run the query. Collect the resulting DataChunks into a TbaResult with an internal cursor positioned before the first row. For DDL/DML statements (CREATE TABLE, INSERT, UPDATE, DELETE), execute the operation and return a TbaResult with zero rows and the affected row count accessible via a separate mechanism.
- Output: raw mutable pointer to TbaResult, or null on failure

**tba_step**
- Input: result (raw mutable pointer to TbaResult)
- Processing: advance the internal cursor to the next row. If the cursor is within a DataChunk, advance the row index. If the current chunk is exhausted, move to the next chunk. If all chunks are exhausted, return TBA_DONE.
- Output: c_int — TBA_ROW (100) if a row is available, TBA_DONE (101) if no more rows

**tba_column_count**
- Input: result (raw pointer to TbaResult)
- Processing: return the number of columns in the result set (from the output schema)
- Output: c_int — column count

**tba_column_name**
- Input: result (raw pointer to TbaResult), col (c_int — zero-based column index)
- Processing: look up the column name from the output schema at the given index. Return a pointer to a null-terminated C string. The string is owned by the result and remains valid until tba_result_free is called.
- Output: pointer to const c_char

**tba_column_type**
- Input: result (raw pointer to TbaResult), col (c_int)
- Processing: examine the current row's value at the given column index. Return the appropriate TBA_TYPE_* constant. If the value is NULL, return TBA_TYPE_NULL regardless of the column's declared type.
- Output: c_int — one of the TBA_TYPE_* constants

**tba_column_int64**
- Input: result (raw pointer to TbaResult), col (c_int)
- Processing: extract the value at the given column in the current row. If the value is an integer type, return it as i64 (widening if needed). If the value is a different type, return 0 (caller should check type first via tba_column_type).
- Output: i64

**tba_column_double**
- Input: result (raw pointer to TbaResult), col (c_int)
- Processing: extract the value. If Float32 or Float64, return as c_double. If integer, convert to f64. Otherwise return 0.0.
- Output: c_double

**tba_column_text**
- Input: result (raw pointer to TbaResult), col (c_int)
- Processing: extract the value. If Varchar, return a pointer to the null-terminated UTF-8 string. The string is owned by the result and valid until the next tba_step or tba_result_free call. If not a string type, return null.
- Output: pointer to const c_char, or null

**tba_column_is_null**
- Input: result (raw pointer to TbaResult), col (c_int)
- Processing: check if the value at the given column in the current row is NULL
- Output: c_int — 1 if null, 0 if not null

**tba_begin**
- Input: db (raw mutable pointer to TbaDb)
- Processing: call TransactionManager::begin to start a new transaction. Store the transaction ID in the database handle for implicit use by subsequent operations.
- Output: c_int — TBA_OK (0) on success, TBA_ERROR (1) on failure

**tba_commit**
- Input: db (raw mutable pointer to TbaDb)
- Processing: call TransactionManager::commit with the current transaction ID stored in the database handle. Clear the stored transaction ID.
- Output: c_int — TBA_OK or TBA_ERROR

**tba_rollback**
- Input: db (raw mutable pointer to TbaDb)
- Processing: call TransactionManager::rollback with the current transaction ID. Undo all changes made during the transaction. Clear the stored transaction ID.
- Output: c_int — TBA_OK or TBA_ERROR

**tba_exec**
- Input: db (raw mutable pointer to TbaDb), sql (C string pointer)
- Processing: convenience function that combines prepare + execute + finalize in one call. Intended for DDL and DML statements that don't return rows (CREATE TABLE, INSERT, UPDATE, DELETE, SET). Internally calls tba_prepare, tba_execute, then tba_finalize and tba_result_free.
- Output: c_int — TBA_OK or TBA_ERROR

**tba_errmsg**
- Input: db (raw pointer to TbaDb)
- Processing: return a pointer to the last error message string stored in the database handle. The string is valid until the next API call that might produce an error. If no error has occurred, returns a pointer to an empty string.
- Output: pointer to const c_char

**tba_errcode**
- Input: db (raw pointer to TbaDb)
- Processing: return the numeric error code of the last error. Error codes map to the error enum variants (StorageError, CatalogError, etc.).
- Output: c_int — 0 if no error, positive integer error code otherwise

**tba_finalize**
- Input: stmt (raw mutable pointer to TbaStmt)
- Processing: drop the Rust objects inside the statement (the query plan, any bound parameters). Free the heap allocation. After this call, the pointer is invalid.
- Output: none (void)

**tba_result_free**
- Input: result (raw mutable pointer to TbaResult)
- Processing: drop all DataChunks and internal state. Free the heap allocation. After this call, the pointer is invalid.
- Output: none (void)

---

## src/main.rs [rewrite]

**Purpose**: CLI entry point and interactive REPL. Provides a command-line interface for all database operations — from one-shot queries to an interactive SQL shell with tab completion, progress indicators, and multiple output formats. Uses clap for argument parsing and rustyline for the REPL.

### Enums

**OutputFormat** — How query results are displayed to the user.
- Table: ASCII table with column headers and row separators (default for interactive REPL)
- Json: one JSON object per row, newline-delimited
- Csv: comma-separated values with a header row
- Raw: tab-separated values with no header (for piping to other tools)

### CLI Commands (parsed by clap)

- **tba open path**: open the database at the given path and start the interactive REPL. If the file doesn't exist, create it automatically (SQLite-style UX).
- **tba query path sql**: execute a single SQL statement against the database and print the result to stdout. Exit immediately after. Useful for scripting.
- **tba import path csv_file**: bulk import a CSV file into the database. If the table doesn't exist, infer the schema from the CSV header and first N rows (auto-create). Uses the bulk load fast path (skip WAL).
- **tba info path**: print database metadata — file size, page count, table count, per-table row counts, compression ratio, buffer pool stats.
- **tba compact path**: run VACUUM on all tables — compact row groups with high deletion ratios, merge small row groups, defragment free space.
- **tba verify path**: verify file integrity — check file header/footer CRC, validate all page checksums, verify catalog B+tree consistency, check WAL for corruption.
- **tba backup src dst**: online backup — create a consistent snapshot copy of the database to a new file while the database remains open for reads. Uses catalog snapshot to ensure consistency.
- **tba serve path --port**: start an Arrow Flight SQL server exposing the database over the network (Phase 8+).

### Functions

**main**
- Input: command-line arguments (parsed by clap)
- Processing: match the first argument to a CLI command. For "open", call run_repl. For "query", call run_query and print the result. For "import", call import_csv. For "info", call print_info. For other commands, dispatch to the appropriate handler. All commands share the same open_or_create path for the database file.
- Output: exit code 0 on success, 1 on error (with error message printed to stderr)

**run_repl**
- Input: reference to an open database (TbaDb)
- Processing: initialize a rustyline Editor with history file (~/.tba_history). Register a tab-completion helper that queries the catalog for table names and column names. Enter a read-eval-print loop: (1) display the prompt ("tba> " or "...> " for multi-line input). (2) Read a line. If it starts with '.', dispatch to the dot-command handler. If it's a SQL statement (detected by trailing semicolon or single-line DDL/DML), parse and execute it. Display results using the current OutputFormat. If the query takes longer than 1 second, display a live progress bar using the indicatif crate, showing row groups processed, percentage complete, and estimated time remaining (from RuntimeStats). (3) Add the line to history. Continue until the user types .quit, .exit, or Ctrl-D.
- Output: Result with unit

**run_query**
- Input: reference to TbaDb, SQL string
- Processing: prepare the SQL (parse + bind + optimize + plan). Execute. Format the result using the default Table format. Print to stdout. If the result has an Approximate confidence flag, print a note with the confidence interval.
- Output: Result with unit

**import_csv**
- Input: reference to TbaDb, filesystem path to CSV file
- Processing: open the CSV file. If no table name is specified, derive it from the filename (e.g., "events.csv" → table "events"). If the table doesn't exist in the catalog, infer the schema: read the header row for column names, sample the first 1000 rows to detect types (integers, floats, dates, strings), create the table with the inferred schema. Then use the bulk load fast path: read CSV rows in batches, convert to Value vectors, write directly to row groups (skip WAL for speed). Report progress (rows imported, elapsed time, rows/sec) to stderr.
- Output: Result with unit

**print_info**
- Input: reference to TbaDb
- Processing: query the catalog for all tables. For each table, collect row count, row group count, total data size, deletion ratio. Also report file-level stats: total file size, total pages, free pages, fragmentation ratio, buffer pool hit rate. Format as a human-readable report.
- Output: none (prints to stdout)

**format_result**
- Input: QueryResult reference, OutputFormat
- Processing: convert the QueryResult's DataChunks into the specified output format. Table: compute column widths (max of header length and widest value), draw ASCII borders, align values. Json: iterate rows, build a serde_json::Value per row with column names as keys, serialize with newlines. Csv: write header row, then one row per line with comma separation and proper escaping (quote fields containing commas or newlines). Raw: tab-separate values, no header.
- Output: String — the formatted output

### REPL Dot-Commands (SQLite-inspired)

- **.tables**: query catalog.list_tables(), print table names one per line
- **.schema [table]**: if table specified, reconstruct and print the CREATE TABLE statement from the catalog's ColumnDef list. If no table specified, print all tables' schemas.
- **.timer on|off**: toggle query timing display. When on, print elapsed time after each query result.
- **.mode table|json|csv|raw**: set the OutputFormat for subsequent query results
- **.import file table**: bulk load a CSV or Parquet file into the named table (same as CLI import command)
- **.export query file**: execute the SQL query, write results to the specified file in CSV or Parquet format (detected from file extension)
- **.stats**: print database statistics — file size, page count, free pages, fragmentation ratio, buffer pool hit/miss ratio, WAL size, checkpoint LSN
- **.explain query**: parse and optimize the query, print the physical execution plan tree without executing it. Shows operator types, estimated cardinalities, and scan strategies.
- **.queries**: show the recent query log from sys.queries (last 20 queries with timing)
- **.quit / .exit**: close the database cleanly and exit the REPL

### Progress Indicator

For queries that scan more than one row group and take longer than 1 second, the REPL displays a live progress bar using the indicatif crate. The bar updates after each morsel is processed, showing: visual progress bar, percentage complete, row groups scanned vs total, and estimated time remaining. The estimate is computed from RuntimeStats: (elapsed_ns / rows_scanned) × rows_remaining. The progress bar is cleared when the query completes, replaced by the result output.

---

## include/tba.h [new]

**Purpose**: C header file shipped with the compiled library (libtba.so / libtba.dylib / tba.lib). Declares all public C ABI functions, opaque struct types, return codes, and type codes. This is the contract that language bindings (Python ctypes, Node.js N-API, Go cgo, etc.) program against. Include guards and extern "C" wrapping ensure compatibility with both C and C++ compilers.

### Opaque Types (forward-declared structs)
- **TbaDb**: opaque database handle — callers never see its internals
- **TbaStmt**: opaque prepared statement handle
- **TbaResult**: opaque result set handle with row cursor

### Return Code Constants
- **TBA_OK** (0): operation succeeded
- **TBA_ERROR** (1): operation failed — call tba_errmsg for the error message
- **TBA_ROW** (100): returned by tba_step when another row is available
- **TBA_DONE** (101): returned by tba_step when all rows have been consumed

### Type Code Constants (returned by tba_column_type)
- **TBA_TYPE_NULL** (0): the column value is NULL
- **TBA_TYPE_INT64** (1): 64-bit signed integer
- **TBA_TYPE_DOUBLE** (2): 64-bit IEEE 754 floating point
- **TBA_TYPE_TEXT** (3): UTF-8 string (null-terminated)
- **TBA_TYPE_BLOB** (4): raw binary data
- **TBA_TYPE_BOOL** (5): boolean (0 or 1)

### Declared Functions (grouped by category)

**Lifecycle**: tba_open (open/create database, returns handle or NULL), tba_close (flush and release all resources)

**Query**: tba_prepare (parse + optimize SQL, returns statement handle), tba_execute (run prepared statement, returns result handle), tba_exec (convenience: prepare + execute + finalize in one call for DDL/DML), tba_step (advance result cursor to next row)

**Column Access**: tba_column_count (number of result columns), tba_column_name (column name by index), tba_column_type (type code of current row's value), tba_column_int64 (read integer value), tba_column_double (read float value), tba_column_text (read string value), tba_column_is_null (check for NULL)

**Transactions**: tba_begin (start transaction), tba_commit (commit transaction), tba_rollback (abort transaction)

**Error Handling**: tba_errmsg (last error message as C string), tba_errcode (last error code as integer)

**Cleanup**: tba_finalize (free prepared statement), tba_result_free (free result set)

All functions use C linkage (extern "C") and are wrapped in an include guard (ifndef TBA_H). The header includes stdint.h for int64_t. A conditional extern "C" block ensures correct linkage when included from C++ code.

---

## Cargo.toml [modify]

**Purpose**: Project manifest. Updated to add new dependencies for the expanded feature set, remove obsolete dependencies, and configure the crate to produce both a library and C-compatible shared/static libraries for FFI.

### Dependencies — Kept from Existing Codebase
- **rayon** ("1"): data-parallel iterators for morsel-driven parallelism. Already present for parallel columnar operations.
- **bincode** ("1"): binary serialization for page payloads, WAL records, and catalog entries.
- **serde** ("1", with "derive" feature): derive macros for Serialize/Deserialize on all persistent structs.
- **serde_json** ("1"): JSON parsing and generation — used for the JSON data type, config parsing, and JSON output format in the REPL.
- **toml** ("0.8"): TOML parsing for config files (TbaConfig::load_from_file).
- **thiserror** ("1"): derive macros for Error trait implementations on all error enums.
- **crc32fast** ("1"): hardware-accelerated CRC32 for page checksums, WAL record checksums, and file header/footer validation.
- **rand** ("0.8") + **rand_chacha** ("0.3"): random number generation for sampling (reservoir, row, SST), Count-Min Sketch hash seeds, and test data generation.
- **rustyline** ("14"): readline library for the interactive REPL — provides history, tab completion, and multi-line input.
- **bytemuck** ("1", with "derive" feature): safe transmutation for zero-copy casting between byte buffers and typed slices in vectorized execution.
- **bloomfilter** ("1"): bloom filter implementation for column indexes and join pre-filtering.
- **csv** ("1"): CSV reading/writing for COPY FROM/TO CSV and the import command.

### Dependencies — New
- **lz4_flex** ("0.11"): pure-Rust LZ4 compression — default post-encoding compression for column pages. Decompresses at ~4 GB/s, fast enough for scan-heavy OLAP workloads.
- **zstd** ("0.13"): ZSTD compression — alternative to LZ4 with better compression ratio (2-3x smaller). Configurable per-column via COMPRESSION hint or for read-optimized performance profile.
- **roaring** ("0.10"): Roaring Bitmap implementation for the page allocator free list. Replaces simple bitmaps for the free list specifically — compresses well on sparse free lists while maintaining fast set/clear/iteration. Druid-inspired upgrade.
- **parking_lot** ("0.12"): faster Mutex and RwLock implementations than std — lower overhead for the high-contention paths in BufferManager, Catalog, and TransactionManager.
- **crossbeam** ("0.8"): lock-free data structures — concurrent queues for morsel scheduling, epoch-based memory reclamation for concurrent readers.
- **clap** ("4", with "derive" feature): command-line argument parsing with derive macros for the CLI (tba open/query/import/info/compact/verify/backup/serve subcommands).
- **xxhash-rust** ("0.8", with "xxh3" feature): xxHash3 implementation for vectorized hashing in the custom hash table (hash joins and hash aggregations). Processes 2048 keys per call with SIMD acceleration.
- **parquet** ("53"): Apache Parquet read/write for COPY FROM/TO PARQUET. Same version as the arrow crate for compatibility.
- **arrow** ("53"): Apache Arrow in-memory format — used for Arrow-compatible Vector memory layout and zero-copy interop with PyArrow, DataFusion, and Polars.
- **indicatif** ("0.17"): terminal progress bars for the REPL — displays row group scan progress, import progress, and compaction progress.
- **regex** ("1"): regular expression engine for regexp_matches, regexp_replace, regexp_extract SQL functions and LIKE pattern matching with advanced patterns.
- **arrow-flight** ("53"): Arrow Flight SQL protocol implementation for the network server mode (Phase 8+). Enables JDBC/ODBC-compatible clients to connect to TiBeAtDB over gRPC.
- **tonic** ("0.12"): gRPC framework — required by arrow-flight for the Flight SQL server transport layer.
- **libloading** ("0.8"): dynamic library loading for the extension system — loads .tba_extension plugins at runtime, resolves their exported symbols for function/type registration.

### Dependencies — Removed
- **pyo3**: was used for direct Python bindings. Replaced by C ABI + Python ctypes wrapper (simpler, no Python version coupling, works with any Python >=3.6).
- **memmap2**: was used for memory-mapped file I/O. Replaced by pread/pwrite for full control over I/O ordering, eviction, and prefetch (DuckDB-aligned decision).

### Library Configuration
- Crate name: "tba"
- Crate types: "lib" (standard Rust library for use as a dependency), "cdylib" (C-compatible dynamic library — libtba.so/dylib for FFI), "staticlib" (C-compatible static library — libtba.a for static linking)

---

## Full Data Flow Traces

These traces show the complete path of data through every subsystem for the four most important operations. Each step names the exact function called, the data transformation performed, and the output passed to the next step.

---

### Trace 1: INSERT INTO events (user_id, status, amount) VALUES (1, 'active', 99.5)

**Step 1 — Parsing**: Parser::parse receives the SQL string. The tokenizer produces tokens: Insert, Into, Ident("events"), LParen, Ident("user_id"), Comma, Ident("status"), Comma, Ident("amount"), RParen, Values, LParen, Integer(1), Comma, StringLit("active"), Comma, Float(99.5), RParen. The parse_insert function builds an InsertStmt with table="events", columns=["user_id","status","amount"], source=Values containing one row of three values.

**Step 2 — Binding**: Binder::bind_insert resolves "events" against the catalog snapshot, finding the TableMeta with columns [user_id:Int64, status:Varchar, amount:Float64]. SchemaValidator::validate_insert checks that the three provided values match the three columns' types — Int(1) matches Int64, StringLit("active") matches Varchar, Float(99.5) matches Float64. SchemaValidator::check_nullable verifies no NOT NULL columns are missing. Produces a BoundInsert with table_id=1 and type-checked values.

**Step 3 — WAL Logging**: TransactionManager::insert_rows is called with the current txn_id. The WAL writer locks and appends a WalRecord with operation=Insert and payload containing the serialized row values. The LSN is assigned and returned.

**Step 4 — Memtable Buffering**: Memtable::insert appends the row [Int64(1), Varchar("active"), Float64(99.5)] to its rows vector, records the txn_id, increments row_count by 1, and adds the row's size_bytes to the running total.

**Step 5 — Flush (if threshold reached)**: If Memtable::should_flush returns true (row_count >= 120K or size_bytes >= max_bytes), Memtable::drain takes ownership of all buffered rows. ColumnPageWriter::write_row_group transposes the rows into column arrays. For each column, select_encoding picks the best encoding: user_id gets Delta (monotonic integers), status gets Dictionary (low cardinality strings), amount gets Uncompressed (random floats). Each encoded column is compressed with LZ4, split into page-sized chunks, and written to newly allocated ColumnData pages via BufferManager::new_page. build_indexes constructs a BloomFilter for user_id, HLL sketches for all columns, a TDigest for amount, and equality bitmaps for status. A zone map stats page records min/max/null_count/distinct_count per column. All page IDs are assembled into a RowGroupMetadata struct.

**Step 6 — Catalog Update**: Catalog::add_row_group adds the new RowGroupMetadata to the "events" table's row_groups list, increments total_rows, and marks the catalog B+tree page as dirty.

---

### Trace 2: SELECT SUM(amount) FROM events WHERE status = 'active'

**Step 1 — Parsing**: Parser::parse produces a SelectStmt with columns=[Sum("amount")], from=["events"], filter=Eq("status", "active").

**Step 2 — Binding**: Binder::bind_select resolves "events" to its TableMeta, resolves "amount" to column index 2 (Float64) and "status" to column index 1 (Varchar). Type-checks the equality predicate (Varchar = Varchar). Produces a BoundSelect.

**Step 3 — Logical Plan**: The binder output is converted to a LogicalPlan tree: Aggregate(Sum(col=2), Filter(Eq(col=1, "active"), Scan("events", cols=[0,1,2]))).

**Step 4 — Optimization**: Optimizer::optimize applies rules in order. PredicatePushdown moves the Filter(Eq(col=1,"active")) into the Scan node as a scan-level predicate. ProjectionPushdown notices only columns 1 and 2 are needed (status for filtering, amount for aggregation) and restricts the Scan to cols=[1,2]. Result: Aggregate(Sum(col=2), Scan("events", cols=[1,2], filter=Eq(col=1,"active"))).

**Step 5 — Physical Planning**: PhysicalPlanner::plan converts the logical plan to physical operators. plan_scan creates a SeqScanOperator configured with all visible row groups, columns_needed=[1,2], and zone_map_predicate=Eq(col=1,"active"). plan_aggregate creates a HashAggregateOperator with no GROUP BY keys and one accumulator: Sum on column index corresponding to "amount" in the scan output. The planner also checks can_answer_from_metadata — SUM cannot be answered from zone maps alone (only COUNT/MIN/MAX can), so full execution is needed.

**Step 6 — Row Group Skipping (during SeqScanOperator::init)**: For each row group, can_skip_row_group checks the zone map for column 1 (status). If the zone map's min_value > "active" or max_value < "active" (lexicographic comparison), the row group is skipped entirely. For dictionary-encoded status columns, predicate_check_dictionary checks if "active" exists in the dictionary — if absent, the row group is skipped (PredicateResult::Skip).

**Step 7 — Vectorized Execution**: PipelineExecutor splits non-skipped row groups into morsels via MorselScheduler. Worker threads process morsels through the pipeline: SeqScanOperator reads VECTOR_SIZE (2048) rows of columns [status, amount] into a DataChunk. For row groups with a bitmap index on status, the scan reads the bitmap for value "active" directly, producing a SelectionVector without reading the status column data. For other row groups, FilterOperator calls evaluate_predicate_vectorized — compares each element of the status Vector against "active", produces a SelectionVector of matching row indices.

**Step 8 — Aggregation**: HashAggregateOperator receives each filtered DataChunk. With no GROUP BY, it maintains a single Sum accumulator. For each row in the SelectionVector, it reads the amount Vector's f64 value and adds it to the running sum. Each worker thread has a thread-local accumulator.

**Step 9 — Merge and Result**: After all morsels complete, thread-local accumulators are merged via merge_accumulators (Sum: add the two sums). The final result is packaged as a QueryResult with one column ("SUM(amount)"), one row containing the sum value, confidence=Exact, and the QueryProfile with timing and row group skip statistics.

---

### Trace 3: UPDATE events SET amount = amount * 1.1 WHERE user_id = 42

**Step 1 — Parsing**: Parser::parse produces an UpdateStmt with table="events", assignments=[("amount", BinaryOp(Mul, ColumnRef("amount"), Constant(1.1)))], filter=Eq("user_id", 42).

**Step 2 — Binding**: Binder::bind_update resolves the table, resolves "user_id" to column index 0 (Int64) and "amount" to column index 2 (Float64). Type-checks the multiplication expression (Float64 * Float64 → Float64). Type-checks the equality predicate (Int64 = Int64).

**Step 3 — Row Location**: TransactionManager::update_rows scans for matching rows using the transaction's catalog snapshot. For each row group: check the bloom filter for user_id — probe with value 42, skip row groups where the bloom filter says 42 is definitely absent. Check the zone map — if min_user_id > 42 or max_user_id < 42, skip. If the table has a sort key on user_id, binary search the sparse index for the granule containing 42 — skip all other granules. For non-skipped row groups, scan the user_id column to find row offsets where user_id equals 42.

**Step 4 — Delete Old Row**: For each matching (row_group_id, row_offset): TransactionManager::delete_rows is called. The WAL writer appends a Delete record. The DeletionVector for the row group is loaded (or created). DeletionVector::mark_deleted sets the bit at row_offset. The updated deletion vector is written to its page. The row_group_id is added to the transaction's deleted_in_row_groups list.

**Step 5 — Compute New Row**: The full old row is read from storage: (user_id=42, status="active", amount=99.5). The assignment expression is evaluated: amount * 1.1 = 99.5 * 1.1 = 109.45. The new row is assembled: (user_id=42, status="active", amount=109.45).

**Step 6 — Insert New Row**: TransactionManager::insert_rows is called with the new row. The WAL writer appends an Insert record. Memtable::insert buffers the row. If the memtable is full, it flushes to a new row group (same flush path as Trace 1, Step 5).

**Step 7 — Result**: The query returns a count of affected rows (1).

---

### Trace 4: Crash Recovery Flow

**Step 1 — Database Open**: tba_open("data.tba") is called. FileHeader::read reads the first 128 bytes of the data file. FileHeader::validate checks the magic bytes ("TBAD"), format version, and CRC32 checksum. If the header is corrupted, FileFooter::read attempts to recover critical fields (catalog_root_page, page_count, checkpoint_lsn) from the redundant footer at the end of the file.

**Step 2 — Recovery Detection**: WalRecovery::needs_recovery checks if a .tba-wal sidecar file exists. If it does, reads the data file header's checkpoint_lsn. Opens the WAL and checks if any records have LSN greater than checkpoint_lsn. If so, the database was not cleanly shut down — recovery is needed.

**Step 3 — Find Active Transactions**: WalReader::collect_active_txns scans the entire WAL from beginning to end, tracking transaction states. TxnBegin records add a transaction to the "active" set. TxnCommit and TxnAbort records remove transactions from the set. At the end of the scan, any transactions remaining in the "active" set were in-progress at crash time — they started but never committed or aborted.

**Step 4 — Redo (Replay Committed)**: WalRecovery::replay reads WAL records from the checkpoint_lsn forward. For each record whose transaction was committed (verified by finding a TxnCommit record for its txn_id): apply the effect. Insert records → add rows to the appropriate row groups or memtable. Delete records → update deletion vectors. PageWrite records → apply the after-image to the page via BufferManager::fetch_page_mut (overwriting the page content with the post-modification state). This brings the data file up to date with all committed work.

**Step 5 — Undo (Rollback Uncommitted)**: WalRecovery::undo_uncommitted processes each active (uncommitted) transaction. For each, walk its WAL records backward using the prev_lsn chain (each record links to the previous record from the same transaction). For each record: undo the effect. Insert records → remove the inserted rows (mark as deleted or free the row group). Delete records → clear the deletion vector bits that were set. PageWrite records → apply the before-image (restore the page to its pre-modification state). This removes all effects of transactions that were in-flight at crash time.

**Step 6 — Finalize Recovery**: BufferManager::flush_all writes all modified pages (from redo and undo) to the data file on disk. The file header's checkpoint_lsn is updated to the highest replayed LSN. WalWriter::truncate discards all WAL records up to the new checkpoint_lsn (they are now safely in the data file).

**Step 7 — Normal Startup**: Catalog::load reads the catalog B+tree from the catalog_root_page, populating the in-memory tables HashMap. The Checkpointer background thread is started. The database is ready for queries.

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
