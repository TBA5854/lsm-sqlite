# ArcticDB — OLAP Research Context

Research notes on existing OLAP databases, storage formats, and techniques informing ArcticDB's design.

---

## DuckDB (Primary Reference)

**What it is**: In-process SQL OLAP database (the "SQLite for analytics"). Single-file, zero dependencies, embedded.

**Architecture**:
- Parser: uses `libpg_query` (PostgreSQL's parser extracted as a library)
- Binder → Logical Planner → Optimizer → Physical Planner → Execution
- Optimizer applies ~30 rules: predicate pushdown, projection pushdown, join reordering, filter simplification, common subexpression elimination

**Execution Engine**:
- Push-based vectorized model: DataChunks pushed through operator tree
- Vector size: 2048 tuples (fits L1 cache: 32-128KB per core)
- Tight loops over vectors enable auto-vectorization → SIMD
- Morsel-driven parallelism: row groups split into morsels (~10K rows), worker threads grab morsels from shared queue
- Pipeline-based: operators chained into pipelines, pipeline breakers (joins, sorts) materialize intermediate results

**Storage Format**:
- Single PAX-oriented file per database
- Tables split into row groups (120K rows each)
- Within row groups: columnar format per column
- Per-column segment metadata: zone maps (min/max) for data skipping
- Compression: dictionary encoding, RLE, bit-packing, FSST (string compression)
- On-disk encoding differs from in-memory representation

**Buffer Manager**:
- Unified buffer manager controls all memory
- LRU eviction policy
- Out-of-core processing: spills to temp files when memory exceeded
- Specialized page layout for temp data (avoids serialization overhead)

**Concurrency**:
- Single-writer, multi-reader per process
- MVCC inspired by HyPer: undo buffers for previous versions
- WAL for durability
- Checkpointing merges WAL back into main file

**ART Index**:
- Adaptive Radix Tree for point lookups
- Small internal nodes → cache-friendly
- Lazily loaded: nodes only brought into memory when needed
- Serialized and buffer-managed

---

## RocksDB (LSM Reference)

**What it is**: Embedded key-value store based on LSM trees. Facebook fork of LevelDB. Not OLAP but relevant for our LSM heritage.

**Architecture**:
- LSM tree with multiple levels (L0 → Ln)
- Active memtable (skip list, 64MB default) + immutable memtables
- WAL: append-only, 32KB blocks, checksummed
- SSTables: sorted, immutable on-disk files

**SST File Format**:
- 4KB data blocks (default) with delta-encoded keys
- Index block: maps last key per data block → offset (binary search)
- Bloom filter block: per-file or per-block bloom filters
- Metadata block
- Per-block compression: Snappy, LZ4, ZSTD, Zlib, BZ2

**Read Path**: memtable → immutable memtables → L0 (check all files) → L1+ (one file per level via binary search on key ranges). Per-file: bloom filter → index → data block.

**Write Path**: WAL append → memtable insert → flush to L0 when full → compaction merges levels.

**Compaction Strategies**:
- **Leveled** (default): L0 has overlapping ranges, L1+ non-overlapping. Merge when level exceeds target size. Best read amplification.
- **Universal** (tiered): Group similar-sized files, merge groups. Best write amplification.
- **FIFO**: Delete oldest files. For TTL-based data only.

**Amplification Tradeoffs**:
- Write amplification: data rewritten multiple times during compaction (leveled: ~10-30x)
- Read amplification: must check multiple L0 files (mitigated by bloom filters)
- Space amplification: dead keys consume space until compacted

**Block Cache**: LRU cache for uncompressed data blocks. OS page cache holds compressed blocks. Both layers useful.

**Merge Operator**: custom read-modify-write that defers computation to compaction time. Reduces write amplification for increment-style operations.

---

## ClickHouse (Distributed OLAP Reference)

**What it is**: Column-oriented distributed OLAP database. Extremely fast for aggregation queries.

**MergeTree Engine**:
- Data organized into **parts** (directories), each sorted by ORDER BY key
- Each part: separate binary file per column + checksums + primary index
- Background merge process combines similar-sized parts
- Parts are immutable once written

**Granules & Blocks**:
- Granule: smallest scan unit, default 8192 rows
- Compressed block: ~1MB on disk, actual I/O unit
- Sorted columns compress extremely well (continuous values in blocks)

**Primary Index (Sparse)**:
- Stores first key value per granule (every 8192 rows)
- Enables skipping entire granules during scans
- NOT a B-tree — just a sorted array of marks

**Skip Indexes** (data skipping):
- `minmax`: min/max per granule → range query skipping
- `set`: set of distinct values per granule → equality skipping
- `bloom_filter`: probabilistic membership test
- `ngrambf`: n-gram bloom filter for substring search

**Compression Codecs**:
- LZ4 (default): fastest decompression
- ZSTD: better ratio, slower
- Delta: for ordered numeric data (store differences)
- DoubleDelta: for slowly-changing values (timestamps)
- Gorilla: for floating-point time series (XOR-based)
- T64: for numeric data (trim unused bits)

**Vectorized Execution**: Processes data in batches matching granule size. SIMD-optimized.

**Distributed**: Sharding via hash functions (e.g., `sipHash64(user_id)`). ReplicatedMergeTree with ZooKeeper coordination.

---

## Apache Spark (Distributed Analytics Reference)

**What it is**: Distributed data processing engine. Not a database but relevant for query optimization patterns.

**Catalyst Optimizer** (4 stages):
1. **Analysis**: resolve column/table names, type checking
2. **Logical Optimization**: predicate pushdown, constant folding, projection pruning (rule-based)
3. **Physical Planning**: generate multiple physical plans, cost-based selection
4. **Code Generation**: whole-stage codegen → JVM bytecode (Tungsten)

**Tungsten Execution Engine**:
- Off-heap memory management (bypass JVM GC)
- Binary in-memory data representation (not Java objects)
- Cache-aware data structures and algorithms
- Whole-stage code generation: fuse multiple operators into single tight loop

**Adaptive Query Execution (AQE)** — runtime re-optimization:
- Coalesce post-shuffle partitions based on actual data sizes
- Convert sort-merge join → broadcast join when one side is small at runtime
- Handle skewed joins by splitting/replicating skewed partitions
- Enabled by default since Spark 3.2

**Key Insight**: AQE shows that some optimization decisions are better made at runtime with actual data statistics rather than at plan time with estimates.

---

## Apache DataFusion (Rust OLAP Reference)

**What it is**: Embeddable SQL query engine in Rust, built on Apache Arrow. Most directly comparable to what we're building.

**Architecture**:
- `SqlToRel` → `Analyzer` → `Optimizer` (30+ rules) → `PhysicalPlanner` → `PhysicalOptimizer` → `ExecutionPlan::execute()`
- Output: streams of Arrow RecordBatches

**Execution Model**:
- Columnar representation using Arrow arrays
- `ColumnarValue`: either `ScalarValue` (constant) or `ArrayRef` (Arrow array)
- Volcano-style "Exchange" operators for parallelism (`RepartitionExec`)

**Extensibility**: 10+ extension APIs — custom data sources, functions, operators, query languages, optimizers. This is DataFusion's key differentiator.

**File Format Support**: Parquet, Avro, JSON, CSV, Arrow IPC via TableProviders.

**Relevance to ArcticDB**: DataFusion proves that a Rust-native query engine can compete with C++ engines. Its architecture is a good reference for our optimizer and execution engine design.

---

## Apache Parquet (File Format Reference)

**What it is**: Columnar file format for Hadoop ecosystem. The standard for analytical data at rest.

**Hierarchy**: File → Row Groups → Column Chunks → Pages

**File Layout**:
```
"PAR1" (magic)
Row Group 0:
  Column Chunk 0: [Page, Page, ...]
  Column Chunk 1: [Page, Page, ...]
Row Group 1: ...
File Metadata (footer)
Metadata Length (4 bytes)
"PAR1" (magic)
```

**Footer-first reads**: Metadata at the end → readers read footer first → know schema, row group stats, column locations → skip irrelevant row groups and columns without reading data.

**Page Types**:
- Dictionary page: lookup table of unique values (first page in chunk)
- Data page: encoded values (references dictionary via integer indices)

**Encoding Stack**:
1. Dictionary encoding (default): unique values → int indices
2. RLE / bit-packing on the indices
3. General compression on top (Snappy, ZSTD, LZ4, Gzip)

**Column Statistics**: per-column-chunk min/max/null_count stored in footer → enables predicate pushdown without reading data.

---

## Compression Techniques Deep Dive

### Lightweight (Column-Aware) Encodings

**Run-Length Encoding (RLE)**:
- Stores (value, count) pairs for consecutive identical values
- Best for: sorted columns, low-cardinality, boolean flags
- Example: [A,A,A,B,B] → [(A,3),(B,2)]
- Compression ratio: proportional to run lengths

**Dictionary Encoding**:
- Build lookup table of unique values, replace each value with integer index
- Best for: medium-cardinality strings (countries, categories, status codes)
- Dictionary page + encoded page with integer indices
- Often combined with bit-packing on indices

**Delta Encoding**:
- Store first value + differences: [1000, 1001, 1002] → [1000, 1, 1]
- Best for: monotonic sequences (timestamps, auto-increment IDs)
- Residuals often tiny → compress well with bit-packing

**Bit-Packing / Frame-of-Reference (FOR)**:
- Subtract base value, pack residuals into minimum bits
- Example: values in [1000000, 1000255] → base=1000000, 8 bits per value (not 32/64)
- Best for: narrow-range integers

**FSST (Fast Static Symbol Table)**:
- String-specific: builds 256-entry symbol table from corpus
- Each symbol replaces common substrings (1-8 bytes → 1 byte)
- Used by DuckDB for VARCHAR columns

### Heavyweight (General-Purpose) Codecs

Applied on top of lightweight encodings:

| Codec | Speed | Ratio | Use Case |
|-------|-------|-------|----------|
| LZ4 | Fastest decompress | Moderate | Default hot path |
| ZSTD | Fast | Best | Cold data, archival |
| Snappy | Very fast | Lower | Legacy, Hadoop |

### Stacking Strategy
Column-aware encoding first (dictionary, RLE, delta) → general codec on top (LZ4/ZSTD). This is how ClickHouse, Parquet, and DuckDB all work. Typical results: 5-10x on analytical data, 30x+ on low-cardinality columns.

---

## Approximate Query Processing (AQP)

### Sketch Data Structures

**HyperLogLog (HLL)**:
- Purpose: COUNT DISTINCT estimation
- Space: ~1.5KB for 1024 registers (precision 10)
- Error: ~2% standard error
- Mergeable: union of two HLLs = HLL of union
- Used by: Redis, Spark, ClickHouse, PostgreSQL

**t-Digest**:
- Purpose: quantile/percentile estimation
- Space: O(compression parameter), typically a few KB
- Error: very accurate at extreme quantiles (p99, p99.9)
- Mergeable: two t-digests can be merged
- Used by: Elasticsearch, Spark, our existing codebase

**Count-Min Sketch (CMS)**:
- Purpose: frequency estimation (how often does value X appear?)
- Space: O(width × depth), typically a few KB
- Error: always overestimates, never underestimates
- Mergeable: element-wise addition
- Used by: Spark, network monitoring, heavy hitter detection

**Bloom Filter**:
- Purpose: set membership (is X in the set?)
- Space: configurable via target FPR
- Error: false positives possible, false negatives impossible
- Not a sketch per se, but same family of probabilistic structures

### Sampling Strategies

**Reservoir Sampling** (Vitter's Algorithm R):
- Maintain fixed-size sample from a stream
- Each item has equal probability of being in sample
- O(1) per item, O(k) space for sample size k

**Stratified Sampling**:
- Divide data into strata (groups), sample within each
- Better accuracy for GROUP BY queries than uniform sampling
- Ensures minority groups are represented

**Progressive Refinement**:
- Return approximate result immediately
- Refine as more data is scanned
- User sees improving accuracy over time
- Used by: BlinkDB, Verdict, SnappyData

### AQP SQL Patterns
```sql
-- Explicit approximate functions
SELECT APPROX_COUNT_DISTINCT(user_id) FROM events;
SELECT APPROX_PERCENTILE(latency, 0.99) FROM requests;

-- Accuracy-bounded queries (our differentiator)
SELECT SUM(revenue) FROM sales WITHIN 0.95 CONFIDENCE;

-- Mode-based (existing in our codebase)
SET aqp_mode = 'fast';  -- high speed, lower accuracy
```

---

## Apache Ecosystem — Lessons for ArcticDB

### Apache Arrow (Memory Format Standard)

**What it is**: Columnar in-memory format specification. A shared language between databases — DataFusion, Spark, Polars, DuckDB all speak Arrow.

**Key concepts**:
- **Zero-copy IPC**: Defined memory layout lets two processes share columnar data without serialization
- **Null bitmaps**: Every column has a validity bitmap (1 bit per row). Cheaper than sentinel values, lets vectorized code skip null checks in tight loops
- **Dictionary-encoded arrays**: First-class dictionary arrays — dictionary is a separate buffer, values are integer indices. The type system carries the encoding
- **RecordBatch**: Unit of data flow. A chunk of columns, all same length. This is what our DataChunk/Vector should look like

**Takeaway**: Adopt Arrow's memory layout for in-memory vectors. Makes future interop trivial. Our `AlignedVec<T>` is already halfway there.

### Apache Iceberg (Table Format for Mutability)

**What it is**: Table format layer on top of Parquet/ORC. Adds ACID transactions, schema evolution, time travel to immutable file formats.

**Key concepts**:
- **Manifest files**: Don't modify data files. Write manifest listing "current" data files. Commit = write new manifest. Atomic via file rename
- **Snapshot isolation via metadata**: Each snapshot = pointer to a manifest. Readers hold snapshot pointer → consistent view. Writers create new snapshot. No locks for readers
- **Partition evolution**: Change partitioning without rewriting data. Old data keeps old scheme, new data uses new scheme. Queries handle both
- **Hidden partitioning**: `WHERE event_date = '2024-01-15'` automatically maps to partition pruning. Users don't know the physical layout
- **Delete files**: Instead of rewriting data, write "delete files" listing row positions to exclude. Merge lazily during compaction

**Takeaway**: Iceberg's snapshot model maps directly to our transaction design. Each transaction creates new catalog version (like a manifest). Readers hold old catalog = snapshot isolation. Delete vectors = Iceberg's positional delete files. MVCC almost for free.

### Apache Calcite (Query Optimizer Framework)

**What it is**: Pluggable query planning framework. Used by Hive, Druid, Flink, Phoenix, dozens of others.

**Key concepts**:
- **Rule-based + cost-based in stages**: Heuristic rules first (always beneficial: predicate pushdown, constant folding), then cost-based (join reordering) using statistics
- **Relational algebra as IR**: Everything is a tree of RelNode: LogicalScan, LogicalFilter, LogicalJoin, LogicalAggregate. Optimizer transforms the tree
- **Adapter pattern**: Calcite doesn't read data — adapters translate logical scans into physical reads. Clean separation: logical plan knows nothing about page format
- **Trait system**: Each RelNode advertises physical properties (sort order, distribution). Optimizer uses these to avoid redundant sorts and pick merge joins when data is already sorted

**Takeaway**: We don't need Calcite (Java), but its architecture — relational algebra IR, rule-then-cost optimization, physical property propagation — is the right model. DataFusion follows this in Rust.

### Apache Druid (Real-Time OLAP)

**What it is**: Column-oriented distributed OLAP for sub-second queries on event data.

**Key concepts**:
- **Segment architecture**: Data in time-based segments. Each self-contained: columnar data + indexes + metadata. Immutable once created. Very similar to row groups
- **Roaring Bitmaps**: Primary filter mechanism. For `WHERE country = 'US' AND status = 'active'`, intersect two bitmaps → matching row positions → fetch only those. Extremely fast for multi-predicate filters
- **Rollup at ingestion**: Pre-aggregate at write time. If query patterns are known, store aggregated granularity. Huge space and query savings
- **First-class AQP**: HLL, quantile sketches, theta sketches (set operations) deeply integrated into query engine. Not bolted on

**Takeaway**: Roaring Bitmaps — our `bitmap.rs` uses plain word-level bitmaps. Roaring compresses massively better on sparse data while being equally fast on dense. Clear upgrade. Druid validates AQP as first-class is viable in production.

### Apache Kudu (Hybrid Storage)

**What it is**: Columnar storage supporting both fast scans AND fast random access. Bridges HDFS (scan) and HBase (lookup).

**Key concepts**:
- **MemRowSet → DiskRowSet**: Writes go to in-memory row set (like memtable). Flush to DiskRowSet (columnar, compressed). Periodic compaction merges DiskRowSets. LSM-flavored but columnar
- **Delta stores for mutations**: Each DiskRowSet has REDO delta store (updates/deletes after base data written). Queries merge base + deltas at read time. Compaction merges deltas into base
- **Row→column transpose on flush**: MemRowSet stores rows (fast random inserts). DiskRowSet stores columns (fast scans). Flush transposes. We already do this in our writer

**Takeaway**: Delta store model is cleaner than delete-and-reinsert for UPDATEs. Store a delta (column_id, row_offset, new_value), merge at read time. Compaction merges deltas into base. Avoids write amplification for frequent updates.

### Apache ORC (Alternative Columnar Format)

**Key lessons vs Parquet**:
- **Built-in indexes**: Bloom filters and min/max in the format itself (Parquet added later)
- **Three-level statistics**: File-level, stripe-level, and row-level stats. Pruning at every granularity
- **ACID support**: Designed for Hive ACID — base files + delta files for transactions
- **Automatic type-specific encoding**: RLE for integers, dictionary for strings, delta for timestamps. No user configuration

### Apache Flink (Streaming — One Lesson)

Flink uses RocksDB as streaming state backend. The lesson: **LSM trees excel when data is written once and read rarely** (streaming checkpoints). For OLAP where data is written once and read many times, columnar + indexes win. Validates our move away from pure LSM.

### Summary: What to Steal

| From | Take | Apply to |
|------|------|----------|
| **Arrow** | Memory layout, null bitmaps, RecordBatch | In-memory vector format |
| **Parquet** | Per-page encoding, multi-level stats | Column page encoding |
| **Iceberg** | Snapshot isolation via metadata, delete files | Transaction model |
| **Calcite** | Relational algebra IR, rule-then-cost optimizer | Query planner |
| **Druid** | Roaring Bitmaps, first-class AQP | Bitmap indexes, AQP |
| **Kudu** | Delta stores for mutations | UPDATE handling |
| **ORC** | Auto type-specific encoding selection | Encoding picker |
| **Flink** | LSM = write-optimized, OLAP needs read-optimized | Architecture validation |

---

## Key Architectural Patterns

### Zone Maps (Min/Max Indexes)
Per-row-group (or per-page) statistics: min, max, null_count. Query engine checks predicate against zone map before reading data. If `WHERE x > 100` and row group's max(x) = 50, skip entire row group. Zero storage overhead (stored in metadata), massive I/O savings.

### Late Materialization
Don't construct full rows until absolutely necessary. Process columns independently through filter/aggregate operators. Only fetch remaining columns for rows that pass all predicates. Critical for wide tables where queries touch few columns.

### Predicate Pushdown
Push WHERE clauses as close to storage as possible:
1. Into zone maps (skip row groups)
2. Into bloom filters (skip row groups for point lookups)
3. Into bitmap indexes (direct answer for equality)
4. Into column decoders (filter during decode, not after)

### Morsel-Driven Parallelism
- Divide work into small chunks (morsels, ~10K rows)
- Thread pool with work-stealing scheduler
- Each pipeline stage processes one morsel at a time
- Pipeline breakers (hash table build, sort) use thread-local state → merge
- Advantages over Volcano-style exchange: better cache locality, adaptive load balancing

### Vectorized vs Compiled Execution
- **Vectorized** (DuckDB): interpret operators but process vectors of data. Simpler to implement, good SIMD utilization.
- **Compiled** (Spark Tungsten, HyPer): generate native code for each query. Higher peak performance but much more complex.
- **Our choice**: Start vectorized (simpler), add JIT compilation later if needed.

---

## Competitive Landscape Summary

| Feature | SQLite | DuckDB | ClickHouse | Spark | ArcticDB (target) |
|---------|--------|--------|------------|-------|-------------------|
| Embedded | Yes | Yes | No | No | Yes |
| Single file | Yes | Yes | No | No | Yes |
| OLAP optimized | No | Yes | Yes | Yes | Yes |
| Columnar | No | Yes | Yes | Yes | Yes |
| Full CRUD | Yes | Yes | Limited | N/A | Yes |
| Vectorized | No | Yes | Yes | Partial | Yes |
| AQP | No | No | Partial | Partial | Yes (differentiator) |
| C ABI | Yes | Yes | No | No | Yes |
| Rust native | No | No | No | No | Yes |
| Compression | No | Yes | Yes | N/A | Yes |
| JOINs | Yes | Yes | Yes | Yes | Yes |
| Window functions | Yes | Yes | Yes | Yes | Yes |

**ArcticDB's differentiators**: Rust-native + embedded + single-file + first-class AQP + configurable performance profile + C ABI.
