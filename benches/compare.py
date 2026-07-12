#!/usr/bin/env python3
"""
TurBoADB vs SQLite vs DuckDB vs Polars — head-to-head benchmark.

Usage:
    python benches/compare.py [--scales 1000,10000,100000,1000000] [--iterations 10] [--output bench_results]

Requirements:
    pip install duckdb polars

TurBoADB is invoked via the compiled CLI:  cargo run --release -- query <db_path> "<sql>"
"""

import argparse
import csv
import json
import os
import resource
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Callable

# ─── Optional imports ─────────────────────────────────────────────────────────

try:
    import duckdb
    HAS_DUCKDB = True
except ImportError:
    HAS_DUCKDB = False
    print("WARNING: duckdb not installed — skipping DuckDB benchmarks", file=sys.stderr)

try:
    import polars as pl
    HAS_POLARS = True
except ImportError:
    HAS_POLARS = False
    print("WARNING: polars not installed — skipping Polars benchmarks", file=sys.stderr)

# ─── Data generation ──────────────────────────────────────────────────────────

def generate_data(n: int, seed: int = 42) -> list[tuple]:
    """Deterministic data generation: (id, user_id, status, country, level, amount, ts)."""
    import random
    rng = random.Random(seed)
    rows = []
    ts = 1_700_000_000
    for i in range(n):
        rows.append((
            i,                          # id (unique)
            rng.randint(0, 9999),       # user_id (10K users)
            rng.randint(0, 2),          # status (0-2, 3 values)
            rng.randint(0, 9),          # country (0-9, 10 values)
            rng.randint(0, 999),        # level (0-999)
            round(rng.uniform(0, 10000), 2),  # amount (float)
            ts + i,                     # ts (monotonic)
        ))
    return rows

SCHEMA_SQL = """
CREATE TABLE events (
    id      BIGINT,
    user_id BIGINT,
    status  BIGINT,
    country BIGINT,
    level   BIGINT,
    amount  DOUBLE,
    ts      BIGINT
)
"""

# ─── Query workload ───────────────────────────────────────────────────────────

QUERIES = [
    # ── Full scan aggregation ──────────────────────────────────────────────────
    ("Q01_count_star",        "full_scan",       "SELECT COUNT(*) FROM events"),
    ("Q02_sum_amount",        "full_scan",       "SELECT SUM(amount) FROM events"),
    ("Q03_avg_level",         "full_scan",       "SELECT AVG(level) FROM events"),
    ("Q04_min_max",           "full_scan",       "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
    ("Q04b_count_sum_avg",    "full_scan",       "SELECT COUNT(*), SUM(amount), AVG(level) FROM events"),
    # ── Filtered aggregation ───────────────────────────────────────────────────
    ("Q05_count_eq",          "filtered_agg",    "SELECT COUNT(*) FROM events WHERE status = 1"),
    ("Q06_sum_range",         "filtered_agg",    "SELECT SUM(amount) FROM events WHERE level > 500"),
    ("Q07_count_compound",    "filtered_agg",    "SELECT COUNT(*) FROM events WHERE country = 3 AND level > 200"),
    ("Q08_avg_filtered",      "filtered_agg",    "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
    ("Q08b_sum_not_eq",       "filtered_agg",    "SELECT SUM(amount) FROM events WHERE status != 2"),
    # ── GROUP BY ──────────────────────────────────────────────────────────────
    ("Q09_group_3",           "group_by",        "SELECT status, COUNT(*) FROM events GROUP BY status"),
    ("Q10_group_10",          "group_by",        "SELECT country, SUM(amount) FROM events GROUP BY country"),
    ("Q11_group_30",          "group_by",        "SELECT status, country, AVG(level) FROM events GROUP BY status, country"),
    ("Q12_group_hc",          "group_by",        "SELECT user_id, COUNT(*) FROM events GROUP BY user_id LIMIT 100"),
    # ── GROUP BY + filter ─────────────────────────────────────────────────────
    ("Q13_group_filter",      "group_filter",    "SELECT country, SUM(amount) FROM events WHERE status = 0 GROUP BY country"),
    ("Q14_group_filter2",     "group_filter",    "SELECT status, AVG(level) FROM events WHERE level > 500 GROUP BY status"),
    # ── ORDER BY LIMIT (TopN) ─────────────────────────────────────────────────
    ("Q15_top10_desc",        "topn",            "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
    ("Q15b_top10_asc",        "topn",            "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
    ("Q15c_top100",           "topn",            "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
    ("Q15d_top10_multikey",   "topn",            "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
    ("Q15e_top10_offset",     "topn",            "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10 OFFSET 5"),
    # ── GROUP + ORDER + LIMIT ─────────────────────────────────────────────────
    ("Q16_group_top5",        "group_topn",      "SELECT country, SUM(amount) as total FROM events GROUP BY country ORDER BY total DESC LIMIT 5"),
    ("Q16b_group_filter_top", "group_topn",      "SELECT status, COUNT(*) AS cnt FROM events WHERE level > 200 GROUP BY status ORDER BY cnt DESC LIMIT 3"),
    # ── Multi-aggregate (single scan) ─────────────────────────────────────────
    ("Q17_5aggs",             "multi_agg",       "SELECT COUNT(*), SUM(amount), AVG(level), MIN(amount), MAX(amount) FROM events"),
    ("Q17b_group_multi",      "multi_agg",       "SELECT status, COUNT(*), SUM(amount), AVG(level) FROM events GROUP BY status"),
    # ── Window functions ──────────────────────────────────────────────────────
    ("Q18_row_number",        "window",          "SELECT amount, ROW_NUMBER() OVER (ORDER BY amount DESC) FROM events LIMIT 10"),
    ("Q18b_rank_partition",   "window",          "SELECT status, level, RANK() OVER (PARTITION BY status ORDER BY level DESC) FROM events LIMIT 20"),
    # ── Scalar functions ──────────────────────────────────────────────────────
    ("Q19_abs_filter",        "scalar",          "SELECT COUNT(*) FROM events WHERE ABS(level - 500) < 100"),
    ("Q19b_coalesce",         "scalar",          "SELECT SUM(amount) FROM events WHERE level > 0"),
]

AQP_QUERIES = [
    ("Q20_approx_count_distinct", "aqp", "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
    ("Q21_approx_p99",            "aqp", "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
]

CRUD_QUERIES = [
    ("Q17_insert_batch",  "crud", None),  # handled specially
    ("Q18_update",        "crud", "UPDATE events SET level = 1 WHERE user_id = 42 AND id < 100"),
    ("Q19_delete",        "crud", "DELETE FROM events WHERE status = 2 AND country = 5 AND id < 100"),
]

# ─── Timing utility ───────────────────────────────────────────────────────────

def time_query(fn: Callable, warmup: int = 2, iterations: int = 5) -> dict:
    for _ in range(warmup):
        try:
            fn()
        except Exception:
            pass

    times = []
    rss_deltas = []
    for _ in range(iterations):
        before_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        t0 = time.perf_counter()
        try:
            fn()
        except Exception as e:
            return {"error": str(e), "median_ms": None, "p95_ms": None, "min_ms": None}
        elapsed = (time.perf_counter() - t0) * 1000
        after_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        times.append(elapsed)
        rss_deltas.append(after_rss - before_rss)

    times.sort()
    return {
        "median_ms": statistics.median(times),
        "p95_ms": times[int(len(times) * 0.95)],
        "min_ms": min(times),
        "mean_ms": statistics.mean(times),
        "query_memory_kb": statistics.median(rss_deltas),
    }

# ─── Engine setup / teardown ──────────────────────────────────────────────────

class SQLiteEngine:
    def __init__(self, data: list[tuple]):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute(SCHEMA_SQL)
        self.conn.executemany(
            "INSERT INTO events VALUES (?,?,?,?,?,?,?)", data
        )
        self.conn.commit()

    def run(self, sql: str):
        self.conn.execute(sql).fetchall()

    def file_size_bytes(self) -> int:
        return 0  # in-memory

    def close(self):
        self.conn.close()


class DuckDBEngine:
    def __init__(self, data: list[tuple]):
        if not HAS_DUCKDB:
            raise ImportError("duckdb not available")
        self.conn = duckdb.connect(":memory:")
        self.conn.execute(SCHEMA_SQL)
        self.conn.executemany(
            "INSERT INTO events VALUES (?,?,?,?,?,?,?)", data
        )

    def run(self, sql: str):
        self.conn.execute(sql).fetchall()

    def file_size_bytes(self) -> int:
        return 0  # in-memory

    def close(self):
        self.conn.close()


class PolarsEngine:
    def __init__(self, data: list[tuple]):
        if not HAS_POLARS:
            raise ImportError("polars not available")
        import polars as pl
        self.df = pl.DataFrame(
            data,
            schema=["id", "user_id", "status", "country", "level", "amount", "ts"],
            orient="row",
        )

    def run(self, sql: str):
        # Polars supports SQL via SQLContext
        ctx = pl.SQLContext(events=self.df)
        ctx.execute(sql).collect()

    def file_size_bytes(self) -> int:
        return self.df.estimated_size()

    def close(self):
        pass


class TurBoADBEngine:
    def __init__(self, data: list[tuple]):
        self._tmpdir = tempfile.mkdtemp(prefix="tba_bench_")
        self.db_path = os.path.join(self._tmpdir, "bench.tba")
        self._insert(data)

    def _run_cli(self, sql: str) -> str:
        result = subprocess.run(
            ["cargo", "run", "--release", "--quiet", "--", self.db_path, sql],
            capture_output=True,
            text=True,
            cwd=Path(__file__).parent.parent,
            timeout=120,
        )
        if result.returncode != 0:
            raise RuntimeError(f"tba CLI failed: {result.stderr}")
        return result.stdout

    def _insert(self, data: list[tuple]):
        self._run_cli(SCHEMA_SQL.strip())
        batch_size = 500
        for i in range(0, len(data), batch_size):
            batch = data[i:i + batch_size]
            vals = ", ".join(
                f"({r[0]}, {r[1]}, {r[2]}, {r[3]}, {r[4]}, {r[5]}, {r[6]})"
                for r in batch
            )
            self._run_cli(f"INSERT INTO events VALUES {vals}")

    def run(self, sql: str):
        self._run_cli(sql)

    def file_size_bytes(self) -> int:
        try:
            return os.path.getsize(self.db_path)
        except FileNotFoundError:
            return 0

    def close(self):
        import shutil
        shutil.rmtree(self._tmpdir, ignore_errors=True)


# ─── Benchmark runners ────────────────────────────────────────────────────────

def run_standard_queries(engines: dict, iterations: int) -> list[dict]:
    results = []
    for qname, category, sql in QUERIES:
        row = {"query": qname, "sql": sql, "category": category}
        for eng_name, eng in engines.items():
            timings = time_query(lambda e=eng, s=sql: e.run(s), iterations=iterations)
            row[eng_name] = timings
            ms = timings.get("median_ms")
            ms_str = f"{ms:.1f}ms" if ms is not None else "ERR"
            print(f"  {qname} [{eng_name}]: {ms_str}")
        results.append(row)
    return results


def run_aqp_queries(engines: dict, iterations: int) -> list[dict]:
    results = []
    for qname, category, sql in AQP_QUERIES:
        row = {"query": qname, "sql": sql, "category": category}
        for eng_name in ["turboADB"]:
            if eng_name not in engines:
                continue
            eng = engines[eng_name]
            timings = time_query(lambda e=eng, s=sql: e.run(s), iterations=iterations)
            row[eng_name] = timings
            ms = timings.get("median_ms")
            print(f"  {qname} [{eng_name}]: {ms:.1f}ms" if ms else f"  {qname} [{eng_name}]: ERR")
        results.append(row)
    return results


def benchmark_file_size(data: list[tuple]) -> dict:
    result = {"rows": len(data)}
    engines_for_size = {}
    if HAS_DUCKDB:
        with tempfile.NamedTemporaryFile(suffix=".duckdb", delete=True) as f:
            db_path = f.name
        # delete=True closes+removes the file; DuckDB creates it fresh
        conn = duckdb.connect(db_path)
        conn.execute(SCHEMA_SQL)
        conn.executemany("INSERT INTO events VALUES (?,?,?,?,?,?,?)", data)
        conn.close()
        result["duckdb_bytes"] = os.path.getsize(db_path)
        os.unlink(db_path)

    with tempfile.NamedTemporaryFile(suffix=".sqlite", delete=False) as f:
        db_path = f.name
    conn = sqlite3.connect(db_path)
    conn.execute(SCHEMA_SQL)
    conn.executemany("INSERT INTO events VALUES (?,?,?,?,?,?,?)", data)
    conn.commit()
    conn.isolation_level = None  # autocommit for VACUUM
    conn.execute("VACUUM")
    conn.close()
    result["sqlite_bytes"] = os.path.getsize(db_path)
    os.unlink(db_path)

    # Polars parquet export as reference
    if HAS_POLARS:
        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            pq_path = f.name
        df = pl.DataFrame(data, schema=["id","user_id","status","country","level","amount","ts"], orient="row")
        df.write_parquet(pq_path)
        result["parquet_bytes"] = os.path.getsize(pq_path)
        os.unlink(pq_path)

    # Raw CSV as uncompressed baseline
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False, mode="w") as f:
        w = csv.writer(f)
        w.writerow(["id","user_id","status","country","level","amount","ts"])
        w.writerows(data)
        csv_path = f.name
    result["csv_bytes"] = os.path.getsize(csv_path)
    os.unlink(csv_path)

    return result


def benchmark_cold_start(engines_fn: dict[str, Callable]) -> dict:
    """Measure open-to-first-query latency for each engine."""
    result = {}
    for eng_name, setup_fn in engines_fn.items():
        times = []
        for _ in range(3):
            t0 = time.perf_counter()
            eng = setup_fn()
            eng.run("SELECT COUNT(*) FROM events")
            elapsed = (time.perf_counter() - t0) * 1000
            eng.close()
            times.append(elapsed)
        result[eng_name] = {
            "cold_start_ms": statistics.median(times),
            "min_ms": min(times),
        }
    return result


def benchmark_memory(engines: dict, sql: str, iterations: int = 5) -> dict:
    result = {}
    for eng_name, eng in engines.items():
        deltas = []
        for _ in range(iterations):
            before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            eng.run(sql)
            after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            deltas.append(after - before)
        result[eng_name] = {
            "query_memory_kb": statistics.median(deltas),
            "peak_delta_kb": max(deltas),
        }
    return result


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="TurBoADB comparative benchmark")
    parser.add_argument("--scales", default="1000,10000,100000",
                        help="Comma-separated row counts (default: 1000,10000,100000)")
    parser.add_argument("--iterations", type=int, default=5,
                        help="Benchmark iterations per query (default: 5)")
    parser.add_argument("--output", default="bench_results",
                        help="Output directory for result files (default: bench_results)")
    parser.add_argument("--no-turboADB", action="store_true",
                        help="Skip TurBoADB (useful if CLI isn't built)")
    args = parser.parse_args()

    scales = [int(s.strip()) for s in args.scales.split(",")]
    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    all_results = {"metadata": {"scales": scales, "iterations": args.iterations}, "results": []}
    file_sizes = []

    for n in scales:
        print(f"\n{'='*60}")
        print(f"Scale: {n:,} rows")
        print(f"{'='*60}")

        data = generate_data(n)

        # Build engines
        engines = {}
        engines["sqlite"] = SQLiteEngine(data)
        if HAS_DUCKDB:
            engines["duckdb"] = DuckDBEngine(data)
        if HAS_POLARS:
            engines["polars"] = PolarsEngine(data)
        # TurBoADB via CLI — only if CLI is available
        if not args.no_tbadb:
            try:
                engines["turboADB"] = TurBoADBEngine(data)
            except Exception as e:
                print(f"WARNING: Could not set up TurBoADB: {e}", file=sys.stderr)

        print("\n--- Standard queries ---")
        rows = run_standard_queries(engines, args.iterations)
        for row in rows:
            row["scale"] = n
            all_results["results"].append(row)

        print("\n--- AQP queries (TurBoADB only) ---")
        if not args.no_tbadb and "turboADB" in engines:
            aqp_rows = run_aqp_queries({"turboADB": engines["turboADB"]}, args.iterations)
            for row in aqp_rows:
                row["scale"] = n
                all_results["results"].append(row)

        print("\n--- File size comparison ---")
        fs = benchmark_file_size(data)
        fs["scale"] = n
        file_sizes.append(fs)
        for k, v in fs.items():
            if k != "scale" and "_bytes" in k:
                print(f"  {k}: {v/1024:.1f} KB ({v/fs['csv_bytes']*100:.0f}% of CSV)")

        print("\n--- Memory usage (SUM scan) ---")
        mem = benchmark_memory(engines, "SELECT SUM(amount) FROM events", iterations=3)
        for eng_name, stats in mem.items():
            print(f"  {eng_name}: {stats['query_memory_kb']:.0f} KB delta")

        for eng in engines.values():
            eng.close()

    # Write outputs
    with open(out_dir / "results.json", "w") as f:
        json.dump(all_results, f, indent=2)

    with open(out_dir / "file_sizes.json", "w") as f:
        json.dump(file_sizes, f, indent=2)

    print(f"\n✓ Results written to {out_dir}/")
    print(f"  results.json — timing data")
    print(f"  file_sizes.json — storage comparison")
    print(f"\nRun 'python benches/generate_charts.py' to produce charts.")


if __name__ == "__main__":
    main()
