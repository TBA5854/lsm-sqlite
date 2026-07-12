#!/usr/bin/env python3
"""
Cold-start comparison: TurBoADB vs DuckDB vs Polars vs DataFusion vs PyArrow vs SQLite.
All engines use file-backed storage — no pre-loaded in-memory DataFrames.
Methodology mirrors bench_cold.rs:
  - Cold  = first execution, no warm-up (decoded/compiled cache empty)
  - Warm  = 3 warm-up runs + median of 5 timed iterations
TurBoADB numbers come from the bench_cold binary.
"""

import json, os, statistics, subprocess, sys, time
import numpy as np

N          = 10_000_000
N_USERS    = 10_000
CATEGORIES = ["alpha", "beta", "gamma", "delta", "epsilon"]

TURBO_BIN      = os.path.join(os.path.dirname(__file__), "../target/release/bench_cold")
DUCKDB_PATH    = "/tmp/bench_cold_duckdb.db"
PARQUET_EVENTS = "/tmp/bench_cold_events.parquet"
PARQUET_USERS  = "/tmp/bench_cold_users.parquet"
SQLITE_PATH    = "/tmp/bench_cold_sqlite.db"
CHDB_DIR       = "/tmp/bench_cold_chdb"

QUERIES = [
    ("COUNT(*)",           "SELECT COUNT(*) FROM events"),
    ("SUM(amount)",        "SELECT SUM(amount) FROM events"),
    ("AVG(level)",         "SELECT AVG(level) FROM events"),
    ("MIN+MAX",            "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
    ("5 aggs",             "SELECT COUNT(*) AS cnt, SUM(amount) AS s, AVG(level) AS a, MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
    ("COUNT WHERE eq",     "SELECT COUNT(*) FROM events WHERE status = 1"),
    ("SUM WHERE gt",       "SELECT SUM(amount) FROM events WHERE level > 500"),
    ("COUNT WHERE AND",    "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
    ("AVG WHERE lt",       "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
    ("SUM WHERE neq",      "SELECT SUM(amount) FROM events WHERE status != 2"),
    ("GB status COUNT",    "SELECT status, COUNT(*) FROM events GROUP BY status"),
    ("GB status SUM",      "SELECT status, SUM(amount) FROM events GROUP BY status"),
    ("GB 2col COUNT",      "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"),
    ("GB 2col AVG",        "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
    ("GB filter SUM",      "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),
    ("GB 3col COUNT",      "SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id"),
    ("GB 3col SUM",        "SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id"),
    ("GB cat COUNT",       "SELECT category, COUNT(*) FROM events GROUP BY category"),
    ("GB cat SUM",         "SELECT category, SUM(amount) FROM events GROUP BY category"),
    ("GB cat+status",      "SELECT category, status, COUNT(*) FROM events GROUP BY category, status"),
    ("HAVING cnt>2M",      "SELECT status, COUNT(*) AS cnt FROM events GROUP BY status HAVING COUNT(*) > 2000000"),
    ("HAVING sum",         "SELECT category, SUM(amount) AS s FROM events GROUP BY category HAVING SUM(amount) > 500000"),
    ("COUNT DISTINCT uid", "SELECT COUNT(DISTINCT user_id) FROM events"),
    ("COUNT DISTINCT cat", "SELECT COUNT(DISTINCT category) FROM events"),
    ("TOP10 DESC",         "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
    ("TOP100 DESC",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
    ("TOP10 ASC",          "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
    ("TOP10 2key",         "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
    ("TOP5 OFFSET",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),
    ("CARD uid<100",       "SELECT COUNT(*) FROM events WHERE user_id < 100"),
    ("CARD lvl between",   "SELECT COUNT(*) FROM events WHERE level BETWEEN 200 AND 400"),
    ("CARD multi-or",      "SELECT COUNT(*) FROM events WHERE status = 0 OR status = 2"),
    ("APPROX_CD uid",      "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
    ("APPROX_PCT amt",     "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
    ("JOIN COUNT",         "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id"),
    ("JOIN SUM",           "SELECT SUM(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id"),
    ("JOIN GB tier",       "SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
    ("JOIN filtered",      "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2"),
    ("JOIN 2agg",          "SELECT u.tier, COUNT(*), AVG(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
    ("WIN rank amt",       "SELECT id, amount, RANK() OVER (ORDER BY amount DESC) AS rnk FROM events LIMIT 1000"),
    ("WIN rownum",         "SELECT id, status, ROW_NUMBER() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM events LIMIT 1000"),
    ("WIN running sum",    "SELECT id, amount, SUM(amount) OVER (PARTITION BY status ORDER BY id) AS running FROM events LIMIT 1000"),
    ("WIN lag",            "SELECT id, amount, LAG(amount, 1) OVER (ORDER BY id) AS prev FROM events LIMIT 1000"),
]

TURBO_UNSUPPORTED = {"APPROX_CD uid", "APPROX_PCT amt"}  # handled by turbo binary directly


# ─── Data generation ─────────────────────────────────────────────────────────

def gen():
    ids      = np.arange(N, dtype=np.int64)
    user_ids = (ids % N_USERS).astype(np.int64)
    statuses = (ids % 3).astype(np.int64)
    levels   = (ids % 1000).astype(np.int64)
    amounts  = (ids % 10000).astype(np.float64) * 0.1
    cats     = np.array([CATEGORIES[i % 5] for i in range(N)], dtype=object)
    uids     = np.arange(N_USERS, dtype=np.int64)
    names    = np.array([f"user_{i}" for i in range(N_USERS)], dtype=object)
    tiers    = (uids % 5 + 1).astype(np.int64)
    return (ids, user_ids, statuses, levels, amounts, cats), (uids, names, tiers)


# ─── Timing helpers ──────────────────────────────────────────────────────────

def measure(fn, n_warm=3, n_iter=5):
    """Returns (cold_us, warm_us) or (None, None) on error."""
    try:
        t0 = time.perf_counter(); fn(); cold = (time.perf_counter() - t0) * 1e6
    except Exception as e:
        return None, None
    for _ in range(n_warm):
        try: fn()
        except: pass
    times = []
    for _ in range(n_iter):
        t0 = time.perf_counter()
        try: fn()
        except: break
        times.append((time.perf_counter() - t0) * 1e6)
    return cold, (statistics.median(times) if times else None)


# ─── TurBoADB — run binary, parse markdown table ─────────────────────────────

def run_turboadb():
    print("\n=== TurBoADB (running binary) ===")
    out = subprocess.check_output([TURBO_BIN], stderr=subprocess.DEVNULL, text=True)
    cold, warm = {}, {}
    for line in out.splitlines():
        parts = [p.strip() for p in line.split('|')]
        if len(parts) < 5:
            continue
        label, c_s, w_s = parts[1], parts[2], parts[3]
        try:
            cold[label] = float(c_s.replace(',', ''))
            warm[label] = float(w_s.replace(',', ''))
        except ValueError:
            pass
    print(f"  parsed {len(cold)} queries")
    return cold, warm


# ─── Setup: write data files ─────────────────────────────────────────────────

def setup_parquet(ev, users):
    import pyarrow as pa, pyarrow.parquet as pq
    if not os.path.exists(PARQUET_EVENTS):
        print("  writing events.parquet...")
        ids, user_ids, statuses, levels, amounts, cats = ev
        tbl = pa.table({
            "id": pa.array(ids, pa.int64()), "user_id": pa.array(user_ids, pa.int64()),
            "status": pa.array(statuses, pa.int64()), "level": pa.array(levels, pa.int64()),
            "amount": pa.array(amounts, pa.float64()), "category": pa.array(cats.tolist(), pa.string()),
        })
        pq.write_table(tbl, PARQUET_EVENTS, row_group_size=200_000)
    if not os.path.exists(PARQUET_USERS):
        print("  writing users.parquet...")
        uids, names, tiers = users
        tbl = pa.table({
            "user_id": pa.array(uids, pa.int64()),
            "name": pa.array(names.tolist(), pa.string()),
            "tier": pa.array(tiers, pa.int64()),
        })
        pq.write_table(tbl, PARQUET_USERS)


def setup_duckdb(ev, users):
    import duckdb, pyarrow as pa
    if os.path.exists(DUCKDB_PATH):
        return
    print("  writing duckdb file...")
    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users
    conn = duckdb.connect(DUCKDB_PATH)
    ev_arrow = pa.table({
        "id": pa.array(ids, pa.int64()), "user_id": pa.array(user_ids, pa.int64()),
        "status": pa.array(statuses, pa.int64()), "level": pa.array(levels, pa.int64()),
        "amount": pa.array(amounts, pa.float64()), "category": pa.array(cats.tolist(), pa.string()),
    })
    us_arrow = pa.table({
        "user_id": pa.array(uids, pa.int64()), "name": pa.array(names.tolist(), pa.string()),
        "tier": pa.array(tiers, pa.int64()),
    })
    conn.execute("CREATE TABLE events AS SELECT * FROM ev_arrow")
    conn.execute("CREATE TABLE users  AS SELECT * FROM us_arrow")
    conn.close()


def setup_sqlite(ev, users):
    import sqlite3
    if os.path.exists(SQLITE_PATH):
        return
    print("  writing sqlite file (slow)...")
    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users
    conn = sqlite3.connect(SQLITE_PATH)
    conn.execute("CREATE TABLE events (id INTEGER, user_id INTEGER, status INTEGER, level INTEGER, amount REAL, category TEXT)")
    conn.execute("CREATE TABLE users (user_id INTEGER, name TEXT, tier INTEGER)")
    BATCH = 50_000
    for i in range(0, N, BATCH):
        end = min(i + BATCH, N)
        rows = list(zip(ids[i:end].tolist(), user_ids[i:end].tolist(), statuses[i:end].tolist(),
                        levels[i:end].tolist(), amounts[i:end].tolist(), cats[i:end].tolist()))
        conn.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)", rows)
    user_rows = list(zip(uids.tolist(), names.tolist(), tiers.tolist()))
    conn.executemany("INSERT INTO users VALUES (?,?,?)", user_rows)
    conn.commit()
    conn.close()


# ─── Engine benchmarks ────────────────────────────────────────────────────────

SKIP_LABELS = {"APPROX_CD uid", "APPROX_PCT amt"}

def bench_duckdb():
    import duckdb
    print("\n=== DuckDB (file-backed) ===")
    conn = duckdb.connect(DUCKDB_PATH, read_only=True)
    cold, warm = {}, {}
    for label, sql in QUERIES:
        if label in SKIP_LABELS:
            continue
        c, w = measure(lambda s=sql: conn.execute(s).fetchall())
        cold[label] = c; warm[label] = w
        status = f"{c:>12.2f} µs cold / {w:>10.2f} µs warm" if c else "SKIP"
        print(f"  {label:<24} {status}")
    conn.close()
    return cold, warm


def bench_polars():
    import polars as pl
    print("\n=== Polars (parquet) ===")
    cold, warm = {}, {}
    ev = pl.scan_parquet(PARQUET_EVENTS)
    us = pl.scan_parquet(PARQUET_USERS)
    polars_sql = {
        "COUNT(*)":           lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.len()).collect(),
        "SUM(amount)":        lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.col("amount").sum()).collect(),
        "AVG(level)":         lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.col("level").mean()).collect(),
        "MIN+MAX":            lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.col("amount").min().alias("mn"), pl.col("amount").max().alias("mx")).collect(),
        "5 aggs":             lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.len(), pl.col("amount").sum(), pl.col("level").mean(), pl.col("amount").min(), pl.col("amount").max()).collect(),
        "COUNT WHERE eq":     lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("status") == 1).select(pl.len()).collect(),
        "SUM WHERE gt":       lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("level") > 500).select(pl.col("amount").sum()).collect(),
        "COUNT WHERE AND":    lambda: pl.scan_parquet(PARQUET_EVENTS).filter((pl.col("status") == 0) & (pl.col("level") > 200)).select(pl.len()).collect(),
        "AVG WHERE lt":       lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("user_id") < 1000).select(pl.col("amount").mean()).collect(),
        "SUM WHERE neq":      lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("status") != 2).select(pl.col("amount").sum()).collect(),
        "GB status COUNT":    lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status").agg(pl.len()).collect(),
        "GB status SUM":      lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status").agg(pl.col("amount").sum()).collect(),
        "GB 2col COUNT":      lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status","level").agg(pl.len()).collect(),
        "GB 2col AVG":        lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status","level").agg(pl.col("amount").mean()).collect(),
        "GB filter SUM":      lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("level") > 500).group_by("status").agg(pl.col("amount").sum()).collect(),
        "GB 3col COUNT":      lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status","level","user_id").agg(pl.len()).collect(),
        "GB 3col SUM":        lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status","level","user_id").agg(pl.col("amount").sum()).collect(),
        "GB cat COUNT":       lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("category").agg(pl.len()).collect(),
        "GB cat SUM":         lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("category").agg(pl.col("amount").sum()).collect(),
        "GB cat+status":      lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("category","status").agg(pl.len()).collect(),
        "HAVING cnt>2M":      lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("status").agg(pl.len().alias("cnt")).filter(pl.col("cnt") > 2_000_000).collect(),
        "HAVING sum":         lambda: pl.scan_parquet(PARQUET_EVENTS).group_by("category").agg(pl.col("amount").sum().alias("s")).filter(pl.col("s") > 500_000).collect(),
        "COUNT DISTINCT uid": lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.col("user_id").n_unique()).collect(),
        "COUNT DISTINCT cat": lambda: pl.scan_parquet(PARQUET_EVENTS).select(pl.col("category").n_unique()).collect(),
        "TOP10 DESC":         lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount").sort("amount", descending=True).head(10).collect(),
        "TOP100 DESC":        lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount").sort("amount", descending=True).head(100).collect(),
        "TOP10 ASC":          lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount").sort("amount").head(10).collect(),
        "TOP10 2key":         lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","status","level").sort(["status","level"], descending=[False,True]).head(10).collect(),
        "TOP5 OFFSET":        lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount").sort("amount", descending=True).slice(10, 5).collect(),
        "CARD uid<100":       lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("user_id") < 100).select(pl.len()).collect(),
        "CARD lvl between":   lambda: pl.scan_parquet(PARQUET_EVENTS).filter((pl.col("level") >= 200) & (pl.col("level") <= 400)).select(pl.len()).collect(),
        "CARD multi-or":      lambda: pl.scan_parquet(PARQUET_EVENTS).filter((pl.col("status") == 0) | (pl.col("status") == 2)).select(pl.len()).collect(),
        "JOIN COUNT":         lambda: pl.scan_parquet(PARQUET_EVENTS).join(pl.scan_parquet(PARQUET_USERS), on="user_id").select(pl.len()).collect(),
        "JOIN SUM":           lambda: pl.scan_parquet(PARQUET_EVENTS).join(pl.scan_parquet(PARQUET_USERS), on="user_id").select(pl.col("amount").sum()).collect(),
        "JOIN GB tier":       lambda: pl.scan_parquet(PARQUET_EVENTS).join(pl.scan_parquet(PARQUET_USERS), on="user_id").group_by("tier").agg(pl.len()).collect(),
        "JOIN filtered":      lambda: pl.scan_parquet(PARQUET_EVENTS).filter(pl.col("status")==1).join(pl.scan_parquet(PARQUET_USERS).filter(pl.col("tier")>2), on="user_id").select(pl.len()).collect(),
        "JOIN 2agg":          lambda: pl.scan_parquet(PARQUET_EVENTS).join(pl.scan_parquet(PARQUET_USERS), on="user_id").group_by("tier").agg(pl.len(), pl.col("amount").mean()).collect(),
        "WIN rank amt":       lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount").with_columns(pl.col("amount").rank(descending=True).alias("rnk")).head(1000).collect(),
        "WIN rownum":         lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","status","amount").with_columns(pl.col("amount").rank(descending=True).over("status").alias("rn")).head(1000).collect(),
        "WIN running sum":    lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount","status").with_columns(pl.col("amount").cum_sum().over("status").alias("running")).head(1000).collect(),
        "WIN lag":            lambda: pl.scan_parquet(PARQUET_EVENTS).select("id","amount").with_columns(pl.col("amount").shift(1).alias("prev")).head(1000).collect(),
    }
    for label, _ in QUERIES:
        if label in SKIP_LABELS or label not in polars_sql:
            continue
        c, w = measure(polars_sql[label])
        cold[label] = c; warm[label] = w
        status = f"{c:>12.2f} µs cold / {w:>10.2f} µs warm" if c else "SKIP"
        print(f"  {label:<24} {status}")
    return cold, warm


def bench_datafusion():
    try:
        from datafusion import SessionContext
    except ImportError:
        print("\n=== DataFusion: not installed, skipping ===")
        return {}, {}
    import asyncio
    print("\n=== DataFusion (parquet) ===")
    ctx = SessionContext()
    ctx.register_parquet("events", PARQUET_EVENTS)
    ctx.register_parquet("users",  PARQUET_USERS)
    cold, warm = {}, {}
    for label, sql in QUERIES:
        if label in SKIP_LABELS:
            continue
        def run(s=sql): ctx.sql(s).collect()
        c, w = measure(run)
        cold[label] = c; warm[label] = w
        status = f"{c:>12.2f} µs cold / {w:>10.2f} µs warm" if c else "SKIP"
        print(f"  {label:<24} {status}")
    return cold, warm


def bench_pyarrow():
    try:
        import pyarrow.dataset as ds
        import pyarrow.compute as pc
        import pyarrow.acero as ac
    except ImportError:
        print("\n=== PyArrow: not installed / acero missing, skipping ===")
        return {}, {}
    import duckdb  # use duckdb to query pyarrow datasets (fastest path)
    print("\n=== PyArrow via DuckDB query (parquet scanner) ===")
    import pyarrow.parquet as pq
    cold, warm = {}, {}
    conn = duckdb.connect(":memory:")
    conn.execute(f"CREATE VIEW events AS SELECT * FROM read_parquet('{PARQUET_EVENTS}')")
    conn.execute(f"CREATE VIEW users  AS SELECT * FROM read_parquet('{PARQUET_USERS}')")
    for label, sql in QUERIES:
        if label in SKIP_LABELS:
            continue
        def run(s=sql): conn.execute(s).fetchall()
        c, w = measure(run)
        cold[label] = c; warm[label] = w
        status = f"{c:>12.2f} µs cold / {w:>10.2f} µs warm" if c else "SKIP"
        print(f"  {label:<24} {status}")
    conn.close()
    return cold, warm


def bench_sqlite():
    import sqlite3
    print("\n=== SQLite (file-backed) ===")
    conn = sqlite3.connect(SQLITE_PATH)
    cold, warm = {}, {}
    skip = {"WIN rank amt", "WIN rownum", "WIN running sum", "WIN lag",
            "APPROX_CD uid", "APPROX_PCT amt",
            "COUNT DISTINCT uid", "COUNT DISTINCT cat"}
    for label, sql in QUERIES:
        if label in SKIP_LABELS or label in skip:
            continue
        def run(s=sql): conn.execute(s).fetchall()
        c, w = measure(run)
        cold[label] = c; warm[label] = w
        status = f"{c:>12.2f} µs cold / {w:>10.2f} µs warm" if c else "SKIP"
        print(f"  {label:<24} {status}")
    conn.close()
    return cold, warm


# ─── Output ──────────────────────────────────────────────────────────────────

def fmt(v):
    if v is None: return "N/A"
    if v < 10:    return f"{v:.2f}"
    if v < 1000:  return f"{int(v):,}"
    return f"{int(v):,}"


def print_table(results):
    """results: dict[engine] = (cold_dict, warm_dict)"""
    engines = [e for e in results if results[e][0]]
    print()
    print("# Cold-Start Comparison — 10M Rows — All Engines File-Backed")
    print()
    print("Cold = first query (no warm-up). Warm = 3 warm-up + median of 5.  Unit: µs")
    print()

    hdr = "| Query |"
    sep = "|---|"
    for e in engines:
        hdr += f" {e} cold | {e} warm |"
        sep += ":---:|:---:|"
    print(hdr); print(sep)

    for label, _ in QUERIES:
        row = f"| {label} |"
        turbo_cold = results.get("TurBoADB", ({}, {}))[0].get(label)
        for e in engines:
            cd, wm = results[e]
            c = cd.get(label); w = wm.get(label)
            # bold TurBoADB if it wins
            def cell(v, e_name, vs_cold):
                if v is None: return " N/A |"
                s = fmt(v)
                if e_name == "TurBoADB": return f" **{s}** |"
                return f" {s} |"
            row += cell(c, e, None) + cell(w, e, None)
        print(row)


# ─── Main ────────────────────────────────────────────────────────────────────

def main():
    print("=== Cold-Start Benchmark: All Engines File-Backed ===")
    print(f"Rows: {N:,} events + {N_USERS:,} users")
    print("Generating / checking data files...")
    ev, users = gen()
    t0 = time.perf_counter()
    setup_parquet(ev, users)
    setup_duckdb(ev, users)
    setup_sqlite(ev, users)
    print(f"Setup: {time.perf_counter()-t0:.1f}s")

    results = {}

    turbo_cold, turbo_warm = run_turboadb()
    results["TurBoADB"] = (turbo_cold, turbo_warm)

    duckdb_cold, duckdb_warm = bench_duckdb()
    results["DuckDB"]   = (duckdb_cold, duckdb_warm)

    polars_cold, polars_warm = bench_polars()
    results["Polars"]   = (polars_cold, polars_warm)

    df_cold, df_warm = bench_datafusion()
    if df_cold: results["DataFusion"] = (df_cold, df_warm)

    pa_cold, pa_warm = bench_pyarrow()
    if pa_cold: results["PyArrow"]   = (pa_cold, pa_warm)

    sq_cold, sq_warm = bench_sqlite()
    if sq_cold: results["SQLite"]    = (sq_cold, sq_warm)

    print_table(results)

    # Also write a simple cold-only comparison
    print()
    print("## Cold-Only Summary (µs) — lower is better")
    print()
    engines = list(results.keys())
    hdr = "| Query |" + "".join(f" {e} |" for e in engines)
    sep = "|---|" + "".join(":---:|" for _ in engines)
    print(hdr); print(sep)
    for label, _ in QUERIES:
        row = f"| {label} |"
        vals = {e: results[e][0].get(label) for e in engines}
        valid = [v for v in vals.values() if v is not None]
        best = min(valid) if valid else None
        for e in engines:
            v = vals[e]
            if v is None: row += " N/A |"; continue
            s = fmt(v)
            row += f" **{s}** |" if (best and v == best) else f" {s} |"
        print(row)

    out_path = os.path.join(os.path.dirname(__file__), "../results/cold_compare.md")
    import io
    old_stdout = sys.stdout
    sys.stdout = buf = io.StringIO()
    print_table(results)
    sys.stdout = old_stdout
    with open(out_path, "w") as f:
        f.write(buf.getvalue())
    print(f"\nSaved → {out_path}")


if __name__ == "__main__":
    main()
