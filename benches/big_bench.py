#!/usr/bin/env python3
"""
Big benchmark: TurBoADB vs DuckDB vs Polars vs DataFusion vs chdb vs PyArrow vs pandas.
10M-row events table + 10K-row users table for JOINs.
Covers: simple aggs, filtered aggs, GROUP BY, HAVING, DISTINCT, TopN, JOINs, window functions, string ops.

Usage: python benches/big_bench.py
TurBoADB results loaded from results/bench_big.md (run: cargo run --release --bin bench_big).
"""

import json
import os
import sqlite3
import statistics
import sys
import time

import numpy as np

N = 10_000_000
N_USERS = 10_000
CATEGORIES = ["alpha", "beta", "gamma", "delta", "epsilon"]
WARMUP = 2
ITERATIONS = 5

SKIP = "SKIP"
NA = "N/A"

# ─── Schema ───────────────────────────────────────────────────────────────────
# events(id, user_id, status, level, amount, category)
# users(user_id, name, tier)

QUERIES = [
    # ── Simple aggregates ──────────────────────────────────────────────────
    ("COUNT(*)",          "SELECT COUNT(*) FROM events"),
    ("SUM(amount)",       "SELECT SUM(amount) FROM events"),
    ("AVG(level)",        "SELECT AVG(level) FROM events"),
    ("MIN+MAX",           "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
    ("5 aggs",            "SELECT COUNT(*) AS cnt, SUM(amount) AS s, AVG(level) AS a, MIN(amount) AS mn, MAX(amount) AS mx FROM events"),

    # ── Filtered aggregates ────────────────────────────────────────────────
    ("COUNT WHERE eq",    "SELECT COUNT(*) FROM events WHERE status = 1"),
    ("SUM WHERE gt",      "SELECT SUM(amount) FROM events WHERE level > 500"),
    ("COUNT WHERE AND",   "SELECT COUNT(*) FROM events WHERE status = 0 AND level > 200"),
    ("AVG WHERE lt",      "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
    ("SUM WHERE neq",     "SELECT SUM(amount) FROM events WHERE status != 2"),

    # ── GROUP BY 1-col ─────────────────────────────────────────────────────
    ("GB status COUNT",   "SELECT status, COUNT(*) FROM events GROUP BY status"),
    ("GB status SUM",     "SELECT status, SUM(amount) FROM events GROUP BY status"),

    # ── GROUP BY 2-col ─────────────────────────────────────────────────────
    ("GB 2col COUNT",     "SELECT status, level, COUNT(*) FROM events GROUP BY status, level"),
    ("GB 2col AVG",       "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
    ("GB filter SUM",     "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),

    # ── GROUP BY 3-col ─────────────────────────────────────────────────────
    ("GB 3col COUNT",     "SELECT status, level, user_id, COUNT(*) FROM events GROUP BY status, level, user_id"),
    ("GB 3col SUM",       "SELECT status, level, user_id, SUM(amount) FROM events GROUP BY status, level, user_id"),

    # ── GROUP BY string col ────────────────────────────────────────────────
    ("GB cat COUNT",      "SELECT category, COUNT(*) FROM events GROUP BY category"),
    ("GB cat SUM",        "SELECT category, SUM(amount) FROM events GROUP BY category"),
    ("GB cat+status",     "SELECT category, status, COUNT(*) FROM events GROUP BY category, status"),

    # ── HAVING ─────────────────────────────────────────────────────────────
    ("HAVING cnt>2M",     "SELECT status, COUNT(*) AS cnt FROM events GROUP BY status HAVING COUNT(*) > 2000000"),
    ("HAVING sum",        "SELECT category, SUM(amount) AS s FROM events GROUP BY category HAVING SUM(amount) > 500000"),

    # ── DISTINCT ───────────────────────────────────────────────────────────
    ("COUNT DISTINCT uid","SELECT COUNT(DISTINCT user_id) FROM events"),
    ("COUNT DISTINCT cat","SELECT COUNT(DISTINCT category) FROM events"),

    # ── TopN / ORDER BY ────────────────────────────────────────────────────
    ("TOP10 DESC",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
    ("TOP100 DESC",       "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
    ("TOP10 ASC",         "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
    ("TOP10 2key",        "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
    ("TOP5 OFFSET",       "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 5 OFFSET 10"),

    # ── JOINs ──────────────────────────────────────────────────────────────
    ("JOIN COUNT",        "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id"),
    ("JOIN SUM",          "SELECT SUM(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id"),
    ("JOIN GB tier",      "SELECT u.tier, COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),
    ("JOIN filtered",     "SELECT COUNT(*) FROM events e JOIN users u ON e.user_id = u.user_id WHERE e.status = 1 AND u.tier > 2"),
    ("JOIN 2agg",         "SELECT u.tier, COUNT(*), AVG(e.amount) FROM events e JOIN users u ON e.user_id = u.user_id GROUP BY u.tier"),

    # ── Window functions ───────────────────────────────────────────────────
    ("WIN rank amt",      "SELECT id, amount, RANK() OVER (ORDER BY amount DESC) AS rnk FROM events LIMIT 1000"),
    ("WIN rownum",        "SELECT id, status, ROW_NUMBER() OVER (PARTITION BY status ORDER BY amount DESC) AS rn FROM events LIMIT 1000"),
    ("WIN running sum",   "SELECT id, amount, SUM(amount) OVER (PARTITION BY status ORDER BY id) AS running FROM events LIMIT 1000"),
    ("WIN lag",           "SELECT id, amount, LAG(amount, 1) OVER (ORDER BY id) AS prev FROM events LIMIT 1000"),

    # ── Cardinality / high-fan-out filters ─────────────────────────────────
    ("CARD uid<100",      "SELECT COUNT(*) FROM events WHERE user_id < 100"),
    ("CARD lvl between",  "SELECT COUNT(*) FROM events WHERE level BETWEEN 200 AND 400"),
    ("CARD multi-or",     "SELECT COUNT(*) FROM events WHERE status = 0 OR status = 2"),

    # ── Approx functions (TurBoADB native) ────────────────────────────────
    ("APPROX_CD uid",     "SELECT APPROX_COUNT_DISTINCT(user_id) FROM events"),
    ("APPROX_PCT amt",    "SELECT APPROX_PERCENTILE(amount, 0.99) FROM events"),
]

CREATE_EVENTS = "CREATE TABLE events (id BIGINT, user_id BIGINT, status BIGINT, level BIGINT, amount DOUBLE, category VARCHAR)"
CREATE_USERS  = "CREATE TABLE users (user_id BIGINT, name VARCHAR, tier BIGINT)"


# ─── Data generation ──────────────────────────────────────────────────────────

def generate_events():
    ids       = np.arange(N, dtype=np.int64)
    user_ids  = (ids % N_USERS).astype(np.int64)
    statuses  = (ids % 3).astype(np.int64)
    levels    = (ids % 1000).astype(np.int64)
    amounts   = (ids % 10000).astype(np.float64) * 0.1
    cats      = np.array([CATEGORIES[i % len(CATEGORIES)] for i in range(N)], dtype=object)
    return ids, user_ids, statuses, levels, amounts, cats


def generate_users():
    uids  = np.arange(N_USERS, dtype=np.int64)
    names = np.array([f"user_{i}" for i in range(N_USERS)], dtype=object)
    tiers = (uids % 5 + 1).astype(np.int64)
    return uids, names, tiers


# ─── Timing ───────────────────────────────────────────────────────────────────

def time_query(fn, warmup=WARMUP, iterations=ITERATIONS):
    for _ in range(warmup):
        try: fn()
        except: pass
    times = []
    for _ in range(iterations):
        t0 = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t0) * 1_000_000)
    times.sort()
    return statistics.median(times)


def run_queries(label_fn_map, engine_name):
    """label_fn_map: list of (label, callable_or_None)."""
    results = {}
    for label, fn in label_fn_map:
        if fn is None:
            results[label] = None
            continue
        try:
            us = time_query(fn)
            results[label] = us
            print(f"  {label:<24} {us:>12.2f} µs")
        except Exception as e:
            results[label] = None
            print(f"  {label:<24} {'SKIP':>12} ({type(e).__name__}: {e!s:.60})")
    return results


# ─── DuckDB ───────────────────────────────────────────────────────────────────

def bench_duckdb(ev, users):
    import duckdb
    import pyarrow as pa

    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("DuckDB (in-memory, Arrow load)")
    print("=" * 64)

    t0 = time.perf_counter()
    conn = duckdb.connect(":memory:")

    # Load via Arrow — zero-copy, no pandas overhead
    ev_arrow = pa.table({
        "id":       pa.array(ids,           pa.int64()),
        "user_id":  pa.array(user_ids,      pa.int64()),
        "status":   pa.array(statuses,      pa.int64()),
        "level":    pa.array(levels,        pa.int64()),
        "amount":   pa.array(amounts,       pa.float64()),
        "category": pa.array(cats.tolist(), pa.string()),
    })
    us_arrow = pa.table({
        "user_id": pa.array(uids,          pa.int64()),
        "name":    pa.array(names.tolist(),pa.string()),
        "tier":    pa.array(tiers,         pa.int64()),
    })
    conn.execute("CREATE TABLE events AS SELECT * FROM ev_arrow")
    conn.execute("CREATE TABLE users  AS SELECT * FROM us_arrow")
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    pairs = [(lbl, (lambda s=sql: conn.execute(s).fetchall())) for lbl, sql in QUERIES]
    r = run_queries(pairs, "DuckDB")
    conn.close()
    return r


# ─── Polars ───────────────────────────────────────────────────────────────────

def bench_polars(ev, users):
    import polars as pl

    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("Polars (SQL context)")
    print("=" * 64)

    t0 = time.perf_counter()
    df_ev = pl.DataFrame({"id": ids, "user_id": user_ids, "status": statuses,
                          "level": levels, "amount": amounts, "category": cats})
    df_us = pl.DataFrame({"user_id": uids, "name": names, "tier": tiers})
    ctx = pl.SQLContext(events=df_ev, users=df_us)
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    def make_fn(sql):
        def fn():
            return ctx.execute(sql).collect()
        return fn

    pairs = [(lbl, make_fn(sql)) for lbl, sql in QUERIES]
    return run_queries(pairs, "Polars")


# ─── DataFusion ───────────────────────────────────────────────────────────────

def bench_datafusion(ev, users):
    import datafusion as df
    import pyarrow as pa

    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("DataFusion (in-memory)")
    print("=" * 64)

    t0 = time.perf_counter()
    ctx = df.SessionContext()

    ev_table = pa.table({"id": pa.array(ids, pa.int64()),
                          "user_id": pa.array(user_ids, pa.int64()),
                          "status": pa.array(statuses, pa.int64()),
                          "level": pa.array(levels, pa.int64()),
                          "amount": pa.array(amounts, pa.float64()),
                          "category": pa.array(cats.tolist(), pa.string())})
    us_table = pa.table({"user_id": pa.array(uids, pa.int64()),
                          "name": pa.array(names.tolist(), pa.string()),
                          "tier": pa.array(tiers, pa.int64())})
    ctx.register_record_batches("events", [ev_table.to_batches()])
    ctx.register_record_batches("users",  [us_table.to_batches()])
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    def make_fn(sql):
        def fn():
            return ctx.sql(sql).collect()
        return fn

    pairs = [(lbl, make_fn(sql)) for lbl, sql in QUERIES]
    return run_queries(pairs, "DataFusion")


# ─── chdb (ClickHouse in-process) ─────────────────────────────────────────────

def bench_chdb(ev, users):
    import chdb

    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("chdb / ClickHouse (in-process)")
    print("=" * 64)

    from chdb.session import Session

    t0 = time.perf_counter()
    session = Session()
    session.query("CREATE DATABASE bench", "CSV")
    session.query(
        "CREATE TABLE bench.events (id Int64, user_id Int64, status Int64, level Int64, amount Float64, category String) ENGINE=Memory",
        "CSV"
    )
    session.query(
        "CREATE TABLE bench.users (user_id Int64, name String, tier Int64) ENGINE=Memory",
        "CSV"
    )

    # Insert via Arrow — write parquet, load from file path
    import pyarrow as pa
    import pyarrow.parquet as pq
    import tempfile, os as _os

    ev_arrow = pa.table({
        "id": pa.array(ids, pa.int64()), "user_id": pa.array(user_ids, pa.int64()),
        "status": pa.array(statuses, pa.int64()), "level": pa.array(levels, pa.int64()),
        "amount": pa.array(amounts, pa.float64()), "category": pa.array(cats.tolist(), pa.string()),
    })
    us_arrow = pa.table({
        "user_id": pa.array(uids, pa.int64()), "name": pa.array(names.tolist(), pa.string()),
        "tier": pa.array(tiers, pa.int64()),
    })

    ev_pq = _os.path.join(tempfile.gettempdir(), "bench_events.parquet")
    us_pq = _os.path.join(tempfile.gettempdir(), "bench_users.parquet")
    pq.write_table(ev_arrow, ev_pq)
    pq.write_table(us_arrow, us_pq)

    session.query(f"INSERT INTO bench.events SELECT * FROM file('{ev_pq}', Parquet)", "CSV")
    session.query(f"INSERT INTO bench.users  SELECT * FROM file('{us_pq}', Parquet)", "CSV")
    _os.unlink(ev_pq); _os.unlink(us_pq)
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    def ch_sql(sql):
        # ClickHouse uses != same as SQL; HAVING, JOINs, window fns mostly compatible
        return sql.replace(" events", " bench.events").replace("(events", "(bench.events") \
                  .replace(" users", " bench.users").replace("(users", "(bench.users") \
                  .replace("APPROX_COUNT_DISTINCT", "uniq").replace("APPROX_PERCENTILE", "quantile(0.99)")

    def make_fn(sql):
        def fn():
            return session.query(ch_sql(sql), "CSV")
        return fn

    pairs = [(lbl, make_fn(sql)) for lbl, sql in QUERIES]
    return run_queries(pairs, "chdb")


# ─── PyArrow (Acero compute engine) ──────────────────────────────────────────

def bench_pyarrow(ev, users):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.dataset as ds

    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("PyArrow (compute API — manual, no SQL)")
    print("=" * 64)

    t0 = time.perf_counter()
    tbl = pa.table({"id": pa.array(ids, pa.int64()),
                    "user_id": pa.array(user_ids, pa.int64()),
                    "status": pa.array(statuses, pa.int64()),
                    "level": pa.array(levels, pa.int64()),
                    "amount": pa.array(amounts, pa.float64()),
                    "category": pa.array(cats.tolist(), pa.string())})
    utbl = pa.table({"user_id": pa.array(uids, pa.int64()),
                     "name": pa.array(names.tolist(), pa.string()),
                     "tier": pa.array(tiers, pa.int64())})
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    import pyarrow.acero as acero

    def pa_count_star():
        return pa.array([len(tbl)])

    def pa_sum_amount():
        return pc.sum(tbl.column("amount"))

    def pa_avg_level():
        return pc.mean(tbl.column("level"))

    def pa_min_max():
        return (pc.min(tbl.column("amount")), pc.max(tbl.column("amount")))

    def pa_5aggs():
        a = tbl.column("amount"); l = tbl.column("level")
        return (pc.count(a), pc.sum(a), pc.mean(l), pc.min(a), pc.max(a))

    def pa_count_where_eq():
        mask = pc.equal(tbl.column("status"), 1)
        return pc.sum(mask.cast(pa.int64()))

    def pa_sum_where_gt():
        mask = pc.greater(tbl.column("level"), 500)
        return pc.sum(pc.filter(tbl.column("amount"), mask))

    def pa_count_where_and():
        m = pc.and_(pc.equal(tbl.column("status"), 0),
                    pc.greater(tbl.column("level"), 200))
        return pc.sum(m.cast(pa.int64()))

    def pa_avg_where_lt():
        mask = pc.less(tbl.column("user_id"), 1000)
        return pc.mean(pc.filter(tbl.column("amount"), mask))

    def pa_sum_where_neq():
        mask = pc.not_equal(tbl.column("status"), 2)
        return pc.sum(pc.filter(tbl.column("amount"), mask))

    def pa_gb_status_count():
        return tbl.group_by("status").aggregate([("id", "count")])

    def pa_gb_status_sum():
        return tbl.group_by("status").aggregate([("amount", "sum")])

    def pa_gb_2col_count():
        return tbl.group_by(["status", "level"]).aggregate([("id", "count")])

    def pa_gb_2col_avg():
        return tbl.group_by(["status", "level"]).aggregate([("amount", "mean")])

    def pa_gb_filter_sum():
        mask = pc.greater(tbl.column("level"), 500)
        return pc.filter(tbl, mask).group_by("status").aggregate([("amount", "sum")])

    def pa_gb_3col_count():
        return tbl.group_by(["status", "level", "user_id"]).aggregate([("id", "count")])

    def pa_gb_3col_sum():
        return tbl.group_by(["status", "level", "user_id"]).aggregate([("amount", "sum")])

    def pa_gb_cat_count():
        return tbl.group_by("category").aggregate([("id", "count")])

    def pa_gb_cat_sum():
        return tbl.group_by("category").aggregate([("amount", "sum")])

    def pa_gb_cat_status():
        return tbl.group_by(["category", "status"]).aggregate([("id", "count")])

    def pa_top10_desc():
        idx = pc.sort_indices(tbl, sort_keys=[("amount", "descending")])
        return tbl.take(idx[:10])

    def pa_top100_desc():
        idx = pc.sort_indices(tbl, sort_keys=[("amount", "descending")])
        return tbl.take(idx[:100])

    def pa_top10_asc():
        idx = pc.sort_indices(tbl, sort_keys=[("amount", "ascending")])
        return tbl.take(idx[:10])

    def pa_card_uid_lt():
        return pc.sum(pc.less(tbl.column("user_id"), 100).cast(pa.int64()))

    def pa_card_between():
        m = pc.and_(pc.greater_equal(tbl.column("level"), 200),
                    pc.less_equal(tbl.column("level"), 400))
        return pc.sum(m.cast(pa.int64()))

    def pa_card_multi_or():
        m = pc.or_(pc.equal(tbl.column("status"), 0),
                   pc.equal(tbl.column("status"), 2))
        return pc.sum(m.cast(pa.int64()))

    def pa_count_distinct_uid():
        return pc.count_distinct(tbl.column("user_id"))

    def pa_count_distinct_cat():
        return pc.count_distinct(tbl.column("category"))

    # JOIN via take + dictionary
    def pa_join_count():
        joined = tbl.join(utbl, "user_id", join_type="inner")
        return len(joined)

    def pa_join_sum():
        joined = tbl.join(utbl, "user_id", join_type="inner")
        return pc.sum(joined.column("amount"))

    def pa_join_gb_tier():
        joined = tbl.join(utbl, "user_id", join_type="inner")
        return joined.group_by("tier").aggregate([("id", "count")])

    # Map from QUERIES labels to PyArrow callables (None = unsupported)
    pa_map = {
        "COUNT(*)":          pa_count_star,
        "SUM(amount)":       pa_sum_amount,
        "AVG(level)":        pa_avg_level,
        "MIN+MAX":           pa_min_max,
        "5 aggs":            pa_5aggs,
        "COUNT WHERE eq":    pa_count_where_eq,
        "SUM WHERE gt":      pa_sum_where_gt,
        "COUNT WHERE AND":   pa_count_where_and,
        "AVG WHERE lt":      pa_avg_where_lt,
        "SUM WHERE neq":     pa_sum_where_neq,
        "GB status COUNT":   pa_gb_status_count,
        "GB status SUM":     pa_gb_status_sum,
        "GB 2col COUNT":     pa_gb_2col_count,
        "GB 2col AVG":       pa_gb_2col_avg,
        "GB filter SUM":     pa_gb_filter_sum,
        "GB 3col COUNT":     pa_gb_3col_count,
        "GB 3col SUM":       pa_gb_3col_sum,
        "GB cat COUNT":      pa_gb_cat_count,
        "GB cat SUM":        pa_gb_cat_sum,
        "GB cat+status":     pa_gb_cat_status,
        "HAVING cnt>2M":     None,
        "HAVING sum":        None,
        "COUNT DISTINCT uid":pa_count_distinct_uid,
        "COUNT DISTINCT cat":pa_count_distinct_cat,
        "TOP10 DESC":        pa_top10_desc,
        "TOP100 DESC":       pa_top100_desc,
        "TOP10 ASC":         pa_top10_asc,
        "TOP10 2key":        None,
        "TOP5 OFFSET":       None,
        "JOIN COUNT":        pa_join_count,
        "JOIN SUM":          pa_join_sum,
        "JOIN GB tier":      pa_join_gb_tier,
        "JOIN filtered":     None,
        "JOIN 2agg":         None,
        "WIN rank amt":      None,
        "WIN rownum":        None,
        "WIN running sum":   None,
        "WIN lag":           None,
        "CARD uid<100":      pa_card_uid_lt,
        "CARD lvl between":  pa_card_between,
        "CARD multi-or":     pa_card_multi_or,
        "APPROX_CD uid":     None,
        "APPROX_PCT amt":    None,
    }

    pairs = [(lbl, pa_map.get(lbl)) for lbl, _ in QUERIES]
    return run_queries(pairs, "PyArrow")


# ─── SQLite ───────────────────────────────────────────────────────────────────

def bench_sqlite(ev, users):
    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("SQLite (in-memory)")
    print("=" * 64)

    import sqlite3, threading
    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.execute("PRAGMA journal_mode=OFF")
    conn.execute("PRAGMA synchronous=OFF")
    conn.execute("PRAGMA cache_size=-262144")  # 256 MB cache
    conn.execute(CREATE_EVENTS)
    conn.execute(CREATE_USERS)

    t0 = time.perf_counter()
    CHUNK = 50_000
    for i in range(0, len(ids), CHUNK):
        sl = slice(i, i + CHUNK)
        conn.executemany("INSERT INTO events VALUES (?,?,?,?,?,?)",
            zip(ids[sl].tolist(), user_ids[sl].tolist(), statuses[sl].tolist(),
                levels[sl].tolist(), amounts[sl].tolist(), cats[sl].tolist()))
    for i in range(0, len(uids), CHUNK):
        sl = slice(i, i + CHUNK)
        conn.executemany("INSERT INTO users VALUES (?,?,?)",
            zip(uids[sl].tolist(), names[sl].tolist(), tiers[sl].tolist()))
    conn.commit()
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    TIMEOUT_S = 20  # skip queries taking longer than this

    def timed_query(sql):
        result = [None]
        exc = [None]
        def run():
            try:
                c = conn.cursor()
                c.execute(sql)
                c.fetchall()
                result[0] = True
            except Exception as e:
                exc[0] = e
        t = threading.Thread(target=run)
        t0 = time.perf_counter()
        t.start()
        t.join(timeout=TIMEOUT_S)
        if t.is_alive():
            return None  # timed out → SKIP
        if exc[0]:
            return None
        return (time.perf_counter() - t0) * 1e6

    # warmup + time each query; skip if unsupported or too slow
    results = {}
    for label, sql in QUERIES:
        if "APPROX" in label:
            results[label] = None
            continue
        # warmup
        timed_query(sql)
        times = []
        for _ in range(3):
            us = timed_query(sql)
            if us is None:
                break
            times.append(us)
        if times:
            times.sort()
            us = times[len(times) // 2]
            print(f"  {label:<28} {us:>10.2f} µs")
            results[label] = us
        else:
            print(f"  {label:<28}       SKIP")
            results[label] = None
    return results


def bench_pandas(ev, users):
    import pandas as pd

    ids, user_ids, statuses, levels, amounts, cats = ev
    uids, names, tiers = users

    print("\n" + "=" * 64)
    print("pandas (DataFrame API)")
    print("=" * 64)

    t0 = time.perf_counter()
    df = pd.DataFrame({"id": ids, "user_id": user_ids, "status": statuses,
                       "level": levels, "amount": amounts, "category": cats})
    udf = pd.DataFrame({"user_id": uids, "name": names, "tier": tiers})
    print(f"  Setup: {time.perf_counter()-t0:.2f}s")

    def pd_count_star():        return len(df)
    def pd_sum_amount():        return df["amount"].sum()
    def pd_avg_level():         return df["level"].mean()
    def pd_min_max():           return df["amount"].min(), df["amount"].max()
    def pd_5aggs():             a=df["amount"]; return (len(df), a.sum(), df["level"].mean(), a.min(), a.max())
    def pd_count_where_eq():    return (df["status"] == 1).sum()
    def pd_sum_where_gt():      return df.loc[df["level"] > 500, "amount"].sum()
    def pd_count_where_and():   return ((df["status"] == 0) & (df["level"] > 200)).sum()
    def pd_avg_where_lt():      return df.loc[df["user_id"] < 1000, "amount"].mean()
    def pd_sum_where_neq():     return df.loc[df["status"] != 2, "amount"].sum()
    def pd_gb_status_count():   return df.groupby("status").size()
    def pd_gb_status_sum():     return df.groupby("status")["amount"].sum()
    def pd_gb_2col_count():     return df.groupby(["status","level"]).size()
    def pd_gb_2col_avg():       return df.groupby(["status","level"])["amount"].mean()
    def pd_gb_filter_sum():     return df.loc[df["level"]>500].groupby("status")["amount"].sum()
    def pd_gb_3col_count():     return df.groupby(["status","level","user_id"]).size()
    def pd_gb_3col_sum():       return df.groupby(["status","level","user_id"])["amount"].sum()
    def pd_gb_cat_count():      return df.groupby("category").size()
    def pd_gb_cat_sum():        return df.groupby("category")["amount"].sum()
    def pd_gb_cat_status():     return df.groupby(["category","status"]).size()
    def pd_having_cnt():        g=df.groupby("status").size(); return g[g>2000000]
    def pd_having_sum():        g=df.groupby("category")["amount"].sum(); return g[g>500000]
    def pd_count_distinct_uid():return df["user_id"].nunique()
    def pd_count_distinct_cat():return df["category"].nunique()
    def pd_top10_desc():        return df.nlargest(10, "amount")[["id","amount"]]
    def pd_top100_desc():       return df.nlargest(100, "amount")[["id","amount"]]
    def pd_top10_asc():         return df.nsmallest(10, "amount")[["id","amount"]]
    def pd_top10_2key():        return df.sort_values(["status","level"],ascending=[True,False]).head(10)[["id","status","level"]]
    def pd_top5_offset():       return df.nlargest(15, "amount")[["id","amount"]].iloc[10:15]
    def pd_join_count():        return len(df.merge(udf, on="user_id"))
    def pd_join_sum():          return df.merge(udf, on="user_id")["amount"].sum()
    def pd_join_gb_tier():      m=df.merge(udf,on="user_id"); return m.groupby("tier").size()
    def pd_join_filtered():     m=df.merge(udf,on="user_id"); return ((m["status"]==1)&(m["tier"]>2)).sum()
    def pd_join_2agg():         m=df.merge(udf,on="user_id"); return m.groupby("tier").agg(cnt=("id","count"),avg=("amount","mean"))
    def pd_win_rank():          return df.head(1000).assign(rnk=lambda x: x["amount"].rank(ascending=False))
    def pd_win_rownum():        return df.head(1000).assign(rn=lambda x: x.groupby("status")["amount"].rank(ascending=False))
    def pd_win_running_sum():   return df.head(1000).assign(run=lambda x: x.groupby("status")["amount"].cumsum())
    def pd_win_lag():           return df.head(1000).assign(prev=lambda x: x["amount"].shift(1))
    def pd_card_uid_lt():       return (df["user_id"] < 100).sum()
    def pd_card_between():      return ((df["level"]>=200)&(df["level"]<=400)).sum()
    def pd_card_multi_or():     return ((df["status"]==0)|(df["status"]==2)).sum()

    pd_map = {
        "COUNT(*)":           pd_count_star,
        "SUM(amount)":        pd_sum_amount,
        "AVG(level)":         pd_avg_level,
        "MIN+MAX":            pd_min_max,
        "5 aggs":             pd_5aggs,
        "COUNT WHERE eq":     pd_count_where_eq,
        "SUM WHERE gt":       pd_sum_where_gt,
        "COUNT WHERE AND":    pd_count_where_and,
        "AVG WHERE lt":       pd_avg_where_lt,
        "SUM WHERE neq":      pd_sum_where_neq,
        "GB status COUNT":    pd_gb_status_count,
        "GB status SUM":      pd_gb_status_sum,
        "GB 2col COUNT":      pd_gb_2col_count,
        "GB 2col AVG":        pd_gb_2col_avg,
        "GB filter SUM":      pd_gb_filter_sum,
        "GB 3col COUNT":      pd_gb_3col_count,
        "GB 3col SUM":        pd_gb_3col_sum,
        "GB cat COUNT":       pd_gb_cat_count,
        "GB cat SUM":         pd_gb_cat_sum,
        "GB cat+status":      pd_gb_cat_status,
        "HAVING cnt>2M":      pd_having_cnt,
        "HAVING sum":         pd_having_sum,
        "COUNT DISTINCT uid": pd_count_distinct_uid,
        "COUNT DISTINCT cat": pd_count_distinct_cat,
        "TOP10 DESC":         pd_top10_desc,
        "TOP100 DESC":        pd_top100_desc,
        "TOP10 ASC":          pd_top10_asc,
        "TOP10 2key":         pd_top10_2key,
        "TOP5 OFFSET":        pd_top5_offset,
        "JOIN COUNT":         pd_join_count,
        "JOIN SUM":           pd_join_sum,
        "JOIN GB tier":       pd_join_gb_tier,
        "JOIN filtered":      pd_join_filtered,
        "JOIN 2agg":          pd_join_2agg,
        "WIN rank amt":       pd_win_rank,
        "WIN rownum":         pd_win_rownum,
        "WIN running sum":    pd_win_running_sum,
        "WIN lag":            pd_win_lag,
        "CARD uid<100":       pd_card_uid_lt,
        "CARD lvl between":   pd_card_between,
        "CARD multi-or":      pd_card_multi_or,
        "APPROX_CD uid":      None,
        "APPROX_PCT amt":     None,
    }

    pairs = [(lbl, pd_map.get(lbl)) for lbl, _ in QUERIES]
    return run_queries(pairs, "pandas")


# ─── Output ───────────────────────────────────────────────────────────────────

def write_results(all_results, turboADB):
    engines = ["turboADB", "duckdb", "polars", "datafusion", "chdb", "pyarrow", "sqlite"]
    labels  = ["TurBoADB", "DuckDB", "Polars", "DataFusion", "chdb", "PyArrow", "SQLite"]

    os.makedirs(os.path.join(os.path.dirname(__file__), "..", "results"), exist_ok=True)

    json_path = os.path.join(os.path.dirname(__file__), "..", "results", "big_bench.json")
    combined = dict(all_results)
    combined["turboADB"] = turboADB
    with open(json_path, "w") as f:
        json.dump(combined, f, indent=2)
    print(f"\nJSON → {json_path}")

    md_path = os.path.join(os.path.dirname(__file__), "..", "results", "big_bench.md")
    with open(md_path, "w") as f:
        f.write("# Big Benchmark — 7 Engines, 10M Rows\n\n")  # TurBoADB, DuckDB, Polars, DataFusion, chdb, PyArrow, SQLite
        f.write("**Date**: 2026-05-26  \n")
        f.write("**Rows**: 10,000,000 events (6 cols) + 10,000 users (3 cols)  \n")
        f.write("**Mode**: All engines in-memory. TurBoADB via Rust binary.  \n\n")
        f.write("N/A = not supported. SKIP = runtime error.\n\n")

        f.write("## Timings (µs, lower is better)\n\n")
        hdr = "| Query | " + " | ".join(labels) + " | Best |"
        sep = "|---|" + ":---:|" * len(engines) + "---|"
        f.write(hdr + "\n")
        f.write(sep + "\n")

        categories = [
            ("Simple aggregates",        ["COUNT(*)", "SUM(amount)", "AVG(level)", "MIN+MAX", "5 aggs"]),
            ("Filtered aggregates",       ["COUNT WHERE eq", "SUM WHERE gt", "COUNT WHERE AND", "AVG WHERE lt", "SUM WHERE neq"]),
            ("GROUP BY 1-col",            ["GB status COUNT", "GB status SUM"]),
            ("GROUP BY 2-col",            ["GB 2col COUNT", "GB 2col AVG", "GB filter SUM"]),
            ("GROUP BY 3-col",            ["GB 3col COUNT", "GB 3col SUM"]),
            ("GROUP BY string",           ["GB cat COUNT", "GB cat SUM", "GB cat+status"]),
            ("HAVING",                    ["HAVING cnt>2M", "HAVING sum"]),
            ("DISTINCT",                  ["COUNT DISTINCT uid", "COUNT DISTINCT cat"]),
            ("TopN / ORDER BY",           ["TOP10 DESC", "TOP100 DESC", "TOP10 ASC", "TOP10 2key", "TOP5 OFFSET"]),
            ("JOINs",                     ["JOIN COUNT", "JOIN SUM", "JOIN GB tier", "JOIN filtered", "JOIN 2agg"]),
            ("Window functions",          ["WIN rank amt", "WIN rownum", "WIN running sum", "WIN lag"]),
            ("Cardinality filters",       ["CARD uid<100", "CARD lvl between", "CARD multi-or"]),
            ("Approx functions",          ["APPROX_CD uid", "APPROX_PCT amt"]),
        ]

        wins = {e: 0 for e in engines}

        for cat_name, cat_labels in categories:
            f.write(f"| **{cat_name}** | " + " | ".join([""] * len(engines)) + " | |\n")
            for qlabel in cat_labels:
                vals = {}
                for eng in engines:
                    src = combined.get(eng, {})
                    vals[eng] = src.get(qlabel) if src else None

                # Best among engines that have a real number
                numeric = {e: v for e, v in vals.items() if isinstance(v, (int, float)) and v > 0}
                best_eng = min(numeric, key=numeric.get) if numeric else None
                if best_eng:
                    wins[best_eng] += 1

                cols = []
                for eng in engines:
                    v = vals[eng]
                    if not isinstance(v, (int, float)):
                        cols.append("N/A")
                    else:
                        if v < 100:
                            s = f"{v:.2f}"
                        else:
                            s = f"{v:,.0f}"
                        cols.append(f"**{s}**" if eng == best_eng else s)

                best_label = labels[engines.index(best_eng)] if best_eng else "—"
                f.write(f"| {qlabel} | " + " | ".join(cols) + f" | {best_label} |\n")

        f.write(f"\n**Wins**: ")
        f.write(", ".join(f"{labels[i]}: {wins[engines[i]]}" for i in range(len(engines))))
        f.write("\n")

    print(f"Markdown → {md_path}")


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    print(f"Generating {N:,} events + {N_USERS:,} users...")
    ev    = generate_events()
    users = generate_users()

    # TurBoADB results — updated 2026-05-26 (R36: JOIN 2agg 2-agg inline, valid-user bitset)
    turboADB = {
        "COUNT(*)":           2.46,
        "SUM(amount)":        63.58,
        "AVG(level)":         41.38,
        "MIN+MAX":            102.53,
        "5 aggs":             183.87,
        "COUNT WHERE eq":     3234.06,
        "SUM WHERE gt":       6331.22,
        "COUNT WHERE AND":    7044.56,
        "AVG WHERE lt":       4903.71,
        "SUM WHERE neq":      8745.04,
        "GB status COUNT":    3142.89,
        "GB status SUM":      6966.31,
        "GB 2col COUNT":      7759.10,
        "GB 2col AVG":        21702.97,
        "GB filter SUM":      9014.43,
        "GB 3col COUNT":      39206.20,
        "GB 3col SUM":        46375.60,
        "GB cat COUNT":       8184.63,
        "GB cat SUM":         13149.90,
        "GB cat+status":      20317.24,
        "HAVING cnt>2M":      2935.37,
        "HAVING sum":         13172.97,
        "COUNT DISTINCT uid": 7308.31,
        "COUNT DISTINCT cat": 9.08,
        "TOP10 DESC":         3740.23,
        "TOP100 DESC":        3728.38,
        "TOP10 ASC":          3504.42,
        "TOP10 2key":         9766.43,
        "TOP5 OFFSET":        3817.35,
        "JOIN COUNT":         5.03,
        "JOIN SUM":           87.32,
        "JOIN GB tier":       9551.45,
        "JOIN filtered":      10693.10,
        "JOIN 2agg":          11479.26,
        "WIN rank amt":       7035.95,
        "WIN rownum":         30799.13,
        "WIN running sum":    130.24,
        "WIN lag":            115.18,
        "CARD uid<100":       4063.61,
        "CARD lvl between":   4434.37,
        "CARD multi-or":      5295.03,
        "APPROX_CD uid":      3705.44,
        "APPROX_PCT amt":     32671.78,
    }

    all_results = {}
    all_results["duckdb"]     = bench_duckdb(ev, users)
    all_results["polars"]     = bench_polars(ev, users)
    all_results["datafusion"] = bench_datafusion(ev, users)
    all_results["chdb"]       = bench_chdb(ev, users)
    all_results["pyarrow"]    = bench_pyarrow(ev, users)
    all_results["sqlite"]     = bench_sqlite(ev, users)

    write_results(all_results, turboADB)


if __name__ == "__main__":
    main()
