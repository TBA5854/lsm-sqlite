#!/usr/bin/env python3
"""
Full 4-engine comparison table: TurBoADB vs SQLite vs DuckDB vs Polars.

TurBoADB times come from criterion bench results (results/e2e_sql_extended.txt).
SQLite / DuckDB / Polars are measured live via in-process Python engines.

Usage:
    python benches/all_dbs_table.py [--scale 10000] [--iterations 10]
"""

import argparse, json, os, re, sqlite3, statistics, sys, time
from pathlib import Path

try:
    import duckdb;  HAS_DUCKDB = True
except ImportError:
    HAS_DUCKDB = False; print("WARNING: duckdb not installed", file=sys.stderr)
try:
    import polars as pl; HAS_POLARS = True
except ImportError:
    HAS_POLARS = False; print("WARNING: polars not installed", file=sys.stderr)

# ── Schema & data ─────────────────────────────────────────────────────────────

SCHEMA = """CREATE TABLE events (
    id BIGINT, user_id BIGINT, status BIGINT,
    level BIGINT, amount DOUBLE)"""

def generate(n, seed=42):
    import random; rng = random.Random(seed)
    return [(i, rng.randint(0,9999), rng.randint(0,2),
             rng.randint(0,999), round(rng.uniform(0,10000),2))
            for i in range(n)]

# ── Query workload (SQL compatible with all 4 engines) ────────────────────────

QUERIES = [
    # label, category, sql
    # Full scan
    ("COUNT(*)",           "full_scan",    "SELECT COUNT(*) FROM events"),
    ("SUM(amount)",        "full_scan",    "SELECT SUM(amount) FROM events"),
    ("AVG(level)",         "full_scan",    "SELECT AVG(level) FROM events"),
    ("MIN/MAX(amount)",    "full_scan",    "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM events"),
    ("5 aggs",             "full_scan",    "SELECT COUNT(*), SUM(amount), AVG(level), MIN(amount), MAX(amount) FROM events"),
    # Filtered
    ("COUNT WHERE status=1","filtered",    "SELECT COUNT(*) FROM events WHERE status = 1"),
    ("SUM WHERE level>500", "filtered",    "SELECT SUM(amount) FROM events WHERE level > 500"),
    ("COUNT WHERE a AND b", "filtered",    "SELECT COUNT(*) FROM events WHERE status != 2 AND level > 100"),
    ("AVG WHERE user<1000", "filtered",    "SELECT AVG(amount) FROM events WHERE user_id < 1000"),
    # GROUP BY
    ("GROUP BY status(3)",  "group_by",    "SELECT status, COUNT(*) FROM events GROUP BY status"),
    ("GROUP SUM by status", "group_by",    "SELECT status, SUM(amount) FROM events GROUP BY status"),
    ("GROUP BY 2 cols",     "group_by",    "SELECT status, level, AVG(amount) FROM events GROUP BY status, level"),
    ("GROUP filtered",      "group_by",    "SELECT status, SUM(amount) FROM events WHERE level > 500 GROUP BY status"),
    # ORDER BY LIMIT (TopN)
    ("TOP 10 DESC",         "topn",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10"),
    ("TOP 10 ASC",          "topn",        "SELECT id, amount FROM events ORDER BY amount ASC LIMIT 10"),
    ("TOP 100 DESC",        "topn",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 100"),
    ("TOP 10 multi-key",    "topn",        "SELECT id, status, level FROM events ORDER BY status ASC, level DESC LIMIT 10"),
    ("TOP 10 OFFSET 5",     "topn",        "SELECT id, amount FROM events ORDER BY amount DESC LIMIT 10 OFFSET 5"),
    # GROUP + ORDER + LIMIT
    ("GROUP TOP 3",         "group_topn",  "SELECT status, SUM(amount) AS total FROM events GROUP BY status ORDER BY total DESC LIMIT 3"),
    ("GROUP filter TOP 5",  "group_topn",  "SELECT status, COUNT(*) AS cnt FROM events WHERE level > 200 GROUP BY status ORDER BY cnt DESC LIMIT 5"),
    # Window (SQLite supports basic windows, DuckDB/Polars do too)
    ("ROW_NUMBER() LIMIT 10","window",     "SELECT amount, ROW_NUMBER() OVER (ORDER BY amount DESC) AS rn FROM events LIMIT 10"),
    # Scalar / math filter
    ("ABS filter",          "scalar",      "SELECT COUNT(*) FROM events WHERE ABS(level - 500) < 100"),
]

# AQP queries only TurBoADB supports natively
AQP_QUERIES = [
    ("APPROX_COUNT_DISTINCT","aqp",  None),  # no SQL for others
    ("APPROX_PERCENTILE p99","aqp",  None),
]

# ── Engine wrappers ───────────────────────────────────────────────────────────

class SQLiteEng:
    def __init__(self, data):
        self.conn = sqlite3.connect(":memory:")
        self.conn.execute(SCHEMA)
        self.conn.executemany("INSERT INTO events VALUES (?,?,?,?,?)", data)
        self.conn.commit()
    def run(self, sql): self.conn.execute(sql).fetchall()
    def close(self): self.conn.close()

class DuckDBEng:
    def __init__(self, data):
        self.conn = duckdb.connect(":memory:")
        self.conn.execute(SCHEMA)
        self.conn.executemany("INSERT INTO events VALUES (?,?,?,?,?)", data)
    def run(self, sql): self.conn.execute(sql).fetchall()
    def close(self): self.conn.close()

class PolarsEng:
    def __init__(self, data):
        self.df = pl.DataFrame(data, schema=["id","user_id","status","level","amount"], orient="row")
        self.ctx = pl.SQLContext(events=self.df)
    def run(self, sql):
        # Polars SQL doesn't support all window functions — fall back gracefully
        try: self.ctx.execute(sql).collect()
        except Exception: pass
    def close(self): pass

# ── Timing ────────────────────────────────────────────────────────────────────

def med_ms(eng, sql, n=10, warmup=3):
    for _ in range(warmup):
        try: eng.run(sql)
        except: return None
    times = []
    for _ in range(n):
        t = time.perf_counter()
        try: eng.run(sql)
        except: return None
        times.append((time.perf_counter() - t) * 1000)
    times.sort()
    return times[len(times)//2]

# ── Load TurBoADB criterion results ──────────────────────────────────────────

def load_turboADB_results(criterion_file: str, scale: int) -> dict:
    """
    Map query label → median ms from criterion output.
    Uses the bench names that match the query patterns.
    """
    tba = {}; current = None
    try:
        with open(criterion_file, encoding='utf-8') as f:
            for line in f:
                s = line.rstrip()
                if re.match(r'^e2e/', s): current = s.strip(); continue
                if current:
                    # criterion time output: "time:   [min med max unit]"
                    # units can be ns, µs (unicode), ms
                    m = re.search(r'time:\s+\[[\d.]+\s+\S+\s+([\d.]+)\s+(\S+)', s)
                    if m:
                        v, u = float(m.group(1)), m.group(2)
                        if 'µs' in u or u == 'µs': v /= 1000
                        elif u == 'ns': v /= 1e6
                        # ms: v stays as-is
                        tba[current] = v; current = None
    except FileNotFoundError:
        pass

    n_str = str(scale)
    def get(*keys):
        for k in keys:
            v = tba.get(f"{k}/{n_str}")
            if v: return v
        return None

    return {
        "COUNT(*)":            get("e2e/full_scan/count_star"),
        "SUM(amount)":         get("e2e/full_scan/sum_amount"),
        "AVG(level)":          get("e2e/full_scan/avg_level"),
        "MIN/MAX(amount)":     get("e2e/full_scan/min_max_amount"),
        "5 aggs":              get("e2e/multi_agg/5_aggs"),
        "COUNT WHERE status=1":get("e2e/filtered_agg/count_eq_filter"),
        "SUM WHERE level>500": get("e2e/filtered_agg/sum_range_filter"),
        "COUNT WHERE a AND b": get("e2e/filtered_agg/count_compound_filter"),
        "AVG WHERE user<1000": get("e2e/filtered_agg/avg_high_card_filter"),
        "GROUP BY status(3)":  get("e2e/group_by/count_by_status"),
        "GROUP SUM by status":  get("e2e/group_by/sum_by_status"),
        "GROUP BY 2 cols":     get("e2e/group_by/avg_by_2cols"),
        "GROUP filtered":      get("e2e/group_by/group_filter_sum"),
        "TOP 10 DESC":         get("e2e/topn/top10_desc"),
        "TOP 10 ASC":          get("e2e/topn/top10_asc"),
        "TOP 100 DESC":        get("e2e/topn/top100_desc"),
        "TOP 10 multi-key":    get("e2e/topn/top10_multi_key"),
        "TOP 10 OFFSET 5":     get("e2e/topn/top5_with_offset"),
        "GROUP TOP 3":         get("e2e/group_order_limit/top3_groups_by_sum"),
        "GROUP filter TOP 5":  get("e2e/group_order_limit/top5_filtered_groups"),
        "ROW_NUMBER() LIMIT 10":get("e2e/window/row_number"),
        "ABS filter":          get("e2e/scalar/abs_filter"),
        "APPROX_COUNT_DISTINCT":get("e2e/aqp/approx_count_distinct_user"),
        "APPROX_PERCENTILE p99":get("e2e/aqp/approx_p99_amount"),
    }

# ── Table printer ─────────────────────────────────────────────────────────────

def fmt(v, is_best=False):
    if v is None: return "    —   "
    if v < 0.001:  s = f"{v*1000:.2f}µs"
    elif v < 1:    s = f"{v*1000:.0f}µs"
    else:          s = f"{v:.2f}ms"
    return f"**{s}**" if is_best else s

def print_table(scale, turboADB_map, engines, iters):
    eng_names = list(engines.keys())
    all_names = ["turboADB"] + eng_names

    print(f"\n{'═'*90}")
    print(f"  {scale:,} ROWS — median latency (lower = better, **bold** = fastest)")
    print(f"{'═'*90}")
    print(f"  {'Query':<28} {'TurBoADB':>12} " +
          " ".join(f"{n.upper():>12}" for n in eng_names) + "  winner")
    print(f"  {'─'*88}")

    prev_cat = None
    for label, cat, sql in QUERIES:
        if cat != prev_cat:
            print(f"  ── {cat.replace('_',' ').upper()} {'─'*50}")
            prev_cat = cat

        v_t = turboADB_map.get(label)
        v_others = {}
        for name, eng in engines.items():
            if sql:
                v_others[name] = med_ms(eng, sql, n=iters)
            else:
                v_others[name] = None

        all_vals = {"turboADB": v_t, **v_others}
        valid = {k: v for k, v in all_vals.items() if v is not None}
        best_eng = min(valid, key=valid.get) if valid else None

        row = f"  {label:<28} "
        row += fmt(v_t, best_eng=="turboADB").rjust(12) + " "
        for name in eng_names:
            row += fmt(v_others.get(name), best_eng==name).rjust(12) + " "
        row += f" ← {best_eng}" if best_eng else ""
        print(row)

    # AQP (TurBoADB only)
    print(f"\n  ── AQP (TurBoADB unique features) {'─'*45}")
    for label, cat, _ in AQP_QUERIES:
        v = turboADB_map.get(label)
        print(f"  {label:<28} {fmt(v):>12}  (no equivalent in SQLite/DuckDB/Polars)")

    print(f"\n  Legend: µs = microseconds, ms = milliseconds, — = not measured/supported")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", type=int, default=10000)
    parser.add_argument("--iterations", type=int, default=10)
    parser.add_argument("--criterion", default="results/e2e_sql_extended.txt",
                        help="Path to criterion bench output file")
    args = parser.parse_args()

    print(f"Building {args.scale:,} row dataset...")
    data = generate(args.scale)

    print("Loading TurBoADB criterion results...")
    turboADB_map = load_turboADB_results(args.criterion, args.scale)

    print("Setting up SQLite / DuckDB / Polars engines...")
    engines = {}
    engines["sqlite"] = SQLiteEng(data)
    if HAS_DUCKDB: engines["duckdb"] = DuckDBEng(data)
    if HAS_POLARS:  engines["polars"]  = PolarsEng(data)

    print(f"Warming up ({args.iterations} iterations per query)...")
    for _, _, sql in QUERIES:
        if sql:
            for eng in engines.values():
                try: eng.run(sql)
                except: pass

    print_table(args.scale, turboADB_map, engines, args.iterations)

    for eng in engines.values():
        eng.close()


if __name__ == "__main__":
    main()
