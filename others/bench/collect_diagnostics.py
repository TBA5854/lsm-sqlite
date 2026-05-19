import os
import subprocess
import re

def run_aqe(sql, acc):
    print(f"\n=== AQE QUERY: {sql} (acc={acc}) ===")
    cmd = ["cargo", "run", "--release", "--", "query", sql, "--accuracy", str(acc)]
    # We want both stdout (results) and stderr (diagnostics)
    result = subprocess.run(cmd, capture_output=True, text=True, cwd="/home/tba/projects/lsm")
    print(result.stdout)
    print(result.stderr)
    return result.stdout, result.stderr

def run_sqlite(sql):
    print(f"\n=== SQLITE QUERY: {sql} ===")
    # Create a temporary script for sqlite
    with open("/tmp/sqlite_script.sql", "w") as f:
        f.write(".timer on\n")
        f.write(".stats on\n")
        f.write(f"{sql};\n")
    
    cmd = ["sqlite3", "data/sqlite_bench.db", ".read /tmp/sqlite_script.sql"]
    result = subprocess.run(cmd, capture_output=True, text=True)
    print(result.stdout)
    print(result.stderr)
    return result.stdout, result.stderr

if __name__ == "__main__":
    # Ensure build
    print("Building AQE...")
    subprocess.run(["cargo", "build", "--release"], cwd="/home/tba/projects/lsm")

    queries = [
        ("SELECT COUNT(*) FROM logs GROUP BY country", 0.99),
        ("SELECT SUM(level) FROM logs WHERE level > 0", 0.999),
        ("SELECT COUNT(*) FROM logs WHERE level > 500", 0.70)
    ]

    for sql, acc in queries:
        run_aqe(sql, acc)
        # Note: SQLite Q1 needs 'country' in select for GROUP BY to match typical runs
        # though the user just said COUNT(*) ... GROUP BY country
        run_sqlite(sql)
