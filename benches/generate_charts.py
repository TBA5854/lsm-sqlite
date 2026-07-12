#!/usr/bin/env python3
"""
Generate benchmark charts from bench_results/ JSON files.

Usage:
    python benches/generate_charts.py [--input bench_results] [--output bench_results/charts]

Requirements:
    pip install matplotlib
"""

import argparse
import json
import os
from pathlib import Path

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.ticker as mticker
    HAS_MATPLOTLIB = True
except ImportError:
    HAS_MATPLOTLIB = False
    print("ERROR: matplotlib not installed. Run: pip install matplotlib")
    raise SystemExit(1)

ENGINE_COLORS = {
    "turboADB":  "#2563EB",   # blue
    "duckdb": "#16A34A",   # green
    "sqlite": "#DC2626",   # red
    "polars": "#9333EA",   # purple
}
ENGINE_LABELS = {
    "turboADB":  "TurBoADB",
    "duckdb": "DuckDB",
    "sqlite": "SQLite",
    "polars": "Polars",
}


def load_results(input_dir: Path) -> dict:
    with open(input_dir / "results.json") as f:
        return json.load(f)


def load_file_sizes(input_dir: Path) -> list:
    path = input_dir / "file_sizes.json"
    if not path.exists():
        return []
    with open(path) as f:
        return json.load(f)


# ─── Chart 1: Query performance bar chart at largest scale ───────────────────

def chart_query_performance(results: dict, out_dir: Path):
    all_rows = results.get("results", [])
    scales = results.get("metadata", {}).get("scales", [])
    if not scales:
        return
    target_scale = max(scales)

    rows_at_scale = [r for r in all_rows if r.get("scale") == target_scale and r.get("category") != "aqp"]
    if not rows_at_scale:
        return

    queries = [r["query"] for r in rows_at_scale]
    engines = [e for e in ENGINE_COLORS if any(e in r for r in rows_at_scale)]

    fig, ax = plt.subplots(figsize=(16, 7))
    n_q = len(queries)
    n_e = len(engines)
    bar_width = 0.8 / n_e
    x = range(n_q)

    for i, eng in enumerate(engines):
        vals = []
        for row in rows_at_scale:
            t = row.get(eng, {})
            vals.append(t.get("median_ms") if t and t.get("median_ms") is not None else float("nan"))
        offset = (i - n_e / 2) * bar_width + bar_width / 2
        bars = ax.bar(
            [xi + offset for xi in x],
            vals,
            width=bar_width,
            label=ENGINE_LABELS.get(eng, eng),
            color=ENGINE_COLORS.get(eng, "#888"),
        )

    ax.set_xticks(list(x))
    ax.set_xticklabels([q.split("_", 1)[1].replace("_", " ") for q in queries], rotation=45, ha="right", fontsize=9)
    ax.set_ylabel("Median latency (ms, lower is better)")
    ax.set_title(f"Query Performance — {target_scale:,} rows")
    ax.legend()
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:.0f}ms"))
    fig.tight_layout()
    fig.savefig(out_dir / "query_performance.png", dpi=150)
    plt.close(fig)
    print(f"  ✓ query_performance.png")


# ─── Chart 2: Scale sweep — throughput vs data size ──────────────────────────

def chart_scale_sweep(results: dict, out_dir: Path):
    all_rows = results.get("results", [])
    target_query = "Q01_count_star"
    scales = sorted(set(r["scale"] for r in all_rows if r.get("query") == target_query))
    engines = [e for e in ENGINE_COLORS if any(
        r.get(e, {}).get("median_ms") is not None
        for r in all_rows if r.get("query") == target_query
    )]

    fig, ax = plt.subplots(figsize=(10, 6))
    for eng in engines:
        ys = []
        for scale in scales:
            row = next((r for r in all_rows if r.get("query") == target_query and r.get("scale") == scale), None)
            ms = row.get(eng, {}).get("median_ms") if row else None
            ys.append(ms)
        ax.plot(scales, ys, marker="o", label=ENGINE_LABELS.get(eng, eng), color=ENGINE_COLORS.get(eng, "#888"))

    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel("Row count")
    ax.set_ylabel("Median latency (ms, lower is better)")
    ax.set_title("COUNT(*) — Latency vs Data Scale")
    ax.legend()
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
    fig.tight_layout()
    fig.savefig(out_dir / "scale_sweep.png", dpi=150)
    plt.close(fig)
    print(f"  ✓ scale_sweep.png")


# ─── Chart 3: File size comparison ───────────────────────────────────────────

def chart_file_size(file_sizes: list, out_dir: Path):
    if not file_sizes:
        return

    # Use largest scale only
    row = max(file_sizes, key=lambda r: r["scale"])
    csv_bytes = row.get("csv_bytes", 1)

    engines = []
    values = []
    for key in ["csv_bytes", "sqlite_bytes", "duckdb_bytes", "parquet_bytes"]:
        if key in row:
            label = key.replace("_bytes", "").upper()
            engines.append(label if label != "CSV" else "CSV (raw)")
            values.append(row[key] / 1024)  # KB

    fig, ax = plt.subplots(figsize=(9, 5))
    colors = ["#94A3B8", "#DC2626", "#16A34A", "#F59E0B", "#2563EB"]
    bars = ax.bar(engines, values, color=colors[:len(engines)])

    for bar, val in zip(bars, values):
        ratio = val * 1024 / csv_bytes
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + 5,
                f"{val:.0f} KB\n({ratio:.1%})", ha="center", fontsize=9)

    ax.set_ylabel("File size (KB)")
    ax.set_title(f"Storage Comparison — {row['scale']:,} rows")
    fig.tight_layout()
    fig.savefig(out_dir / "file_size.png", dpi=150)
    plt.close(fig)
    print(f"  ✓ file_size.png")


# ─── Chart 4: Memory comparison (SUM scan) ───────────────────────────────────

def chart_memory(results: dict, out_dir: Path):
    all_rows = results.get("results", [])
    rows = [r for r in all_rows if r.get("query") == "Q02_sum_amount"]
    if not rows:
        return

    scales = sorted(set(r["scale"] for r in rows))
    engines = [e for e in ENGINE_COLORS if any(
        r.get(e, {}).get("query_memory_kb") is not None for r in rows
    )]

    fig, ax = plt.subplots(figsize=(10, 6))
    for eng in engines:
        ys = []
        for scale in scales:
            row = next((r for r in rows if r["scale"] == scale), None)
            kb = row.get(eng, {}).get("query_memory_kb") if row else None
            ys.append(kb)
        ax.plot(scales, ys, marker="o", label=ENGINE_LABELS.get(eng, eng), color=ENGINE_COLORS.get(eng, "#888"))

    ax.set_xscale("log")
    ax.set_xlabel("Row count")
    ax.set_ylabel("Memory delta during query (KB)")
    ax.set_title("Memory Usage — SUM(amount) across scales")
    ax.legend()
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
    fig.tight_layout()
    fig.savefig(out_dir / "memory_usage.png", dpi=150)
    plt.close(fig)
    print(f"  ✓ memory_usage.png")


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Generate benchmark charts")
    parser.add_argument("--input", default="bench_results", help="Input directory with JSON files")
    parser.add_argument("--output", default=None, help="Output directory for charts (default: input/charts)")
    args = parser.parse_args()

    input_dir = Path(args.input)
    out_dir = Path(args.output) if args.output else input_dir / "charts"
    out_dir.mkdir(parents=True, exist_ok=True)

    if not (input_dir / "results.json").exists():
        print(f"ERROR: {input_dir}/results.json not found. Run compare.py first.")
        raise SystemExit(1)

    results = load_results(input_dir)
    file_sizes = load_file_sizes(input_dir)

    print(f"Generating charts in {out_dir}/")
    chart_query_performance(results, out_dir)
    chart_scale_sweep(results, out_dir)
    chart_file_size(file_sizes, out_dir)
    chart_memory(results, out_dir)

    print(f"\nAll charts written to {out_dir}/")


if __name__ == "__main__":
    main()
