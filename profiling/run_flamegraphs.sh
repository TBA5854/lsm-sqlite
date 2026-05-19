#!/usr/bin/env bash
# Run cargo flamegraph for each key query and save SVGs to profiling/
set -e
cd "$(dirname "$0")/.."

mkdir -p profiling

QUERIES=(sum avg count_filter sum_filter group_by group_sum approx_cd approx_p99)
ITERS=3000
ROWS=10000

echo "Building release binary..."
cargo build --release --bin profile_harness 2>/dev/null

for q in "${QUERIES[@]}"; do
    echo "=== Flamegraph: $q (${ROWS} rows × ${ITERS} iters) ==="
    ~/.cargo/bin/flamegraph \
        --no-inline \
        --output "profiling/flame_${q}.svg" \
        -- ./target/release/profile_harness "$q" "$ITERS" "$ROWS" 2>&1 | grep -v "^perf"
    echo "  → profiling/flame_${q}.svg"
done

echo ""
echo "All flamegraphs written to profiling/"
ls -lh profiling/*.svg 2>/dev/null
