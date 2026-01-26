#!/bin/bash
set -e

SCENARIOS="get_only set_only read_heavy write_heavy"
ITERATIONS=10000
DATASET_SIZE=10000

echo "========================================"
echo "Disk-Backed Benchmark: Redkart vs Redlite"
echo "========================================"
echo ""

# Clean up any existing database files
rm -f /tmp/redkart_bench.kart /tmp/redlite_bench.db

echo "### Running benchmarks for Redkart (disk) ###"
echo ""
for scenario in $SCENARIOS; do
    echo "Running $scenario..."
    ./target/release/redlite-bench scenario \
        --scenario-file scenarios/comprehensive.yaml \
        --name $scenario \
        --backend redkart \
        --db-path /tmp/redkart_bench.kart \
        --iterations $ITERATIONS \
        --dataset-size $DATASET_SIZE
    echo ""
done

echo ""
echo "### Running benchmarks for Redlite (disk) ###"
echo ""
for scenario in $SCENARIOS; do
    echo "Running $scenario..."
    ./target/release/redlite-bench scenario \
        --scenario-file scenarios/comprehensive.yaml \
        --name $scenario \
        --backend redlite \
        --db-path /tmp/redlite_bench.db \
        --iterations $ITERATIONS \
        --dataset-size $DATASET_SIZE
    echo ""
done

echo "Disk benchmarks complete!"
echo ""
echo "Database file sizes:"
ls -lh /tmp/redkart_bench.kart /tmp/redlite_bench.db 2>/dev/null || true
