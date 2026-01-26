#!/bin/bash
set -e

SCENARIOS="get_only set_only read_heavy write_heavy"
BACKENDS="redkart redlite"
ITERATIONS=10000
DATASET_SIZE=10000

echo "========================================" echo "Benchmark Comparison: Redkart vs Redlite"
echo "========================================"
echo ""

for backend in $BACKENDS; do
    echo "### Running benchmarks for $backend ###"
    echo ""
    for scenario in $SCENARIOS; do
        echo "Running $scenario..."
        ./target/release/redlite-bench scenario \
            --scenario-file scenarios/comprehensive.yaml \
            --name $scenario \
            --backend $backend \
            --memory \
            --iterations $ITERATIONS \
            --dataset-size $DATASET_SIZE | tee -a results_${backend}.txt
        echo ""
    done
    echo ""
done

echo "Benchmarks complete!"
