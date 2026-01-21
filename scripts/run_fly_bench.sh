#!/bin/bash
set -e

# Output file for results (accessible via SSH)
OUTPUT_FILE="/tmp/benchmark_results.txt"

# Tee output to file and stdout
exec > >(tee -a "$OUTPUT_FILE") 2>&1

echo "=== Redlite Scaling Benchmarks ==="
echo "Results also saved to: $OUTPUT_FILE"
echo "Machine: $(cat /proc/cpuinfo | grep 'model name' | head -1 | cut -d: -f2)"
echo "Memory: $(free -h | grep Mem | awk '{print $2}')"
echo "CPUs: $(nproc)"
echo ""

# Function to flush Redis and delete RDB files
flush_redis() {
    echo "Flushing Redis..."
    redis-cli FLUSHALL ASYNC 2>/dev/null || true
    rm -f /var/lib/redis/dump.rdb /app/*.rdb dump.rdb 2>/dev/null || true
}

# Function to flush Redlite server
flush_redlite() {
    echo "Flushing Redlite server..."
    redis-cli -p 6381 FLUSHALL 2>/dev/null || true
}

# Start Redis in background with RDB snapshots (default)
echo "Starting Redis..."
redis-server --daemonize yes --save "60 1" --dir /tmp
sleep 1

# Verify Redis is running
redis-cli ping || { echo "Redis failed to start"; exit 1; }

# Start Redlite server (memory mode) in background
echo "Starting Redlite server (memory mode)..."
/app/redlite --db :memory: --addr 127.0.0.1:6381 &
REDLITE_PID=$!
sleep 2

# Verify Redlite is running
redis-cli -p 6381 ping || { echo "Redlite failed to start"; exit 1; }

echo ""
echo "Running scaling benchmarks..."
echo "Testing performance from 1M to 500M keys (up to ~100GB) to find scaling limits"
echo "Note: State is cleared between each benchmark size"
echo ""

# Scale test sizes (at ~200 bytes/entry):
# - 10m keys  ≈ 2GB
# - 50m keys  ≈ 10GB
# - 100m keys ≈ 20GB
# - 250m keys ≈ 50GB
# - 500m keys ≈ 100GB
#
# Target: 30-50% of data in page cache for production
# Stress test: 10-20% of data in cache (forces disk I/O)
#
# For 32GB RAM server with 100GB data:
# - 10GB cache = 10% (heavy disk I/O)
# - 20GB cache = 20% (moderate disk I/O)
# - 30GB cache = 30% (light disk I/O, target minimum)

echo "=== Phase 1: Quick validation (1M-10M keys, ~2GB) ==="
/app/bench scale-test \
    --sizes "1m,5m,10m" \
    --scenarios "cache_pattern,read_heavy,write_heavy" \
    --iterations 50000 \
    --cache-mb 2048 \
    --verbose

echo ""
echo "=== Phase 2: Medium scale (10M-50M keys, ~10GB) ==="
/app/bench scale-test \
    --sizes "10m,25m,50m" \
    --scenarios "cache_pattern,read_heavy,write_heavy" \
    --iterations 20000 \
    --cache-mb 4096 \
    --verbose

echo ""
echo "=== Phase 3: Large scale (50M-100M keys, ~20GB) ==="
echo "Testing with 10GB cache (50% of data)..."
/app/bench scale-test \
    --sizes "50m,75m,100m" \
    --scenarios "cache_pattern,read_heavy" \
    --iterations 10000 \
    --cache-mb 10240 \
    --verbose

echo ""
echo "=== Phase 4: GB-scale stress (100M-500M keys, 20-100GB) ==="
echo "Testing with 20GB cache (~10-20% of data) to simulate memory pressure..."
/app/bench scale-test \
    --sizes "100m,250m,500m" \
    --scenarios "cache_pattern,read_heavy" \
    --iterations 5000 \
    --cache-mb 20480 \
    --keep-dbs \
    --verbose

echo ""
echo "=== Phase 5: Cache ratio impact at 250M keys (~50GB data) ==="
echo "Testing different cache-to-data ratios..."
# 250M keys ≈ 50GB data
# Test cache ratios: 10%, 20%, 30%, 40%
for cache in 5120 10240 15360 20480; do
    pct=$((cache * 100 / 51200))
    echo "Testing with ${cache}MB cache (~${pct}% of data)..."
    /app/bench scale-test \
        --sizes "250m" \
        --scenarios "cache_pattern,read_heavy" \
        --iterations 5000 \
        --cache-mb $cache \
        --db-dir /tmp/redlite-scale
done

echo ""
echo "=== Phase 6: Maximum scale at 500M keys (~100GB data) ==="
echo "Testing cache ratios at 100GB scale..."
# 500M keys ≈ 100GB data
for cache in 10240 20480 30720; do
    pct=$((cache * 100 / 102400))
    echo "Testing with ${cache}MB cache (~${pct}% of data)..."
    /app/bench scale-test \
        --sizes "500m" \
        --scenarios "cache_pattern" \
        --iterations 2000 \
        --cache-mb $cache \
        --db-dir /tmp/redlite-scale
done

# Final cleanup
echo ""
echo "Cleaning up..."
flush_redis
flush_redlite
rm -f /tmp/dump.rdb 2>/dev/null || true

echo ""
echo "=== Benchmark Complete ==="
echo "Full results saved to: $OUTPUT_FILE"

# Keep machine running briefly so results can be retrieved
echo ""
echo "Sleeping 5 minutes to allow result retrieval via SSH..."
sleep 300
