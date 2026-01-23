# Roadmap

See [CHANGELOG.md](./CHANGELOG.md) for completed work.

---

## Planned

### Stability & Reliability

**Goal**: Production-grade stability through comprehensive testing and defensive programming.

#### P0: Query Timeout (1 second default)

**Problem**: Long-running queries can block the database and cause cascading failures.

**Solution**: Add per-query timeout with SQLite's `progress_handler`:
```rust
impl Db {
    pub fn set_query_timeout(&self, timeout_ms: u64) {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Progress handler called every N VM instructions
        conn.progress_handler(100, move || {
            if query_elapsed() > timeout_ms {
                true  // Abort query
            } else {
                false // Continue
            }
        });
    }
}
```

**Default**: 1000ms (1 second) - redlite is optimized for fast operations, not long transactions.

**Benefits**:
- Prevents runaway queries from degrading performance
- Client gets clear timeout error instead of hanging
- Protects against accidental full table scans

**Implementation**: `db.rs:~300` (in `open()` method)

---

#### P0: Unwrap Audit & Elimination

**Problem**: 3043 instances of `.unwrap()` in codebase - each is a potential crash point.

**Strategy**:
1. **Identify critical paths** (GET, SET, DEL, server hot paths)
2. **Replace with proper error handling**:
   ```rust
   // BAD: Panics on None
   let value = map.get(&key).unwrap();

   // GOOD: Returns error
   let value = map.get(&key).ok_or(KvError::NotFound)?;

   // GOOD: Has safe fallback
   let value = map.get(&key).unwrap_or_default();
   ```
3. **Create helper macro** for common patterns:
   ```rust
   macro_rules! ok_or_internal {
       ($expr:expr, $msg:expr) => {
           $expr.ok_or_else(|| KvError::InternalError($msg.into()))?
       };
   }
   ```

**Phases**:
- **Phase 1**: Hot paths (GET, SET, DEL, MGET, MSET) - 0 unwraps allowed
- **Phase 2**: Server/network layer - minimal unwraps with documentation
- **Phase 3**: Test code can keep unwraps (tests should panic on error)

**Tooling**:
```bash
# Find unwraps excluding test code
rg "\.unwrap\(\)" --type rust --glob '!**/tests/**' | wc -l

# CI check: fail if unwraps increase
./scripts/count_unwraps.sh > unwrap_count.txt
git diff unwrap_count.txt --exit-code
```

**Success Metric**: <100 unwraps in production code (down from 3043)

---

#### P0: Circuit Breaker for Eviction

**Problem**: Eviction can fail repeatedly (disk full, corruption, bugs), wasting CPU and blocking operations.

**Solution**: Circuit breaker pattern with exponential backoff:
```rust
struct CircuitBreaker {
    failures: AtomicUsize,
    last_attempt: AtomicI64,
    state: Mutex<CircuitState>,
}

enum CircuitState {
    Closed,     // Normal - eviction allowed
    Open,       // Broken - eviction disabled
    HalfOpen,   // Testing - try one eviction
}

impl CircuitBreaker {
    fn try_evict<F>(&self, f: F) -> Result<()>
    where F: FnOnce() -> Result<()> {
        let state = *self.state.lock().unwrap();

        match state {
            CircuitState::Open => {
                // Check if enough time passed to retry (exponential backoff)
                let elapsed = Self::now_ms() - self.last_attempt.load(Ordering::Relaxed);
                let backoff_ms = 1000 * 2_u64.pow(self.failures.load(Ordering::Relaxed) as u32);

                if elapsed < backoff_ms.min(300_000) {
                    return Err(KvError::CircuitBreakerOpen);
                }

                *self.state.lock().unwrap() = CircuitState::HalfOpen;
            }
            _ => {}
        }

        // Try eviction
        match f() {
            Ok(()) => {
                self.failures.store(0, Ordering::Relaxed);
                *self.state.lock().unwrap() = CircuitState::Closed;
                Ok(())
            }
            Err(e) => {
                let failures = self.failures.fetch_add(1, Ordering::Relaxed) + 1;

                if failures >= 5 {
                    *self.state.lock().unwrap() = CircuitState::Open;
                    tracing::error!("Circuit breaker OPEN after {} failures", failures);
                }

                Err(e)
            }
        }
    }
}
```

**Benefits**:
- Stops wasting CPU on failing evictions
- Exponential backoff prevents tight failure loops
- Auto-recovery when eviction starts working again
- Clear error message when circuit is open

**Implementation**: `db.rs:~1050` (in `maybe_evict()`)

---

#### P1: Property-Based Testing

**What it is**: Testing with **randomly generated inputs** instead of hand-picked examples.

**Why it matters**: Finds edge cases you didn't think of (null bytes, empty strings, huge values, race conditions).

**Example**:
```rust
use proptest::prelude::*;

proptest! {
    // Test with ANY string and ANY byte array
    #[test]
    fn prop_set_get_roundtrip(
        key in ".*",  // Any UTF-8 string
        value in prop::collection::vec(any::<u8>(), 0..10000)  // Any bytes, 0-10KB
    ) {
        let db = Db::open_memory()?;
        db.set(&key, &value, None)?;
        assert_eq!(db.get(&key)?, Some(value));
    }

    // Test that expired keys never come back
    #[test]
    fn prop_expired_keys_stay_dead(
        key in ".*",
        ttl_ms in 1i64..100i64,
    ) {
        let db = Db::open_memory()?;
        db.set(&key, b"value", Some(Duration::from_millis(ttl_ms)))?;

        std::thread::sleep(Duration::from_millis(ttl_ms + 50));

        // Key should be gone
        assert_eq!(db.get(&key)?, None);

        // New set should work
        db.set(&key, b"new", None)?;
        assert_eq!(db.get(&key)?, Some(b"new".to_vec()));
    }

    // Test concurrent operations don't corrupt data
    #[test]
    fn prop_concurrent_operations_no_corruption(
        ops in prop::collection::vec(operation_strategy(), 100..1000)
    ) {
        let db = Db::open_memory()?;

        // Run operations concurrently
        let handles: Vec<_> = ops.chunks(100)
            .map(|chunk| {
                let db = db.clone();
                std::thread::spawn(move || {
                    for op in chunk {
                        execute_operation(&db, op);
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        // Verify database is not corrupted
        assert!(db.verify_integrity()?.is_empty());
    }
}
```

**Bugs it catches**:
- Empty keys/values causing panics
- Special characters (NUL bytes, SQL injection attempts)
- Integer overflow in TTL calculations
- Race conditions in concurrent access
- Memory leaks with large values

**Implementation**:
1. Add `proptest` to dev-dependencies
2. Create `tests/proptest_*.rs` files
3. Run with `cargo test --release` (slow but thorough)

**Success Criteria**: 10+ property-based tests covering core operations

---

#### P1: Crash Recovery Testing

**Goal**: Prove redlite **never corrupts data**, even with:
- Process crashes mid-write
- Power loss during checkpoint
- Disk full during transaction
- Kill -9 at any point

**Implementation using redlite-dst**:
```rust
// Deterministic simulation: crash at every possible point
#[test]
fn test_crash_at_all_points() {
    let operations = generate_workload(); // SET, GET, DEL, etc.

    for (op_idx, crash_point) in enumerate_crash_points(&operations) {
        let db_path = format!("/tmp/crash_test_{}.db", op_idx);

        // Run operations until crash point
        let mut sim = Simulation::new(&db_path);
        sim.run_until(operations[..crash_point].iter());

        // CRASH
        sim.kill();

        // Restart and verify
        let db = Db::open(&db_path).unwrap();

        // Database must be readable
        assert!(db.verify_integrity().unwrap().is_empty(),
                "Corruption after crash at operation {}", op_idx);

        // Data must be consistent
        verify_invariants(&db);

        std::fs::remove_file(&db_path).ok();
    }
}

fn verify_invariants(db: &Db) {
    // 1. All keys have valid types
    // 2. Foreign keys are valid (no orphans)
    // 3. Access counts >= 0
    // 4. Expiry times are in future or NULL
    // 5. No duplicate keys in same db
    // etc.
}
```

**Simpler version (without DST)**:
```rust
#[test]
fn test_kill_during_write() {
    for seed in 0..100 {
        let path = format!("/tmp/crash_{}.db", seed);

        // Start writer process
        let child = Command::new(env!("CARGO_BIN_EXE_redlite"))
            .args(&["write-loop", &path, &seed.to_string()])
            .spawn()
            .unwrap();

        // Let it run briefly
        std::thread::sleep(Duration::from_millis(10 + seed % 100));

        // KILL -9 (simulate crash)
        unsafe { libc::kill(child.id() as i32, libc::SIGKILL); }
        child.wait().ok();

        // Verify database survived
        let db = Db::open(&path).unwrap();
        assert!(db.verify_integrity().unwrap().is_empty());

        cleanup(&path);
    }
}
```

**Success Criteria**:
- 1000+ crash scenarios tested
- 0 corruptions found
- All invariants hold after recovery
- Integrated into CI (runs on every PR)

---

### Performance Optimizations (Batch Operations)

**Goal**: Eliminate N+1 query patterns for 10-100x speedup on batch operations.

#### P2: SADD/SREM Batch Insert
**Location**: `db.rs:6776-6817`
**Problem**: Per-member INSERT OR IGNORE
**Fix**: Multi-row INSERT
**Impact**: 10x faster for large sets

---

### Mobile SDKs (Local-First)

**Goal**: Enable redlite as the local cache/store for mobile apps - Redis semantics without a server.

**Value Proposition**:
- Structured data (hashes, lists, sorted sets) without SQL boilerplate
- Automatic TTL expiration for cache invalidation
- Familiar Redis API for developers
- Single file, zero config, works offline

#### SDK Priority Order

| Priority | Language | Binding Tool | Platform | Status |
|----------|----------|--------------|----------|--------|
| 1 | **Dart** | [flutter_rust_bridge](https://github.com/aspect-build/aspect-dev) | iOS + Android + Web | Planned |
| 2 | **Swift** | [swift-bridge](https://github.com/chinedufn/swift-bridge) | Native iOS | Planned |
| 3 | **Kotlin** | [jni-rs](https://github.com/jni-rs/jni-rs) | Native Android | Planned |
| 4 | **Ruby** | [magnus](https://github.com/matsadler/magnus) | Server-side | Planned |

#### Dart/Flutter SDK (Highest Priority)

**Rationale**: Single codebase covers iOS, Android, and Web. flutter_rust_bridge auto-generates Dart bindings from Rust with minimal boilerplate.

**Architecture**:
```
Flutter App
    │
    ▼
redlite_flutter (Dart package)
    │
    ▼
flutter_rust_bridge (generated FFI)
    │
    ▼
redlite-dart (Rust crate)
    │
    ▼
redlite core
```

**API Design**:
```dart
final db = await Redlite.open('app_cache.db');

// Caching with TTL
await db.setex('user:123', jsonEncode(userData), 3600); // 1 hour TTL
final user = await db.get('user:123');

// Sorted sets for leaderboards
await db.zadd('leaderboard', {'alice': 100, 'bob': 85});
final top10 = await db.zrevrange('leaderboard', 0, 9);

// Lists for activity feeds
await db.lpush('feed:123', newActivity);
final feed = await db.lrange('feed:123', 0, 49);
```

**Build**:
```bash
cd sdks/redlite-dart
flutter_rust_bridge_codegen generate
flutter pub get
```

#### Swift SDK

**Binding Options**:
1. **swift-bridge** - Pure Rust, generates Swift bindings
2. **C FFI** - Use existing libredlite_ffi.dylib with Swift C interop
3. **UniFFI** - Mozilla's cross-language binding generator

**Recommendation**: swift-bridge for best Swift ergonomics.

#### Kotlin SDK

**Binding Options**:
1. **jni-rs** - Direct JNI bindings from Rust
2. **UniFFI** - Generates Kotlin bindings from UDL
3. **JNI via C** - Use existing C FFI layer

**Recommendation**: jni-rs for direct Rust→Kotlin path.

#### Ruby SDK

**Binding Options**:
1. **magnus** - Modern Ruby bindings, similar to PyO3
2. **rutie** - Alternative Ruby bindings
3. **C FFI** - Use existing libredlite_ffi.dylib with Ruby FFI gem

**Recommendation**: magnus for PyO3-like developer experience.

---

### Server Mode HA (High Availability)

**Goal**: Dead-simple failover for server mode with ~5 second recovery time.

**Design Philosophy**: Redis Sentinel takes 10-30 seconds for failover. We can beat that with a simpler design that uses S3 as the coordination layer (already there for Litestream).

#### Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Redlite HA                               │
│                                                              │
│   Leader ───────► S3 config (check every 5s for followers)  │
│      │                                                       │
│      │  heartbeat (1s)                                      │
│      ▼                                                       │
│   Follower ◄──── Litestream restore (continuous from S3)    │
│      │                                                       │
│      └────► watches leader, takes over if missing 5s        │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

#### Protocol

**Leader responsibilities:**
1. Send heartbeat to follower every 1 second
2. Check S3 config every 5 seconds for new followers
3. Stream WAL to S3 via Litestream
4. If network issues prevent heartbeat delivery → step down

**Follower responsibilities:**
1. Receive heartbeat from leader, update last-seen timestamp
2. Continuously restore from Litestream (always ~1s behind)
3. If no heartbeat for 5 seconds:
   - Grab S3 lease (prevents split-brain)
   - Try to notify old leader (best effort)
   - Promote self to leader
   - Start Litestream replication (now source of truth)

**Old leader recovery:**
- When old leader comes back online, it sees lease is held by another node
- Automatically demotes to follower
- Starts Litestream restore from S3

#### Constraints

- **Single follower only** — No race condition for lease, simpler protocol
- **S3 as coordination** — Lease file with conditional writes prevents split-brain
- **Litestream for data** — No custom replication protocol needed

#### Failover Timeline

```
0s     - Leader dies (or network partition)
1-5s   - Follower detects missing heartbeats
5s     - Follower grabs S3 lease
5.1s   - Follower promotes, starts serving
─────────────────────────────────────────
Total: ~5 seconds (vs Redis 10-30 seconds)
```

#### S3 Lease File

```json
{
  "holder": "node-abc123",
  "timestamp": "2024-01-15T10:30:00Z",
  "expires": "2024-01-15T10:30:15Z"
}
```

Conditional PUT (ETag/If-Match) ensures only one node can grab the lease.

#### Implementation

```rust
struct HaNode {
    role: Role,              // Leader or Follower
    node_id: String,
    litestream: LitestreamHandle,
    s3_client: S3Client,
    follower_addr: Option<SocketAddr>,
}

impl HaNode {
    // Leader: send heartbeats
    async fn heartbeat_loop(&self) {
        loop {
            if let Some(addr) = &self.follower_addr {
                self.send_heartbeat(addr).await;
            }
            sleep(Duration::from_secs(1)).await;
        }
    }

    // Follower: watch for leader death
    async fn watch_leader(&self) {
        loop {
            if self.last_heartbeat.elapsed() > Duration::from_secs(5) {
                if self.try_grab_lease().await.is_ok() {
                    self.promote().await;
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    async fn promote(&mut self) {
        self.litestream.stop_restore().await;
        self.litestream.start_replicate().await;
        self.role = Role::Leader;
    }

    async fn demote(&mut self) {
        self.litestream.stop_replicate().await;
        self.litestream.start_restore().await;
        self.role = Role::Follower;
    }
}
```

#### Fly.io Integration

On Fly, the proxy can serve as health check routing:

```toml
# fly.toml
[[services]]
  internal_port = 6379

  [[services.http_checks]]
    path = "/health"
    interval = "2s"
    timeout = "1s"
```

Health endpoint returns 200 if leader, 503 if follower. Fly routes to healthy node.

#### Edge Cases

1. **S3 down** — Both nodes continue with last known role until S3 recovers
2. **Litestream lag** — Follower may be missing last ~1s of writes on promotion (acceptable for cache)
3. **Both nodes start simultaneously** — First to grab lease wins, other becomes follower
4. **Leader notification fails** — Old leader will discover via S3 lease check

#### Cost Comparison

```
Redis Sentinel HA:     3+ nodes, all in memory     $500-2000/mo
Redlite HA:            2 nodes, data on disk       $50-100/mo
                       + S3 pennies
```

#### Success Criteria

- [ ] Leader/follower mode implemented
- [ ] 1s heartbeat protocol working
- [ ] S3 lease grab with conditional writes
- [ ] Automatic promotion on leader failure
- [ ] Automatic demotion when old leader returns
- [ ] Litestream integration (replicate/restore switching)
- [ ] <5 second failover time
- [ ] Tests: leader death, follower promotion, old leader recovery

---

## Completed

### Performance Optimizations (Session 60)

#### Lock-Free Access Tracking - COMPLETE

**Problem**: Write lock on every GET operation serialized all concurrent reads.

**Solution**: Replaced `RwLock<HashMap>` with `DashMap` for lock-free concurrent access.

**Impact**: Enables true concurrent reads (10x+ improvement for concurrent workloads).

---

#### Single JOIN Query for GET - COMPLETE

**Problem**: GET required 2 separate queries (metadata + value).

**Solution**: Merged into single LEFT JOIN query.

**Impact**: 50% reduction in queries per GET operation.

---

#### Efficient Eviction Sampling - COMPLETE

**Problem**: `ORDER BY RANDOM()` requires full table scan + sort (O(n log n)).

**Solution**: Modulo-based random selection using primary key index (O(log n)).

**Impact**: 100-1000x faster eviction for large datasets (20-300ms → <1ms).

---

#### MSET N+1 Pattern Fix - COMPLETE

**Problem**: MSET ran SELECT query after every INSERT (3 queries per key).

**Solution**: Use `RETURNING id` clause to get key_id from INSERT.

**Impact**: For 100 keys: 300 queries → 200 queries (33% reduction).

---

#### Compound Index for Eviction - COMPLETE

**Addition**: `CREATE INDEX idx_keys_db_expire ON keys(db, expire_at)`.

**Impact**: Faster queries filtering by both database and expiry time.

---

#### XAUTOCLAIM Command - COMPLETE

**What**: Redis 6.2+ stream command that atomically claims pending entries.

**Implementation**: Combines XPENDING + XCLAIM into single operation.

**API**: `XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]`

**Returns**: `[next_cursor, [entries...]]` for pagination.

**Impact**: Completes Redis stream compatibility (~96% command coverage).

---

### Extended Features (Session 53)

#### HyperLogLog (Probabilistic Cardinality) - COMPLETE

Approximate COUNT DISTINCT with O(1) memory per key. Useful for unique visitor counts, distinct element estimation.

**Commands:**
- `PFADD key element [element ...]` - Add elements to HLL
- `PFCOUNT key [key ...]` - Get cardinality estimate (0.81% error)
- `PFMERGE destkey sourcekey [sourcekey ...]` - Merge HLLs

**Implementation:** 14-bit precision (16384 registers), HyperLogLog++ algorithm with bias correction. All oracle tests passing.

---

#### Bloom Filters (Probabilistic Set Membership) - COMPLETE

Probabilistic "is this possibly in the set?" with configurable false positive rate. O(1) memory per filter.

**Commands:**
- `BF.RESERVE key error_rate capacity` - Create with specific params
- `BF.ADD key item` - Add item to filter
- `BF.EXISTS key item` - Check if possibly present
- `BF.MADD key item [item ...]` - Batch add
- `BF.MEXISTS key item [item ...]` - Batch check
- `BF.CARD key` - Estimated cardinality
- `BF.INFO key` - Get filter info

**Implementation:** Optimal m/k parameter calculation, double hashing for indices. All oracle tests passing.

---

#### Time Series - COMPLETE

High-frequency time-stamped data with aggregation.

**Commands:**
- `TS.ADD key timestamp value` - Add data point (timestamp=* for auto)
- `TS.GET key` - Get latest data point
- `TS.RANGE key from to` - Get data points in range
- `TS.RANGE key from to AGGREGATION avg 60000` - Aggregate in buckets
- `TS.INFO key` - Get metadata

**Aggregation Functions:** avg, sum, min, max, count, first, last

**Implementation:** Dedicated timeseries table with indexed timestamps, bucket-aligned aggregation. All oracle tests passing.

**Phase 2 (Future):** Native SQLite time series extension with append-only B-tree, compression, retention policies.

---

## Maybe

- Lua scripting (EVAL/EVALSHA)
- ACL system (see discussion in ROADMAP - recommend platform-level auth instead)
- Nightly CI for battle tests (`.github/workflows/battle-test.yml`, 1M seeds)

### SDK-Assisted Failover

Optimize the HA design with client-side awareness for sub-second failover.

**Concept**: The basic HA design uses 5-second heartbeat timeout for failover. Client SDKs can detect leader failure immediately (request timeout) and trigger faster promotion.

**Client Behavior:**
```python
class RedliteClient:
    def __init__(self, leader: str, follower: str, timeout_ms: int = 100):
        self.leader = leader
        self.follower = follower
        self.active = self.leader
        self.timeout = timeout_ms

    def request(self, cmd):
        try:
            return self.conn(self.active).execute(cmd, timeout=self.timeout)
        except Timeout:
            # Leader timed out - try follower
            self.active = self.follower if self.active == self.leader else self.leader
            return self.conn(self.active).execute(cmd)
```

**Failover Scenarios:**

| Scenario | Server-Only HA | SDK-Assisted |
|----------|---------------|--------------|
| Leader dead | ~5 seconds | **~200ms** |
| Network blip to leader | ~5 seconds | **0ms** (retry succeeds) |
| False alarm | Protected by S3 lease | Protected by S3 lease |

**Safety**: S3 lease prevents split-brain. Even with aggressive client retries, only one node can grab the lease.

### Soft Delete + PURGE

Mark keys as deleted without removing data. Enables recovery and audit trails.

**Concept:**
```bash
SOFT DEL key [key ...]     # Mark as deleted (recoverable)
UNDELETE key               # Recover soft-deleted key
PURGE key [key ...]        # Permanently delete
PURGE DELETED BEFORE timestamp  # Bulk purge old deletions
```

**Implementation consideration:** Similar to TTL filtering - we already filter on `expire_at`. Could add `deleted_at`:
- NULL = not deleted
- timestamp = soft deleted at this time

**Who uses this:**
- Audit/compliance (retain deleted data for N days)
- Undo functionality
- Debugging ("what happened to this key?")
- Paranoid users who want recoverability

---

## Not Planned

- **Cluster mode** — Use [Litestream](https://litestream.io) for replication
- **Sentinel** — Single-node focus with simple HA (see above)
- **Redis Modules** — Use native Rust extensions instead

---

## Feature Flags

**Default (no flags needed):**
- All core Redis commands (strings, hashes, lists, sets, zsets, streams)
- Full-text search: FT.*, FTS commands (uses SQLite's built-in FTS5)
- English stemming (porter, built into FTS5)

**Optional extensions:**
```toml
[features]
geo = []          # GEO* commands — uses SQLite's built-in R*Tree (no extra deps)
vectors = []      # V* commands — adds sqlite-vector (~500KB)
fuzzy = []        # Trigram tokenizer + Levenshtein distance for fuzzy search
spellcheck = []   # FT.SPELLCHECK, FT.DICT* — adds spellfix1 (~50KB)
languages = []    # Non-English stemmers — adds Snowball (~200KB)
geoshape = []     # GEOSHAPE field type — enables Geopoly

full = ["vectors", "geo", "fuzzy"]  # Production-ready features
```

**Installation:**
```bash
# Default: full Redis + Search (no geo, no vectors)
cargo install redlite

# With geospatial commands
cargo install redlite --features geo

# With vector search
cargo install redlite --features vectors

# Everything (vectors + geo)
cargo install redlite --features full
```

---

## Principles

1. **Embedded-first** — Library mode is primary
2. **Disk is cheap** — Don't optimize for memory like Redis
3. **SQLite foundation** — ACID, durability, zero config
4. **Redis-compatible** — Existing clients should work
5. **Extend thoughtfully** — Add features Redis doesn't have
