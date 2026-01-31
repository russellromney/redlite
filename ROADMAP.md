# Roadmap

See [CHANGELOG.md](./CHANGELOG.md) for completed work.

---

## Planned

### Keys Commands Audit Fixes

**Goal**: Fix bugs, transaction safety gaps, and half-implemented features in core key operations (SCAN, TTL, RENAME, EXPIRE, DEL, etc.).

**Status**: In Progress

#### P0 — Bugs (Crash Safety & Correctness)

**1. `expire()` missing version bump** — `db/mod.rs:2023`
- Problem: `expire()` doesn't do `version = version + 1`, so WATCH can't detect TTL changes via EXPIRE. All siblings (`pexpire`, `persist`, `expireat`, `pexpireat`) correctly bump version.
- Fix: Add `version = version + 1` to the UPDATE statement.

**2. `rename()` not transaction-safe** — `db/mod.rs:2434-2493`
- Problem: Three steps (check source, delete destination, update source) are not wrapped in a transaction. Crash after deleting destination but before updating source loses both keys.
- Fix: Wrap in `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`, matching the pattern used by `copy()`.

**3. `rename()` skips hooks on overwritten destination** — `db/mod.rs:2462-2466`
- Problem: Raw `DELETE FROM keys` for destination doesn't call `call_on_del`, `record_history`, `fts_deindex`, or `ft_unindex_document`.
- Fix: Call appropriate hooks for the destination key before deleting it.

**4. `renamenx()` not transaction-safe** — `db/mod.rs:2497-2549`
- Problem: Check-if-destination-exists and rename UPDATE are not atomic. Concurrent writer could create destination between check and rename.
- Fix: Wrap in `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`.

**5. `del()` not transaction-safe** — `db/mod.rs:1469-1574`
- Problem: SELECT for key info, tombstone version bumps, and DELETE are separate operations with no transaction. Missed in the Session 62 transaction safety pass.
- Fix: Wrap in `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK`.

**6. `del()` records history for non-existent keys** — `db/mod.rs:1549-1553`
- Problem: History loop iterates over all requested keys, not just the ones that actually existed and were deleted.
- Fix: Iterate over `key_info` instead of `keys`.

**7. `cmd_randomkey` ignores `db.randomkey()`** — `server/commands/server.rs:1826-1839`
- Problem: Server handler calls `db.keys("*")` (loads ALL keys into memory), picks one with `DefaultHasher` + time. The proper `db.randomkey()` using `ORDER BY RANDOM() LIMIT 1` exists but is unused.
- Fix: Replace with `db.randomkey()` call.

#### P1 — Half-Work & Missing Features

**8. Read-only key ops taking write lock** — `db/mod.rs`
- Problem: `keys()`, `scan()`, `randomkey()`, `expiretime()`, `pexpiretime()` all lock the write connection despite being read-only. `key_type()`, `ttl()`, `pttl()`, `exists()` correctly use the read pool.
- Fix: Switch all five functions to use the read pool pattern.

**9. TOUCH is a no-op** — `server/commands/server.rs:1842-1851`
- Problem: `cmd_touch()` just calls `db.exists()`, never updates `last_accessed` or `access_count` despite the schema having both columns.
- Fix: Implement `db.touch()` that updates `last_accessed` and `access_count`, then returns the count of existing keys.

**10. SCAN missing TYPE filter** — `server/commands/keys.rs:125-170`
- Problem: Redis 6.0+ supports `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`. Parser only handles MATCH and COUNT.
- Fix: Parse TYPE argument, pass to `db.scan()`, add WHERE clause filtering on `keys.type`.

**11. EXPIRE/PEXPIRE/EXPIREAT/PEXPIREAT missing NX/XX/GT/LT flags** — `server/commands/keys.rs:78-101`
- Problem: Redis 7.0+ supports condition flags. All four expire commands hard-code `args.len() != 2`.
- Fix: Parse optional third argument, implement flag logic in db layer.

**12. COPY doesn't copy `timeseries_rules`** — `db/mod.rs:1898-1907`
- Problem: Copies `timeseries` and `timeseries_meta` but not `timeseries_rules` (compaction/downsampling config).
- Fix: Add INSERT...SELECT for `timeseries_rules` in the TimeSeries COPY branch.

**13. SCAN silent cursor reset** — `db/mod.rs:2090`
- Problem: `cursor.parse().unwrap_or(0)` silently restarts from beginning for garbage cursors. Redis returns an error.
- Fix: Return error for non-numeric, non-"0" cursors.

#### P2 — Polish

**14. OBJECT ENCODING returns static values** — `server/commands/server.rs:1878-1886`
- Problem: Always returns "embstr"/"listpack"/"skiplist" regardless of data size. Missing mappings for json, hll, bloom, timeseries, vectorset.
- Fix: Add mappings for all types. Optionally vary encoding based on element count (e.g., set with >128 members returns "hashtable").

#### Tests

Each fix above gets:
- A Rust unit test in `db/tests/tests_keys.rs` (regression test)
- A Python SDK integration test in `sdks/redlite-python/tests/test_keys.py` where applicable

---

### Lua Scripting Fixes

**Goal**: Fix 5 bugs/issues in the Lua scripting and FUNCTION implementation.

**Status**: In Progress

#### Fix 1: Route redis.call through dispatch_db_command (~210 commands)

**Problem**: `execute_redis_command_for_lua` manually implements ~67 commands with hand-rolled argument parsing. ~80% of redlite commands (streams, JSON, bitmap, timeseries, FTS, bloom, vector, geo) are missing and return errors from Lua scripts.

**Fix**: Replace `execute_redis_command_for_lua` with a thin adapter that converts args to the format `dispatch_db_command` expects, calls it, and converts the `RespValue` result back to `LuaValue`. This gives Lua scripts access to all ~210 commands with zero duplication.

**Files**: `crates/redlite/src/server/commands/server.rs`

**Tests**:
- Unit: Lua script calling JSON.SET/JSON.GET, TS.ADD/TS.GET, BF.ADD/BF.EXISTS, GEOADD/GEODIST
- Regression: Existing Lua tests still pass

#### Fix 2: FUNCTION LOAD timeout — missing kill_flag post-check

**Problem**: `load_library` has a timeout hook but does NOT check the `kill_flag` atomics after execution completes, unlike `execute_script`. A malicious library that catches the timeout via pcall could continue running.

**Fix**: Add post-execution kill_flag check to `load_library`, matching the pattern in `execute_script`.

**Files**: `crates/redlite/src/lua.rs`

**Tests**:
- Unit: FUNCTION LOAD with infinite loop times out
- Unit: SCRIPT KILL terminates a running FUNCTION LOAD
- Regression: Normal library loading still works

#### Fix 3: Global state pollution between scripts

**Problem**: The Lua VM is reused across script invocations. A script that sets `myvar = 42` pollutes the global environment for subsequent scripts. Real Redis resets globals between EVAL calls.

**Fix**: Before each script execution, snapshot the global table keys. After execution, delete any new globals and restore any modified builtins.

**Files**: `crates/redlite/src/lua.rs`

**Tests**:
- Unit: Script sets global, next script doesn't see it
- Unit: Script modifies math.floor, next script gets original
- Regression: KEYS/ARGV/redis are properly cleaned up (existing test)

#### Fix 4: LRU script cache eviction

**Problem**: Script cache uses `HashMap` with arbitrary iteration-order eviction when at capacity. Frequently-used scripts can be evicted while stale ones remain.

**Fix**: Replace `RwLock<HashMap<String, Vec<u8>>>` with a `LinkedHashMap` to get LRU ordering. On access, move entry to back. On eviction, remove from front. No new crate dependencies — implement using `IndexMap` (already available) or a simple hand-rolled LRU.

**Files**: `crates/redlite/src/lua.rs`

**Tests**:
- Unit: Most-recently-used script survives eviction, oldest is evicted
- Regression: Existing cache size / eviction hook tests still pass

#### Fix 5: Preserve Redis error prefixes in redis.call

**Problem**: Errors from `redis.call` are converted to strings via `.to_string()`, losing the Redis error prefix (WRONGTYPE, ERR, NOSCRIPT, etc.). Lua scripts can't pattern-match on error types.

**Fix**: Map `KvError` variants to Redis-standard error prefixes before passing to Lua. For `redis.pcall`, the error table's `err` field will contain the prefixed string.

**Files**: `crates/redlite/src/server/commands/server.rs`

**Tests**:
- Unit: redis.pcall on WRONGTYPE key returns error with "WRONGTYPE" prefix
- Unit: redis.call on missing script returns "NOSCRIPT" prefix
- Regression: Existing pcall error test still passes

---

### HNSW ANN Indexing for Vector Search

**Goal**: Accelerate VSIM from brute-force O(n) to O(log n) using in-memory HNSW indexing, ported from redkart.

**Status**: ✅ Implemented

**Architecture**: SQLite remains the source of truth. An ephemeral in-memory HNSW cache (via `hnsw_rs`) accelerates similarity search. The cache is built lazily on the first VSIM call, updated incrementally on VADD/VREM, and evicted on DEL/FLUSHDB/RENAME.

**Key Design Decisions**:
- **Lazy activation**: HNSW index only builds when a vector set has 64+ elements; below that, brute-force is sufficient
- **Tombstone deletion**: HNSW graphs can't cheaply delete nodes, so removed vectors are tombstoned and filtered at search time
- **Auto-rebuild**: When tombstones exceed 20% of the index, a full rebuild is triggered
- **Multi-metric dispatch**: `HnswIndex` enum dispatches to `DistCosine`, `DistL2`, or `DistDot` at the type level (currently defaults to Cosine)
- **Cache invalidation**: DEL, FLUSHDB, FLUSHALL, and RENAME all properly evict/re-key the cache

**Tuning Parameters** (matching redkart):
| Parameter | Value | Purpose |
|-----------|-------|---------|
| `HNSW_THRESHOLD` | 64 | Min vectors to activate HNSW |
| `HNSW_MAX_NB_CONN` (M) | 16 | Graph connectivity |
| `HNSW_EF_CONSTRUCTION` | 200 | Build-time quality |
| `HNSW_EF_SEARCH` | 50 | Search-time beam width |
| `HNSW_MAX_LAYERS` | 16 | Hierarchical depth |
| `TOMBSTONE_REBUILD_RATIO` | 0.20 | Rebuild when 20% tombstoned |

**Files Modified**:
- `Cargo.toml` - Added `hnsw_rs`, `parking_lot` dependencies (behind `vectors` feature)
- `src/db/vectors.rs` - Added `HnswIndex`, `VectorCache`, `DistanceMetric`; modified `vadd()`, `vrem()`, `vsim()`
- `src/db/mod.rs` - Added `vector_cache: DashMap<(i32, String), Arc<RwLock<VectorCache>>>` to `DbCore`
- `src/db/tests/tests_hnsw.rs` - 20 comprehensive tests

---

### Shared Trait API (redis-types)

**Goal**: Enable redlite and redkart to be interchangeable backends via shared traits.

**Status**: ✅ Traits defined in redis-types, ✅ Implemented in redkart, 🔲 Implement in redlite

#### Background

The `redis-types` crate defines shared operation traits (`CoreOps`, `StringOps`, `HashOps`, etc.) that allow backend-agnostic code:

```rust
use redis_types::{VectorOps, HashOps, Result};

fn semantic_cache_lookup<D: VectorOps + HashOps>(
    db: &D,
    query: &[f32],
) -> Result<Option<String>> {
    let matches = db.vsim("cache", query, 1, false)?;
    // Works with redlite OR redkart!
}
```

#### Implementation Plan

**Phase 1: Create `src/ops.rs` module**
- [ ] Add error conversion: `KvError` → `redis_types::Error`
- [ ] Import all traits from redis-types

**Phase 2: Implement Core Traits**
- [ ] `CoreOps` - select, del, exists, expire, ttl, keys, flushdb, dbsize
- [ ] `StringOps` - get, set, setnx, mget, mset, incr, append, etc.
- [ ] `HashOps` - hget, hset, hgetall, hdel, hincrby, hscan, etc.
- [ ] `ListOps` - lpush, rpush, lpop, rpop, lrange, llen, etc.
- [ ] `SetOps` - sadd, srem, smembers, sinter, sunion, sdiff, etc.
- [ ] `SortedSetOps` - zadd, zrange, zscore, zrank, zunionstore, etc.

**Phase 3: Implement Extended Traits**
- [ ] `VectorOps` - vadd, vsim, vget, vdel, vcard, vinfo (feature-gated)
- [ ] `SearchOps` - ft_create, ft_search (with KNN), ft_dropindex, etc.

**Phase 4: Finalize**
- [ ] Add `mod ops;` to lib.rs
- [ ] Re-export traits from lib.rs for convenience
- [ ] Add integration tests verifying trait compatibility
- [ ] Update benchmarks to use trait-based API

#### Key Adaptations Needed

Based on redkart implementation experience:

| Trait Method | Redlite Signature | Adaptation |
|--------------|-------------------|------------|
| `del` | Returns `i64` | Cast to `usize` |
| `exists` | Returns `i64` | Cast to `usize` |
| `expire` | Takes `i64` seconds | Validate positive, cast to `u64` |
| `vadd` | Takes `&[f32]`, `&str` | Match trait signature |
| `ft_search` | Custom options type | Convert from `FtSearchOptions` |

#### Files to Create/Modify

| File | Action |
|------|--------|
| `src/ops.rs` | NEW - All trait implementations |
| `src/lib.rs` | Add `mod ops;` and re-exports |

#### Success Criteria

- [ ] `cargo check` passes with all traits implemented
- [ ] Same benchmark code runs on both redlite and redkart
- [ ] Semantic cache example works with either backend

---

### Stability & Reliability

**Goal**: Production-grade stability through comprehensive testing and defensive programming.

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

### Stability & Reliability (Session 61)

#### Query Timeout - COMPLETE

**Problem**: Long-running queries can block the database and cause cascading failures.

**Solution**: Implemented query timeout using SQLite's `progress_handler`:
- Enabled `hooks` feature in rusqlite
- Progress handler called every 1000 SQLite opcodes
- Tracks query start time and aborts if exceeds timeout
- Detects new queries by monitoring gaps between handler calls

**Default**: 1000ms (1 second) - protects against runaway queries.

**Implementation**: `set_query_timeout()` in `db.rs`, called from all `open*()` methods.

---

#### Eviction Removal & Hooks System - COMPLETE

**Problem**: Built-in eviction added overhead to every GET operation (DashMap tracking) even when unused.

**Solution**: Removed all built-in eviction code and added hooks system for custom implementations:

**Removed**:
- All eviction policies (LRU, LFU, TTL, Random)
- Access tracking (DashMap on every GET)
- Eviction methods (`maybe_evict`, `track_access`, `maybe_flush_access_tracking`)
- Eviction configuration (`max_disk_bytes`, `max_memory_bytes`, `eviction_policy`)

**Added**:
```rust
pub trait DbHooks: Send + Sync {
    fn on_get(&self, key: &str, value: Option<&[u8]>) {}
    fn on_set(&self, key: &str, value: &[u8]) {}
    fn on_del(&self, key: &str, deleted: bool) {}
}

db.set_hooks(Some(Arc::new(MyCustomHooks)));
```

**Benefits**:
- Zero overhead when hooks not used (None = no allocation, no calls)
- Users implement exactly the eviction policy they need
- Cleaner, simpler codebase
- Faster GET operations (no tracking overhead)

---

#### Unwrap Elimination - COMPLETE

**Problem**: 3,161 instances of `.unwrap()` in production code - each a potential crash point.

**Solution**: Eliminated all production unwraps using:
- Lock poisoning recovery: `.unwrap_or_else(|e| e.into_inner())`
- Safe defaults: `.unwrap_or_default()` for SystemTime operations
- Let-else patterns for Option handling
- Error returns instead of panics

**Files Fixed**:
- `src/server/mod.rs` - 8 unwraps (Mutex, iterator patterns)
- `src/server/connection.rs` - 8 unwraps (RwLock operations)
- `src/server/pubsub.rs` - 7 unwraps (RwLock, panic→error conversion)
- `src/search.rs` - 2 production unwraps (iterator patterns)
- `src/db.rs` - 17 production unwraps (locks, SystemTime, iterator patterns)

**Result**: 0 production unwraps. ~3,000 remaining unwraps are all in test code (acceptable).

---

#### Property-Based Testing - COMPLETE

**Implementation**: 40+ proptest-based property tests across two test files.

**Tests in `tests/proptest_core.rs`**:
- `prop_set_get_roundtrip` - Any key/value roundtrips correctly
- `prop_expired_keys_stay_dead` - TTL expiration works with random values
- `prop_empty_key_value_handling` - Empty keys and values work
- `prop_ttl_edge_cases` - Large TTL values don't overflow
- `prop_mget_mixed_keys` - MGET handles existing/non-existing correctly
- `prop_del_any_keys` - DEL returns correct count for any key set
- `prop_integrity_after_operations` - Database integrity after random ops

**Tests in `redlite-dst/tests/properties.rs`**: 34 additional property tests for deterministic simulation.

---

#### SADD/SREM Batch Insert - COMPLETE

**Problem**: Per-member INSERT OR IGNORE was O(n) queries for n members.

**Solution**: Multi-row INSERT with IN clause for counting:
```rust
// SADD: 2 queries instead of 2n
// 1. Count existing: SELECT COUNT(*) FROM sets WHERE key_id = ? AND member IN (...)
// 2. Batch insert: INSERT OR IGNORE INTO sets (key_id, member) VALUES (...), (...), ...

// SREM: 1 query instead of n
// DELETE FROM sets WHERE key_id = ? AND member IN (...)
```

**Impact**: 10x faster for large sets.

---

### Transaction Safety for Multi-Step Writes (Session 62)

Wrap all multi-step write operations in `BEGIN IMMEDIATE` / `COMMIT` with `ROLLBACK` on error. A crash between statements in any of these functions leaves the database inconsistent.

#### strings.rs: append() - COMPLETE

**Problem**: DELETE key + INSERT key + INSERT string. Crash between DELETE and INSERT loses the key entirely.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### hashes.rs: hdel() - COMPLETE

**Problem**: DELETE hashes + DELETE keys not atomic. Crash leaves orphaned key record.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### hashes.rs: hgetdel() - COMPLETE

**Problem**: Multi-step DELETE loop + key cleanup. Partial execution leaves inconsistent hash state.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### hashes.rs: hgetex() - COMPLETE

**Problem**: Loop of DELETE/UPDATE on individual fields + key cleanup. Crash mid-loop leaves hash partially modified.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### sets.rs: smove() - COMPLETE

**Problem**: DELETE from source + INSERT to dest. Crash between them loses the member from both sets.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### sets.rs: clear_set_destination() - COMPLETE

**Problem**: DELETE sets + DELETE keys (called by SDIFFSTORE/SINTERSTORE/SUNIONSTORE). Crash leaves orphaned key metadata.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### sorted_sets.rs: zrem() - COMPLETE

**Problem**: DELETE zsets + DELETE keys. Crash leaves key with empty sorted set.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### sorted_sets.rs: zremrangebyrank() - COMPLETE

**Problem**: DELETE zsets + DELETE keys. Crash leaves partial removal state.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### sorted_sets.rs: zremrangebyscore_ex() - COMPLETE

**Problem**: DELETE zsets + DELETE keys. Crash leaves partial removal state.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### sorted_sets.rs: clear_key_for_overwrite() - COMPLETE

**Problem**: Deletes from 5 data tables + DELETE keys sequentially. Crash mid-loop leaves orphaned data across multiple tables.

**Solution**: Wrap in `BEGIN IMMEDIATE` / `COMMIT`.

---

#### geo.rs: geoadd() - COMPLETE

**Problem**: Each member requires INSERT/UPDATE to both geo_data and geo_rtree. Crash between them desyncs R*Tree index from data.

**Solution**: Wrap full geoadd operation in `BEGIN IMMEDIATE` / `COMMIT`.

---

### Timeseries Bugs, Performance, and New Commands (Session 63)

#### P0 — Data Safety

**1. Wrap ts_add() in transaction**
- Problem: 3 SQL statements (INSERT timeseries, INSERT/REPLACE meta, UPDATE keys) not atomic. Crash between them leaves inconsistent metadata.
- Fix: `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK` pattern.

**2. Add composite index on timeseries(key_id, timestamp)**
- Problem: TS.RANGE queries do full table scan. UNIQUE constraint exists but no explicit index for range scans.
- Fix: `CREATE INDEX IF NOT EXISTS idx_timeseries_key_ts ON timeseries(key_id, timestamp ASC)` in schema.

---

#### P1 — Performance & Correctness

**3. Fix O(n²) aggregation subquery**
- Problem: `(SELECT MIN(timestamp) FROM timeseries WHERE ...)` is a correlated subquery re-evaluated per row.
- Fix: Compute MIN(timestamp) once in a separate CTE, join into range_data.

**4. Reject NaN/Inf values**
- Problem: `f64::parse("nan")` succeeds, storing NaN silently corrupts aggregations.
- Fix: Validate in command handler, return error for NaN/Inf/−Inf.

**5. Optimize ts_add metadata — incremental update**
- Problem: Full `COUNT(*)/MIN/MAX` scan on every insert is O(n).
- Fix: Use incremental metadata update (track min/max/count, adjust on insert).

---

#### P2 — Schema Extensions

**6. Add labels table + retention/duplicate_policy to meta**
- New table: `timeseries_labels (key_id, label, value)` with index on (label, value) for filter queries.
- Add `retention INTEGER` and `duplicate_policy TEXT DEFAULT 'LAST'` columns to `timeseries_meta`.
- Add `timeseries_rules` table for compaction rules: `(source_key_id, dest_key_id, agg_type, bucket_duration)`.

---

#### P3 — New Commands (full Redis TimeSeries parity)

**7. TS.CREATE key [RETENTION ms] [DUPLICATE_POLICY policy] [LABELS label value ...]** — Pre-create timeseries with options.

**8. TS.ALTER key [RETENTION ms] [DUPLICATE_POLICY policy] [LABELS label value ...]** — Modify existing timeseries options.

**9. Update TS.ADD** — Respect DUPLICATE_POLICY (BLOCK, FIRST, LAST, MIN, MAX, SUM) and RETENTION. Support `ON_DUPLICATE` per-call override.

**10. TS.DEL key fromTimestamp toTimestamp** — Delete data points in range, return count deleted. Update metadata.

**11. TS.REVRANGE key from to [AGGREGATION agg bucket] [COUNT n]** — Reverse range query.

**12. TS.MADD key1 ts1 val1 key2 ts2 val2 ...** — Batch insert across multiple keys.

**13. TS.INCRBY / TS.DECRBY key value [TIMESTAMP ts]** — Increment/decrement latest value or at specific timestamp.

**14. TS.MGET [LATEST] FILTER filter...** — Bulk get latest from multiple keys matching label filter.

**15. TS.MRANGE / TS.MREVRANGE from to FILTER filter... [AGGREGATION ...]** — Bulk range query with label filter.

**16. TS.QUERYINDEX filter...** — Return keys matching label filter.

**17. TS.CREATERULE sourceKey destKey AGGREGATION agg bucket** — Create compaction rule.

**18. TS.DELETERULE sourceKey destKey** — Delete compaction rule.

**19. COUNT/LIMIT support for TS.RANGE and TS.REVRANGE** — `TS.RANGE key from to COUNT n`.

**20. Update TS.INFO** — Return full metadata: retention, duplicate_policy, labels, rules, chunk info.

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
