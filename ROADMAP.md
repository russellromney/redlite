# Roadmap

See [CHANGELOG.md](./CHANGELOG.md) for completed work.

---

## Planned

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

### HyperLogLog (Probabilistic Cardinality)

**Status: IN PROGRESS** - SDK wrappers exist, core implementation needed.

Approximate COUNT DISTINCT with O(1) memory per key. Useful for unique visitor counts, distinct element estimation.

**Commands:**
```bash
PFADD key element [element ...]    # Add elements to HLL
PFCOUNT key [key ...]              # Get cardinality estimate (0.81% error)
PFMERGE destkey sourcekey [sourcekey ...]  # Merge HLLs
```

**Schema:**
```sql
CREATE TABLE IF NOT EXISTS hll (
    id INTEGER PRIMARY KEY,
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    registers BLOB NOT NULL,  -- 16KB packed registers (16384 6-bit registers)
    UNIQUE(key_id)
);
```

**Implementation Tasks:**
- [ ] Add schema to `schema.sql`
- [ ] Implement in `db.rs`:
  - [ ] `pfadd(&self, key: &str, elements: &[&[u8]]) -> Result<bool>` - Add elements, return true if HLL modified
  - [ ] `pfcount(&self, keys: &[&str]) -> Result<i64>` - Get cardinality estimate (union if multiple keys)
  - [ ] `pfmerge(&self, dest: &str, sources: &[&str]) -> Result<()>` - Merge HLLs into destination
- [ ] Add to `redlite-ffi/src/lib.rs`:
  - [ ] `redlite_pfadd`, `redlite_pfcount`, `redlite_pfmerge`
- [ ] Add to Python SDK `rust/lib.rs`:
  - [ ] `pfadd`, `pfcount`, `pfmerge` methods on `EmbeddedDb`
- [ ] Run oracle tests

**Algorithm (HyperLogLog++):**
```rust
const P: u8 = 14;  // 2^14 = 16384 registers
const M: usize = 1 << P;  // 16384

fn hash_to_register(element: &[u8]) -> (usize, u8) {
    let hash = xxhash64(element);
    let index = (hash >> (64 - P)) as usize;  // First 14 bits = register index
    let w = hash << P | (1 << (P - 1));       // Remaining bits for leading zeros
    let leading_zeros = w.leading_zeros() as u8 + 1;
    (index, leading_zeros)
}

fn estimate(registers: &[u8; M]) -> f64 {
    let alpha = 0.7213 / (1.0 + 1.079 / M as f64);
    let sum: f64 = registers.iter().map(|&r| 2f64.powi(-(r as i32))).sum();
    let raw = alpha * (M * M) as f64 / sum;
    // Apply bias correction for small/large cardinalities
    correct_bias(raw, registers)
}
```

**Why build our own:** Avoid crate dependency for ~100 lines of code. Protects against supply chain issues. Algorithm is public domain (Flajolet et al. 2007).

---

### Bloom Filters (Probabilistic Set Membership)

**Status: IN PROGRESS** - SDK wrappers exist, core implementation needed.

Probabilistic "is this possibly in the set?" with configurable false positive rate. O(1) memory per filter.

**Commands:**
```bash
BF.RESERVE key error_rate capacity # Create with specific params
BF.ADD key item                    # Add item to filter
BF.EXISTS key item                 # Check if possibly present
BF.MADD key item [item ...]        # Batch add
BF.MEXISTS key item [item ...]     # Batch check
BF.CARD key                        # Estimated cardinality
BF.INFO key                        # Get filter info
```

**Schema:**
```sql
CREATE TABLE IF NOT EXISTS bloom_filters (
    id INTEGER PRIMARY KEY,
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    bits BLOB NOT NULL,           -- Bit array
    size INTEGER NOT NULL,        -- m: bit array size in bits
    num_hashes INTEGER NOT NULL,  -- k: hash function count
    capacity INTEGER NOT NULL,    -- Expected number of items
    error_rate REAL NOT NULL,     -- Target false positive rate
    items_added INTEGER DEFAULT 0,
    UNIQUE(key_id)
);
```

**Implementation Tasks:**
- [ ] Add schema to `schema.sql`
- [ ] Implement in `db.rs`:
  - [ ] `bf_reserve(&self, key: &str, error_rate: f64, capacity: i64) -> Result<()>` - Create filter
  - [ ] `bf_add(&self, key: &str, item: &[u8]) -> Result<bool>` - Add item, return true if newly added
  - [ ] `bf_exists(&self, key: &str, item: &[u8]) -> Result<bool>` - Check membership
  - [ ] `bf_madd(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>>` - Batch add
  - [ ] `bf_mexists(&self, key: &str, items: &[&[u8]]) -> Result<Vec<bool>>` - Batch check
  - [ ] `bf_card(&self, key: &str) -> Result<i64>` - Get items_added count
  - [ ] `bf_info(&self, key: &str) -> Result<BloomFilterInfo>` - Get metadata
- [ ] Add to `redlite-ffi/src/lib.rs`:
  - [ ] `redlite_bf_reserve`, `redlite_bf_add`, `redlite_bf_exists`, etc.
- [ ] Add to Python SDK `rust/lib.rs`:
  - [ ] All `bf_*` methods on `EmbeddedDb`
- [ ] Run oracle tests

**Algorithm:**
```rust
// Optimal parameters given error_rate (p) and capacity (n)
fn optimal_params(error_rate: f64, capacity: usize) -> (usize, usize) {
    let m = (-1.0 * capacity as f64 * error_rate.ln() / (2f64.ln().powi(2))).ceil() as usize;
    let k = ((m as f64 / capacity as f64) * 2f64.ln()).ceil() as usize;
    (m, k)  // m = bit array size, k = number of hash functions
}

// Use double hashing: h(i) = h1 + i * h2
fn get_hash_indices(item: &[u8], m: usize, k: usize) -> Vec<usize> {
    let h1 = xxhash64(item) as usize;
    let h2 = xxhash64(&[item, &[0x01]].concat()) as usize;
    (0..k).map(|i| (h1.wrapping_add(i.wrapping_mul(h2))) % m).collect()
}
```

**Why implement:** Command parity with Redis Stack. Users migrating from Redis shouldn't have to rewrite deduplication logic.

---

### Time Series

**Status: IN PROGRESS** - SDK wrappers exist, core implementation needed.

High-frequency time-stamped data with aggregation and retention.

**Phase 1 (Now): Native Table Implementation**

Store time series data in a dedicated table for efficient range queries and aggregation.

**Commands:**
```bash
TS.ADD key timestamp value         # Add data point (timestamp=* for auto)
TS.GET key                         # Get latest data point
TS.RANGE key from to               # Get data points in range
TS.RANGE key from to AGGREGATION avg 60000  # Aggregate in 60s buckets
TS.INFO key                        # Get metadata
```

**Schema:**
```sql
CREATE TABLE IF NOT EXISTS timeseries (
    id INTEGER PRIMARY KEY,
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    timestamp INTEGER NOT NULL,    -- Unix timestamp in milliseconds
    value REAL NOT NULL,
    UNIQUE(key_id, timestamp)
);
CREATE INDEX IF NOT EXISTS idx_timeseries_key_ts ON timeseries(key_id, timestamp);

CREATE TABLE IF NOT EXISTS timeseries_meta (
    id INTEGER PRIMARY KEY,
    key_id INTEGER NOT NULL REFERENCES keys(id) ON DELETE CASCADE,
    total_samples INTEGER DEFAULT 0,
    first_timestamp INTEGER,
    last_timestamp INTEGER,
    UNIQUE(key_id)
);
```

**Implementation Tasks:**
- [ ] Add schema to `schema.sql`
- [ ] Implement in `db.rs`:
  - [ ] `ts_add(&self, key: &str, timestamp: i64, value: f64) -> Result<i64>` - Add point, return timestamp (0 = auto)
  - [ ] `ts_get(&self, key: &str) -> Result<Option<(i64, f64)>>` - Get latest point
  - [ ] `ts_range(&self, key: &str, from: i64, to: i64) -> Result<Vec<(i64, f64)>>` - Get range
  - [ ] `ts_range_agg(&self, key: &str, from: i64, to: i64, agg: &str, bucket: i64) -> Result<Vec<(i64, f64)>>` - Aggregated range
  - [ ] `ts_info(&self, key: &str) -> Result<Option<TSInfo>>` - Get metadata
- [ ] Add to `redlite-ffi/src/lib.rs`:
  - [ ] `redlite_ts_add`, `redlite_ts_get`, `redlite_ts_range`, etc.
- [ ] Add to Python SDK `rust/lib.rs`:
  - [ ] All `ts_*` methods on `EmbeddedDb`
- [ ] Run oracle tests

**Aggregation Functions:**
- `avg` - Average value in bucket
- `sum` - Sum of values in bucket
- `min` - Minimum value in bucket
- `max` - Maximum value in bucket
- `count` - Number of samples in bucket
- `first` - First value in bucket
- `last` - Last value in bucket

**Special Timestamps:**
- `*` or `0` in TS.ADD = current time in milliseconds
- `-` in TS.RANGE = minimum timestamp (0)
- `+` in TS.RANGE = maximum timestamp (i64::MAX)

**Phase 2 (Future): Native Time Series Extension**

SQLite extension optimized for append-only time series:
- Append-only B-tree (no rebalancing on insert)
- Automatic time-based partitioning
- Built-in downsampling (1s → 1m → 1h → 1d)
- Retention policies (auto-delete old data)
- Compression (delta encoding timestamps, gorilla for values)

**Open source opportunity:** SQLite time series extension doesn't exist in a good form. Could be a standalone project.

---

## Maybe

- Lua scripting (EVAL/EVALSHA)
- XAUTOCLAIM
- ACL system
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
