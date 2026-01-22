---
title: Extended Features
description: HyperLogLog, Bloom Filters, and TimeSeries commands in Redlite
---

Extended data structures for probabilistic counting, set membership testing, and time-series data. Compatible with Redis Stack modules.

## HyperLogLog

Probabilistic cardinality estimation with 0.81% standard error using O(1) memory per key. Useful for counting unique visitors, distinct elements, etc.

### Commands

| Command | Syntax | Description |
|---------|--------|-------------|
| PFADD | `PFADD key element [element ...]` | Add elements to HLL |
| PFCOUNT | `PFCOUNT key [key ...]` | Get cardinality estimate |
| PFMERGE | `PFMERGE destkey sourcekey [sourcekey ...]` | Merge HLLs |

### Examples

```bash
# Count unique visitors
127.0.0.1:6379> PFADD visitors user:1 user:2 user:3
(integer) 1
127.0.0.1:6379> PFADD visitors user:2 user:4 user:5
(integer) 1
127.0.0.1:6379> PFCOUNT visitors
(integer) 5

# Merge daily counts
127.0.0.1:6379> PFADD day1 alice bob charlie
(integer) 1
127.0.0.1:6379> PFADD day2 bob dave eve
(integer) 1
127.0.0.1:6379> PFMERGE week day1 day2
OK
127.0.0.1:6379> PFCOUNT week
(integer) 5
```

### Implementation Notes

- Uses HyperLogLog++ algorithm with 14-bit precision (16384 registers)
- Standard error: 0.81%
- Memory: ~16KB per HLL key
- Supports multi-key PFCOUNT for union cardinality

---

## Bloom Filters

Probabilistic set membership testing with configurable false positive rate. Useful for deduplication, caching, and pre-filtering.

### Commands

| Command | Syntax | Description |
|---------|--------|-------------|
| BF.RESERVE | `BF.RESERVE key error_rate capacity` | Create filter with params |
| BF.ADD | `BF.ADD key item` | Add item to filter |
| BF.EXISTS | `BF.EXISTS key item` | Check if item possibly exists |
| BF.MADD | `BF.MADD key item [item ...]` | Batch add items |
| BF.MEXISTS | `BF.MEXISTS key item [item ...]` | Batch check items |
| BF.CARD | `BF.CARD key` | Get items added count |
| BF.INFO | `BF.INFO key` | Get filter metadata |

### Examples

```bash
# Create filter for usernames (1% error, 10k capacity)
127.0.0.1:6379> BF.RESERVE usernames 0.01 10000
OK

# Add usernames
127.0.0.1:6379> BF.ADD usernames alice
(integer) 1
127.0.0.1:6379> BF.MADD usernames bob charlie dave
1) (integer) 1
2) (integer) 1
3) (integer) 1

# Check membership
127.0.0.1:6379> BF.EXISTS usernames alice
(integer) 1
127.0.0.1:6379> BF.EXISTS usernames unknown
(integer) 0
127.0.0.1:6379> BF.MEXISTS usernames alice bob unknown
1) (integer) 1
2) (integer) 1
3) (integer) 0

# Get filter info
127.0.0.1:6379> BF.INFO usernames
1) capacity
2) (integer) 10000
3) size
4) (integer) 95851
5) num_hashes
6) (integer) 7
7) items_added
8) (integer) 4
9) error_rate
10) "0.01"
```

### Auto-Create Behavior

If you use `BF.ADD` on a non-existent key, a filter is automatically created with:
- Error rate: 1%
- Capacity: 1000 items

Use `BF.RESERVE` first for custom parameters.

### Implementation Notes

- Optimal parameters calculated from error rate and capacity
- Uses double hashing: h(i) = h1 + i*h2
- Memory scales with capacity and error rate
- False positives possible; false negatives never occur

---

## TimeSeries

Time-stamped data storage with range queries and aggregation. Useful for metrics, IoT data, and monitoring.

### Commands

| Command | Syntax | Description |
|---------|--------|-------------|
| TS.ADD | `TS.ADD key timestamp value` | Add data point |
| TS.GET | `TS.GET key` | Get latest data point |
| TS.RANGE | `TS.RANGE key from to [AGGREGATION type bucket]` | Get range with optional aggregation |
| TS.INFO | `TS.INFO key` | Get time series metadata |

### Examples

```bash
# Add temperature readings
127.0.0.1:6379> TS.ADD temperature 1000 23.5
(integer) 1000
127.0.0.1:6379> TS.ADD temperature 2000 24.1
(integer) 2000
127.0.0.1:6379> TS.ADD temperature 3000 23.8
(integer) 3000
127.0.0.1:6379> TS.ADD temperature 4000 24.5
(integer) 4000

# Get latest reading
127.0.0.1:6379> TS.GET temperature
1) (integer) 4000
2) "24.5"

# Get all readings in range
127.0.0.1:6379> TS.RANGE temperature 0 5000
1) 1) (integer) 1000
   2) "23.5"
2) 1) (integer) 2000
   2) "24.1"
3) 1) (integer) 3000
   2) "23.8"
4) 1) (integer) 4000
   2) "24.5"

# Aggregate: average per 2000ms bucket
127.0.0.1:6379> TS.RANGE temperature 0 5000 AGGREGATION avg 2000
1) 1) (integer) 1000
   2) "23.8"
2) 1) (integer) 3000
   2) "24.15"

# Get metadata
127.0.0.1:6379> TS.INFO temperature
1) total_samples
2) (integer) 4
3) first_timestamp
4) (integer) 1000
5) last_timestamp
6) (integer) 4000
```

### Aggregation Functions

| Function | Description |
|----------|-------------|
| `avg` | Average value in bucket |
| `sum` | Sum of values in bucket |
| `min` | Minimum value in bucket |
| `max` | Maximum value in bucket |
| `count` | Number of samples in bucket |
| `first` | First value in bucket |
| `last` | Last value in bucket |

### Special Timestamps

| Syntax | Meaning |
|--------|---------|
| `*` | Current time (TS.ADD only) |
| `-` | Minimum timestamp (0) |
| `+` | Maximum timestamp |

```bash
# Auto-timestamp
127.0.0.1:6379> TS.ADD metrics * 42.0
(integer) 1705856400000

# Full range
127.0.0.1:6379> TS.RANGE metrics - +
```

### Implementation Notes

- Timestamps in milliseconds
- Indexed for efficient range queries
- Bucket-aligned aggregation (aligns to first timestamp in range)
- Metadata tracks total samples, first/last timestamps

---

## Embedded API

### Python

```python
from redlite import Redlite

db = Redlite(":memory:")

# HyperLogLog
db.pfadd("visitors", "user1", "user2", "user3")
count = db.pfcount("visitors")  # ~3

# Bloom Filter
db.bf_reserve("emails", 0.01, 10000)
db.bf_add("emails", "alice@example.com")
exists = db.bf_exists("emails", "alice@example.com")  # True

# TimeSeries
db.ts_add("temp", 1000, 23.5)
db.ts_add("temp", 2000, 24.1)
latest = db.ts_get("temp")  # (2000, 24.1)
data = db.ts_range("temp", 0, -1)  # [(1000, 23.5), (2000, 24.1)]
agg = db.ts_range_agg("temp", 0, -1, "avg", 1000)
```

### Rust

```rust
use redlite::Db;

let db = Db::open_memory()?;

// HyperLogLog
let modified = db.pfadd("visitors", &[b"user1", b"user2", b"user3"])?;
let count = db.pfcount(&["visitors"])?;

// Bloom Filter
db.bf_reserve("emails", 0.01, 10000)?;
db.bf_add("emails", b"alice@example.com")?;
let exists = db.bf_exists("emails", b"alice@example.com")?;

// TimeSeries
db.ts_add("temp", 1000, 23.5)?;
db.ts_add("temp", 2000, 24.1)?;
let latest = db.ts_get("temp")?;
let data = db.ts_range("temp", 0, -1)?;
let agg = db.ts_range_agg("temp", 0, -1, "avg", 1000)?;
```

## See Also

- [Strings](/commands/strings/) - Simple key-value storage
- [Hashes](/commands/hashes/) - Field-value pairs
- [Sorted Sets](/commands/sorted-sets/) - Scored members (alternative for time series)
