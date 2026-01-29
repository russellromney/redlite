//! Flutter/Dart bindings for Redlite using flutter_rust_bridge.
//!
//! This module provides the public API exposed to Dart.

use std::sync::Arc;
use std::time::Duration;

use flutter_rust_bridge::frb;

/// Error type for Redlite operations
#[derive(Debug)]
pub struct RedliteError {
    pub message: String,
}

impl From<redlite::KvError> for RedliteError {
    fn from(err: redlite::KvError) -> Self {
        RedliteError {
            message: err.to_string(),
        }
    }
}

/// Set options for SET command
#[frb(dart_metadata = ("freezed"))]
pub struct SetOptions {
    /// Expiration in seconds
    pub ex: Option<i64>,
    /// Expiration in milliseconds
    pub px: Option<i64>,
    /// Only set if key does not exist
    pub nx: bool,
    /// Only set if key exists
    pub xx: bool,
}

impl Default for SetOptions {
    fn default() -> Self {
        Self {
            ex: None,
            px: None,
            nx: false,
            xx: false,
        }
    }
}

/// Sorted set member with score
#[frb(dart_metadata = ("freezed"))]
pub struct ZMember {
    pub score: f64,
    pub member: Vec<u8>,
}

/// Key type enum
#[frb]
pub enum KeyType {
    String,
    List,
    Set,
    Hash,
    ZSet,
    Stream,
    Json,
    None,
}

/// Bloom filter metadata
#[frb(dart_metadata = ("freezed"))]
pub struct BloomFilterInfo {
    pub capacity: i64,
    pub size: i64,
    pub num_filters: i64,
    pub num_hashes: i64,
    pub items_added: i64,
    pub error_rate: f64,
    pub expansion: u32,
}

/// Time series data point
#[frb(dart_metadata = ("freezed"))]
pub struct TSDataPoint {
    pub timestamp: i64,
    pub value: f64,
}

/// Time series metadata
#[frb(dart_metadata = ("freezed"))]
pub struct TSInfo {
    pub total_samples: i64,
    pub first_timestamp: i64,
    pub last_timestamp: i64,
}

impl From<Option<redlite::KeyType>> for KeyType {
    fn from(kt: Option<redlite::KeyType>) -> Self {
        match kt {
            Some(redlite::KeyType::String) => KeyType::String,
            Some(redlite::KeyType::List) => KeyType::List,
            Some(redlite::KeyType::Set) => KeyType::Set,
            Some(redlite::KeyType::Hash) => KeyType::Hash,
            Some(redlite::KeyType::ZSet) => KeyType::ZSet,
            Some(redlite::KeyType::Stream) => KeyType::Stream,
            Some(redlite::KeyType::Json) => KeyType::Json,
            None => KeyType::None,
        }
    }
}

/// Key information returned by keyinfo()
#[frb(dart_metadata = ("freezed"))]
pub struct KeyInfo {
    pub key_type: KeyType,
    pub ttl: i64,
    pub created_at: i64,
    pub updated_at: i64,
}

/// Redlite embedded database - Redis API with SQLite durability.
///
/// Provides direct access to the Redlite database without network overhead.
#[frb(opaque)]
pub struct Db {
    inner: Arc<redlite::Db>,
}

impl Db {
    /// Open a database at the given path.
    /// Use ":memory:" for an in-memory database.
    #[frb(sync)]
    pub fn open(path: String) -> Result<Db, RedliteError> {
        redlite::Db::open(&path)
            .map(|db| Db {
                inner: Arc::new(db),
            })
            .map_err(Into::into)
    }

    /// Open an in-memory database.
    #[frb(sync)]
    pub fn open_memory() -> Result<Db, RedliteError> {
        redlite::Db::open_memory()
            .map(|db| Db {
                inner: Arc::new(db),
            })
            .map_err(Into::into)
    }

    /// Open a database with custom cache size in MB.
    #[frb(sync)]
    pub fn open_with_cache(path: String, cache_mb: i64) -> Result<Db, RedliteError> {
        redlite::Db::open_with_cache(&path, cache_mb)
            .map(|db| Db {
                inner: Arc::new(db),
            })
            .map_err(Into::into)
    }

    // =========================================================================
    // String Commands
    // =========================================================================

    /// Get the value of a key.
    pub fn get(&self, key: String) -> Result<Option<Vec<u8>>, RedliteError> {
        self.inner.get(&key).map_err(Into::into)
    }

    /// Set a key-value pair with optional TTL in seconds.
    pub fn set(
        &self,
        key: String,
        value: Vec<u8>,
        ttl_seconds: Option<i64>,
    ) -> Result<(), RedliteError> {
        let ttl = ttl_seconds.map(|s| Duration::from_secs(s as u64));
        self.inner.set(&key, &value, ttl).map_err(Into::into)
    }

    /// Set a key-value pair with options (NX, XX, EX, PX).
    pub fn set_opts(
        &self,
        key: String,
        value: Vec<u8>,
        options: SetOptions,
    ) -> Result<bool, RedliteError> {
        let ttl = if let Some(ex) = options.ex {
            Some(Duration::from_secs(ex as u64))
        } else if let Some(px) = options.px {
            Some(Duration::from_millis(px as u64))
        } else {
            None
        };
        let opts = redlite::SetOptions {
            ttl,
            nx: options.nx,
            xx: options.xx,
        };
        self.inner.set_opts(&key, &value, opts).map_err(Into::into)
    }

    /// Set key with expiration in seconds.
    pub fn setex(&self, key: String, seconds: i64, value: Vec<u8>) -> Result<(), RedliteError> {
        self.inner.setex(&key, seconds, &value).map_err(Into::into)
    }

    /// Set key with expiration in milliseconds.
    pub fn psetex(
        &self,
        key: String,
        milliseconds: i64,
        value: Vec<u8>,
    ) -> Result<(), RedliteError> {
        self.inner
            .psetex(&key, milliseconds, &value)
            .map_err(Into::into)
    }

    /// Get and delete a key.
    pub fn getdel(&self, key: String) -> Result<Option<Vec<u8>>, RedliteError> {
        self.inner.getdel(&key).map_err(Into::into)
    }

    /// Append value to a key, return new length.
    pub fn append(&self, key: String, value: Vec<u8>) -> Result<i64, RedliteError> {
        self.inner
            .append(&key, &value)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Get the length of the value stored at key.
    pub fn strlen(&self, key: String) -> Result<i64, RedliteError> {
        self.inner
            .strlen(&key)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Get a substring of the value stored at key.
    pub fn getrange(&self, key: String, start: i64, end: i64) -> Result<Vec<u8>, RedliteError> {
        self.inner.getrange(&key, start, end).map_err(Into::into)
    }

    /// Overwrite part of a string at key starting at offset.
    pub fn setrange(&self, key: String, offset: i64, value: Vec<u8>) -> Result<i64, RedliteError> {
        self.inner
            .setrange(&key, offset, &value)
            .map_err(Into::into)
    }

    /// Increment the integer value of a key by one.
    pub fn incr(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.incr(&key).map_err(Into::into)
    }

    /// Decrement the integer value of a key by one.
    pub fn decr(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.decr(&key).map_err(Into::into)
    }

    /// Increment the integer value of a key by amount.
    pub fn incrby(&self, key: String, increment: i64) -> Result<i64, RedliteError> {
        self.inner.incrby(&key, increment).map_err(Into::into)
    }

    /// Decrement the integer value of a key by amount.
    pub fn decrby(&self, key: String, decrement: i64) -> Result<i64, RedliteError> {
        self.inner.decrby(&key, decrement).map_err(Into::into)
    }

    /// Increment the float value of a key by amount.
    pub fn incrbyfloat(&self, key: String, increment: f64) -> Result<f64, RedliteError> {
        self.inner
            .incrbyfloat(&key, increment)
            .and_then(|s| s.parse::<f64>().map_err(|_| redlite::KvError::NotFloat))
            .map_err(Into::into)
    }

    // =========================================================================
    // Key Commands
    // =========================================================================

    /// Delete one or more keys, return count deleted.
    pub fn del(&self, keys: Vec<String>) -> Result<i64, RedliteError> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner
            .del(&key_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Check if keys exist, return count of existing keys.
    pub fn exists(&self, keys: Vec<String>) -> Result<i64, RedliteError> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner
            .exists(&key_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Get the type of a key.
    pub fn key_type(&self, key: String) -> Result<KeyType, RedliteError> {
        self.inner
            .key_type(&key)
            .map(|kt| kt.into())
            .map_err(Into::into)
    }

    /// Get TTL in seconds.
    pub fn ttl(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.ttl(&key).map_err(Into::into)
    }

    /// Get TTL in milliseconds.
    pub fn pttl(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.pttl(&key).map_err(Into::into)
    }

    /// Set expiration in seconds.
    pub fn expire(&self, key: String, seconds: i64) -> Result<bool, RedliteError> {
        self.inner.expire(&key, seconds).map_err(Into::into)
    }

    /// Set expiration in milliseconds.
    pub fn pexpire(&self, key: String, milliseconds: i64) -> Result<bool, RedliteError> {
        self.inner.pexpire(&key, milliseconds).map_err(Into::into)
    }

    /// Set expiration at Unix timestamp (seconds).
    pub fn expireat(&self, key: String, unix_time: i64) -> Result<bool, RedliteError> {
        self.inner.expireat(&key, unix_time).map_err(Into::into)
    }

    /// Set expiration at Unix timestamp (milliseconds).
    pub fn pexpireat(&self, key: String, unix_time_ms: i64) -> Result<bool, RedliteError> {
        self.inner
            .pexpireat(&key, unix_time_ms)
            .map_err(Into::into)
    }

    /// Remove expiration from a key.
    pub fn persist(&self, key: String) -> Result<bool, RedliteError> {
        self.inner.persist(&key).map_err(Into::into)
    }

    /// Rename a key.
    pub fn rename(&self, key: String, newkey: String) -> Result<(), RedliteError> {
        self.inner.rename(&key, &newkey).map_err(Into::into)
    }

    /// Rename a key only if newkey does not exist.
    pub fn renamenx(&self, key: String, newkey: String) -> Result<bool, RedliteError> {
        self.inner.renamenx(&key, &newkey).map_err(Into::into)
    }

    /// Find all keys matching a pattern.
    pub fn keys(&self, pattern: String) -> Result<Vec<String>, RedliteError> {
        self.inner.keys(&pattern).map_err(Into::into)
    }

    /// Get the number of keys in the database.
    pub fn dbsize(&self) -> Result<i64, RedliteError> {
        self.inner.dbsize().map(|n| n as i64).map_err(Into::into)
    }

    /// Delete all keys in the current database.
    pub fn flushdb(&self) -> Result<(), RedliteError> {
        self.inner.flushdb().map_err(Into::into)
    }

    // =========================================================================
    // Hash Commands
    // =========================================================================

    /// Set a single hash field.
    pub fn hset(&self, key: String, field: String, value: Vec<u8>) -> Result<i64, RedliteError> {
        let pairs: Vec<(&str, &[u8])> = vec![(&field, &value)];
        self.inner.hset(&key, &pairs).map_err(Into::into)
    }

    /// Set multiple hash fields.
    pub fn hmset(
        &self,
        key: String,
        mapping: Vec<(String, Vec<u8>)>,
    ) -> Result<i64, RedliteError> {
        let pairs: Vec<(&str, &[u8])> = mapping
            .iter()
            .map(|(f, v)| (f.as_str(), v.as_slice()))
            .collect();
        self.inner.hset(&key, &pairs).map_err(Into::into)
    }

    /// Get a hash field value.
    pub fn hget(&self, key: String, field: String) -> Result<Option<Vec<u8>>, RedliteError> {
        self.inner.hget(&key, &field).map_err(Into::into)
    }

    /// Delete hash fields.
    pub fn hdel(&self, key: String, fields: Vec<String>) -> Result<i64, RedliteError> {
        let field_refs: Vec<&str> = fields.iter().map(|s| s.as_str()).collect();
        self.inner
            .hdel(&key, &field_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Check if hash field exists.
    pub fn hexists(&self, key: String, field: String) -> Result<bool, RedliteError> {
        self.inner.hexists(&key, &field).map_err(Into::into)
    }

    /// Get number of fields in a hash.
    pub fn hlen(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.hlen(&key).map(|n| n as i64).map_err(Into::into)
    }

    /// Get all field names in a hash.
    pub fn hkeys(&self, key: String) -> Result<Vec<String>, RedliteError> {
        self.inner.hkeys(&key).map_err(Into::into)
    }

    /// Get all values in a hash.
    pub fn hvals(&self, key: String) -> Result<Vec<Vec<u8>>, RedliteError> {
        self.inner.hvals(&key).map_err(Into::into)
    }

    /// Increment hash field by integer.
    pub fn hincrby(&self, key: String, field: String, increment: i64) -> Result<i64, RedliteError> {
        self.inner
            .hincrby(&key, &field, increment)
            .map_err(Into::into)
    }

    /// Get all fields and values in a hash.
    pub fn hgetall(&self, key: String) -> Result<Vec<(String, Vec<u8>)>, RedliteError> {
        self.inner.hgetall(&key).map_err(Into::into)
    }

    /// Get values of multiple hash fields.
    pub fn hmget(
        &self,
        key: String,
        fields: Vec<String>,
    ) -> Result<Vec<Option<Vec<u8>>>, RedliteError> {
        let field_refs: Vec<&str> = fields.iter().map(|s| s.as_str()).collect();
        self.inner.hmget(&key, &field_refs).map_err(Into::into)
    }

    // =========================================================================
    // List Commands
    // =========================================================================

    /// Push values to the left of a list.
    pub fn lpush(&self, key: String, values: Vec<Vec<u8>>) -> Result<i64, RedliteError> {
        let value_refs: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        self.inner
            .lpush(&key, &value_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Push values to the right of a list.
    pub fn rpush(&self, key: String, values: Vec<Vec<u8>>) -> Result<i64, RedliteError> {
        let value_refs: Vec<&[u8]> = values.iter().map(|v| v.as_slice()).collect();
        self.inner
            .rpush(&key, &value_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Pop values from the left of a list.
    pub fn lpop(&self, key: String, count: Option<i64>) -> Result<Vec<Vec<u8>>, RedliteError> {
        let cnt = count.map(|c| c as usize);
        self.inner.lpop(&key, cnt).map_err(Into::into)
    }

    /// Pop values from the right of a list.
    pub fn rpop(&self, key: String, count: Option<i64>) -> Result<Vec<Vec<u8>>, RedliteError> {
        let cnt = count.map(|c| c as usize);
        self.inner.rpop(&key, cnt).map_err(Into::into)
    }

    /// Get list length.
    pub fn llen(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.llen(&key).map(|n| n as i64).map_err(Into::into)
    }

    /// Get a range of elements from a list.
    pub fn lrange(&self, key: String, start: i64, stop: i64) -> Result<Vec<Vec<u8>>, RedliteError> {
        self.inner.lrange(&key, start, stop).map_err(Into::into)
    }

    /// Get element at index in a list.
    pub fn lindex(&self, key: String, index: i64) -> Result<Option<Vec<u8>>, RedliteError> {
        self.inner.lindex(&key, index).map_err(Into::into)
    }

    /// Trim list to specified range.
    pub fn ltrim(&self, key: String, start: i64, stop: i64) -> Result<(), RedliteError> {
        self.inner.ltrim(&key, start, stop).map_err(Into::into)
    }

    /// Set element at index in a list.
    pub fn lset(&self, key: String, index: i64, value: Vec<u8>) -> Result<(), RedliteError> {
        self.inner.lset(&key, index, &value).map_err(Into::into)
    }

    // =========================================================================
    // Set Commands
    // =========================================================================

    /// Add members to a set.
    pub fn sadd(&self, key: String, members: Vec<Vec<u8>>) -> Result<i64, RedliteError> {
        let member_refs: Vec<&[u8]> = members.iter().map(|m| m.as_slice()).collect();
        self.inner
            .sadd(&key, &member_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Remove members from a set.
    pub fn srem(&self, key: String, members: Vec<Vec<u8>>) -> Result<i64, RedliteError> {
        let member_refs: Vec<&[u8]> = members.iter().map(|m| m.as_slice()).collect();
        self.inner
            .srem(&key, &member_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Get all members of a set.
    pub fn smembers(&self, key: String) -> Result<Vec<Vec<u8>>, RedliteError> {
        self.inner.smembers(&key).map_err(Into::into)
    }

    /// Check if member is in a set.
    pub fn sismember(&self, key: String, member: Vec<u8>) -> Result<bool, RedliteError> {
        self.inner.sismember(&key, &member).map_err(Into::into)
    }

    /// Get number of members in a set.
    pub fn scard(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.scard(&key).map(|n| n as i64).map_err(Into::into)
    }

    /// Get difference between sets.
    pub fn sdiff(&self, keys: Vec<String>) -> Result<Vec<Vec<u8>>, RedliteError> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner.sdiff(&key_refs).map_err(Into::into)
    }

    /// Get intersection of sets.
    pub fn sinter(&self, keys: Vec<String>) -> Result<Vec<Vec<u8>>, RedliteError> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner.sinter(&key_refs).map_err(Into::into)
    }

    /// Get union of sets.
    pub fn sunion(&self, keys: Vec<String>) -> Result<Vec<Vec<u8>>, RedliteError> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner.sunion(&key_refs).map_err(Into::into)
    }

    // =========================================================================
    // Sorted Set Commands
    // =========================================================================

    /// Add members with scores to a sorted set.
    pub fn zadd(&self, key: String, members: Vec<ZMember>) -> Result<i64, RedliteError> {
        let zmembers: Vec<redlite::ZMember> = members
            .into_iter()
            .map(|m| redlite::ZMember {
                score: m.score,
                member: m.member,
            })
            .collect();
        self.inner
            .zadd(&key, &zmembers)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Remove members from a sorted set.
    pub fn zrem(&self, key: String, members: Vec<Vec<u8>>) -> Result<i64, RedliteError> {
        let member_refs: Vec<&[u8]> = members.iter().map(|m| m.as_slice()).collect();
        self.inner
            .zrem(&key, &member_refs)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Get score of a member in a sorted set.
    pub fn zscore(&self, key: String, member: Vec<u8>) -> Result<Option<f64>, RedliteError> {
        self.inner.zscore(&key, &member).map_err(Into::into)
    }

    /// Get number of members in a sorted set.
    pub fn zcard(&self, key: String) -> Result<i64, RedliteError> {
        self.inner.zcard(&key).map(|n| n as i64).map_err(Into::into)
    }

    /// Count members in a sorted set within a score range.
    pub fn zcount(&self, key: String, min_score: f64, max_score: f64) -> Result<i64, RedliteError> {
        self.inner
            .zcount(&key, min_score, max_score)
            .map(|n| n as i64)
            .map_err(Into::into)
    }

    /// Increment score of a member in a sorted set.
    pub fn zincrby(
        &self,
        key: String,
        increment: f64,
        member: Vec<u8>,
    ) -> Result<f64, RedliteError> {
        self.inner
            .zincrby(&key, increment, &member)
            .map_err(Into::into)
    }

    /// Get members by rank range (ascending order).
    pub fn zrange(
        &self,
        key: String,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> Result<Vec<ZMember>, RedliteError> {
        self.inner
            .zrange(&key, start, stop, with_scores)
            .map(|members| {
                members
                    .into_iter()
                    .map(|m| ZMember {
                        score: m.score,
                        member: m.member,
                    })
                    .collect()
            })
            .map_err(Into::into)
    }

    /// Get members by rank range (descending order).
    pub fn zrevrange(
        &self,
        key: String,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> Result<Vec<ZMember>, RedliteError> {
        self.inner
            .zrevrange(&key, start, stop, with_scores)
            .map(|members| {
                members
                    .into_iter()
                    .map(|m| ZMember {
                        score: m.score,
                        member: m.member,
                    })
                    .collect()
            })
            .map_err(Into::into)
    }

    /// Get rank of a member in a sorted set (ascending order).
    pub fn zrank(&self, key: String, member: Vec<u8>) -> Result<Option<i64>, RedliteError> {
        self.inner.zrank(&key, &member).map_err(Into::into)
    }

    /// Get rank of a member in a sorted set (descending order).
    pub fn zrevrank(&self, key: String, member: Vec<u8>) -> Result<Option<i64>, RedliteError> {
        self.inner.zrevrank(&key, &member).map_err(Into::into)
    }

    // =========================================================================
    // Multi-key Commands
    // =========================================================================

    /// Get values of multiple keys.
    pub fn mget(&self, keys: Vec<String>) -> Vec<Option<Vec<u8>>> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner.mget(&key_refs)
    }

    /// Set multiple key-value pairs atomically.
    pub fn mset(&self, pairs: Vec<(String, Vec<u8>)>) -> Result<(), RedliteError> {
        let pair_refs: Vec<(&str, &[u8])> = pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_slice()))
            .collect();
        self.inner.mset(&pair_refs).map_err(Into::into)
    }

    // =========================================================================
    // Scan Commands
    // =========================================================================

    /// Incrementally iterate keys matching a pattern.
    pub fn scan(
        &self,
        cursor: String,
        pattern: Option<String>,
        count: i64,
    ) -> Result<(String, Vec<String>), RedliteError> {
        self.inner
            .scan(&cursor, pattern.as_deref(), count as usize)
            .map_err(Into::into)
    }

    /// Incrementally iterate hash fields.
    pub fn hscan(
        &self,
        key: String,
        cursor: String,
        pattern: Option<String>,
        count: i64,
    ) -> Result<(String, Vec<(String, Vec<u8>)>), RedliteError> {
        self.inner
            .hscan(&key, &cursor, pattern.as_deref(), count as usize)
            .map_err(Into::into)
    }

    /// Incrementally iterate set members.
    pub fn sscan(
        &self,
        key: String,
        cursor: String,
        pattern: Option<String>,
        count: i64,
    ) -> Result<(String, Vec<Vec<u8>>), RedliteError> {
        self.inner
            .sscan(&key, &cursor, pattern.as_deref(), count as usize)
            .map_err(Into::into)
    }

    /// Incrementally iterate sorted set members with scores.
    pub fn zscan(
        &self,
        key: String,
        cursor: String,
        pattern: Option<String>,
        count: i64,
    ) -> Result<(String, Vec<(Vec<u8>, f64)>), RedliteError> {
        self.inner
            .zscan(&key, &cursor, pattern.as_deref(), count as usize)
            .map_err(Into::into)
    }

    // =========================================================================
    // Server Commands
    // =========================================================================

    /// Run SQLite VACUUM to reclaim space.
    pub fn vacuum(&self) -> Result<i64, RedliteError> {
        self.inner.vacuum().map(|n| n as i64).map_err(Into::into)
    }

    // =========================================================================
    // JSON Commands (ReJSON-compatible)
    // =========================================================================

    /// Set a JSON value at the given path.
    /// Use "$" for root path.
    pub fn json_set(
        &self,
        key: String,
        path: String,
        value: String,
        nx: bool,
        xx: bool,
    ) -> Result<bool, RedliteError> {
        self.inner
            .json_set(&key, &path, &value, nx, xx)
            .map_err(Into::into)
    }

    /// Get JSON values at the given paths.
    pub fn json_get(&self, key: String, paths: Vec<String>) -> Result<Option<String>, RedliteError> {
        let path_refs: Vec<&str> = paths.iter().map(|p| p.as_str()).collect();
        self.inner.json_get(&key, &path_refs).map_err(Into::into)
    }

    /// Delete JSON value at the given path.
    pub fn json_del(&self, key: String, path: Option<String>) -> Result<i64, RedliteError> {
        self.inner.json_del(&key, path.as_deref()).map_err(Into::into)
    }

    /// Get the type of JSON value at the given path.
    pub fn json_type(&self, key: String, path: Option<String>) -> Result<Option<String>, RedliteError> {
        self.inner.json_type(&key, path.as_deref()).map_err(Into::into)
    }

    /// Increment a numeric JSON value.
    pub fn json_numincrby(
        &self,
        key: String,
        path: String,
        increment: f64,
    ) -> Result<String, RedliteError> {
        self.inner
            .json_numincrby(&key, &path, increment)
            .map_err(Into::into)
    }

    /// Append to a string JSON value.
    pub fn json_strappend(
        &self,
        key: String,
        path: Option<String>,
        value: String,
    ) -> Result<i64, RedliteError> {
        self.inner
            .json_strappend(&key, path.as_deref(), &value)
            .map_err(Into::into)
    }

    /// Get length of a string JSON value.
    pub fn json_strlen(&self, key: String, path: Option<String>) -> Result<Option<i64>, RedliteError> {
        self.inner.json_strlen(&key, path.as_deref()).map_err(Into::into)
    }

    /// Append values to a JSON array.
    pub fn json_arrappend(
        &self,
        key: String,
        path: String,
        values: Vec<String>,
    ) -> Result<i64, RedliteError> {
        let value_refs: Vec<&str> = values.iter().map(|v| v.as_str()).collect();
        self.inner
            .json_arrappend(&key, &path, &value_refs)
            .map_err(Into::into)
    }

    /// Get length of a JSON array.
    pub fn json_arrlen(&self, key: String, path: Option<String>) -> Result<Option<i64>, RedliteError> {
        self.inner.json_arrlen(&key, path.as_deref()).map_err(Into::into)
    }

    /// Pop an element from a JSON array.
    pub fn json_arrpop(
        &self,
        key: String,
        path: Option<String>,
        index: Option<i64>,
    ) -> Result<Option<String>, RedliteError> {
        self.inner
            .json_arrpop(&key, path.as_deref(), index)
            .map_err(Into::into)
    }

    /// Clear container JSON values (arrays/objects become empty).
    pub fn json_clear(&self, key: String, path: Option<String>) -> Result<i64, RedliteError> {
        self.inner.json_clear(&key, path.as_deref()).map_err(Into::into)
    }

    // =========================================================================
    // History Commands
    // =========================================================================

    /// Enable history tracking globally.
    /// retention_type: "unlimited", "time", or "count"
    pub fn history_enable_global(
        &self,
        retention_type: String,
        retention_value: i64,
    ) -> Result<(), RedliteError> {
        let retention = match retention_type.as_str() {
            "unlimited" => redlite::RetentionType::Unlimited,
            "time" => redlite::RetentionType::Time(retention_value),
            "count" => redlite::RetentionType::Count(retention_value),
            _ => redlite::RetentionType::Unlimited,
        };
        self.inner
            .history_enable_global(retention)
            .map_err(Into::into)
    }

    /// Enable history tracking for a specific database.
    pub fn history_enable_database(
        &self,
        db_num: i64,
        retention_type: String,
        retention_value: i64,
    ) -> Result<(), RedliteError> {
        let retention = match retention_type.as_str() {
            "unlimited" => redlite::RetentionType::Unlimited,
            "time" => redlite::RetentionType::Time(retention_value),
            "count" => redlite::RetentionType::Count(retention_value),
            _ => redlite::RetentionType::Unlimited,
        };
        self.inner
            .history_enable_database(db_num as i32, retention)
            .map_err(Into::into)
    }

    /// Enable history tracking for a specific key.
    pub fn history_enable_key(
        &self,
        key: String,
        retention_type: String,
        retention_value: i64,
    ) -> Result<(), RedliteError> {
        let retention = match retention_type.as_str() {
            "unlimited" => redlite::RetentionType::Unlimited,
            "time" => redlite::RetentionType::Time(retention_value),
            "count" => redlite::RetentionType::Count(retention_value),
            _ => redlite::RetentionType::Unlimited,
        };
        self.inner
            .history_enable_key(&key, retention)
            .map_err(Into::into)
    }

    /// Disable history tracking globally.
    pub fn history_disable_global(&self) -> Result<(), RedliteError> {
        self.inner.history_disable_global().map_err(Into::into)
    }

    /// Disable history tracking for a specific database.
    pub fn history_disable_database(&self, db_num: i64) -> Result<(), RedliteError> {
        self.inner
            .history_disable_database(db_num as i32)
            .map_err(Into::into)
    }

    /// Disable history tracking for a specific key.
    pub fn history_disable_key(&self, key: String) -> Result<(), RedliteError> {
        self.inner.history_disable_key(&key).map_err(Into::into)
    }

    /// Check if history tracking is enabled for a key.
    pub fn is_history_enabled(&self, key: String) -> Result<bool, RedliteError> {
        self.inner.is_history_enabled(&key).map_err(Into::into)
    }

    // =========================================================================
    // FTS (Full-Text Search) Commands
    // =========================================================================

    /// Enable FTS indexing globally.
    pub fn fts_enable_global(&self) -> Result<(), RedliteError> {
        self.inner.fts_enable_global().map_err(Into::into)
    }

    /// Enable FTS indexing for a specific database.
    pub fn fts_enable_database(&self, db_num: i64) -> Result<(), RedliteError> {
        self.inner
            .fts_enable_database(db_num as i32)
            .map_err(Into::into)
    }

    /// Enable FTS indexing for keys matching a pattern.
    pub fn fts_enable_pattern(&self, pattern: String) -> Result<(), RedliteError> {
        self.inner.fts_enable_pattern(&pattern).map_err(Into::into)
    }

    /// Enable FTS indexing for a specific key.
    pub fn fts_enable_key(&self, key: String) -> Result<(), RedliteError> {
        self.inner.fts_enable_key(&key).map_err(Into::into)
    }

    /// Disable FTS indexing globally.
    pub fn fts_disable_global(&self) -> Result<(), RedliteError> {
        self.inner.fts_disable_global().map_err(Into::into)
    }

    /// Disable FTS indexing for a specific database.
    pub fn fts_disable_database(&self, db_num: i64) -> Result<(), RedliteError> {
        self.inner
            .fts_disable_database(db_num as i32)
            .map_err(Into::into)
    }

    /// Disable FTS indexing for keys matching a pattern.
    pub fn fts_disable_pattern(&self, pattern: String) -> Result<(), RedliteError> {
        self.inner
            .fts_disable_pattern(&pattern)
            .map_err(Into::into)
    }

    /// Disable FTS indexing for a specific key.
    pub fn fts_disable_key(&self, key: String) -> Result<(), RedliteError> {
        self.inner.fts_disable_key(&key).map_err(Into::into)
    }

    /// Check if FTS indexing is enabled for a key.
    pub fn is_fts_enabled(&self, key: String) -> Result<bool, RedliteError> {
        self.inner.is_fts_enabled(&key).map_err(Into::into)
    }

    // =========================================================================
    // KeyInfo Command
    // =========================================================================

    /// Get detailed information about a key.
    /// Returns None if the key doesn't exist.
    pub fn keyinfo(&self, key: String) -> Result<Option<KeyInfo>, RedliteError> {
        self.inner
            .keyinfo(&key)
            .map(|opt| opt.map(|info| KeyInfo {
                key_type: match info.key_type {
                    redlite::KeyType::String => KeyType::String,
                    redlite::KeyType::List => KeyType::List,
                    redlite::KeyType::Set => KeyType::Set,
                    redlite::KeyType::Hash => KeyType::Hash,
                    redlite::KeyType::ZSet => KeyType::ZSet,
                    redlite::KeyType::Stream => KeyType::Stream,
                    redlite::KeyType::Json => KeyType::Json,
                },
                ttl: info.ttl,
                created_at: info.created_at,
                updated_at: info.updated_at,
            }))
            .map_err(Into::into)
    }

    // =========================================================================
    // HyperLogLog Commands
    // =========================================================================

    /// Add elements to a HyperLogLog.
    /// Returns true if the HyperLogLog was modified.
    pub fn pfadd(&self, key: String, elements: Vec<Vec<u8>>) -> Result<bool, RedliteError> {
        let element_refs: Vec<&[u8]> = elements.iter().map(|v| v.as_slice()).collect();
        self.inner
            .pfadd(&key, &element_refs)
            .map_err(Into::into)
    }

    /// Get the cardinality estimate of one or more HyperLogLogs.
    /// If multiple keys are provided, returns the cardinality of their union.
    pub fn pfcount(&self, keys: Vec<String>) -> Result<i64, RedliteError> {
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        self.inner
            .pfcount(&key_refs)
            .map_err(Into::into)
    }

    /// Merge multiple HyperLogLogs into a destination key.
    pub fn pfmerge(&self, destination: String, sources: Vec<String>) -> Result<(), RedliteError> {
        let source_refs: Vec<&str> = sources.iter().map(|s| s.as_str()).collect();
        self.inner
            .pfmerge(&destination, &source_refs)
            .map_err(Into::into)
    }

    // =========================================================================
    // Bloom Filter Commands
    // =========================================================================

    /// Create a Bloom filter with specified error rate and capacity.
    pub fn bf_reserve(&self, key: String, error_rate: f64, capacity: i64) -> Result<(), RedliteError> {
        self.inner
            .bf_reserve(&key, error_rate, capacity, None, false)
            .map_err(Into::into)
    }

    /// Add an item to a Bloom filter.
    /// Returns true if the item was newly added, false if it probably existed.
    pub fn bf_add(&self, key: String, item: Vec<u8>) -> Result<bool, RedliteError> {
        self.inner
            .bf_add(&key, &item)
            .map_err(Into::into)
    }

    /// Check if an item exists in a Bloom filter.
    /// Returns true if the item probably exists, false if it definitely doesn't.
    pub fn bf_exists(&self, key: String, item: Vec<u8>) -> Result<bool, RedliteError> {
        self.inner
            .bf_exists(&key, &item)
            .map_err(Into::into)
    }

    /// Add multiple items to a Bloom filter.
    /// Returns array of booleans indicating if each item was newly added.
    pub fn bf_madd(&self, key: String, items: Vec<Vec<u8>>) -> Result<Vec<bool>, RedliteError> {
        let item_refs: Vec<&[u8]> = items.iter().map(|v| v.as_slice()).collect();
        self.inner
            .bf_madd(&key, &item_refs)
            .map_err(Into::into)
    }

    /// Check if multiple items exist in a Bloom filter.
    /// Returns array of booleans indicating if each item probably exists.
    pub fn bf_mexists(&self, key: String, items: Vec<Vec<u8>>) -> Result<Vec<bool>, RedliteError> {
        let item_refs: Vec<&[u8]> = items.iter().map(|v| v.as_slice()).collect();
        self.inner
            .bf_mexists(&key, &item_refs)
            .map_err(Into::into)
    }

    /// Get the cardinality estimate of a Bloom filter.
    pub fn bf_card(&self, key: String) -> Result<i64, RedliteError> {
        self.inner
            .bf_card(&key)
            .map_err(Into::into)
    }

    /// Get metadata about a Bloom filter.
    pub fn bf_info(&self, key: String) -> Result<BloomFilterInfo, RedliteError> {
        let opt_info = self.inner.bf_info(&key).map_err(Into::<RedliteError>::into)?;
        let info = opt_info.unwrap_or(redlite::BloomFilterInfo {
            capacity: 0, size: 0, num_filters: 0, num_hashes: 0,
            items_added: 0, error_rate: 0.0, expansion: 2,
        });
        Ok(BloomFilterInfo {
            capacity: info.capacity,
            size: info.size,
            num_filters: info.num_filters,
            num_hashes: info.num_hashes,
            items_added: info.items_added,
            error_rate: info.error_rate,
            expansion: info.expansion,
        })
    }

    // =========================================================================
    // Time Series Commands
    // =========================================================================

    /// Add a data point to a time series.
    /// Use timestamp=0 for auto-timestamp.
    /// Returns the timestamp of the added data point.
    pub fn ts_add(&self, key: String, timestamp: i64, value: f64) -> Result<i64, RedliteError> {
        self.inner
            .ts_add(&key, timestamp, value)
            .map_err(Into::into)
    }

    /// Get the latest data point from a time series.
    /// Returns None if the series is empty.
    pub fn ts_get(&self, key: String) -> Result<Option<TSDataPoint>, RedliteError> {
        self.inner
            .ts_get(&key)
            .map(|opt| opt.map(|point| TSDataPoint {
                timestamp: point.timestamp,
                value: point.value,
            }))
            .map_err(Into::into)
    }

    /// Query a time range without aggregation.
    /// Use -1 for from_timestamp/to_timestamp to get earliest/latest.
    pub fn ts_range(&self, key: String, from_timestamp: i64, to_timestamp: i64) -> Result<Vec<TSDataPoint>, RedliteError> {
        self.inner
            .ts_range(&key, from_timestamp, to_timestamp)
            .map(|points| points.into_iter().map(|p| TSDataPoint {
                timestamp: p.timestamp,
                value: p.value,
            }).collect())
            .map_err(Into::into)
    }

    /// Query a time range with aggregation.
    /// aggregation: "avg", "sum", "min", "max", "count", "first", "last"
    pub fn ts_range_agg(&self, key: String, from_timestamp: i64, to_timestamp: i64, aggregation: String, bucket_duration: i64) -> Result<Vec<TSDataPoint>, RedliteError> {
        self.inner
            .ts_range_agg(&key, from_timestamp, to_timestamp, &aggregation, bucket_duration)
            .map(|points| points.into_iter().map(|p| TSDataPoint {
                timestamp: p.timestamp,
                value: p.value,
            }).collect())
            .map_err(Into::into)
    }

    /// Get metadata about a time series.
    pub fn ts_info(&self, key: String) -> Result<TSInfo, RedliteError> {
        let info = self.inner.ts_info(&key).map_err(Into::<RedliteError>::into)?;
        Ok(TSInfo {
            total_samples: info.total_samples,
            first_timestamp: info.first_timestamp,
            last_timestamp: info.last_timestamp,
        })
    }
}
