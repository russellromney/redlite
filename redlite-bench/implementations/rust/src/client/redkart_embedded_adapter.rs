use async_trait::async_trait;
use embedkart::Db;
use std::path::PathBuf;
use std::sync::Arc;

use super::{ClientError, ClientResult, RedisLikeClient, StreamEntry};

/// Redkart embedded client - in-process Arc<Db>
/// Direct access to redb-backed storage without network overhead
#[derive(Clone)]
pub struct RedkartEmbeddedClient {
    db: Arc<Db>,
    /// Path to database file (None for in-memory)
    db_path: Option<PathBuf>,
}

impl RedkartEmbeddedClient {
    /// Create an in-memory Redkart database
    pub fn new_memory() -> ClientResult<Self> {
        let db = Db::memory().map_err(|e| ClientError::Connection(e.to_string()))?;
        Ok(RedkartEmbeddedClient {
            db: Arc::new(db),
            db_path: None,
        })
    }

    /// Create a file-backed Redkart database
    pub fn new_file(path: &str) -> ClientResult<Self> {
        let db = Db::open(path).map_err(|e| ClientError::Connection(e.to_string()))?;
        Ok(RedkartEmbeddedClient {
            db: Arc::new(db),
            db_path: Some(PathBuf::from(path)),
        })
    }

    /// Wrap an existing Db instance
    pub fn from_db(db: Arc<Db>) -> Self {
        RedkartEmbeddedClient { db, db_path: None }
    }

    fn handle_error(e: embedkart::Error) -> ClientError {
        let msg = e.to_string();
        if msg.contains("not found") || msg.contains("does not exist") {
            ClientError::KeyNotFound(msg)
        } else if msg.contains("WRONGTYPE") || msg.contains("wrong type") {
            ClientError::TypeError(msg)
        } else if msg.contains("out of range") {
            ClientError::OutOfRange(msg)
        } else {
            ClientError::Operation(msg)
        }
    }
}

#[async_trait]
impl RedisLikeClient for RedkartEmbeddedClient {
    // ========== STRING OPERATIONS ==========

    async fn get(&self, key: &str) -> ClientResult<Option<Vec<u8>>> {
        self.db.get(key).map_err(Self::handle_error)
    }

    async fn set(&self, key: &str, value: &[u8]) -> ClientResult<()> {
        self.db.set(key, value).map_err(Self::handle_error)
    }

    async fn incr(&self, key: &str) -> ClientResult<i64> {
        self.db.incr(key).map_err(Self::handle_error)
    }

    async fn append(&self, key: &str, value: &[u8]) -> ClientResult<usize> {
        self.db
            .append(key, value)
            .map_err(Self::handle_error)
    }

    async fn strlen(&self, key: &str) -> ClientResult<usize> {
        self.db
            .strlen(key)
            .map_err(Self::handle_error)
    }

    async fn mget(&self, keys: &[&str]) -> ClientResult<Vec<Option<Vec<u8>>>> {
        self.db.mget(keys).map_err(Self::handle_error)
    }

    async fn mset(&self, pairs: &[(&str, &[u8])]) -> ClientResult<()> {
        self.db.mset(pairs).map_err(Self::handle_error)
    }

    // ========== LIST OPERATIONS ==========

    async fn lpush(&self, key: &str, values: &[&[u8]]) -> ClientResult<i64> {
        self.db.lpush(key, values).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn rpush(&self, key: &str, values: &[&[u8]]) -> ClientResult<i64> {
        self.db.rpush(key, values).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn lpop(&self, key: &str, count: Option<usize>) -> ClientResult<Vec<Vec<u8>>> {
        self.db.lpop(key, count).map_err(Self::handle_error)
    }

    async fn rpop(&self, key: &str, count: Option<usize>) -> ClientResult<Vec<Vec<u8>>> {
        self.db.rpop(key, count).map_err(Self::handle_error)
    }

    async fn llen(&self, key: &str) -> ClientResult<i64> {
        self.db.llen(key).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn lrange(&self, key: &str, start: i64, stop: i64) -> ClientResult<Vec<Vec<u8>>> {
        self.db.lrange(key, start as isize, stop as isize).map_err(Self::handle_error)
    }

    async fn lindex(&self, key: &str, index: i64) -> ClientResult<Option<Vec<u8>>> {
        self.db.lindex(key, index as isize).map_err(Self::handle_error)
    }

    // ========== HASH OPERATIONS ==========

    async fn hset(&self, key: &str, field: &str, value: &[u8]) -> ClientResult<i64> {
        self.db
            .hset(key, &[(field, value)])
            .map(|v| v as i64)
            .map_err(Self::handle_error)
    }

    async fn hget(&self, key: &str, field: &str) -> ClientResult<Option<Vec<u8>>> {
        self.db.hget(key, field).map_err(Self::handle_error)
    }

    async fn hgetall(&self, key: &str) -> ClientResult<Vec<(String, Vec<u8>)>> {
        self.db.hgetall(key).map_err(Self::handle_error)
    }

    async fn hmget(&self, key: &str, fields: &[&str]) -> ClientResult<Vec<Option<Vec<u8>>>> {
        self.db.hmget(key, fields).map_err(Self::handle_error)
    }

    async fn hlen(&self, key: &str) -> ClientResult<i64> {
        self.db.hlen(key).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn hdel(&self, key: &str, fields: &[&str]) -> ClientResult<i64> {
        self.db.hdel(key, fields).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn hincrby(&self, key: &str, field: &str, increment: i64) -> ClientResult<i64> {
        self.db.hincrby(key, field, increment).map_err(Self::handle_error)
    }

    // ========== SET OPERATIONS ==========
    // Note: Redkart doesn't have set operations yet, so return NotImplemented errors

    async fn sadd(&self, _key: &str, _members: &[&[u8]]) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("SADD not yet implemented in redkart".to_string()))
    }

    async fn srem(&self, _key: &str, _members: &[&[u8]]) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("SREM not yet implemented in redkart".to_string()))
    }

    async fn smembers(&self, _key: &str) -> ClientResult<Vec<Vec<u8>>> {
        Err(ClientError::NotImplemented("SMEMBERS not yet implemented in redkart".to_string()))
    }

    async fn sismember(&self, _key: &str, _member: &[u8]) -> ClientResult<bool> {
        Err(ClientError::NotImplemented("SISMEMBER not yet implemented in redkart".to_string()))
    }

    async fn scard(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("SCARD not yet implemented in redkart".to_string()))
    }

    async fn spop(&self, _key: &str, _count: Option<usize>) -> ClientResult<Vec<Vec<u8>>> {
        Err(ClientError::NotImplemented("SPOP not yet implemented in redkart".to_string()))
    }

    async fn srandmember(&self, _key: &str, _count: Option<usize>) -> ClientResult<Vec<Vec<u8>>> {
        Err(ClientError::NotImplemented("SRANDMEMBER not yet implemented in redkart".to_string()))
    }

    // ========== SORTED SET OPERATIONS ==========
    // Note: Redkart doesn't have sorted set operations yet

    async fn zadd(&self, _key: &str, _members: &[(f64, &[u8])]) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("ZADD not yet implemented in redkart".to_string()))
    }

    async fn zrem(&self, _key: &str, _members: &[&[u8]]) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("ZREM not yet implemented in redkart".to_string()))
    }

    async fn zrange(&self, _key: &str, _start: i64, _stop: i64) -> ClientResult<Vec<Vec<u8>>> {
        Err(ClientError::NotImplemented("ZRANGE not yet implemented in redkart".to_string()))
    }

    async fn zrangebyscore(&self, _key: &str, _min: f64, _max: f64) -> ClientResult<Vec<Vec<u8>>> {
        Err(ClientError::NotImplemented("ZRANGEBYSCORE not yet implemented in redkart".to_string()))
    }

    async fn zscore(&self, _key: &str, _member: &[u8]) -> ClientResult<Option<f64>> {
        Err(ClientError::NotImplemented("ZSCORE not yet implemented in redkart".to_string()))
    }

    async fn zrank(&self, _key: &str, _member: &[u8]) -> ClientResult<Option<i64>> {
        Err(ClientError::NotImplemented("ZRANK not yet implemented in redkart".to_string()))
    }

    async fn zcard(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("ZCARD not yet implemented in redkart".to_string()))
    }

    async fn zcount(&self, _key: &str, _min: f64, _max: f64) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("ZCOUNT not yet implemented in redkart".to_string()))
    }

    // ========== STREAM OPERATIONS ==========
    // Note: Redkart doesn't have stream operations yet

    async fn xadd(&self, _key: &str, _id: &str, _fields: &[(&str, &[u8])]) -> ClientResult<String> {
        Err(ClientError::NotImplemented("XADD not yet implemented in redkart".to_string()))
    }

    async fn xlen(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("XLEN not yet implemented in redkart".to_string()))
    }

    async fn xrange(&self, _key: &str, _start: &str, _end: &str) -> ClientResult<Vec<StreamEntry>> {
        Err(ClientError::NotImplemented("XRANGE not yet implemented in redkart".to_string()))
    }

    async fn xrevrange(&self, _key: &str, _end: &str, _start: &str) -> ClientResult<Vec<StreamEntry>> {
        Err(ClientError::NotImplemented("XREVRANGE not yet implemented in redkart".to_string()))
    }

    async fn xread(&self, _keys: &[&str], _ids: &[&str]) -> ClientResult<Vec<StreamEntry>> {
        Err(ClientError::NotImplemented("XREAD not yet implemented in redkart".to_string()))
    }

    async fn xdel(&self, _key: &str, _ids: &[&str]) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("XDEL not yet implemented in redkart".to_string()))
    }

    async fn xtrim(&self, _key: &str, _maxlen: i64) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("XTRIM not yet implemented in redkart".to_string()))
    }

    // ========== KEY OPERATIONS ==========

    async fn del(&self, keys: &[&str]) -> ClientResult<i64> {
        self.db.del(keys).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn exists(&self, keys: &[&str]) -> ClientResult<i64> {
        self.db.exists(keys).map(|v| v as i64).map_err(Self::handle_error)
    }

    async fn key_type(&self, key: &str) -> ClientResult<String> {
        self.db
            .key_type(key)
            .map(|opt| opt.unwrap_or("none").to_string())
            .map_err(Self::handle_error)
    }

    async fn expire(&self, key: &str, seconds: usize) -> ClientResult<bool> {
        self.db.expire(key, seconds as u64).map_err(Self::handle_error)
    }

    async fn ttl(&self, key: &str) -> ClientResult<i64> {
        self.db.ttl(key).map_err(Self::handle_error)
    }

    // ========== UTILITY OPERATIONS ==========

    async fn flushdb(&self) -> ClientResult<()> {
        // Redkart doesn't have a native flushdb, but we can implement it using keys + del
        let all_keys = self.db.keys("*").map_err(Self::handle_error)?;
        if !all_keys.is_empty() {
            let key_refs: Vec<&str> = all_keys.iter().map(|s| s.as_str()).collect();
            self.db.del(&key_refs).map_err(Self::handle_error)?;
        }
        Ok(())
    }

    async fn ping(&self) -> ClientResult<()> {
        // Redkart doesn't have explicit ping, but we can test with a simple operation
        // Just try to check if a non-existent key exists
        let _ = self.db.exists(&["__ping__"]).map_err(Self::handle_error)?;
        Ok(())
    }

    // ========== REDLITE-SPECIFIC OPERATIONS ==========
    // These are not applicable to Redkart, return NotImplemented

    async fn history_enable(&self, _key: &str) -> ClientResult<()> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_get(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_getat(&self, _key: &str, _timestamp: i64) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_stats(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_disable(&self, _key: &str) -> ClientResult<()> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_clear(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_prune(&self, _timestamp: i64) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn history_list(&self) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("History tracking is Redlite-specific".to_string()))
    }

    async fn keyinfo(&self, _key: &str) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("KEYINFO is Redlite-specific".to_string()))
    }

    async fn autovacuum(&self) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("AUTOVACUUM is Redlite-specific".to_string()))
    }

    async fn vacuum(&self) -> ClientResult<i64> {
        Err(ClientError::NotImplemented("VACUUM is Redlite-specific".to_string()))
    }

    // ========== SIZE/MEMORY MEASUREMENT ==========

    async fn get_db_size_bytes(&self) -> ClientResult<Option<u64>> {
        if let Some(path) = &self.db_path {
            std::fs::metadata(path)
                .map(|m| Some(m.len()))
                .map_err(|e| ClientError::Operation(e.to_string()))
        } else {
            // In-memory database - size not measurable
            Ok(None)
        }
    }

    async fn get_history_count(&self) -> ClientResult<Option<(i64, i64)>> {
        // Redkart doesn't have history tracking
        Ok(None)
    }
}
