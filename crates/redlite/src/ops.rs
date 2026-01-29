//! Redis-types trait implementations for redlite.
//!
//! This module provides implementations of the shared `redis-types` operation traits,
//! enabling redlite to be used interchangeably with other backends like redkart.

use crate::db::Db;
use crate::error::KvError;
use crate::types::{KeyType, ListDirection, ZMember};

use redis_types::{
    CoreOps, Error as TypesError, HashOps, ListOps, Result as TypesResult, SearchOps, SetOps,
    SortedSetOps, StringOps, VectorOps,
};

use std::collections::HashMap;
use std::time::Duration;

// ============================================================================
// Error Conversion
// ============================================================================

/// Convert redlite's KvError to redis-types Error.
fn convert_error(e: KvError) -> TypesError {
    match e {
        KvError::NotFound => TypesError::KeyNotFound,
        KvError::WrongType => TypesError::WrongType,
        KvError::NotInteger => TypesError::InvalidArgument("value is not an integer".into()),
        KvError::NotFloat => TypesError::InvalidArgument("value is not a float".into()),
        KvError::SyntaxError => TypesError::InvalidArgument("syntax error".into()),
        KvError::OutOfRange => TypesError::InvalidArgument("index out of range".into()),
        KvError::NoSuchKey => TypesError::KeyNotFound,
        KvError::InvalidExpireTime => {
            TypesError::InvalidArgument("invalid expire time".into())
        }
        KvError::InvalidCursor => TypesError::InvalidArgument("invalid cursor".into()),
        KvError::InvalidData => TypesError::Encoding("invalid data".into()),
        KvError::InvalidArgument(msg) => TypesError::InvalidArgument(msg),
        KvError::BusyGroup => TypesError::Other("BUSYGROUP Consumer Group name already exists".into()),
        KvError::NoGroup => TypesError::Other("NOGROUP No such consumer group".into()),
        KvError::NoScript(sha) => TypesError::Other(format!("NOSCRIPT No matching script: {}", sha)),
        KvError::Lua(msg) => TypesError::Other(format!("ERR Lua error: {}", msg)),
        KvError::Timeout(msg) => TypesError::Other(format!("timeout: {}", msg)),
        KvError::Protocol(msg) => TypesError::Other(format!("protocol error: {}", msg)),
        KvError::Sqlite(e) => TypesError::Database(e.to_string()),
        KvError::Io(e) => TypesError::Io(e),
        KvError::Other(msg) => TypesError::Other(msg),
    }
}

/// Helper to convert redlite Result to redis-types Result.
fn convert_result<T>(r: crate::Result<T>) -> TypesResult<T> {
    r.map_err(convert_error)
}

/// Convert KeyType enum to String.
fn key_type_to_string(kt: KeyType) -> String {
    match kt {
        KeyType::String => "string".to_string(),
        KeyType::Hash => "hash".to_string(),
        KeyType::List => "list".to_string(),
        KeyType::Set => "set".to_string(),
        KeyType::ZSet => "zset".to_string(),
        KeyType::Stream => "stream".to_string(),
        KeyType::Json => "json".to_string(),
        KeyType::Hll => "hyperloglog".to_string(),
        KeyType::BloomFilter => "bloom".to_string(),
        KeyType::TimeSeries => "timeseries".to_string(),
    }
}

// ============================================================================
// CoreOps Implementation
// ============================================================================

impl CoreOps for Db {
    fn select(&mut self, db: usize) -> TypesResult<()> {
        convert_result(Db::select(self, db as i32))
    }

    fn del(&self, keys: &[&str]) -> TypesResult<usize> {
        convert_result(Db::del(self, keys).map(|c| c as usize))
    }

    fn exists(&self, keys: &[&str]) -> TypesResult<usize> {
        convert_result(Db::exists(self, keys).map(|c| c as usize))
    }

    fn expire(&self, key: &str, seconds: i64) -> TypesResult<bool> {
        convert_result(Db::expire(self, key, seconds))
    }

    fn pexpire(&self, key: &str, milliseconds: i64) -> TypesResult<bool> {
        convert_result(Db::pexpire(self, key, milliseconds))
    }

    fn expireat(&self, key: &str, timestamp: i64) -> TypesResult<bool> {
        convert_result(Db::expireat(self, key, timestamp))
    }

    fn pexpireat(&self, key: &str, timestamp_ms: i64) -> TypesResult<bool> {
        convert_result(Db::pexpireat(self, key, timestamp_ms))
    }

    fn ttl(&self, key: &str) -> TypesResult<i64> {
        convert_result(Db::ttl(self, key))
    }

    fn pttl(&self, key: &str) -> TypesResult<i64> {
        convert_result(Db::pttl(self, key))
    }

    fn persist(&self, key: &str) -> TypesResult<bool> {
        convert_result(Db::persist(self, key))
    }

    fn key_type(&self, key: &str) -> TypesResult<Option<String>> {
        convert_result(Db::key_type(self, key).map(|opt| opt.map(key_type_to_string)))
    }

    fn rename(&self, key: &str, new_key: &str) -> TypesResult<()> {
        convert_result(Db::rename(self, key, new_key))
    }

    fn renamenx(&self, key: &str, new_key: &str) -> TypesResult<bool> {
        convert_result(Db::renamenx(self, key, new_key))
    }

    fn keys(&self, pattern: &str) -> TypesResult<Vec<String>> {
        convert_result(Db::keys(self, pattern))
    }

    fn randomkey(&self) -> TypesResult<Option<String>> {
        // randomkey not implemented in redlite - get first key from keys("*")
        let all_keys = Db::keys(self, "*").map_err(convert_error)?;
        Ok(all_keys.into_iter().next())
    }

    fn flushdb(&self) -> TypesResult<()> {
        convert_result(Db::flushdb(self))
    }

    fn flushall(&self) -> TypesResult<()> {
        // flushall: iterate all databases and flush each
        // For now, just flush current db since we don't have flushall
        convert_result(Db::flushdb(self))
    }

    fn dbsize(&self) -> TypesResult<usize> {
        convert_result(Db::dbsize(self).map(|c| c as usize))
    }
}

// ============================================================================
// StringOps Implementation
// ============================================================================

impl StringOps for Db {
    fn get(&self, key: &str) -> TypesResult<Option<Vec<u8>>> {
        convert_result(Db::get(self, key))
    }

    fn set(&self, key: &str, value: &[u8], ttl_ms: Option<i64>) -> TypesResult<()> {
        let ttl = ttl_ms.map(|ms| Duration::from_millis(ms as u64));
        convert_result(Db::set(self, key, value, ttl))
    }

    fn setnx(&self, key: &str, value: &[u8]) -> TypesResult<bool> {
        // setnx: set only if key does not exist
        let exists = Db::exists(self, &[key]).map(|c| c > 0).unwrap_or(false);
        if exists {
            Ok(false)
        } else {
            convert_result(Db::set(self, key, value, None).map(|_| true))
        }
    }

    fn setxx(&self, key: &str, value: &[u8]) -> TypesResult<bool> {
        // setxx: set only if key exists
        let exists = Db::exists(self, &[key]).map(|c| c > 0).unwrap_or(false);
        if exists {
            convert_result(Db::set(self, key, value, None).map(|_| true))
        } else {
            Ok(false)
        }
    }

    fn setex(&self, key: &str, seconds: i64, value: &[u8]) -> TypesResult<()> {
        convert_result(Db::setex(self, key, seconds, value))
    }

    fn psetex(&self, key: &str, milliseconds: i64, value: &[u8]) -> TypesResult<()> {
        convert_result(Db::psetex(self, key, milliseconds, value))
    }

    fn mget(&self, keys: &[&str]) -> TypesResult<Vec<Option<Vec<u8>>>> {
        // mget returns Vec<Option<Vec<u8>>> directly in redlite
        Ok(Db::mget(self, keys))
    }

    fn mset(&self, pairs: &[(&str, &[u8])]) -> TypesResult<()> {
        convert_result(Db::mset(self, pairs))
    }

    fn msetnx(&self, pairs: &[(&str, &[u8])]) -> TypesResult<bool> {
        // msetnx: set all only if none exist
        let keys: Vec<&str> = pairs.iter().map(|(k, _)| *k).collect();
        let existing = Db::exists(self, &keys).map_err(convert_error)?;
        if existing > 0 {
            Ok(false)
        } else {
            convert_result(Db::mset(self, pairs).map(|_| true))
        }
    }

    fn incr(&self, key: &str) -> TypesResult<i64> {
        convert_result(Db::incr(self, key))
    }

    fn incrby(&self, key: &str, delta: i64) -> TypesResult<i64> {
        convert_result(Db::incrby(self, key, delta))
    }

    fn incrbyfloat(&self, key: &str, delta: f64) -> TypesResult<f64> {
        // incrbyfloat returns String in redlite, parse to f64
        convert_result(
            Db::incrbyfloat(self, key, delta).and_then(|s| {
                s.parse::<f64>()
                    .map_err(|_| KvError::NotFloat)
            }),
        )
    }

    fn decr(&self, key: &str) -> TypesResult<i64> {
        convert_result(Db::decr(self, key))
    }

    fn decrby(&self, key: &str, delta: i64) -> TypesResult<i64> {
        convert_result(Db::decrby(self, key, delta))
    }

    fn append(&self, key: &str, value: &[u8]) -> TypesResult<usize> {
        convert_result(Db::append(self, key, value).map(|c| c as usize))
    }

    fn strlen(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::strlen(self, key).map(|c| c as usize))
    }

    fn getrange(&self, key: &str, start: i64, end: i64) -> TypesResult<Vec<u8>> {
        convert_result(Db::getrange(self, key, start, end))
    }

    fn setrange(&self, key: &str, offset: usize, value: &[u8]) -> TypesResult<usize> {
        convert_result(Db::setrange(self, key, offset as i64, value).map(|c| c as usize))
    }

    fn getset(&self, key: &str, value: &[u8]) -> TypesResult<Option<Vec<u8>>> {
        // getset: get old value, then set new value
        let old = Db::get(self, key).map_err(convert_error)?;
        Db::set(self, key, value, None).map_err(convert_error)?;
        Ok(old)
    }

    fn getdel(&self, key: &str) -> TypesResult<Option<Vec<u8>>> {
        convert_result(Db::getdel(self, key))
    }
}

// ============================================================================
// HashOps Implementation
// ============================================================================

impl HashOps for Db {
    fn hget(&self, key: &str, field: &str) -> TypesResult<Option<Vec<u8>>> {
        convert_result(Db::hget(self, key, field))
    }

    fn hset(&self, key: &str, fields: &[(&str, &[u8])]) -> TypesResult<usize> {
        convert_result(Db::hset(self, key, fields).map(|c| c as usize))
    }

    fn hsetnx(&self, key: &str, field: &str, value: &[u8]) -> TypesResult<bool> {
        convert_result(Db::hsetnx(self, key, field, value))
    }

    fn hmget(&self, key: &str, fields: &[&str]) -> TypesResult<Vec<Option<Vec<u8>>>> {
        convert_result(Db::hmget(self, key, fields))
    }

    fn hdel(&self, key: &str, fields: &[&str]) -> TypesResult<usize> {
        convert_result(Db::hdel(self, key, fields).map(|c| c as usize))
    }

    fn hexists(&self, key: &str, field: &str) -> TypesResult<bool> {
        convert_result(Db::hexists(self, key, field))
    }

    fn hgetall(&self, key: &str) -> TypesResult<Vec<(String, Vec<u8>)>> {
        convert_result(Db::hgetall(self, key))
    }

    fn hkeys(&self, key: &str) -> TypesResult<Vec<String>> {
        convert_result(Db::hkeys(self, key))
    }

    fn hvals(&self, key: &str) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::hvals(self, key))
    }

    fn hlen(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::hlen(self, key).map(|c| c as usize))
    }

    fn hincrby(&self, key: &str, field: &str, delta: i64) -> TypesResult<i64> {
        convert_result(Db::hincrby(self, key, field, delta))
    }

    fn hincrbyfloat(&self, key: &str, field: &str, delta: f64) -> TypesResult<f64> {
        // hincrbyfloat returns String in redlite, parse to f64
        convert_result(
            Db::hincrbyfloat(self, key, field, delta).and_then(|s| {
                s.parse::<f64>()
                    .map_err(|_| KvError::NotFloat)
            }),
        )
    }

    fn hstrlen(&self, key: &str, field: &str) -> TypesResult<usize> {
        // hstrlen: get field value and return its length
        match Db::hget(self, key, field) {
            Ok(Some(v)) => Ok(v.len()),
            Ok(None) => Ok(0),
            Err(e) => Err(convert_error(e)),
        }
    }

    fn hscan(
        &self,
        key: &str,
        cursor: u64,
        pattern: Option<&str>,
        count: Option<usize>,
    ) -> TypesResult<(u64, Vec<(String, Vec<u8>)>)> {
        // hscan in redlite takes &str cursor, returns (String, Vec<...>)
        let cursor_str = if cursor == 0 {
            "0".to_string()
        } else {
            cursor.to_string()
        };
        convert_result(
            Db::hscan(self, key, &cursor_str, pattern, count.unwrap_or(10)).map(|(next, items)| {
                // Parse cursor back to u64
                let next_cursor = next.parse::<u64>().unwrap_or(0);
                (next_cursor, items)
            }),
        )
    }
}

// ============================================================================
// ListOps Implementation
// ============================================================================

impl ListOps for Db {
    fn lpush(&self, key: &str, values: &[&[u8]]) -> TypesResult<usize> {
        convert_result(Db::lpush(self, key, values).map(|c| c as usize))
    }

    fn lpushx(&self, key: &str, value: &[u8]) -> TypesResult<usize> {
        convert_result(Db::lpushx(self, key, &[value]).map(|c| c as usize))
    }

    fn rpush(&self, key: &str, values: &[&[u8]]) -> TypesResult<usize> {
        convert_result(Db::rpush(self, key, values).map(|c| c as usize))
    }

    fn rpushx(&self, key: &str, value: &[u8]) -> TypesResult<usize> {
        convert_result(Db::rpushx(self, key, &[value]).map(|c| c as usize))
    }

    fn lpop(&self, key: &str, count: Option<usize>) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::lpop(self, key, count))
    }

    fn rpop(&self, key: &str, count: Option<usize>) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::rpop(self, key, count))
    }

    fn lindex(&self, key: &str, index: i64) -> TypesResult<Option<Vec<u8>>> {
        convert_result(Db::lindex(self, key, index))
    }

    fn lset(&self, key: &str, index: i64, value: &[u8]) -> TypesResult<()> {
        convert_result(Db::lset(self, key, index, value))
    }

    fn lrange(&self, key: &str, start: i64, stop: i64) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::lrange(self, key, start, stop))
    }

    fn llen(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::llen(self, key).map(|c| c as usize))
    }

    fn ltrim(&self, key: &str, start: i64, stop: i64) -> TypesResult<()> {
        convert_result(Db::ltrim(self, key, start, stop))
    }

    fn lrem(&self, key: &str, count: i64, value: &[u8]) -> TypesResult<usize> {
        convert_result(Db::lrem(self, key, count, value).map(|c| c as usize))
    }

    fn linsert(
        &self,
        key: &str,
        before: bool,
        pivot: &[u8],
        value: &[u8],
    ) -> TypesResult<i64> {
        convert_result(Db::linsert(self, key, before, pivot, value))
    }

    fn lmove(
        &self,
        source: &str,
        destination: &str,
        wherefrom: &str,
        whereto: &str,
    ) -> TypesResult<Option<Vec<u8>>> {
        // Convert string directions to ListDirection enum
        let from = if wherefrom.eq_ignore_ascii_case("LEFT") {
            ListDirection::Left
        } else {
            ListDirection::Right
        };
        let to = if whereto.eq_ignore_ascii_case("LEFT") {
            ListDirection::Left
        } else {
            ListDirection::Right
        };
        convert_result(Db::lmove(self, source, destination, from, to))
    }

    fn lmpop(
        &self,
        keys: &[&str],
        left: bool,
        count: Option<usize>,
    ) -> TypesResult<Option<(String, Vec<Vec<u8>>)>> {
        // Try each key until we find one with elements
        let direction = if left {
            ListDirection::Left
        } else {
            ListDirection::Right
        };

        for key in keys {
            let len = Db::llen(self, key).unwrap_or(0);
            if len > 0 {
                let cnt = count.unwrap_or(1);
                let result = if direction == ListDirection::Left {
                    Db::lpop(self, key, Some(cnt))
                } else {
                    Db::rpop(self, key, Some(cnt))
                };
                match result {
                    Ok(values) if !values.is_empty() => {
                        return Ok(Some((key.to_string(), values)));
                    }
                    _ => continue,
                }
            }
        }
        Ok(None)
    }

    fn lpos(
        &self,
        key: &str,
        element: &[u8],
        rank: Option<i64>,
        count: Option<usize>,
        maxlen: Option<usize>,
    ) -> TypesResult<Vec<i64>> {
        convert_result(Db::lpos(self, key, element, rank, count, maxlen))
    }
}

// ============================================================================
// SetOps Implementation
// ============================================================================

impl SetOps for Db {
    fn sadd(&self, key: &str, members: &[&[u8]]) -> TypesResult<usize> {
        convert_result(Db::sadd(self, key, members).map(|c| c as usize))
    }

    fn srem(&self, key: &str, members: &[&[u8]]) -> TypesResult<usize> {
        convert_result(Db::srem(self, key, members).map(|c| c as usize))
    }

    fn sismember(&self, key: &str, member: &[u8]) -> TypesResult<bool> {
        convert_result(Db::sismember(self, key, member))
    }

    fn smismember(&self, key: &str, members: &[&[u8]]) -> TypesResult<Vec<bool>> {
        // smismember: check each member individually
        let mut results = Vec::with_capacity(members.len());
        for member in members {
            let exists = Db::sismember(self, key, member).unwrap_or(false);
            results.push(exists);
        }
        Ok(results)
    }

    fn smembers(&self, key: &str) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::smembers(self, key))
    }

    fn scard(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::scard(self, key).map(|c| c as usize))
    }

    fn spop(&self, key: &str, count: Option<usize>) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::spop(self, key, count))
    }

    fn srandmember(&self, key: &str, count: Option<i64>) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::srandmember(self, key, count))
    }

    fn smove(&self, source: &str, destination: &str, member: &[u8]) -> TypesResult<bool> {
        convert_result(Db::smove(self, source, destination, member).map(|c| c > 0))
    }

    fn sinter(&self, keys: &[&str]) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::sinter(self, keys))
    }

    fn sinterstore(&self, destination: &str, keys: &[&str]) -> TypesResult<usize> {
        convert_result(Db::sinterstore(self, destination, keys).map(|c| c as usize))
    }

    fn sintercard(&self, keys: &[&str], limit: Option<usize>) -> TypesResult<usize> {
        // sintercard: compute intersection and count (with optional limit)
        let intersection = Db::sinter(self, keys).map_err(convert_error)?;
        let count = intersection.len();
        Ok(limit.map(|l| count.min(l)).unwrap_or(count))
    }

    fn sunion(&self, keys: &[&str]) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::sunion(self, keys))
    }

    fn sunionstore(&self, destination: &str, keys: &[&str]) -> TypesResult<usize> {
        convert_result(Db::sunionstore(self, destination, keys).map(|c| c as usize))
    }

    fn sdiff(&self, keys: &[&str]) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::sdiff(self, keys))
    }

    fn sdiffstore(&self, destination: &str, keys: &[&str]) -> TypesResult<usize> {
        convert_result(Db::sdiffstore(self, destination, keys).map(|c| c as usize))
    }

    fn sscan(
        &self,
        key: &str,
        cursor: u64,
        pattern: Option<&str>,
        count: Option<usize>,
    ) -> TypesResult<(u64, Vec<Vec<u8>>)> {
        // sscan in redlite takes &str cursor, returns (String, Vec<...>)
        let cursor_str = if cursor == 0 {
            "0".to_string()
        } else {
            cursor.to_string()
        };
        convert_result(
            Db::sscan(self, key, &cursor_str, pattern, count.unwrap_or(10)).map(|(next, items)| {
                let next_cursor = next.parse::<u64>().unwrap_or(0);
                (next_cursor, items)
            }),
        )
    }
}

// ============================================================================
// SortedSetOps Implementation
// ============================================================================

impl SortedSetOps for Db {
    fn zadd(
        &self,
        key: &str,
        members: &[(&[u8], f64)],
        nx: bool,
        xx: bool,
        _gt: bool,
        _lt: bool,
        _ch: bool,
    ) -> TypesResult<usize> {
        // Convert to ZMember format
        let zmembers: Vec<ZMember> = members
            .iter()
            .map(|(member, score)| ZMember::new(*score, member.to_vec()))
            .collect();

        // Handle NX/XX options by filtering
        if nx || xx {
            let mut filtered: Vec<ZMember> = Vec::new();
            for zm in zmembers {
                let exists = Db::zscore(self, key, &zm.member).ok().flatten().is_some();
                if nx && !exists {
                    filtered.push(zm);
                } else if xx && exists {
                    filtered.push(zm);
                }
            }
            convert_result(Db::zadd(self, key, &filtered).map(|c| c as usize))
        } else {
            convert_result(Db::zadd(self, key, &zmembers).map(|c| c as usize))
        }
    }

    fn zscore(&self, key: &str, member: &[u8]) -> TypesResult<Option<f64>> {
        convert_result(Db::zscore(self, key, member))
    }

    fn zmscore(&self, key: &str, members: &[&[u8]]) -> TypesResult<Vec<Option<f64>>> {
        // zmscore: get score for each member
        let mut results = Vec::with_capacity(members.len());
        for member in members {
            let score = Db::zscore(self, key, member).ok().flatten();
            results.push(score);
        }
        Ok(results)
    }

    fn zincrby(&self, key: &str, delta: f64, member: &[u8]) -> TypesResult<f64> {
        convert_result(Db::zincrby(self, key, delta, member))
    }

    fn zcard(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::zcard(self, key).map(|c| c as usize))
    }

    fn zcount(&self, key: &str, min: f64, max: f64) -> TypesResult<usize> {
        convert_result(Db::zcount(self, key, min, max).map(|c| c as usize))
    }

    fn zlexcount(&self, key: &str, min: &str, max: &str) -> TypesResult<usize> {
        convert_result(Db::zlexcount(self, key, min, max).map(|c| c as usize))
    }

    fn zrank(&self, key: &str, member: &[u8]) -> TypesResult<Option<usize>> {
        convert_result(Db::zrank(self, key, member).map(|opt| opt.map(|r| r as usize)))
    }

    fn zrevrank(&self, key: &str, member: &[u8]) -> TypesResult<Option<usize>> {
        convert_result(Db::zrevrank(self, key, member).map(|opt| opt.map(|r| r as usize)))
    }

    fn zrange(
        &self,
        key: &str,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> TypesResult<Vec<(Vec<u8>, Option<f64>)>> {
        convert_result(Db::zrange(self, key, start, stop, with_scores).map(|members| {
            members
                .into_iter()
                .map(|zm| {
                    let score = if with_scores { Some(zm.score) } else { None };
                    (zm.member, score)
                })
                .collect()
        }))
    }

    fn zrevrange(
        &self,
        key: &str,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> TypesResult<Vec<(Vec<u8>, Option<f64>)>> {
        convert_result(Db::zrevrange(self, key, start, stop, with_scores).map(|members| {
            members
                .into_iter()
                .map(|zm| {
                    let score = if with_scores { Some(zm.score) } else { None };
                    (zm.member, score)
                })
                .collect()
        }))
    }

    fn zrangebyscore(
        &self,
        key: &str,
        min: f64,
        max: f64,
        with_scores: bool,
        offset: Option<usize>,
        count: Option<usize>,
    ) -> TypesResult<Vec<(Vec<u8>, Option<f64>)>> {
        convert_result(
            Db::zrangebyscore(
                self,
                key,
                min,
                max,
                offset.map(|o| o as i64),
                count.map(|c| c as i64),
            )
            .map(|members| {
                members
                    .into_iter()
                    .map(|zm| {
                        let score = if with_scores { Some(zm.score) } else { None };
                        (zm.member, score)
                    })
                    .collect()
            }),
        )
    }

    fn zrevrangebyscore(
        &self,
        key: &str,
        max: f64,
        min: f64,
        with_scores: bool,
        offset: Option<usize>,
        count: Option<usize>,
    ) -> TypesResult<Vec<(Vec<u8>, Option<f64>)>> {
        convert_result(
            Db::zrevrangebyscore(
                self,
                key,
                max,
                min,
                offset.map(|o| o as i64),
                count.map(|c| c as i64),
            )
            .map(|members| {
                members
                    .into_iter()
                    .map(|zm| {
                        let score = if with_scores { Some(zm.score) } else { None };
                        (zm.member, score)
                    })
                    .collect()
            }),
        )
    }

    fn zrangebylex(
        &self,
        key: &str,
        min: &str,
        max: &str,
        offset: Option<usize>,
        count: Option<usize>,
    ) -> TypesResult<Vec<Vec<u8>>> {
        convert_result(Db::zrangebylex(
            self,
            key,
            min,
            max,
            offset.map(|o| o as i64),
            count.map(|c| c as i64),
        ))
    }

    fn zrem(&self, key: &str, members: &[&[u8]]) -> TypesResult<usize> {
        convert_result(Db::zrem(self, key, members).map(|c| c as usize))
    }

    fn zremrangebyrank(&self, key: &str, start: i64, stop: i64) -> TypesResult<usize> {
        convert_result(Db::zremrangebyrank(self, key, start, stop).map(|c| c as usize))
    }

    fn zremrangebyscore(&self, key: &str, min: f64, max: f64) -> TypesResult<usize> {
        convert_result(Db::zremrangebyscore(self, key, min, max).map(|c| c as usize))
    }

    fn zremrangebylex(&self, key: &str, min: &str, max: &str) -> TypesResult<usize> {
        convert_result(Db::zremrangebylex(self, key, min, max).map(|c| c as usize))
    }

    fn zpopmin(&self, key: &str, count: Option<usize>) -> TypesResult<Vec<(Vec<u8>, f64)>> {
        convert_result(Db::zpopmin(self, key, count))
    }

    fn zpopmax(&self, key: &str, count: Option<usize>) -> TypesResult<Vec<(Vec<u8>, f64)>> {
        convert_result(Db::zpopmax(self, key, count))
    }

    fn zunionstore(
        &self,
        destination: &str,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> TypesResult<usize> {
        convert_result(
            Db::zunionstore(self, destination, keys, weights, aggregate).map(|c| c as usize),
        )
    }

    fn zinterstore(
        &self,
        destination: &str,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> TypesResult<usize> {
        convert_result(
            Db::zinterstore(self, destination, keys, weights, aggregate).map(|c| c as usize),
        )
    }

    fn zscan(
        &self,
        key: &str,
        cursor: u64,
        pattern: Option<&str>,
        count: Option<usize>,
    ) -> TypesResult<(u64, Vec<(Vec<u8>, f64)>)> {
        let cursor_str = if cursor == 0 {
            "0".to_string()
        } else {
            cursor.to_string()
        };
        convert_result(
            Db::zscan(self, key, &cursor_str, pattern, count.unwrap_or(10)).map(|(next, items)| {
                let next_cursor = next.parse::<u64>().unwrap_or(0);
                (next_cursor, items)
            }),
        )
    }
}

// ============================================================================
// VectorOps Implementation (feature-gated)
// ============================================================================

#[cfg(feature = "vectors")]
impl VectorOps for Db {
    fn vadd(
        &self,
        key: &str,
        vector: &[f32],
        id: Option<&str>,
        metadata: Option<&str>,
    ) -> TypesResult<String> {
        use crate::types::VectorQuantization;
        let element = id.unwrap_or("auto");
        convert_result(
            Db::vadd(self, key, vector, element, metadata, VectorQuantization::default())
                .map(|_| element.to_string()),
        )
    }

    fn vget(&self, key: &str, id: &str) -> TypesResult<Option<Vec<f32>>> {
        convert_result(Db::vget(self, key, id))
    }

    fn vdel(&self, key: &str, ids: &[&str]) -> TypesResult<usize> {
        let mut count = 0;
        for id in ids {
            if Db::vrem(self, key, id).unwrap_or(false) {
                count += 1;
            }
        }
        Ok(count)
    }

    fn vsim(
        &self,
        key: &str,
        query: &[f32],
        k: usize,
        _return_vectors: bool,
    ) -> TypesResult<Vec<redis_types::VectorMatch>> {
        use crate::types::VectorInput;
        let input = VectorInput::Values(query.to_vec());
        convert_result(
            Db::vsim(self, key, input, Some(k as i64), false, None).map(|results| {
                results
                    .into_iter()
                    .map(|r| redis_types::VectorMatch {
                        id: r.element,
                        score: r.score,
                        metadata: None,
                    })
                    .collect()
            }),
        )
    }

    fn vcard(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::vcard(self, key).map(|c| c as usize))
    }

    fn vdim(&self, key: &str) -> TypesResult<Option<usize>> {
        convert_result(Db::vdim(self, key).map(|opt| opt.map(|d| d as usize)))
    }

    fn vinfo(&self, key: &str) -> TypesResult<Option<redis_types::VectorInfo>> {
        convert_result(Db::vinfo(self, key).map(|opt| {
            opt.map(|info| redis_types::VectorInfo {
                id: key.to_string(),
                dim: info.dimensions.unwrap_or(0) as usize,
                metadata: None,
            })
        }))
    }

    fn vsetattr(&self, key: &str, id: &str, metadata: &str) -> TypesResult<bool> {
        convert_result(Db::vsetattr(self, key, id, metadata))
    }

    fn vgetattr(&self, key: &str, id: &str) -> TypesResult<Option<String>> {
        convert_result(Db::vgetattr(self, key, id))
    }

    fn vids(&self, key: &str) -> TypesResult<Vec<String>> {
        convert_result(Db::vids(self, key))
    }

    fn vsimscan(
        &self,
        key: &str,
        query: &[f32],
        k: usize,
        filter: &str,
    ) -> TypesResult<Vec<redis_types::VectorMatch>> {
        use crate::types::VectorInput;
        let input = VectorInput::Values(query.to_vec());
        convert_result(
            Db::vsim(self, key, input, Some(k as i64), false, Some(filter)).map(|results| {
                results
                    .into_iter()
                    .map(|r| redis_types::VectorMatch {
                        id: r.element,
                        score: r.score,
                        metadata: None,
                    })
                    .collect()
            }),
        )
    }

    fn vgetall(&self, key: &str, id: &str) -> TypesResult<Option<(Vec<f32>, Option<String>)>> {
        let vec = convert_result(Db::vget(self, key, id))?;
        match vec {
            Some(v) => {
                let attr = Db::vgetattr(self, key, id).ok().flatten();
                Ok(Some((v, attr)))
            }
            None => Ok(None),
        }
    }

    fn vexists(&self, key: &str, id: &str) -> TypesResult<bool> {
        convert_result(Db::vexists(self, key, id))
    }

    fn vscan(
        &self,
        key: &str,
        _cursor: u64,
        _pattern: Option<&str>,
        _count: Option<usize>,
    ) -> TypesResult<(u64, Vec<String>)> {
        // vscan not directly available, use vids
        let ids = convert_result(Db::vids(self, key))?;
        Ok((0, ids))
    }
}

#[cfg(not(feature = "vectors"))]
impl VectorOps for Db {
    fn vadd(
        &self,
        _key: &str,
        _vector: &[f32],
        _id: Option<&str>,
        _metadata: Option<&str>,
    ) -> TypesResult<String> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vget(&self, _key: &str, _id: &str) -> TypesResult<Option<Vec<f32>>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vdel(&self, _key: &str, _ids: &[&str]) -> TypesResult<usize> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vsim(
        &self,
        _key: &str,
        _query: &[f32],
        _k: usize,
        _return_vectors: bool,
    ) -> TypesResult<Vec<redis_types::VectorMatch>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vcard(&self, _key: &str) -> TypesResult<usize> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vdim(&self, _key: &str) -> TypesResult<Option<usize>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vinfo(&self, _key: &str) -> TypesResult<Option<redis_types::VectorInfo>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vsetattr(&self, _key: &str, _id: &str, _metadata: &str) -> TypesResult<bool> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vgetattr(&self, _key: &str, _id: &str) -> TypesResult<Option<String>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vids(&self, _key: &str) -> TypesResult<Vec<String>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vsimscan(
        &self,
        _key: &str,
        _query: &[f32],
        _k: usize,
        _filter: &str,
    ) -> TypesResult<Vec<redis_types::VectorMatch>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vgetall(&self, _key: &str, _id: &str) -> TypesResult<Option<(Vec<f32>, Option<String>)>> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vexists(&self, _key: &str, _id: &str) -> TypesResult<bool> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }

    fn vscan(
        &self,
        _key: &str,
        _cursor: u64,
        _pattern: Option<&str>,
        _count: Option<usize>,
    ) -> TypesResult<(u64, Vec<String>)> {
        Err(TypesError::Other("vectors feature not enabled".into()))
    }
}

// ============================================================================
// SearchOps Implementation - Wired to redlite FT.* methods
// ============================================================================

/// Helper: Convert redis_types FtFieldDef to redlite FtField
fn convert_field_def(def: &redis_types::FtFieldDef) -> crate::types::FtField {
    use crate::types::{FtField, FtFieldType, FtVectorOptions, FtVectorAlgorithm, FtDistanceMetric};

    let field_type = match def.field_type {
        redis_types::FtFieldType::Text => FtFieldType::Text,
        redis_types::FtFieldType::Numeric => FtFieldType::Numeric,
        redis_types::FtFieldType::Tag => FtFieldType::Tag,
        redis_types::FtFieldType::Geo => FtFieldType::Geo,
        redis_types::FtFieldType::Vector => FtFieldType::Vector,
    };

    let mut field = FtField::new(&def.name, field_type);
    field.sortable = def.sortable;
    field.noindex = def.noindex;
    if let Some(sep) = def.separator {
        field.separator = sep;
    }

    // Convert vector options if present
    if let Some(ref vo) = def.vector_options {
        field.vector_options = Some(FtVectorOptions {
            algorithm: match vo.algorithm {
                redis_types::FtVectorAlgorithm::Flat => FtVectorAlgorithm::Flat,
                redis_types::FtVectorAlgorithm::Hnsw => FtVectorAlgorithm::Hnsw,
            },
            dim: vo.dim,
            distance_metric: match vo.distance_metric {
                redis_types::FtDistanceMetric::Cosine => FtDistanceMetric::Cosine,
                redis_types::FtDistanceMetric::L2 => FtDistanceMetric::L2,
                redis_types::FtDistanceMetric::Ip => FtDistanceMetric::Ip,
            },
            data_type: vo.data_type.clone(),
            // HNSW-specific options - use defaults (HNSW runs as FLAT in v1)
            m: None,
            ef_construction: None,
            ef_runtime: None,
            initial_cap: None,
        });
    }

    field
}

/// Helper: Convert redis_types FtSearchOptions to redlite FtSearchOptions
fn convert_search_options(opts: &redis_types::FtSearchOptions) -> crate::types::FtSearchOptions {
    crate::types::FtSearchOptions {
        nocontent: opts.nocontent,
        verbatim: opts.verbatim,
        nostopwords: opts.nostopwords,
        withscores: opts.withscores,
        withsortkeys: opts.withsortkeys,
        withpayloads: opts.withpayloads,
        limit_offset: opts.offset as i64,
        limit_num: opts.limit as i64,
        sortby: opts.sortby.clone(),
        language: opts.language.clone(),
        return_fields: opts.return_fields.clone().unwrap_or_default(),
        highlight_fields: opts.highlight.as_ref().and_then(|h| h.fields.clone()).unwrap_or_default(),
        highlight_tags: opts.highlight.as_ref().and_then(|h| {
            h.open_tag.as_ref().and_then(|open| {
                h.close_tag.as_ref().map(|close| (open.clone(), close.clone()))
            })
        }),
        summarize_fields: opts.summarize.as_ref().and_then(|s| s.fields.clone()).unwrap_or_default(),
        summarize_len: opts.summarize.as_ref().and_then(|s| s.len.map(|l| l as usize)),
        summarize_frags: opts.summarize.as_ref().and_then(|s| s.frags.map(|f| f as usize)),
        summarize_separator: opts.summarize.as_ref().and_then(|s| s.separator.clone()),
        inkeys: opts.inkeys.clone().unwrap_or_default(),
        infields: opts.infields.clone().unwrap_or_default(),
        params: opts.params.clone(),
    }
}

impl SearchOps for Db {
    fn ft_create(
        &self,
        index: &str,
        options: &redis_types::FtCreateOptions,
        schema: &[redis_types::FtFieldDef],
    ) -> TypesResult<()> {
        use crate::types::FtOnType;

        let on_type = match options.on.to_uppercase().as_str() {
            "JSON" => FtOnType::Json,
            _ => FtOnType::Hash,
        };

        let prefixes: Vec<&str> = options.prefixes.iter().map(|s| s.as_str()).collect();
        let fields: Vec<crate::types::FtField> = schema.iter().map(convert_field_def).collect();

        convert_result(Db::ft_create(self, index, on_type, &prefixes, &fields))
    }

    fn ft_dropindex(&self, index: &str, delete_docs: bool) -> TypesResult<()> {
        convert_result(Db::ft_dropindex(self, index, delete_docs).map(|_| ()))
    }

    fn ft_search(
        &self,
        index: &str,
        query: &str,
        options: &redis_types::FtSearchOptions,
    ) -> TypesResult<redis_types::FtSearchResult> {
        let redlite_options = convert_search_options(options);

        convert_result(Db::ft_search(self, index, query, &redlite_options).map(|(total, results)| {
            redis_types::FtSearchResult {
                total: total as usize,
                documents: results
                    .into_iter()
                    .map(|r| redis_types::FtSearchDocument {
                        key: r.key,
                        score: Some(r.score),
                        fields: r.fields.into_iter().map(|(k, v)| {
                            (k, String::from_utf8_lossy(&v).to_string())
                        }).collect(),
                        payload: r.payload,
                        sortkey: None,
                    })
                    .collect(),
            }
        }))
    }

    fn ft_add(
        &self,
        _index: &str,
        doc_id: &str,
        _score: f64,
        fields: &[(&str, &str)],
        _replace: bool,
    ) -> TypesResult<()> {
        // FT.ADD is deprecated in favor of HSET/JSON.SET with automatic indexing
        // We implement it by doing an HSET on the doc_id
        let values: Vec<(&str, &[u8])> = fields.iter().map(|(k, v)| (*k, v.as_bytes())).collect();
        convert_result(Db::hset(self, doc_id, &values).map(|_| ()))
    }

    fn ft_del(&self, _index: &str, doc_id: &str, delete_doc: bool) -> TypesResult<bool> {
        // FT.DEL removes doc from index; if delete_doc, also delete the key
        // Redlite auto-unindexes when keys are deleted
        if delete_doc {
            convert_result(Db::del(self, &[doc_id]).map(|n| n > 0))
        } else {
            // Just unindex - we'd need to implement this separately
            // For now, deleting the doc is the only supported way
            Ok(false)
        }
    }

    fn ft_info(&self, index: &str) -> TypesResult<HashMap<String, String>> {
        convert_result(Db::ft_info(self, index).map(|opt| {
            match opt {
                Some(info) => {
                    let mut map = HashMap::new();
                    map.insert("index_name".to_string(), info.name);
                    map.insert("index_definition".to_string(), format!("ON {}", info.on_type.as_str()));
                    map.insert("num_docs".to_string(), info.num_docs.to_string());
                    map.insert("num_terms".to_string(), info.num_terms.to_string());
                    map.insert("num_records".to_string(), info.num_records.to_string());
                    map
                }
                None => HashMap::new(),
            }
        }))
    }

    fn ft__list(&self) -> TypesResult<Vec<String>> {
        convert_result(Db::ft_list(self))
    }

    fn ft_explain(&self, _index: &str, _query: &str) -> TypesResult<String> {
        // FT.EXPLAIN not implemented in redlite
        Err(TypesError::Other("FT.EXPLAIN not implemented".into()))
    }

    fn ft_sugadd(
        &self,
        key: &str,
        string: &str,
        score: f64,
        _incr: bool, // Note: redlite's ft_sugadd doesn't support INCR flag
        payload: Option<&str>,
    ) -> TypesResult<usize> {
        convert_result(Db::ft_sugadd(self, key, string, score, payload).map(|n| n as usize))
    }

    fn ft_sugget(
        &self,
        key: &str,
        prefix: &str,
        fuzzy: bool,
        max: Option<usize>,
        _with_scores: bool,   // Note: redlite always returns scores
        _with_payloads: bool, // Note: redlite always returns payloads if present
    ) -> TypesResult<Vec<(String, Option<f64>, Option<String>)>> {
        let max = max.unwrap_or(10) as i64;
        convert_result(
            Db::ft_sugget(self, key, prefix, fuzzy, max)
                .map(|results| {
                    results
                        .into_iter()
                        .map(|s| (s.string, Some(s.score), s.payload))
                        .collect()
                }),
        )
    }

    fn ft_sugdel(&self, key: &str, string: &str) -> TypesResult<bool> {
        convert_result(Db::ft_sugdel(self, key, string))
    }

    fn ft_suglen(&self, key: &str) -> TypesResult<usize> {
        convert_result(Db::ft_suglen(self, key).map(|n| n as usize))
    }

    fn ft_dictadd(&self, _dict: &str, _terms: &[&str]) -> TypesResult<usize> {
        // FT.DICTADD not implemented in redlite
        Err(TypesError::Other("FT.DICTADD not implemented".into()))
    }

    fn ft_dictdel(&self, _dict: &str, _terms: &[&str]) -> TypesResult<usize> {
        // FT.DICTDEL not implemented in redlite
        Err(TypesError::Other("FT.DICTDEL not implemented".into()))
    }

    fn ft_dictdump(&self, _dict: &str) -> TypesResult<Vec<String>> {
        // FT.DICTDUMP not implemented in redlite
        Err(TypesError::Other("FT.DICTDUMP not implemented".into()))
    }

    fn ft_spellcheck(
        &self,
        _index: &str,
        _query: &str,
        _distance: Option<u32>,
        _include: Option<&str>,
        _exclude: Option<&str>,
    ) -> TypesResult<Vec<(String, Vec<(f64, String)>)>> {
        // FT.SPELLCHECK not implemented in redlite
        Err(TypesError::Other("FT.SPELLCHECK not implemented".into()))
    }

    fn ft_tagvals(&self, _index: &str, _field: &str) -> TypesResult<Vec<String>> {
        // FT.TAGVALS not implemented in redlite
        Err(TypesError::Other("FT.TAGVALS not implemented".into()))
    }

    fn ft_aliasadd(&self, alias: &str, index: &str) -> TypesResult<()> {
        convert_result(Db::ft_aliasadd(self, alias, index))
    }

    fn ft_aliasupdate(&self, alias: &str, index: &str) -> TypesResult<()> {
        convert_result(Db::ft_aliasupdate(self, alias, index))
    }

    fn ft_aliasdel(&self, alias: &str) -> TypesResult<()> {
        convert_result(Db::ft_aliasdel(self, alias).map(|_| ()))
    }

    fn ft_get(&self, _index: &str, doc_id: &str) -> TypesResult<Option<HashMap<String, String>>> {
        // FT.GET returns document fields - use HGETALL on the doc key
        convert_result(Db::hgetall(self, doc_id).map(|fields| {
            if fields.is_empty() {
                None
            } else {
                Some(
                    fields
                        .into_iter()
                        .map(|(k, v)| (k, String::from_utf8_lossy(&v).to_string()))
                        .collect(),
                )
            }
        }))
    }

    fn ft_mget(
        &self,
        _index: &str,
        doc_ids: &[&str],
    ) -> TypesResult<Vec<Option<HashMap<String, String>>>> {
        // FT.MGET returns multiple documents
        let results: Vec<Option<HashMap<String, String>>> = doc_ids
            .iter()
            .map(|id| {
                Db::hgetall(self, id).ok().and_then(|fields| {
                    if fields.is_empty() {
                        None
                    } else {
                        Some(
                            fields
                                .into_iter()
                                .map(|(k, v)| (k, String::from_utf8_lossy(&v).to_string()))
                                .collect(),
                        )
                    }
                })
            })
            .collect();
        Ok(results)
    }

    fn ft_aggregate(
        &self,
        index: &str,
        query: &str,
        _options: &HashMap<String, String>,
    ) -> TypesResult<Vec<HashMap<String, String>>> {
        use crate::types::FtAggregateOptions;

        let agg_options = FtAggregateOptions::default();
        // Note: Full options parsing would need more work
        // For now, just run with defaults

        // FtAggregateRow is HashMap<String, String>, so just return directly
        convert_result(Db::ft_aggregate(self, index, query, &agg_options))
    }

    fn ft_config_get(&self, _option: &str) -> TypesResult<HashMap<String, String>> {
        // FT.CONFIG GET not implemented in redlite
        Err(TypesError::Other("FT.CONFIG GET not implemented".into()))
    }

    fn ft_config_set(&self, _option: &str, _value: &str) -> TypesResult<()> {
        // FT.CONFIG SET not implemented in redlite
        Err(TypesError::Other("FT.CONFIG SET not implemented".into()))
    }

    fn ft_syndump(&self, index: &str) -> TypesResult<HashMap<String, Vec<String>>> {
        convert_result(Db::ft_syndump(self, index).map(|results| {
            results.into_iter().collect()
        }))
    }

    fn ft_synupdate(
        &self,
        index: &str,
        group_id: &str,
        terms: &[&str],
        _skipinitialscan: bool,
    ) -> TypesResult<()> {
        convert_result(Db::ft_synupdate(self, index, group_id, terms))
    }
}
