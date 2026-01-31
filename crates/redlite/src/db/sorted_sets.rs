//! Sorted Set Operations
//!
//! This module implements Redis sorted set commands: ZADD, ZREM, ZSCORE, ZRANK,
//! ZREVRANK, ZCARD, ZRANGE, ZREVRANGE, ZRANGEBYSCORE, ZCOUNT, ZINCRBY,
//! ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZINTERSTORE, ZUNIONSTORE.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::{KeyType, ZMember};

/// Represents a lexicographic bound for lex range operations.
/// Distinguishes negative infinity (-) from positive infinity (+)
/// to correctly handle invalid ranges like ZRANGEBYLEX key + -.
#[derive(Debug)]
enum LexBound<'a> {
    NegInfinity,
    PosInfinity,
    Inclusive(&'a str),
    Exclusive(&'a str),
}

impl Db {
    // --- Session 9: Sorted Set operations ---

    /// Helper to create a new sorted set key
    fn create_zset_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        conn.execute(
            "INSERT INTO keys (db, key, type, created_at, updated_at, version)
             VALUES (?1, ?2, ?3, ?4, ?4, 1)",
            params![db, key, KeyType::ZSet as i32, now],
        )?;

        Ok(conn.last_insert_rowid())
    }

    /// Get or create a sorted set key, returns key_id
    fn get_or_create_zset_key(&self, conn: &Connection, key: &str) -> Result<i64> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let existing: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match existing {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        // Expired - delete and create new
                        conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
                        return self.create_zset_key(conn, key);
                    }
                }
                // Check type
                if key_type != KeyType::ZSet as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(key_id)
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => self.create_zset_key(conn, key),
            Err(e) => Err(e.into()),
        }
    }

    /// Get sorted set key_id if it exists and is valid
    fn get_zset_key_id(&self, conn: &Connection, key: &str) -> Result<Option<i64>> {
        let db = self.selected_db;
        let now = Self::now_ms();

        let result: std::result::Result<(i64, i32, Option<i64>), _> = conn.query_row(
            "SELECT id, type, expire_at FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        );

        match result {
            Ok((key_id, key_type, expire_at)) => {
                // Check expiration
                if let Some(exp) = expire_at {
                    if exp <= now {
                        return Ok(None);
                    }
                }
                // Check type
                if key_type != KeyType::ZSet as i32 {
                    return Err(KvError::WrongType);
                }
                Ok(Some(key_id))
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// ZADD key score member [score member ...] - add members with scores, returns count added
    pub fn zadd(&self, key: &str, members: &[ZMember]) -> Result<i64> {
        self.zadd_flags(key, members, false, false, false, false, false)
    }

    /// ZADD key [NX|XX] [GT|LT] [CH] score member [score member ...]
    /// Flags:
    /// - nx: only add new members, don't update existing
    /// - xx: only update existing members, don't add new
    /// - gt: only update when new score > old score
    /// - lt: only update when new score < old score
    /// - ch: return count of changed (added + updated) instead of just added
    pub fn zadd_flags(
        &self,
        key: &str,
        members: &[ZMember],
        nx: bool,
        xx: bool,
        gt: bool,
        lt: bool,
        ch: bool,
    ) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_zset_key(&conn, key)?;

        // Deduplicate members - last occurrence wins (Redis behavior)
        let mut unique_members: std::collections::HashMap<&[u8], f64> =
            std::collections::HashMap::new();
        // Preserve insertion order of unique keys
        let mut order: Vec<&[u8]> = Vec::new();
        for m in members {
            if !unique_members.contains_key(m.member.as_slice()) {
                order.push(&m.member);
            }
            unique_members.insert(&m.member, m.score);
        }

        let mut added: i64 = 0;
        let mut changed: i64 = 0;

        for member_ref in &order {
            let score = unique_members[*member_ref];

            // Check if member exists
            let existing_score: std::result::Result<f64, _> = conn.query_row(
                "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
                params![key_id, member_ref],
                |row| row.get(0),
            );

            match existing_score {
                Ok(old_score) => {
                    // Member exists - handle NX (skip update) and XX/GT/LT flags
                    if nx {
                        continue; // NX: don't update existing
                    }

                    let should_update = if gt && lt {
                        score != old_score // GT+LT: update if different
                    } else if gt {
                        score > old_score
                    } else if lt {
                        score < old_score
                    } else {
                        true // No GT/LT: always update
                    };

                    if should_update {
                        conn.execute(
                            "UPDATE zsets SET score = ?1 WHERE key_id = ?2 AND member = ?3",
                            params![score, key_id, member_ref],
                        )?;
                        if score != old_score {
                            changed += 1;
                        }
                    }
                }
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    if xx {
                        continue; // XX: don't add new members
                    }
                    conn.execute(
                        "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)",
                        params![key_id, member_ref, score],
                    )?;
                    added += 1;
                    changed += 1;
                }
                Err(e) => return Err(e.into()),
            }
        }

        // Only update timestamp if something actually changed
        if added > 0 || changed > 0 {
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(if ch { changed } else { added })
    }

    /// ZREM key member [member ...] - remove members, returns count removed
    pub fn zrem(&self, key: &str, members: &[&[u8]]) -> Result<i64> {
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            // Batch DELETE with IN clause
            let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
            let delete_sql = format!(
                "DELETE FROM zsets WHERE key_id = ?1 AND member IN ({})",
                placeholders.join(", ")
            );
            let mut delete_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
            delete_params.push(Box::new(key_id));
            for member in members {
                delete_params.push(Box::new(member.to_vec()));
            }
            let delete_refs: Vec<&dyn rusqlite::ToSql> = delete_params.iter().map(|b| b.as_ref()).collect();
            let removed = conn.execute(&delete_sql, delete_refs.as_slice())? as i64;

            // Clean up empty set
            let remaining: i64 = conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;

            if remaining == 0 {
                conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            } else {
                // Update timestamp
                let now = Self::now_ms();
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }

            Ok(removed)
        })();
        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;
                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// ZSCORE key member - get score of member
    pub fn zscore(&self, key: &str, member: &[u8]) -> Result<Option<f64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        let score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        match score {
            Ok(s) => Ok(Some(s)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// ZRANK key member - get rank (0-based, ascending by score)
    pub fn zrank(&self, key: &str, member: &[u8]) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };


        // First check if member exists and get its score
        let member_score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        let score = match member_score {
            Ok(s) => s,
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        // Count members with lower score, or same score but lexicographically smaller member
        let rank: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND (score < ?2 OR (score = ?2 AND member < ?3))",
            params![key_id, score, member],
            |row| row.get(0),
        )?;

        Ok(Some(rank))
    }

    /// ZREVRANK key member - get rank (descending by score)
    pub fn zrevrank(&self, key: &str, member: &[u8]) -> Result<Option<i64>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(None),
        };

        // First check if member exists and get its score
        let member_score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        let score = match member_score {
            Ok(s) => s,
            Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
            Err(e) => return Err(e.into()),
        };

        // Count members with higher score, or same score but lexicographically larger member
        let rank: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND (score > ?2 OR (score = ?2 AND member > ?3))",
            params![key_id, score, member],
            |row| row.get(0),
        )?;

        Ok(Some(rank))
    }

    /// ZCARD key - get cardinality
    pub fn zcard(&self, key: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        Ok(count)
    }

    /// ZRANGE key start stop [WITHSCORES] - get members by rank range (ascending)
    pub fn zrange(
        &self,
        key: &str,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        self.maybe_autovacuum();
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };


        // Only query total count if we have negative indices (optimization)
        let total: i64 = if start < 0 || stop < 0 {
            conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?
        } else {
            // For positive indices, use sentinel value
            -1i64
        };

        // Convert negative indices to positive (only if total was queried)
        let (start, stop, needs_bounds) = if total >= 0 {
            if total == 0 {
                return Ok(vec![]);
            }

            let start = if start < 0 {
                (total + start).max(0)
            } else {
                start.min(total)
            };

            let stop = if stop < 0 {
                (total + stop).max(0)
            } else {
                stop.min(total - 1)
            };

            (start, stop, true)
        } else {
            (start, stop, false)
        };

        // Check for invalid range (start > stop) regardless of index type
        if start > stop {
            return Ok(vec![]);
        }

        // Check bounds only when total was queried (negative indices)
        if needs_bounds && start >= total {
            return Ok(vec![]);
        }

        let limit = stop - start + 1;

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC LIMIT ?2 OFFSET ?3",
        )?;

        let rows = stmt.query_map(params![key_id, limit, start], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            let m = row?;
            if with_scores {
                results.push(m);
            } else {
                results.push(ZMember {
                    member: m.member,
                    score: 0.0, // Score not needed but struct requires it
                });
            }
        }

        Ok(results)
    }

    /// ZREVRANGE key start stop [WITHSCORES] - get members by rank range (descending)
    pub fn zrevrange(
        &self,
        key: &str,
        start: i64,
        stop: i64,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Only query COUNT(*) if we have negative indices
        let (start, stop) = if start < 0 || stop < 0 {
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;
            if total == 0 {
                return Ok(vec![]);
            }
            let s = if start < 0 { (total + start).max(0) } else { start };
            let e = if stop < 0 { (total + stop).max(0) } else { stop };
            (s, e)
        } else {
            (start, stop)
        };

        if start > stop {
            return Ok(vec![]);
        }

        let limit = stop - start + 1;

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY score DESC, member DESC LIMIT ?2 OFFSET ?3",
        )?;

        let rows = stmt.query_map(params![key_id, limit, start], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            let m = row?;
            if with_scores {
                results.push(m);
            } else {
                results.push(ZMember {
                    member: m.member,
                    score: 0.0,
                });
            }
        }

        Ok(results)
    }

    /// ZRANGEBYSCORE key min max [LIMIT offset count] - get members by score range
    pub fn zrangebyscore(
        &self,
        key: &str,
        min: f64,
        max: f64,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<ZMember>> {
        self.zrangebyscore_ex(key, min, true, max, true, offset, count)
    }

    /// ZRANGEBYSCORE with exclusive bound support
    /// min_inclusive/max_inclusive control whether bounds are >= or >
    pub fn zrangebyscore_ex(
        &self,
        key: &str,
        min: f64,
        min_inclusive: bool,
        max: f64,
        max_inclusive: bool,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<ZMember>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let min_op = if min_inclusive { ">=" } else { ">" };
        let max_op = if max_inclusive { "<=" } else { "<" };

        let sql = format!(
            "SELECT member, score FROM zsets WHERE key_id = ?1 AND score {} ?2 AND score {} ?3 \
             ORDER BY score ASC, member ASC LIMIT ?4 OFFSET ?5",
            min_op, max_op
        );

        let mut stmt = conn.prepare(&sql)?;

        let rows = stmt.query_map(params![key_id, min, max, count, offset], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// ZCOUNT key min max - count members in score range
    pub fn zcount(&self, key: &str, min: f64, max: f64) -> Result<i64> {
        self.zcount_ex(key, min, true, max, true)
    }

    /// ZCOUNT with exclusive bound support
    pub fn zcount_ex(
        &self,
        key: &str,
        min: f64,
        min_inclusive: bool,
        max: f64,
        max_inclusive: bool,
    ) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let min_op = if min_inclusive { ">=" } else { ">" };
        let max_op = if max_inclusive { "<=" } else { "<" };

        let sql = format!(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND score {} ?2 AND score {} ?3",
            min_op, max_op
        );

        let count: i64 = conn.query_row(&sql, params![key_id, min, max], |row| row.get(0))?;

        Ok(count)
    }

    /// ZINCRBY key increment member - increment score of member
    pub fn zincrby(&self, key: &str, increment: f64, member: &[u8]) -> Result<f64> {
        // Reject NaN increment
        if increment.is_nan() {
            return Err(KvError::NotFloat);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_zset_key(&conn, key)?;

        // Check if member exists
        let existing_score: std::result::Result<f64, _> = conn.query_row(
            "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
            params![key_id, member],
            |row| row.get(0),
        );

        let new_score = match existing_score {
            Ok(score) => {
                let new_score = score + increment;
                // Reject NaN result (e.g. inf + (-inf))
                if new_score.is_nan() {
                    return Err(KvError::NotFloat);
                }
                conn.execute(
                    "UPDATE zsets SET score = ?1 WHERE key_id = ?2 AND member = ?3",
                    params![new_score, key_id, member],
                )?;
                new_score
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {
                conn.execute(
                    "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)",
                    params![key_id, member, increment],
                )?;
                increment
            }
            Err(e) => return Err(e.into()),
        };

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

        Ok(new_score)
    }

    /// ZREMRANGEBYRANK key start stop - remove members by rank range
    pub fn zremrangebyrank(&self, key: &str, start: i64, stop: i64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            // Get total count for negative index handling
            let total: i64 = conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;

            if total == 0 {
                return Ok(0);
            }

            // Convert negative indices to positive
            let start = if start < 0 {
                (total + start).max(0)
            } else {
                start.min(total)
            };

            let stop = if stop < 0 {
                (total + stop).max(0)
            } else {
                stop.min(total - 1)
            };

            if start > stop || start >= total {
                return Ok(0);
            }

            let limit = stop - start + 1;

            // Get rowids to delete (scope stmt so it's dropped before subsequent conn operations)
            let rowids = {
                let mut stmt = conn.prepare(
                    "SELECT rowid FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC LIMIT ?2 OFFSET ?3",
                )?;
                let rows = stmt.query_map(params![key_id, limit, start], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect::<Vec<i64>>();
                rows
            };

            let removed = rowids.len() as i64;

            // Batch delete by rowids
            if !rowids.is_empty() {
                let placeholders: Vec<String> = (0..rowids.len()).map(|i| format!("?{}", i + 1)).collect();
                let delete_sql = format!("DELETE FROM zsets WHERE rowid IN ({})", placeholders.join(", "));
                let delete_params: Vec<Box<dyn rusqlite::ToSql>> =
                    rowids.iter().map(|r| Box::new(*r) as Box<dyn rusqlite::ToSql>).collect();
                let delete_refs: Vec<&dyn rusqlite::ToSql> =
                    delete_params.iter().map(|b| b.as_ref()).collect();
                conn.execute(&delete_sql, delete_refs.as_slice())?;
            }

            // Clean up empty set
            let remaining: i64 = conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;

            if remaining == 0 {
                conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            } else if removed > 0 {
                // Update timestamp
                let now = Self::now_ms();
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }

            Ok(removed)
        })();
        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;
                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// ZREMRANGEBYSCORE key min max - remove members by score range
    pub fn zremrangebyscore(&self, key: &str, min: f64, max: f64) -> Result<i64> {
        self.zremrangebyscore_ex(key, min, true, max, true)
    }

    /// ZREMRANGEBYSCORE with exclusive bound support
    pub fn zremrangebyscore_ex(
        &self,
        key: &str,
        min: f64,
        min_inclusive: bool,
        max: f64,
        max_inclusive: bool,
    ) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            let min_op = if min_inclusive { ">=" } else { ">" };
            let max_op = if max_inclusive { "<=" } else { "<" };

            let sql = format!(
                "DELETE FROM zsets WHERE key_id = ?1 AND score {} ?2 AND score {} ?3",
                min_op, max_op
            );

            let removed = conn.execute(&sql, params![key_id, min, max])? as i64;

            // Clean up empty set
            let remaining: i64 = conn.query_row(
                "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
                params![key_id],
                |row| row.get(0),
            )?;

            if remaining == 0 {
                conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
            } else if removed > 0 {
                // Update timestamp
                let now = Self::now_ms();
                conn.execute(
                    "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                    params![now, key_id],
                )?;
            }

            Ok(removed)
        })();
        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;
                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// Clear a destination key for overwrite (used by *STORE operations).
    /// Handles any key type. Assumes conn is already locked.
    fn clear_key_for_overwrite(&self, conn: &Connection, key: &str) -> Result<()> {
        let db = self.selected_db;
        let key_result: std::result::Result<i64, _> = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        );
        if let Ok(key_id) = key_result {
            for table in &["strings", "sets", "hashes", "zsets", "lists"] {
                let _ = conn.execute(
                    &format!("DELETE FROM {} WHERE key_id = ?1", table),
                    params![key_id],
                );
            }
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        }
        Ok(())
    }

    /// Inner ZUNION - compute union on already-locked connection
    fn zunion_inner(
        &self,
        conn: &Connection,
        keys: &[&str],
        weights: &[f64],
        agg: &str,
    ) -> Result<Vec<ZMember>> {
        let mut member_scores: std::collections::HashMap<Vec<u8>, f64> = std::collections::HashMap::new();

        for (i, key) in keys.iter().enumerate() {
            let key_id = match self.get_zset_key_id(conn, key)? {
                Some(id) => id,
                None => continue,
            };

            let mut stmt = conn.prepare("SELECT member, score FROM zsets WHERE key_id = ?1")?;
            let members: Vec<(Vec<u8>, f64)> = stmt
                .query_map(params![key_id], |row| {
                    Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
                })?
                .filter_map(|r| r.ok())
                .collect();
            drop(stmt);

            for (member, score) in members {
                let weighted_score = score * weights[i];
                member_scores
                    .entry(member)
                    .and_modify(|existing| {
                        *existing = match agg {
                            "SUM" => *existing + weighted_score,
                            "MIN" => existing.min(weighted_score),
                            "MAX" => existing.max(weighted_score),
                            _ => *existing + weighted_score,
                        };
                    })
                    .or_insert(weighted_score);
            }
        }

        let mut results: Vec<ZMember> = member_scores
            .into_iter()
            .map(|(m, s)| ZMember::new(s, m))
            .collect();

        results.sort_by(|a, b| {
            a.score.partial_cmp(&b.score).unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.member.cmp(&b.member))
        });

        Ok(results)
    }

    /// Inner ZINTER - compute intersection on already-locked connection, with cached key_ids
    fn zinter_inner(
        &self,
        conn: &Connection,
        keys: &[&str],
        weights: &[f64],
        agg: &str,
    ) -> Result<Vec<ZMember>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        // Cache all key_ids upfront (avoids repeated lookups per member)
        let mut key_ids: Vec<i64> = Vec::with_capacity(keys.len());
        for key in keys {
            match self.get_zset_key_id(conn, key)? {
                Some(id) => key_ids.push(id),
                None => return Ok(vec![]), // Missing key = empty intersection
            };
        }

        // Get members from first set with weighted scores
        let mut stmt = conn.prepare("SELECT member, score FROM zsets WHERE key_id = ?1")?;
        let first_members: Vec<(Vec<u8>, f64)> = stmt
            .query_map(params![key_ids[0]], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
            })?
            .filter_map(|r| r.ok())
            .map(|(m, s)| (m, s * weights[0]))
            .collect();
        drop(stmt);

        if first_members.is_empty() {
            return Ok(vec![]);
        }

        let mut result_members: Vec<(Vec<u8>, f64)> = Vec::new();

        for (member, mut score) in first_members {
            let mut in_all = true;

            for (i, &key_id) in key_ids.iter().enumerate().skip(1) {
                let member_score: std::result::Result<f64, _> = conn.query_row(
                    "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
                    params![key_id, &member],
                    |row| row.get(0),
                );

                match member_score {
                    Ok(s) => {
                        let weighted_score = s * weights[i];
                        score = match agg {
                            "SUM" => score + weighted_score,
                            "MIN" => score.min(weighted_score),
                            "MAX" => score.max(weighted_score),
                            _ => score + weighted_score,
                        };
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => {
                        in_all = false;
                        break;
                    }
                    Err(e) => return Err(e.into()),
                }
            }

            if in_all {
                result_members.push((member, score));
            }
        }

        let mut results: Vec<ZMember> = result_members
            .into_iter()
            .map(|(m, s)| ZMember::new(s, m))
            .collect();

        results.sort_by(|a, b| {
            a.score.partial_cmp(&b.score).unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.member.cmp(&b.member))
        });

        Ok(results)
    }

    /// Helper to validate and normalize weights/aggregate args
    fn normalize_weights_agg(
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> Result<(Vec<f64>, String)> {
        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        Ok((weights, agg))
    }

    /// ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX]
    /// Compute intersection of sorted sets and store in destination
    pub fn zinterstore(
        &self,
        destination: &str,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }

        let (weights, agg) = Self::normalize_weights_agg(keys, weights, aggregate)?;
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let results = self.zinter_inner(&conn, keys, &weights, &agg)?;

        // Atomic: clear destination and store results in same transaction
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            self.clear_key_for_overwrite(&conn, destination)?;

            if results.is_empty() {
                return Ok(0);
            }

            let count = results.len() as i64;
            let dest_key_id = self.get_or_create_zset_key(&conn, destination)?;
            for m in &results {
                conn.execute(
                    "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, &m.member, m.score],
                )?;
            }
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, dest_key_id],
            )?;

            Ok(count)
        })();
        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;
                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX]
    /// Compute union of sorted sets and store in destination
    pub fn zunionstore(
        &self,
        destination: &str,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
    ) -> Result<i64> {
        let (weights, agg) = Self::normalize_weights_agg(keys, weights, aggregate)?;
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let results = self.zunion_inner(&conn, keys, &weights, &agg)?;

        // Atomic: clear destination and store results in same transaction
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            self.clear_key_for_overwrite(&conn, destination)?;

            if results.is_empty() {
                return Ok(0);
            }

            let count = results.len() as i64;
            let dest_key_id = self.get_or_create_zset_key(&conn, destination)?;
            for m in &results {
                conn.execute(
                    "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, &m.member, m.score],
                )?;
            }
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, dest_key_id],
            )?;

            Ok(count)
        })();
        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;
                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// ZSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over sorted set members
    /// Cursor is an integer string (rowid of last-seen member), or "0" to start from beginning.
    pub fn zscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<(Vec<u8>, f64)>)> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise integer rowid
        let last_id: i64 = if cursor == "0" || cursor.is_empty() {
            0
        } else {
            cursor.parse().unwrap_or(0)
        };

        let sql = match pattern {
            Some(_) => {
                "SELECT rowid, member, score FROM zsets
                 WHERE key_id = ?1
                 AND rowid > ?2
                 AND CAST(member AS TEXT) GLOB ?3
                 ORDER BY rowid
                 LIMIT ?4"
            }
            None => {
                "SELECT rowid, member, score FROM zsets
                 WHERE key_id = ?1
                 AND rowid > ?2
                 ORDER BY rowid
                 LIMIT ?3"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(i64, Vec<u8>, f64)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_id, p, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_id, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: last rowid or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((last_row_id, _, _)) = rows.last() {
            last_row_id.to_string()
        } else {
            "0".to_string()
        };

        let members: Vec<(Vec<u8>, f64)> = rows.into_iter().map(|(_, m, s)| (m, s)).collect();
        Ok((next_cursor, members))
    }

    /// ZPOPMIN key [count] - Remove and return members with the lowest scores
    pub fn zpopmin(&self, key: &str, count: Option<usize>) -> Result<Vec<(Vec<u8>, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1) as i64;

        // Get members with lowest scores
        let mut stmt = conn.prepare(
            "SELECT rowid, member, score FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC LIMIT ?2",
        )?;

        let rows: Vec<(i64, Vec<u8>, f64)> = stmt
            .query_map(params![key_id, count], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        if rows.is_empty() {
            return Ok(vec![]);
        }

        // Batch delete the selected members
        let rowids: Vec<i64> = rows.iter().map(|(r, _, _)| *r).collect();
        let placeholders: Vec<String> = (0..rowids.len()).map(|i| format!("?{}", i + 1)).collect();
        let delete_sql = format!("DELETE FROM zsets WHERE rowid IN ({})", placeholders.join(", "));
        let delete_params: Vec<Box<dyn rusqlite::ToSql>> =
            rowids.iter().map(|r| Box::new(*r) as Box<dyn rusqlite::ToSql>).collect();
        let delete_refs: Vec<&dyn rusqlite::ToSql> =
            delete_params.iter().map(|b| b.as_ref()).collect();
        conn.execute(&delete_sql, delete_refs.as_slice())?;

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(rows.into_iter().map(|(_, m, s)| (m, s)).collect())
    }

    /// ZPOPMAX key [count] - Remove and return members with the highest scores
    pub fn zpopmax(&self, key: &str, count: Option<usize>) -> Result<Vec<(Vec<u8>, f64)>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1) as i64;

        // Get members with highest scores
        let mut stmt = conn.prepare(
            "SELECT rowid, member, score FROM zsets WHERE key_id = ?1 ORDER BY score DESC, member DESC LIMIT ?2",
        )?;

        let rows: Vec<(i64, Vec<u8>, f64)> = stmt
            .query_map(params![key_id, count], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        if rows.is_empty() {
            return Ok(vec![]);
        }

        // Batch delete the selected members
        let rowids: Vec<i64> = rows.iter().map(|(r, _, _)| *r).collect();
        let placeholders: Vec<String> = (0..rowids.len()).map(|i| format!("?{}", i + 1)).collect();
        let delete_sql = format!("DELETE FROM zsets WHERE rowid IN ({})", placeholders.join(", "));
        let delete_params: Vec<Box<dyn rusqlite::ToSql>> =
            rowids.iter().map(|r| Box::new(*r) as Box<dyn rusqlite::ToSql>).collect();
        let delete_refs: Vec<&dyn rusqlite::ToSql> =
            delete_params.iter().map(|b| b.as_ref()).collect();
        conn.execute(&delete_sql, delete_refs.as_slice())?;

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else {
            // Update timestamp
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(rows.into_iter().map(|(_, m, s)| (m, s)).collect())
    }

    /// ZRANGEBYLEX key min max [LIMIT offset count] - Return members in a lexicographical range
    /// min/max format: "[value", "(value", "-" (neg infinity), "+" (pos infinity)
    pub fn zrangebylex(
        &self,
        key: &str,
        min: &str,
        max: &str,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<Vec<u8>>> {
        let min_bound = Self::parse_lex_bound(min);
        let max_bound = Self::parse_lex_bound(max);

        // + as min or - as max is an impossible range
        if matches!(min_bound, LexBound::PosInfinity) || matches!(max_bound, LexBound::NegInfinity) {
            return Ok(vec![]);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let sql = format!(
            "SELECT member FROM zsets WHERE key_id = ?1 {} {} ORDER BY member ASC LIMIT ?4 OFFSET ?5",
            Self::lex_min_clause(&min_bound),
            Self::lex_max_clause(&max_bound),
        );
        let min_bytes = Self::lex_bound_bytes(&min_bound);
        let max_bytes = Self::lex_bound_bytes(&max_bound);

        let mut stmt = conn.prepare(&sql)?;
        let rows: Vec<Vec<u8>> = stmt
            .query_map(params![key_id, min_bytes, max_bytes, count, offset], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(rows)
    }

    /// ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]
    /// Get members by score range in reverse (descending) order
    pub fn zrevrangebyscore(
        &self,
        key: &str,
        max: f64,
        min: f64,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<ZMember>> {
        self.zrevrangebyscore_ex(key, max, true, min, true, offset, count)
    }

    /// ZREVRANGEBYSCORE with exclusive bound support
    /// max_inclusive/min_inclusive control whether bounds are <= or <
    pub fn zrevrangebyscore_ex(
        &self,
        key: &str,
        max: f64,
        max_inclusive: bool,
        min: f64,
        min_inclusive: bool,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<ZMember>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let min_op = if min_inclusive { ">=" } else { ">" };
        let max_op = if max_inclusive { "<=" } else { "<" };

        let sql = format!(
            "SELECT member, score FROM zsets WHERE key_id = ?1 AND score {} ?2 AND score {} ?3 \
             ORDER BY score DESC, member DESC LIMIT ?4 OFFSET ?5",
            min_op, max_op
        );

        let mut stmt = conn.prepare(&sql)?;

        let rows = stmt.query_map(params![key_id, min, max, count, offset], |row| {
            Ok(ZMember {
                member: row.get(0)?,
                score: row.get(1)?,
            })
        })?;

        let mut results = Vec::new();
        for row in rows {
            results.push(row?);
        }

        Ok(results)
    }

    /// ZLEXCOUNT key min max - Count members in a lexicographical range
    pub fn zlexcount(&self, key: &str, min: &str, max: &str) -> Result<i64> {
        let min_bound = Self::parse_lex_bound(min);
        let max_bound = Self::parse_lex_bound(max);

        if matches!(min_bound, LexBound::PosInfinity) || matches!(max_bound, LexBound::NegInfinity) {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let sql = format!(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 {} {}",
            Self::lex_min_clause(&min_bound),
            Self::lex_max_clause(&max_bound),
        );
        let min_bytes = Self::lex_bound_bytes(&min_bound);
        let max_bytes = Self::lex_bound_bytes(&max_bound);

        let count: i64 = conn.query_row(&sql, params![key_id, min_bytes, max_bytes], |row| row.get(0))?;

        Ok(count)
    }

    /// ZREMRANGEBYLEX key min max - Remove members in a lexicographical range
    pub fn zremrangebylex(&self, key: &str, min: &str, max: &str) -> Result<i64> {
        let min_bound = Self::parse_lex_bound(min);
        let max_bound = Self::parse_lex_bound(max);

        if matches!(min_bound, LexBound::PosInfinity) || matches!(max_bound, LexBound::NegInfinity) {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let sql = format!(
            "DELETE FROM zsets WHERE key_id = ?1 {} {}",
            Self::lex_min_clause(&min_bound),
            Self::lex_max_clause(&max_bound),
        );
        let min_bytes = Self::lex_bound_bytes(&min_bound);
        let max_bytes = Self::lex_bound_bytes(&max_bound);

        let removed = conn.execute(&sql, params![key_id, min_bytes, max_bytes])? as i64;

        // Clean up empty set
        let remaining: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if remaining == 0 {
            conn.execute("DELETE FROM keys WHERE id = ?1", params![key_id])?;
        } else if removed > 0 {
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, key_id],
            )?;
        }

        Ok(removed)
    }

    /// ZUNION numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]
    /// Compute union of sorted sets and return the result
    pub fn zunion(
        &self,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let (weights, agg) = Self::normalize_weights_agg(keys, weights, aggregate)?;
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let mut results = self.zunion_inner(&conn, keys, &weights, &agg)?;

        if !with_scores {
            for r in &mut results {
                r.score = 0.0;
            }
        }

        Ok(results)
    }

    /// ZINTER numkeys key [key ...] [WEIGHTS weight...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]
    /// Compute intersection of sorted sets and return the result
    pub fn zinter(
        &self,
        keys: &[&str],
        weights: Option<&[f64]>,
        aggregate: Option<&str>,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let (weights, agg) = Self::normalize_weights_agg(keys, weights, aggregate)?;
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let mut results = self.zinter_inner(&conn, keys, &weights, &agg)?;

        if !with_scores {
            for r in &mut results {
                r.score = 0.0;
            }
        }

        Ok(results)
    }

    /// ZDIFF numkeys key [key ...] [WITHSCORES]
    /// Compute difference of sorted sets (members in first set not in any other)
    pub fn zdiff(
        &self,
        keys: &[&str],
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get all members from first set
        let first_key_id = match self.get_zset_key_id(&conn, keys[0])? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC"
        )?;
        let mut result: Vec<(Vec<u8>, f64)> = stmt
            .query_map(params![first_key_id], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();
        drop(stmt);

        // Remove members that exist in subsequent sets
        for key in &keys[1..] {
            let key_id = match self.get_zset_key_id(&conn, key)? {
                Some(id) => id,
                None => continue,
            };

            result.retain(|(member, _)| {
                let exists: bool = conn
                    .query_row(
                        "SELECT 1 FROM zsets WHERE key_id = ?1 AND member = ?2",
                        params![key_id, member],
                        |_| Ok(true),
                    )
                    .unwrap_or(false);
                !exists
            });
        }

        Ok(result
            .into_iter()
            .map(|(m, s)| ZMember::new(if with_scores { s } else { 0.0 }, m))
            .collect())
    }

    /// ZDIFFSTORE destination numkeys key [key ...]
    /// Compute difference of sorted sets and store result in destination
    pub fn zdiffstore(&self, destination: &str, keys: &[&str]) -> Result<i64> {
        // Compute diff (this acquires its own lock scope)
        let members = self.zdiff(keys, true)?;

        // Clear + store atomically in a single transaction
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<i64> {
            self.clear_key_for_overwrite(&conn, destination)?;

            if members.is_empty() {
                return Ok(0);
            }

            let count = members.len() as i64;
            let dest_key_id = self.get_or_create_zset_key(&conn, destination)?;
            for m in &members {
                conn.execute(
                    "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)",
                    params![dest_key_id, &m.member, m.score],
                )?;
            }
            let now = Self::now_ms();
            conn.execute(
                "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
                params![now, dest_key_id],
            )?;

            Ok(count)
        })();
        match result {
            Ok(val) => {
                conn.execute_batch("COMMIT")?;
                Ok(val)
            }
            Err(e) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(e)
            }
        }
    }

    /// ZRANGESTORE dst src min max [BYSCORE | BYLEX] [REV] [LIMIT offset count]
    /// Store the result of ZRANGE into destination key
    pub fn zrangestore(
        &self,
        destination: &str,
        source: &str,
        start: i64,
        stop: i64,
    ) -> Result<i64> {
        let members = self.zrange(source, start, stop, true)?;

        let _ = self.del(&[destination]);

        if members.is_empty() {
            return Ok(0);
        }

        let count = members.len() as i64;
        self.zadd(destination, &members)?;

        Ok(count)
    }

    /// ZREVRANGEBYLEX key max min [LIMIT offset count]
    /// Return members in reverse lexicographical range
    pub fn zrevrangebylex(
        &self,
        key: &str,
        max: &str,
        min: &str,
        offset: Option<i64>,
        count: Option<i64>,
    ) -> Result<Vec<Vec<u8>>> {
        let min_bound = Self::parse_lex_bound(min);
        let max_bound = Self::parse_lex_bound(max);

        if matches!(min_bound, LexBound::PosInfinity) || matches!(max_bound, LexBound::NegInfinity) {
            return Ok(vec![]);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let sql = format!(
            "SELECT member FROM zsets WHERE key_id = ?1 {} {} ORDER BY member DESC LIMIT ?4 OFFSET ?5",
            Self::lex_min_clause(&min_bound),
            Self::lex_max_clause(&max_bound),
        );
        let min_bytes = Self::lex_bound_bytes(&min_bound);
        let max_bytes = Self::lex_bound_bytes(&max_bound);

        let mut stmt = conn.prepare(&sql)?;
        let rows: Vec<Vec<u8>> = stmt
            .query_map(params![key_id, min_bytes, max_bytes, count, offset], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        Ok(rows)
    }

    /// ZRANDMEMBER key [count [WITHSCORES]]
    /// Return random member(s) from a sorted set
    pub fn zrandmember(
        &self,
        key: &str,
        count: Option<i64>,
        with_scores: bool,
    ) -> Result<Vec<ZMember>> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let count = count.unwrap_or(1);
        let allow_repeats = count < 0;
        let limit = count.abs();

        if allow_repeats {
            // Load all members once, then sample with replacement
            let mut stmt = conn.prepare("SELECT member, score FROM zsets WHERE key_id = ?1")?;
            let all_members: Vec<(Vec<u8>, f64)> = stmt
                .query_map(params![key_id], |row| {
                    Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
                })?
                .filter_map(|r| r.ok())
                .collect();
            drop(stmt);

            if all_members.is_empty() {
                return Ok(vec![]);
            }

            // Generate random indices via SQLite's RANDOM()
            let len = all_members.len() as i64;
            let mut results = Vec::with_capacity(limit as usize);
            for _ in 0..limit {
                let idx: i64 = conn.query_row(
                    "SELECT ABS(RANDOM()) % ?1",
                    params![len],
                    |row| row.get(0),
                )?;
                let (ref member, score) = all_members[idx as usize];
                results.push(ZMember::new(
                    if with_scores { score } else { 0.0 },
                    member.clone(),
                ));
            }
            Ok(results)
        } else {
            let mut stmt = conn.prepare(
                "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![key_id, limit], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
            })?;

            let mut results = Vec::new();
            for row in rows {
                let (member, score) = row?;
                results.push(ZMember::new(
                    if with_scores { score } else { 0.0 },
                    member,
                ));
            }
            Ok(results)
        }
    }

    /// Parse lexicographical bound string (e.g., "[value", "(value", "-", "+")
    fn parse_lex_bound(bound: &str) -> LexBound<'_> {
        match bound {
            "-" => LexBound::NegInfinity,
            "+" => LexBound::PosInfinity,
            s if s.starts_with('[') => LexBound::Inclusive(&s[1..]),
            s if s.starts_with('(') => LexBound::Exclusive(&s[1..]),
            s => LexBound::Inclusive(s), // default: treat as inclusive
        }
    }

    /// Build the SQL fragment for a min lex bound
    fn lex_min_clause(bound: &LexBound) -> &'static str {
        match bound {
            LexBound::Inclusive(_) => "AND member >= ?2",
            LexBound::Exclusive(_) => "AND member > ?2",
            _ => "",
        }
    }

    /// Build the SQL fragment for a max lex bound
    fn lex_max_clause(bound: &LexBound) -> &'static str {
        match bound {
            LexBound::Inclusive(_) => "AND member <= ?3",
            LexBound::Exclusive(_) => "AND member < ?3",
            _ => "",
        }
    }

    /// Extract bytes from a lex bound (empty vec for infinity bounds)
    fn lex_bound_bytes(bound: &LexBound) -> Vec<u8> {
        match bound {
            LexBound::Inclusive(v) | LexBound::Exclusive(v) => v.as_bytes().to_vec(),
            _ => Vec::new(),
        }
    }

    /// ZMPOP - Pop from first non-empty sorted set
    pub fn zmpop(
        &self,
        keys: &[&str],
        min_or_max: &str,
        count: usize,
    ) -> Result<Option<(String, Vec<(Vec<u8>, f64)>)>> {
        let count = if count == 0 { 1 } else { count };
        for key in keys {
            let elements = match min_or_max {
                "MIN" => self.zpopmin(key, Some(count))?,
                "MAX" => self.zpopmax(key, Some(count))?,
                _ => return Err(KvError::SyntaxError),
            };
            if !elements.is_empty() {
                return Ok(Some((key.to_string(), elements)));
            }
        }
        Ok(None)
    }
}
