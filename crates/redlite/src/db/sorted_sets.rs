//! Sorted Set Operations
//!
//! This module implements Redis sorted set commands: ZADD, ZREM, ZSCORE, ZRANK,
//! ZREVRANK, ZCARD, ZRANGE, ZREVRANGE, ZRANGEBYSCORE, ZCOUNT, ZINCRBY,
//! ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZINTERSTORE, ZUNIONSTORE.

use rusqlite::{params, Connection};

use super::Db;
use crate::error::{KvError, Result};
use crate::types::{KeyType, ZMember};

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

        let key_id: i64 = conn.query_row(
            "SELECT id FROM keys WHERE db = ?1 AND key = ?2",
            params![db, key],
            |row| row.get(0),
        )?;

        Ok(key_id)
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

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;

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

        let mut removed = 0i64;
        for member in members {
            let result = conn.execute(
                "DELETE FROM zsets WHERE key_id = ?1 AND member = ?2",
                params![key_id, member],
            )?;
            removed += result as i64;
        }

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

        // Get total count for negative index handling
        let total: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1",
            params![key_id],
            |row| row.get(0),
        )?;

        if total == 0 {
            return Ok(vec![]);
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

        // Get rowids to delete
        let mut stmt = conn.prepare(
            "SELECT rowid FROM zsets WHERE key_id = ?1 ORDER BY score ASC, member ASC LIMIT ?2 OFFSET ?3",
        )?;

        let rowids: Vec<i64> = stmt
            .query_map(params![key_id, limit, start], |row| row.get(0))?
            .filter_map(|r| r.ok())
            .collect();

        let removed = rowids.len() as i64;

        // Delete by rowids
        for rowid in &rowids {
            conn.execute("DELETE FROM zsets WHERE rowid = ?1", params![rowid])?;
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

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get weights (default to 1.0 for all)
        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        // Determine aggregate function
        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        // Get all members from first set as candidates
        let first_key_id = match self.get_zset_key_id(&conn, keys[0])? {
            Some(id) => id,
            None => {
                // Empty first set means empty intersection
                drop(conn);
                let _ = self.del(&[destination]);
                return Ok(0);
            }
        };

        // Get members from first set with weighted scores
        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1"
        )?;
        let first_members: Vec<(Vec<u8>, f64)> = stmt
            .query_map(params![first_key_id], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, f64>(1)?))
            })?
            .filter_map(|r| r.ok())
            .map(|(m, s)| (m, s * weights[0]))
            .collect();
        drop(stmt);

        if first_members.is_empty() {
            drop(conn);
            let _ = self.del(&[destination]);
            return Ok(0);
        }

        // For each candidate member, check if it exists in all other sets
        let mut result_members: Vec<(Vec<u8>, f64)> = Vec::new();

        for (member, mut score) in first_members {
            let mut in_all = true;

            for (i, key) in keys.iter().enumerate().skip(1) {
                let key_id = match self.get_zset_key_id(&conn, key)? {
                    Some(id) => id,
                    None => {
                        in_all = false;
                        break;
                    }
                };

                let member_score: std::result::Result<f64, _> = conn.query_row(
                    "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
                    params![key_id, &member],
                    |row| row.get(0),
                );

                match member_score {
                    Ok(s) => {
                        let weighted_score = s * weights[i];
                        score = match agg.as_str() {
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

        drop(conn);

        // Delete existing destination and store results
        let _ = self.del(&[destination]);

        if result_members.is_empty() {
            return Ok(0);
        }

        let zmembers: Vec<ZMember> = result_members
            .into_iter()
            .map(|(m, s)| ZMember::new(s, m))
            .collect();

        let count = zmembers.len() as i64;
        self.zadd(destination, &zmembers)?;

        Ok(count)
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
        if keys.is_empty() {
            let _ = self.del(&[destination]);
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        // Get weights (default to 1.0 for all)
        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        // Determine aggregate function
        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        // Collect all members with aggregated scores
        let mut member_scores: std::collections::HashMap<Vec<u8>, f64> = std::collections::HashMap::new();

        for (i, key) in keys.iter().enumerate() {
            let key_id = match self.get_zset_key_id(&conn, key)? {
                Some(id) => id,
                None => continue,
            };

            let mut stmt = conn.prepare(
                "SELECT member, score FROM zsets WHERE key_id = ?1"
            )?;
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
                        *existing = match agg.as_str() {
                            "SUM" => *existing + weighted_score,
                            "MIN" => existing.min(weighted_score),
                            "MAX" => existing.max(weighted_score),
                            _ => *existing + weighted_score,
                        };
                    })
                    .or_insert(weighted_score);
            }
        }

        drop(conn);

        // Delete existing destination and store results
        let _ = self.del(&[destination]);

        if member_scores.is_empty() {
            return Ok(0);
        }

        let zmembers: Vec<ZMember> = member_scores
            .into_iter()
            .map(|(m, s)| ZMember::new(s, m))
            .collect();

        let count = zmembers.len() as i64;
        self.zadd(destination, &zmembers)?;

        Ok(count)
    }

    /// ZSCAN key cursor [MATCH pattern] [COUNT count] - cursor-based iteration over sorted set members
    /// Cursor is a base64-encoded JSON object with score and member, or "0" to start from beginning.
    /// Format: base64({"s":<score>,"m":"<base64_member>"})
    pub fn zscan(
        &self,
        key: &str,
        cursor: &str,
        pattern: Option<&str>,
        count: usize,
    ) -> Result<(String, Vec<(Vec<u8>, f64)>)> {
        use base64::{engine::general_purpose::STANDARD, Engine};

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(("0".to_string(), Vec::new())),
        };

        // Decode cursor: "0" means start from beginning, otherwise base64(json{s:score,m:base64(member)})
        let (last_score, last_member): (f64, Vec<u8>) = if cursor == "0" || cursor.is_empty() {
            (f64::NEG_INFINITY, Vec::new())
        } else {
            match STANDARD.decode(cursor) {
                Ok(bytes) => {
                    // Parse JSON: {"s":<score>,"m":"<base64_member>"}
                    if let Ok(json_str) = String::from_utf8(bytes) {
                        // Simple JSON parsing for {"s":1.5,"m":"base64..."}
                        let score = json_str
                            .find("\"s\":")
                            .and_then(|i| {
                                let start = i + 4;
                                let rest = &json_str[start..];
                                let end = rest.find(|c| c == ',' || c == '}').unwrap_or(rest.len());
                                rest[..end].trim().parse::<f64>().ok()
                            })
                            .unwrap_or(f64::NEG_INFINITY);
                        let member = json_str
                            .find("\"m\":\"")
                            .and_then(|i| {
                                let start = i + 5;
                                let rest = &json_str[start..];
                                rest.find('"').and_then(|end| {
                                    STANDARD.decode(&rest[..end]).ok()
                                })
                            })
                            .unwrap_or_default();
                        (score, member)
                    } else {
                        (f64::NEG_INFINITY, Vec::new())
                    }
                }
                Err(_) => (f64::NEG_INFINITY, Vec::new()),
            }
        };

        // Use compound comparison: (score > last_score) OR (score = last_score AND member > last_member)
        let sql = match pattern {
            Some(_) => {
                "SELECT member, score FROM zsets
                 WHERE key_id = ?1
                 AND (score > ?2 OR (score = ?2 AND member > ?3))
                 AND CAST(member AS TEXT) GLOB ?4
                 ORDER BY score, member
                 LIMIT ?5"
            }
            None => {
                "SELECT member, score FROM zsets
                 WHERE key_id = ?1
                 AND (score > ?2 OR (score = ?2 AND member > ?3))
                 ORDER BY score, member
                 LIMIT ?4"
            }
        };

        let mut stmt = conn.prepare(sql)?;

        let rows: Vec<(Vec<u8>, f64)> = match pattern {
            Some(p) => {
                let iter = stmt.query_map(
                    params![key_id, last_score, last_member, p, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
            None => {
                let iter = stmt.query_map(
                    params![key_id, last_score, last_member, count as i64],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
                iter.filter_map(|r| r.ok()).collect()
            }
        };

        // Calculate next cursor: encode (score, member) or "0" if done
        let next_cursor = if rows.len() < count {
            "0".to_string()
        } else if let Some((member, score)) = rows.last() {
            // Encode as JSON: {"s":<score>,"m":"<base64_member>"}
            let member_b64 = STANDARD.encode(member);
            let json = format!("{{\"s\":{},\"m\":\"{}\"}}", score, member_b64);
            STANDARD.encode(json.as_bytes())
        } else {
            "0".to_string()
        };

        Ok((next_cursor, rows))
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

        // Delete the selected members
        for (rowid, _, _) in &rows {
            conn.execute("DELETE FROM zsets WHERE rowid = ?1", params![rowid])?;
        }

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

        // Delete the selected members
        for (rowid, _, _) in &rows {
            conn.execute("DELETE FROM zsets WHERE rowid = ?1", params![rowid])?;
        }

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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Parse min/max bounds
        let (min_inclusive, min_val) = Self::parse_lex_bound(min, true);
        let (max_inclusive, max_val) = Self::parse_lex_bound(max, false);

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        // Build SQL query based on bounds
        let sql = format!(
            "SELECT member FROM zsets WHERE key_id = ?1 {} {} ORDER BY member ASC LIMIT ?4 OFFSET ?5",
            if min_val.is_some() {
                if min_inclusive { "AND member >= ?2" } else { "AND member > ?2" }
            } else {
                ""
            },
            if max_val.is_some() {
                if max_inclusive { "AND member <= ?3" } else { "AND member < ?3" }
            } else {
                ""
            }
        );

        let mut stmt = conn.prepare(&sql)?;

        let min_bytes = min_val.map(|s| s.as_bytes().to_vec());
        let max_bytes = max_val.map(|s| s.as_bytes().to_vec());

        let rows: Vec<Vec<u8>> = match (&min_bytes, &max_bytes) {
            (Some(min_b), Some(max_b)) => {
                stmt.query_map(params![key_id, min_b, max_b, count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
            (Some(min_b), None) => {
                stmt.query_map(params![key_id, min_b, "", count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
            (None, Some(max_b)) => {
                stmt.query_map(params![key_id, "", max_b, count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
            (None, None) => {
                stmt.query_map(params![key_id, "", "", count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
        };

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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3
             ORDER BY score DESC, member DESC LIMIT ?4 OFFSET ?5",
        )?;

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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Parse min/max bounds
        let (min_inclusive, min_val) = Self::parse_lex_bound(min, true);
        let (max_inclusive, max_val) = Self::parse_lex_bound(max, false);

        // Build SQL query based on bounds
        let sql = format!(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 {} {}",
            if min_val.is_some() {
                if min_inclusive { "AND member >= ?2" } else { "AND member > ?2" }
            } else {
                ""
            },
            if max_val.is_some() {
                if max_inclusive { "AND member <= ?3" } else { "AND member < ?3" }
            } else {
                ""
            }
        );

        let min_bytes = min_val.map(|s| s.as_bytes().to_vec());
        let max_bytes = max_val.map(|s| s.as_bytes().to_vec());

        let count: i64 = match (&min_bytes, &max_bytes) {
            (Some(min_b), Some(max_b)) => {
                conn.query_row(&sql, params![key_id, min_b, max_b], |row| row.get(0))?
            }
            (Some(min_b), None) => {
                conn.query_row(&sql, params![key_id, min_b, ""], |row| row.get(0))?
            }
            (None, Some(max_b)) => {
                conn.query_row(&sql, params![key_id, "", max_b], |row| row.get(0))?
            }
            (None, None) => {
                conn.query_row(&sql, params![key_id, "", ""], |row| row.get(0))?
            }
        };

        Ok(count)
    }

    /// ZREMRANGEBYLEX key min max - Remove members in a lexicographical range
    pub fn zremrangebylex(&self, key: &str, min: &str, max: &str) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        // Parse min/max bounds
        let (min_inclusive, min_val) = Self::parse_lex_bound(min, true);
        let (max_inclusive, max_val) = Self::parse_lex_bound(max, false);

        // Build SQL query based on bounds
        let sql = format!(
            "DELETE FROM zsets WHERE key_id = ?1 {} {}",
            if min_val.is_some() {
                if min_inclusive { "AND member >= ?2" } else { "AND member > ?2" }
            } else {
                ""
            },
            if max_val.is_some() {
                if max_inclusive { "AND member <= ?3" } else { "AND member < ?3" }
            } else {
                ""
            }
        );

        let min_bytes = min_val.map(|s| s.as_bytes().to_vec());
        let max_bytes = max_val.map(|s| s.as_bytes().to_vec());

        let removed: usize = match (&min_bytes, &max_bytes) {
            (Some(min_b), Some(max_b)) => {
                conn.execute(&sql, params![key_id, min_b, max_b])?
            }
            (Some(min_b), None) => {
                conn.execute(&sql, params![key_id, min_b, ""])?
            }
            (None, Some(max_b)) => {
                conn.execute(&sql, params![key_id, "", max_b])?
            }
            (None, None) => {
                conn.execute(&sql, params![key_id, "", ""])?
            }
        };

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

        Ok(removed as i64)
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

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        let mut member_scores: std::collections::HashMap<Vec<u8>, f64> = std::collections::HashMap::new();

        for (i, key) in keys.iter().enumerate() {
            let key_id = match self.get_zset_key_id(&conn, key)? {
                Some(id) => id,
                None => continue,
            };

            let mut stmt = conn.prepare(
                "SELECT member, score FROM zsets WHERE key_id = ?1"
            )?;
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
                        *existing = match agg.as_str() {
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

        // Sort by score ASC, then member ASC (Redis ordering)
        results.sort_by(|a, b| {
            a.score.partial_cmp(&b.score).unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.member.cmp(&b.member))
        });

        // Zero out scores after sorting if WITHSCORES not requested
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

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let weights: Vec<f64> = weights
            .map(|w| w.to_vec())
            .unwrap_or_else(|| vec![1.0; keys.len()]);

        if weights.len() != keys.len() {
            return Err(KvError::InvalidArgument(
                "WEIGHTS count must match number of keys".into(),
            ));
        }

        let agg = aggregate.map(|s| s.to_uppercase()).unwrap_or_else(|| "SUM".to_string());

        // Get all members from first set as candidates
        let first_key_id = match self.get_zset_key_id(&conn, keys[0])? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1"
        )?;
        let first_members: Vec<(Vec<u8>, f64)> = stmt
            .query_map(params![first_key_id], |row| {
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

            for (i, key) in keys.iter().enumerate().skip(1) {
                let key_id = match self.get_zset_key_id(&conn, key)? {
                    Some(id) => id,
                    None => {
                        in_all = false;
                        break;
                    }
                };

                let member_score: std::result::Result<f64, _> = conn.query_row(
                    "SELECT score FROM zsets WHERE key_id = ?1 AND member = ?2",
                    params![key_id, &member],
                    |row| row.get(0),
                );

                match member_score {
                    Ok(s) => {
                        let weighted_score = s * weights[i];
                        score = match agg.as_str() {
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

        // Zero out scores after sorting if WITHSCORES not requested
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
        let members = self.zdiff(keys, true)?;

        let _ = self.del(&[destination]);

        if members.is_empty() {
            return Ok(0);
        }

        let count = members.len() as i64;
        self.zadd(destination, &members)?;

        Ok(count)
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        // Note: for ZREVRANGEBYLEX, max comes first, min second (reversed args)
        let (min_inclusive, min_val) = Self::parse_lex_bound(min, true);
        let (max_inclusive, max_val) = Self::parse_lex_bound(max, false);

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let sql = format!(
            "SELECT member FROM zsets WHERE key_id = ?1 {} {} ORDER BY member DESC LIMIT ?4 OFFSET ?5",
            if min_val.is_some() {
                if min_inclusive { "AND member >= ?2" } else { "AND member > ?2" }
            } else {
                ""
            },
            if max_val.is_some() {
                if max_inclusive { "AND member <= ?3" } else { "AND member < ?3" }
            } else {
                ""
            }
        );

        let mut stmt = conn.prepare(&sql)?;

        let min_bytes = min_val.map(|s| s.as_bytes().to_vec());
        let max_bytes = max_val.map(|s| s.as_bytes().to_vec());

        let rows: Vec<Vec<u8>> = match (&min_bytes, &max_bytes) {
            (Some(min_b), Some(max_b)) => {
                stmt.query_map(params![key_id, min_b, max_b, count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
            (Some(min_b), None) => {
                stmt.query_map(params![key_id, min_b, "", count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
            (None, Some(max_b)) => {
                stmt.query_map(params![key_id, "", max_b, count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
            (None, None) => {
                stmt.query_map(params![key_id, "", "", count, offset], |row| row.get(0))?
                    .filter_map(|r| r.ok())
                    .collect()
            }
        };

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
            let mut results = Vec::new();
            for _ in 0..limit {
                let row: std::result::Result<(Vec<u8>, f64), _> = conn.query_row(
                    "SELECT member, score FROM zsets WHERE key_id = ?1 ORDER BY RANDOM() LIMIT 1",
                    params![key_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                );
                match row {
                    Ok((member, score)) => {
                        results.push(ZMember::new(
                            if with_scores { score } else { 0.0 },
                            member,
                        ));
                    }
                    Err(rusqlite::Error::QueryReturnedNoRows) => break,
                    Err(e) => return Err(e.into()),
                }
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
    /// Returns (inclusive, Option<value>)
    fn parse_lex_bound(bound: &str, is_min: bool) -> (bool, Option<&str>) {
        if bound == "-" {
            return (true, None); // Negative infinity
        }
        if bound == "+" {
            return (true, None); // Positive infinity
        }

        if let Some(val) = bound.strip_prefix('[') {
            (true, Some(val)) // Inclusive
        } else if let Some(val) = bound.strip_prefix('(') {
            (false, Some(val)) // Exclusive
        } else {
            // Default: treat as inclusive if no prefix
            (true, Some(bound))
        }
    }
}
