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
        if members.is_empty() {
            return Ok(0);
        }

        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());
        let key_id = self.get_or_create_zset_key(&conn, key)?;

        // Batch optimization: count existing members first, then batch insert
        // This reduces 2n queries to 2 queries for n members

        // Build IN clause for existing member count
        let placeholders: Vec<String> = (0..members.len()).map(|i| format!("?{}", i + 2)).collect();
        let in_clause = placeholders.join(", ");

        let count_sql = format!(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND member IN ({})",
            in_clause
        );

        // Build params: [key_id, member1, member2, ...]
        let mut count_params: Vec<Box<dyn rusqlite::ToSql>> = Vec::with_capacity(members.len() + 1);
        count_params.push(Box::new(key_id));
        for m in members {
            count_params.push(Box::new(m.member.clone()));
        }
        let count_refs: Vec<&dyn rusqlite::ToSql> = count_params.iter().map(|b| b.as_ref()).collect();

        let existing_count: i64 = conn
            .query_row(&count_sql, count_refs.as_slice(), |row| row.get(0))
            .unwrap_or(0);

        // Batch insert/update all members using prepared statement
        {
            let mut stmt = conn.prepare_cached(
                "INSERT INTO zsets (key_id, member, score) VALUES (?1, ?2, ?3)
                 ON CONFLICT(key_id, member) DO UPDATE SET score = excluded.score",
            )?;

            for m in members {
                stmt.execute(params![key_id, m.member, m.score])?;
            }
        } // stmt dropped here

        let added = members.len() as i64 - existing_count;

        // Update timestamp
        let now = Self::now_ms();
        conn.execute(
            "UPDATE keys SET updated_at = ?1, version = version + 1 WHERE id = ?2",
            params![now, key_id],
        )?;


        Ok(added)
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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(vec![]),
        };

        let offset = offset.unwrap_or(0);
        let count = count.unwrap_or(i64::MAX);

        let mut stmt = conn.prepare(
            "SELECT member, score FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3
             ORDER BY score ASC, member ASC LIMIT ?4 OFFSET ?5",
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

    /// ZCOUNT key min max - count members in score range
    pub fn zcount(&self, key: &str, min: f64, max: f64) -> Result<i64> {
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3",
            params![key_id, min, max],
            |row| row.get(0),
        )?;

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
        let conn = self.core.conn.lock().unwrap_or_else(|e| e.into_inner());

        let key_id = match self.get_zset_key_id(&conn, key)? {
            Some(id) => id,
            None => return Ok(0),
        };

        let removed = conn.execute(
            "DELETE FROM zsets WHERE key_id = ?1 AND score >= ?2 AND score <= ?3",
            params![key_id, min, max],
        )? as i64;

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
}
